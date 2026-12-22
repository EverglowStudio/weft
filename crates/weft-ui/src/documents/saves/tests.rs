use super::*;
use DocumentField::{Body, Title};
use rust_state::{Mismatch, Recording, TestStore};
use serde_json::{Value, json};
use std::num::NonZeroUsize;

fn expected_busy() -> UiError {
    UiError::new("ResourceExhausted", "文档保存通道容量已满")
}
fn expected_unknown() -> UiError {
    UiError::new(
        "OutcomeUnknown",
        "提交结果不确定；仅可显式重试原 ID、版本与内容",
    )
}

fn write(field: DocumentField) -> Write {
    Write {
        child: 7,
        field,
        edit: Edit::new(format!("synthetic-{field:?}"), Some(vec![]), "draft".into()),
    }
}
fn submit(write: &Write) -> Intent {
    Intent::Submit {
        child: write.child,
        field: write.field,
        command: Command::Save(write.edit.clone()),
        version: None,
        restriction: None,
        cancelled: false,
    }
}
fn receipt(write: &Write) -> Reply {
    Reply {
        write: write.clone(),
        result: Ok(ItemBatchReceipt {
            batch_id: "synthetic-batch".into(),
            durable: true,
            applied: true,
            duplicate: false,
            sequence: 1,
        }),
    }
}

// Only the unit-test build enables serialization of synthetic records.
// Live drivers accept neither a recorder nor a tape.
fn scenario() -> Recording<Saves> {
    TestStore::record(
        Saves::default(),
        Views::default(),
        NonZeroUsize::new(16).unwrap(),
        |t| {
            let body = write(Body);
            let title = write(Title);
            let [a, b] = [&body, &title].map(|w| {
                t.send(submit(w), |e| {
                    let id = e.run(w.clone());
                    e.state.lanes[w.field as usize].running = Some(Flight {
                        id,
                        write: w.clone(),
                        started: e.now_ms(),
                    });
                    e.view[w.field as usize].shared = Some(ItemDocumentSaveState {
                        pending: 1,
                        last_command_id: w.edit.command_id.clone(),
                        last_expected_version: Some(vec![]),
                        ..Default::default()
                    });
                    id
                })
            });
            t.invalid_reply(a, receipt(&title));
            t.send(submit(&body), |e| e.fact(Fact::Rejected(expected_busy())));
            t.advance_ms(200);
            let ack = receipt(&title);
            t.receive(b, ack.clone(), |e| {
                let state = ItemDocumentSaveState {
                    last_command_id: title.edit.command_id.clone(),
                    last_expected_version: Some(vec![]),
                    last_ack: ack.result.ok(),
                    outcome: Outcome::Acknowledged,
                    ..Default::default()
                };
                let lane = &mut e.state.lanes[Title as usize];
                lane.running = None;
                lane.completed
                    .insert(7, (Some(title.edit.clone()), state.clone()));
                e.view[Title as usize].shared = None;
                e.view[Title as usize].private.insert(7, state);
                let metric = DocumentSaveMetric {
                    field: Title,
                    outcome: Outcome::Acknowledged,
                    over_one_second: false,
                };
                e.fact(Fact::Finished(metric));
                e.metric(metric);
            });
            t.advance_ms(801);
            t.send(Intent::Cancel { field: Body, id: a }, |e| {
                e.drain(a);
            });
            t.late(a, receipt(&body));
            t.send(submit(&body), |e| e.fact(Fact::Rejected(expected_busy())));
            t.send(Intent::Drained { field: Body, id: a }, |e| {
                e.drained(a);
                let lane = &mut e.state.lanes[Body as usize];
                lane.running = None;
                lane.unknown = Some(body.edit.clone());
                let state = e.view[Body as usize].shared.as_mut().unwrap();
                state.pending = 0;
                state.outcome = Outcome::OutcomeUnknown;
                state.error = Some(expected_unknown());
                let metric = DocumentSaveMetric {
                    field: Body,
                    outcome: Outcome::OutcomeUnknown,
                    over_one_second: true,
                };
                e.fact(Fact::Finished(metric));
                e.metric(metric);
            });
            t.late(a, receipt(&body));
            let mut changed = body;
            changed.edit.value = "replacement".into();
            t.send(submit(&changed), |e| {
                e.fact(Fact::Rejected(expected_unknown()))
            });
        },
    )
}

#[test]
fn independent_slots_reject_crossed_replies_and_keep_interrupted_writes() {
    let recording = scenario();
    let state = recording.replay().unwrap();
    assert!(state.lanes[Body as usize].unknown.as_ref() == Some(&write(Body).edit));
    assert_eq!(
        recording.metrics().map(|(seq, _)| seq).collect::<Vec<_>>(),
        [5, 9]
    );
    let summary = recording
        .trace()
        .map(|step| step.to_string())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(!summary.contains("synthetic") && !summary.contains("draft"));
}

#[test]
fn first_divergence_is_reported_without_revealing_documents() {
    let original = serde_json::to_value(scenario()).unwrap();
    let check = |mutate: fn(&mut Value), expected: Mismatch| {
        let mut fixture = original.clone();
        mutate(&mut fixture);
        let recording: Recording<Saves> = serde_json::from_value(fixture).unwrap();
        let error = recording.verify().unwrap_err();
        assert_eq!(error.mismatch, expected);
        assert!(!error.to_string().contains("synthetic"));
    };
    check(|v| v["schema"] = json!("stale"), Mismatch::Schema);
    check(
        |v| v["frames"].as_array_mut().unwrap().swap(0, 1),
        Mismatch::Sequence(1),
    );
    check(
        |v| {
            v["frames"][0]["transition"]["input"]["Send"]["Submit"]["command"]["Save"]["expected_version"] =
                json!([{"peer_id":99,"counter":2}])
        },
        Mismatch::Effects(1),
    );
    check(
        |v| {
            v["frames"][4]["transition"]["input"]["Receive"]["reply"]["result"]["Ok"]["durable"] =
                json!(false)
        },
        Mismatch::Facts(5),
    );
    check(
        |v| v["frames"][4]["transition"]["metrics"][0]["over_one_second"] = json!(true),
        Mismatch::Metrics(5),
    );
    check(
        |v| v["frames"][5]["transition"]["step"]["time_ms"] = json!(201),
        Mismatch::State(6),
    );
    let mut prefix = original;
    prefix["frames"].as_array_mut().unwrap().truncate(5);
    prefix["end_seq"] = json!(5);
    let prefix: Recording<Saves> = serde_json::from_value(prefix).unwrap();
    assert_eq!(
        prefix.verify().unwrap_err().mismatch,
        Mismatch::Unfinished(5)
    );
    assert!(
        prefix.replay_prefix(&[1], &[]).unwrap().lanes[Body as usize]
            .running
            .is_some()
    );
}

#[test]
fn only_a_matching_durable_applied_receipt_releases_an_interrupted_command() {
    let mut t = TestStore::new(Saves::default(), Views::default());
    let mut request = write(Body);
    let mut incomplete = receipt(&request).result.unwrap();
    let success = incomplete.clone();
    incomplete.applied = false;
    let mut transient = success.clone();
    transient.durable = false;
    for (i, result) in [
        Err(expected_unknown()),
        Err(UiError::new("Conflict", "conflict")),
        Err(UiError::new("PermissionDenied", "denied")),
        Ok(ItemBatchReceipt {
            durable: false,
            applied: false,
            ..success.clone()
        }),
        Ok(transient),
        Ok(incomplete),
        Ok(success),
    ]
    .into_iter()
    .enumerate()
    {
        let mut intent = submit(&request);
        if i > 0
            && let Intent::Submit { command, .. } = &mut intent
        {
            *command = Command::Retry;
        }
        let id = t.send(intent, |e| {
            let id = e.run(request.clone());
            e.state.lanes[Body as usize].running = Some(Flight {
                id,
                write: request.clone(),
                started: e.now_ms(),
            });
            let state = e.view[Body as usize]
                .shared
                .get_or_insert_with(|| ItemDocumentSaveState {
                    last_command_id: request.edit.command_id.clone(),
                    last_expected_version: Some(vec![]),
                    ..Default::default()
                });
            state.pending = 1;
            id
        });
        let mut wrong = receipt(&request);
        wrong.write.child += 1;
        t.invalid_reply(id, wrong);
        let mut wrong = receipt(&request);
        wrong.write.edit.command_id.push('x');
        t.invalid_reply(id, wrong);
        let mut wrong = receipt(&request);
        wrong.write.edit.value = "other".into();
        t.invalid_reply(id, wrong);
        let mut wrong = receipt(&request);
        wrong.write.edit.expected_version = None;
        t.invalid_reply(id, wrong);
        t.receive(
            id,
            Reply {
                write: request.clone(),
                result: result.clone(),
            },
            |e| {
                let lane = &mut e.state.lanes[Body as usize];
                lane.running = None;
                let view = &mut e.view[Body as usize];
                let mut state = view.shared.take().unwrap();
                state.pending = 0;
                let outcome = if i == 6 {
                    lane.unknown = None;
                    state.outcome = Outcome::Acknowledged;
                    state.last_ack = result.ok();
                    state.error = None;
                    lane.completed
                        .insert(request.child, (Some(request.edit.clone()), state.clone()));
                    view.private.insert(request.child, state);
                    Outcome::Acknowledged
                } else {
                    lane.unknown = Some(request.edit.clone());
                    state.outcome = Outcome::OutcomeUnknown;
                    state.error = Some(expected_unknown());
                    view.shared = Some(state);
                    Outcome::OutcomeUnknown
                };
                let event = DocumentSaveMetric {
                    field: Body,
                    outcome,
                    over_one_second: false,
                };
                e.fact(Fact::Finished(event));
                e.metric(event);
            },
        );
        if i == 0 {
            t.send(Intent::Leave(request.child), |_| {});
            request.child += 1;
        }
    }
    t.finish();
}

#[test]
fn only_the_cancelled_lane_can_release_its_drain_once() {
    use rust_state::{Admission, Effect, Hub, Input};
    let mut hub = Hub::new(Saves::default());
    let request = write(Body);
    let started = hub.apply(Input::Send(submit(&request)), 1);
    let [Effect::Run { id, .. }] = started.step.effects.as_slice() else {
        panic!("missing write")
    };
    let id = *id;
    let drained = |field| Input::Send(Intent::Drained { field, id });
    let _ = hub.apply(drained(Body), 2);
    assert!(hub.pending().contains(&id));
    let _ = hub.apply(Input::Send(Intent::Cancel { field: Body, id }), 3);
    assert!(hub.pending().is_empty());
    assert!(hub.draining().contains(&id));
    let _ = hub.apply(drained(Title), 4);
    let late = hub.apply(
        Input::Receive {
            id,
            reply: receipt(&request),
        },
        5,
    );
    assert_eq!(late.step.admission, Admission::Stale);
    assert!(hub.draining().contains(&id));
    let done = hub.apply(drained(Body), 6);
    assert!(hub.draining().is_empty());
    assert_eq!(
        done.view[Body as usize].for_child(7, true, true).outcome,
        Outcome::OutcomeUnknown
    );
    assert!(hub.apply(drained(Body), 7).step.facts.is_empty());
    let retry = hub.apply(
        Input::Send(Intent::Submit {
            child: 7,
            field: Body,
            command: Command::Retry,
            version: None,
            restriction: None,
            cancelled: false,
        }),
        8,
    );
    let [Effect::Run { id: next, .. }] = retry.step.effects.as_slice() else {
        panic!("missing retry")
    };
    assert_ne!(id, *next);
    let _ = hub.apply(drained(Body), 9);
    assert!(hub.pending().contains(next));
    let done = hub.apply(
        Input::Receive {
            id: *next,
            reply: receipt(&request),
        },
        10,
    );
    assert_eq!(
        done.view[Body as usize].for_child(7, true, true).outcome,
        Outcome::Acknowledged
    );
    assert!(hub.pending().is_empty() && hub.draining().is_empty());
}

#[test]
fn draft_reuses_only_the_same_child_field_version_and_value_with_the_new_control_tag() {
    use rust_state::{Effect, Store};
    for (child, field, value, version, expected_id) in [
        (7, Body, "same", vec![], "first"),
        (
            7,
            Body,
            "same",
            vec![super::super::ItemPeerVersion {
                peer_id: 9,
                counter: 2,
            }],
            "second",
        ),
        (7, Body, "different", vec![], "second"),
        (7, Title, "same", vec![], "second"),
        (8, Body, "same", vec![], "second"),
    ] {
        let mut store = Store::new(Saves::default());
        let original = Write {
            child: 7,
            field: Body,
            edit: Edit {
                command_id: "first".into(),
                draft_id: Some("old".into()),
                expected_version: Some(vec![]),
                value: "same".into(),
            },
        };
        let _ = store.send(submit(&original));
        let _ = store.receive(1, receipt(&original));
        let next = store.send(Intent::Submit {
            child,
            field,
            command: Command::Draft(Edit {
                command_id: "second".into(),
                draft_id: Some("current".into()),
                expected_version: Some(version.clone()),
                value: value.into(),
            }),
            version: None,
            restriction: None,
            cancelled: false,
        });
        let [Effect::Run { id, work }] = &next.step.effects[..] else {
            panic!("expected exactly one draft write")
        };
        assert_eq!(*id, 2);
        assert_eq!((work.child, work.field), (child, field));
        assert_eq!(work.edit.command_id, expected_id);
        assert_eq!(work.edit.draft_id.as_deref(), Some("current"));
        assert_eq!(work.edit.expected_version, Some(version));
        assert_eq!(&*work.edit.value, value);
        let mut crossed = receipt(work);
        crossed.write.edit.draft_id = Some("old".into());
        assert_eq!(
            store.receive(*id, crossed).step.admission,
            rust_state::Admission::InvalidReply
        );
        let done = store.receive(*id, receipt(work));
        let lane = &done.view[field as usize];
        let own = lane.for_child(child, true, true);
        assert_eq!(own.last_command_id, expected_id);
        assert_eq!(own.last_draft_id.as_deref(), Some("current"));
        assert_eq!(own.outcome, Outcome::Acknowledged);
        assert_eq!(own.last_ack.as_ref().unwrap().sequence, 1);
        assert_eq!(
            lane.for_child(99, true, true),
            ItemDocumentSaveState {
                can_edit: true,
                ..Default::default()
            }
        );
        assert!(store.pending().is_empty());
    }
}

#[test]
fn command_ids_use_utf8_bytes_and_never_allow_nul() {
    use rust_state::{Effect, Store};
    for (id, allowed) in [
        (String::new(), false),
        ("x".into(), true),
        ("é".repeat(64), true),
        (format!("{}x", "é".repeat(64)), false),
        ("x".repeat(130), false),
        ("x\0y".into(), false),
    ] {
        let mut store = Store::new(Saves::default());
        let mut request = write(Title);
        request.edit.command_id = id;
        let result = store.send(submit(&request));
        if allowed {
            let [Effect::Run { id, work }] = result.step.effects.as_slice() else {
                panic!("valid command must yield one write")
            };
            assert!(work == &request);
            let done = store.receive(*id, receipt(&request));
            assert_eq!(
                done.view[Title as usize].for_child(7, true, true).outcome,
                Outcome::Acknowledged
            );
        } else {
            assert!(result.step.effects.is_empty());
            assert!(
                matches!(result.step.facts.as_slice(), [Fact::Rejected(error)] if error.code == "InvalidArgument")
            );
        }
    }
}

#[test]
fn a_draft_matching_an_unknown_write_is_not_an_explicit_retry() {
    use rust_state::{Effect, Store};
    let mut store = Store::new(Saves::default());
    let request = write(Body);
    let start = store.send(submit(&request));
    let [Effect::Run { id, .. }] = start.step.effects.as_slice() else {
        panic!("write missing")
    };
    let lost = store.receive(
        *id,
        Reply {
            write: request.clone(),
            result: Err(expected_unknown()),
        },
    );
    assert_eq!(
        lost.view[Body as usize].for_child(7, true, true).outcome,
        Outcome::OutcomeUnknown
    );
    let submit_again = |command| Intent::Submit {
        child: request.child,
        field: Body,
        command,
        version: None,
        restriction: None,
        cancelled: false,
    };
    let mut edit = request.edit.clone();
    edit.command_id = "fresh".into();
    let declined = store.send(submit_again(Command::Draft(edit)));
    assert!(declined.step.effects.is_empty());
    assert!(declined.step.facts == [Fact::Rejected(expected_unknown())]);
    let retry = store.send(submit_again(Command::Retry));
    let [Effect::Run { id, work }] = retry.step.effects.as_slice() else {
        panic!("original write missing")
    };
    assert!(work == &request);
    let done = store.receive(*id, receipt(&request));
    assert_eq!(
        done.view[Body as usize].for_child(7, true, true).outcome,
        Outcome::Acknowledged
    );
}

#[test]
fn slow_save_uses_elapsed_time_and_a_strict_one_second_threshold() {
    use rust_state::{Effect, Hub, Input};
    for (end, slow) in [(1499, false), (1500, false), (1501, true)] {
        let mut hub = Hub::new(Saves::default());
        hub.enable_metrics(true);
        let request = write(Body);
        let start = hub.apply(Input::Send(submit(&request)), 500);
        let [Effect::Run { id, .. }] = start.step.effects.as_slice() else {
            panic!("write missing")
        };
        let done = hub.complete(*id, receipt(&request), end);
        assert_eq!(
            done.metrics,
            [DocumentSaveMetric {
                field: Body,
                outcome: Outcome::Acknowledged,
                over_one_second: slow,
            }]
        );
        assert!(hub.pending().is_empty() && hub.draining().is_empty());
    }
}
