use super::*;
use DocumentField::{Body, Title};
use rust_state::{Mismatch, Recording, TestStore};
use serde_json::{Value, json};
use std::num::NonZeroUsize;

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
                        cancelling: false,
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
            t.send(submit(&body), |e| e.fact(Fact::Rejected(busy())));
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
                e.cancel(a);
                e.state.lanes[Body as usize]
                    .running
                    .as_mut()
                    .unwrap()
                    .cancelling = true;
            });
            t.late(a, receipt(&body));
            t.send(submit(&body), |e| e.fact(Fact::Rejected(busy())));
            t.send(Intent::Drained { field: Body, id: a }, |e| {
                let lane = &mut e.state.lanes[Body as usize];
                lane.running = None;
                lane.unknown = Some(body.edit.clone());
                let state = e.view[Body as usize].shared.as_mut().unwrap();
                state.pending = 0;
                state.outcome = Outcome::OutcomeUnknown;
                state.error = Some(interrupted());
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
            t.send(submit(&changed), |e| e.fact(Fact::Rejected(interrupted())));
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
        prefix.replay_prefix().unwrap().lanes[Body as usize]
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
    let mut transient = incomplete.clone();
    transient.durable = false;
    for (i, result) in [
        Err(interrupted()),
        Err(UiError::new("Conflict", "conflict")),
        Err(UiError::new("PermissionDenied", "denied")),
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
                cancelling: false,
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
                let outcome = if i == 5 {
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
                    state.error = Some(interrupted());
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
