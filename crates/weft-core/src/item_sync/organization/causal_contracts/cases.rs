use super::*;

async fn applied_prefix(rig: &Rig, count: u32) {
    for counter in 1..=count {
        let next = operation(&rig.key, u128::from(counter), 100, counter, &[1]).await;
        seed(&rig.source, &[&next]).await;
        seed(&rig.target, &[&next]).await;
    }
}

async fn publish_file(owner: &Owner, key: &ItemSpaceKey, name: &str) -> ItemMutationResult {
    let file = ItemFile {
        hash: blake3::hash(name.as_bytes()).to_hex().to_string(),
        size: name.len() as u64,
        media_type: "application/octet-stream".into(),
    };
    let result = owner
        .item_apply(ApplyItems {
            space: key.clone(),
            command_id: format!("publish:{name}"),
            expected_version: None,
            mutations: vec![ItemMutation::Create {
                temp_id: "file".into(),
                kind: ItemContentKind::File,
                types: vec![],
                title: name.into(),
                properties: BTreeMap::new(),
                file: Some(file),
            }],
        })
        .await
        .unwrap();
    assert!(result.receipt.durable && result.receipt.applied);
    result
}

async fn publication_manifest(owner: &Owner, key: &ItemSpaceKey, batch: &str) -> ItemManifest {
    owner
        .item_manifest(GetItemManifest {
            space: key.clone(),
            batch_id: batch.into(),
        })
        .await
        .unwrap()
        .unwrap()
}

async fn replicate_publication(rig: &Rig, published: &ItemMutationResult) {
    let manifest = publication_manifest(&rig.target, &rig.key, &published.receipt.batch_id).await;
    let mut blocks = Vec::new();
    for part in &manifest.parts {
        for offset in (0..part.bytes).step_by(MAX_ITEM_FRAGMENT_CHUNK_BYTES) {
            blocks.push(
                rig.target
                    .item_fragment(GetItemFragment {
                        space: rig.key.clone(),
                        batch_id: manifest.batch_id.clone(),
                        doc_id: part.doc_id.clone(),
                        offset,
                    })
                    .await
                    .unwrap()
                    .unwrap(),
            );
        }
    }
    seed(&rig.source, &[&Operation { manifest, blocks }]).await;
}

async fn finish_history(
    rig: &mut Rig,
    source: &ItemSpaceState,
    mut target: ItemSpaceState,
) -> ItemSpaceState {
    for _ in 0..=source.head.div_ceil(u64::from(ROUND_MANIFESTS)) {
        if rig.cursor.through == source.head {
            break;
        }
        (_, target) = rig.step().await.unwrap();
    }
    assert_eq!(rig.cursor.through, source.head);
    assert_eq!(target.pending, 0);
    assert_eq!(target.change_head, source.change_head);
    assert_eq!(target.item_count, source.item_count);
    assert_eq!(target.applied_version, source.applied_version);
    target
}

async fn assert_published_file(rig: &Rig, published: &ItemMutationResult) {
    let request = GetItem {
        space: rig.key.clone(),
        item_id: published.created_items["file"].clone(),
    };
    let expected = rig.source.item_get(request.clone()).await.unwrap();
    assert!(matches!(expected.summary.kind, ItemContentKind::File));
    assert_eq!(rig.target.item_get(request).await.unwrap(), expected);
}

#[tokio::test]
async fn reopened_replica_commits_new_publications_in_the_first_round_with_a_twenty_batch_backlog()
{
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("target.db").display()
    );
    let mut rig = Rig::open(&url).await;
    let history = 3 * ROUND_MANIFESTS;
    let mut original = Vec::new();
    for n in 0..history {
        original.push(publish_file(&rig.source, &rig.key, &format!("original-{n}")).await);
    }
    let (_, first) = rig.step().await.unwrap();
    let old = finish_history(&mut rig, &original.last().unwrap().state, first).await;
    assert!(fully_applied(&old));

    let mut backlog = Vec::new();
    for n in 0..20 {
        backlog.push(publish_file(&rig.source, &rig.key, &format!("new-{n}")).await);
    }
    let source = &backlog.last().unwrap().state;
    assert!(fully_applied(source));
    assert_eq!(source.head - old.head, 20);
    rig.target.close().await.unwrap();
    rig.target = Owner::open(&url).await.unwrap();
    (rig.clients.1, rig.hooks) = Observed::client(&rig.target, &rig.trace);
    rig.cursor = Cursor::default();
    rig.trace.clear();

    assert_eq!(rig.target.item_state(rig.key.clone()).await.unwrap(), old);
    let (progress, first) = rig.step().await.unwrap();
    assert!(progress);
    assert!(
        first.change_head > old.change_head,
        "the first reopened round must durably apply a new publication"
    );
    assert_published_file(&rig, &backlog[0]).await;
    let caught_up = finish_history(&mut rig, source, first).await;
    assert_eq!(caught_up.epoch, old.epoch);
    assert_eq!(caught_up.head, old.head + 20);

    let sent: Vec<_> = rig
        .trace
        .events()
        .into_iter()
        .filter_map(|event| match event {
            Event::Manifest(batch) => Some(batch),
            _ => None,
        })
        .collect();
    let expected: Vec<_> = backlog
        .iter()
        .map(|result| result.receipt.batch_id.clone())
        .collect();
    assert_eq!(sent, expected);
    assert!(
        rig.trace
            .reads()
            .iter()
            .all(|(batch, _)| expected.contains(batch))
    );
    for publication in original.iter().chain(&backlog) {
        assert_published_file(&rig, publication).await;
    }
    rig.close().await;
}

#[tokio::test]
async fn reopened_replica_recovers_a_middle_publication_behind_a_shared_tail() {
    let mut rig = Rig::open("sqlite::memory:").await;
    for n in 0..ROUND_MANIFESTS + 3 {
        let shared = publish_file(&rig.target, &rig.key, &format!("shared-before-{n}")).await;
        replicate_publication(&rig, &shared).await;
    }
    // The original writer's later publications are still independent of the
    // extra source writer, so both stores can apply the shared tail fully.
    let gap = publish_file(&rig.source, &rig.key, "source-only-middle").await;
    let mut shared_last = None;
    for n in 0..2 * ROUND_MANIFESTS + 3 {
        let shared = publish_file(&rig.target, &rig.key, &format!("shared-after-{n}")).await;
        replicate_publication(&rig, &shared).await;
        shared_last = Some(shared);
    }
    let shared_last = shared_last.unwrap();
    let old = shared_last.state;
    let tail_batch = &shared_last.receipt.batch_id;
    assert_eq!(
        publication_manifest(&rig.source, &rig.key, tail_batch).await,
        publication_manifest(&rig.target, &rig.key, tail_batch).await
    );
    let source = rig.source.item_state(rig.key.clone()).await.unwrap();
    assert!(fully_applied(&source) && fully_applied(&old));
    assert!(
        gap.receipt.sequence > 1 && gap.receipt.sequence + u64::from(ROUND_MANIFESTS) < source.head
    );
    assert_eq!(source.head, old.head + 1);
    assert!(
        rig.target
            .item_manifest(GetItemManifest {
                space: rig.key.clone(),
                batch_id: gap.receipt.batch_id.clone(),
            })
            .await
            .unwrap()
            .is_none()
    );

    let (_, first) = rig.step().await.unwrap();
    if first.change_head == old.change_head {
        assert!(
            rig.trace.page_starts().contains(&0),
            "a tail that did not reach the missing operation must recheck the journal"
        );
    }
    let recovered = finish_history(&mut rig, &source, first).await;
    assert_eq!(recovered.head, source.head);
    assert_published_file(&rig, &gap).await;
    assert!(rig.trace.events().iter().any(|event| matches!(
        event,
        Event::BlockAck(receipt, 0) if receipt.batch_id == gap.receipt.batch_id
            && receipt.applied && receipt.durable && !receipt.duplicate
    )));
    rig.close().await;
}

#[tokio::test]
async fn preseeded_replicas_read_back_only_the_new_organization_operations() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("target.db").display()
    );
    let mut rig = Rig::open(&url).await;
    let count = ROUND_MANIFESTS + 3;
    applied_prefix(&rig, count).await;
    let (progress, old) = rig.step().await.unwrap();
    assert!(!progress);
    assert_eq!(rig.cursor.through, u64::from(count));
    assert_eq!(rig.trace.page_starts(), [u64::from(count - 1)]);
    assert_eq!(rig.trace.sends(), ["P:", "R:128"]);

    let live = operation(&rig.key, 300, 100, count + 1, &[1]).await;
    seed(&rig.source, &[&live]).await;
    rig.trace.clear();
    let (progress, current) = rig.step().await.unwrap();
    assert!(progress);
    assert_eq!(rig.trace.page_starts(), [old.head]);
    assert_eq!(&rig.trace.sends()[..2], [live.m(), live.c(0)]);
    assert_eq!(current.item_count, old.item_count + 1);

    rig.target.close().await.unwrap();
    rig.target = Owner::open(&url).await.unwrap();
    (rig.clients.1, rig.hooks) = Observed::client(&rig.target, &rig.trace);
    rig.cursor = Cursor::default();
    let next = operation(&rig.key, 301, 100, count + 2, &[1]).await;
    seed(&rig.source, &[&next]).await;
    rig.trace.clear();
    let (progress, reopened) = rig.step().await.unwrap();
    assert!(progress);
    assert_eq!(reopened.epoch, old.epoch);
    assert_eq!(reopened.item_count, current.item_count + 1);
    let item_id = next.manifest.created_items["item-0"].clone();
    let item = rig
        .target
        .item_get(GetItem {
            space: rig.key.clone(),
            item_id,
        })
        .await
        .unwrap();
    assert_eq!(item.summary.title, "native scheduling contract");
    assert_eq!(
        rig.trace.page_starts(),
        [u64::from(count + 2 - ROUND_MANIFESTS)]
    );
    assert_eq!(
        rig.trace.sends(),
        [next.m(), next.c(0), "P:".into(), "R:128".into()]
    );
    assert_eq!(
        reopened,
        rig.target.item_state(rig.key.clone()).await.unwrap()
    );
    rig.close().await;
}

#[tokio::test]
async fn older_missing_operation_keeps_its_raw_position_even_with_a_shared_tail() {
    let mut rig = Rig::open("sqlite::memory:").await;
    let missing = operation(&rig.key, 1, 200, 1, &[1]).await;
    seed(&rig.source, &[&missing]).await;
    let count = ROUND_MANIFESTS + 3;
    applied_prefix(&rig, count).await;
    let (progress, target) = rig.step().await.unwrap();
    assert!(progress);
    assert_eq!(
        rig.trace.page_starts(),
        [u64::from(count + 1 - ROUND_MANIFESTS), 0]
    );
    assert_eq!(&rig.trace.sends()[..2], [missing.m(), missing.c(0)]);
    assert_eq!(prefix(&target.applied_version, 200), 1);
    assert_eq!(target.item_count, u64::from(count + 1));
    rig.close().await;
}

#[tokio::test]
async fn incomplete_or_conflicting_history_cannot_certify_a_prefix() {
    let mut rig = Rig::open("sqlite::memory:").await;
    let count = ROUND_MANIFESTS + 3;
    applied_prefix(&rig, count).await;
    let pending = operation(&rig.key, 301, 200, 1, &[1]).await;
    let received = pending.stage(&rig.source.item_access()).await;
    assert_eq!(received.state.pending, 1);
    let (_, state) = rig.step().await.unwrap();
    assert_eq!(rig.trace.page_starts(), [0]);
    assert_eq!(prefix(&state.applied_version, 200), 0);
    while rig.cursor.through < received.state.head {
        rig.step().await.unwrap();
    }
    let state = rig.target.item_state(rig.key.clone()).await.unwrap();
    assert_eq!(state.pending, 1);
    seed(&rig.source, &[&pending]).await;
    let (_, recovered) = rig.step().await.unwrap();
    assert_eq!(recovered.pending, 0);
    assert_eq!(prefix(&recovered.applied_version, 200), 1);

    let left = operation(&rig.key, 401, 100, count + 1, &[1]).await;
    let right = operation(&rig.key, 402, 100, count + 1, &[1]).await;
    seed(&rig.source, &[&left]).await;
    seed(&rig.target, &[&right]).await;
    assert_eq!(
        rig.source
            .item_state(rig.key.clone())
            .await
            .unwrap()
            .applied_version,
        rig.target
            .item_state(rig.key.clone())
            .await
            .unwrap()
            .applied_version
    );
    rig.cursor = Cursor::default();
    rig.trace.clear();
    rig.step().await.unwrap();
    assert_eq!(rig.trace.page_starts(), [u64::from(count + 1), 0]);
    assert_eq!(rig.step().await.unwrap_err().code, ErrorCode::Aborted);
    assert!(rig.cursor.through < recovered.head + 1);
    rig.close().await;
}

#[tokio::test]
async fn source_applied_prefix_is_required_even_when_target_is_at_the_next_counter() {
    let mut rig = Rig::open("sqlite::memory:").await;
    let incomplete = operation(&rig.key, 10, 100, 1, &[1]).await;
    incomplete.stage(&rig.source.item_access()).await;
    let ready = operation(&rig.key, 20, 200, 1, &[1]).await;
    seed(&rig.source, &[&ready]).await;
    let (_, state) = rig.step().await.unwrap();
    assert!(
        !rig.trace
            .before_sweep()
            .iter()
            .any(|e| matches!(e, Event::Read(..)))
    );
    assert_eq!(
        rig.trace.sends(),
        [
            incomplete.m(),
            ready.m(),
            "P:".into(),
            ready.c(0),
            "R:128".into()
        ]
    );
    assert_eq!(rig.cursor.through, 2);
    assert_eq!(prefix(&state.applied_version, 100), 0);
    assert_eq!(prefix(&state.applied_version, 200), 1);
    assert_eq!(state.pending, 1);
    rig.close().await;
}

#[tokio::test]
async fn fresh_manifest_ack_that_is_already_durable_does_not_reread_orphan_blocks() {
    for dependency_missing in [false, true] {
        let mut rig = Rig::open("sqlite::memory:").await;
        let mut current = operation(&rig.key, 10, 100, 1, &[1]).await;
        let dependency = operation(&rig.key, 20, 200, 1, &[1]).await;
        assert!(current.id() < dependency.id());
        if dependency_missing {
            current.manifest.dependencies.push(dependency.id().into());
        }
        current.receive(&rig.source.item_access()).await;
        seed(&rig.source, &[&dependency]).await;
        for chunk in &current.blocks {
            let ack = rig
                .target
                .item_receive_fragment(ReceiveItemFragment {
                    space: rig.key.clone(),
                    chunk: chunk.clone(),
                })
                .await
                .unwrap();
            assert!(ack.durable && ack.operation.is_none());
        }
        let (_, state) = rig.step().await.unwrap();
        assert!(rig.trace.events().iter().any(|e| matches!(e, Event::ManifestAck(r, _) if r.batch_id == current.id() && !r.duplicate && r.durable && r.applied != dependency_missing)));
        assert!(!rig.trace.reads().iter().any(|(id, _)| id == current.id()));
        assert_eq!(state.pending, 0);
        assert_eq!(prefix(&state.applied_version, 100), 1);
        rig.close().await;
    }
}

#[tokio::test]
async fn empty_zero_applied_round_and_replaced_epoch_still_sweep_and_recover() {
    let mut rig = Rig::open("sqlite::memory:").await;
    let (progress, empty) = rig.step().await.unwrap();
    assert!(!progress);
    assert_eq!((empty.pending, empty.change_head), (0, 0));
    assert_eq!(rig.trace.sends(), ["P:", "R:128"]);
    let current = operation(&rig.key, 10, 100, 1, &[1]).await;
    seed(&rig.source, &[&current]).await;
    let (_, state) = rig.step().await.unwrap();
    rig.trace.clear();
    let (progress, _) = rig.step().await.unwrap();
    assert!(!progress);
    assert_eq!(rig.trace.sends(), ["P:", "R:128"]);
    rig.target.close().await.unwrap();
    rig.target = Owner::open("sqlite::memory:").await.unwrap();
    (rig.clients.1, rig.hooks) = Observed::client(&rig.target, &rig.trace);
    rig.trace.clear();
    let (_, replacement) = rig.step().await.unwrap();
    assert_ne!(replacement.epoch, state.epoch);
    assert_eq!(
        rig.trace.sends(),
        [current.m(), current.c(0), "P:".into(), "R:128".into()]
    );
    assert_eq!(rig.cursor.through, 1);
    assert_eq!(replacement.applied_version, state.applied_version);
    rig.close().await;
}

#[tokio::test]
async fn inverse_uuid_chain_sends_each_committed_block_before_the_next_manifest() {
    let mut rig = Rig::open("sqlite::memory:").await;
    let mut second = operation(&rig.key, 10, 100, 2, &[1]).await;
    let first = operation(&rig.key, 20, 100, 1, &[1]).await;
    second.manifest.dependencies.push(first.id().into());
    assert!(second.id() < first.id());
    seed(&rig.source, &[&first, &second]).await;
    let (_, state) = rig.step().await.unwrap();
    assert_eq!(
        rig.trace.sends(),
        [
            first.m(),
            first.c(0),
            second.m(),
            second.c(0),
            "P:".into(),
            "R:128".into()
        ]
    );
    let events = rig.trace.events();
    assert!(events.iter().any(|e| matches!(e, Event::ManifestAck(r, pending) if r.batch_id == first.id() && !r.duplicate && !r.durable && !r.applied && *pending == 1)));
    let committed = events.iter().position(|e| matches!(e, Event::BlockAck(r, 0) if r.batch_id == first.id() && r.applied && r.durable)).unwrap();
    let next_manifest = events
        .iter()
        .position(|e| matches!(e, Event::Manifest(id) if id == second.id()))
        .unwrap();
    assert!(committed < next_manifest);
    assert_eq!(rig.cursor.through, 2);
    assert!(rig.cursor.pending_after.is_empty());
    assert_eq!(prefix(&state.applied_version, 100), 2);
    for operation in [&first, &second] {
        let item = rig
            .target
            .item_get(GetItem {
                space: rig.key.clone(),
                item_id: operation.manifest.created_items["item-0"].clone(),
            })
            .await
            .unwrap();
        assert_eq!(item.summary.title, "native scheduling contract");
    }
    rig.close().await;
}

#[tokio::test]
async fn incomplete_forwarder_does_not_wait_for_its_first_writer_gap() {
    let mut rig = Rig::open("sqlite::memory:").await;
    let second = operation(&rig.key, 10, 100, 2, &[1]).await;
    let other = operation(&rig.key, 20, 200, 1, &[1]).await;
    let first = operation(&rig.key, 30, 100, 1, &[1]).await;
    assert!(second.id() < other.id() && other.id() < first.id());
    let ack = second.receive(&rig.source.item_access()).await;
    assert!(ack.operation.as_ref().unwrap().durable);
    assert!(!ack.operation.unwrap().applied);
    seed(&rig.source, &[&other]).await;
    first.stage(&rig.source.item_access()).await;
    let source = rig.source.item_state(rig.key.clone()).await.unwrap();
    assert_eq!(prefix(&source.applied_version, 100), 0);
    let (_, state) = rig.step().await.unwrap();
    assert!(
        !rig.trace
            .before_sweep()
            .iter()
            .any(|e| matches!(e, Event::Read(..) | Event::Block(..)))
    );
    assert_eq!(
        &rig.trace.sends()[..4],
        &[second.m(), other.m(), first.m(), "P:".into()]
    );
    assert_eq!(rig.cursor.through, 3);
    assert_eq!(prefix(&state.applied_version, 200), 1);
    assert_eq!(prefix(&state.applied_version, 100), 0);
    assert_eq!(state.pending, 2);
    // No new manifest head is needed when the forwarder finally gets the gap.
    first.receive(&rig.source.item_access()).await;
    rig.trace.clear();
    let (_, state) = rig.step().await.unwrap();
    assert!(
        !rig.trace
            .events()
            .iter()
            .any(|e| matches!(e, Event::Page(_) | Event::Manifest(_)))
    );
    assert_eq!(prefix(&state.applied_version, 100), 2);
    assert_eq!(state.pending, 0);
    assert!(
        rig.trace
            .events()
            .iter()
            .any(|e| matches!(e, Event::Recover(128)))
    );
    rig.close().await;
}

#[tokio::test]
async fn complete_source_still_respects_target_prefix_and_other_writer_base() {
    for cross_writer in [false, true] {
        let mut rig = Rig::open("sqlite::memory:").await;
        let mut next = if cross_writer {
            operation(&rig.key, 10, 200, 1, &[1]).await
        } else {
            operation(&rig.key, 10, 100, 2, &[1]).await
        };
        let prior = operation(&rig.key, 30, 100, 1, &[1]).await;
        assert!(next.id() < prior.id());
        if cross_writer {
            next.manifest.base_version = vec![ItemPeerVersion {
                peer_id: 100,
                counter: 1,
            }];
        }
        let blocked = next.receive(&rig.source.item_access()).await;
        assert!(!blocked.operation.unwrap().applied);
        seed(&rig.source, &[&prior]).await;
        let source = rig.source.item_state(rig.key.clone()).await.unwrap();
        assert_eq!(
            prefix(&source.applied_version, next.manifest.writer.peer_id),
            next.manifest.writer.counter
        );
        let (_, state) = rig.step().await.unwrap();
        assert_eq!(&rig.trace.sends()[..3], &[next.m(), prior.m(), "P:".into()]);
        assert!(
            !rig.trace
                .before_sweep()
                .iter()
                .any(|e| matches!(e, Event::Read(..)))
        );
        assert_eq!(state.applied_version, source.applied_version);
        assert_eq!(rig.cursor.through, 2);
        rig.close().await;
    }
}

#[tokio::test]
async fn explicit_dependency_keeps_a_durable_early_operation_unapplied() {
    let mut rig = Rig::open("sqlite::memory:").await;
    let mut current = operation(&rig.key, 10, 100, 1, &[1]).await;
    let dependency = operation(&rig.key, 30, 200, 1, &[1]).await;
    assert!(current.id() < dependency.id());
    current.manifest.dependencies.push(dependency.id().into());
    let ack = current.receive(&rig.source.item_access()).await;
    assert!(!ack.operation.unwrap().applied);
    seed(&rig.source, &[&dependency]).await;
    let (_, state) = rig.step().await.unwrap();
    assert_eq!(
        rig.trace.sends(),
        [
            current.m(),
            current.c(0),
            dependency.m(),
            "P:".into(),
            dependency.m(),
            dependency.c(0),
            "R:128".into()
        ]
    );
    assert!(rig.trace.events().iter().any(|e| matches!(e, Event::BlockAck(r, 1) if r.batch_id == current.id() && r.durable && !r.applied)));
    assert_eq!(state.pending, 0);
    assert_eq!(prefix(&state.applied_version, 100), 1);
    assert_eq!(prefix(&state.applied_version, 200), 1);
    rig.close().await;
}

#[tokio::test]
async fn old_pending_retains_the_original_sweep_and_unavailable_read_slot() {
    let mut rig = Rig::open("sqlite::memory:").await;
    let old = operation(&rig.key, 1, 300, 1, &[1]).await;
    old.stage(&rig.target.item_access()).await;
    let second = operation(&rig.key, 10, 100, 2, &[1]).await;
    let first = operation(&rig.key, 20, 100, 1, &[1]).await;
    assert!(old.id() < second.id() && second.id() < first.id());
    seed(&rig.source, &[&first, &second]).await;
    let (_, state) = rig.step().await.unwrap();
    assert!(
        !rig.trace
            .before_sweep()
            .iter()
            .any(|e| matches!(e, Event::Read(..)))
    );
    assert_eq!(
        rig.trace.reads(),
        [
            (old.id().into(), 0),
            (second.id().into(), 0),
            (first.id().into(), 0)
        ]
    );
    assert_eq!(
        rig.trace.sends(),
        [
            first.m(),
            second.m(),
            "P:".into(),
            second.c(0),
            first.c(0),
            "R:128".into()
        ]
    );
    assert_eq!(prefix(&state.applied_version, 100), 2);
    assert_eq!(state.pending, 1);
    rig.close().await;
}

#[tokio::test]
async fn missing_early_block_stops_early_sending_and_preserves_manifest_progress() {
    let mut rig = Rig::open("sqlite::memory:").await;
    let first = operation(&rig.key, 10, 100, 1, &[1]).await;
    let second = operation(&rig.key, 20, 100, 2, &[1]).await;
    let other = operation(&rig.key, 30, 200, 1, &[1]).await;
    seed(&rig.source, &[&first, &second, &other]).await;
    // Fault after real source application: GetFragment itself now returns None.
    damage(&rig.source, &rig.key, &first.blocks[0], Damage::Remove).await;
    let (_, state) = rig.step().await.unwrap();
    assert_eq!(
        rig.trace
            .before_sweep()
            .iter()
            .filter(|e| matches!(e, Event::Read(..)))
            .count(),
        1
    );
    assert_eq!(
        rig.trace.reads(),
        [
            (first.id().into(), 0),
            (first.id().into(), 0),
            (second.id().into(), 0),
            (other.id().into(), 0)
        ]
    );
    assert_eq!(
        &rig.trace.sends()[..4],
        &[first.m(), second.m(), other.m(), "P:".into()]
    );
    assert_eq!(rig.cursor.through, 3);
    assert_eq!(prefix(&state.applied_version, 100), 0);
    assert_eq!(prefix(&state.applied_version, 200), 1);
    // Original sweep uses SQL missing offsets after the block becomes available.
    first.receive(&rig.source.item_access()).await;
    rig.trace.clear();
    let (_, state) = rig.step().await.unwrap();
    assert_eq!(state.pending, 0);
    assert_eq!(prefix(&state.applied_version, 100), 2);
    assert!(
        !rig.trace
            .events()
            .iter()
            .any(|e| matches!(e, Event::Manifest(_)))
    );
    rig.close().await;
}

#[tokio::test]
async fn concurrent_pending_stops_early_for_both_applied_and_unapplied_current() {
    for blocks in [1, 2] {
        let mut rig = Rig::open("sqlite::memory:").await;
        let first = operation(&rig.key, 10, 100, 1, &[blocks]).await;
        let next = operation(&rig.key, 20, 100, 2, &[1]).await;
        let other = operation(&rig.key, 30, 200, 1, &[1]).await;
        seed(&rig.source, &[&first, &next]).await;
        {
            let mut hooks = rig.hooks.lock().unwrap();
            hooks.manifests_before_block.push(other.manifest.clone());
            // It disappears before the next ACK, so only a direction-local stop
            // flag prevents restarting early sends in the applied-current case.
            hooks.complete_before_second_manifest.push(other.clone());
        }
        let (_, state) = rig.step().await.unwrap();
        let early = rig.trace.before_sweep();
        assert_eq!(
            early
                .iter()
                .filter(|e| matches!(e, Event::Read(..)))
                .count(),
            1
        );
        assert!(early.iter().any(|e| matches!(e, Event::BlockAck(r, pending) if r.batch_id == first.id() && r.applied == (blocks == 1) && *pending == if blocks == 1 { 1 } else { 2 })));
        assert!(
            !early
                .iter()
                .any(|e| matches!(e, Event::Block(id, _) if id == next.id()))
        );
        assert_eq!(prefix(&state.applied_version, 100), 2);
        assert_eq!(prefix(&state.applied_version, 200), 1);
        assert_eq!(state.pending, 0);
        rig.close().await;
    }
}

#[tokio::test]
async fn concurrent_completion_returns_real_duplicate_ack_and_stops_extra_reads() {
    let mut rig = Rig::open("sqlite::memory:").await;
    let first = operation(&rig.key, 10, 100, 1, &[2]).await;
    let next = operation(&rig.key, 20, 100, 2, &[1]).await;
    seed(&rig.source, &[&first, &next]).await;
    rig.hooks.lock().unwrap().blocks_before_block = first.blocks.clone();
    let (_, state) = rig.step().await.unwrap();
    assert_eq!(
        rig.trace.reads(),
        [(first.id().into(), 0), (next.id().into(), 0)]
    );
    assert!(rig.trace.events().iter().any(|e| matches!(e, Event::BlockAck(r, 0) if r.batch_id == first.id() && r.duplicate && r.durable && r.applied)));
    assert_eq!(
        rig.trace.sends(),
        [
            first.m(),
            first.c(0),
            next.m(),
            next.c(0),
            "P:".into(),
            "R:128".into()
        ]
    );
    assert_eq!(state.pending, 0);
    rig.close().await;
}

#[tokio::test]
async fn lost_manifest_or_block_ack_reopens_and_replays_real_durable_facts() {
    for lose_manifest in [true, false] {
        let directory = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("target.db").display()
        );
        let mut rig = Rig::open(&url).await;
        let first = operation(&rig.key, 10, 100, 1, &[1]).await;
        let next = operation(&rig.key, 20, 100, 2, &[1]).await;
        seed(&rig.source, &[&first, &next]).await;
        {
            let mut hooks = rig.hooks.lock().unwrap();
            hooks.lose_manifest_ack = lose_manifest;
            hooks.lose_block_ack = !lose_manifest;
        }
        assert_eq!(rig.step().await.unwrap_err().code, ErrorCode::Unavailable);
        assert_eq!(rig.cursor.through, u64::from(!lose_manifest));
        assert!(rig.cursor.pending_after.is_empty());
        assert!(
            !rig.trace
                .events()
                .iter()
                .any(|e| matches!(e, Event::Manifest(id) if id == next.id()))
        );
        let committed = rig.target.item_state(rig.key.clone()).await.unwrap();
        assert_eq!(
            (committed.head, committed.change_head),
            (1, u64::from(!lose_manifest))
        );
        rig.target.close().await.unwrap();
        rig.target = Owner::open(&url).await.unwrap();
        (rig.clients.1, rig.hooks) = Observed::client(&rig.target, &rig.trace);
        rig.cursor = Cursor::default();
        rig.trace.clear();
        let (_, state) = rig.step().await.unwrap();
        assert_eq!(state.epoch, committed.epoch);
        assert_eq!(rig.cursor.through, 2);
        assert_eq!(state.change_head, 2);
        assert_eq!(prefix(&state.applied_version, 100), 2);
        assert!(rig.trace.events().iter().any(|e| matches!(e, Event::ManifestAck(r, _) if r.batch_id == first.id() && r.duplicate && r.applied != lose_manifest)));
        // The duplicate first manifest never triggers an early read.
        assert!(
            !rig.trace
                .before_sweep()
                .iter()
                .any(|e| matches!(e, Event::Read(id, _) if id == first.id()))
        );
        rig.close().await;
    }
}

#[tokio::test]
async fn early_and_sweep_share_sixty_four_reads_with_a_reserved_sweep_attempt() {
    let mut rig = Rig::open("sqlite::memory:").await;
    let mut early = Vec::new();
    for counter in 1..=9 {
        early.push(operation(&rig.key, 10, 100, counter, &[7]).await);
    }
    let last = operation(&rig.key, 20, 100, 10, &[1]).await;
    for operation in &early {
        seed(&rig.source, &[operation]).await;
    }
    seed(&rig.source, &[&last]).await;
    let (_, state) = rig.step().await.unwrap();
    let before = rig.trace.before_sweep();
    assert_eq!(
        before
            .iter()
            .filter(|e| matches!(e, Event::Read(..)))
            .count(),
        63
    );
    assert!(
        !before
            .iter()
            .any(|e| matches!(e, Event::Read(id, _) if id == last.id()))
    );
    assert_eq!(rig.trace.reads().len(), 64);
    assert_eq!(&rig.trace.reads()[63..], &[(last.id().into(), 0)]);
    assert_eq!(rig.cursor.through, 10);
    assert!(rig.cursor.pending_after.is_empty());
    assert_eq!(prefix(&state.applied_version, 100), 10);
    assert_eq!(state.pending, 0);
    rig.close().await;
}

#[tokio::test]
async fn eight_document_large_operation_resumes_persisted_offsets_across_rounds() {
    let mut rig = Rig::open("sqlite::memory:").await;
    let mut large = operation(&rig.key, 10, 100, 1, &[1]).await;
    // An admitted but incomplete 64 MiB operation. Its opaque blocks are real
    // persisted inbox data; no complete native update or applied ACK is claimed.
    large.manifest.parts = (0..8)
        .map(|index| ItemFragmentMeta {
            doc_id: uuid::Uuid::from_u128(1000 + index).to_string(),
            kind: ItemShardKind::Items,
            allocation_owner: 100,
            bytes: MAX_ITEM_SHARD_BYTES as u32,
            hash: "a".repeat(64),
        })
        .collect();
    large.manifest.created_items.clear();
    large.blocks.clear();
    large.stage(&rig.source.item_access()).await;
    for (index, part) in large.manifest.parts.iter().enumerate() {
        for offset in (0..part.bytes).step_by(MAX_ITEM_FRAGMENT_CHUNK_BYTES) {
            if index == 7 && offset as usize == MAX_ITEM_SHARD_BYTES - MAX_ITEM_FRAGMENT_CHUNK_BYTES
            {
                continue;
            }
            let chunk = ItemFragmentChunk {
                batch_id: large.id().into(),
                doc_id: part.doc_id.clone(),
                offset,
                total_bytes: part.bytes,
                hash: part.hash.clone(),
                bytes: vec![0; MAX_ITEM_FRAGMENT_CHUNK_BYTES],
            };
            let ack = rig
                .source
                .item_receive_fragment(ReceiveItemFragment {
                    space: rig.key.clone(),
                    chunk,
                })
                .await
                .unwrap();
            assert!(ack.durable && !ack.operation.unwrap().durable);
        }
    }
    assert_eq!(
        large
            .manifest
            .parts
            .iter()
            .map(|p| p.bytes as usize)
            .sum::<usize>(),
        MAX_ITEM_ASSEMBLY_BYTES
    );
    for round in 0..4 {
        rig.trace.clear();
        let (_, state) = rig.step().await.unwrap();
        assert!(
            !rig.trace
                .before_sweep()
                .iter()
                .any(|e| matches!(e, Event::Read(..)))
        );
        assert_eq!(rig.trace.reads().len(), 64);
        assert_eq!(rig.cursor.through, 1);
        let part = &large.manifest.parts[round * 2];
        let saved = rig
            .target
            .item_fragment(GetItemFragment {
                space: rig.key.clone(),
                batch_id: large.id().into(),
                doc_id: part.doc_id.clone(),
                offset: 0,
            })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(saved.bytes, vec![0; MAX_ITEM_FRAGMENT_CHUNK_BYTES]);
        assert_eq!((state.pending, state.change_head), (1, 0));
        assert_eq!(prefix(&state.applied_version, 100), 0);
        if round != 0 {
            assert!(
                !rig.trace
                    .events()
                    .iter()
                    .any(|e| matches!(e, Event::Page(_) | Event::Manifest(_)))
            );
        }
    }
    let pending = rig
        .target
        .item_pending(PendingItems {
            space: rig.key.clone(),
            after: String::new(),
            limit: 1,
        })
        .await
        .unwrap();
    assert_eq!(pending.entries[0].missing_fragments.len(), 1);
    assert_eq!(
        pending.entries[0].missing_fragments[0].doc_id,
        large.manifest.parts[7].doc_id
    );
    assert_eq!(
        pending.entries[0].missing_fragments[0].offsets,
        [MAX_ITEM_SHARD_BYTES as u32 - MAX_ITEM_FRAGMENT_CHUNK_BYTES as u32]
    );
    rig.close().await;
}

#[tokio::test]
async fn sixty_four_unavailable_reads_yield_the_keyset_to_the_next_pending() {
    let mut rig = Rig::open("sqlite::memory:").await;
    let first = operation(&rig.key, 1, 300, 1, &[1]).await;
    seed(&rig.source, &[&first]).await;
    let mut unavailable = operation(&rig.key, 10, 100, 1, &[1]).await;
    // A valid 8-document/64 MiB manifest, with genuinely absent SQL blocks.
    unavailable.manifest.parts = (0..8)
        .map(|index| ItemFragmentMeta {
            doc_id: uuid::Uuid::from_u128(1000 + index).to_string(),
            kind: ItemShardKind::Items,
            allocation_owner: 100,
            bytes: MAX_ITEM_SHARD_BYTES as u32,
            hash: "a".repeat(64),
        })
        .collect();
    unavailable.manifest.created_items.clear();
    unavailable.stage(&rig.source.item_access()).await;
    let ready = operation(&rig.key, 20, 200, 1, &[1]).await;
    seed(&rig.source, &[&ready]).await;
    damage(&rig.source, &rig.key, &first.blocks[0], Damage::Remove).await;
    let (_, state) = rig.step().await.unwrap();
    assert_eq!(rig.trace.reads().len(), 64);
    assert_eq!(
        rig.trace
            .before_sweep()
            .iter()
            .filter(|e| matches!(e, Event::Read(..)))
            .count(),
        1
    );
    assert_eq!(
        &rig.trace.reads()[..2],
        &[(first.id().into(), 0), (first.id().into(), 0)]
    );
    assert!(
        rig.trace.reads()[2..]
            .iter()
            .all(|(id, _)| id == unavailable.id())
    );
    assert_eq!(rig.cursor.pending_after, unavailable.id());
    assert_eq!((state.pending, state.change_head), (3, 0));
    rig.trace.clear();
    let (_, state) = rig.step().await.unwrap();
    assert_eq!(rig.trace.reads(), [(ready.id().into(), 0)]);
    assert_eq!(
        rig.trace.sends(),
        [
            format!("P:{}", unavailable.id()),
            ready.c(0),
            "R:128".into()
        ]
    );
    assert_eq!(prefix(&state.applied_version, 200), 1);
    assert_eq!(state.pending, 2);
    assert!(rig.cursor.pending_after.is_empty());
    rig.close().await;
}

#[tokio::test]
async fn actual_read_metadata_and_storage_errors_propagate_without_sweep_or_next_manifest() {
    for (fault, code) in [
        (Damage::InvalidRead, ErrorCode::InvalidArgument),
        (Damage::Metadata, ErrorCode::DataLoss),
        (Damage::Bytes, ErrorCode::InvalidArgument),
    ] {
        let mut rig = Rig::open("sqlite::memory:").await;
        let first = operation(&rig.key, 10, 100, 1, &[1]).await;
        let next = operation(&rig.key, 20, 100, 2, &[1]).await;
        seed(&rig.source, &[&first, &next]).await;
        // An independently applied command makes the later manifest conflict.
        // Early block failure must be returned first; cross-RPC order is not an
        // atomic-round promise. This does not alter transaction error priority.
        rig.target
            .item_apply(ApplyItems {
                space: rig.key.clone(),
                command_id: next.manifest.command_id.clone(),
                expected_version: None,
                mutations: vec![ItemMutation::Create {
                    types: vec![weft_storage::items::DIRECTORY_TYPE.into()],
                    temp_id: "local".into(),
                    kind: ItemContentKind::Metadata,
                    title: "local".into(),
                    properties: BTreeMap::new(),
                    file: None,
                }],
            })
            .await
            .unwrap();
        damage(&rig.source, &rig.key, &first.blocks[0], fault).await;
        assert_eq!(rig.step().await.unwrap_err().code, code);
        assert_eq!(rig.cursor.through, 1);
        assert!(rig.cursor.pending_after.is_empty());
        assert_eq!(rig.trace.reads(), [(first.id().into(), 0)]);
        assert!(
            !rig.trace
                .events()
                .iter()
                .any(|e| matches!(e, Event::Pending(_) | Event::Recover(_))
                    || matches!(e, Event::Manifest(id) if id == next.id()))
        );
        let stored = rig
            .target
            .item_fragment(GetItemFragment {
                space: rig.key.clone(),
                batch_id: first.id().into(),
                doc_id: first.blocks[0].doc_id.clone(),
                offset: 0,
            })
            .await
            .unwrap();
        assert!(stored.is_none());
        let state = rig.target.item_state(rig.key.clone()).await.unwrap();
        assert_eq!(prefix(&state.applied_version, 100), 0);
        assert_eq!((state.pending, state.change_head), (1, 1));
        let error = rig
            .target
            .item_receive_manifest(ReceiveItemManifest {
                space: rig.key.clone(),
                manifest: next.manifest.clone(),
            })
            .await
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::Aborted);
        rig.close().await;
    }
}

struct DisconnectAfterSixRounds;

impl crate::item_sync::SyncRoundExtension for DisconnectAfterSixRounds {
    fn start(
        &self,
        _: &ItemSpaceKey,
        _: &str,
        _: Option<&str>,
        _: crate::item_sync::SyncPeerOrigin,
    ) -> Box<dyn crate::item_sync::SyncRoundParticipant> {
        Box::new(RoundsLeft(6))
    }
}

struct RoundsLeft(u8);

impl crate::item_sync::SyncRoundParticipant for RoundsLeft {
    fn step<'a>(
        &'a mut self,
        remote: &'a Client,
    ) -> futures::future::BoxFuture<'a, Result<bool, ConnectError>> {
        Box::pin(async move {
            self.0 -= 1;
            if self.0 == 0 {
                remote.lifetime().cancel();
                // Let the outer select observe cancellation before any further RPC.
                std::future::pending::<()>().await;
            }
            Ok(false)
        })
    }
}

#[tokio::test]
async fn reconnect_after_six_rounds_advances_past_shared_history() {
    let mut rig = Rig::open("sqlite::memory:").await;
    for n in 0..96 {
        publish_file(&rig.source, &rig.key, &format!("shared-{n}")).await;
    }
    for _ in 0..6 {
        rig.step().await.unwrap();
    }
    let shared = rig.target.item_state(rig.key.clone()).await.unwrap();
    assert_eq!(shared.change_head, 96);
    assert!(fully_applied(&shared));
    let mut missing = Vec::new();
    for n in 0..512 {
        missing.push(publish_file(&rig.source, &rig.key, &format!("missing-{n}")).await);
    }
    assert_eq!(missing.last().unwrap().state.head, 608);

    rig.target
        .register_sync_extension(Arc::new(DisconnectAfterSixRounds))
        .unwrap();
    let (publish, _) = watch::channel(PeerStatus::default());
    for connection in 0..2 {
        let client = Client::direct(rig.source.clone());
        let stop = CancellationToken::new();
        tokio::time::timeout(
            Duration::from_secs(30),
            cycle_client(
                rig.target.item_access(),
                &client,
                &rig.key,
                &publish,
                &stop,
                (
                    "pair",
                    Some("node"),
                    crate::item_sync::SyncPeerOrigin::StoredRoute,
                ),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(client.lifetime().is_cancelled());
        client.close().await;
        let received = rig.target.item_state(rig.key.clone()).await.unwrap();
        assert_eq!(received.change_head, 96 + connection * 96);
        assert_eq!(received.pending, 0);
    }
    assert_published_file(&rig, &missing[0]).await;
    rig.close().await;
}
