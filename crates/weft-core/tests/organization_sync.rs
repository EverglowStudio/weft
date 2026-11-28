//! Sharded organization contracts over authenticated HTTP and persistent SQLite.
#![cfg(not(target_arch = "wasm32"))]
#[path = "support/organization_http.rs"]
mod fixture;
mod support;
use buffa::Message;
use connectrpc::client::{ClientConfig, HttpClient};
use fixture::*;
use std::{collections::BTreeMap, sync::atomic::Ordering};
use weft_core::{ErrorCode, client::Client, items::*, proto::weft::items::v1 as pb};

fn space() -> ItemSpaceKey {
    support::space(&uuid::Uuid::now_v7().to_string())
}
fn create(temp: &str, kind: ItemContentKind) -> ItemMutation {
    ItemMutation::Create {
        temp_id: temp.into(),
        kind,
        types: match kind {
            ItemContentKind::Metadata => vec![DIRECTORY_TYPE.into()],
            ItemContentKind::Text => vec!["weft:document".into()],
            ItemContentKind::Structured => vec!["weft:message".into()],
            ItemContentKind::File => vec!["weft:file".into()],
        },
        title: temp.into(),
        properties: BTreeMap::new(),
        file: None,
    }
}
fn command(space: &ItemSpaceKey, id: &str, mutations: Vec<ItemMutation>) -> ApplyItems {
    ApplyItems {
        space: space.clone(),
        command_id: id.into(),
        expected_version: None,
        mutations,
    }
}
async fn seed(client: &Client, key: &ItemSpaceKey) -> ItemMutationResult {
    client
        .item_apply(command(
            key,
            "seed",
            vec![
                create("root", ItemContentKind::Metadata),
                create("destination", ItemContentKind::Metadata),
                create("document", ItemContentKind::Text),
                ItemMutation::Link {
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    temp_id: "entry".into(),
                    name: "before".into(),
                    parent: ItemRef::Temp("root".into()),
                    child: ItemRef::Temp("document".into()),
                    order: ItemOrderTarget::End,
                    properties: BTreeMap::new(),
                },
            ],
        ))
        .await
        .unwrap()
}
async fn manifest(client: &Client, key: &ItemSpaceKey, id: &str) -> ItemManifest {
    client
        .item_manifest(GetItemManifest {
            space: key.clone(),
            batch_id: id.into(),
        })
        .await
        .unwrap()
        .unwrap()
}
async fn chunks(client: &Client, manifest: &ItemManifest) -> Vec<ItemFragmentChunk> {
    let mut result = Vec::new();
    for part in &manifest.parts {
        for offset in (0..part.bytes).step_by(MAX_ITEM_FRAGMENT_CHUNK_BYTES) {
            result.push(
                client
                    .item_fragment(GetItemFragment {
                        space: manifest.space.clone(),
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
    result
}
async fn receive(
    client: &Client,
    key: &ItemSpaceKey,
    chunk: ItemFragmentChunk,
) -> ItemFragmentReceipt {
    client
        .item_receive_fragment(ReceiveItemFragment {
            space: key.clone(),
            chunk,
        })
        .await
        .unwrap()
}
async fn pending(client: &Client, key: &ItemSpaceKey) -> ItemPendingPage {
    client
        .item_pending(PendingItems {
            space: key.clone(),
            after: String::new(),
            limit: MAX_ITEM_PAGE,
        })
        .await
        .unwrap()
}
async fn changes(
    client: &Client,
    key: &ItemSpaceKey,
    epoch: Option<String>,
    after: u64,
) -> ItemChangePage {
    client
        .item_changes(PageItems {
            space: key.clone(),
            epoch,
            after,
            limit: MAX_ITEM_PAGE,
        })
        .await
        .unwrap()
}

async fn deliver(from: &Client, to: &Client, key: &ItemSpaceKey, batch: &str) {
    let m = manifest(from, key, batch).await;
    for fragment in chunks(from, &m).await {
        receive(to, key, fragment).await;
    }
    let ack = to
        .item_receive_manifest(ReceiveItemManifest {
            space: key.clone(),
            manifest: m,
        })
        .await
        .unwrap();
    assert!(ack.receipts[0].applied);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn item_intent_receipts_survive_connect_retries_and_manifest_replication() {
    let source = Node::open("sqlite::memory:").await;
    let target = Node::open("sqlite::memory:").await;
    let left = source.client();
    let right = target.client();
    let key = space();
    let make = QueryItemIntent {
        space: key.clone(),
        command_id: "create".into(),
        intent: ItemCommandIntent {
            operation: "create".into(),
            content_digest: [1; 32],
        },
    };
    assert!(
        left.item_replay_intent(make.clone())
            .await
            .unwrap()
            .is_none()
    );
    let new = ApplyItemIntent {
        command: command(
            &key,
            "create",
            vec![create("result", ItemContentKind::Metadata)],
        ),
        intent: make.intent.clone(),
        outcome: vec![],
    };
    let first = left.item_apply_intent(new.clone()).await.unwrap();
    let id = &first.mutation.created_items["result"];
    let mut replan = new;
    replan.command.expected_version = Some(vec![]);
    replan.command.mutations.clear();
    replan.outcome = id.as_bytes().to_vec();
    let replay = left.item_apply_intent(replan).await.unwrap();
    assert!(replay.mutation.receipt.duplicate);
    assert_eq!(replay.mutation.created_items, first.mutation.created_items);
    assert!(replay.outcome.is_empty());
    deliver(&left, &right, &key, &first.mutation.receipt.batch_id).await;
    let received = right
        .item_replay_intent(make.clone())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        received.mutation.created_items,
        first.mutation.created_items
    );

    let rename = QueryItemIntent {
        command_id: "rename".into(),
        intent: ItemCommandIntent {
            operation: "rename".into(),
            content_digest: *blake3::hash(id.as_bytes()).as_bytes(),
        },
        ..make.clone()
    };
    let mut bytes = vec![0xa5; MAX_ITEM_INTENT_OUTCOME_BYTES];
    bytes[..id.len()].copy_from_slice(id.as_bytes());
    let update = left
        .item_apply_intent(ApplyItemIntent {
            command: command(
                &key,
                &rename.command_id,
                vec![ItemMutation::SetTitle {
                    item: ItemRef::Id(id.clone()),
                    title: "renamed".into(),
                }],
            ),
            intent: rename.intent.clone(),
            outcome: bytes.clone(),
        })
        .await
        .unwrap();
    let m = manifest(&left, &key, &update.mutation.receipt.batch_id).await;
    assert_eq!(m.command_outcome, bytes);
    let parts = chunks(&left, &m).await;
    right
        .item_receive_manifest(ReceiveItemManifest {
            space: key.clone(),
            manifest: m,
        })
        .await
        .unwrap();
    assert_eq!(
        right
            .item_replay_intent(rename.clone())
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    for part in parts {
        receive(&right, &key, part).await;
    }
    let received = right
        .item_replay_intent(rename.clone())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(received.outcome, bytes);
    assert_eq!(
        received.mutation.receipt.batch_id,
        update.mutation.receipt.batch_id
    );
    let json = pb::ItemServiceClient::new(
        HttpClient::plaintext(),
        ClientConfig::new(target.url.parse().unwrap())
            .json()
            .with_default_header("authorization", format!("Bearer {TOKEN}")),
    );
    let query = pb::ReplayIntentRequest {
        space: Some(wire_space(&key)).into(),
        command_id: rename.command_id.clone(),
        intent: Some(rename.intent.clone().into()).into(),
        ..Default::default()
    };
    let response = json
        .replay_intent(query.clone())
        .await
        .unwrap()
        .into_owned();
    assert_eq!(
        Option::<ItemIntentResult>::try_from(response).unwrap(),
        Some(received)
    );
    let mut wrong = query;
    wrong.intent.as_option_mut().unwrap().content_digest.pop();
    assert_eq!(
        json.replay_intent(wrong).await.unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    let json_noop = pb::ApplyRequest {
        space: Some(wire_space(&key)).into(),
        command_id: "unchanged".into(),
        intent: Some(make.intent.clone().into()).into(),
        mutations_json: "[]".into(),
        outcome: id.as_bytes().to_vec(),
        ..Default::default()
    };
    let ack = json.apply(json_noop.clone()).await.unwrap().into_owned();
    let noop = ItemIntentResult::try_from(ack).unwrap();
    assert_eq!(noop.outcome, id.as_bytes());
    assert_eq!(noop.mutation.receipt.sequence, 0);
    let query_noop = QueryItemIntent {
        command_id: "unchanged".into(),
        ..make
    };
    assert!(
        left.item_replay_intent(query_noop.clone())
            .await
            .unwrap()
            .is_none()
    );
    let found = right.item_replay_intent(query_noop).await.unwrap().unwrap();
    assert_eq!(
        found.mutation.receipt.batch_id,
        noop.mutation.receipt.batch_id
    );
    assert_eq!(found.outcome, noop.outcome);
    let mut unbound = json_noop;
    unbound.intent.take();
    assert_eq!(
        json.apply(unbound).await.unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    left.close().await;
    right.close().await;
    source.close().await;
    target.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn offline_types_and_properties_converge_over_connect_and_rebuild() {
    let source = Node::open("sqlite::memory:").await;
    let target = Node::open("sqlite::memory:").await;
    let left = source.client();
    let right = target.client();
    let key = space();
    let types: Vec<_> = (1..=63).map(|i| format!("type-{i:02}")).collect();
    let initial = ItemMutation::Create {
        temp_id: "item".into(),
        kind: ItemContentKind::Metadata,
        title: "shared".into(),
        types,
        properties: Default::default(),
        file: None,
    };
    let seed = left
        .item_apply(command(&key, "seed", vec![initial]))
        .await
        .unwrap();
    deliver(&left, &right, &key, &seed.receipt.batch_id).await;
    let item_id = seed.created_items["item"].clone();
    let item = ItemRef::Id(item_id.clone());
    let add = |type_id: &str| ItemMutation::AddType {
        item: item.clone(),
        type_id: type_id.into(),
    };
    let set = |key: &str, size: usize| ItemMutation::SetProperty {
        item: item.clone(),
        key: key.into(),
        value: Some("x".repeat(size).into()),
    };
    let a = left
        .item_apply(command(&key, "a", vec![add("type-64"), set("a", 9000)]))
        .await
        .unwrap();
    let b = right
        .item_apply(command(&key, "b", vec![add("type-65"), set("b", 9000)]))
        .await
        .unwrap();
    deliver(&left, &right, &key, &a.receipt.batch_id).await;
    deliver(&right, &left, &key, &b.receipt.batch_id).await;
    let read = GetItem {
        space: key.clone(),
        item_id,
    };
    let expected: Vec<_> = (1..=65).map(|i| format!("type-{i:02}")).collect();
    let properties = BTreeMap::from([
        ("a".into(), "x".repeat(9000).into()),
        ("b".into(), "x".repeat(9000).into()),
    ]);
    for client in [&left, &right] {
        let merged = client.item_get(read.clone()).await.unwrap();
        assert_eq!(merged.summary.types, expected);
        assert_eq!(merged.properties, properties);
        assert_eq!(client.item_rebuild(key.clone()).await.unwrap().pending, 0);
        assert_eq!(client.item_get(read.clone()).await.unwrap(), merged);
        for (command_id, grow) in [
            ("grow-types", add("type-66")),
            ("grow-property", set("a", 9001)),
        ] {
            let error = client
                .item_apply(command(&key, command_id, vec![grow]))
                .await
                .unwrap_err();
            assert_eq!(error.code, ErrorCode::ResourceExhausted);
        }
    }
    let shrink = left
        .item_apply(command(
            &key,
            "shrink",
            vec![
                ItemMutation::RemoveType {
                    item: item.clone(),
                    type_id: "type-01".into(),
                },
                set("a", 8999),
                ItemMutation::SetProperty {
                    item: item.clone(),
                    key: "b".into(),
                    value: None,
                },
            ],
        ))
        .await
        .unwrap();
    deliver(&left, &right, &key, &shrink.receipt.batch_id).await;
    let remaining = left.item_get(read.clone()).await.unwrap();
    assert_eq!(remaining.summary.types, expected[1..]);
    assert_eq!(
        remaining.properties,
        BTreeMap::from([("a".into(), "x".repeat(8999).into())])
    );
    assert_eq!(right.item_get(read).await.unwrap(), remaining);
    left.close().await;
    right.close().await;
    source.close().await;
    target.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reordered_fragments_dependencies_reopen_and_atomic_applied_journal() {
    let directory = tempfile::tempdir().unwrap();
    let database = format!(
        "sqlite:{}",
        directory.path().join("destination.db").display()
    );
    reordered_contract("sqlite::memory:", &database).await;
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires two explicitly provisioned isolated PostgreSQL databases"]
async fn postgres_reordered_fragments_dependencies_reopen_and_atomic_applied_journal() {
    let source = std::env::var("WEFT_TEST_SOURCE_DATABASE_URL")
        .expect("isolated source PostgreSQL URL required");
    let target = std::env::var("WEFT_TEST_DATABASE_URL")
        .expect("isolated destination PostgreSQL URL required");
    assert!(
        source != target,
        "source and destination must use separate isolated databases"
    );
    assert!(
        source.starts_with("postgres") && target.starts_with("postgres"),
        "PostgreSQL fixtures are required"
    );
    weft_core::service::Owner::migrate(&source).await.unwrap();
    weft_core::service::Owner::migrate(&target).await.unwrap();
    reordered_contract(&source, &target).await;
}

async fn reordered_contract(source_database: &str, database: &str) {
    let source = Node::open(source_database).await;
    let target = Node::open(database).await;
    let left = source.client();
    let right = target.client();
    let key = space();
    let seed = seed(&left, &key).await;
    let moved = left
        .item_apply(command(
            &key,
            "move",
            vec![
                ItemMutation::MoveEdge {
                    edge_id: seed.created_edges["entry"].clone(),
                    parent: ItemRef::Id(seed.created_items["destination"].clone()),
                    order: ItemOrderTarget::Start,
                },
                ItemMutation::SetEdgeName {
                    edge_id: seed.created_edges["entry"].clone(),
                    name: "after".into(),
                },
            ],
        ))
        .await
        .unwrap();
    let mut noop = command(
        &key,
        "noop-order",
        vec![ItemMutation::ReorderEdge {
            edge_id: seed.created_edges["entry"].clone(),
            order: ItemOrderTarget::End,
        }],
    );
    noop.expected_version = Some(moved.state.applied_version.clone());
    let unchanged = left.item_apply(noop.clone()).await.unwrap();
    assert!(unchanged.receipt.durable && unchanged.receipt.applied && !unchanged.receipt.duplicate);
    assert_eq!(unchanged.receipt.sequence, 0);
    assert_eq!(unchanged.state, moved.state);
    let retry = left.item_apply(noop).await.unwrap();
    assert!(retry.receipt.duplicate && retry.receipt.durable && retry.receipt.applied);
    assert_eq!(retry.receipt.batch_id, unchanged.receipt.batch_id);
    assert_eq!(retry.receipt.sequence, 0);
    assert_eq!(retry.state, moved.state);
    assert!(
        left.item_manifest(GetItemManifest {
            space: key.clone(),
            batch_id: unchanged.receipt.batch_id,
        })
        .await
        .unwrap()
        .is_none()
    );
    let tail = left
        .item_page(PageItems {
            space: key.clone(),
            epoch: Some(moved.state.epoch.clone()),
            after: moved.state.head,
            limit: MAX_ITEM_PAGE,
        })
        .await
        .unwrap();
    assert!(tail.entries.is_empty() && !tail.has_more);
    assert_eq!(tail.through, moved.state.head);
    assert!(
        changes(
            &left,
            &key,
            Some(moved.state.epoch.clone()),
            moved.state.change_head
        )
        .await
        .entries
        .is_empty()
    );
    assert!(pending(&left, &key).await.entries.is_empty());
    let first = manifest(&left, &key, &seed.receipt.batch_id).await;
    let second = manifest(&left, &key, &moved.receipt.batch_id).await;
    assert!(first.parts.iter().any(|v| v.kind == ItemShardKind::Items));
    assert!(first.parts.iter().any(|v| v.kind == ItemShardKind::Entries));
    assert!(second.dependencies.contains(&first.batch_id));
    let epoch = right.item_state(key.clone()).await.unwrap().epoch;
    let second_chunks = chunks(&left, &second).await;
    for chunk in second_chunks.iter().rev() {
        let ack = receive(&right, &key, chunk.clone()).await;
        assert!(ack.durable && ack.operation.is_none());
    }
    assert!(pending(&right, &key).await.entries[0].missing_manifest);
    // Orphan blocks are already transferable before their manifest is available.
    let orphan = &second_chunks[0];
    assert_eq!(
        right
            .item_fragment(GetItemFragment {
                space: key.clone(),
                batch_id: orphan.batch_id.clone(),
                doc_id: orphan.doc_id.clone(),
                offset: orphan.offset,
            })
            .await
            .unwrap()
            .as_ref(),
        Some(orphan)
    );
    let ack = right
        .item_receive_manifest(ReceiveItemManifest {
            space: key.clone(),
            manifest: second.clone(),
        })
        .await
        .unwrap();
    assert!(ack.receipts[0].durable && !ack.receipts[0].applied);
    assert_eq!(ack.receipts[0].sequence, 1);
    assert_eq!(ack.state.change_head, 0);
    assert!(
        pending(&right, &key).await.entries[0]
            .missing_dependencies
            .contains(&first.batch_id)
    );
    let ack = right
        .item_receive_manifest(ReceiveItemManifest {
            space: key.clone(),
            manifest: first.clone(),
        })
        .await
        .unwrap();
    assert!(!ack.receipts[0].durable && !ack.receipts[0].applied);
    assert_eq!(ack.state.head, 2);
    let first_chunks = chunks(&left, &first).await;
    let item_doc = &first
        .parts
        .iter()
        .find(|p| p.kind == ItemShardKind::Items)
        .unwrap()
        .doc_id;
    for chunk in first_chunks.iter().filter(|v| &v.doc_id == item_doc) {
        receive(&right, &key, chunk.clone()).await;
    }
    let hidden = right
        .item_get(GetItem {
            space: key.clone(),
            item_id: seed.created_items["document"].clone(),
        })
        .await
        .unwrap_err();
    assert_eq!(hidden.code, ErrorCode::NotFound);
    assert_eq!(changes(&right, &key, None, 0).await.through, 0);
    let missing = pending(&right, &key).await;
    right.close().await;
    target.close().await;
    let reopened = Node::open(database).await;
    let right = reopened.client();
    assert_eq!(right.item_state(key.clone()).await.unwrap().epoch, epoch);
    assert_eq!(pending(&right, &key).await, missing);
    for chunk in first_chunks
        .into_iter()
        .rev()
        .filter(|v| &v.doc_id != item_doc)
    {
        receive(&right, &key, chunk).await;
    }
    let state = right
        .item_recover(RecoverItems {
            space: key.clone(),
            limit: MAX_ITEM_RECOVERY_OPERATIONS,
        })
        .await
        .unwrap();
    assert_eq!(state.pending, 0);
    assert_eq!(state.applied_version, moved.state.applied_version);
    assert_eq!(
        (
            state.head,
            state.change_head,
            state.item_count,
            state.edge_count
        ),
        (2, 2, 3, 1)
    );
    let journal = changes(&right, &key, Some(epoch.clone()), 0).await;
    assert_eq!(
        journal
            .entries
            .iter()
            .map(|v| v.batch_id.as_str())
            .collect::<Vec<_>>(),
        [first.batch_id.as_str(), second.batch_id.as_str()]
    );
    assert_eq!(
        changes(&right, &key, Some(epoch), 1).await.entries[0].batch_id,
        second.batch_id
    );
    let rows = right
        .item_children(ListItems {
            space: key.clone(),
            item_id: Some(seed.created_items["destination"].clone()),
            after: String::new(),
            limit: 10,
        })
        .await
        .unwrap();
    assert_eq!(rows.entries.len(), 1);
    let edge = rows.entries[0].edge.as_ref().unwrap();
    assert_eq!(edge.id, seed.created_edges["entry"]);
    assert_eq!(edge.name, "after");
    let body = right
        .item_body_get(ItemBodyKey {
            space: key.clone(),
            item_id: seed.created_items["document"].clone(),
        })
        .await
        .unwrap();
    assert_eq!(body.state.availability, ItemBodyAvailability::NotLoaded);
    let duplicate = receive(&right, &key, orphan.clone()).await;
    assert!(duplicate.duplicate && duplicate.durable && duplicate.operation.unwrap().applied);
    let mut conflict = orphan.clone();
    conflict.bytes[0] ^= 1;
    assert_eq!(
        right
            .item_receive_fragment(ReceiveItemFragment {
                space: key.clone(),
                chunk: conflict
            })
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    let mut conflict = second.clone();
    conflict.command_digest[0] ^= 1;
    assert_eq!(
        right
            .item_receive_manifest(ReceiveItemManifest {
                space: key.clone(),
                manifest: conflict
            })
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    let mut wrong_space = second;
    wrong_space.space = space();
    assert_eq!(
        right
            .item_receive_manifest(ReceiveItemManifest {
                space: key.clone(),
                manifest: wrong_space
            })
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(right.item_state(key).await.unwrap().change_head, 2);
    left.close().await;
    right.close().await;
    source.close().await;
    reopened.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lost_manifest_and_fragment_acks_replay_only_durable_sql_facts() {
    let source = Node::open("sqlite::memory:").await;
    let target = Node::open("sqlite::memory:").await;
    let proxy = Proxy::open(&target.url).await;
    let left = source.client();
    let right = proxy.client();
    let key = space();
    let created = left
        .item_apply(command(
            &key,
            "one",
            vec![create("folder", ItemContentKind::Metadata)],
        ))
        .await
        .unwrap();
    let manifest = manifest(&left, &key, &created.receipt.batch_id).await;
    *proxy.faults.drop_ack.lock().unwrap() = Some("/ReceiveManifest");
    let request = ReceiveItemManifest {
        space: key.clone(),
        manifest: manifest.clone(),
    };
    assert!(right.item_receive_manifest(request.clone()).await.is_err());
    let persisted = target.owner.item_state(key.clone()).await.unwrap();
    assert_eq!(
        (persisted.head, persisted.change_head, persisted.pending),
        (1, 0, 1)
    );
    let replay = right.item_receive_manifest(request).await.unwrap();
    assert!(replay.receipts[0].duplicate && !replay.receipts[0].durable);
    let blocks = chunks(&left, &manifest).await;
    assert_eq!(blocks.len(), 1);
    *proxy.faults.drop_ack.lock().unwrap() = Some("/ReceiveFragment");
    let request = ReceiveItemFragment {
        space: key.clone(),
        chunk: blocks[0].clone(),
    };
    assert!(right.item_receive_fragment(request.clone()).await.is_err());
    let persisted = target.owner.item_state(key.clone()).await.unwrap();
    assert_eq!(
        (
            persisted.head,
            persisted.change_head,
            persisted.pending,
            persisted.item_count
        ),
        (1, 1, 0, 1)
    );
    let replay = right.item_receive_fragment(request).await.unwrap();
    assert!(replay.duplicate && replay.durable && replay.operation.unwrap().applied);
    assert_eq!(changes(&right, &key, None, 0).await.entries.len(), 1);
    assert_eq!(proxy.faults.dropped.load(Ordering::SeqCst), 2);
    left.close().await;
    right.close().await;
    proxy.close().await;
    source.close().await;
    target.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pairing_resumes_old_sequence_blocks_and_concurrent_writers_after_close() {
    let directory = tempfile::tempdir().unwrap();
    let database = format!("sqlite:{}", directory.path().join("pair.db").display());
    let source = Node::open("sqlite::memory:").await;
    let proxy = Proxy::open(&source.url).await;
    let target = Node::open(&database).await;
    let left = source.client();
    let key = space();
    seed(&left, &key).await;
    proxy.faults.remaining_fragments.store(1, Ordering::SeqCst);
    target
        .owner
        .item_pair(pair(&proxy.url, &key))
        .await
        .unwrap();
    tokio::time::timeout(WAIT, async {
        while proxy.faults.blocked.load(Ordering::SeqCst) == 0
            || proxy.faults.body_header_calls.load(Ordering::Relaxed) == 0
        {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let before = target.owner.item_state(key.clone()).await.unwrap();
    assert_eq!((before.head, before.change_head, before.pending), (1, 0, 1));
    target.close().await;
    proxy
        .faults
        .remaining_fragments
        .store(usize::MAX, Ordering::SeqCst);
    let reopened = Node::open(&database).await;
    let right = reopened.client();
    let (local, remote) = tokio::join!(
        right.item_apply(command(
            &key,
            "local",
            vec![create("local", ItemContentKind::Metadata)]
        )),
        left.item_apply(command(
            &key,
            "remote",
            vec![create("remote", ItemContentKind::Metadata)]
        )),
    );
    let local = local.unwrap();
    let remote = remote.unwrap();
    assert_ne!(local.state.peer_id, remote.state.peer_id);
    let state = converged(&source.owner, &reopened.owner, &key, 5).await;
    assert_eq!(
        state.applied_version.iter().map(|v| v.counter).sum::<u32>(),
        3
    );
    let state = right.item_state(key.clone()).await.unwrap();
    assert_eq!(state.epoch, before.epoch);
    assert_eq!((state.head, state.change_head), (3, 3));
    assert_eq!(
        changes(&right, &key, Some(before.epoch), before.change_head)
            .await
            .entries
            .len(),
        3
    );
    assert!(
        proxy.faults.body_header_calls.load(Ordering::Relaxed) > 0,
        "the complete pairing must retain header discovery"
    );
    assert_eq!(
        proxy.faults.body_payload_calls.load(Ordering::Relaxed),
        0,
        "organization recovery must not transfer unselected body payloads"
    );
    assert!(proxy.faults.max_request.load(Ordering::Relaxed) <= MAX_ITEM_MESSAGE);
    left.close().await;
    right.close().await;
    reopened.close().await;
    proxy.close().await;
    source.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_inflight_fragment_wait_does_not_undo_its_commit() {
    let source = Node::open("sqlite::memory:").await;
    let target = Node::open("sqlite::memory:").await;
    let proxy = Proxy::open(&target.url).await;
    let left = source.client();
    let right = proxy.client();
    let key = space();
    let created = left
        .item_apply(command(
            &key,
            "one",
            vec![create("folder", ItemContentKind::Metadata)],
        ))
        .await
        .unwrap();
    let manifest = manifest(&left, &key, &created.receipt.batch_id).await;
    right
        .item_receive_manifest(ReceiveItemManifest {
            space: key.clone(),
            manifest: manifest.clone(),
        })
        .await
        .unwrap();
    let chunk = chunks(&left, &manifest).await.remove(0);
    proxy.faults.pause_ack.store(1, Ordering::SeqCst);
    let sending = right.clone();
    let request = ReceiveItemFragment {
        space: key.clone(),
        chunk,
    };
    let replay = request.clone();
    let task = tokio::spawn(async move { sending.item_receive_fragment(request).await });
    tokio::time::timeout(WAIT, proxy.faults.paused.notified())
        .await
        .unwrap();
    assert_eq!(
        target
            .owner
            .item_state(key.clone())
            .await
            .unwrap()
            .change_head,
        1
    );
    tokio::time::timeout(WAIT, right.close()).await.unwrap();
    assert!(
        tokio::time::timeout(WAIT, task)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    proxy.faults.release.notify_one();
    let reopened_client = target.client();
    assert!(
        reopened_client
            .item_receive_fragment(replay)
            .await
            .unwrap()
            .duplicate
    );
    assert_eq!(
        changes(&reopened_client, &key, None, 0).await.entries.len(),
        1
    );
    reopened_client.close().await;
    left.close().await;
    proxy.close().await;
    target.close().await;
    source.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn empty_database_epochs_reject_old_journal_and_change_cursors() {
    let first = Node::open("sqlite::memory:").await;
    let second = Node::open("sqlite::memory:").await;
    let left = first.client();
    let right = second.client();
    let key = space();
    let a = left.item_state(key.clone()).await.unwrap();
    let b = right.item_state(key.clone()).await.unwrap();
    assert_ne!(a.epoch, b.epoch);
    right
        .item_apply(command(
            &key,
            "one",
            vec![create("folder", ItemContentKind::Metadata)],
        ))
        .await
        .unwrap();
    for epoch in [None, Some(a.epoch)] {
        let request = PageItems {
            space: key.clone(),
            epoch,
            after: 1,
            limit: 1,
        };
        assert_eq!(
            right.item_page(request.clone()).await.unwrap_err().code,
            ErrorCode::InvalidArgument
        );
        assert_eq!(
            right.item_changes(request).await.unwrap_err().code,
            ErrorCode::InvalidArgument
        );
    }
    let request = PageItems {
        space: key,
        epoch: Some(b.epoch),
        after: 1,
        limit: 1,
    };
    assert!(
        right
            .item_page(request.clone())
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    assert!(
        right
            .item_changes(request)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    left.close().await;
    right.close().await;
    first.close().await;
    second.close().await;
}

fn random_text(seed: u64, bytes: usize) -> String {
    let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut n = seed;
    (0..bytes)
        .map(|_| {
            n ^= n << 13;
            n ^= n >> 7;
            n ^= n << 17;
            alphabet[(n % 64) as usize] as char
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multi_megabyte_native_fragment_uses_bounded_protobuf_and_json_blocks() {
    let source = Node::open("sqlite::memory:").await;
    let target = Node::open("sqlite::memory:").await;
    let left = source.client();
    let right = target.client();
    let key = space();
    let mutations = (0..240)
        .map(|index| ItemMutation::Create {
            temp_id: format!("item-{index}"),
            kind: ItemContentKind::Metadata,
            types: vec![DIRECTORY_TYPE.into()],
            title: format!("item-{index}"),
            properties: BTreeMap::from([(
                "metadata".into(),
                serde_json::Value::String(random_text(index + 1, 15 * 1024)),
            )]),
            file: None,
        })
        .collect();
    let result = left
        .item_apply(command(&key, "large", mutations))
        .await
        .unwrap();
    let manifest = manifest(&left, &key, &result.receipt.batch_id).await;
    assert!(
        manifest
            .parts
            .iter()
            .map(|v| v.bytes as usize)
            .sum::<usize>()
            > 2 * 1024 * 1024
    );
    let json = pb::ItemServiceClient::new(
        HttpClient::plaintext(),
        ClientConfig::new(target.url.parse().unwrap())
            .json()
            .with_default_header("authorization", format!("Bearer {TOKEN}"))
            .with_default_max_message_size(MAX_ITEM_MESSAGE)
            .with_default_element_memory_limit(MAX_ITEM_MESSAGE * 2),
    );
    json.receive_manifest(pb::ReceiveManifestRequest {
        space: Some(wire_space(&key)).into(),
        manifest: Some(manifest.clone().try_into().unwrap()).into(),
        schema_version: ITEM_ORGANIZATION_SCHEMA_VERSION,
        ..Default::default()
    })
    .await
    .unwrap();
    let mut count = 0;
    for part in &manifest.parts {
        for offset in (0..part.bytes).step_by(MAX_ITEM_FRAGMENT_CHUNK_BYTES) {
            let chunk = left
                .item_fragment(GetItemFragment {
                    space: key.clone(),
                    batch_id: manifest.batch_id.clone(),
                    doc_id: part.doc_id.clone(),
                    offset,
                })
                .await
                .unwrap()
                .unwrap();
            assert!(chunk.bytes.len() <= 256 * 1024);
            let wire = pb::ReceiveFragmentRequest {
                space: Some(wire_space(&key)).into(),
                chunk: Some(chunk.try_into().unwrap()).into(),
                schema_version: ITEM_ORGANIZATION_SCHEMA_VERSION,
                ..Default::default()
            };
            assert!(wire.encode_to_vec().len() <= MAX_ITEM_MESSAGE);
            assert!(serde_json::to_vec(&wire).unwrap().len() <= MAX_ITEM_MESSAGE);
            let response = json.receive_fragment(wire).await.unwrap().into_owned();
            assert!(response.durable);
            count += 1;
        }
    }
    assert!(count > 8);
    let state = right.item_state(key.clone()).await.unwrap();
    assert_eq!(
        (state.item_count, state.change_head, state.pending),
        (240, 1, 0)
    );
    assert_eq!(state.applied_version, result.state.applied_version);
    let wire = json
        .page(pb::PageRequest {
            space: Some(wire_space(&key)).into(),
            limit: 128,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(serde_json::to_vec(&wire).unwrap().len() <= MAX_ITEM_MESSAGE);
    assert_eq!(wire.entries.len(), 1);
    left.close().await;
    right.close().await;
    source.close().await;
    target.close().await;
}
