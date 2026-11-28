#![cfg(not(target_arch = "wasm32"))]

use loro::{ExportMode, LoroDoc};
use std::collections::BTreeMap;
use weft_storage::{Store, items::*};

fn key() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "order-test".into(),
        workspace_id: "space".into(),
    }
}
fn create(name: &str) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        kind: ItemContentKind::Metadata,
        types: vec![DIRECTORY_TYPE.into()],
        title: name.into(),
        properties: BTreeMap::new(),

        file: None,
    }
}
fn link(name: &str, parent: ItemRef, child: ItemRef, order: ItemOrderTarget) -> ItemMutation {
    ItemMutation::Link {
        relation: DIRECTORY_RELATION.into(),
        types: vec![],
        name: name.into(),
        temp_id: name.into(),
        parent,
        child,
        properties: BTreeMap::new(),
        order,
    }
}
fn reorder(id: &str, order: ItemOrderTarget) -> ItemMutation {
    ItemMutation::ReorderEdge {
        edge_id: id.into(),
        order,
    }
}
fn temp(name: &str) -> ItemRef {
    ItemRef::Temp(name.into())
}
fn id(name: &str) -> ItemRef {
    ItemRef::Id(name.into())
}
async fn list(store: &Store, parent: &str, page_size: u32) -> Vec<ItemEdge> {
    let mut after = String::new();
    let mut edges = Vec::new();
    loop {
        let page = store
            .item_children(&key(), Some(parent), &after, page_size)
            .await
            .unwrap();
        edges.extend(page.entries.into_iter().map(|e| e.edge.unwrap()));
        if !page.has_more {
            break;
        }
        assert_ne!(after, page.through);
        after = page.through;
        assert!(edges.len() < 1000);
    }
    edges
}
fn ids(edges: &[ItemEdge]) -> Vec<String> {
    edges.iter().map(|e| e.id.clone()).collect()
}

#[tokio::test]
async fn local_order_is_per_edge_atomic_and_persistent() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("order.db").display()
    );
    let store = Store::open(&url).await.unwrap();
    let seed = store
        .item_mutate(
            &key(),
            "seed",
            None,
            &[
                create("p"),
                create("q"),
                create("a"),
                create("b"),
                create("c"),
                link("a", temp("p"), temp("a"), ItemOrderTarget::End),
                link("b", temp("p"), temp("b"), ItemOrderTarget::End),
                link("c", temp("p"), temp("c"), ItemOrderTarget::End),
                link("qa", temp("q"), temp("a"), ItemOrderTarget::End),
                link("qc", temp("q"), temp("c"), ItemOrderTarget::End),
            ],
        )
        .await
        .unwrap();
    let p = &seed.created_items["p"];
    let q = &seed.created_items["q"];
    let a = &seed.created_edges["a"];
    let b = &seed.created_edges["b"];
    let c = &seed.created_edges["c"];
    let other = list(&store, q, 1).await;
    assert_eq!(ids(&list(&store, p, 1).await), [a, b, c].map(Clone::clone));

    let command = [reorder(c, ItemOrderTarget::Start)];
    let moved = store
        .item_mutate(&key(), "move", None, &command)
        .await
        .unwrap();
    assert_eq!(ids(&list(&store, p, 2).await), [c, a, b].map(Clone::clone));
    let duplicate = store
        .item_mutate(&key(), "move", None, &command)
        .await
        .unwrap();
    assert!(duplicate.receipt.duplicate);
    assert_eq!(duplicate.state, moved.state);
    let noop = store
        .item_mutate(
            &key(),
            "noop",
            None,
            &[reorder(c, ItemOrderTarget::Before { edge_id: c.clone() })],
        )
        .await
        .unwrap();
    assert_eq!(noop.state.applied_version, moved.state.applied_version);
    assert_eq!(list(&store, q, 1).await, other);

    store
        .item_mutate(
            &key(),
            "after",
            None,
            &[reorder(c, ItemOrderTarget::After { edge_id: a.clone() })],
        )
        .await
        .unwrap();
    assert_eq!(ids(&list(&store, p, 1).await), [a, c, b].map(Clone::clone));
    let parallel = store
        .item_mutate(
            &key(),
            "insert",
            None,
            &[link(
                "parallel",
                id(p),
                id(&seed.created_items["a"]),
                ItemOrderTarget::Before { edge_id: c.clone() },
            )],
        )
        .await
        .unwrap();
    let parallel = &parallel.created_edges["parallel"];
    assert_eq!(
        ids(&list(&store, p, 1).await),
        [a, parallel, c, b].map(Clone::clone)
    );
    store
        .item_mutate(&key(), "end", None, &[reorder(a, ItemOrderTarget::End)])
        .await
        .unwrap();
    let ordered = list(&store, p, 1).await;
    assert_eq!(ids(&ordered), [parallel, c, b, a].map(Clone::clone));

    let before = store.item_state(&key()).await.unwrap();
    for (name, target, expected) in [
        (
            "cross",
            ItemOrderTarget::Before {
                edge_id: seed.created_edges["qa"].clone(),
            },
            ItemError::InvalidMutation,
        ),
        (
            "missing",
            ItemOrderTarget::After {
                edge_id: uuid::Uuid::now_v7().to_string(),
            },
            ItemError::NotFound,
        ),
    ] {
        assert_eq!(
            store
                .item_mutate(
                    &key(),
                    name,
                    None,
                    &[
                        ItemMutation::SetTitle {
                            item: id(p),
                            title: "must roll back".into()
                        },
                        reorder(c, target),
                    ]
                )
                .await,
            Err(expected)
        );
        assert_eq!(store.item_state(&key()).await.unwrap(), before);
        assert_eq!(
            store
                .item_get(&key(), p)
                .await
                .unwrap()
                .unwrap()
                .summary
                .title,
            "p"
        );
    }
    store
        .item_mutate(
            &key(),
            "hide",
            None,
            &[ItemMutation::Unlink { edge_id: c.clone() }],
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .item_mutate(
                &key(),
                "hidden-anchor",
                None,
                &[reorder(a, ItemOrderTarget::Before { edge_id: c.clone() })]
            )
            .await,
        Err(ItemError::NotFound)
    );
    store
        .item_mutate(
            &key(),
            "restore",
            None,
            &[ItemMutation::RestoreEdge { edge_id: c.clone() }],
        )
        .await
        .unwrap();
    assert_eq!(list(&store, p, 1).await, ordered);
    store.item_rebuild(&key()).await.unwrap();
    assert_eq!(list(&store, p, 1).await, ordered);
    store.close().await.unwrap();
    let reopened = Store::open(&url).await.unwrap();
    assert_eq!(list(&reopened, p, 2).await, ordered);
    assert_eq!(list(&reopened, q, 1).await, other);
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn self_anchor_noops_keep_durable_identity_without_journal_versions() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("noop.db").display());
    let store = Store::open(&url).await.unwrap();
    let seed = store
        .item_mutate(
            &key(),
            "seed",
            None,
            &[
                create("p"),
                create("c"),
                link("entry", temp("p"), temp("c"), ItemOrderTarget::End),
            ],
        )
        .await
        .unwrap();
    let edge = &seed.created_edges["entry"];
    let state = store.item_state(&key()).await.unwrap();
    let mut receipts = Vec::new();
    for (command, order) in [
        (
            "noop-before",
            ItemOrderTarget::Before {
                edge_id: edge.clone(),
            },
        ),
        (
            "noop-after",
            ItemOrderTarget::After {
                edge_id: edge.clone(),
            },
        ),
    ] {
        let mutations = [reorder(edge, order)];
        let result = store
            .item_mutate(&key(), command, Some(&state.applied_version), &mutations)
            .await
            .unwrap();
        assert_eq!(result.state, state);
        assert!(result.receipt.durable && result.receipt.applied);
        assert!(!result.receipt.duplicate);
        assert_eq!(result.receipt.sequence, 0);
        assert!(result.created_items.is_empty() && result.created_edges.is_empty());
        let retry = store
            .item_mutate(&key(), command, Some(&state.applied_version), &mutations)
            .await
            .unwrap();
        assert_eq!(retry.state, state);
        assert_eq!(
            retry.receipt,
            ItemBatchReceipt {
                duplicate: true,
                ..result.receipt.clone()
            }
        );
        assert!(
            store
                .item_manifest(&key(), &result.receipt.batch_id)
                .await
                .unwrap()
                .is_none()
        );
        receipts.push((command, mutations, result.receipt));
    }
    let manifest = store
        .item_manifest(&key(), &seed.receipt.batch_id)
        .await
        .unwrap()
        .unwrap();
    let mut chunk = store
        .item_fragment(&key(), &manifest.batch_id, &manifest.parts[0].doc_id, 0)
        .await
        .unwrap()
        .unwrap();
    chunk.batch_id = receipts[0].2.batch_id.clone();
    assert_eq!(
        store.item_receive_fragment(&key(), &chunk).await,
        Err(ItemError::Conflict)
    );
    let mut manifest = manifest;
    manifest.batch_id = receipts[0].2.batch_id.clone();
    manifest.command_id = "rebind-noop".into();
    manifest.writer.peer_id = state.peer_id ^ 1;
    assert_eq!(
        store.item_receive_manifest(&key(), &manifest).await,
        Err(ItemError::Conflict)
    );
    assert!(
        store
            .item_fragment(&key(), &chunk.batch_id, &chunk.doc_id, 0)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .item_pending(&key(), "", 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    let page = store
        .item_page(&key(), Some(&state.epoch), state.head, 128)
        .await
        .unwrap();
    assert!(page.entries.is_empty() && !page.has_more);
    let changes = store
        .item_changes(&key(), Some(&state.epoch), state.change_head, 128)
        .await
        .unwrap();
    assert!(changes.entries.is_empty() && !changes.has_more);
    assert_eq!(store.item_recover(&key(), 128).await.unwrap(), state);
    store.close().await.unwrap();

    let store = Store::open(&url).await.unwrap();
    let noop_ids: Vec<_> = receipts
        .iter()
        .map(|(_, _, receipt)| receipt.batch_id.clone())
        .collect();
    for (command, mutations, receipt) in receipts {
        let retry = store
            .item_mutate(&key(), command, Some(&state.applied_version), &mutations)
            .await
            .unwrap();
        assert_eq!(retry.state, state);
        assert_eq!(
            retry.receipt,
            ItemBatchReceipt {
                duplicate: true,
                ..receipt
            }
        );
    }
    assert_eq!(
        store
            .item_mutate(
                &key(),
                "noop-before",
                Some(&state.applied_version),
                &[reorder(edge, ItemOrderTarget::End)]
            )
            .await,
        Err(ItemError::Conflict)
    );
    assert_eq!(store.item_state(&key()).await.unwrap(), state);
    let next = store
        .item_mutate(
            &key(),
            "next-real-write",
            Some(&state.applied_version),
            &[ItemMutation::SetTitle {
                item: id(&seed.created_items["p"]),
                title: "changed".into(),
            }],
        )
        .await
        .unwrap();
    let prefix = state
        .applied_version
        .iter()
        .find(|v| v.peer_id == state.peer_id)
        .unwrap()
        .counter;
    assert_eq!(
        next.state.applied_version,
        vec![ItemPeerVersion {
            peer_id: state.peer_id,
            counter: prefix + 1
        }]
    );
    assert_eq!(next.state.head, state.head + 1);
    assert_eq!(next.state.change_head, state.change_head + 1);
    let manifest = store
        .item_manifest(&key(), &next.receipt.batch_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(manifest.writer.counter, prefix + 1);
    assert!(
        manifest
            .dependencies
            .iter()
            .all(|id| !noop_ids.contains(id))
    );
    let page = store
        .item_page(&key(), Some(&state.epoch), state.head, 128)
        .await
        .unwrap();
    assert_eq!(page.entries.len(), 1);
    assert_eq!(page.entries[0].batch_id, next.receipt.batch_id);
    let changes = store
        .item_changes(&key(), Some(&state.epoch), state.change_head, 128)
        .await
        .unwrap();
    assert_eq!(changes.entries.len(), 1);
    assert_eq!(changes.entries[0].batch_id, next.receipt.batch_id);

    // A local no-op receipt is not a replicated dependency fact.
    let mut dependent = manifest;
    dependent.batch_id = uuid::Uuid::now_v7().to_string();
    dependent.command_id = "depends-on-local-noop".into();
    dependent.writer = ItemPeerVersion {
        peer_id: state.peer_id ^ 1,
        counter: 1,
    };
    dependent.dependencies = vec![noop_ids[0].clone()];
    store
        .item_receive_manifest(&key(), &dependent)
        .await
        .unwrap();
    let pending = store.item_pending(&key(), "", 128).await.unwrap();
    assert_eq!(pending.entries.len(), 1);
    assert_eq!(pending.entries[0].batch_id, dependent.batch_id);
    assert_eq!(
        pending.entries[0].missing_dependencies,
        dependent.dependencies
    );
    assert_eq!(store.item_recover(&key(), 128).await.unwrap().pending, 1);
    store.close().await.unwrap();
}

// Rewrite only placement registers in a valid shard update fixture. The public
// operation and chunk paths still verify the actual Loro bytes and SQL transaction.
async fn placement_fixture(
    store: &Store,
    positions: Vec<Vec<u8>>,
) -> (String, Vec<String>, ItemManifest, Vec<ItemFragmentChunk>) {
    use loro::LoroValue;
    let mut mutations = vec![create("p"), create("c")];
    for i in 0..positions.len() {
        mutations.push(link(
            &format!("e{i}"),
            temp("p"),
            temp("c"),
            ItemOrderTarget::End,
        ));
    }
    let made = store
        .item_mutate(&key(), "fixture", None, &mutations)
        .await
        .unwrap();
    let m = store
        .item_manifest(&key(), &made.receipt.batch_id)
        .await
        .unwrap()
        .unwrap();
    let part = m
        .parts
        .iter()
        .find(|p| p.kind == ItemShardKind::Entries)
        .unwrap();
    let doc = LoroDoc::new();
    let mut raw = vec![];
    for offset in (0..part.bytes).step_by(MAX_ITEM_FRAGMENT_CHUNK_BYTES) {
        raw.extend(
            store
                .item_fragment(&key(), &m.batch_id, &part.doc_id, offset)
                .await
                .unwrap()
                .unwrap()
                .bytes,
        );
    }
    doc.import(&raw).unwrap();
    doc.set_peer_id(12345).unwrap();
    let before = doc.oplog_vv();
    let root = doc.get_map("entries");
    let ids: Vec<_> = (0..positions.len())
        .map(|i| made.created_edges[&format!("e{i}")].clone())
        .collect();
    let parent = uuid::Uuid::parse_str(&made.created_items["p"]).unwrap();
    for (id, position) in ids.iter().zip(&positions) {
        let key = base64::Engine::encode(
            &base64::engine::general_purpose::URL_SAFE_NO_PAD,
            uuid::Uuid::parse_str(id).unwrap().as_bytes(),
        );
        let Some(loro::ValueOrContainer::Container(loro::Container::Map(meta))) = root.get(&key)
        else {
            panic!("missing fixture edge");
        };
        let mut bytes = parent.as_bytes().to_vec();
        bytes.extend(position);
        meta.insert("l", LoroValue::Binary(bytes.into())).unwrap();
    }
    doc.commit();
    let bytes = doc.export(ExportMode::updates(&before)).unwrap();
    let batch_id = uuid::Uuid::now_v7().to_string();
    let meta = ItemFragmentMeta {
        bytes: bytes.len() as u32,
        hash: blake3::hash(&bytes).to_hex().to_string(),
        ..part.clone()
    };
    let manifest = ItemManifest {
        schema_version: ITEM_ORGANIZATION_SCHEMA_VERSION,
        space: key(),
        batch_id: batch_id.clone(),
        writer: ItemPeerVersion {
            peer_id: 12345,
            counter: 1,
        },
        base_version: made.state.applied_version,
        dependencies: vec![m.batch_id],
        parts: vec![meta.clone()],
        command_id: "fixture-positions".into(),
        command_digest: vec![9; 32],
        command_outcome: vec![],
        created_items: Default::default(),
        created_edges: Default::default(),
    };
    let chunks = bytes
        .chunks(MAX_ITEM_FRAGMENT_CHUNK_BYTES)
        .enumerate()
        .map(|(i, bytes)| ItemFragmentChunk {
            batch_id: batch_id.clone(),
            doc_id: meta.doc_id.clone(),
            offset: (i * MAX_ITEM_FRAGMENT_CHUNK_BYTES) as u32,
            total_bytes: meta.bytes,
            hash: meta.hash.clone(),
            bytes: bytes.to_vec(),
        })
        .collect();
    (made.created_items["p"].clone(), ids, manifest, chunks)
}
async fn equal_position_repair_contract(position: Vec<u8>, count: usize) {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let (parent, mut expected, m, chunks) = placement_fixture(&store, vec![position; count]).await;
    store.item_receive_manifest(&key(), &m).await.unwrap();
    for c in chunks {
        store.item_receive_fragment(&key(), &c).await.unwrap();
    }
    expected.sort();
    let initial = list(&store, &parent, 1).await;
    assert_eq!(ids(&initial), expected);
    let edge = expected.pop().unwrap();
    let anchor = expected[1].clone();
    expected.insert(1, edge.clone());
    let before = store.item_cache_stats();
    let moved = store
        .item_mutate(
            &key(),
            "repair",
            None,
            &[reorder(&edge, ItemOrderTarget::Before { edge_id: anchor })],
        )
        .await
        .unwrap();
    let after = list(&store, &parent, 1).await;
    assert_eq!(ids(&after), expected);
    assert!(after.windows(2).all(|w| w[0].position < w[1].position));
    assert!(store.item_cache_stats().projected_edges - before.projected_edges <= count as u64);
    assert_eq!(store.item_rebuild(&key()).await.unwrap(), moved.state);
    assert_eq!(list(&store, &parent, 1).await, after);
    store.close().await.unwrap();
}

#[tokio::test]
async fn equal_positions_use_uuid_order_and_bounded_complete_placement_repair() {
    equal_position_repair_contract(vec![128], 3).await;
}

#[tokio::test]
async fn equal_long_tail_positions_repair_at_the_open_end() {
    let mut position = vec![u8::MAX; 250];
    position.extend_from_slice(&[0x85, 0x80]);
    equal_position_repair_contract(position, 64).await;
}

#[tokio::test]
async fn long_tail_appends_and_insertions_survive_paging_rebuild_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("long-tail.db").display()
    );
    let store = Store::open(&url).await.unwrap();
    let mut tail = vec![u8::MAX; 250];
    tail.extend_from_slice(&[0x85, 0x80]);
    let tail_hex = fractional_index::bytes_to_hex(&tail);
    let (parent, mut expected, manifest, chunks) = placement_fixture(&store, vec![tail]).await;
    store
        .item_receive_manifest(&key(), &manifest)
        .await
        .unwrap();
    for chunk in chunks {
        store.item_receive_fragment(&key(), &chunk).await.unwrap();
    }
    let original = list(&store, &parent, 1).await.remove(0);
    assert_eq!(original.position, tail_hex);

    // Resume the same imported placement through the production append path.
    for batch in 0..2 {
        let mutations: Vec<_> = (0..64)
            .map(|i| {
                link(
                    &format!("append-{batch}-{i}"),
                    id(&parent),
                    id(&original.child),
                    ItemOrderTarget::End,
                )
            })
            .collect();
        let result = store
            .item_mutate(&key(), &format!("append-{batch}"), None, &mutations)
            .await
            .unwrap();
        expected
            .extend((0..64).map(|i| result.created_edges[&format!("append-{batch}-{i}")].clone()));
        let edges = list(&store, &parent, 7).await;
        assert_eq!(ids(&edges), expected);
        assert_eq!(edges[0], original);
        assert!(
            edges
                .windows(2)
                .all(|pair| pair[0].position < pair[1].position)
        );
        assert!(
            edges[1..]
                .iter()
                .all(|e| e.position.len() == 2 * MAX_ITEM_POSITION_BYTES)
        );
    }

    // Leave room within the 256-byte cap for both existing anchor directions,
    // including the first resumed edge immediately after the old short tail.
    for (command, index, order) in [
        (
            "between-before",
            33,
            ItemOrderTarget::Before {
                edge_id: expected[33].clone(),
            },
        ),
        (
            "between-after",
            1,
            ItemOrderTarget::After {
                edge_id: original.id.clone(),
            },
        ),
    ] {
        let inserted = store
            .item_mutate(
                &key(),
                command,
                None,
                &[link(command, id(&parent), id(&original.child), order)],
            )
            .await
            .unwrap();
        expected.insert(index, inserted.created_edges[command].clone());
        assert_eq!(ids(&list(&store, &parent, 7).await), expected);
    }

    let moved = expected.remove(1);
    store
        .item_mutate(
            &key(),
            "move-end",
            None,
            &[reorder(&moved, ItemOrderTarget::End)],
        )
        .await
        .unwrap();
    expected.push(moved.clone());
    assert_eq!(ids(&list(&store, &parent, 7).await), expected);
    store
        .item_mutate(
            &key(),
            "move-start",
            None,
            &[reorder(&moved, ItemOrderTarget::Start)],
        )
        .await
        .unwrap();
    expected.pop();
    expected.insert(0, moved);
    let ordered = list(&store, &parent, 7).await;
    assert_eq!(ids(&ordered), expected);
    assert_eq!(ordered[1], original);
    assert!(
        ordered
            .windows(2)
            .all(|pair| pair[0].position < pair[1].position)
    );
    for edge in &ordered {
        let position = fractional_index::FractionalIndex::from_hex_string(&edge.position);
        assert!(position.as_bytes().len() <= MAX_ITEM_POSITION_BYTES);
        assert_eq!(position.to_string(), edge.position);
    }
    store.item_rebuild(&key()).await.unwrap();
    assert_eq!(list(&store, &parent, 7).await, ordered);
    store.close().await.unwrap();
    let reopened = Store::open(&url).await.unwrap();
    assert_eq!(list(&reopened, &parent, 7).await, ordered);
    reopened.close().await.unwrap();
}

async fn long_position_contract(store: &Store) -> String {
    let mut low = vec![1; MAX_ITEM_POSITION_BYTES];
    low[MAX_ITEM_POSITION_BYTES - 1] = 128;
    let mut high = low.clone();
    high[1] = 2;
    let (parent, _, m, chunks) = placement_fixture(store, vec![high, low]).await;
    store.item_receive_manifest(&key(), &m).await.unwrap();
    for c in chunks {
        store.item_receive_fragment(&key(), &c).await.unwrap();
    }
    let first = store
        .item_children(&key(), Some(&parent), "", 1)
        .await
        .unwrap();
    assert!(first.has_more);
    assert_eq!(
        first.entries[0].edge.as_ref().unwrap().position.len(),
        2 * MAX_ITEM_POSITION_BYTES
    );
    let second = store
        .item_children(&key(), Some(&parent), &first.through, 1)
        .await
        .unwrap();
    assert!(!second.has_more);
    store
        .item_mutate(
            &key(),
            "delete-first",
            None,
            &[ItemMutation::Unlink {
                edge_id: first.entries[0].edge.as_ref().unwrap().id.clone(),
            }],
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .item_children(&key(), Some(&parent), &first.through, 1)
            .await
            .unwrap(),
        second
    );
    assert_eq!(
        store.item_children(&key(), None, &first.through, 1).await,
        Err(ItemError::InvalidPage)
    );
    assert_eq!(
        store.item_parents(&key(), &parent, &first.through, 1).await,
        Err(ItemError::InvalidPage)
    );
    let mut bad: serde_json::Value = serde_json::from_str(&first.through).unwrap();
    // Read-point binding precedes scope/direction/parent in the ordered cursor.
    bad[4] = "80".repeat(MAX_ITEM_POSITION_BYTES + 1).into();
    assert_eq!(
        store
            .item_children(&key(), Some(&parent), &bad.to_string(), 1)
            .await,
        Err(ItemError::InvalidPage)
    );
    let current = list(store, &parent, 1).await;
    store.item_rebuild(&key()).await.unwrap();
    assert_eq!(list(store, &parent, 1).await, current);
    parent
}
#[tokio::test]
async fn bounded_positions_and_value_cursors_work_in_sqlite() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    long_position_contract(&store).await;
    store.close().await.unwrap();
}
#[tokio::test]
async fn overlong_position_update_is_not_applied() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let mut position = vec![1; MAX_ITEM_POSITION_BYTES + 1];
    *position.last_mut().unwrap() = 128;
    let (_, _, m, chunks) = placement_fixture(&store, vec![position]).await;
    store.item_receive_manifest(&key(), &m).await.unwrap();
    let before = store.item_state(&key()).await.unwrap();
    assert_eq!(
        store.item_receive_fragment(&key(), &chunks[0]).await,
        Err(ItemError::Capacity)
    );
    assert_eq!(store.item_state(&key()).await.unwrap(), before);
    store.close().await.unwrap();
}

#[tokio::test]
async fn old_item_schema_is_rejected_without_migration() {
    use weft_storage::sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, Query},
    };
    for version in [1, 7, 10, 11] {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}?mode=rwc", dir.path().join("old.db").display());
        let store = Store::open(&url).await.unwrap();
        store
            .item_mutate(&key(), "seed", None, &[create("p")])
            .await
            .unwrap();
        store
            .connection()
            .execute(
                Query::update()
                    .table(Alias::new("weft_item_space"))
                    .value(Alias::new("schema_version"), Expr::val(version)),
            )
            .await
            .unwrap();
        store.close().await.unwrap();
        assert!(matches!(
            Store::open(&url).await,
            Err(weft_storage::StoreError::Schema)
        ));
        assert!(matches!(
            Store::open_existing(&url).await,
            Err(weft_storage::StoreError::Schema)
        ));
        assert!(matches!(
            Store::migrate(&url).await,
            Err(weft_storage::StoreError::Schema)
        ));
    }
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated PostgreSQL database"]
async fn postgres_ordered_projection_handles_long_keys_and_other_owner() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    Store::migrate(&url).await.unwrap();
    let store = Store::open(&url).await.unwrap();
    let other = Store::open(&url).await.unwrap();
    let parent = long_position_contract(&store).await;
    assert_eq!(
        list(&store, &parent, 1).await,
        list(&other, &parent, 1).await
    );
    let edge = list(&other, &parent, 1).await.remove(0);
    other
        .item_mutate(
            &key(),
            "restore",
            None,
            &[reorder(&edge.id, ItemOrderTarget::Start)],
        )
        .await
        .unwrap();
    assert_eq!(
        list(&store, &parent, 1).await,
        list(&other, &parent, 1).await
    );
    assert_eq!(list(&store, &parent, 1).await[0].id, edge.id);
    store.close().await.unwrap();
    other.close().await.unwrap();
}
