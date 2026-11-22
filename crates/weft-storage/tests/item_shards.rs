#![cfg(not(target_arch = "wasm32"))]
mod item_support;
use weft_storage::{Store, items::*};
fn key() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "p10-shards".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    }
}
fn create(n: &str) -> ItemMutation {
    ItemMutation::Create {
        temp_id: n.into(),
        kind: ItemContentKind::Metadata,
        types: vec![DIRECTORY_TYPE.into()],
        title: n.into(),
        properties: Default::default(),
        file: None,
    }
}
fn link(n: &str, parent: &str, child: &str) -> ItemMutation {
    ItemMutation::Link {
        relation: DIRECTORY_RELATION.into(),
        types: vec![],
        temp_id: n.into(),
        parent: ItemRef::Temp(parent.into()),
        child: ItemRef::Temp(child.into()),
        name: n.into(),
        properties: Default::default(),
        order: ItemOrderTarget::End,
    }
}
#[tokio::test]
async fn canonical_liveness_hides_entries_and_restore_never_undoes_unlink() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = key();
    let made = store
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                create("p"),
                create("c"),
                link("one", "p", "c"),
                link("parallel", "p", "c"),
                link("cycle", "c", "p"),
            ],
        )
        .await
        .unwrap();
    let parent = &made.created_items["p"];
    let child = &made.created_items["c"];
    let kept = &made.created_edges["parallel"];
    for (label, id) in [("parent", parent), ("child", child)] {
        let before = store.item_cache_stats();
        let deleted = store
            .item_mutate(
                &key,
                &format!("delete-{label}"),
                None,
                &[ItemMutation::Delete {
                    item: ItemRef::Id(id.clone()),
                }],
            )
            .await
            .unwrap();
        assert_eq!(deleted.state.edge_count, 3);
        assert_eq!(deleted.state.item_count, 1);
        assert_eq!(
            store.item_cache_stats().projected_edges,
            before.projected_edges
        );
        assert!(
            store
                .item_children(&key, Some(parent), "", 128)
                .await
                .unwrap()
                .entries
                .is_empty()
        );
        assert!(
            store
                .item_parents(&key, child, "", 128)
                .await
                .unwrap()
                .entries
                .is_empty()
        );
        let restored = store
            .item_mutate(
                &key,
                &format!("restore-{label}"),
                None,
                &[ItemMutation::Restore {
                    item: ItemRef::Id(id.clone()),
                }],
            )
            .await
            .unwrap();
        assert_eq!(restored.state.item_count, 2);
        assert_eq!(restored.state.edge_count, 3);
        let page = store
            .item_children(&key, Some(parent), "", 128)
            .await
            .unwrap();
        assert_eq!(page.entries.len(), 2);
        assert!(
            page.entries
                .iter()
                .any(|v| v.edge.as_ref().unwrap().id == *kept)
        );
    }
    store
        .item_mutate(
            &key,
            "unlink-and-hide",
            None,
            &[
                ItemMutation::Unlink {
                    edge_id: made.created_edges["one"].clone(),
                },
                ItemMutation::Delete {
                    item: ItemRef::Id(parent.clone()),
                },
            ],
        )
        .await
        .unwrap();
    let restored = store
        .item_mutate(
            &key,
            "restore-parent-again",
            None,
            &[ItemMutation::Restore {
                item: ItemRef::Id(parent.clone()),
            }],
        )
        .await
        .unwrap();
    assert_eq!(restored.state.edge_count, 2);
    let page = store
        .item_children(&key, Some(parent), "", 128)
        .await
        .unwrap();
    assert_eq!(page.entries.len(), 1);
    assert_eq!(page.entries[0].edge.as_ref().unwrap().id, *kept);
    let other = Store::open("sqlite::memory:").await.unwrap();
    item_support::forward(&store, &other, &key).await;
    assert_eq!(
        other
            .item_children(&key, Some(parent), "", 128)
            .await
            .unwrap(),
        page
    );
    assert_eq!(other.item_state(&key).await.unwrap().edge_count, 2);
    store.close().await.unwrap();
    other.close().await.unwrap();
}
#[tokio::test]
async fn cross_shard_manifest_and_orphan_chunks_are_durable_before_atomic_application() {
    let a = Store::open("sqlite::memory:").await.unwrap();
    let b = Store::open("sqlite::memory:").await.unwrap();
    let relay = Store::open("sqlite::memory:").await.unwrap();
    let key = key();
    let made = a
        .item_mutate(
            &key,
            "seed",
            None,
            &[create("p"), create("c"), link("entry", "p", "c")],
        )
        .await
        .unwrap();
    let m = a
        .item_manifest(&key, &made.receipt.batch_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(m.parts.len(), 2);
    let mut chunks = Vec::new();
    for p in &m.parts {
        for offset in (0..p.bytes).step_by(MAX_ITEM_FRAGMENT_CHUNK_BYTES) {
            chunks.push(
                a.item_fragment(&key, &m.batch_id, &p.doc_id, offset)
                    .await
                    .unwrap()
                    .unwrap(),
            );
        }
    }
    let first = &chunks[0];
    let receipt = relay.item_receive_fragment(&key, first).await.unwrap();
    assert!(receipt.durable);
    assert!(receipt.operation.is_none());
    assert_eq!(receipt.state.head, 0);
    assert_eq!(receipt.state.item_count, 0);
    assert_eq!(
        relay
            .item_fragment(&key, &m.batch_id, &first.doc_id, first.offset)
            .await
            .unwrap(),
        Some(first.clone())
    );
    let staged = b.item_receive_manifest(&key, &m).await.unwrap();
    assert!(!staged.receipts[0].durable);
    assert!(!staged.receipts[0].applied);
    assert_eq!(staged.state.head, 1);
    for chunk in &chunks[..chunks.len() - 1] {
        let ack = b.item_receive_fragment(&key, chunk).await.unwrap();
        assert!(ack.durable);
        assert!(!ack.operation.unwrap().applied);
        assert_eq!(ack.state.item_count, 0);
        assert_eq!(ack.state.edge_count, 0);
    }
    let pending = b.item_pending(&key, "", 128).await.unwrap();
    assert_eq!(pending.entries.len(), 1);
    assert!(!pending.entries[0].missing_fragments.is_empty());
    let final_ack = b
        .item_receive_fragment(&key, chunks.last().unwrap())
        .await
        .unwrap();
    assert!(final_ack.operation.unwrap().applied);
    assert_eq!(final_ack.state.item_count, 2);
    assert_eq!(final_ack.state.edge_count, 1);
    assert_eq!(final_ack.state.applied_version[0].counter, 1);
    let duplicate = b.item_receive_manifest(&key, &m).await.unwrap();
    assert!(duplicate.receipts[0].duplicate);
    assert!(duplicate.receipts[0].durable);
    assert_eq!(duplicate.state.head, 1);
    let mut wrong = key.clone();
    wrong.app_id.push('x');
    assert_eq!(
        b.item_receive_manifest(&wrong, &m).await,
        Err(ItemError::InvalidBatch)
    );
    assert!(
        b.item_get(&wrong, &made.created_items["p"])
            .await
            .unwrap()
            .is_none()
    );
    a.close().await.unwrap();
    b.close().await.unwrap();
    relay.close().await.unwrap();
}
#[tokio::test]
async fn fragments_bind_space_and_created_identity_mapping() {
    let a = Store::open("sqlite::memory:").await.unwrap();
    let b = Store::open("sqlite::memory:").await.unwrap();
    let key = key();
    let made = a
        .item_mutate(&key, "seed", None, &[create("p")])
        .await
        .unwrap();
    let m = a
        .item_manifest(&key, &made.receipt.batch_id)
        .await
        .unwrap()
        .unwrap();
    let mut changed = m.clone();
    changed
        .created_items
        .insert("p".into(), uuid::Uuid::now_v7().to_string());
    b.item_receive_manifest(&key, &changed).await.unwrap();
    let part = &m.parts[0];
    let chunk = a
        .item_fragment(&key, &m.batch_id, &part.doc_id, 0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        b.item_receive_fragment(&key, &chunk).await,
        Err(ItemError::InvalidBatch)
    );
    assert_eq!(b.item_state(&key).await.unwrap().item_count, 0);
    let mut other = key.clone();
    other.workspace_id.push('x');
    let mut relabel = m;
    relabel.space = other.clone();
    b.item_receive_manifest(&other, &relabel).await.unwrap();
    assert_eq!(
        b.item_receive_fragment(&other, &chunk).await,
        Err(ItemError::InvalidBatch)
    );
    assert_eq!(b.item_state(&other).await.unwrap().item_count, 0);
    a.close().await.unwrap();
    b.close().await.unwrap();
}

fn parent_link(label: &str, parent: &str, child: &str) -> ItemMutation {
    ItemMutation::Link {
        temp_id: label.into(),
        parent: ItemRef::Id(parent.into()),
        child: ItemRef::Id(child.into()),
        relation: DIRECTORY_RELATION.into(),
        name: label.into(),
        types: vec![],
        properties: Default::default(),
        order: ItemOrderTarget::End,
    }
}

async fn manifest(store: &Store, key: &ItemSpaceKey, result: &ItemMutationResult) -> ItemManifest {
    store
        .item_manifest(key, &result.receipt.batch_id)
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn historical_shards_and_initial_parent_buckets_preserve_batch_atomicity() {
    use std::collections::BTreeSet;

    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("shards.sqlite").display()
    );
    let store = Store::open(&url).await.unwrap();
    let key = key();
    let seed = store
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                create("parent"),
                create("child"),
                create("collection"),
                create("historical"),
            ],
        )
        .await
        .unwrap();
    let seed_manifest = manifest(&store, &key, &seed).await;
    let parent = &seed.created_items["parent"];
    let child = &seed.created_items["child"];
    let collection = &seed.created_items["collection"];

    let siblings = store
        .item_mutate(
            &key,
            "siblings",
            None,
            &(0..1000)
                .map(|i| parent_link(&format!("sibling-{i}"), parent, child))
                .collect::<Vec<_>>(),
        )
        .await
        .unwrap();
    let sibling_manifest = manifest(&store, &key, &siblings).await;
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    for id in seed
        .created_items
        .values()
        .chain(siblings.created_edges.values())
        .chain(seed_manifest.parts.iter().map(|part| &part.doc_id))
        .chain(sibling_manifest.parts.iter().map(|part| &part.doc_id))
    {
        let parsed = uuid::Uuid::parse_str(id).unwrap();
        assert_eq!(parsed.get_version(), Some(uuid::Version::SortRand));
        let (secs, nanos) = parsed.get_timestamp().unwrap().to_unix();
        let ts_ms = secs * 1_000 + u64::from(nanos) / 1_000_000;
        assert!(
            now_ms.abs_diff(ts_ms) <= 60_000,
            "UUIDv7 timestamp corrupted for {id}: ts_ms={ts_ms} now_ms={now_ms}"
        );
    }
    for part in &sibling_manifest.parts {
        let parsed = uuid::Uuid::parse_str(&part.doc_id).unwrap();
        assert!(
            parsed.as_bytes()[15] < 32,
            "Entries shard bucket must occupy bytes[15] in 0..32: {}",
            part.doc_id
        );
    }
    let mut sibling_shards: BTreeSet<_> = sibling_manifest
        .parts
        .iter()
        .map(|p| p.doc_id.clone())
        .collect();

    // Two offline replicas choose the same open-start position for different siblings.
    let remote = Store::open("sqlite::memory:").await.unwrap();
    item_support::transfer(&store, &remote, &key, &seed_manifest).await;
    item_support::transfer(&store, &remote, &key, &sibling_manifest).await;
    for (s, label) in [(&store, "sibling-2"), (&remote, "sibling-3")] {
        let result = s
            .item_mutate(
                &key,
                label,
                None,
                &[ItemMutation::ReorderEdge {
                    edge_id: siblings.created_edges[label].clone(),
                    order: ItemOrderTarget::Start,
                }],
            )
            .await
            .unwrap();
        let moved = manifest(s, &key, &result).await;
        sibling_shards.extend(moved.parts.iter().map(|p| p.doc_id.clone()));
        if label == "sibling-3" {
            item_support::transfer(&remote, &store, &key, &moved).await;
        }
    }
    remote.close().await.unwrap();
    let first = store
        .item_children(&key, Some(parent), "", 3)
        .await
        .unwrap();
    let a = first.entries[0].edge.as_ref().unwrap();
    let b = first.entries[1].edge.as_ref().unwrap();
    assert_eq!(a.position, b.position);
    assert!(a.id < b.id);
    let mut reorder = vec![ItemMutation::ReorderEdge {
        edge_id: siblings.created_edges["sibling-4"].clone(),
        order: ItemOrderTarget::After {
            edge_id: a.id.clone(),
        },
    }];
    reorder.extend((0..1000).map(|i| ItemMutation::ReorderEdge {
        edge_id: siblings.created_edges[&format!("sibling-{i}")].clone(),
        order: ItemOrderTarget::End,
    }));
    let result = store
        .item_mutate(&key, "tie-repair-and-reorder", None, &reorder)
        .await
        .unwrap();
    sibling_shards.extend(
        manifest(&store, &key, &result)
            .await
            .parts
            .into_iter()
            .map(|p| p.doc_id),
    );
    assert!(sibling_shards.len() <= 2);

    // Independent writers own distinct historical shards even for the same initial parent.
    let mut historical_shards = BTreeSet::new();
    let mut all_shards = BTreeSet::new();
    let mut operations = Vec::new();
    let mut full_batch = Vec::new();
    for i in 0..MAX_ITEM_MANIFEST_PARTS {
        let peer = Store::open("sqlite::memory:").await.unwrap();
        item_support::transfer(&store, &peer, &key, &seed_manifest).await;
        let label = format!("historical-{i}");
        let result = peer
            .item_mutate(
                &key,
                &label,
                None,
                &[parent_link(
                    &label,
                    &seed.created_items["historical"],
                    child,
                )],
            )
            .await
            .unwrap();
        let old = manifest(&peer, &key, &result).await;
        assert_eq!(old.parts.len(), 1);
        assert!(all_shards.insert(old.parts[0].doc_id.clone()));
        item_support::transfer(&peer, &store, &key, &old).await;
        peer.close().await.unwrap();
        let edge_id = &result.created_edges[&label];
        full_batch.push(ItemMutation::EditEdgeProperties {
            edge_id: edge_id.clone(),
            mutations: vec![ItemPropertyMutation::MapSet {
                path: vec![],
                key: "visible".into(),
                value: ItemPropertyValue::Json(true.into()),
            }],
        });
        if i >= 32 {
            continue;
        }
        historical_shards.insert(old.parts[0].doc_id.clone());
        operations.extend([
            ItemMutation::ReorderEdge {
                edge_id: edge_id.clone(),
                order: ItemOrderTarget::End,
            },
            ItemMutation::EditEdgeProperties {
                edge_id: edge_id.clone(),
                mutations: vec![ItemPropertyMutation::MapSet {
                    path: vec![],
                    key: "index".into(),
                    value: ItemPropertyValue::Json(i.into()),
                }],
            },
            parent_link(&format!("collection-{i}"), collection, child),
        ]);
    }
    let changed = store
        .item_mutate(&key, "many-shards", None, &operations)
        .await
        .unwrap();
    assert!(changed.receipt.applied && changed.receipt.durable);
    let touched: BTreeSet<_> = manifest(&store, &key, &changed)
        .await
        .parts
        .into_iter()
        .map(|p| p.doc_id)
        .collect();
    assert!(historical_shards.is_subset(&touched));
    let collection_before = store
        .item_children(&key, Some(collection), "", 128)
        .await
        .unwrap();
    assert_eq!(collection_before.entries.len(), 32);
    let full = store
        .item_mutate(&key, "maximum-manifest-parts", None, &full_batch)
        .await
        .unwrap();
    assert!(full.receipt.applied && full.receipt.durable);
    let full_shards: BTreeSet<_> = manifest(&store, &key, &full)
        .await
        .parts
        .into_iter()
        .map(|p| p.doc_id)
        .collect();
    assert_eq!(full_shards, all_shards);
    assert_eq!(full_shards.len(), MAX_ITEM_MANIFEST_PARTS);
    eprintln!(
        "historical_shards={} batch_shards={} siblings=1000 sibling_shards={} maximum_batch_shards={}",
        historical_shards.len(),
        touched.len(),
        sibling_shards.len(),
        full_shards.len()
    );
    store.close().await.unwrap();
    let reopened = Store::open_existing(&url).await.unwrap();
    assert_eq!(reopened.item_state(&key).await.unwrap(), full.state);
    assert_eq!(reopened.item_rebuild(&key).await.unwrap(), full.state);
    assert_eq!(
        reopened
            .item_children(&key, Some(collection), "", 128)
            .await
            .unwrap()
            .entries,
        collection_before.entries
    );
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn offline_multi_parent_moves_edits_cycles_and_observed_restores_converge() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("replica.db").display()
    );
    let left = Store::open(&url).await.unwrap();
    let right = Store::open("sqlite::memory:").await.unwrap();
    let key = key();
    let mut moving = link("moving", "home", "child");
    if let ItemMutation::Link { properties, .. } = &mut moving {
        properties.insert("notes".into(), serde_json::json!({}));
    }
    let seed = left
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                create("home"),
                create("p"),
                create("q"),
                create("child"),
                create("marker"),
                moving,
                link("alias", "q", "child"),
                link("marker-p", "p", "marker"),
                link("marker-q", "q", "marker"),
                link("p-link", "home", "p"),
                link("q-link", "home", "q"),
            ],
        )
        .await
        .unwrap();
    item_support::forward(&left, &right, &key).await;
    let moving = &seed.created_edges["moving"];
    let child = &seed.created_items["child"];
    let p = &seed.created_items["p"];
    let q = &seed.created_items["q"];
    let edit = |name: &str| ItemMutation::EditEdgeProperties {
        edge_id: moving.clone(),
        mutations: vec![ItemPropertyMutation::MapSet {
            path: vec![ItemPropertyPathSegment::Key("notes".into())],
            key: name.to_owned(),
            value: ItemPropertyValue::Json(true.into()),
        }],
    };
    let mut observed = Vec::new();
    for (store, label, parent, order, link, cycle_parent) in [
        (&left, "left", p, ItemOrderTarget::End, "p-link", q),
        (&right, "right", q, ItemOrderTarget::Start, "q-link", p),
    ] {
        store
            .item_mutate(
                &key,
                label,
                None,
                &[
                    ItemMutation::MoveEdge {
                        edge_id: moving.clone(),
                        parent: ItemRef::Id(parent.clone()),
                        order,
                    },
                    ItemMutation::MoveEdge {
                        edge_id: seed.created_edges[link].clone(),
                        parent: ItemRef::Id(cycle_parent.clone()),
                        order: ItemOrderTarget::End,
                    },
                    ItemMutation::SetEdgeName {
                        edge_id: moving.clone(),
                        name: label.into(),
                    },
                    edit(label),
                ],
            )
            .await
            .unwrap();
        let local = store
            .item_parents(&key, child, "", 128)
            .await
            .unwrap()
            .entries
            .into_iter()
            .filter_map(|entry| entry.edge)
            .find(|e| e.id == *moving)
            .unwrap();
        observed.push((local.parent, local.position));
    }
    assert_ne!(observed[0].0, observed[1].0);
    assert_ne!(observed[0].1, observed[1].1);
    item_support::forward(&left, &right, &key).await;
    item_support::forward(&right, &left, &key).await;
    let parents = left.item_parents(&key, child, "", 128).await.unwrap();
    assert_eq!(
        right.item_parents(&key, child, "", 128).await.unwrap(),
        parents
    );
    let edge = parents
        .entries
        .iter()
        .filter_map(|e| e.edge.as_ref())
        .find(|e| e.id == *moving)
        .unwrap();
    assert!(observed.contains(&(edge.parent.clone(), edge.position.clone())));
    assert_eq!(
        edge.properties["notes"],
        serde_json::json!({"left":true, "right":true})
    );
    let alias = parents
        .entries
        .iter()
        .filter_map(|e| e.edge.as_ref())
        .find(|e| e.id == seed.created_edges["alias"])
        .unwrap();
    assert_eq!(alias.name, "alias");
    assert!(alias.properties.is_empty());
    let reachable = ItemQuery {
        scope: ItemQueryScope::Reachable {
            root: p.clone(),
            relation: DIRECTORY_RELATION.into(),
            direction: ItemRelationDirection::Outgoing,
            depth: ItemQueryDepth::All,
            include_self: true,
        },
        predicate: ItemFilter::default().into(),
        order: vec![],
    };
    let page = left.item_query(&key, &reachable, "", 128).await.unwrap();
    assert!(!page.has_more);
    let ids: std::collections::BTreeSet<_> = page.entries.iter().map(|e| &e.item.id).collect();
    assert_eq!(
        ids,
        [p, q, child, &seed.created_items["marker"]]
            .into_iter()
            .collect()
    );
    assert_eq!(page.entries.len(), ids.len());
    assert_eq!(
        right.item_query(&key, &reachable, "", 128).await.unwrap(),
        page
    );

    left.item_mutate(
        &key,
        "remove",
        None,
        &[
            ItemMutation::Unlink {
                edge_id: moving.clone(),
            },
            ItemMutation::Delete {
                item: ItemRef::Id(child.clone()),
            },
        ],
    )
    .await
    .unwrap();
    right
        .item_mutate(
            &key,
            "offline-edits",
            None,
            &[
                edit("offline"),
                ItemMutation::SetTitle {
                    item: ItemRef::Id(child.clone()),
                    title: "offline title".into(),
                },
            ],
        )
        .await
        .unwrap();
    item_support::forward(&right, &left, &key).await;
    item_support::forward(&left, &right, &key).await;
    assert!(
        right
            .item_parents(&key, child, "", 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    left.item_mutate(
        &key,
        "restore-item",
        None,
        &[ItemMutation::Restore {
            item: ItemRef::Id(child.clone()),
        }],
    )
    .await
    .unwrap();
    let one = left.item_parents(&key, child, "", 128).await.unwrap();
    assert_eq!(one.entries.len(), 1);
    assert_eq!(one.entries[0].edge.as_ref().unwrap().id, alias.id);
    left.item_mutate(
        &key,
        "restore-edge",
        None,
        &[ItemMutation::RestoreEdge {
            edge_id: moving.clone(),
        }],
    )
    .await
    .unwrap();
    item_support::forward(&left, &right, &key).await;
    let expected = right.item_parents(&key, child, "", 128).await.unwrap();
    let edge = expected
        .entries
        .iter()
        .filter_map(|e| e.edge.as_ref())
        .find(|e| e.id == *moving)
        .unwrap();
    assert_eq!(edge.properties["notes"]["offline"], true);
    assert_eq!(
        right
            .item_get(&key, child)
            .await
            .unwrap()
            .unwrap()
            .summary
            .title,
        "offline title"
    );
    let state = left.item_state(&key).await.unwrap();
    assert_eq!(
        state.applied_version,
        right.item_state(&key).await.unwrap().applied_version
    );
    left.close().await.unwrap();
    let reopened = Store::open_existing(&url).await.unwrap();
    assert_eq!(reopened.item_rebuild(&key).await.unwrap(), state);
    assert_eq!(
        reopened.item_parents(&key, child, "", 128).await.unwrap(),
        expected
    );
    reopened.close().await.unwrap();
    right.close().await.unwrap();
}

#[tokio::test]
async fn abrupt_exit_discards_uncommitted_shards_and_rebuilds_the_committed_version() {
    const CHILD: &str = "WEFT_SHARD_CRASH_TEST_ROOT";
    let key = ItemSpaceKey {
        app_id: "crash".into(),
        workspace_id: "fixture".into(),
    };
    let url = |path: &std::path::Path| {
        format!("sqlite://{}?mode=rwc", path.join("store.sqlite").display())
    };
    if let Some(path) = std::env::var_os(CHILD) {
        use weft_storage::sea_orm::{SqliteTransactionMode, TransactionOptions, TransactionTrait};
        let path = std::path::PathBuf::from(path);
        let store = Store::open(&url(&path)).await.unwrap();
        let seed = store
            .item_mutate(
                &key,
                "committed",
                None,
                &[create("p"), create("child"), link("entry", "p", "child")],
            )
            .await
            .unwrap();
        std::fs::write(
            path.join("receipt.json"),
            serde_json::to_vec(&seed).unwrap(),
        )
        .unwrap();
        let tx = store
            .connection()
            .begin_with_options(TransactionOptions {
                sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
                ..Default::default()
            })
            .await
            .unwrap();
        weft_storage::lock_file_lifecycle(&tx).await.unwrap();
        store
            .item_mutate_in_transaction(
                &tx,
                &key,
                "in-flight",
                None,
                &[
                    ItemMutation::SetTitle {
                        item: ItemRef::Id(seed.created_items["child"].clone()),
                        title: "uncommitted".into(),
                    },
                    ItemMutation::Unlink {
                        edge_id: seed.created_edges["entry"].clone(),
                    },
                ],
            )
            .await
            .unwrap();
        // Exit with both the SQL transaction and candidate documents still live.
        std::process::exit(77);
    }
    let root = tempfile::tempdir().unwrap();
    let result = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "abrupt_exit_discards_uncommitted_shards_and_rebuilds_the_committed_version",
        ])
        .env(CHILD, root.path())
        .output()
        .unwrap();
    assert_eq!(
        result.status.code(),
        Some(77),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let seed: ItemMutationResult =
        serde_json::from_slice(&std::fs::read(root.path().join("receipt.json")).unwrap()).unwrap();
    let reopened = Store::open_existing(&url(root.path())).await.unwrap();
    assert_eq!(reopened.item_state(&key).await.unwrap(), seed.state);
    let page = reopened
        .item_children(&key, Some(&seed.created_items["p"]), "", 128)
        .await
        .unwrap();
    assert_eq!(page.entries.len(), 1);
    assert_eq!(page.entries[0].item.title, "child");
    assert_eq!(
        page.entries[0].edge.as_ref().unwrap().id,
        seed.created_edges["entry"]
    );
    assert_eq!(reopened.item_rebuild(&key).await.unwrap(), seed.state);
    assert_eq!(
        reopened
            .item_children(&key, Some(&seed.created_items["p"]), "", 128)
            .await
            .unwrap(),
        page
    );
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn alternating_creates_and_links_reuse_in_transaction_bucket_shard() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = key();
    let mut operations = vec![create("root")];
    for index in 0..130 {
        let name = format!("child-{index}");
        operations.push(create(&name));
        operations.push(link(&name, "root", &name));
    }
    let result = store
        .item_mutate(&key, "alternating-batch", None, &operations)
        .await
        .unwrap();
    let batch = manifest(&store, &key, &result).await;
    let entry_shards: Vec<_> = batch
        .parts
        .iter()
        .filter(|part| part.kind == ItemShardKind::Entries)
        .collect();
    assert_eq!(entry_shards.len(), 1);
    let shard_id = uuid::Uuid::parse_str(&entry_shards[0].doc_id).unwrap();
    assert_eq!(shard_id.get_version(), Some(uuid::Version::SortRand));
    assert!(
        shard_id.as_bytes()[15] < 32,
        "Entries shard bucket must occupy bytes[15] in 0..32: {shard_id}"
    );
    assert_eq!(store.item_rebuild(&key).await.unwrap(), result.state);
}
