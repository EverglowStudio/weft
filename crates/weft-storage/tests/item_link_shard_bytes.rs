#![cfg(not(target_arch = "wasm32"))]

use std::collections::{BTreeMap, BTreeSet};
use weft_storage::{
    Store,
    items::*,
    sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Order, Query},
    },
};

fn key() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "link-batching".into(),
        workspace_id: "direct-contract".into(),
    }
}

fn create(name: &str) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        kind: ItemKind::Folder,
        title: name.into(),
        properties: ItemProperties::new(),
        file: None,
    }
}

fn link(name: &str, parent: &str, child: &str, order: ItemOrderTarget) -> ItemMutation {
    ItemMutation::Link {
        temp_id: name.into(),
        parent: ItemRef::Id(parent.into()),
        child: ItemRef::Id(child.into()),
        name: name.into(),
        properties: ItemProperties::new(),
        order,
    }
}

async fn seed(store: &Store) -> ItemMutationResult {
    store
        .item_mutate(
            &key(),
            "seed",
            None,
            &[create("p"), create("q"), create("c")],
        )
        .await
        .unwrap()
}

async fn children(store: &Store, parent: &str, expected: usize) -> Vec<ItemEdge> {
    let mut after = String::new();
    let mut edges = Vec::new();
    loop {
        let page = store
            .item_children(&key(), Some(parent), &after, 37)
            .await
            .unwrap();
        edges.extend(page.entries.into_iter().map(|entry| entry.edge.unwrap()));
        assert!(edges.len() <= expected);
        if !page.has_more {
            break;
        }
        assert_ne!(after, page.through);
        after = page.through;
    }
    assert_eq!(edges.len(), expected);
    assert_eq!(
        edges
            .iter()
            .map(|edge| &edge.id)
            .collect::<BTreeSet<_>>()
            .len(),
        expected
    );
    assert!(
        edges
            .windows(2)
            .all(|pair| pair[0].position < pair[1].position)
    );
    assert!(
        edges
            .iter()
            .all(|edge| edge.parent == parent && edge.alive && edge.visible)
    );
    edges
}

fn assert_order(edges: &[ItemEdge], expected: &[&str], ids: &BTreeMap<String, String>) {
    assert_eq!(
        edges
            .iter()
            .map(|edge| edge.name.as_str())
            .collect::<Vec<_>>(),
        expected
    );
    for edge in edges {
        assert_eq!(edge.id, ids[&edge.name]);
    }
}

#[tokio::test]
async fn consecutive_end_links_preserve_mixed_parents_and_relative_neighbors() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let seeded = seed(&store).await;
    let p = &seeded.created_items["p"];
    let q = &seeded.created_items["q"];
    let c = &seeded.created_items["c"];
    let anchors = store
        .item_mutate(
            &key(),
            "anchors",
            None,
            &[
                link("pa", p, c, ItemOrderTarget::End),
                link("qa", q, c, ItemOrderTarget::End),
            ],
        )
        .await
        .unwrap();
    let mutations = [
        link("p1", p, c, ItemOrderTarget::End),
        link("p2", p, c, ItemOrderTarget::End),
        link("q1", q, c, ItemOrderTarget::End),
        link("q2", q, c, ItemOrderTarget::End),
        link("p3", p, c, ItemOrderTarget::End),
        link("p4", p, c, ItemOrderTarget::End),
        link(
            "p-after",
            p,
            c,
            ItemOrderTarget::After {
                edge_id: anchors.created_edges["pa"].clone(),
            },
        ),
        link(
            "q-after",
            q,
            c,
            ItemOrderTarget::After {
                edge_id: anchors.created_edges["qa"].clone(),
            },
        ),
        ItemMutation::ReorderEdge {
            edge_id: anchors.created_edges["pa"].clone(),
            order: ItemOrderTarget::End,
        },
        link(
            "p-before",
            p,
            c,
            ItemOrderTarget::Before {
                edge_id: anchors.created_edges["pa"].clone(),
            },
        ),
        link("p5", p, c, ItemOrderTarget::End),
        link("p6", p, c, ItemOrderTarget::End),
    ];
    let result = store
        .item_mutate(&key(), "mixed", None, &mutations)
        .await
        .unwrap();
    let mut ids = anchors.created_edges;
    ids.extend(result.created_edges.clone());
    assert_eq!(result.created_edges.len(), 11);
    assert_eq!(result.state.edge_count, 13);
    let p_edges = children(&store, p, 9).await;
    let q_edges = children(&store, q, 4).await;
    assert_order(
        &p_edges,
        &[
            "p-after", "p1", "p2", "p3", "p4", "p-before", "pa", "p5", "p6",
        ],
        &ids,
    );
    assert_order(&q_edges, &["qa", "q-after", "q1", "q2"], &ids);
    let mut duplicate = result.clone();
    duplicate.receipt.duplicate = true;
    assert_eq!(
        store
            .item_mutate(&key(), "mixed", None, &mutations)
            .await
            .unwrap(),
        duplicate
    );
    assert_eq!(store.item_rebuild(&key()).await.unwrap(), result.state);
    assert_eq!(children(&store, p, 9).await, p_edges);
    assert_eq!(children(&store, q, 4).await, q_edges);
    store.close().await.unwrap();
}

#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
    records: usize,
    bytes: usize,
    hash: Vec<u8>,
}

async fn entry_snapshots(store: &Store, expected: usize) -> BTreeMap<String, Snapshot> {
    let query = Query::select()
        .columns([
            Alias::new("doc_id"),
            Alias::new("records"),
            Alias::new("snapshot_bytes"),
            Alias::new("snapshot_hash"),
            Alias::new("snapshot"),
        ])
        .from(Alias::new("weft_item_shard"))
        .and_where(Expr::col(Alias::new("app_id")).eq(key().app_id))
        .and_where(Expr::col(Alias::new("workspace_id")).eq(key().workspace_id))
        .and_where(Expr::col(Alias::new("kind")).eq("entries"))
        .order_by(Alias::new("doc_id"), Order::Asc)
        .to_owned();
    let snapshots: BTreeMap<_, _> = store
        .connection()
        .query_all(&query)
        .await
        .unwrap()
        .into_iter()
        .map(|row| {
            let id: String = row.try_get("", "doc_id").unwrap();
            let records = usize::try_from(row.try_get::<i32>("", "records").unwrap()).unwrap();
            let bytes = usize::try_from(row.try_get::<i32>("", "snapshot_bytes").unwrap()).unwrap();
            let hash: Vec<u8> = row.try_get("", "snapshot_hash").unwrap();
            let snapshot: Vec<u8> = row.try_get("", "snapshot").unwrap();
            assert!((1..=4096).contains(&records));
            assert!((1..=8 * 1024 * 1024).contains(&bytes));
            assert_eq!(bytes, snapshot.len());
            assert_eq!(hash.as_slice(), blake3::hash(&snapshot).as_bytes());
            (
                id,
                Snapshot {
                    records,
                    bytes,
                    hash,
                },
            )
        })
        .collect();
    assert_eq!(
        snapshots
            .values()
            .map(|snapshot| snapshot.records)
            .sum::<usize>(),
        expected
    );
    snapshots
}

const BATCH_SIZE: usize = 128;
const BATCHES: usize = 8;

fn byte_links(batch: usize, parent: &str, child: &str) -> Vec<ItemMutation> {
    (batch * BATCH_SIZE..(batch + 1) * BATCH_SIZE)
        .map(|index| {
            // Independent deterministic payloads must exceed a real encoded checkpoint,
            // rather than relying on compressible padding or a smaller test-only budget.
            const ALPHABET: &[u8; 64] =
                b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
            let mut hash = blake3::Hasher::new_derive_key("weft.link-shard-bytes.fixture.v1");
            hash.update(&(index as u64).to_le_bytes());
            let mut bytes = vec![0; 14 * 1024];
            hash.finalize_xof().fill(&mut bytes);
            let payload: String = bytes
                .into_iter()
                .map(|byte| char::from(ALPHABET[usize::from(byte & 63)]))
                .collect();
            let properties = ItemProperties::from([
                ("ordinal".into(), serde_json::json!(index)),
                ("payload".into(), serde_json::Value::String(payload)),
            ]);
            assert!(serde_json::to_vec(&properties).unwrap().len() <= 16 * 1024);
            ItemMutation::Link {
                temp_id: format!("entry-{index:04}"),
                parent: ItemRef::Id(parent.into()),
                child: ItemRef::Id(child.into()),
                name: format!("entry-{index:04}"),
                properties,
                order: ItemOrderTarget::End,
            }
        })
        .collect()
}

#[tokio::test]
async fn consecutive_end_link_prefixes_cross_byte_shards_and_replay_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("link-shard-bytes.db").display()
    );
    let mut store = Store::open(&url).await.unwrap();
    let seeded = seed(&store).await;
    let p = &seeded.created_items["p"];
    let c = &seeded.created_items["c"];
    let mut committed = Vec::new();
    let mut before = BTreeMap::<String, Snapshot>::new();
    let mut crossed_within_command = false;
    for batch in 0..BATCHES {
        let command = format!("byte-links-{batch}");
        let mutations = byte_links(batch, p, c);
        assert!(
            serde_json::to_vec(&(&key(), &command, None::<&[ItemPeerVersion]>, &mutations))
                .unwrap()
                .len()
                <= 4 * 1024 * 1024
        );
        let result = store
            .item_mutate(&key(), &command, None, &mutations)
            .await
            .unwrap();
        assert!(result.receipt.durable && result.receipt.applied && !result.receipt.duplicate);
        assert!(result.created_items.is_empty());
        assert_eq!(result.created_edges.len(), BATCH_SIZE);
        assert_eq!(result.state.item_count, 3);
        assert_eq!(result.state.edge_count, ((batch + 1) * BATCH_SIZE) as u64);
        assert_eq!(result.state.head, batch as u64 + 2);
        assert_eq!(result.state.change_head, batch as u64 + 2);
        assert_eq!(result.state.pending, 0);
        let after = entry_snapshots(&store, (batch + 1) * BATCH_SIZE).await;
        crossed_within_command |= after
            .iter()
            .filter(|(id, snapshot)| {
                snapshot.records > before.get(*id).map_or(0, |old| old.records)
            })
            .count()
            > 1;
        before = after;
        committed.push(result);
    }
    assert!(
        crossed_within_command,
        "at least one accepted command must span Entry shards"
    );
    const {
        assert!(
            BATCHES * BATCH_SIZE < 4096,
            "this fixture must hit bytes before records"
        );
    }
    assert!(before.len() > 1);
    assert!(
        before
            .values()
            .map(|snapshot| snapshot.bytes)
            .sum::<usize>()
            > 8 * 1024 * 1024
    );
    let ordered = children(&store, p, BATCHES * BATCH_SIZE).await;
    for (batch, result) in committed.iter().enumerate() {
        for (edge, mutation) in ordered[batch * BATCH_SIZE..(batch + 1) * BATCH_SIZE]
            .iter()
            .zip(byte_links(batch, p, c))
        {
            let ItemMutation::Link {
                temp_id,
                name,
                properties,
                ..
            } = mutation
            else {
                unreachable!()
            };
            assert_eq!(edge.id, result.created_edges[&temp_id]);
            assert_eq!(edge.name, name);
            assert_eq!(edge.child, *c);
            assert_eq!(edge.properties, properties);
        }
    }
    let stats = store.item_cache_stats();
    assert!(stats.peak_docs <= 8 && stats.candidate_peak_docs <= 8);
    assert!(stats.peak_encoded_bytes <= 64 * 1024 * 1024);
    assert!(stats.candidate_peak_encoded_bytes <= 64 * 1024 * 1024);
    store.close().await.unwrap();
    store = Store::open_existing(&url).await.unwrap();
    assert_eq!(store.item_cache_stats().resident_docs, 0);
    let state = committed.last().unwrap().state.clone();
    for (batch, original) in committed.iter().enumerate() {
        let mut duplicate = original.clone();
        duplicate.receipt.duplicate = true;
        duplicate.state = state.clone();
        assert_eq!(
            store
                .item_mutate(
                    &key(),
                    &format!("byte-links-{batch}"),
                    None,
                    &byte_links(batch, p, c)
                )
                .await
                .unwrap(),
            duplicate
        );
    }
    assert_eq!(store.item_state(&key()).await.unwrap(), state);
    assert_eq!(entry_snapshots(&store, BATCHES * BATCH_SIZE).await, before);
    assert_eq!(children(&store, p, BATCHES * BATCH_SIZE).await, ordered);
    store.close().await.unwrap();
}

#[tokio::test]
async fn later_invalid_or_missing_links_roll_back_the_entire_prefix_and_receipt() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let seeded = seed(&store).await;
    let p = &seeded.created_items["p"];
    let c = &seeded.created_items["c"];
    let mut invalid_name = link("invalid", p, c, ItemOrderTarget::End);
    if let ItemMutation::Link { name, .. } = &mut invalid_name {
        *name = "..".into();
    }
    let mut missing_temp = link("missing-temp", p, c, ItemOrderTarget::End);
    if let ItemMutation::Link { child, .. } = &mut missing_temp {
        *child = ItemRef::Temp("not-created".into());
    }
    let invalid_properties = ItemMutation::Link {
        temp_id: "invalid-properties".into(),
        parent: ItemRef::Id(p.clone()),
        child: ItemRef::Id(c.clone()),
        name: "invalid-properties".into(),
        properties: ItemProperties::from([("".into(), serde_json::json!(1))]),
        order: ItemOrderTarget::End,
    };
    let prefix = [
        ItemMutation::SetTitle {
            item: ItemRef::Id(p.clone()),
            title: "must roll back".into(),
        },
        link("first", p, c, ItemOrderTarget::End),
        link("second", p, c, ItemOrderTarget::End),
        link("third", p, c, ItemOrderTarget::End),
    ];
    for (invalid, expected) in [
        (invalid_name, ItemError::InvalidMutation),
        (invalid_properties, ItemError::InvalidMutation),
        (missing_temp, ItemError::InvalidMutation),
        (
            link("first", p, c, ItemOrderTarget::End),
            ItemError::InvalidMutation,
        ),
        (
            link(
                "missing",
                p,
                &uuid::Uuid::new_v4().to_string(),
                ItemOrderTarget::End,
            ),
            ItemError::NotFound,
        ),
    ] {
        let mut mutations: Vec<_> = prefix.iter().cloned().chain([invalid]).collect();
        // A later missing endpoint must not mask the first invalid mutation.
        mutations.push(link(
            "unreached",
            p,
            &uuid::Uuid::new_v4().to_string(),
            ItemOrderTarget::End,
        ));
        for _ in 0..2 {
            assert_eq!(
                store
                    .item_mutate(&key(), "rollback", None, &mutations)
                    .await,
                Err(expected.clone())
            );
            assert_eq!(store.item_state(&key()).await.unwrap(), seeded.state);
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
            assert!(children(&store, p, 0).await.is_empty());
            assert!(entry_snapshots(&store, 0).await.is_empty());
        }
    }
    // A failed command cannot bind its digest or expose partial created identities.
    let result = store
        .item_mutate(&key(), "rollback", None, &prefix)
        .await
        .unwrap();
    assert!(!result.receipt.duplicate);
    assert_eq!(result.created_edges.len(), 3);
    assert_order(
        &children(&store, p, 3).await,
        &["first", "second", "third"],
        &result.created_edges,
    );
    store.close().await.unwrap();
}
