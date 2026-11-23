#![cfg(not(target_arch = "wasm32"))]

use std::collections::{BTreeMap, BTreeSet};
use weft_storage::{
    Store,
    items::*,
    sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Cond, Expr, ExprTrait, JoinType, Order, Query},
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
        kind: ItemContentKind::Metadata,
        types: vec![DIRECTORY_TYPE.into()],
        title: name.into(),
        properties: ItemProperties::new(),
        file: None,
    }
}

fn link(name: &str, parent: &str, child: &str, order: ItemOrderTarget) -> ItemMutation {
    graph_link(name, parent, child, DIRECTORY_RELATION, &[], order)
}

const AUTHORED: &str = "fixture:authored";
const TAGGED: &str = "fixture:tagged";

fn graph_link(
    name: &str,
    parent: &str,
    child: &str,
    relation: &str,
    types: &[&str],
    order: ItemOrderTarget,
) -> ItemMutation {
    ItemMutation::Link {
        relation: relation.into(),
        types: types.iter().map(|value| (*value).into()).collect(),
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
    related(store, parent, DIRECTORY_RELATION, expected, 37).await
}

async fn related(
    store: &Store,
    parent: &str,
    relation: &str,
    expected: usize,
    page_size: u32,
) -> Vec<ItemEdge> {
    let query = ItemQuery {
        scope: ItemQueryScope::Children {
            parent: parent.into(),
            relation: relation.into(),
        },
        predicate: ItemPredicate::And {
            predicates: vec![ItemPredicate::Filter {
                filter: ItemFilter::default(),
            }],
        },
        order: vec![],
    };
    let mut after = String::new();
    let mut edges = Vec::new();
    loop {
        let page = store
            .item_query(&key(), &query, &after, page_size)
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
    assert!(edges.iter().all(|edge| edge.parent == parent
        && edge.relation == relation
        && edge.alive
        && edge.visible));
    edges
}

fn assert_link(edge: &ItemEdge, mutation: &ItemMutation, ids: &BTreeMap<String, String>) {
    let ItemMutation::Link {
        temp_id,
        parent: ItemRef::Id(parent),
        child: ItemRef::Id(child),
        relation,
        types,
        name,
        properties,
        ..
    } = mutation
    else {
        panic!("expected a link with resolved endpoints")
    };
    let mut types = types.clone();
    types.sort();
    types.dedup();
    assert_eq!(edge.id, ids[temp_id]);
    assert_eq!(edge.parent, *parent);
    assert_eq!(edge.child, *child);
    assert_eq!(edge.relation, *relation);
    assert_eq!(edge.types, types);
    assert_eq!(edge.name, *name);
    assert_eq!(edge.properties, *properties);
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
async fn consecutive_end_links_preserve_mixed_views_types_and_relative_neighbors() {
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
        graph_link(
            "p1",
            p,
            c,
            DIRECTORY_RELATION,
            &["fixture:red"],
            ItemOrderTarget::End,
        ),
        graph_link(
            "a1",
            p,
            c,
            AUTHORED,
            &["fixture:z", "fixture:a", "fixture:a"],
            ItemOrderTarget::End,
        ),
        graph_link(
            "p2",
            p,
            c,
            DIRECTORY_RELATION,
            &["fixture:blue"],
            ItemOrderTarget::End,
        ),
        graph_link("t1", p, c, TAGGED, &["fixture:tag"], ItemOrderTarget::End),
        link("q1", q, c, ItemOrderTarget::End),
        graph_link("qa1", q, c, AUTHORED, &[], ItemOrderTarget::End),
        link("q2", q, c, ItemOrderTarget::End),
        graph_link("qt1", q, c, TAGGED, &["fixture:tag"], ItemOrderTarget::End),
        link("p3", p, c, ItemOrderTarget::End),
        graph_link(
            "a2",
            p,
            c,
            AUTHORED,
            &["fixture:blue"],
            ItemOrderTarget::End,
        ),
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
        graph_link(
            "qa2",
            q,
            c,
            AUTHORED,
            &["fixture:new"],
            ItemOrderTarget::End,
        ),
        link("p5", p, c, ItemOrderTarget::End),
        graph_link(
            "a3",
            p,
            c,
            AUTHORED,
            &["fixture:green"],
            ItemOrderTarget::End,
        ),
        link("p6", p, c, ItemOrderTarget::End),
    ];
    let result = store
        .item_mutate(&key(), "mixed", None, &mutations)
        .await
        .unwrap();
    let mut ids = anchors.created_edges;
    ids.extend(result.created_edges.clone());
    assert_eq!(result.created_edges.len(), 18);
    assert_eq!(result.state.edge_count, 20);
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
    let mut views = Vec::new();
    for (parent, relation, names) in [
        (p, AUTHORED, vec!["a1", "a2", "a3"]),
        (q, AUTHORED, vec!["qa1", "qa2"]),
        (p, TAGGED, vec!["t1"]),
        (q, TAGGED, vec!["qt1"]),
    ] {
        let edges = related(&store, parent, relation, names.len(), 1).await;
        assert_order(&edges, &names, &ids);
        views.push((parent, relation, edges));
    }
    for mutation in &mutations {
        if let ItemMutation::Link { temp_id, .. } = mutation {
            let edge = p_edges
                .iter()
                .chain(&q_edges)
                .chain(views.iter().flat_map(|(_, _, edges)| edges))
                .find(|edge| edge.id == ids[temp_id])
                .unwrap();
            assert_link(edge, mutation, &ids);
        }
    }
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
    for (parent, relation, edges) in views {
        assert_eq!(
            related(&store, parent, relation, edges.len(), 1).await,
            edges
        );
    }
    store.close().await.unwrap();
}

#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
    records: usize,
    bytes: usize,
    hash: Vec<u8>,
}

async fn entry_snapshots(store: &Store, expected: usize) -> BTreeMap<String, Snapshot> {
    let col = |table: &str, column: &str| Expr::col((Alias::new(table), Alias::new(column)));
    let query = Query::select()
        .column((Alias::new("s"), Alias::new("doc_id")))
        .column((Alias::new("s"), Alias::new("records")))
        .column((Alias::new("s"), Alias::new("snapshot_bytes")))
        .column((Alias::new("s"), Alias::new("snapshot_hash")))
        .column((Alias::new("c"), Alias::new("snapshot")))
        .from_as(Alias::new("weft_item_shard"), Alias::new("s"))
        .join_as(
            JoinType::InnerJoin,
            Alias::new("weft_item_shard_checkpoint"),
            Alias::new("c"),
            Cond::all()
                .add(col("c", "app_id").eq(col("s", "app_id")))
                .add(col("c", "workspace_id").eq(col("s", "workspace_id")))
                .add(col("c", "doc_id").eq(col("s", "doc_id"))),
        )
        .and_where(col("s", "app_id").eq(key().app_id))
        .and_where(col("s", "workspace_id").eq(key().workspace_id))
        .and_where(col("s", "kind").eq("entries"))
        .order_by((Alias::new("s"), Alias::new("doc_id")), Order::Asc)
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
            assert!((1..=MAX_ITEM_ENTRY_SHARD_RECORDS).contains(&records));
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

fn mixed_link(index: usize, p: &str, q: &str, child: &str) -> ItemMutation {
    let relation = [DIRECTORY_RELATION, AUTHORED, TAGGED][index % 3];
    let types: &[&str] = match index % 4 {
        0 => &[],
        1 => &["fixture:source"],
        2 => &["fixture:edge", "fixture:source"],
        _ => &["fixture:other"],
    };
    let mut mutation = graph_link(
        &format!("entry-{index:04}"),
        if index.is_multiple_of(2) { p } else { q },
        child,
        relation,
        types,
        ItemOrderTarget::End,
    );
    if let ItemMutation::Link { name, .. } = &mut mutation {
        // Only directory names use the directory naming rules.
        if relation == AUTHORED {
            name.clear();
        } else if relation == TAGGED {
            *name = "../tag".into();
        }
    }
    mutation
}

async fn assert_mixed_links(
    store: &Store,
    mutations: &[ItemMutation],
    ids: &BTreeMap<String, String>,
) -> Vec<ItemEdge> {
    let mut views = BTreeMap::<(&str, &str), Vec<&ItemMutation>>::new();
    for mutation in mutations {
        let ItemMutation::Link {
            parent: ItemRef::Id(parent),
            relation,
            ..
        } = mutation
        else {
            panic!("expected a link with a resolved parent")
        };
        views.entry((parent, relation)).or_default().push(mutation);
    }
    let mut result = Vec::new();
    for ((parent, relation), expected) in views {
        let edges = related(store, parent, relation, expected.len(), 37).await;
        for (edge, mutation) in edges.iter().zip(expected) {
            assert_link(edge, mutation, ids);
        }
        result.extend(edges);
    }
    result
}

fn byte_links(batch: usize, p: &str, q: &str, child: &str) -> Vec<ItemMutation> {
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
            let mut mutation = mixed_link(index, p, q, child);
            if let ItemMutation::Link {
                properties: target, ..
            } = &mut mutation
            {
                *target = properties;
            }
            mutation
        })
        .collect()
}

#[tokio::test]
async fn mixed_end_link_prefixes_cross_byte_shards_and_replay_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("link-shard-bytes.db").display()
    );
    let mut store = Store::open(&url).await.unwrap();
    let seeded = seed(&store).await;
    let p = &seeded.created_items["p"];
    let q = &seeded.created_items["q"];
    let c = &seeded.created_items["c"];
    let mut committed = Vec::new();
    let mut expected = Vec::new();
    let mut ids = BTreeMap::new();
    let mut before = BTreeMap::<String, Snapshot>::new();
    let mut crossed_within_command = false;
    for batch in 0..BATCHES {
        let command = format!("byte-links-{batch}");
        let mutations = byte_links(batch, p, q, c);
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
        store.item_checkpoint(&key()).await.unwrap();
        let after = entry_snapshots(&store, (batch + 1) * BATCH_SIZE).await;
        crossed_within_command |= after
            .iter()
            .filter(|(id, snapshot)| {
                snapshot.records > before.get(*id).map_or(0, |old| old.records)
            })
            .count()
            > 1;
        before = after;
        expected.extend(mutations);
        ids.extend(result.created_edges.clone());
        committed.push(result);
    }
    assert!(
        crossed_within_command,
        "at least one accepted command must span Entry shards"
    );
    const {
        assert!(
            BATCHES * BATCH_SIZE < MAX_ITEM_ENTRY_SHARD_RECORDS,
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
    let ordered = assert_mixed_links(&store, &expected, &ids).await;
    let stats = store.item_cache_stats();
    assert!(stats.peak_docs <= MAX_ITEM_CACHE_DOCS && stats.candidate_peak_docs <= 8);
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
                    &byte_links(batch, p, q, c)
                )
                .await
                .unwrap(),
            duplicate
        );
    }
    assert_eq!(store.item_state(&key()).await.unwrap(), state);
    assert_eq!(entry_snapshots(&store, BATCHES * BATCH_SIZE).await, before);
    assert_eq!(assert_mixed_links(&store, &expected, &ids).await, ordered);
    store.close().await.unwrap();
}

#[tokio::test]
async fn mixed_end_link_prefixes_cross_the_record_limit_without_consuming_rejected_positions() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let seeded = seed(&store).await;
    let p = &seeded.created_items["p"];
    // A single initial parent exercises record rollover within its allocation bucket.
    let c = &seeded.created_items["c"];
    const BEFORE: usize = MAX_ITEM_ENTRY_SHARD_RECORDS - 17;
    const ADDED: usize = 64;
    let mut expected: Vec<_> = (0..BEFORE)
        .map(|index| mixed_link(index, p, p, c))
        .collect();
    let mut ids = BTreeMap::new();
    for (batch, mutations) in expected.chunks(MAX_ITEM_MUTATIONS).enumerate() {
        let result = store
            .item_mutate(&key(), &format!("fill-{batch}"), None, mutations)
            .await
            .unwrap();
        ids.extend(result.created_edges);
    }
    store.item_checkpoint(&key()).await.unwrap();
    let before = entry_snapshots(&store, BEFORE).await;
    assert_eq!(
        before.len(),
        1,
        "this fixture must hit records before bytes"
    );
    let mutations: Vec<_> = (BEFORE..BEFORE + ADDED)
        .map(|index| mixed_link(index, p, p, c))
        .collect();
    let before_state = store.item_state(&key()).await.unwrap();
    let mut invalid = mutations.clone();
    invalid.push(graph_link(
        "invalid-after-split",
        p,
        c,
        AUTHORED,
        &[""],
        ItemOrderTarget::End,
    ));
    assert_eq!(
        store
            .item_mutate(&key(), "cross-records", None, &invalid)
            .await,
        Err(ItemError::InvalidMutation)
    );
    assert_eq!(store.item_state(&key()).await.unwrap(), before_state);
    assert_eq!(entry_snapshots(&store, BEFORE).await, before);
    let result = store
        .item_mutate(&key(), "cross-records", None, &mutations)
        .await
        .unwrap();
    assert_eq!(result.created_edges.len(), ADDED);
    assert_eq!(result.state.edge_count, (BEFORE + ADDED) as u64);
    ids.extend(result.created_edges.clone());
    expected.extend(mutations.clone());
    store.item_checkpoint(&key()).await.unwrap();
    let after = entry_snapshots(&store, BEFORE + ADDED).await;
    assert_eq!(after.len(), 2);
    let old_id = before.keys().next().unwrap();
    assert_eq!(after[old_id].records, MAX_ITEM_ENTRY_SHARD_RECORDS);
    assert_eq!(
        after
            .iter()
            .find(|(id, _)| !before.contains_key(*id))
            .unwrap()
            .1
            .records,
        ADDED - 17
    );
    let ordered = assert_mixed_links(&store, &expected, &ids).await;
    let mut duplicate = result.clone();
    duplicate.receipt.duplicate = true;
    assert_eq!(
        store
            .item_mutate(&key(), "cross-records", None, &mutations)
            .await
            .unwrap(),
        duplicate
    );
    assert_eq!(store.item_rebuild(&key()).await.unwrap(), result.state);
    assert_eq!(assert_mixed_links(&store, &expected, &ids).await, ordered);
    store.close().await.unwrap();
}

#[tokio::test]
async fn later_invalid_or_missing_mixed_links_roll_back_the_entire_prefix_and_receipt() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let seeded = store
        .item_mutate(
            &key(),
            "seed",
            None,
            &[
                create("p"),
                create("q"),
                create("c"),
                create("dead"),
                ItemMutation::Delete {
                    item: ItemRef::Temp("dead".into()),
                },
            ],
        )
        .await
        .unwrap();
    let p = &seeded.created_items["p"];
    let q = &seeded.created_items["q"];
    let c = &seeded.created_items["c"];
    let dead = &seeded.created_items["dead"];
    let mut invalid_name = link("invalid", q, c, ItemOrderTarget::End);
    if let ItemMutation::Link { name, .. } = &mut invalid_name {
        *name = "..".into();
    }
    let mut missing_temp = graph_link("missing-temp", q, c, AUTHORED, &[], ItemOrderTarget::End);
    if let ItemMutation::Link { child, .. } = &mut missing_temp {
        *child = ItemRef::Temp("not-created".into());
    }
    let invalid_properties = ItemMutation::Link {
        relation: TAGGED.into(),
        types: vec![],
        temp_id: "invalid-properties".into(),
        parent: ItemRef::Id(q.clone()),
        child: ItemRef::Id(c.clone()),
        name: "invalid-properties".into(),
        properties: ItemProperties::from([("".into(), serde_json::json!(1))]),
        order: ItemOrderTarget::End,
    };
    let invalid_type = graph_link("bad-type", q, c, AUTHORED, &[""], ItemOrderTarget::End);
    let invalid_relation = graph_link("bad-relation", q, c, "", &[], ItemOrderTarget::End);
    let mut missing_parent_temp =
        graph_link("bad-parent-temp", q, c, TAGGED, &[], ItemOrderTarget::End);
    if let ItemMutation::Link { parent, .. } = &mut missing_parent_temp {
        *parent = ItemRef::Temp("not-created".into());
    }
    let mut deep_properties = graph_link("too-deep", q, c, TAGGED, &[], ItemOrderTarget::End);
    if let ItemMutation::Link { properties, .. } = &mut deep_properties {
        let mut value = serde_json::json!(0);
        for _ in 0..33 {
            value = serde_json::json!([value]);
        }
        // This passes the shallow JSON-size check but fails ordered CRDT writing.
        properties.insert("nested".into(), value);
    }
    let prefix = [
        ItemMutation::SetTitle {
            item: ItemRef::Id(p.clone()),
            title: "must roll back".into(),
        },
        link("first", p, c, ItemOrderTarget::End),
        graph_link(
            "second",
            q,
            c,
            AUTHORED,
            &["fixture:red"],
            ItemOrderTarget::End,
        ),
        graph_link(
            "third",
            p,
            c,
            TAGGED,
            &["fixture:blue"],
            ItemOrderTarget::End,
        ),
        graph_link("fourth", q, c, AUTHORED, &[], ItemOrderTarget::End),
    ];
    for (invalid, expected) in [
        (invalid_name, ItemError::InvalidMutation),
        (invalid_properties, ItemError::InvalidMutation),
        (missing_temp, ItemError::InvalidMutation),
        (missing_parent_temp, ItemError::InvalidMutation),
        (invalid_type.clone(), ItemError::InvalidMutation),
        (invalid_relation, ItemError::InvalidMutation),
        (deep_properties, ItemError::Capacity),
        (
            graph_link("first", q, c, TAGGED, &[], ItemOrderTarget::End),
            ItemError::InvalidMutation,
        ),
        (
            graph_link(
                "missing-parent",
                &uuid::Uuid::now_v7().to_string(),
                c,
                AUTHORED,
                &[],
                ItemOrderTarget::End,
            ),
            ItemError::NotFound,
        ),
        (
            graph_link("deleted-parent", dead, c, TAGGED, &[], ItemOrderTarget::End),
            ItemError::NotFound,
        ),
        (
            graph_link("deleted-child", q, dead, TAGGED, &[], ItemOrderTarget::End),
            ItemError::NotFound,
        ),
        (
            link(
                "missing",
                p,
                &uuid::Uuid::now_v7().to_string(),
                ItemOrderTarget::End,
            ),
            ItemError::NotFound,
        ),
    ] {
        let mut mutations: Vec<_> = prefix.iter().cloned().chain([invalid]).collect();
        // Later type and endpoint errors must not mask an earlier capacity,
        // naming or endpoint error, even when the ordering view changes.
        mutations.push(invalid_type.clone());
        mutations.push(link(
            "unreached",
            p,
            &uuid::Uuid::now_v7().to_string(),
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
            for parent in [p, q] {
                for relation in [DIRECTORY_RELATION, AUTHORED, TAGGED] {
                    assert!(related(&store, parent, relation, 0, 1).await.is_empty());
                }
            }
            assert!(entry_snapshots(&store, 0).await.is_empty());
        }
    }
    // A failed command cannot bind its digest or expose partial created identities.
    let result = store
        .item_mutate(&key(), "rollback", None, &prefix)
        .await
        .unwrap();
    assert!(!result.receipt.duplicate);
    assert_eq!(result.created_edges.len(), 4);
    assert_mixed_links(&store, &prefix[1..], &result.created_edges).await;
    store.close().await.unwrap();
}
