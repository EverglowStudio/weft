//! Real Store contracts for bounded Entry reads and per-edge error precedence.
use super::*;
use crate::Store;
use loro::{ExportMode, LoroDoc, LoroValue};
use sea_orm::sea_query::ExprTrait;
use uuid::Uuid;

const RELATION: &str = "test:rebuild-read-batch";

struct Fixture {
    key: ItemSpaceKey,
    rows: Vec<edge::Model>,
    ids: Vec<Uuid>,
    raw: Vec<u8>,
    owner: u64,
    parent: String,
    child: String,
}

async fn edge_rows(store: &Store, key: &ItemSpaceKey) -> Vec<edge::Model> {
    let mut rows = db!(edge::Entity::find()
        .filter(
            edge::Column::SpaceId
                .into_expr()
                .eq(physical_keys::space_expr(key))
        )
        .all(store.connection()))
    .unwrap();
    rows.sort_by_key(|row| Uuid::from_slice(&row.edge_id).unwrap());
    rows
}

async fn seed(store: &Store) -> Fixture {
    let key = ItemSpaceKey {
        app_id: "rebuild-read-batch".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    };
    let made = store
        .item_mutate(
            &key,
            "items",
            None,
            &(0..READ_ROWS * 2)
                .map(|i| ItemMutation::Create {
                    temp_id: format!("item-{i}"),
                    kind: ItemContentKind::Metadata,
                    types: vec![],
                    title: format!("item-{i}"),
                    properties: Default::default(),
                    file: None,
                })
                .collect::<Vec<_>>(),
        )
        .await
        .unwrap();
    let parent = made.created_items["item-0"].clone();
    let child = made.created_items["item-1"].clone();
    // The first chunk has 160 distinct endpoint keys. Its two-edge tail reuses
    // those endpoints and includes a self-loop, without making a large fixture.
    let links = (0..READ_ROWS + 2)
        .map(|i| {
            let pair = if i < READ_ROWS { i } else { 0 };
            ItemMutation::Link {
                temp_id: format!("edge-{i}"),
                parent: ItemRef::Id(parent.clone()),
                child: ItemRef::Id(
                    made.created_items
                        [&format!("item-{}", if i == READ_ROWS + 1 { 0 } else { pair * 2 + 1 })]
                        .clone(),
                ),
                relation: RELATION.into(),
                types: vec![],
                name: format!("edge-{i}"),
                properties: if i == 0 {
                    ItemProperties::from([("payload".into(), serde_json::json!("x".repeat(8192)))])
                } else {
                    Default::default()
                },
                order: ItemOrderTarget::End,
            }
        })
        .collect::<Vec<_>>();
    let linked = store
        .item_mutate(&key, "edges", None, &links)
        .await
        .unwrap();
    // Allocate siblings together, then move them to the independent final parents.
    // Rebuild still sees a full chunk of distinct endpoints in a single historical shard.
    let moves = (0..READ_ROWS + 2)
        .map(|i| {
            let pair = if i < READ_ROWS { i } else { 0 };
            ItemMutation::MoveEdge {
                edge_id: linked.created_edges[&format!("edge-{i}")].clone(),
                parent: ItemRef::Id(made.created_items[&format!("item-{}", pair * 2)].clone()),
                order: ItemOrderTarget::End,
            }
        })
        .collect::<Vec<_>>();
    store.item_mutate(&key, "move", None, &moves).await.unwrap();
    store
        .item_mutate(
            &key,
            "tombstones",
            None,
            &[
                ItemMutation::Delete {
                    item: ItemRef::Id(child.clone()),
                },
                ItemMutation::Unlink {
                    edge_id: linked.created_edges["edge-1"].clone(),
                },
            ],
        )
        .await
        .unwrap();
    let rows = edge_rows(store, &key).await;
    assert_eq!(rows.len(), READ_ROWS + 2);
    assert!(rows.iter().all(|row| row.doc_id == rows[0].doc_id));
    let ids = rows
        .iter()
        .map(|row| Uuid::from_slice(&row.edge_id).unwrap())
        .collect();
    let tx = persistence::begin(store).await.unwrap();
    let row = persistence::lock_space(&tx, &key).await.unwrap();
    let mut loaded = cache::Candidates::new();
    store
        .load_shard(
            &tx,
            &key,
            row.peer_id.parse().unwrap(),
            &mut loaded,
            &rows[0].doc_id,
        )
        .await
        .unwrap();
    let checkpoint = loaded.remove(&rows[0].doc_id).unwrap();
    let raw = checkpoint.doc.export(ExportMode::all_updates()).unwrap();
    let owner = checkpoint.owner;
    db!(tx.rollback()).unwrap();
    Fixture {
        key,
        rows,
        ids,
        raw,
        owner,
        parent,
        child,
    }
}

async fn visible(store: &Store, fixture: &Fixture) -> Vec<ItemEntry> {
    let page = store
        .item_query(
            &fixture.key,
            &ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: fixture.parent.clone(),
                    relation: RELATION.into(),
                },
                predicate: ItemFilter::default().into(),
                order: vec![],
            },
            "",
            MAX_ITEM_PAGE,
        )
        .await
        .unwrap();
    assert!(!page.has_more);
    page.entries
}

async fn normalized(store: &Store, key: &ItemSpaceKey) -> Vec<edge::Model> {
    Store::check_offline(store.connection()).await.unwrap();
    let mut rows = edge_rows(store, key).await;
    // Rebuild republishes all canonical rows at the unchanged current head.
    // The integrity check above verifies both endpoint keys against their UUIDs.
    // Rebuilding can reassign the local owner and endpoint keys.
    for row in &mut rows {
        row.valid_from = 0;
        row.local_id = 0;
        row.parent_key = 0;
        row.child_key = 0;
    }
    rows
}

async fn live_contract(store: &Store, fixture: &Fixture) {
    for restoring in [false, true] {
        if restoring {
            store
                .item_mutate(
                    &fixture.key,
                    "normal-after-rebuild",
                    None,
                    &[
                        ItemMutation::Restore {
                            item: ItemRef::Id(fixture.child.clone()),
                        },
                        ItemMutation::SetEdgeName {
                            edge_id: physical_keys::uuid_string(&fixture.rows[READ_ROWS].edge_id)
                                .unwrap(),
                            name: "normal update".into(),
                        },
                    ],
                )
                .await
                .unwrap();
        }
        let state = store.item_state(&fixture.key).await.unwrap();
        let rows = normalized(store, &fixture.key).await;
        let query = visible(store, fixture).await;
        assert_eq!(query.len(), if restoring { 3 } else { 1 });
        assert_eq!(store.item_rebuild(&fixture.key).await.unwrap(), state);
        assert_eq!(normalized(store, &fixture.key).await, rows);
        assert_eq!(visible(store, fixture).await, query);
    }
}

async fn bounds_contract(store: &Store, fixture: &Fixture) {
    let doc = LoroDoc::new();
    doc.import(&fixture.raw).unwrap();
    let root = doc.get_map("entries");
    let mut chunk = RebuildReadChunk::new(&root, fixture.ids.iter().copied());
    assert_eq!(chunk.owners.len(), READ_ROWS);
    let unique_endpoints = fixture.rows[..READ_ROWS]
        .iter()
        .flat_map(|row| [&row.parent_id, &row.child_id])
        .collect::<std::collections::BTreeSet<_>>()
        .len();
    assert_eq!(chunk.endpoints.len(), unique_endpoints);
    assert!(!chunk.owners_loaded && !chunk.endpoints_loaded);
    let tx = persistence::begin(store).await.unwrap();
    persistence::lock_space(&tx, &fixture.key).await.unwrap();
    let space_id = physical_keys::ensure_space(&tx, &fixture.key)
        .await
        .unwrap();
    let owner = chunk
        .owner(&tx, space_id, &fixture.rows[0].edge_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(owner, EdgeOwner::from_model(&fixture.rows[0]));
    assert!(chunk.owners_loaded);
    // The deleted canonical endpoint is present. Visibility is a later concern.
    assert!(
        chunk
            .endpoint(
                &tx,
                space_id,
                &Uuid::from_slice(&fixture.rows[0].child_id).unwrap()
            )
            .await
            .unwrap()
            .is_some()
    );
    assert!(chunk.endpoints_loaded);
    assert_eq!(chunk.owners.len(), READ_ROWS);
    assert_eq!(chunk.endpoints.len(), unique_endpoints);
    let mut tail = RebuildReadChunk::new(&root, fixture.ids.iter().copied().skip(READ_ROWS));
    assert_eq!(tail.owners.len(), 2);
    assert_eq!(
        tail.endpoints.len(),
        fixture.rows[READ_ROWS..]
            .iter()
            .flat_map(|row| [&row.parent_id, &row.child_id])
            .collect::<std::collections::BTreeSet<_>>()
            .len()
    );
    assert!(
        tail.owner(&tx, space_id, &fixture.rows[READ_ROWS].edge_id)
            .await
            .unwrap()
            .is_some()
    );
    db!(tx.rollback()).unwrap();
}

#[derive(Clone, Copy)]
enum Fault {
    ForeignCreator(usize),
    Missing(usize),
    InvalidUuid(usize),
    Properties(usize),
}

fn changed(fixture: &Fixture, faults: &[Fault], other_shard: bool) -> (String, Vec<u8>) {
    let doc = LoroDoc::new();
    doc.import(&fixture.raw).unwrap();
    let root = doc.get_map("entries");
    for fault in faults {
        match *fault {
            Fault::ForeignCreator(at) => {
                let meta = crdt::entity(&root, fixture.ids[at]).unwrap();
                let header = crdt::edge_header(&meta).unwrap();
                crdt::set_edge_header(
                    &meta,
                    header.child,
                    Uuid::now_v7(),
                    &header.relation,
                    &header.initial_placement,
                    &header.initial_name,
                )
                .unwrap();
            }
            Fault::Missing(at) | Fault::InvalidUuid(at) => {
                let meta = crdt::entity(&root, fixture.ids[at]).unwrap();
                if matches!(*fault, Fault::Missing(_)) {
                    let header = crdt::edge_header(&meta).unwrap();
                    crdt::set_edge_header(
                        &meta,
                        Uuid::now_v7(),
                        header.created_by,
                        &header.relation,
                        &header.initial_placement,
                        &header.initial_name,
                    )
                    .unwrap();
                } else {
                    meta.insert(crdt::HEADER, LoroValue::Binary(vec![0; 15].into()))
                        .unwrap();
                }
            }
            Fault::Properties(at) => {
                crdt::entity(&root, fixture.ids[at])
                    .unwrap()
                    .insert(crdt::PROPERTY_PREFIX, "not-a-map")
                    .unwrap();
            }
        }
    }
    // Different shard identity must still read and reject the committed owner.
    // No persisted rows or transport receipts are rewritten by this fixture.
    let doc_id = if other_shard {
        let id = uuid::Uuid::now_v7().to_string();
        doc.get_map("shard").insert("id", id.as_str()).unwrap();
        id
    } else {
        fixture.rows[0].doc_id.clone()
    };
    doc.commit();
    (doc_id, doc.export(ExportMode::all_updates()).unwrap())
}

struct Attempt {
    result: ItemResult<()>,
    projected: u64,
    loads: Option<(bool, bool)>,
}

async fn attempt(
    store: &Store,
    fixture: &Fixture,
    input: &(String, Vec<u8>),
    rebuild: bool,
    clear: bool,
) -> Attempt {
    let tx = persistence::begin(store).await.unwrap();
    let mut row = persistence::lock_space(&tx, &fixture.key).await.unwrap();
    retained_inputs::require_unretained(&tx, &fixture.key)
        .await
        .unwrap();
    if clear {
        db!(edge::Entity::delete_many()
            .filter(
                edge::Column::SpaceId
                    .into_expr()
                    .eq(physical_keys::space_expr(&fixture.key))
            )
            .exec(&tx))
        .unwrap();
        graph_index::clear(&tx, &fixture.key, false).await.unwrap();
        row.edge_records = 0;
        row.edge_count = 0;
        row.projection_bytes -= fixture
            .rows
            .iter()
            .map(|edge| edge.projected_bytes)
            .sum::<i64>();
    }
    let mut candidate = cache::fresh(
        &fixture.key,
        input.0.clone(),
        ItemShardKind::Entries,
        fixture.owner,
        row.peer_id.parse().unwrap(),
        false,
    )
    .unwrap();
    candidate
        .import(std::slice::from_ref(&input.1), ItemError::Schema)
        .unwrap();
    let next = row.change_head;
    let mut endpoints = RebuildEndpoints::default();
    let result = if rebuild {
        project_for_rebuild(
            &tx,
            &fixture.key,
            &mut row,
            &mut candidate,
            next,
            &mut endpoints,
        )
        .await
    } else {
        let mut ctx = ProjectionContext::new(&tx, &fixture.key).await.unwrap();
        project_one(&tx, &fixture.key, &mut row, &mut candidate, next, &mut ctx).await
    };
    let loads = endpoints
        .reads
        .as_ref()
        .map(|chunk| (chunk.owners_loaded, chunk.endpoints_loaded));
    let projected = candidate.projected_edges;
    let result = match result {
        Err(error) => {
            store
                .finish_items::<()>(&fixture.key, tx, Err(error), false)
                .await
        }
        Ok(()) => {
            db!(tx.rollback()).unwrap();
            Ok(())
        }
    };
    Attempt {
        result,
        projected,
        loads,
    }
}

async fn error_contract(store: &Store, fixture: &Fixture) {
    use Fault::*;
    let original = edge_rows(store, &fixture.key).await;
    let state = store.item_state(&fixture.key).await.unwrap();
    let cases = [
        (
            vec![ForeignCreator(1), Missing(1), Properties(2)],
            ItemError::InvalidBatch,
            1,
        ),
        (
            vec![ForeignCreator(READ_ROWS), Properties(READ_ROWS + 1)],
            ItemError::InvalidBatch,
            READ_ROWS as u64,
        ),
        (vec![Missing(1), Properties(2)], ItemError::InvalidBatch, 1),
        (
            vec![Missing(READ_ROWS), Properties(READ_ROWS + 1)],
            ItemError::InvalidBatch,
            READ_ROWS as u64,
        ),
        (vec![Properties(0), Missing(1)], ItemError::Schema, 0),
        (vec![Properties(1), ForeignCreator(1)], ItemError::Schema, 1),
        (vec![InvalidUuid(1), Missing(2)], ItemError::InvalidBatch, 1),
        (vec![Missing(1), InvalidUuid(2)], ItemError::InvalidBatch, 1),
    ];
    for (faults, expected, prefix) in cases {
        let input = changed(fixture, &faults, false);
        for rebuild in [false, true] {
            let result = attempt(store, fixture, &input, rebuild, true).await;
            assert_eq!(result.result, Err(expected.clone()));
            assert_eq!(result.projected, prefix);
            if rebuild && prefix == 0 {
                assert_eq!(
                    result.loads,
                    Some((false, false)),
                    "no early SQL before bad properties"
                );
            }
            assert_eq!(edge_rows(store, &fixture.key).await, original);
            assert_eq!(store.item_state(&fixture.key).await.unwrap(), state);
        }
    }
    let other = changed(fixture, &[], true);
    for rebuild in [false, true] {
        let result = attempt(store, fixture, &other, rebuild, false).await;
        assert_eq!(result.result, Err(ItemError::Conflict));
        assert_eq!(result.projected, 0);
        assert_eq!(edge_rows(store, &fixture.key).await, original);
    }
    // Failed candidates and read sets are discarded. Retry the unchanged raw
    // source in a new real transaction through both original and rebuild paths.
    let repaired = (fixture.rows[0].doc_id.clone(), fixture.raw.clone());
    for rebuild in [false, true] {
        let result = attempt(store, fixture, &repaired, rebuild, true).await;
        assert_eq!(result.result, Ok(()));
        assert_eq!(result.projected, (READ_ROWS + 2) as u64);
        assert_eq!(edge_rows(store, &fixture.key).await, original);
    }
    assert_eq!(store.item_state(&fixture.key).await.unwrap(), state);
}

async fn contract(store: &Store) {
    let fixture = seed(store).await;
    bounds_contract(store, &fixture).await;
    error_contract(store, &fixture).await;
    live_contract(store, &fixture).await;
}

#[tokio::test]
async fn sqlite_rebuild_entry_read_batches_preserve_order_and_rollback() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    contract(&store).await;
    store.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a fresh empty isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
async fn postgres_rebuild_entry_read_batches_preserve_order_and_rollback() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    Store::migrate(&url).await.unwrap();
    let store = Store::open(&url).await.unwrap();
    contract(&store).await;
    store.close().await.unwrap();
}
