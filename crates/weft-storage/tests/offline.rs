#![cfg(not(target_arch = "wasm32"))]

#[path = "item_support/physical.rs"]
mod physical;

use std::{collections::BTreeMap, fs, path::Path, time::SystemTime};
use weft_storage::{
    OfflineFileCursor, OfflineReadyFile, Store, StoreError,
    items::*,
    relay::{AcknowledgeRelay, RelayEnvelope, RelayTarget},
    sea_orm::{
        ConnectOptions, ConnectionTrait, Database, DatabaseConnection, TransactionTrait,
        sea_query::{Alias, Expr, ExprTrait, Func, Query, Table},
    },
};

type Snapshot = BTreeMap<String, (Vec<u8>, SystemTime)>;

fn snapshot(root: &Path) -> Snapshot {
    fs::read_dir(root)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            let metadata = entry.metadata().unwrap();
            (
                entry.file_name().to_str().unwrap().to_owned(),
                (
                    fs::read(entry.path()).unwrap(),
                    metadata.modified().unwrap(),
                ),
            )
        })
        .collect()
}

async fn read_only(file: &Path) -> DatabaseConnection {
    let mut options = ConnectOptions::new(format!("sqlite:{}?mode=ro", file.display()));
    options
        .max_connections(1)
        .min_connections(1)
        .sqlx_logging(false)
        .map_sqlx_sqlite_opts(|options| {
            options
                .read_only(true)
                .create_if_missing(false)
                .immutable(true)
                .pragma("query_only", "ON")
        });
    Database::connect(options).await.unwrap()
}

fn space(app: &str, workspace: &str) -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: app.into(),
        workspace_id: workspace.into(),
    }
}

async fn seed(store: &Store, key: &ItemSpaceKey) -> String {
    let result = store
        .item_mutate(
            key,
            "seed",
            None,
            &[
                ItemMutation::Create {
                    temp_id: "folder".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![DIRECTORY_TYPE.into()],
                    title: "folder".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "file".into(),
                    kind: ItemContentKind::File,
                    types: vec![],
                    title: "file".into(),
                    properties: Default::default(),
                    file: Some(ItemFile {
                        hash: "a".repeat(64),
                        size: 5,
                        media_type: "application/octet-stream".into(),
                    }),
                },
                ItemMutation::Create {
                    temp_id: "document".into(),
                    kind: ItemContentKind::Text,
                    types: vec![],
                    title: "document".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Link {
                    relation: DIRECTORY_RELATION.into(),
                    types: vec![],
                    temp_id: "entry".into(),
                    parent: ItemRef::Temp("folder".into()),
                    child: ItemRef::Temp("file".into()),
                    name: "file".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    let id = result.created_items["file"].clone();
    store
        .item_record_file_fact(
            key,
            &id,
            &LocalFileFact {
                hash: "a".repeat(64),
                size: 5,
                verified_bytes: 5,
                status: LocalFileStatus::Ready,
            },
            false,
        )
        .await
        .unwrap();
    id
}

async fn unchanged_check(root: &Path) -> Result<weft_storage::OfflineCheck, StoreError> {
    let before = snapshot(root);
    let connection = read_only(&root.join("store.db")).await;
    let result = Store::check_offline(&connection).await;
    connection.close().await.unwrap();
    assert_eq!(
        snapshot(root),
        before,
        "check changed DB, WAL, SHM or directory entries"
    );
    result
}

#[tokio::test]
async fn current_schema_and_ready_page_use_only_borrowed_read_only_connection() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("store.db");
    let store = Store::open(&format!("sqlite:{}", file.display()))
        .await
        .unwrap();
    let key = space("offline", "current");
    let id = seed(&store, &key).await;
    // Historical source choices need not have a live pairing record.
    store
        .item_set_file_choice(&key, &id, Some("removed-pairing"), false)
        .await
        .unwrap();
    let identity = store.identity().await.unwrap();
    store.close().await.unwrap();
    let before = snapshot(dir.path());
    let connection = read_only(&file).await;
    assert_eq!(
        Store::check_offline(&connection).await.unwrap().node_id,
        identity
    );
    let page = Store::offline_ready_files(&connection, None, 1)
        .await
        .unwrap();
    assert_eq!(
        page.files,
        vec![OfflineReadyFile {
            hash: "a".repeat(64),
            size: 5
        }]
    );
    assert!(page.next.is_none());
    // This also proves query_only/mode=ro was not accidentally lost in setup.
    assert!(
        connection
            .execute(
                Query::update()
                    .table(Alias::new("weft_metadata"))
                    .value(Alias::new("owner_id"), "must-not-write")
            )
            .await
            .is_err()
    );
    connection.close().await.unwrap();
    assert_eq!(snapshot(dir.path()), before);
    assert!(!dir.path().join("store.db-wal").exists());
    assert!(!dir.path().join("store.db-shm").exists());
}

#[tokio::test]
async fn old_schemas_and_half_missing_current_schema_are_rejected_without_writes() {
    for table in [
        "weft_metadata",
        "weft_item_space",
        "weft_item_body_state",
        "weft_relay_metadata",
        "missing-body",
        "missing-pairing",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&format!("sqlite:{}", dir.path().join("store.db").display()))
            .await
            .unwrap();
        seed(&store, &space("offline", "old")).await;
        if let Some(missing) = table.strip_prefix("missing-") {
            let name = if missing == "body" {
                "weft_item_body_update"
            } else {
                "weft_pairing"
            };
            store
                .connection()
                .execute(Table::drop().table(Alias::new(name)))
                .await
                .unwrap();
        } else {
            store
                .connection()
                .execute(
                    Query::update()
                        .table(Alias::new(table))
                        .value(Alias::new("schema_version"), 0),
                )
                .await
                .unwrap();
        }
        store.close().await.unwrap();
        assert!(
            matches!(unchanged_check(dir.path()).await, Err(StoreError::Schema)),
            "{table}"
        );
    }
}

#[tokio::test]
async fn sql_orphans_unknown_states_and_ready_mismatches_are_not_repaired() {
    for (table, column, value) in [
        ("weft_item", "doc_id", Expr::val("missing-shard")),
        ("weft_item", "created_by", Expr::val("missing-operation")),
        ("weft_item", "kind", Expr::val("future-kind")),
        ("weft_item", "kind", Expr::val("folder")),
        ("weft_item", "kind", Expr::val("document")),
        ("weft_item", "kind", Expr::val("message")),
        (
            "weft_item_edge",
            "parent_id",
            Expr::val(uuid::Uuid::now_v7().as_bytes().to_vec()),
        ),
        (
            "weft_item_edge",
            "child_id",
            Expr::val(uuid::Uuid::now_v7().as_bytes().to_vec()),
        ),
        (
            "weft_item_edge",
            "parent_key",
            Expr::col(Alias::new("child_key")),
        ),
        (
            "weft_item_edge",
            "child_key",
            Expr::col(Alias::new("parent_key")),
        ),
        ("weft_item_local_file", "hash", Expr::val("b".repeat(64))),
        ("weft_item_local_file", "verified_bytes", Expr::val(4_i64)),
        ("weft_item_local_file", "status", Expr::val("future-status")),
        (
            "weft_item_body_update",
            "item_id",
            Expr::val(uuid::Uuid::now_v7().to_string()),
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&format!("sqlite:{}", dir.path().join("store.db").display()))
            .await
            .unwrap();
        seed(&store, &space("offline", "corruption")).await;
        let changed = store
            .connection()
            .execute(
                Query::update()
                    .table(Alias::new(table))
                    .value(Alias::new(column), value),
            )
            .await
            .unwrap();
        assert!(
            changed.rows_affected() > 0,
            "corruption fixture did not touch {table}"
        );
        store.close().await.unwrap();
        assert!(
            matches!(unchanged_check(dir.path()).await, Err(StoreError::Schema)),
            "{table}.{column}"
        );
    }
}

#[tokio::test]
async fn ready_pages_cross_namespace_boundaries_without_offsets_or_losing_duplicates() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("store.db");
    let store = Store::open(&format!("sqlite:{}", file.display()))
        .await
        .unwrap();
    let mut expected = Vec::new();
    for key in [space("a", "a"), space("a", "z"), space("z", "a")] {
        let mutations = (0..44)
            .map(|index| ItemMutation::Create {
                temp_id: format!("f{index}"),
                kind: ItemContentKind::File,
                types: vec![],
                title: "file".into(),
                properties: Default::default(),
                file: Some(ItemFile {
                    hash: blake3::hash(&[index]).to_hex().to_string(),
                    size: u64::from(index) + 1,
                    media_type: "application/octet-stream".into(),
                }),
            })
            .collect::<Vec<_>>();
        let created = store
            .item_mutate(&key, "seed", None, &mutations)
            .await
            .unwrap();
        let tx = store.connection().begin().await.unwrap();
        for index in 0..44_u8 {
            let id = &created.created_items[&format!("f{index}")];
            let hash = blake3::hash(&[index]).to_hex().to_string();
            store
                .item_record_file_fact_in_transaction(
                    &tx,
                    &key,
                    id,
                    &LocalFileFact {
                        hash: hash.clone(),
                        size: u64::from(index) + 1,
                        verified_bytes: u64::from(index) + 1,
                        status: LocalFileStatus::Ready,
                    },
                    false,
                )
                .await
                .unwrap();
            expected.push((
                OfflineFileCursor {
                    app_id: key.app_id.clone(),
                    workspace_id: key.workspace_id.clone(),
                    item_id: id.clone(),
                },
                OfflineReadyFile {
                    hash,
                    size: u64::from(index) + 1,
                },
            ));
        }
        tx.commit().await.unwrap();
    }
    expected.sort_by(|(a, _), (b, _)| {
        (&a.app_id, &a.workspace_id, &a.item_id).cmp(&(&b.app_id, &b.workspace_id, &b.item_id))
    });
    store.close().await.unwrap();
    let before = snapshot(dir.path());
    let connection = read_only(&file).await;
    Store::check_offline(&connection).await.unwrap();
    for limit in [1, 43, 128] {
        let mut after = None;
        let mut seen = 0;
        loop {
            let page = Store::offline_ready_files(&connection, after, limit)
                .await
                .unwrap();
            let end = (seen + limit as usize).min(expected.len());
            assert_eq!(
                page.files,
                expected[seen..end]
                    .iter()
                    .map(|(_, file)| file.clone())
                    .collect::<Vec<_>>()
            );
            seen = end;
            if seen == expected.len() {
                assert!(page.next.is_none());
                break;
            }
            assert_eq!(page.next, Some(expected[seen - 1].0.clone()));
            after = page.next;
        }
    }
    for limit in [0, 129, u32::MAX] {
        assert!(matches!(
            Store::offline_ready_files(&connection, None, limit).await,
            Err(StoreError::Schema)
        ));
    }
    assert!(matches!(
        Store::offline_ready_files(
            &connection,
            Some(OfflineFileCursor {
                app_id: "a".into(),
                workspace_id: "a".into(),
                item_id: "not-a-uuid".into(),
            }),
            1
        )
        .await,
        Err(StoreError::Schema)
    ));
    connection.close().await.unwrap();
    assert_eq!(snapshot(dir.path()), before);
}

#[tokio::test]
async fn unapplied_durable_state_is_rejected_even_if_header_pending_is_incorrectly_zero() {
    for (table, column, value) in [
        ("weft_item_space", "pending", Expr::val(1)),
        ("weft_item_operation", "applied", Expr::val(false)),
        ("weft_item_operation", "durable", Expr::val(false)),
        ("weft_item_body_state", "pending", Expr::val(1)),
        ("weft_item_body_update", "applied", Expr::val(false)),
        ("weft_item_local_file", "status", Expr::val("downloading")),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&format!("sqlite:{}", dir.path().join("store.db").display()))
            .await
            .unwrap();
        seed(&store, &space("offline", "pending")).await;
        let changed = store
            .connection()
            .execute(
                Query::update()
                    .table(Alias::new(table))
                    .value(Alias::new(column), value),
            )
            .await
            .unwrap();
        assert!(changed.rows_affected() > 0);
        store.close().await.unwrap();
        assert!(
            matches!(unchanged_check(dir.path()).await, Err(StoreError::Schema)),
            "{table}.{column}"
        );
    }
}

#[tokio::test]
async fn body_before_organization_is_valid_but_a_durable_body_dependency_gap_is_not() {
    let source = Store::open("sqlite::memory:").await.unwrap();
    let key = space("body-first", "offline");
    let made = source
        .item_mutate(
            &key,
            "document",
            None,
            &[ItemMutation::Create {
                temp_id: "document".into(),
                kind: ItemContentKind::Text,
                types: vec![],
                title: "body first".into(),
                file: None,
                properties: Default::default(),
            }],
        )
        .await
        .unwrap();
    let body = ItemBodyKey {
        space: key,
        item_id: made.created_items["document"].clone(),
    };
    source
        .item_body_edit(&body, "edit", None, "body content")
        .await
        .unwrap();
    let page = source.item_body_page(&body, 0, 64).await.unwrap();
    assert!(page.entries.len() >= 2);
    for pending in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let target = Store::open(&format!("sqlite:{}", dir.path().join("store.db").display()))
            .await
            .unwrap();
        let entries = if pending {
            &page.entries[page.entries.len() - 1..]
        } else {
            &page.entries[..]
        };
        let imports = entries
            .iter()
            .map(|entry| ItemBodyImport {
                key: entry.key.clone(),
                schema_version: entry.schema_version,
                batch_id: entry.batch_id.clone(),
                bytes: entry.bytes.clone(),
            })
            .collect::<Vec<_>>();
        let result = target.item_body_import_many(&body, &imports).await.unwrap();
        assert_eq!(result.state.pending > 0, pending);
        assert!(result.receipts.iter().all(|receipt| receipt.durable));
        target.close().await.unwrap();
        let checked = unchanged_check(dir.path()).await;
        if pending {
            assert!(matches!(checked, Err(StoreError::Schema)));
        } else {
            checked.unwrap();
        }
    }
    source.close().await.unwrap();
}

#[tokio::test]
async fn complete_organization_fragments_with_missing_dependencies_still_block_offline_check() {
    let source = Store::open("sqlite::memory:").await.unwrap();
    let key = space("organization", "durable-pending");
    let file = seed(&source, &key).await;
    source
        .item_mutate(
            &key,
            "rename",
            None,
            &[ItemMutation::SetTitle {
                item: ItemRef::Id(file),
                title: "renamed".into(),
            }],
        )
        .await
        .unwrap();
    let page = source.item_page(&key, None, 0, 128).await.unwrap();
    let manifest = &page.entries.last().unwrap().manifest;
    assert!(manifest.writer.counter > 1);
    let dir = tempfile::tempdir().unwrap();
    let target = Store::open(&format!("sqlite:{}", dir.path().join("store.db").display()))
        .await
        .unwrap();
    target.item_receive_manifest(&key, manifest).await.unwrap();
    for part in &manifest.parts {
        for offset in (0..part.bytes).step_by(MAX_ITEM_FRAGMENT_CHUNK_BYTES) {
            let chunk = source
                .item_fragment(&key, &manifest.batch_id, &part.doc_id, offset)
                .await
                .unwrap()
                .unwrap();
            target.item_receive_fragment(&key, &chunk).await.unwrap();
        }
    }
    let result = target.item_receive_manifest(&key, manifest).await.unwrap();
    assert!(result.receipts[0].durable && !result.receipts[0].applied);
    target.close().await.unwrap();
    assert!(matches!(
        unchanged_check(dir.path()).await,
        Err(StoreError::Schema)
    ));
    source.close().await.unwrap();
}

#[tokio::test]
async fn relay_delivery_requires_the_actual_durable_ack_before_offline_admission() {
    for acknowledge in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&format!("sqlite:{}", dir.path().join("store.db").display()))
            .await
            .unwrap();
        let envelope = RelayEnvelope::new(
            RelayTarget {
                app_id: "relay".into(),
                workspace_id: "offline".into(),
                node_id: "remote".into(),
            },
            "command".into(),
            b"context".to_vec(),
            b"payload".to_vec(),
        )
        .unwrap();
        let receipt = store.relay_submit(&envelope).await.unwrap();
        if acknowledge {
            store
                .relay_acknowledge(&AcknowledgeRelay {
                    command: envelope.command,
                    revision: receipt.revision,
                })
                .await
                .unwrap();
        }
        store.close().await.unwrap();
        let result = unchanged_check(dir.path()).await;
        if acknowledge {
            result.unwrap();
        } else {
            assert!(matches!(result, Err(StoreError::Schema)));
        }
    }
}

#[tokio::test]
async fn ready_tombstones_are_enumerated_and_orphan_ready_rows_cannot_disappear_in_a_join() {
    for orphan in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("store.db");
        let store = Store::open(&format!("sqlite:{}", file.display()))
            .await
            .unwrap();
        let key = space("offline", "tombstone");
        let id = seed(&store, &key).await;
        store
            .item_mutate(
                &key,
                "delete",
                None,
                &[ItemMutation::Delete {
                    item: ItemRef::Id(id.clone()),
                }],
            )
            .await
            .unwrap();
        if orphan {
            // Remove graph references before breaking only the Ready-file binding.
            store
                .connection()
                .execute(
                    Query::delete()
                        .from_table(Alias::new("weft_item_edge"))
                        .and_where(Expr::col(Alias::new("child_id")).eq(physical::uuid(&id))),
                )
                .await
                .unwrap();
            store
                .connection()
                .execute(
                    Query::delete()
                        .from_table(Alias::new("weft_item"))
                        .and_where(Expr::col(Alias::new("item_id")).eq(physical::uuid(&id))),
                )
                .await
                .unwrap();
        }
        store.close().await.unwrap();
        let before = snapshot(dir.path());
        let connection = read_only(&file).await;
        let checked = Store::check_offline(&connection).await;
        let page = Store::offline_ready_files(&connection, None, 128).await;
        if orphan {
            assert!(matches!(checked, Err(StoreError::Schema)));
            assert!(matches!(page, Err(StoreError::Schema)));
        } else {
            checked.unwrap();
            assert_eq!(
                page.unwrap().files,
                vec![OfflineReadyFile {
                    hash: "a".repeat(64),
                    size: 5
                }]
            );
        }
        connection.close().await.unwrap();
        assert_eq!(snapshot(dir.path()), before);
    }
}

#[tokio::test]
async fn offline_admission_checks_each_large_summary_without_writes() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("store.db").display());
    let store = Store::open(&url).await.unwrap();
    let creates = (0..=MAX_CHANGE_SUMMARY_IDS)
        .map(|i| ItemMutation::Create {
            temp_id: format!("id-{i}"),
            kind: ItemContentKind::Metadata,
            types: vec![],
            title: format!("Item {i}"),
            properties: Default::default(),
            file: None,
        })
        .collect::<Vec<_>>();
    for workspace in ["first", "last"] {
        let key = space("offline", workspace);
        store
            .item_mutate(&key, "many", None, &creates)
            .await
            .unwrap();
    }
    store.close().await.unwrap();
    unchanged_check(dir.path()).await.unwrap();

    // Progressively truncate the last real envelope, including its magic.
    let truncate = |length: i32| {
        Expr::from(Func::cust("substr").args([
            Expr::col("change_summary"),
            Expr::val(1_i32),
            Expr::val(length),
        ]))
    };
    for invalid in [
        truncate(128),
        truncate(3),
        truncate(2),
        Expr::val(vec![b' '; MAX_CHANGE_SUMMARY_BYTES + 1]),
        Expr::val(vec![b' '; MAX_ITEM_PAGE_BYTES + 1]),
    ] {
        let store = Store::open_existing(&url).await.unwrap();
        let changed = store
            .connection()
            .execute(
                Query::update()
                    .table(Alias::new("weft_item_operation"))
                    .value("change_summary", invalid)
                    .and_where(Expr::col("workspace_id").eq("last")),
            )
            .await
            .unwrap();
        assert_eq!(changed.rows_affected(), 1);
        store.close().await.unwrap();
        assert!(matches!(
            unchanged_check(dir.path()).await,
            Err(StoreError::Schema)
        ));
    }
}
