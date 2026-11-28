#![cfg(not(target_arch = "wasm32"))]

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use loro::{
    Container, ContainerID, ContainerTrait, ContainerType, ExportMode, LoroDoc, LoroMap,
    ValueOrContainer,
};
use std::collections::BTreeMap;
use weft_storage::{
    Store,
    items::*,
    sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Query},
    },
};

struct Batch {
    manifest: ItemManifest,
    chunks: Vec<ItemFragmentChunk>,
}

impl Batch {
    async fn commit(
        store: &Store,
        key: &ItemSpaceKey,
        command: &str,
        mutations: &[ItemMutation],
    ) -> Self {
        let result = store
            .item_mutate(key, command, None, mutations)
            .await
            .unwrap();
        let manifest = store
            .item_manifest(key, &result.receipt.batch_id)
            .await
            .unwrap()
            .unwrap();
        let mut chunks = Vec::new();
        for part in &manifest.parts {
            for offset in (0..part.bytes).step_by(MAX_ITEM_FRAGMENT_CHUNK_BYTES) {
                chunks.push(
                    store
                        .item_fragment(key, &manifest.batch_id, &part.doc_id, offset)
                        .await
                        .unwrap()
                        .unwrap(),
                );
            }
        }
        Self { manifest, chunks }
    }

    async fn try_receive(&self, store: &Store) -> ItemResult<bool> {
        let key = &self.manifest.space;
        for chunk in &self.chunks {
            assert!(store.item_receive_fragment(key, chunk).await?.durable);
        }
        Ok(store
            .item_receive_manifest(key, &self.manifest)
            .await?
            .receipts[0]
            .applied)
    }

    async fn receive(&self, store: &Store) -> bool {
        self.try_receive(store).await.unwrap()
    }

    fn item_id(&self) -> &str {
        &self.manifest.created_items["item"]
    }
}

async fn seed(key: &ItemSpaceKey, n: usize) -> Batch {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let title = format!("seed-{n}");
    let batch = Batch::commit(
        &store,
        key,
        &title,
        &[ItemMutation::Create {
            temp_id: "item".into(),
            kind: ItemContentKind::Metadata,
            title: title.clone(),
            types: vec![],
            properties: Default::default(),
            file: None,
        }],
    )
    .await;
    store.close().await.unwrap();
    batch
}

fn rename(id: &str, title: &str) -> ItemMutation {
    ItemMutation::SetTitle {
        item: ItemRef::Id(id.to_owned()),
        title: title.to_owned(),
    }
}

async fn offline_write(key: &ItemSpaceKey, seed: &Batch, index: usize) -> Batch {
    let writer = Store::open("sqlite::memory:").await.unwrap();
    assert!(seed.receive(&writer).await);
    let title = format!("offline-{index}");
    let batch = Batch::commit(&writer, key, &title, &[rename(seed.item_id(), &title)]).await;
    writer.close().await.unwrap();
    batch
}

type ShardHeads = BTreeMap<String, BTreeMap<String, ItemPeerVersion>>;

async fn heads(store: &Store) -> ShardHeads {
    let rows = store
        .connection()
        .query_all(
            Query::select()
                .from(Alias::new("weft_item_shard"))
                .columns(["doc_id", "heads"].map(Alias::new)),
        )
        .await
        .unwrap();
    rows.into_iter()
        .map(|row| {
            let data: Vec<u8> = row.try_get("", "heads").unwrap();
            (
                row.try_get("", "doc_id").unwrap(),
                serde_json::from_slice(&data).unwrap(),
            )
        })
        .collect()
}

#[tokio::test]
async fn deterministic_mergeable_entities_survive_delete_restore_and_rebuild() {
    let key = ItemSpaceKey {
        app_id: "birth".into(),
        workspace_id: "import".into(),
    };
    let source = Store::open("sqlite::memory:").await.unwrap();
    let replica = Store::open("sqlite::memory:").await.unwrap();
    let made = Batch::commit(
        &source,
        &key,
        "create",
        &[
            ItemMutation::Create {
                temp_id: "item".into(),
                kind: ItemContentKind::Metadata,
                title: "item".into(),
                types: vec![],
                properties: [("role".into(), serde_json::json!("primary"))].into(),
                file: None,
            },
            ItemMutation::Link {
                temp_id: "edge".into(),
                parent: ItemRef::Temp("item".into()),
                child: ItemRef::Temp("item".into()),
                relation: DIRECTORY_RELATION.into(),
                types: vec![],
                name: "self".into(),
                properties: [("confirmed".into(), serde_json::json!(true))].into(),
                order: ItemOrderTarget::End,
            },
        ],
    )
    .await;
    let item = made.item_id();
    let edge = &made.manifest.created_edges["edge"];
    assert!(made.receive(&replica).await);
    let deleted = Batch::commit(
        &source,
        &key,
        "delete",
        &[
            ItemMutation::Unlink {
                edge_id: edge.clone(),
            },
            ItemMutation::Delete {
                item: ItemRef::Id(item.into()),
            },
        ],
    )
    .await;
    assert!(deleted.receive(&replica).await);
    let before = replica.item_state(&key).await.unwrap();
    assert_eq!(before.item_count, 0);
    assert_eq!(before.edge_count, 0);
    let rebuilt_deleted = replica.item_rebuild(&key).await.unwrap();
    assert_eq!(rebuilt_deleted.applied_version, before.applied_version);
    assert_eq!(rebuilt_deleted.item_count, 0);
    assert_eq!(rebuilt_deleted.edge_count, 0);
    let restored_batch = Batch::commit(
        &source,
        &key,
        "restore",
        &[
            ItemMutation::Restore {
                item: ItemRef::Id(item.into()),
            },
            ItemMutation::RestoreEdge {
                edge_id: edge.clone(),
            },
        ],
    )
    .await;
    assert!(restored_batch.receive(&replica).await);
    let restored = replica.item_state(&key).await.unwrap();
    assert_eq!(restored.item_count, 1);
    assert_eq!(restored.edge_count, 1);
    assert_eq!(
        replica.item_get(&key, item).await.unwrap(),
        source.item_get(&key, item).await.unwrap()
    );
    let rebuilt_restored = replica.item_rebuild(&key).await.unwrap();
    assert_eq!(rebuilt_restored.applied_version, restored.applied_version);
    assert_eq!(rebuilt_restored.item_count, 1);
    assert_eq!(rebuilt_restored.edge_count, 1);
    source.close().await.unwrap();
    replica.close().await.unwrap();
}

#[tokio::test]
async fn sixty_five_offline_writers_converge_in_both_orders_and_rebuild() {
    let key = ItemSpaceKey {
        app_id: "frontiers".into(),
        workspace_id: "opposite".into(),
    };
    let seed = seed(&key, 0).await;
    let left = Store::open("sqlite::memory:").await.unwrap();
    let right = Store::open("sqlite::memory:").await.unwrap();
    assert!(seed.receive(&left).await);
    assert!(seed.receive(&right).await);
    let mut batches = Vec::new();
    for n in 0..65 {
        let batch = offline_write(&key, &seed, n).await;
        assert!(batch.receive(&left).await);
        batches.push(batch);
    }
    for batch in batches.iter().rev() {
        assert!(batch.receive(&right).await);
    }
    let expected: BTreeMap<_, _> = batches
        .iter()
        .map(|b| (b.manifest.batch_id.clone(), b.manifest.writer.clone()))
        .collect();
    let item = left.item_get(&key, seed.item_id()).await.unwrap().unwrap();
    let version = left.item_state(&key).await.unwrap().applied_version;
    for receiver in [&left, &right] {
        let before = heads(receiver).await;
        assert_eq!(before[&seed.manifest.parts[0].doc_id], expected);
        assert_eq!(
            receiver.item_rebuild(&key).await.unwrap().applied_version,
            version
        );
        assert_eq!(heads(receiver).await, before);
        assert_eq!(
            receiver
                .item_get(&key, seed.item_id())
                .await
                .unwrap()
                .unwrap(),
            item
        );
    }
    left.close().await.unwrap();
    right.close().await.unwrap();
}

#[tokio::test]
async fn nine_shards_collapse_513_heads_and_wait_for_an_unlisted_predecessor() {
    let key = ItemSpaceKey {
        app_id: "frontiers".into(),
        workspace_id: "multi".into(),
    };
    let source = Store::open("sqlite::memory:").await.unwrap();
    let target = Store::open("sqlite::memory:").await.unwrap();
    let mut writes = Vec::new();
    let mut rename_all = Vec::new();
    for shard in 0..9 {
        let seed = seed(&key, shard).await;
        assert!(seed.receive(&source).await);
        assert!(seed.receive(&target).await);
        rename_all.push(rename(seed.item_id(), "together"));
        for n in 0..57 {
            let batch = offline_write(&key, &seed, shard * 57 + n).await;
            assert!(batch.receive(&source).await);
            writes.push(batch);
        }
    }
    let before = heads(&source).await;
    assert_eq!(before.len(), 9);
    assert!(before.values().all(|h| h.len() == 57));
    let combined = Batch::commit(&source, &key, "cross-shard", &rename_all).await;
    assert_eq!(combined.manifest.parts.len(), 9);
    assert_eq!(combined.manifest.dependencies.len(), MAX_ITEM_DEPENDENCIES);
    assert!(!combined.receive(&target).await);
    let omitted = writes
        .iter()
        .position(|w| {
            !combined
                .manifest
                .dependencies
                .contains(&w.manifest.batch_id)
        })
        .unwrap();
    let last = writes.swap_remove(omitted);
    for batch in writes.iter().rev() {
        assert!(batch.receive(&target).await);
    }
    let pending = target.item_pending(&key, "", 1).await.unwrap();
    assert_eq!(pending.entries.len(), 1);
    assert!(pending.entries[0].durable);
    assert_eq!(pending.entries[0].batch_id, combined.manifest.batch_id);
    assert!(pending.entries[0].missing_dependencies.is_empty());
    assert_eq!(
        pending.entries[0].missing_version,
        std::slice::from_ref(&last.manifest.writer)
    );
    assert!(last.receive(&target).await);
    assert_eq!(target.item_recover(&key, 128).await.unwrap().pending, 0);
    let expected = BTreeMap::from([(
        combined.manifest.batch_id.clone(),
        combined.manifest.writer.clone(),
    )]);
    let after = heads(&source).await;
    assert_eq!(after.len(), 9);
    assert!(after.values().all(|h| h == &expected));
    let version = source.item_state(&key).await.unwrap().applied_version;
    for receiver in [&source, &target] {
        assert_eq!(heads(receiver).await, after);
        assert_eq!(
            receiver.item_rebuild(&key).await.unwrap().applied_version,
            version
        );
        assert_eq!(heads(receiver).await, after);
        for mutation in &rename_all {
            let ItemMutation::SetTitle {
                item: ItemRef::Id(id),
                title,
            } = mutation
            else {
                unreachable!()
            };
            assert_eq!(
                &receiver
                    .item_get(&key, id)
                    .await
                    .unwrap()
                    .unwrap()
                    .summary
                    .title,
                title
            );
        }
    }
    source.close().await.unwrap();
    target.close().await.unwrap();
}

fn forged_batch(
    key: &ItemSpaceKey,
    part: &ItemFragmentMeta,
    base_version: Vec<ItemPeerVersion>,
    dependencies: Vec<String>,
    peer_id: u64,
    bytes: Vec<u8>,
    command_id: &str,
) -> Batch {
    let batch_id = uuid::Uuid::now_v7().to_string();
    let meta = ItemFragmentMeta {
        bytes: bytes.len() as u32,
        hash: blake3::hash(&bytes).to_hex().to_string(),
        ..part.clone()
    };
    let manifest = ItemManifest {
        schema_version: ITEM_ORGANIZATION_SCHEMA_VERSION,
        space: key.clone(),
        batch_id: batch_id.clone(),
        writer: ItemPeerVersion {
            peer_id,
            counter: 1,
        },
        base_version,
        dependencies,
        parts: vec![meta.clone()],
        command_id: command_id.into(),
        command_digest: vec![7; 32],
        command_outcome: vec![],
        created_items: Default::default(),
        created_edges: Default::default(),
    };
    let chunks = bytes
        .chunks(MAX_ITEM_FRAGMENT_CHUNK_BYTES)
        .enumerate()
        .map(|(index, chunk)| ItemFragmentChunk {
            batch_id: batch_id.clone(),
            doc_id: part.doc_id.clone(),
            offset: (index * MAX_ITEM_FRAGMENT_CHUNK_BYTES) as u32,
            total_bytes: meta.bytes,
            hash: meta.hash.clone(),
            bytes: chunk.to_vec(),
        })
        .collect();
    Batch { manifest, chunks }
}

#[tokio::test]
async fn tampered_entity_containers_and_delete_sets_are_rejected_on_receive() {
    let key = ItemSpaceKey {
        app_id: "tamper".into(),
        workspace_id: "mergeable".into(),
    };
    let source = Store::open("sqlite::memory:").await.unwrap();
    let target = Store::open("sqlite::memory:").await.unwrap();
    let created = Batch::commit(
        &source,
        &key,
        "create",
        &[ItemMutation::Create {
            temp_id: "item".into(),
            kind: ItemContentKind::Metadata,
            title: "victim".into(),
            types: vec![],
            properties: [("role".into(), serde_json::json!("primary"))].into(),
            file: None,
        }],
    )
    .await;
    assert!(created.receive(&target).await);
    let item_id = created.item_id().to_owned();
    let deleted = Batch::commit(
        &source,
        &key,
        "delete",
        &[ItemMutation::Delete {
            item: ItemRef::Id(item_id.clone()),
        }],
    )
    .await;
    assert!(deleted.receive(&target).await);
    let part = created
        .manifest
        .parts
        .iter()
        .find(|part| part.kind == ItemShardKind::Items)
        .unwrap()
        .clone();
    let mut base_doc_bytes = Vec::new();
    for batch in [&created, &deleted] {
        let mut shard_bytes = Vec::new();
        for chunk in &batch.chunks {
            if chunk.doc_id == part.doc_id {
                shard_bytes.extend_from_slice(&chunk.bytes);
            }
        }
        base_doc_bytes.push(shard_bytes);
    }
    let base_version = target.item_state(&key).await.unwrap().applied_version;
    let dependencies = vec![deleted.manifest.batch_id.clone()];
    let entity_key = URL_SAFE_NO_PAD.encode(uuid::Uuid::parse_str(&item_id).unwrap().as_bytes());

    let build_tamper = |peer_id: u64, mutate: &dyn Fn(&LoroDoc, &LoroMap)| -> Vec<u8> {
        let doc = LoroDoc::new();
        for blob in &base_doc_bytes {
            doc.import(blob).unwrap();
        }
        doc.set_peer_id(peer_id).unwrap();
        let before = doc.oplog_vv();
        let root = doc.get_map("items");
        mutate(&doc, &root);
        doc.commit();
        doc.export(ExportMode::updates(&before)).unwrap()
    };

    let cases: Vec<(&str, u64, ItemError, Vec<u8>)> = vec![
        (
            "replace-with-regular-map",
            50_001,
            ItemError::Schema,
            build_tamper(50_001, &|_, root| {
                let Some(ValueOrContainer::Container(Container::Map(existing))) =
                    root.get(&entity_key)
                else {
                    panic!("missing item");
                };
                let header = existing.get("i").unwrap().into_value().unwrap();
                let fake = root.insert_container(&entity_key, LoroMap::new()).unwrap();
                fake.insert("i", header).unwrap();
            }),
        ),
        (
            "delete-root-entity-key",
            50_002,
            ItemError::Schema,
            build_tamper(50_002, &|_, root| {
                root.delete(&entity_key).unwrap();
            }),
        ),
        (
            "delete-delete-set",
            50_003,
            ItemError::Schema,
            build_tamper(50_003, &|_, root| {
                let Some(ValueOrContainer::Container(Container::Map(meta))) = root.get(&entity_key)
                else {
                    panic!("missing item");
                };
                meta.delete("d").unwrap();
            }),
        ),
        (
            "detached-mergeable-entity-write",
            50_004,
            ItemError::InvalidBatch,
            {
                let doc = LoroDoc::new();
                for blob in &base_doc_bytes {
                    doc.import(blob).unwrap();
                }
                doc.set_peer_id(50_004).unwrap();
                let before = doc.oplog_vv();
                let root = doc.get_map("items");
                let Some(ValueOrContainer::Container(Container::Map(meta))) = root.get(&entity_key)
                else {
                    panic!("missing item");
                };
                meta.insert("h", "ghost").unwrap();
                doc.commit();
                let mut json = doc.export_json_updates(&before, &doc.oplog_vv()).unwrap();
                let ghost_key = URL_SAFE_NO_PAD.encode(uuid::Uuid::now_v7().as_bytes());
                json.changes[0].ops[0].container =
                    ContainerID::new_mergeable(&root.id(), &ghost_key, ContainerType::Map);
                let carrier = LoroDoc::new();
                for blob in &base_doc_bytes {
                    carrier.import(blob).unwrap();
                }
                carrier.import_json_updates(json).unwrap();
                carrier.export(ExportMode::updates(&before)).unwrap()
            },
        ),
        (
            "non-owner-entity-creation",
            50_005,
            ItemError::InvalidBatch,
            build_tamper(50_005, &|_, root| {
                let forged_key = URL_SAFE_NO_PAD.encode(uuid::Uuid::now_v7().as_bytes());
                let forged = root.ensure_mergeable_map(&forged_key).unwrap();
                let mut header = vec![0u8];
                header.extend_from_slice(uuid::Uuid::now_v7().as_bytes());
                forged
                    .insert("i", loro::LoroValue::Binary(header.into()))
                    .unwrap();
            }),
        ),
    ];

    for (name, peer_id, expected, bytes) in cases {
        let forged = forged_batch(
            &key,
            &part,
            base_version.clone(),
            dependencies.clone(),
            peer_id,
            bytes,
            name,
        );
        assert_eq!(forged.try_receive(&target).await, Err(expected), "{name}");
    }

    let state = target.item_state(&key).await.unwrap();
    assert_eq!(state.applied_version, base_version);
    assert_eq!(state.item_count, 0);
    assert!(
        !target
            .item_get(&key, &item_id)
            .await
            .unwrap()
            .unwrap()
            .summary
            .alive
    );
    let rebuilt = target.item_rebuild(&key).await.unwrap();
    assert_eq!(rebuilt.applied_version, base_version);
    assert_eq!(rebuilt.item_count, 0);
    source.close().await.unwrap();
    target.close().await.unwrap();
}

#[tokio::test]
async fn concurrent_offline_flat_and_nested_properties_converge_and_rebuild() {
    let key = ItemSpaceKey {
        app_id: "props".into(),
        workspace_id: "converge".into(),
    };
    let origin = Store::open("sqlite::memory:").await.unwrap();
    let left = Store::open("sqlite::memory:").await.unwrap();
    let right = Store::open("sqlite::memory:").await.unwrap();
    let created = Batch::commit(
        &origin,
        &key,
        "seed",
        &[ItemMutation::Create {
            temp_id: "item".into(),
            kind: ItemContentKind::Metadata,
            title: "initial".into(),
            types: vec![],
            properties: [
                ("status".into(), serde_json::json!("new")),
                ("meta".into(), serde_json::json!({"base": true})),
            ]
            .into(),
            file: None,
        }],
    )
    .await;
    assert!(created.receive(&left).await);
    assert!(created.receive(&right).await);
    let item_id = created.item_id().to_owned();

    let left_edit = Batch::commit(
        &left,
        &key,
        "left-edit",
        &[
            ItemMutation::SetProperty {
                item: ItemRef::Id(item_id.clone()),
                key: "status".into(),
                value: Some(serde_json::json!("archived")),
            },
            ItemMutation::EditProperties {
                item: ItemRef::Id(item_id.clone()),
                mutations: vec![ItemPropertyMutation::MapSet {
                    path: vec![ItemPropertyPathSegment::Key("meta".into())],
                    key: "left".into(),
                    value: ItemPropertyValue::Json(serde_json::json!(1)),
                }],
            },
            ItemMutation::Delete {
                item: ItemRef::Id(item_id.clone()),
            },
        ],
    )
    .await;
    let right_edit = Batch::commit(
        &right,
        &key,
        "right-edit",
        &[
            ItemMutation::SetProperty {
                item: ItemRef::Id(item_id.clone()),
                key: "priority".into(),
                value: Some(serde_json::json!(2)),
            },
            ItemMutation::EditProperties {
                item: ItemRef::Id(item_id.clone()),
                mutations: vec![ItemPropertyMutation::MapSet {
                    path: vec![ItemPropertyPathSegment::Key("meta".into())],
                    key: "right".into(),
                    value: ItemPropertyValue::Json(serde_json::json!(3)),
                }],
            },
            ItemMutation::SetTitle {
                item: ItemRef::Id(item_id.clone()),
                title: "updated".into(),
            },
        ],
    )
    .await;

    assert!(right_edit.receive(&left).await);
    assert!(left_edit.receive(&right).await);

    let left_item = left.item_get(&key, &item_id).await.unwrap().unwrap();
    let right_item = right.item_get(&key, &item_id).await.unwrap().unwrap();
    assert_eq!(left_item, right_item);
    assert!(!left_item.summary.alive);
    assert_eq!(left_item.summary.title, "updated");
    assert_eq!(
        left_item.properties["status"],
        serde_json::json!("archived")
    );
    assert_eq!(left_item.properties["priority"], serde_json::json!(2));
    assert_eq!(
        left_item.properties["meta"],
        serde_json::json!({"base": true, "left": 1, "right": 3})
    );
    for store in [&left, &right] {
        let before = store.item_state(&key).await.unwrap();
        let rebuilt = store.item_rebuild(&key).await.unwrap();
        assert_eq!(rebuilt.applied_version, before.applied_version);
        assert_eq!(rebuilt.item_count, 0);
        assert_eq!(
            store.item_get(&key, &item_id).await.unwrap().unwrap(),
            left_item
        );
    }
    origin.close().await.unwrap();
    left.close().await.unwrap();
    right.close().await.unwrap();
}
