#![cfg(not(target_arch = "wasm32"))]

use std::collections::BTreeMap;
use weft_storage::{
    Store,
    items::*,
    sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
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
async fn incremental_import_requires_the_recorded_birth_before_item_and_edge_restore() {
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
                properties: Default::default(),
                file: None,
            },
            ItemMutation::Link {
                temp_id: "edge".into(),
                parent: ItemRef::Temp("item".into()),
                child: ItemRef::Temp("item".into()),
                relation: DIRECTORY_RELATION.into(),
                types: vec![],
                name: "self".into(),
                properties: Default::default(),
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
    for (table, mutation) in [
        (
            "weft_item",
            ItemMutation::Restore {
                item: ItemRef::Id(item.into()),
            },
        ),
        (
            "weft_item_edge",
            ItemMutation::RestoreEdge {
                edge_id: edge.clone(),
            },
        ),
    ] {
        // Only the replica's SQL birth fact differs. The incoming restore is a
        // regular committed mutation and can be retried after a raw rebuild.
        let counter = Alias::new("container_counter");
        replica
            .connection()
            .execute(
                Query::update()
                    .table(Alias::new(table))
                    .value(counter.clone(), Expr::col(counter).add(1)),
            )
            .await
            .unwrap();
        let before = replica.item_state(&key).await.unwrap();
        let change = Batch::commit(&source, &key, table, &[mutation]).await;
        assert_eq!(change.try_receive(&replica).await, Err(ItemError::Conflict));
        let rebuilt = replica.item_rebuild(&key).await.unwrap();
        assert_eq!(rebuilt.applied_version, before.applied_version);
        assert_eq!(rebuilt.item_count, before.item_count);
        assert_eq!(rebuilt.edge_count, before.edge_count);
        assert!(change.receive(&replica).await);
    }
    let restored = replica.item_state(&key).await.unwrap();
    assert_eq!(restored.item_count, 1);
    assert_eq!(restored.edge_count, 1);
    assert_eq!(
        replica.item_get(&key, item).await.unwrap(),
        source.item_get(&key, item).await.unwrap()
    );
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
        [last.manifest.writer.clone()]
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
