//! Direct scheduling contracts: every successful result comes from a real Owner.
use super::*;
use crate::{ErrorCode, service::Owner};
use sea_orm::{
    ConnectionTrait, TransactionTrait,
    sea_query::{Alias, Expr, ExprTrait, Query},
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

mod cases;

#[derive(Clone, Debug)]
enum Event {
    State,
    Page(u64),
    Manifest(String),
    ManifestAck(ItemBatchReceipt, u32),
    Lookup,
    Read(String, u32),
    Block(String, u32),
    BlockAck(ItemBatchReceipt, u32),
    Pending(String),
    Recover(u32),
}

#[derive(Clone, Default)]
struct Trace(Arc<Mutex<Vec<Event>>>);

impl Trace {
    fn push(&self, event: Event) {
        self.0.lock().unwrap().push(event);
    }

    fn events(&self) -> Vec<Event> {
        self.0.lock().unwrap().clone()
    }

    fn clear(&self) {
        self.0.lock().unwrap().clear();
    }

    fn sends(&self) -> Vec<String> {
        self.events()
            .into_iter()
            .filter_map(|event| match event {
                Event::Manifest(id) => Some(format!("M:{id}")),
                Event::Block(id, offset) => Some(format!("C:{id}:{offset}")),
                Event::Pending(after) => Some(format!("P:{after}")),
                Event::Recover(limit) => Some(format!("R:{limit}")),
                _ => None,
            })
            .collect()
    }

    fn reads(&self) -> Vec<(String, u32)> {
        self.events()
            .into_iter()
            .filter_map(|event| match event {
                Event::Read(id, offset) => Some((id, offset)),
                _ => None,
            })
            .collect()
    }

    fn page_starts(&self) -> Vec<u64> {
        self.events()
            .into_iter()
            .filter_map(|event| match event {
                Event::Page(after) => Some(after),
                _ => None,
            })
            .collect()
    }

    fn before_sweep(&self) -> Vec<Event> {
        self.events()
            .into_iter()
            .take_while(|v| !matches!(v, Event::Pending(_)))
            .collect()
    }
}

#[derive(Default)]
struct Hooks {
    lose_manifest_ack: bool,
    lose_block_ack: bool,
    // These arrivals execute real, separate transactions before the observed call.
    manifests_before_block: Vec<ItemManifest>,
    blocks_before_block: Vec<ItemFragmentChunk>,
    complete_before_second_manifest: Vec<Operation>,
    manifest_calls: usize,
}

pub(super) struct Observed {
    access: ItemAccess,
    trace: Trace,
    hooks: Arc<Mutex<Hooks>>,
}

impl Observed {
    fn client(owner: &Owner, trace: &Trace) -> (SyncClient, Arc<Mutex<Hooks>>) {
        let hooks = Arc::new(Mutex::new(Hooks::default()));
        (
            SyncClient::Observed(Self {
                access: owner.item_access(),
                trace: trace.clone(),
                hooks: hooks.clone(),
            }),
            hooks,
        )
    }

    pub(super) async fn item_state(
        &self,
        request: ItemSpaceKey,
    ) -> Result<ItemSpaceState, ConnectError> {
        self.trace.push(Event::State);
        self.access.item_state(request).await
    }

    pub(super) async fn item_page(&self, request: PageItems) -> Result<ItemRawPage, ConnectError> {
        self.trace.push(Event::Page(request.after));
        self.access.item_page(request).await
    }

    pub(super) async fn item_manifest(
        &self,
        request: GetItemManifest,
    ) -> Result<Option<ItemManifest>, ConnectError> {
        self.trace.push(Event::Lookup);
        self.access.item_manifest(request).await
    }

    pub(super) async fn item_fragment(
        &self,
        request: GetItemFragment,
    ) -> Result<Option<ItemFragmentChunk>, ConnectError> {
        self.trace
            .push(Event::Read(request.batch_id.clone(), request.offset));
        self.access.item_fragment(request).await
    }

    pub(super) async fn item_receive_manifest(
        &self,
        request: ReceiveItemManifest,
    ) -> Result<ItemImportResult, ConnectError> {
        let arrivals = {
            let mut hooks = self.hooks.lock().unwrap();
            hooks.manifest_calls += 1;
            if hooks.manifest_calls == 2 {
                std::mem::take(&mut hooks.complete_before_second_manifest)
            } else {
                vec![]
            }
        };
        for operation in arrivals {
            operation.receive(&self.access).await;
        }
        self.trace
            .push(Event::Manifest(request.manifest.batch_id.clone()));
        let ack = self.access.item_receive_manifest(request).await?;
        self.trace.push(Event::ManifestAck(
            ack.receipts[0].clone(),
            ack.state.pending,
        ));
        if std::mem::take(&mut self.hooks.lock().unwrap().lose_manifest_ack) {
            return Err(ConnectError::unavailable(
                "injected loss after manifest commit",
            ));
        }
        Ok(ack)
    }

    pub(super) async fn item_receive_fragment(
        &self,
        request: ReceiveItemFragment,
    ) -> Result<ItemFragmentReceipt, ConnectError> {
        let (manifests, blocks) = {
            let mut hooks = self.hooks.lock().unwrap();
            (
                std::mem::take(&mut hooks.manifests_before_block),
                std::mem::take(&mut hooks.blocks_before_block),
            )
        };
        for manifest in manifests {
            self.access
                .item_receive_manifest(ReceiveItemManifest {
                    space: request.space.clone(),
                    manifest,
                })
                .await?;
        }
        for chunk in blocks {
            self.access
                .item_receive_fragment(ReceiveItemFragment {
                    space: request.space.clone(),
                    chunk,
                })
                .await?;
        }
        self.trace.push(Event::Block(
            request.chunk.batch_id.clone(),
            request.chunk.offset,
        ));
        let ack = self.access.item_receive_fragment(request).await?;
        self.trace.push(Event::BlockAck(
            ack.operation.clone().unwrap(),
            ack.state.pending,
        ));
        if std::mem::take(&mut self.hooks.lock().unwrap().lose_block_ack) {
            return Err(ConnectError::unavailable(
                "injected loss after block commit",
            ));
        }
        Ok(ack)
    }

    pub(super) async fn item_pending(
        &self,
        request: PendingItems,
    ) -> Result<ItemPendingPage, ConnectError> {
        self.trace.push(Event::Pending(request.after.clone()));
        self.access.item_pending(request).await
    }

    pub(super) async fn item_recover(
        &self,
        request: RecoverItems,
    ) -> Result<ItemSpaceState, ConnectError> {
        self.trace.push(Event::Recover(request.limit));
        self.access.item_recover(request).await
    }
}

#[derive(Clone)]
struct Operation {
    manifest: ItemManifest,
    blocks: Vec<ItemFragmentChunk>,
}

impl Operation {
    async fn stage(&self, access: &ItemAccess) -> ItemImportResult {
        access
            .item_receive_manifest(ReceiveItemManifest {
                space: self.manifest.space.clone(),
                manifest: self.manifest.clone(),
            })
            .await
            .unwrap()
    }

    async fn receive(&self, access: &ItemAccess) -> ItemFragmentReceipt {
        self.stage(access).await;
        let mut last = None;
        for chunk in &self.blocks {
            last = Some(
                access
                    .item_receive_fragment(ReceiveItemFragment {
                        space: self.manifest.space.clone(),
                        chunk: chunk.clone(),
                    })
                    .await
                    .unwrap(),
            );
        }
        last.unwrap()
    }

    fn id(&self) -> &str {
        &self.manifest.batch_id
    }

    fn m(&self) -> String {
        format!("M:{}", self.id())
    }

    fn c(&self, offset: u32) -> String {
        format!("C:{}:{offset}", self.id())
    }
}

fn key() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "s18-causal".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    }
}

fn random_text(mut seed: u64, bytes: usize) -> String {
    let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    (0..bytes)
        .map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            alphabet[(seed % 64) as usize] as char
        })
        .collect()
}

// Generate native bytes through the existing Owner API. Only transport-level
// writer/base metadata is controlled afterwards; production Receive validates
// and applies every resulting source operation. UUID ranges fix sweep order.
async fn operation(
    key: &ItemSpaceKey,
    rank: u128,
    peer: u64,
    counter: u32,
    sizes: &[usize],
) -> Operation {
    assert_eq!(sizes.len(), 1);
    let wanted = sizes[0];
    assert!((1..=8).contains(&wanted));
    let _ = rank;
    let last_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    loop {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        if now_ms > last_ms {
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let mut payload = if wanted == 1 { 0 } else { wanted * 300 * 1024 };
    for attempt in 0..128u64 {
        let generator = Owner::open("sqlite::memory:").await.unwrap();
        let count = payload.div_ceil(15 * 1024).max(1);
        let mutations = (0..count)
            .map(|index| {
                let size = payload.saturating_sub(index * 15 * 1024).min(15 * 1024);
                ItemMutation::Create {
                    types: vec![weft_storage::items::DIRECTORY_TYPE.into()],
                    temp_id: format!("item-{index}"),
                    kind: ItemContentKind::Metadata,
                    title: "native scheduling contract".into(),
                    properties: if size == 0 {
                        BTreeMap::new()
                    } else {
                        BTreeMap::from([(
                            "metadata".into(),
                            serde_json::Value::String(random_text(
                                attempt * 1000 + index as u64 + 1,
                                size,
                            )),
                        )])
                    },
                    file: None,
                }
            })
            .collect();
        let result = generator
            .item_apply(ApplyItems {
                space: key.clone(),
                command_id: uuid::Uuid::now_v7().to_string(),
                expected_version: None,
                mutations,
            })
            .await
            .unwrap();
        assert!(result.receipt.applied && result.receipt.durable);
        let mut manifest = generator
            .item_manifest(GetItemManifest {
                space: key.clone(),
                batch_id: result.receipt.batch_id,
            })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(manifest.parts.len(), 1);
        let bytes = manifest.parts[0].bytes as usize;
        let block_count = bytes.div_ceil(MAX_ITEM_FRAGMENT_CHUNK_BYTES);
        if block_count == wanted {
            let mut blocks = Vec::new();
            for part in &manifest.parts {
                for offset in (0..part.bytes).step_by(MAX_ITEM_FRAGMENT_CHUNK_BYTES) {
                    blocks.push(
                        generator
                            .item_fragment(GetItemFragment {
                                space: key.clone(),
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
            generator.close().await.unwrap();
            manifest.writer = ItemPeerVersion {
                peer_id: peer,
                counter,
            };
            manifest.base_version = if counter == 1 {
                vec![]
            } else {
                vec![ItemPeerVersion {
                    peer_id: peer,
                    counter: counter - 1,
                }]
            };
            return Operation { manifest, blocks };
        }
        generator.close().await.unwrap();
        if block_count != wanted {
            let target_bytes = (wanted - 1) * MAX_ITEM_FRAGMENT_CHUNK_BYTES + 128 * 1024;
            payload = (payload as f64 * target_bytes as f64 / bytes as f64) as usize;
            assert!(payload < 3 * 1024 * 1024);
        }
    }
    panic!("could not generate the exact native block count and UUID range");
}

async fn seed(owner: &Owner, operations: &[&Operation]) {
    for operation in operations {
        let ack = operation.receive(&owner.item_access()).await;
        assert!(ack.durable && ack.operation.unwrap().applied);
    }
}

async fn run(
    source: &Owner,
    target: &Owner,
    key: &ItemSpaceKey,
    cursor: &mut Cursor,
    clients: (&SyncClient, &SyncClient),
) -> Result<(bool, ItemSpaceState), ConnectError> {
    let state = source.item_state(key.clone()).await.unwrap();
    let target = target.item_state(key.clone()).await.unwrap();
    let (publish, _) = watch::channel(PeerStatus::default());
    direction(clients.0, clients.1, &state, &target, cursor, &publish).await
}

struct Rig {
    source: Arc<Owner>,
    target: Arc<Owner>,
    key: ItemSpaceKey,
    trace: Trace,
    clients: (SyncClient, SyncClient),
    hooks: Arc<Mutex<Hooks>>,
    cursor: Cursor,
}

impl Rig {
    async fn open(target_database: &str) -> Self {
        let source = Owner::open("sqlite::memory:").await.unwrap();
        let target = Owner::open(target_database).await.unwrap();
        let trace = Trace::default();
        let (left, _) = Observed::client(&source, &trace);
        let (right, hooks) = Observed::client(&target, &trace);
        Self {
            source,
            target,
            key: key(),
            trace,
            clients: (left, right),
            hooks,
            cursor: Cursor::default(),
        }
    }

    async fn step(&mut self) -> Result<(bool, ItemSpaceState), ConnectError> {
        run(
            &self.source,
            &self.target,
            &self.key,
            &mut self.cursor,
            (&self.clients.0, &self.clients.1),
        )
        .await
    }

    async fn close(self) {
        self.source.close().await.unwrap();
        self.target.close().await.unwrap();
    }
}

enum Damage {
    Remove,
    InvalidRead,
    Metadata,
    Bytes,
}

async fn damage(owner: &Owner, key: &ItemSpaceKey, chunk: &ItemFragmentChunk, damage: Damage) {
    let key = key.clone();
    let chunk = chunk.clone();
    owner
        .storage(move |store| {
            Box::pin(async move {
                let tx = store
                    .connection()
                    .begin_with_options(sea_orm::TransactionOptions {
                        sqlite_transaction_mode: Some(sea_orm::SqliteTransactionMode::Immediate),
                        ..Default::default()
                    })
                    .await
                    .unwrap();
                let predicate = sea_orm::sea_query::Cond::all()
                    .add(Expr::col(Alias::new("app_id")).eq(key.app_id.clone()))
                    .add(Expr::col(Alias::new("workspace_id")).eq(key.workspace_id.clone()))
                    .add(Expr::col(Alias::new("batch_id")).eq(chunk.batch_id))
                    .add(Expr::col(Alias::new("doc_id")).eq(chunk.doc_id))
                    .add(Expr::col(Alias::new("offset")).eq(chunk.offset as i32));
                if matches!(damage, Damage::Remove) {
                    let delete = Query::delete()
                        .from_table(Alias::new("weft_item_fragment_chunk"))
                        .cond_where(predicate)
                        .to_owned();
                    assert_eq!(tx.execute(&delete).await.unwrap().rows_affected(), 1);
                    let update = Query::update()
                        .table(Alias::new("weft_item_space"))
                        .value(
                            Alias::new("raw_bytes"),
                            Expr::col(Alias::new("raw_bytes")).sub(chunk.bytes.len() as i64),
                        )
                        .and_where(Expr::col(Alias::new("app_id")).eq(key.app_id))
                        .and_where(Expr::col(Alias::new("workspace_id")).eq(key.workspace_id))
                        .to_owned();
                    assert_eq!(tx.execute(&update).await.unwrap().rows_affected(), 1);
                } else {
                    let mut update = Query::update();
                    update
                        .table(Alias::new("weft_item_fragment_chunk"))
                        .cond_where(predicate);
                    match damage {
                        Damage::InvalidRead => {
                            update.value(Alias::new("hash"), "invalid");
                        }
                        Damage::Metadata => {
                            let replacement = if chunk.hash == "a".repeat(64) {
                                "b"
                            } else {
                                "a"
                            };
                            update.value(Alias::new("hash"), replacement.repeat(64));
                        }
                        Damage::Bytes => {
                            let mut bytes = chunk.bytes;
                            bytes[0] ^= 1;
                            update.value(Alias::new("raw"), bytes);
                        }
                        Damage::Remove => unreachable!(),
                    }
                    assert_eq!(tx.execute(&update).await.unwrap().rows_affected(), 1);
                }
                tx.commit().await.unwrap();
                Ok(())
            })
        })
        .await
        .unwrap();
}
