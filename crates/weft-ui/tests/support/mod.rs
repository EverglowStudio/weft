use futures::StreamExt;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::Notify;
use weft_core::{client::Client, items::*, port::Endpoint, service::Owner};
use weft_ui::{
    UiPhase,
    documents::{ItemDocumentSession, ItemDocumentUiState},
};

pub fn space(app: &str) -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: app.into(),
        workspace_id: "shared-space".into(),
    }
}
pub fn get(key: &ItemBodyKey) -> GetItem {
    GetItem {
        space: key.space.clone(),
        item_id: key.item_id.clone(),
    }
}
pub async fn create(owner: &Owner, app: &str, name: &str) -> ItemBodyKey {
    let space = space(app);
    let result = owner
        .item_apply(ApplyItems {
            space: space.clone(),
            command_id: format!("create-{name}"),
            expected_version: None,
            mutations: vec![ItemMutation::Create {
                temp_id: "document".into(),
                kind: ItemContentKind::Text,
                types: vec!["weft:document".into()],
                title: name.into(),
                properties: Default::default(),
                file: None,
            }],
        })
        .await
        .unwrap();
    ItemBodyKey {
        space,
        item_id: result.created_items["document"].clone(),
    }
}
pub async fn apply(
    owner: &Owner,
    key: &ItemBodyKey,
    command: &str,
    mutations: Vec<ItemMutation>,
) -> ItemMutationResult {
    owner
        .item_apply(ApplyItems {
            space: key.space.clone(),
            command_id: command.into(),
            expected_version: None,
            mutations,
        })
        .await
        .unwrap()
}
pub async fn edit(
    owner: &Owner,
    key: &ItemBodyKey,
    command: &str,
    text: &str,
) -> ItemBodyMutationResult {
    let version = owner
        .item_body_get(key.clone())
        .await
        .unwrap()
        .state
        .applied_version;
    owner
        .item_body_edit(EditItemBody {
            key: key.clone(),
            command_id: command.into(),
            expected_version: Some(version),
            text: text.into(),
        })
        .await
        .unwrap()
}
pub async fn copy_metadata(source: &Owner, target: &Owner, key: &ItemBodyKey) {
    let mut after = 0;
    let mut epoch = None;
    loop {
        let page = source
            .item_page(PageItems {
                space: key.space.clone(),
                epoch: epoch.clone(),
                after,
                limit: 64,
            })
            .await
            .unwrap();
        epoch = Some(page.state.epoch.clone());
        for entry in page.entries {
            let response = target
                .item_receive_manifest(ReceiveItemManifest {
                    space: key.space.clone(),
                    manifest: entry.manifest.clone(),
                })
                .await
                .unwrap();
            assert_eq!(response.receipts.len(), 1);
            let mut receipt = response.receipts[0].clone();
            for part in &entry.manifest.parts {
                for offset in (0..part.bytes).step_by(MAX_ITEM_FRAGMENT_CHUNK_BYTES) {
                    let chunk = source
                        .item_fragment(GetItemFragment {
                            space: key.space.clone(),
                            batch_id: entry.batch_id.clone(),
                            doc_id: part.doc_id.clone(),
                            offset,
                        })
                        .await
                        .unwrap()
                        .expect("source fragment is complete");
                    let ack = target
                        .item_receive_fragment(ReceiveItemFragment {
                            space: key.space.clone(),
                            chunk,
                        })
                        .await
                        .unwrap();
                    assert!(ack.durable);
                    receipt = ack.operation.expect("manifest is already durable");
                }
            }
            assert!(receipt.durable && receipt.applied);
        }
        after = page.through;
        if !page.has_more {
            break;
        }
    }
}
pub async fn body_entries(source: &Owner, key: &ItemBodyKey) -> Vec<ItemBodyImport> {
    source
        .item_body_page(PageItemBody {
            key: key.clone(),
            after: 0,
            limit: 64,
        })
        .await
        .unwrap()
        .entries
        .into_iter()
        .map(|v| ItemBodyImport {
            key: v.key,
            schema_version: v.schema_version,
            batch_id: v.batch_id,
            bytes: v.bytes,
        })
        .collect()
}
pub async fn import_body(
    target: &Owner,
    key: &ItemBodyKey,
    entries: Vec<ItemBodyImport>,
) -> ItemBodyImportResult {
    target
        .item_body_import_many(ImportItemBody {
            key: key.clone(),
            entries,
        })
        .await
        .unwrap()
}
pub async fn until(
    session: &ItemDocumentSession,
    predicate: impl Fn(&ItemDocumentUiState) -> bool,
) -> ItemDocumentUiState {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut states = session.states();
        loop {
            let state = states.next().await.expect("state stream ended early");
            if predicate(&state) {
                return state;
            }
        }
    })
    .await
    .expect("timed out waiting for Item document state")
}
pub async fn ready(session: &ItemDocumentSession) -> ItemDocumentUiState {
    until(session, |state| state.phase == UiPhase::Ready).await
}
pub async fn current(session: &ItemDocumentSession) -> ItemDocumentUiState {
    session.states().next().await.unwrap()
}
pub async fn wait_committed(owner: &Owner, key: &ItemBodyKey, text: &str) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while owner
            .item_body_get(key.clone())
            .await
            .unwrap()
            .text
            .as_deref()
            != Some(text)
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

/// A real Connect/Port bridge that pauses only responses, including write receipts.
pub struct Bridge {
    pub caller: Arc<Endpoint>,
    pub server: Arc<Endpoint>,
    pub paused: Arc<AtomicBool>,
    pub resume: Arc<Notify>,
    pumps: Vec<uniffi_core::async_runtime::TaskHandle<()>>,
}
impl Bridge {
    pub fn new(owner: Arc<Owner>, generation: u32) -> Self {
        Self::connect(Endpoint::new(Some(owner), generation).unwrap(), generation)
    }
    pub fn proxy(client: Client, generation: u32) -> Self {
        Self::connect(Endpoint::proxy(client, generation).unwrap(), generation)
    }
    fn connect(
        (server, mut responses): (Arc<Endpoint>, tokio::sync::mpsc::Receiver<Vec<u8>>),
        generation: u32,
    ) -> Self {
        let (caller, mut requests) = Endpoint::new(None, generation).unwrap();
        let weak_server = Arc::downgrade(&server);
        let request_pump = weft_core::spawn(async move {
            while let Some(bytes) = requests.recv().await {
                let Some(server) = weak_server.upgrade() else {
                    break;
                };
                if server.receive(bytes).is_err() {
                    break;
                }
            }
        });
        let paused = Arc::new(AtomicBool::new(false));
        let resume = Arc::new(Notify::new());
        let pause = paused.clone();
        let resumed = resume.clone();
        let weak_caller = Arc::downgrade(&caller);
        let response_pump = weft_core::spawn(async move {
            while let Some(bytes) = responses.recv().await {
                loop {
                    let notified = resumed.notified();
                    if !pause.load(Ordering::SeqCst) {
                        break;
                    }
                    notified.await;
                }
                let Some(caller) = weak_caller.upgrade() else {
                    break;
                };
                if caller.receive(bytes).is_err() {
                    break;
                }
            }
        });
        Self {
            caller,
            server,
            paused,
            resume,
            pumps: vec![request_pump, response_pump],
        }
    }
    pub fn unblock(&self) {
        self.paused.store(false, Ordering::SeqCst);
        self.resume.notify_waiters();
    }
    pub async fn close(self) {
        self.unblock();
        self.caller.peer_lost();
        self.server.peer_lost();
        for pump in self.pumps {
            let _ = pump.cancel_and_wait().await;
        }
    }
}
