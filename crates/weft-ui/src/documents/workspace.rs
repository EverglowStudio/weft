//! Shared admission for editors attached to one client, including after reconnection.
use super::{DocumentSaveMetric, ItemBodyKey, ItemSnapshot, UiError, saves::*};
use rust_state::{Effect, Input, Metrics, Step, Store};
use std::{
    collections::BTreeMap,
    num::NonZeroUsize,
    sync::{Arc, Mutex},
};
use tokio::sync::watch;
use web_time::Instant;
use weft_core::client::Client;

/// Reuse for the lifetime of a signed-in workspace. A fresh client otherwise
/// has its own workspace, shared by all document sessions borrowing that client.
#[derive(Clone, Default)]
pub struct ItemDocumentWorkspace(Arc<Mutex<Registry>>);

#[derive(Clone, Default)]
struct Binding {
    workspace: ItemDocumentWorkspace,
    target: String,
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Route {
    target: String,
    key: ItemBodyKey,
    epoch: String,
    peer_id: u64,
}

#[derive(Default)]
struct Registry {
    child: Child,
    documents: BTreeMap<Arc<Route>, Document>,
}

struct Document {
    store: Store<Saves>,
    started: Instant,
    views: watch::Sender<Views>,
    children: usize,
}

impl Default for Document {
    fn default() -> Self {
        Self {
            store: Store::new(Saves::default()),
            started: Instant::now(),
            views: watch::channel(Views::default()).0,
            children: 0,
        }
    }
}

impl ItemDocumentWorkspace {
    /// Bind a newly connected client to its selected target before opening any
    /// documents. The SQL journal incarnation also has to match on reopen.
    pub fn attach(&self, client: &Client, target: &str) -> Result<(), UiError> {
        let binding = client.session_state(|| Binding {
            workspace: self.clone(),
            target: target.to_owned(),
        });
        if binding.target != target || !Arc::ptr_eq(&binding.workspace.0, &self.0) {
            return Err(UiError::new(
                "FailedPrecondition",
                "连接已绑定其他文档工作区",
            ));
        }
        Ok(())
    }
}

pub(super) type Sink = Arc<Mutex<Metrics<DocumentSaveMetric>>>;

pub(super) struct Editor {
    workspace: ItemDocumentWorkspace,
    route: Arc<Route>,
    pub id: Child,
    pub metrics: Sink,
}

impl Editor {
    pub fn join(
        client: &Client,
        key: ItemBodyKey,
        metadata: &ItemSnapshot,
    ) -> Result<(Arc<Self>, watch::Receiver<Views>), UiError> {
        let Binding { workspace, target } = client.session_state(Binding::default);
        let route = Arc::new(Route {
            target,
            key,
            epoch: metadata.state.epoch.clone(),
            peer_id: metadata.state.peer_id,
        });
        let mut registry = workspace.0.lock().unwrap();
        // A tombstone may be opened only to reconcile a previously admitted write.
        if !metadata.item.summary.alive
            && !registry
                .documents
                .get(&route)
                .is_some_and(|d| d.store.state().has_unknown())
        {
            return Err(UiError::new("NotFound", "Item 已删除"));
        }
        registry.child = registry
            .child
            .checked_add(1)
            .expect("document session ID exhausted");
        let id = registry.child;
        let document = registry.documents.entry(route.clone()).or_default();
        document.children += 1;
        let views = document.views.subscribe();
        drop(registry);
        Ok((
            Arc::new(Self {
                id,
                workspace,
                route,
                metrics: Arc::new(Mutex::new(Metrics::new(NonZeroUsize::new(64).unwrap()))),
            }),
            views,
        ))
    }

    pub fn matches(&self, metadata: &ItemSnapshot) -> bool {
        self.route.epoch == metadata.state.epoch && self.route.peer_id == metadata.state.peer_id
    }

    pub fn dispatch(&self, input: Input<Intent, Reply>) -> Step<Write, Fact> {
        let mut registry = self.workspace.0.lock().unwrap();
        let document = registry.documents.get_mut(&self.route).unwrap();
        let ms = document.started.elapsed().as_millis() as u64;
        let tx = document.store.dispatch_at(ms, input);
        self.metrics.lock().unwrap().extend(tx.metrics);
        document.views.send_if_modified(|views| {
            if *views == tx.view {
                return false;
            }
            *views = tx.view;
            true
        });
        tx.step
    }

    pub fn start(&self, intent: Intent) -> Result<(rust_state::TaskId, Write), UiError> {
        let step = self.dispatch(Input::Send(intent));
        match (
            step.effects.into_iter().next(),
            step.facts.into_iter().next(),
        ) {
            (Some(Effect::Run { id, work }), None) => Ok((id, work)),
            (None, Some(Fact::Rejected(error))) => Err(error),
            _ => unreachable!("a submitted write either starts or is rejected"),
        }
    }
}

impl Drop for Editor {
    fn drop(&mut self) {
        let _ = self.dispatch(Input::Send(Intent::Leave(self.id)));
        let mut registry = self.workspace.0.lock().unwrap();
        let document = registry.documents.get_mut(&self.route).unwrap();
        document.children -= 1;
        if document.children == 0 && !document.store.state().needs_recovery() {
            registry.documents.remove(&self.route);
        }
    }
}
