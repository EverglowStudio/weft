//! Rust owns the complete UI state. Snapshots may coalesce; each command result is delivered reliably through its own oneshot.
mod actor;
pub mod documents;
pub mod replica;
mod state;
pub use replica::{ReplicaUiOutcome, ReplicaUiSession, ReplicaUiState};

pub use state::{CounterSnapshot, UiError, UiOutcome, UiPhase, UiState};

use actor::{Command, Input, Reply};
use std::sync::{Arc, Mutex};
use tokio::sync::{mpsc, oneshot, watch};
use uniffi_core::async_runtime::{BoxStream, CancellationToken};
use weft_core::client::Client;

pub struct UiSession {
    inbox: mpsc::Sender<Input>,
    state: watch::Receiver<UiState>,
    current: Arc<Mutex<Option<Client>>>,
    stop: CancellationToken,
    done: watch::Receiver<Option<Result<(), UiError>>>,
}

impl UiSession {
    pub async fn create(target: String) -> Result<Arc<Self>, UiError> {
        validate_target(&target)?;
        let state = UiState::initial(target);
        let (publish, state) = watch::channel(state);
        let (inbox, receive) = mpsc::channel(32);
        let (done_tx, done) = watch::channel(None);
        let current = Arc::new(Mutex::new(None));
        let stop = CancellationToken::new();
        let actor = actor::Actor::new(publish, receive, current.clone(), stop.clone());
        // spawn uses a separate CallContext; cancelling construction or one generated stream does not cancel the actor.
        let task = weft_core::spawn(actor.run());
        weft_core::spawn(async move {
            let result = task
                .wait()
                .await
                .map_err(|error| UiError::new("Internal", error.to_string()))
                .and_then(|result| result);
            done_tx.send_replace(Some(result));
        });
        Ok(Arc::new(Self {
            inbox,
            state,
            current,
            stop,
            done,
        }))
    }

    /// Each receiver retains only the latest complete snapshot; slow readers block neither the actor nor other readers.
    /// A reader does not retain the session; drop/cancel releases only its own subscription.
    pub fn states(&self) -> BoxStream<'static, UiState> {
        let mut state = self.state.clone();
        Box::pin(async_stream::stream! {
            loop {
                let value = state.borrow_and_update().clone();
                let closed = value.phase == UiPhase::Closed;
                yield value;
                if closed || state.changed().await.is_err() { break; }
            }
        })
    }

    /// Only for existing protocol experiments and resource observation; UI data must come from states.
    pub fn client(&self) -> Option<Client> {
        self.current.lock().unwrap().clone()
    }

    pub async fn select_target(&self, target: String) -> Result<(), UiError> {
        let (reply, receive) = oneshot::channel();
        self.submit(Input::Select { target, reply }).await?;
        receive.await.unwrap_or_else(|_| Err(UiError::closed()))
    }

    /// Consumes a fresh base client. Stale requests return false after closing the supplied client.
    pub async fn attach(&self, connection_request: u64, base: Client) -> Result<bool, UiError> {
        let (reply, receive) = oneshot::channel();
        let input = Input::Attach {
            request: connection_request,
            base,
            reply,
        };
        // try_send leaves no cancellation window between transferring the client and admitting the message.
        if let Err(error) = self.inbox.try_send(input) {
            let closed = matches!(&error, mpsc::error::TrySendError::Closed(_));
            if let Input::Attach { base, .. } = error.into_inner() {
                // Resubmitting the current instance must not close the client that is in use.
                let is_current = self
                    .current
                    .lock()
                    .unwrap()
                    .as_ref()
                    .is_some_and(|current| Arc::ptr_eq(&current.stats, &base.stats));
                if !is_current {
                    let task = weft_core::spawn(async move {
                        base.close().await;
                    });
                    task.wait()
                        .await
                        .map_err(|error| UiError::new("Internal", error.to_string()))?;
                }
            }
            return Err(if closed { UiError::closed() } else { busy() });
        }
        receive.await.unwrap_or_else(|_| Err(UiError::closed()))
    }

    pub async fn attach_failed(
        &self,
        connection_request: u64,
        message: String,
    ) -> Result<(), UiError> {
        self.connection_event(connection_request, Some(message))
            .await
    }

    pub async fn transport_lost(&self, connection_request: u64) -> Result<(), UiError> {
        self.connection_event(connection_request, None).await
    }

    async fn connection_event(&self, request: u64, message: Option<String>) -> Result<(), UiError> {
        let (reply, receive) = oneshot::channel();
        self.submit(Input::ConnectionLost {
            request,
            message,
            reply,
        })
        .await?;
        receive.await.unwrap_or_else(|_| Err(UiError::closed()))
    }

    pub async fn query(&self) -> Result<CounterSnapshot, UiError> {
        self.query_with_delay(0, 0).await
    }

    pub async fn query_with_delay(
        &self,
        delay_ms: u32,
        deadline_ms: u32,
    ) -> Result<CounterSnapshot, UiError> {
        match self
            .command(Command::Query {
                delay_ms,
                deadline_ms,
            })
            .await?
        {
            Reply::Snapshot(value) => Ok(value),
            Reply::Echo(_) => unreachable!("query has a snapshot reply"),
        }
    }

    pub async fn add(&self, command_id: String, delta: i64) -> Result<CounterSnapshot, UiError> {
        match self.command(Command::Add { command_id, delta }).await? {
            Reply::Snapshot(value) => Ok(value),
            Reply::Echo(_) => unreachable!("add has a snapshot reply"),
        }
    }

    pub async fn echo(&self, bytes: Vec<u8>) -> Result<Vec<u8>, UiError> {
        match self.command(Command::Echo(bytes)).await? {
            Reply::Echo(value) => Ok(value),
            Reply::Snapshot(_) => unreachable!("echo has a byte reply"),
        }
    }

    async fn command(&self, command: Command) -> Result<Reply, UiError> {
        let cancel = CancelOnDrop(CancellationToken::new());
        let (reply, receive) = oneshot::channel();
        self.submit(Input::Command {
            command,
            cancel: cancel.0.clone(),
            reply,
        })
        .await?;
        receive.await.unwrap_or_else(|_| Err(UiError::closed()))
    }

    pub async fn disconnect(&self) -> Result<(), UiError> {
        let (reply, receive) = oneshot::channel();
        self.submit(Input::Disconnect { reply }).await?;
        receive.await.unwrap_or_else(|_| Err(UiError::closed()))
    }

    /// Idempotent; concurrent close calls all wait for the actor, calls, watch, and cleanup tasks to actually exit.
    /// Does not close the shared Owner or interpret local cleanup completion as a remote protocol ACK.
    pub async fn close(&self) -> Result<(), UiError> {
        self.stop.cancel();
        let mut done = self.done.clone();
        loop {
            if let Some(result) = done.borrow_and_update().clone() {
                return result;
            }
            if done.changed().await.is_err() {
                return Err(UiError::new("Internal", "session task stopped"));
            }
        }
    }

    async fn submit(&self, input: Input) -> Result<(), UiError> {
        tokio::select! {
            biased;
            _ = self.stop.cancelled() => Err(UiError::closed()),
            result = self.inbox.send(input) => result.map_err(|_| UiError::closed()),
        }
    }
}

impl Drop for UiSession {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

struct CancelOnDrop(CancellationToken);
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

fn busy() -> UiError {
    UiError::new("ResourceExhausted", "UI session command capacity reached")
}

fn validate_target(target: &str) -> Result<(), UiError> {
    if target == "local" {
        return Ok(());
    }
    let valid = target.parse::<http::Uri>().ok().is_some_and(|uri| {
        matches!(uri.scheme_str(), Some("http" | "https"))
            && uri.authority().is_some()
            && uri.query().is_none()
    });
    if valid {
        Ok(())
    } else {
        Err(UiError::new(
            "InvalidArgument",
            "target must be local or an HTTP(S) base URL without a query",
        ))
    }
}
