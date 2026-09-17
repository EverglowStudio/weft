use crate::{CounterSnapshot, UiError, UiOutcome, UiPhase, UiState, busy};
use futures::{StreamExt, stream::FuturesUnordered};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::{mpsc, oneshot, watch};
use uniffi_core::async_runtime::{self as rt, BoxFuture, CancellationToken, TaskHandle};
use weft_core::client::Client;

type ResultSender<T> = oneshot::Sender<Result<T, UiError>>;

pub(crate) enum Command {
    Query { delay_ms: u32, deadline_ms: u32 },
    Add { command_id: String, delta: i64 },
    Echo(Vec<u8>),
}

pub(crate) enum Reply {
    Snapshot(CounterSnapshot),
    Echo(Vec<u8>),
}

pub(crate) enum Input {
    Select {
        target: String,
        reply: ResultSender<()>,
    },
    Attach {
        request: u64,
        base: Client,
        reply: ResultSender<bool>,
    },
    ConnectionLost {
        request: u64,
        message: Option<String>,
        reply: ResultSender<()>,
    },
    Command {
        command: Command,
        cancel: CancellationToken,
        reply: ResultSender<Reply>,
    },
    Disconnect {
        reply: ResultSender<()>,
    },
}

struct Connection {
    base: Client,
    client: Client,
    stop: CancellationToken,
    watch: TaskHandle<()>,
}

struct Update {
    epoch: u64,
    first: bool,
    value: Result<CounterSnapshot, UiError>,
}

enum Completion {
    Command {
        epoch: u64,
        id: u64,
        result: Result<Reply, UiError>,
        reply: ResultSender<Reply>,
    },
    Retired {
        result: Result<(), UiError>,
        reply: Option<ResultSender<()>>,
    },
    RejectedAttach {
        result: Result<(), UiError>,
        reply: ResultSender<bool>,
    },
}

pub(crate) struct Actor {
    state: UiState,
    publish: watch::Sender<UiState>,
    inbox: mpsc::Receiver<Input>,
    current: Arc<Mutex<Option<Client>>>,
    stop: CancellationToken,
    connection: Option<Connection>,
    updates_tx: mpsc::Sender<Update>,
    updates: mpsc::Receiver<Update>,
    jobs: FuturesUnordered<BoxFuture<'static, Completion>>,
    retry: Option<BoxFuture<'static, u64>>,
    retry_attempt: u32,
    next_command: u64,
    display_command: u64,
    active_commands: u32,
    writes: BTreeMap<u64, (u64, String)>,
    echo_command: u64,
    cleanup_error: Option<UiError>,
}

impl Actor {
    pub(crate) fn new(
        publish: watch::Sender<UiState>,
        inbox: mpsc::Receiver<Input>,
        current: Arc<Mutex<Option<Client>>>,
        stop: CancellationToken,
    ) -> Self {
        let state = publish.borrow().clone();
        let (updates_tx, updates) = mpsc::channel(1);
        Self {
            state,
            publish,
            inbox,
            current,
            stop,
            connection: None,
            updates_tx,
            updates,
            jobs: FuturesUnordered::new(),
            retry: None,
            retry_attempt: 0,
            next_command: 0,
            display_command: 0,
            active_commands: 0,
            writes: BTreeMap::new(),
            echo_command: 0,
            cleanup_error: None,
        }
    }

    pub(crate) async fn run(mut self) -> Result<(), UiError> {
        loop {
            tokio::select! {
                biased;
                _ = self.stop.cancelled() => break,
                Some(done) = self.jobs.next(), if !self.jobs.is_empty() => self.complete(done),
                Some(update) = self.updates.recv() => self.update(update),
                epoch = async { self.retry.as_mut().unwrap().await }, if self.retry.is_some() => {
                    self.retry = None;
                    if epoch == self.state.connection_request {
                        self.state.needs_connection = true;
                        self.emit();
                    }
                }
                input = self.inbox.recv() => match input {
                    Some(input) => self.input(input),
                    None => break,
                },
            }
        }
        // Close admission, send each accepted message its own reply, and wait for all tasks and their CallContext cleanup.
        self.inbox.close();
        self.retry = None;
        self.invalidate();
        self.state.needs_connection = false;
        self.retire(None);
        while let Some(input) = self.inbox.recv().await {
            self.reject(input);
        }
        while let Some(done) = self.jobs.next().await {
            self.complete(done);
        }
        if let Some(error) = self.cleanup_error.take() {
            self.state.error = Some(error.clone());
            self.emit();
            return Err(error);
        }
        self.state.phase = UiPhase::Closed;
        self.emit();
        Ok(())
    }

    fn emit(&mut self) {
        self.state.sequence += 1;
        self.publish.send_replace(self.state.clone());
    }

    fn invalidate(&mut self) {
        if let Some((_, (_, command_id))) = self
            .writes
            .iter()
            .rev()
            .find(|(_, (epoch, _))| *epoch == self.state.connection_request)
        {
            self.state.last_command_id = command_id.clone();
            self.state.last_outcome = UiOutcome::OutcomeUnknown;
            self.state.error = Some(UiError::unknown(
                "connection changed while write was pending; no automatic resend",
            ));
        }
        // Request identities are never reused; exhausting u64 is a real resource limit that prevents further operation.
        self.state.connection_request = self
            .state
            .connection_request
            .checked_add(1)
            .expect("connection request exhausted");
        self.state.pending = 0;
        self.display_command = 0;
        self.current.lock().unwrap().take();
    }

    fn input(&mut self, input: Input) {
        match input {
            Input::Select { target, reply } => {
                if let Err(error) = crate::validate_target(&target) {
                    self.state.error = Some(error.clone());
                    self.state.last_outcome = UiOutcome::Failure;
                    self.display_command = 0;
                    self.emit();
                    let _ = reply.send(Err(error));
                    return;
                }
                self.retry = None;
                self.retry_attempt = 0;
                self.invalidate();
                self.retire(None);
                if target != self.state.target {
                    self.state.snapshot = None;
                    self.state.echo.clear();
                    self.state.update_count = 0;
                    self.state.error = None;
                    self.state.last_command_id.clear();
                    self.state.last_outcome = UiOutcome::Idle;
                }
                self.state.target = target;
                self.state.phase = UiPhase::Connecting;
                self.state.needs_connection = true;
                self.emit();
                let _ = reply.send(Ok(()));
            }
            Input::Attach {
                request,
                base,
                reply,
            } => {
                if request != self.state.connection_request
                    || !self.state.needs_connection
                    || self.connection.is_some()
                {
                    self.reject_attach(base, reply);
                    return;
                }
                let client = if self.state.target == "local" {
                    Ok(base.clone())
                } else {
                    base.via_remote(&self.state.target).map_err(UiError::from)
                };
                match client {
                    Ok(client) => {
                        let stop = CancellationToken::new();
                        let watch_client = client.clone();
                        let updates = self.updates_tx.clone();
                        let watch = weft_core::spawn(async move {
                            let mut stream = watch_client.watch(0, 0);
                            let mut first = true;
                            loop {
                                let value = stream
                                    .next()
                                    .await
                                    .unwrap_or_else(|| {
                                        Err(weft_core::ConnectError::unavailable("watch ended"))
                                    })
                                    .map_err(UiError::from);
                                let failed = value.is_err();
                                if updates
                                    .send(Update {
                                        epoch: request,
                                        first,
                                        value,
                                    })
                                    .await
                                    .is_err()
                                    || failed
                                {
                                    break;
                                }
                                first = false;
                            }
                        });
                        *self.current.lock().unwrap() = Some(client.clone());
                        self.connection = Some(Connection {
                            base,
                            client,
                            stop,
                            watch,
                        });
                        self.state.needs_connection = false;
                        self.emit();
                        let _ = reply.send(Ok(true));
                    }
                    Err(error) => {
                        self.reconnect(error.clone());
                        let task = weft_core::spawn(async move {
                            base.close().await;
                        });
                        self.jobs.push(Box::pin(async move {
                            let result = task.wait().await.map_err(task_error).and(Err(error));
                            Completion::RejectedAttach { result, reply }
                        }));
                    }
                }
            }
            Input::ConnectionLost {
                request,
                message,
                reply,
            } => {
                if request == self.state.connection_request
                    && (self.connection.is_some() || self.state.needs_connection)
                {
                    self.reconnect(UiError::new(
                        "Unavailable",
                        message.unwrap_or_else(|| "transport lost".into()),
                    ));
                }
                let _ = reply.send(Ok(()));
            }
            Input::Command {
                command,
                cancel,
                reply,
            } => self.command(command, cancel, reply),
            Input::Disconnect { reply } => {
                self.retry = None;
                self.invalidate();
                self.state.phase = UiPhase::Disconnected;
                self.state.needs_connection = false;
                self.retire(Some(reply));
                self.emit();
            }
        }
    }

    fn reject(&mut self, input: Input) {
        match input {
            Input::Attach { base, reply, .. } => self.reject_attach(base, reply),
            Input::Select { reply, .. }
            | Input::ConnectionLost { reply, .. }
            | Input::Disconnect { reply } => {
                let _ = reply.send(Err(UiError::closed()));
            }
            Input::Command { reply, .. } => {
                let _ = reply.send(Err(UiError::closed()));
            }
        }
    }

    fn reject_attach(&mut self, base: Client, reply: ResultSender<bool>) {
        let is_current = self.connection.as_ref().is_some_and(|connection| {
            Arc::ptr_eq(&base.stats, &connection.base.stats)
                || Arc::ptr_eq(&base.stats, &connection.client.stats)
        });
        if is_current {
            let _ = reply.send(Ok(false));
            return;
        }
        let task = weft_core::spawn(async move {
            base.close().await;
        });
        self.jobs.push(Box::pin(async move {
            Completion::RejectedAttach {
                result: task.wait().await.map_err(task_error),
                reply,
            }
        }));
    }

    fn retire(&mut self, reply: Option<ResultSender<()>>) {
        let Some(connection) = self.connection.take() else {
            if let Some(reply) = reply {
                let _ = reply.send(Ok(()));
            }
            return;
        };
        connection.stop.cancel();
        connection.watch.cancel();
        let task = weft_core::spawn(async move {
            // Wait for the watch CallContext to exit first so protocol cancellation registered by Drop completes.
            let watch_result = connection.watch.wait().await;
            connection.client.close().await;
            if !Arc::ptr_eq(&connection.client.stats, &connection.base.stats) {
                connection.base.close().await;
            }
            match watch_result {
                Ok(()) | Err(rt::TaskError::Cancelled) => Ok(()),
                Err(error) => Err(task_error(error)),
            }
        });
        self.jobs.push(Box::pin(async move {
            Completion::Retired {
                result: task.wait().await.map_err(task_error).and_then(|v| v),
                reply,
            }
        }));
    }

    fn reconnect(&mut self, error: UiError) {
        self.invalidate();
        self.retire(None);
        self.state.phase = UiPhase::Reconnecting;
        self.state.needs_connection = false;
        if self.state.last_outcome != UiOutcome::OutcomeUnknown {
            self.state.error = Some(error);
        }
        let delay = Duration::from_millis(250 * (1_u64 << self.retry_attempt.min(4)));
        self.retry_attempt = self.retry_attempt.saturating_add(1);
        let epoch = self.state.connection_request;
        self.retry = Some(Box::pin(async move {
            rt::sleep(delay).await;
            epoch
        }));
        self.emit();
    }

    fn update(&mut self, update: Update) {
        if update.epoch != self.state.connection_request || self.connection.is_none() {
            return;
        }
        match update.value {
            Ok(snapshot) => {
                self.state.merge_snapshot(snapshot, update.first);
                self.state.phase = UiPhase::Ready;
                if update.first && self.state.last_outcome != UiOutcome::OutcomeUnknown {
                    self.state.error = None;
                }
                // Reset backoff only after sustained watch updates, avoiding rapid retries when a stream fails immediately after its first item.
                if !update.first {
                    self.retry_attempt = 0;
                }
                self.emit();
            }
            Err(error) => self.reconnect(error),
        }
    }

    fn command(&mut self, command: Command, cancel: CancellationToken, reply: ResultSender<Reply>) {
        let rejected = if cancel.is_cancelled() {
            Some(UiError::cancelled())
        } else if self.active_commands >= 8 {
            Some(busy())
        } else if self.connection.is_none() {
            Some(UiError::new("Unavailable", "no attached client"))
        } else {
            None
        };
        if let Some(error) = rejected {
            if matches!(&command, Command::Add { .. })
                || self.state.last_outcome != UiOutcome::OutcomeUnknown
            {
                self.display_command = 0;
                self.state.error = Some(error.clone());
                self.state.last_outcome = UiOutcome::Failure;
                if let Command::Add { command_id, .. } = command {
                    self.state.last_command_id = command_id;
                }
            }
            self.emit();
            let _ = reply.send(Err(error));
            return;
        }
        let connection = self.connection.as_ref().unwrap();
        let client = connection.client.clone();
        let epoch_stop = connection.stop.clone();
        let epoch = self.state.connection_request;
        self.next_command = self
            .next_command
            .checked_add(1)
            .expect("command sequence exhausted");
        let id = self.next_command;
        let write = matches!(&command, Command::Add { .. });
        if let Command::Add { command_id, .. } = &command {
            self.writes.insert(id, (epoch, command_id.clone()));
        }
        if matches!(&command, Command::Echo(_)) {
            self.echo_command = id;
        }
        if write || self.state.last_outcome != UiOutcome::OutcomeUnknown {
            self.display_command = id;
            self.state.last_outcome = UiOutcome::Idle;
            self.state.error = None;
            if let Command::Add { command_id, .. } = &command {
                self.state.last_command_id = command_id.clone();
            }
        }
        self.active_commands += 1;
        self.state.pending += 1;
        self.emit();
        let task = weft_core::spawn(async move {
            if cancel.is_cancelled() || epoch_stop.is_cancelled() {
                return Err(UiError::cancelled());
            }
            let cancelled = || {
                if write {
                    UiError::unknown(
                        "write interrupted; retry only explicitly with the same command ID",
                    )
                } else {
                    UiError::cancelled()
                }
            };
            tokio::select! {
                biased;
                _ = cancel.cancelled() => Err(cancelled()),
                _ = epoch_stop.cancelled() => Err(cancelled()),
                result = async move {
                    match command {
                        Command::Query { delay_ms, deadline_ms } => client.query(delay_ms, deadline_ms).await.map(Reply::Snapshot).map_err(UiError::from),
                        Command::Add { command_id, delta } => client.add(command_id, delta).await.map(Reply::Snapshot).map_err(UiError::write),
                        Command::Echo(bytes) => client.echo(bytes).await.map(Reply::Echo).map_err(UiError::from),
                    }
                } => result,
            }
        });
        self.jobs.push(Box::pin(async move {
            let result = task.wait().await.map_err(task_error).and_then(|v| v);
            Completion::Command {
                epoch,
                id,
                result,
                reply,
            }
        }));
    }

    fn complete(&mut self, completion: Completion) {
        match completion {
            Completion::Command {
                epoch,
                id,
                result,
                reply,
            } => {
                self.active_commands -= 1;
                self.writes.remove(&id);
                if epoch == self.state.connection_request {
                    self.state.pending -= 1;
                    if let Ok(Reply::Snapshot(snapshot)) = &result {
                        self.state.merge_snapshot(snapshot.clone(), false);
                    }
                    if id == self.echo_command {
                        if let Ok(Reply::Echo(bytes)) = &result {
                            self.state.echo = bytes.clone();
                        }
                    }
                    if id == self.display_command {
                        match &result {
                            Ok(_) => {
                                self.state.last_outcome = UiOutcome::Success;
                                self.state.error = None;
                            }
                            Err(error) => {
                                self.state.last_outcome = if error.code == "OutcomeUnknown" {
                                    UiOutcome::OutcomeUnknown
                                } else {
                                    UiOutcome::Failure
                                };
                                self.state.error = Some(error.clone());
                            }
                        }
                    }
                    self.emit();
                }
                // State has already been merged. Futures from older epochs still receive their own actual results.
                let _ = reply.send(result);
            }
            Completion::Retired { result, reply } => {
                if let Err(error) = &result {
                    // Cleanup failures from old connections affect only the close result, never the UI for the current epoch.
                    self.cleanup_error.get_or_insert_with(|| error.clone());
                }
                if let Some(reply) = reply {
                    let _ = reply.send(result);
                }
            }
            Completion::RejectedAttach { result, reply } => {
                let _ = reply.send(result.map(|()| false));
            }
        }
    }
}

fn task_error(error: rt::TaskError) -> UiError {
    UiError::new("Internal", error.to_string())
}
