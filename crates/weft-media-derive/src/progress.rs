use crate::{DerivationOutcome, Error, Result};
use futures::FutureExt;
use std::{future::Future, sync::Arc};
use tokio::sync::watch;
use weft_ingest::{JobKey, ProgressSnapshot, ProgressStream};
use weft_plugin_host::{ProgressReceiver, ProgressUpdate};

/// The original media run's result, after `weft-ingest`, report/Ready checks and worker
/// removal/close. The nested `weft-ingest` outcome has its own, earlier completion boundary.
#[derive(Clone, Debug)]
pub enum DerivationProgressOutcome {
    Running,
    Draining,
    Succeeded,
    Interrupted,
    Failed(Error),
}

impl DerivationProgressOutcome {
    fn terminal(&self) -> bool {
        matches!(self, Self::Succeeded | Self::Interrupted | Self::Failed(_))
    }
}

#[derive(Clone, Debug)]
pub struct DerivationProgress {
    pub job: JobKey,
    /// The actual `weft-ingest` snapshot, without reinterpreting its identity or counters.
    pub ingest: Option<ProgressSnapshot>,
    /// Original/published image inspection outside the `weft-ingest` call, when requested.
    pub inspection: Option<ProgressUpdate>,
    pub outcome: DerivationProgressOutcome,
    /// A durable Completed receipt was reused; no synthetic tool counters.
    pub reused: bool,
}

/// One coalesced current value. Dropping this observer never cancels the run.
pub struct DerivationProgressStream {
    done: crate::run::Completion,
    latest: watch::Receiver<DerivationProgress>,
    initial: bool,
    terminal: bool,
    next: tokio::time::Instant,
}

impl DerivationProgressStream {
    pub fn latest(&self) -> DerivationProgress {
        let _ = self.done.clone().now_or_never();
        self.latest.borrow().clone()
    }

    pub async fn message(&mut self) -> Option<DerivationProgress> {
        if self.terminal {
            return None;
        }
        if !self.initial {
            tokio::select! { biased;
                _ = self.done.clone() => (),
                changed = self.latest.changed() => { changed.ok()?; },
            }
            tokio::time::sleep_until(self.next).await;
        }
        self.initial = false;
        let _ = self.done.clone().now_or_never();
        let value = self.latest.borrow_and_update().clone();
        self.terminal = value.outcome.terminal();
        self.next = tokio::time::Instant::now() + weft_plugin_sdk::PROGRESS_INTERVAL;
        Some(value)
    }
}

/// Updated only inside the existing owned run. No monitor task or work queue.
#[derive(Clone)]
pub(crate) struct State(Arc<watch::Sender<DerivationProgress>>);

impl State {
    pub fn new(job: JobKey) -> Self {
        Self(Arc::new(
            watch::channel(DerivationProgress {
                job,
                ingest: None,
                inspection: None,
                outcome: DerivationProgressOutcome::Running,
                reused: false,
            })
            .0,
        ))
    }

    pub fn latest(&self) -> DerivationProgress {
        self.0.borrow().clone()
    }

    pub fn subscribe(&self, done: crate::run::Completion) -> DerivationProgressStream {
        DerivationProgressStream {
            done,
            latest: self.0.subscribe(),
            initial: true,
            terminal: false,
            next: tokio::time::Instant::now(),
        }
    }

    pub fn draining(&self) {
        self.0.send_if_modified(|value| {
            if value.outcome.terminal() {
                return false;
            }
            value.outcome = DerivationProgressOutcome::Draining;
            true
        });
    }

    pub fn finish(&self, result: &Result<DerivationOutcome>) {
        self.0.send_modify(|value| {
            value.reused = matches!(result, Ok(DerivationOutcome::Ready(ready)) if ready.reused);
            value.outcome = match result {
                Ok(_) => DerivationProgressOutcome::Succeeded,
                Err(Error::Cancelled) => DerivationProgressOutcome::Interrupted,
                Err(error) => DerivationProgressOutcome::Failed(error.clone()),
            };
        });
    }

    pub async fn ingest<T>(&self, mut stream: ProgressStream, work: impl Future<Output = T>) -> T {
        self.0
            .send_modify(|value| value.ingest = Some(stream.latest()));
        tokio::pin!(work);
        let mut open = true;
        loop {
            tokio::select! { biased;
                value = &mut work => {
                    self.0.send_modify(|snapshot| snapshot.ingest = Some(stream.latest()));
                    return value;
                },
                update = stream.message(), if open => match update {
                    Some(update) => self.0.send_modify(|value| value.ingest = Some(update)),
                    None => open = false,
                },
            }
        }
    }

    pub async fn inspection<T>(
        &self,
        mut stream: ProgressReceiver,
        work: impl Future<Output = T>,
    ) -> T {
        self.0
            .send_modify(|value| value.inspection = Some(stream.latest()));
        tokio::pin!(work);
        let mut open = true;
        loop {
            tokio::select! { biased;
                value = &mut work => {
                    self.0.send_modify(|snapshot| snapshot.inspection = Some(stream.latest()));
                    return value;
                },
                update = stream.changed(), if open => match update {
                    Some(update) => self.0.send_modify(|value| value.inspection = Some(update)),
                    None => open = false,
                },
            }
        }
    }
}
