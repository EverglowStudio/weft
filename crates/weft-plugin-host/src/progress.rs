use crate::{Error, protocol};
use std::sync::{Arc, Mutex};
use tokio::sync::watch;
use weft_plugin_sdk::{
    ConnectError, Invocation, Progress, ProgressFrame, ProgressValidator, check_echo,
    check_progress_frame,
};

#[derive(Clone, Debug)]
pub enum ProgressAvailability {
    Unobserved,
    Available,
    Unavailable(Error),
}

/// One current invocation, never a call history or a durable completion receipt.
#[derive(Clone, Debug)]
pub struct ProgressUpdate {
    pub invocation: Option<Invocation>,
    pub sequence: u64,
    pub progress: Option<Progress>,
    pub availability: ProgressAvailability,
    pub finished: bool,
}

struct State {
    validator: ProgressValidator,
    read_stage: bool,
}

/// Validation belongs to the original reader, even after its publishing
/// authority is cancelled or superseded. Read has its own ReadValidator.
#[derive(Default)]
pub(crate) struct ObserveValidator {
    validator: ProgressValidator,
    sequence: u64,
    terminal: bool,
}
impl ObserveValidator {
    pub(crate) fn accept(
        &mut self,
        invocation: &Invocation,
        frame: &ProgressFrame,
    ) -> Result<(), Error> {
        check_progress_frame(frame, invocation).map_err(protocol)?;
        if self.terminal || frame.sequence <= self.sequence {
            return Err(protocol(ConnectError::data_loss(
                "progress after terminal or stale sequence",
            )));
        }
        if frame.finished {
            self.terminal = true;
        } else {
            let value = frame
                .progress
                .as_option()
                .ok_or_else(|| protocol(ConnectError::data_loss("duplicate progress binding")))?;
            self.validator.accept(value).map_err(protocol)?;
        }
        self.sequence = frame.sequence;
        Ok(())
    }

    pub(crate) fn finished(&self) -> bool {
        self.terminal
    }
}

/// Library-owned latest-value sender. External readers cannot block it or stop
/// the operation; no callback runs while publishing a progress update.
#[derive(Clone)]
pub struct ProgressSink {
    state: Arc<Mutex<State>>,
    latest: watch::Sender<ProgressUpdate>,
}

/// Read-only watch. Dropping or lagging this receiver has no cancellation effect.
pub struct ProgressReceiver {
    latest: watch::Receiver<ProgressUpdate>,
}
impl ProgressReceiver {
    pub fn latest(&self) -> ProgressUpdate {
        self.latest.borrow().clone()
    }
    pub async fn changed(&mut self) -> Option<ProgressUpdate> {
        self.latest.changed().await.ok()?;
        Some(self.latest.borrow_and_update().clone())
    }
}

impl ProgressSink {
    pub fn channel() -> (Self, ProgressReceiver) {
        let (latest, receiver) = watch::channel(ProgressUpdate {
            invocation: None,
            sequence: 0,
            progress: None,
            availability: ProgressAvailability::Unobserved,
            finished: false,
        });
        (
            Self {
                state: Arc::new(Mutex::new(State {
                    validator: ProgressValidator::default(),
                    read_stage: false,
                })),
                latest,
            },
            ProgressReceiver { latest: receiver },
        )
    }

    pub fn subscribe(&self) -> ProgressReceiver {
        ProgressReceiver {
            latest: self.latest.subscribe(),
        }
    }

    pub(crate) fn bind(&self, invocation: &Invocation) {
        let mut state = self.state.lock().expect("host progress lock");
        state.validator = ProgressValidator::default();
        state.read_stage = false;
        self.latest.send_modify(|latest| {
            latest.invocation = Some(invocation.clone());
            latest.sequence += 1;
            latest.progress = None;
            latest.availability = ProgressAvailability::Available;
            latest.finished = false;
        });
    }

    pub(crate) fn pending(&self, invocation: &Invocation) {
        let _state = self.state.lock().expect("host progress lock");
        self.latest.send_modify(|latest| {
            latest.invocation = Some(invocation.clone());
            latest.sequence += 1;
            latest.progress = None;
            latest.availability = ProgressAvailability::Unobserved;
            latest.finished = false;
        });
    }

    pub(crate) fn accept(
        &self,
        invocation: &Invocation,
        value: &Progress,
        read: bool,
    ) -> Result<(), Error> {
        let mut state = self.state.lock().expect("host progress lock");
        let latest = self.latest.borrow().clone();
        check_echo(latest.invocation.as_ref(), invocation).map_err(protocol)?;
        if latest.finished {
            return Err(Error::StaleAttempt);
        }
        // Each input has already passed its own monotonic validator. Only a
        // legal cross-channel late stage may now be ignored during merging.
        if latest
            .progress
            .as_ref()
            .is_some_and(|previous| previous.stage_instance > value.stage_instance)
        {
            return Ok(());
        }
        if latest
            .progress
            .as_ref()
            .is_some_and(|previous| previous.stage_instance == value.stage_instance)
            && read != state.read_stage
        {
            return Err(protocol(ConnectError::data_loss(
                "progress stage used both reporting paths",
            )));
        }
        state.validator.accept(value).map_err(protocol)?;
        state.read_stage = read;
        self.latest.send_modify(|latest| {
            latest.sequence += 1;
            latest.progress = Some(value.clone());
            // A Read frame cannot repair a lost Observe transport.
        });
        Ok(())
    }

    pub(crate) fn unavailable(&self, invocation: &Invocation, error: Error) {
        let _state = self.state.lock().expect("host progress lock");
        self.latest.send_if_modified(|latest| {
            if check_echo(latest.invocation.as_ref(), invocation).is_err() {
                return false;
            }
            latest.sequence += 1;
            latest.progress = None;
            latest.availability = ProgressAvailability::Unavailable(error);
            true
        });
    }

    pub(crate) fn finish(&self, invocation: &Invocation) {
        let _state = self.state.lock().expect("host progress lock");
        self.latest.send_if_modified(|latest| {
            if check_echo(latest.invocation.as_ref(), invocation).is_err() {
                return false;
            }
            latest.sequence += 1;
            latest.finished = true;
            true
        });
    }
}
