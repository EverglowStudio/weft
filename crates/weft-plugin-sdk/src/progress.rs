use crate::*;
use buffa::Message;

/// Validate fixed, content-free stage counters. An exceeded estimate must be
/// withdrawn explicitly by starting a new stage with an unknown total.
pub fn check_progress(value: &Progress) -> Result<(), ConnectError> {
    if value.stage_instance == 0 || value.stage_instance > MAX_PROGRESS_STAGES {
        return Err(ConnectError::resource_exhausted(
            "invalid progress stage instance",
        ));
    }
    if value.phase.is_unknown()
        || value.phase == ProgressPhase::Unspecified
        || value.unit.is_unknown()
        || value.unit == ProgressUnit::Unspecified
        || value.total_kind.is_unknown()
        || value.total_kind == ProgressTotalKind::Unspecified
        || value.stage_state.is_unknown()
        || value.stage_state == ProgressStageState::Unspecified
        || (value.total_kind == ProgressTotalKind::Unknown) != value.total.is_none()
        || value.total.is_some_and(|total| value.completed > total)
        || (value.unit == ProgressUnit::None && (value.completed != 0 || value.total.is_some()))
    {
        return Err(ConnectError::data_loss(
            "invalid progress counters or enums",
        ));
    }
    Ok(())
}

pub fn check_progress_frame(
    frame: &ProgressFrame,
    invocation: &Invocation,
) -> Result<(), ConnectError> {
    check_echo(frame.invocation.as_option(), invocation)?;
    if !frame
        .try_encoded_len()
        .is_ok_and(|size| size as usize <= MAX_PROGRESS_BYTES)
    {
        return Err(ConnectError::resource_exhausted(
            "progress frame exceeds 4 KiB",
        ));
    }
    match frame.progress.as_option() {
        None if (frame.sequence == 0 && !frame.finished)
            || (frame.sequence != 0 && frame.finished) =>
        {
            Ok(())
        }
        Some(value) if frame.sequence != 0 && !frame.finished => check_progress(value),
        _ => Err(ConnectError::data_loss(
            "invalid progress binding or sequence",
        )),
    }
}

/// One bounded stage history. Counts may skip, but never regress within a
/// stage. A phase, unit or denominator change requires a newer stage instance.
#[derive(Clone, Default)]
pub struct ProgressValidator {
    latest: Option<Progress>,
}
impl ProgressValidator {
    pub fn accept(&mut self, value: &Progress) -> Result<(), ConnectError> {
        check_progress(value)?;
        if let Some(previous) = &self.latest
            && (value.stage_instance < previous.stage_instance
                || (value.stage_instance == previous.stage_instance
                    && (value.phase != previous.phase
                        || value.unit != previous.unit
                        || value.total != previous.total
                        || value.total_kind != previous.total_kind
                        || value.completed < previous.completed
                        || (previous.stage_state != ProgressStageState::Running
                            && (value.stage_state != previous.stage_state
                                || value.completed != previous.completed)))))
        {
            return Err(ConnectError::data_loss(
                "progress stage regressed or changed identity",
            ));
        }
        self.latest = Some(value.clone());
        Ok(())
    }
}

#[cfg(unix)]
mod reporter {
    use super::*;
    use std::sync::{Arc, Mutex};
    use tokio::sync::watch;

    #[derive(Default)]
    struct State {
        validator: ProgressValidator,
        sequence: u64,
        read_stage: bool,
        closed: bool,
    }

    /// A synchronous, cloneable latest-value sender attached to one invocation.
    /// Reporting never waits for an observer, performs IO, or owns cancellation.
    #[derive(Clone)]
    pub struct ProgressReporter {
        invocation: Invocation,
        state: Arc<Mutex<State>>,
        latest: watch::Sender<Option<ProgressFrame>>,
    }
    impl ProgressReporter {
        pub(crate) fn invocation(&self) -> &Invocation {
            &self.invocation
        }

        /// Construct a local reporter for an explicit invocation. Server creates
        /// the production reporter at Open; providers use Call.progress instead.
        pub fn new(invocation: Invocation) -> Result<Self, ConnectError> {
            check_invocation(&invocation)?;
            if invocation.lease_id == 0
                || invocation.instance_id.is_empty()
                || invocation.instance_id.len() > 256
            {
                return Err(ConnectError::invalid_argument(
                    "progress requires a bound invocation",
                ));
            }
            Ok(Self {
                invocation,
                state: Arc::new(Mutex::new(State::default())),
                latest: watch::channel(None).0,
            })
        }

        /// Start the next stage atomically and publish its zero Running count.
        pub fn begin(
            &self,
            phase: ProgressPhase,
            unit: ProgressUnit,
            total: Option<u64>,
            total_kind: ProgressTotalKind,
        ) -> Result<u64, ConnectError> {
            let mut state = self.state.lock().expect("plugin progress lock");
            let stage_instance = state
                .validator
                .latest
                .as_ref()
                .map_or(1, |value| value.stage_instance + 1);
            let value = Progress {
                stage_instance,
                phase: phase.into(),
                unit: unit.into(),
                total,
                total_kind: total_kind.into(),
                stage_state: ProgressStageState::Running.into(),
                ..Default::default()
            };
            self.replace(&mut state, value, false)?;
            Ok(stage_instance)
        }

        pub fn report(&self, value: Progress) -> Result<(), ConnectError> {
            self.replace(
                &mut self.state.lock().expect("plugin progress lock"),
                value,
                false,
            )
        }

        pub fn latest(&self) -> Option<Progress> {
            self.state
                .lock()
                .expect("plugin progress lock")
                .validator
                .latest
                .clone()
        }

        pub(crate) fn read(&self, value: Progress) -> Result<(), ConnectError> {
            self.replace(
                &mut self.state.lock().expect("plugin progress lock"),
                value,
                true,
            )
        }

        fn replace(
            &self,
            state: &mut State,
            value: Progress,
            read: bool,
        ) -> Result<(), ConnectError> {
            if state.closed {
                return Err(ConnectError::aborted("progress lease finished"));
            }
            if state
                .validator
                .latest
                .as_ref()
                .is_some_and(|previous| previous.stage_instance == value.stage_instance)
                && state.read_stage != read
            {
                return Err(ConnectError::data_loss(
                    "progress stage used both reporting paths",
                ));
            }
            let sequence = state
                .sequence
                .checked_add(1)
                .ok_or_else(|| ConnectError::resource_exhausted("progress sequence exhausted"))?;
            let frame = ProgressFrame {
                invocation: Some(self.invocation.clone()).into(),
                sequence,
                progress: Some(value.clone()).into(),
                ..Default::default()
            };
            check_progress_frame(&frame, &self.invocation)?;
            state.validator.accept(&value)?;
            state.sequence = sequence;
            state.read_stage = read;
            if !read {
                self.latest.send_replace(Some(frame));
            }
            Ok(())
        }

        pub(crate) fn subscribe(&self) -> watch::Receiver<Option<ProgressFrame>> {
            self.latest.subscribe()
        }

        pub(crate) fn close(&self) {
            self.state.lock().expect("plugin progress lock").closed = true;
        }

        pub(crate) fn finished_frame(&self) -> Result<ProgressFrame, ConnectError> {
            let state = self.state.lock().expect("plugin progress lock");
            let sequence = state
                .sequence
                .checked_add(1)
                .ok_or_else(|| ConnectError::resource_exhausted("progress sequence exhausted"))?;
            Ok(ProgressFrame {
                invocation: Some(self.invocation.clone()).into(),
                sequence,
                finished: true,
                ..Default::default()
            })
        }
    }
}
#[cfg(unix)]
pub use reporter::ProgressReporter;
