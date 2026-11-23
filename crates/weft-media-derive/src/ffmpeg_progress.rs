//! Bounded FFmpeg stdout parsing and synchronous reporting on the original Call.
//! This module owns no process, task, queue, cancellation or completion result.

mod parser;

pub use parser::{Batch, Parser};
use weft_plugin_sdk::{
    Progress, ProgressPhase, ProgressReporter, ProgressStageState, ProgressTotalKind, ProgressUnit,
};

pub const LINE_BYTES: usize = 1024;
pub const BATCH_BYTES: usize = 16 * 1024;
pub const BATCH_KEYS: usize = 64;
pub const STREAM_BYTES: usize = 8 * 1024 * 1024;
pub const FFMPEG_ARGS: [&str; 5] = ["-progress", "pipe:1", "-stats_period", "0.5", "-nostats"];

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    #[error("FFmpeg progress line budget exceeded")]
    LineLimit,
    #[error("FFmpeg progress batch budget exceeded")]
    BatchLimit,
    #[error("FFmpeg progress stdout budget exceeded")]
    StreamLimit,
    #[error("malformed FFmpeg progress field")]
    Field,
    #[error("duplicate FFmpeg progress counter")]
    Duplicate,
    #[error("invalid FFmpeg progress number")]
    Number,
    #[error("FFmpeg progress ended without a complete end batch")]
    Incomplete,
    #[error("FFmpeg progress continued after end")]
    AfterEnd,
    #[error("media progress counter regressed or overflowed")]
    Counter,
    #[error("media progress reporter rejected the stage")]
    Report,
}

pub type Result<T> = std::result::Result<T, Error>;

/// A single stage on an existing reporter; standalone tool inspection has none.
/// Finishing a stage never implies worker, provider or product success.
pub struct Stage {
    reporter: Option<ProgressReporter>,
    pending_reporter: Option<ProgressReporter>,
    value: Progress,
    phase: ProgressPhase,
    unit: ProgressUnit,
    total_kind: ProgressTotalKind,
}

impl Stage {
    pub fn begin(
        reporter: Option<&ProgressReporter>,
        phase: ProgressPhase,
        unit: ProgressUnit,
        total: Option<u64>,
        total_kind: ProgressTotalKind,
    ) -> Result<Self> {
        let mut stage = Self::deferred(reporter, phase, unit, total, total_kind);
        stage.activate()?;
        Ok(stage)
    }

    pub fn deferred(
        reporter: Option<&ProgressReporter>,
        phase: ProgressPhase,
        unit: ProgressUnit,
        total: Option<u64>,
        total_kind: ProgressTotalKind,
    ) -> Self {
        let total = total.filter(|value| *value > 0);
        let total_kind = if total.is_none() {
            ProgressTotalKind::Unknown
        } else {
            total_kind
        };
        Self {
            reporter: None,
            pending_reporter: reporter.cloned(),
            phase,
            unit,
            total_kind,
            value: Progress {
                stage_instance: 1,
                phase: phase.into(),
                unit: unit.into(),
                total,
                total_kind: total_kind.into(),
                stage_state: ProgressStageState::Running.into(),
                ..Default::default()
            },
        }
    }

    pub fn reported(&self) -> bool {
        self.reporter.is_some()
    }

    fn activate(&mut self) -> Result<()> {
        if self.reporter.is_none()
            && let Some(reporter) = self.pending_reporter.take()
        {
            let stage_instance = reporter
                .begin(self.phase, self.unit, self.value.total, self.total_kind)
                .map_err(|_| Error::Report)?;
            self.value.stage_instance = stage_instance;
            self.reporter = Some(reporter);
        }
        Ok(())
    }

    pub fn unknown(reporter: Option<&ProgressReporter>, phase: ProgressPhase) -> Result<Self> {
        Self::begin(
            reporter,
            phase,
            ProgressUnit::None,
            None,
            ProgressTotalKind::Unknown,
        )
    }

    pub fn completed(&self) -> u64 {
        self.value.completed
    }

    pub fn advance(&mut self, bytes: u64) -> Result<()> {
        self.set(
            self.value
                .completed
                .checked_add(bytes)
                .ok_or(Error::Counter)?,
        )
    }

    pub fn set(&mut self, completed: u64) -> Result<()> {
        if completed < self.value.completed {
            return Err(Error::Counter);
        }
        if self.value.total.is_some_and(|total| completed > total) {
            if self.value.total_kind != ProgressTotalKind::Estimated {
                return Err(Error::Counter);
            }
            let stage_instance = match &self.reporter {
                Some(reporter) => reporter
                    .begin(self.phase, self.unit, None, ProgressTotalKind::Unknown)
                    .map_err(|_| Error::Report)?,
                None => self
                    .value
                    .stage_instance
                    .checked_add(1)
                    .ok_or(Error::Counter)?,
            };
            self.value.stage_instance = stage_instance;
            self.value.total = None;
            self.value.total_kind = ProgressTotalKind::Unknown.into();
        }
        self.value.completed = completed;
        self.report()
    }

    /// Raw signed out_time_us is not a proven copyts-normalized percentage.
    /// N/A and negative startup times carry no nonnegative counter.
    pub fn ffmpeg(&mut self, batch: Batch) -> Result<()> {
        if !batch.ended {
            self.activate()?;
        }
        if let Some(time) = batch
            .out_time_us
            .and_then(|value| u64::try_from(value).ok())
        {
            self.set(time)?;
        }
        // progress=end is deliberately ignored here: the process owner must
        // join the child and both pipes before choosing the next stage.
        Ok(())
    }

    pub fn finish(&mut self) -> Result<()> {
        self.value.stage_state = ProgressStageState::Finished.into();
        self.report()
    }

    pub fn reused(&mut self) -> Result<()> {
        self.value.stage_state = ProgressStageState::Reused.into();
        self.report()
    }

    fn report(&self) -> Result<()> {
        match &self.reporter {
            Some(reporter) => reporter
                .report(self.value.clone())
                .map_err(|_| Error::Report),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use weft_plugin_sdk::Invocation;

    fn test_reporter() -> ProgressReporter {
        ProgressReporter::new(Invocation {
            instance_id: "test-instance".into(),
            request_id: "test-request".into(),
            attempt: 1,
            lease_id: 1,
            ..Default::default()
        })
        .unwrap()
    }

    #[test]
    fn deferred_stage_stays_silent_on_end_only_and_activates_on_continue() {
        let reporter = test_reporter();
        let mut short = Stage::deferred(
            Some(&reporter),
            ProgressPhase::Remux,
            ProgressUnit::MediaMicroseconds,
            None,
            ProgressTotalKind::Unknown,
        );
        short
            .ffmpeg(Batch {
                out_time_us: Some(500_000),
                ended: true,
            })
            .unwrap();
        assert!(!short.reported());
        assert!(reporter.latest().is_none());
        assert!(matches!(
            short.ffmpeg(Batch {
                out_time_us: Some(100_000),
                ended: true,
            }),
            Err(Error::Counter)
        ));
        short.finish().unwrap();
        assert!(reporter.latest().is_none());

        let mut long = Stage::deferred(
            Some(&reporter),
            ProgressPhase::Remux,
            ProgressUnit::MediaMicroseconds,
            None,
            ProgressTotalKind::Unknown,
        );
        long.ffmpeg(Batch {
            out_time_us: Some(250_000),
            ended: false,
        })
        .unwrap();
        assert!(long.reported());
        let latest = reporter.latest().unwrap();
        assert_eq!(latest.phase, ProgressPhase::Remux);
        assert_eq!(latest.completed, 250_000);
        assert_eq!(latest.stage_state, ProgressStageState::Running);
        long.finish().unwrap();
        assert_eq!(
            reporter.latest().unwrap().stage_state,
            ProgressStageState::Finished
        );
    }
}
