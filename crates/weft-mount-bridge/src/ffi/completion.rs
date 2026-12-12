//! Bounded delivery diagnostics only. Business rejection remains the host's
//! typed decision; neither an error code nor its text authorizes recovery.
use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum FailureStage {
    Begin,
    NativeReply,
    RetainDrain,
    Complete,
    BridgeCleanup,
}

impl FailureStage {
    fn label(self) -> &'static str {
        match self {
            Self::Begin => "Begin",
            Self::NativeReply => "native reply",
            Self::RetainDrain => "retain drain",
            Self::Complete => "Complete",
            Self::BridgeCleanup => "bridge cleanup",
        }
    }
}

/// Keep the first real error in each of five fixed stages, in observed order.
/// An earlier session failure is never reset by a later successful callback.
#[derive(Default)]
pub(super) struct ReplyFailures {
    causes: Vec<(FailureStage, MountError)>,
}

impl ReplyFailures {
    pub(super) fn record(&mut self, stage: FailureStage, mut error: MountError) {
        if self.causes.iter().any(|(old, _)| *old == stage) {
            return;
        }
        // Preserve each typed code while bounding its diagnostic text. Every
        // stage gets its own budget, so a long primary cannot hide later causes.
        let MountError::Failure { message, .. } = &mut error;
        const MAX_DETAIL_BYTES: usize = 512;
        if message.len() > MAX_DETAIL_BYTES {
            let mut end = MAX_DETAIL_BYTES - '…'.len_utf8();
            while !message.is_char_boundary(end) {
                end -= 1;
            }
            message.truncate(end);
            message.push('…');
        }
        self.causes.push((stage, error));
    }

    pub(super) fn error(&self) -> Option<MountError> {
        let (_, first) = self.causes.first()?;
        if self.causes.len() == 1 {
            return Some(first.clone());
        }
        let MountError::Failure { code, resource, .. } = first;
        let message = self
            .causes
            .iter()
            .map(|(stage, error)| format!("{}: {error}", stage.label()))
            .collect::<Vec<_>>()
            .join("; ");
        Some(MountError::Failure {
            code: code.clone(),
            message,
            resource: *resource,
        })
    }
}

impl Inner {
    pub(super) fn record_failure(&self, stage: FailureStage, error: &MountError) {
        lock(&self.state).reply_failure.record(stage, error.clone());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_stage_keeps_its_first_typed_cause_with_a_bounded_utf8_projection() {
        let stages = [
            FailureStage::Begin,
            FailureStage::NativeReply,
            FailureStage::RetainDrain,
            FailureStage::Complete,
            FailureStage::BridgeCleanup,
        ];
        let mut failures = ReplyFailures::default();
        for (index, stage) in stages.into_iter().enumerate() {
            let code = if index == 0 {
                FailureCode::Stale
            } else {
                FailureCode::Io
            };
            failures.record(stage, MountError::new(code, "界".repeat(1000)));
            failures.record(stage, MountError::new(FailureCode::Internal, "replacement"));
        }
        let MountError::Failure { code, message, .. } = failures.error().unwrap();
        assert_eq!(code, FailureCode::Stale);
        assert!(message.len() <= 4096);
        assert!(!message.contains("replacement"));
        for stage in stages {
            assert!(message.contains(stage.label()));
        }
        assert_eq!(failures.causes.len(), 5);
        for (_, MountError::Failure { message, .. }) in failures.causes {
            assert!(message.len() <= 512);
            assert!(message.ends_with('…'));
        }
    }
}
