//! Refresh publication runs independently of the host's explicit publish call.
//! Keep only anonymous correlation keys and aggregate live change counts.
mod pages;

use super::{
    GenerationPublication, GenerationPublicationPhase, GenerationSwitch, Inner, RefreshLane,
};
use crate::{Error, mount::snapshot};
use std::time::Instant;
use weft_core::item_sync::RemoteItemPullPauseGuard;

fn key(id: &str) -> u64 {
    let digest = blake3::hash(id.as_bytes());
    u64::from_le_bytes(
        digest.as_bytes()[..8]
            .try_into()
            .expect("eight digest bytes"),
    )
}

/// Pause admission starts before active pulls drain. Other boundaries may hold
/// overlapping guards, so the durations are per attempt, never cumulative lag.
pub(super) struct PullPause<'a> {
    inner: &'a Inner,
    view_key: u64,
    reason: &'static str,
    attempt: u8,
    started: Instant,
    acquired: Option<(Instant, RemoteItemPullPauseGuard)>,
}

impl<'a> PullPause<'a> {
    pub(super) async fn acquire(
        inner: &'a Inner,
        boundary: &str,
        reason: &'static str,
        attempt: u8,
    ) -> Self {
        let view_key = key(boundary);
        let space = &inner.options.catalog.space;
        let already_paused = inner.owner.is_remote_item_pull_paused(space);
        tracing::info!(target: "weft::mount_derived", operation = "derived_pull_pause",
            stage = "requested", view_key, reason, attempt, already_paused);
        let mut pause = Self {
            inner,
            view_key,
            reason,
            attempt,
            started: Instant::now(),
            acquired: None,
        };
        let guard = inner.owner.pause_remote_item_pull(space).await;
        pause.acquired = Some((Instant::now(), guard));
        pause
    }
}

impl Drop for PullPause<'_> {
    fn drop(&mut self) {
        let acquired = self.acquired.take().map(|(at, _guard)| at);
        let now = Instant::now();
        let still_paused = self
            .inner
            .owner
            .is_remote_item_pull_paused(&self.inner.options.catalog.space);
        tracing::info!(target: "weft::mount_derived", operation = "derived_pull_pause",
            stage = "released", view_key = self.view_key, reason = self.reason, attempt = self.attempt,
            drained = acquired.is_some(), still_paused,
            drain_ms = acquired.unwrap_or(now).duration_since(self.started).as_millis(),
            held_ms = acquired.map(|at| now.duration_since(at).as_millis()),
            elapsed_ms = now.duration_since(self.started).as_millis());
    }
}

pub(in crate::mount) struct Publication {
    started: Instant,
    view_key: u64,
    generation_key: u64,
    operation_key: u64,
    lane: &'static str,
    live: bool,
    committed: Option<Instant>,
    native_finished: Option<Instant>,
    pub(in crate::mount) stage: &'static str,
    pub(in crate::mount) held_directories: Option<usize>,
    pub(in crate::mount) native_changes: Option<usize>,
    pub(in crate::mount) applied: usize,
    pub(in crate::mount) already_absent: usize,
}

impl Publication {
    pub(super) fn submitted(switch: &GenerationSwitch, lane: RefreshLane, live: bool) -> Self {
        let view_key = key(&switch.next.boundary_id);
        let generation_key = key(&switch.next.generation_id);
        let operation_key = key(&switch.operation_id);
        let lane = match lane {
            RefreshLane::Foreground => "foreground",
            RefreshLane::Background => "background",
            RefreshLane::Manual => "manual",
        };
        tracing::info!(target: "weft::mount_derived", operation = "derived_publish",
            stage = "submitted", view_key, generation_key, operation_key, lane, live);
        Self {
            started: Instant::now(),
            view_key,
            generation_key,
            operation_key,
            lane,
            live,
            committed: None,
            native_finished: None,
            stage: if live { "live_changes" } else { "switch" },
            held_directories: None,
            native_changes: None,
            applied: 0,
            already_absent: 0,
        }
    }

    // Emit outside the snapshot barrier, before the first native change can stall.
    pub(in crate::mount) fn catalog_committed(&mut self) {
        let now = Instant::now();
        self.committed = Some(now);
        self.stage = "native_changes";
        tracing::info!(target: "weft::mount_derived", operation = "derived_publish",
            stage = "catalog_committed", view_key = self.view_key,
            generation_key = self.generation_key, operation_key = self.operation_key,
            lane = self.lane, live = true, catalog_committed = true,
            held_directories = self.held_directories, native_changes = self.native_changes,
            elapsed_ms = now.duration_since(self.started).as_millis());
    }

    pub(in crate::mount) fn native_finished(&mut self) {
        self.native_finished = Some(Instant::now());
        self.stage = "retire_unlinks";
    }

    pub(super) fn finish(self, result: Result<Option<&GenerationPublication>, &Error>) {
        let now = Instant::now();
        let elapsed_ms = now.duration_since(self.started).as_millis();
        let catalog_ms = self
            .committed
            .map(|at| at.duration_since(self.started).as_millis());
        let native_ms = self.committed.map(|at| {
            self.native_finished
                .unwrap_or(now)
                .duration_since(at)
                .as_millis()
        });
        let Self {
            view_key,
            generation_key,
            operation_key,
            lane,
            live,
            held_directories,
            native_changes,
            ..
        } = self;
        let native_applied = live.then_some(self.applied);
        let native_already_absent = live.then_some(self.already_absent);
        match result {
            Ok(Some(publication)) => {
                let execution = publication.execution.as_ref();
                tracing::info!(target: "weft::mount_derived", operation = "derived_publish",
                    stage = "receipt", view_key, generation_key, operation_key, lane, live, elapsed_ms,
                    phase = ?publication.phase, recovered = publication.recovered,
                    catalog_committed = matches!(publication.phase, GenerationPublicationPhase::Settled),
                    session_key = publication.settled_session.as_deref().map(key),
                    step = execution.map(|value| value.step),
                    syscall_started_ns = execution.map(|value| value.syscall_started_ns),
                    syscall_returned_ns = execution.map(|value| value.syscall_returned_ns),
                    callback_transaction_ns = publication.callback_transaction_ns,
                    callback_time_known = publication.callback_transaction_ns.is_some(),
                    callbacks_drained_ns = execution.map(|value| value.callbacks_drained_ns),
                    settled_ns = publication.settled_ns);
            }
            Ok(None) => {
                // Live outcomes carry no native timestamps, even when applied.
                tracing::info!(target: "weft::mount_derived", operation = "derived_publish",
                    stage = "completed", view_key, generation_key, operation_key, lane, live,
                    elapsed_ms, catalog_ms, native_ms, catalog_committed = true, held_directories,
                    native_changes, native_applied, native_already_absent, callback_time_known = false);
            }
            Err(error) => {
                let weft_mount_bridge::MountError::Failure { code, .. } =
                    snapshot::error(error.clone());
                // A failed switch has no receipt proving whether its intent took effect.
                tracing::warn!(target: "weft::mount_derived", operation = "derived_publish",
                    stage = "failed", view_key, generation_key, operation_key, lane, live,
                    elapsed_ms, catalog_ms, native_ms, catalog_committed = live.then_some(catalog_ms.is_some()),
                    held_directories, native_changes, native_applied, native_already_absent,
                    failed_at = self.stage, error = ?code, callback_time_known = false);
            }
        }
    }
}
