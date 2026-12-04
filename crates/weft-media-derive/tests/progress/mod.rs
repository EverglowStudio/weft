mod fixture;
mod positive;

use crate::support::*;
use std::path::PathBuf;
use weft_media_derive::*;
use weft_plugin_sdk::{ProgressPhase, ProgressStageState, ProgressTotalKind, ProgressUnit};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: fixed media fixture 4K media, actual FFmpeg/UDS/ingest and owned close"]
async fn processing_watch_drop_and_completed_reuse_share_the_original_owned_run() {
    let h = Harness::open(false).await;
    let request = h.request("video-4k", proxy(1280)).await;
    let submitted = h.submit(&request).await;
    let run = start(
        h.runtime.clone(),
        submitted.clone(),
        h.config.clone(),
        PathBuf::from(env!("CARGO_BIN_EXE_weft-media-derive")),
        h.files.acquire_use().await.unwrap(),
    )
    .unwrap();
    let mut watch = run.watch_progress();
    // P26_DERIVE_RECEIVED_STAGES_DECLARE_BEGIN
    let mut received_counts = [[[0_u64; 4]; 13]; 2];
    let mut received_nonzero = [[[false; 4]; 13]; 2];
    let mut received_absent = [0_u64; 2];
    let mut received_other = [0_u64; 2];
    let mut received_other_nonzero = [false; 2];
    let mut received_overflow = false;
    // P26_DERIVE_RECEIVED_STAGES_DECLARE_END
    let observation = tokio::time::timeout(WAIT, async {
        while let Some(value) = watch.message().await {
            // P26_DERIVE_RECEIVED_STAGES_COUNT_BEGIN
            let ingest = value.ingest.as_ref();
            let stages = [
                ingest.and_then(|value| value.stage.as_ref()),
                ingest
                    .and_then(|value| value.provider.as_ref())
                    .and_then(|value| value.progress.as_ref()),
            ];
            for (plane, stage) in stages.into_iter().enumerate() {
                let count = match stage {
                    Some(stage) => {
                        let phase = stage.phase.to_i32();
                        let state = stage.stage_state.to_i32();
                        if (0..13).contains(&phase) && (0..4).contains(&state) {
                            let phase = phase as usize;
                            let state = state as usize;
                            received_nonzero[plane][phase][state] |= stage.completed > 0;
                            &mut received_counts[plane][phase][state]
                        } else {
                            received_other_nonzero[plane] |= stage.completed > 0;
                            &mut received_other[plane]
                        }
                    }
                    None => &mut received_absent[plane],
                };
                received_overflow |= *count == u64::MAX;
                *count = count.saturating_add(1);
            }
            // P26_DERIVE_RECEIVED_STAGES_COUNT_END
            if let Some(stage) = value.ingest.as_ref().and_then(|value| value.stage.as_ref())
                && stage.phase == ProgressPhase::Transcode
                && stage.stage_state == ProgressStageState::Running
            {
                return matches!(value.outcome, DerivationProgressOutcome::Running)
                    && stage.unit == ProgressUnit::MediaMicroseconds
                    && stage.total.is_none()
                    && stage.total_kind == ProgressTotalKind::Unknown;
            }
            if matches!(
                value.outcome,
                DerivationProgressOutcome::Succeeded
                    | DerivationProgressOutcome::Interrupted
                    | DerivationProgressOutcome::Failed(_)
            ) {
                return false;
            }
        }
        false
    })
    .await;
    drop(watch);
    let observed = matches!(observation, Ok(true));
    let result = if observed {
        run.wait().await
    } else {
        run.cancel_and_wait().await
    };
    let final_progress = run.progress();
    // Retain and join the actual result even if observing progress failed.
    let failed = result.is_err() && !matches!(result, Err(Error::Cancelled));
    let reuse = if result.is_ok() {
        let replay = start(
            h.runtime.clone(),
            submitted,
            h.config.clone(),
            PathBuf::from(env!("CARGO_BIN_EXE_weft-media-derive")),
            h.files.acquire_use().await.unwrap(),
        )
        .unwrap();
        let ready = replay.wait().await;
        Some((ready, replay.progress()))
    } else {
        None
    };
    h.close(failed).await;
    // P26_DERIVE_PROGRESS_DIAGNOSTIC_BEGIN
    if !observed {
        let error_tag = |error: &Error| match error {
            Error::Invalid(_) => "Invalid",
            Error::Changed => "Changed",
            Error::Capacity => "Capacity",
            Error::Cancelled => "Cancelled",
            Error::Timeout => "Timeout",
            Error::Closed => "Closed",
            Error::Media(_) => "Media",
            Error::Tool { .. } => "Tool",
            Error::HardwareAccel { .. } => "HardwareAccel",
            Error::Worker => "Worker",
            Error::Progress(_) => "Progress",
            Error::Io(_) => "Io",
            Error::Cas(_) => "Cas",
            Error::Ingest(_) => "Ingest",
            Error::Host(_) => "Host",
            Error::Job(_) => "Job",
            Error::Cleanup { .. } => "Cleanup",
        };
        let observation = match &observation {
            Ok(true) => "Matched",
            Ok(false) => "Rejected",
            Err(_) => "Deadline",
        };
        let (joined, error) = match &result {
            Ok(DerivationOutcome::Ready(_)) => ("Ready", None),
            Ok(DerivationOutcome::Compacting(_)) => ("Compacting", None),
            Ok(DerivationOutcome::Compacted(_)) => ("Compacted", None),
            Err(error) => ("Err", Some(error)),
        };
        let error = error.map(|error| {
            let (primary_tag, cleanup_tag) = match error {
                Error::Cleanup { primary, cleanup } => (
                    Some(error_tag(primary.as_ref())),
                    Some(error_tag(cleanup.as_ref())),
                ),
                _ => (None, None),
            };
            serde_json::json!({
                "tag": error_tag(error),
                "primary_tag": primary_tag,
                "cleanup_tag": cleanup_tag,
            })
        });
        let final_outcome = match &final_progress.outcome {
            DerivationProgressOutcome::Running => "Running",
            DerivationProgressOutcome::Draining => "Draining",
            DerivationProgressOutcome::Succeeded => "Succeeded",
            DerivationProgressOutcome::Interrupted => "Interrupted",
            DerivationProgressOutcome::Failed(_) => "Failed",
        };
        let last_stage = final_progress
            .ingest
            .as_ref()
            .and_then(|value| value.stage.as_ref())
            .map(|stage| {
                serde_json::json!({
                    "phase": stage.phase.to_i32(),
                    "stage_state": stage.stage_state.to_i32(),
                    "completed": stage.completed,
                    "total": stage.total,
                    "total_kind": stage.total_kind.to_i32(),
                })
            });
        eprintln!(
            "{}",
            serde_json::json!({
                "case": "derive_progress_observation_v1",
                "observation": observation,
                "join_branch": "cancel_and_wait",
                "joined": joined,
                "error": error,
                "final_outcome": final_outcome,
                "last_stage": last_stage,
                "close_expected_failure": failed,
                // P26_DERIVE_RECEIVED_STAGES_RECORD_BEGIN
                "received_stages": {
                    "display": {
                        "count": received_counts[0],
                        "has_nonzero": received_nonzero[0],
                        "absent": received_absent[0],
                        "other": {
                            "count": received_other[0],
                            "has_nonzero": received_other_nonzero[0],
                        },
                    },
                    "provider": {
                        "count": received_counts[1],
                        "has_nonzero": received_nonzero[1],
                        "absent": received_absent[1],
                        "other": {
                            "count": received_other[1],
                            "has_nonzero": received_other_nonzero[1],
                        },
                    },
                    "saturated": received_overflow,
                },
                // P26_DERIVE_RECEIVED_STAGES_RECORD_END
            })
        );
    }
    // P26_DERIVE_PROGRESS_DIAGNOSTIC_END
    assert!(
        observed,
        "the short input must expose a real Running Transcode stage with an unknown denominator"
    );
    let ready = expect_ready(result.unwrap());
    assert!(matches!(
        final_progress.outcome,
        DerivationProgressOutcome::Succeeded
    ));
    assert!(!final_progress.reused);
    let (reused, progress) = reuse.unwrap();
    let reused = expect_ready(reused.unwrap());
    assert!(reused.reused && progress.reused);
    assert!(matches!(
        progress.outcome,
        DerivationProgressOutcome::Succeeded
    ));
    assert_eq!(reused.file, ready.file);
    assert_eq!(reused.item_id, ready.item_id);
}
