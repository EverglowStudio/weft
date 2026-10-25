use super::fixture::PositiveFixture;
use crate::support::*;
use std::path::PathBuf;
use weft_media_derive::*;
use weft_plugin_sdk::{ProgressPhase, ProgressStageState, ProgressTotalKind, ProgressUnit};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: admitted 20s public fixture with one actual positive-continue CLI receipt"]
async fn positive_transcode_reaches_provider_ingest_and_derive_before_ready() {
    let fixture = PositiveFixture::load();
    let h = Harness::open(false).await;
    let request = fixture.request(&h).await;
    let submitted = h.submit(&request).await;
    let run = start(
        h.runtime.clone(),
        submitted,
        h.config.clone(),
        PathBuf::from(env!("CARGO_BIN_EXE_weft-media-derive")),
        h.files.acquire_use().await.unwrap(),
    )
    .unwrap();
    let mut watch = run.watch_progress();
    let observation = tokio::time::timeout(WAIT, async {
        while let Some(value) = watch.message().await {
            if let Some(ingest) = &value.ingest
                && let Some(stage) = &ingest.stage
                && stage.phase == ProgressPhase::Transcode
                && stage.stage_state == ProgressStageState::Running
                && stage.completed > 0
            {
                return matches!(value.outcome, DerivationProgressOutcome::Running)
                    && matches!(ingest.outcome, weft_ingest::ProgressOutcome::Running)
                    && stage.unit == ProgressUnit::MediaMicroseconds
                    && stage.total.is_none()
                    && stage.total_kind == ProgressTotalKind::Unknown
                    && ingest.provider.as_ref().is_some_and(|provider| {
                        !provider.finished && provider.progress.as_ref() == Some(stage)
                    });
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
    let failed = result.is_err() && !matches!(result, Err(Error::Cancelled));
    h.close(failed).await;
    assert!(
        observed,
        "admitted real positive Transcode counter must reach the original provider/ingest/derive watch before Ready"
    );
    let ready = expect_ready(result.unwrap());
    assert!(!ready.reused && !final_progress.reused);
    assert!(matches!(
        final_progress.outcome,
        DerivationProgressOutcome::Succeeded
    ));
}
