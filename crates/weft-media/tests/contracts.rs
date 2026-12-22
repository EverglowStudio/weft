#![cfg(not(target_arch = "wasm32"))]

mod support;

use futures::{FutureExt, StreamExt};
use std::sync::{Arc, atomic::Ordering};
use support::*;
use weft_media::*;

#[tokio::test]
async fn synthetic_backend_reports_separate_intent_from_observation_and_latest_seek_wins() {
    let source = Arc::new(TestSource::new(10));
    let session = source.session();
    let mut backend = session.attach_backend().unwrap();
    assert!(matches!(session.attach_backend(), Err(MediaError::Busy)));
    let opened = backend.next().await.unwrap();
    let play = session.command(MediaCommand::Play).unwrap();
    assert_eq!(session.snapshot().phase, MediaPhase::Opening);
    assert_eq!(
        report(
            &session,
            &opened,
            BackendEvent::Opened {
                capabilities: capabilities()
            }
        ),
        Err(MediaError::Stale)
    );
    report(
        &session,
        &play,
        BackendEvent::Opened {
            capabilities: capabilities(),
        },
    )
    .unwrap();
    assert_eq!(session.snapshot().phase, MediaPhase::Ready);
    report(
        &session,
        &play,
        BackendEvent::Playback {
            phase: MediaPhase::Playing,
            position_us: 0,
            rate: 1.0,
        },
    )
    .unwrap();
    assert_eq!(session.snapshot().phase, MediaPhase::Playing);
    let pause = session.command(MediaCommand::Pause).unwrap();
    assert_eq!(pause.generation, play.generation);
    assert_eq!(session.snapshot().phase, MediaPhase::Playing);
    assert_eq!(
        report(
            &session,
            &play,
            BackendEvent::Presented { position_us: 123 }
        ),
        Err(MediaError::Stale)
    );
    let first = session
        .command(MediaCommand::Seek {
            position_us: 10_000_000,
        })
        .unwrap();
    let latest = session
        .command(MediaCommand::Seek {
            position_us: 20_000_000,
        })
        .unwrap();
    assert!(latest.generation > first.generation);
    assert_eq!(backend.next().await.unwrap(), latest);
    assert_eq!(
        report(
            &session,
            &first,
            BackendEvent::Seeked {
                position_us: 10_000_000
            }
        ),
        Err(MediaError::Stale)
    );
    assert_eq!(session.snapshot().observed_position_us, None);
    report(
        &session,
        &latest,
        BackendEvent::Seeked {
            position_us: 20_000_000,
        },
    )
    .unwrap();
    assert_eq!(session.snapshot().phase, MediaPhase::Ready);
    report(
        &session,
        &latest,
        BackendEvent::Playback {
            phase: MediaPhase::Paused,
            position_us: 20_000_000,
            rate: 1.0,
        },
    )
    .unwrap();
    assert_eq!(session.snapshot().phase, MediaPhase::Paused);
    assert_eq!(session.snapshot().presented_reports, 0);
    close_backend(&session).await;
}

#[tokio::test]
async fn read_cancel_does_not_refund_before_real_io_returns() {
    let source = Arc::new(TestSource::new(0));
    let session = source.session();
    let request = session.read_at(1, 0, 100, WorkPriority::Visible).unwrap();
    source.entered.notified().await;
    request.cancel();
    assert_eq!(session.snapshot().budget.in_flight, 1);
    assert_eq!(
        session.snapshot().budget.compressed_bytes,
        READ_BLOCK_BYTES as u64 + 100
    );
    source.gate.add_permits(1);
    assert!(matches!(request.wait().await, Err(MediaError::Cancelled)));
    assert_eq!(session.snapshot().budget.resources, 0);
    assert_eq!(session.close().await, Ok(MediaCloseResult::default()));
}

#[tokio::test]
async fn dropping_wait_and_closing_keeps_source_alive_until_io_drains() {
    let source = Arc::new(TestSource::new(0));
    let session = source.session();
    let request = session.read_at(1, 0, 100, WorkPriority::Visible).unwrap();
    source.entered.notified().await;
    drop(request);
    assert!(session.close().now_or_never().is_none());
    assert_eq!(session.snapshot().budget.in_flight, 1);
    assert_eq!(source.closes.load(Ordering::SeqCst), 0);
    source.gate.add_permits(1);
    assert_eq!(session.close().await, Ok(MediaCloseResult::default()));
    assert_eq!(source.closes.load(Ordering::SeqCst), 1);
    assert_eq!(session.snapshot().budget.resources, 0);
}

#[tokio::test]
async fn latest_generation_rejects_delayed_bytes_and_retained_buffers() {
    let source = Arc::new(TestSource::new(1));
    let session = source.session();
    let retained = session
        .read_at(1, 0, 3, WorkPriority::Visible)
        .unwrap()
        .wait()
        .await
        .unwrap();
    // Consume the first notification before waiting for the delayed operation.
    source.entered.notified().await;
    let request = session.read_at(1, 0, 7, WorkPriority::Visible).unwrap();
    source.entered.notified().await;
    session
        .command(MediaCommand::Seek { position_us: 10 })
        .unwrap();
    assert_eq!(retained.bytes(), Err(MediaError::Stale));
    assert_eq!(session.snapshot().budget.in_flight, 1);
    source.gate.add_permits(1);
    assert!(matches!(request.wait().await, Err(MediaError::Stale)));
    assert_eq!(session.snapshot().budget.compressed_bytes, 3);
    drop(retained);
    assert_eq!(session.close().await, Ok(MediaCloseResult::default()));
}

#[tokio::test]
async fn budgets_include_candidates_after_cancel_and_resident_resources_after_finish() {
    let source = Arc::new(TestSource::new(0));
    let session = source.session();
    let mut decoded = session
        .reserve_resource(
            1,
            ResourceKind::Decoded,
            DECODED_BUDGET_BYTES,
            WorkPriority::Visible,
        )
        .unwrap();
    assert!(matches!(
        session.reserve_resource(1, ResourceKind::Decoded, 1, WorkPriority::Visible),
        Err(MediaError::Busy)
    ));
    decoded.finish().unwrap();
    assert_eq!(session.snapshot().budget.in_flight, 0);
    assert_eq!(
        session.snapshot().budget.decoded_bytes,
        DECODED_BUDGET_BYTES
    );
    session
        .command(MediaCommand::Seek { position_us: 5 })
        .unwrap();
    assert_eq!(decoded.ensure_current(), Err(MediaError::Stale));
    assert_eq!(
        session.snapshot().budget.decoded_bytes,
        DECODED_BUDGET_BYTES
    );
    assert!(session.close().now_or_never().is_none());
    drop(decoded);
    assert_eq!(session.close().await, Ok(MediaCloseResult::default()));
    assert_eq!(session.snapshot().budget.decoded_bytes, 0);
}

#[tokio::test]
async fn prefetch_has_two_slots_and_half_budget_with_visible_capacity_reserved() {
    let source = Arc::new(TestSource::new(0));
    let session = source.session();
    let prefetch = session
        .reserve_resource(
            1,
            ResourceKind::Compressed,
            COMPRESSED_BUDGET_BYTES / 2,
            WorkPriority::AdjacentPrefetch,
        )
        .unwrap();
    assert!(matches!(
        session.reserve_resource(
            1,
            ResourceKind::Compressed,
            1,
            WorkPriority::AdjacentPrefetch
        ),
        Err(MediaError::Busy)
    ));
    let visible = session
        .reserve_resource(
            1,
            ResourceKind::Compressed,
            COMPRESSED_BUDGET_BYTES / 2,
            WorkPriority::Visible,
        )
        .unwrap();
    assert_eq!(
        session.snapshot().budget.compressed_bytes,
        COMPRESSED_BUDGET_BYTES
    );
    drop(visible);
    drop(prefetch);
    let first = session
        .reserve_resource(1, ResourceKind::Decoded, 1, WorkPriority::AdjacentPrefetch)
        .unwrap();
    let second = session
        .reserve_resource(1, ResourceKind::Decoded, 1, WorkPriority::AdjacentPrefetch)
        .unwrap();
    assert!(matches!(
        session.reserve_resource(1, ResourceKind::Decoded, 1, WorkPriority::AdjacentPrefetch),
        Err(MediaError::Busy)
    ));
    let visible: Vec<_> = (0..6)
        .map(|_| {
            session
                .reserve_resource(1, ResourceKind::Decoded, 1, WorkPriority::Visible)
                .unwrap()
        })
        .collect();
    assert_eq!(session.snapshot().budget.in_flight, 8);
    assert!(matches!(
        session.reserve_resource(1, ResourceKind::Decoded, 1, WorkPriority::Visible),
        Err(MediaError::Busy)
    ));
    assert!(first.cancellation().is_cancelled());
    assert!(second.cancellation().is_cancelled());
    assert_eq!(session.snapshot().budget.in_flight, 8);
    drop(first);
    assert_eq!(session.snapshot().budget.in_flight, 7);
    let replacement = session
        .reserve_resource(1, ResourceKind::Decoded, 1, WorkPriority::Visible)
        .unwrap();
    drop(replacement);
    drop(second);
    drop(visible);
    assert_eq!(session.close().await, Ok(MediaCloseResult::default()));
}

#[tokio::test]
async fn close_waits_for_real_backend_release_and_preserves_its_error() {
    let source = Arc::new(TestSource::new(0));
    let session = source.session();
    let mut backend = session.attach_backend().unwrap();
    let opening = backend.next().await.unwrap();
    assert!(session.close().now_or_never().is_none());
    let closing = backend.next().await.unwrap();
    assert_ne!(closing.generation, opening.generation);
    assert_eq!(
        report(
            &session,
            &opening,
            BackendEvent::Closed {
                result: MediaCloseResult::default()
            }
        ),
        Err(MediaError::Stale)
    );
    assert_eq!(source.closes.load(Ordering::SeqCst), 0);
    report(
        &session,
        &closing,
        BackendEvent::Closed {
            result: MediaCloseResult {
                first_error: Some(MediaError::Backend),
                ..MediaCloseResult::default()
            },
        },
    )
    .unwrap();
    assert_eq!(
        session.close().await,
        Ok(MediaCloseResult {
            first_error: Some(MediaError::Backend),
            ..MediaCloseResult::default()
        })
    );
    assert_eq!(
        session.close().await,
        Ok(MediaCloseResult {
            first_error: Some(MediaError::Backend),
            ..MediaCloseResult::default()
        })
    );
    assert_eq!(source.closes.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn an_io_failure_during_close_is_not_lost_to_the_drain_race() {
    let mut fixture = TestSource::new(0);
    fixture.read_error = Some(MediaError::Io);
    let source = Arc::new(fixture);
    let session = source.session();
    let request = session.read_at(1, 0, 4, WorkPriority::Visible).unwrap();
    source.entered.notified().await;
    assert!(session.close().now_or_never().is_none());
    source.gate.add_permits(1);
    assert!(matches!(request.wait().await, Err(MediaError::Io)));
    assert_eq!(
        session.close().await,
        Ok(MediaCloseResult {
            first_error: Some(MediaError::Io),
            ..MediaCloseResult::default()
        })
    );
}

#[tokio::test]
async fn superseded_read_failure_does_not_fail_the_current_generation() {
    let mut fixture = TestSource::new(0);
    fixture.read_error = Some(MediaError::Io);
    let source = Arc::new(fixture);
    let session = source.session();
    let request = session.read_at(1, 0, 4, WorkPriority::Visible).unwrap();
    source.entered.notified().await;
    let seek = session
        .command(MediaCommand::Seek { position_us: 10 })
        .unwrap();
    assert!(seek.generation > 1);
    assert_eq!(session.snapshot().budget.in_flight, 1);
    assert_eq!(
        session.snapshot().budget.compressed_bytes,
        READ_BLOCK_BYTES as u64 + 4
    );

    source.gate.add_permits(1);
    assert!(matches!(request.wait().await, Err(MediaError::Io)));
    assert!(source.read_cancelled.load(Ordering::SeqCst));
    let current = session.snapshot();
    assert_eq!(current.generation, seek.generation);
    assert_eq!(current.phase, MediaPhase::Seeking);
    assert_eq!(current.desired, seek.target);
    assert_eq!(current.error, None);
    assert_eq!(current.budget.in_flight, 0);
    assert_eq!(current.budget.compressed_bytes, 0);
    assert_eq!(current.budget.resources, 0);
    let play = session.command(MediaCommand::Play).unwrap();
    assert_eq!(play.generation, seek.generation);
    assert_eq!(play.sequence, seek.sequence + 1);
    assert_eq!(session.close().await, Ok(MediaCloseResult::default()));
}

#[tokio::test]
async fn superseded_read_failure_during_close_is_retained() {
    let mut fixture = TestSource::new(0);
    fixture.read_error = Some(MediaError::Io);
    let source = Arc::new(fixture);
    let session = source.session();
    let request = session.read_at(1, 0, 4, WorkPriority::Visible).unwrap();
    source.entered.notified().await;
    let seek = session
        .command(MediaCommand::Seek { position_us: 10 })
        .unwrap();
    assert!(session.close().now_or_never().is_none());
    let closing = session.snapshot();
    assert!(closing.generation > seek.generation);
    assert_eq!(closing.phase, MediaPhase::Closing);
    assert_eq!(closing.budget.in_flight, 1);
    assert_eq!(closing.budget.compressed_bytes, READ_BLOCK_BYTES as u64 + 4);
    assert_eq!(source.closes.load(Ordering::SeqCst), 0);

    source.gate.add_permits(1);
    assert!(matches!(request.wait().await, Err(MediaError::Io)));
    assert!(source.read_cancelled.load(Ordering::SeqCst));
    assert_eq!(
        session.close().await,
        Ok(MediaCloseResult {
            first_error: Some(MediaError::Io),
            ..MediaCloseResult::default()
        })
    );
    assert_eq!(
        session.close().await,
        Ok(MediaCloseResult {
            first_error: Some(MediaError::Io),
            ..MediaCloseResult::default()
        })
    );
    assert_eq!(session.snapshot().budget.resources, 0);
    assert_eq!(source.closes.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn superseded_renewal_failure_does_not_fail_the_current_generation() {
    let mut fixture = TestSource::new(0);
    fixture.renewable = true;
    fixture.renew_gate = Some(tokio::sync::Semaphore::new(0));
    fixture.renew_error = Some(MediaError::Io);
    let source = Arc::new(fixture);
    let session = source.session();
    let renewing_session = session.clone();
    let renewal = tokio::spawn(async move { renewing_session.renew_source().await });
    source.renew_entered.notified().await;
    let seek = session
        .command(MediaCommand::Seek { position_us: 10 })
        .unwrap();
    assert!(seek.generation > 1);
    assert_eq!(session.snapshot().budget.in_flight, 1);
    assert_eq!(session.snapshot().budget.compressed_bytes, 1);

    source.renew_gate.as_ref().unwrap().add_permits(1);
    assert_eq!(renewal.await.unwrap(), Err(MediaError::Io));
    assert!(source.renew_cancelled.load(Ordering::SeqCst));
    let current = session.snapshot();
    assert_eq!(current.generation, seek.generation);
    assert_eq!(current.phase, MediaPhase::Seeking);
    assert_eq!(current.desired, seek.target);
    assert_eq!(current.error, None);
    assert_eq!(current.source_renewals, 0);
    assert_eq!(current.budget.in_flight, 0);
    assert_eq!(current.budget.compressed_bytes, 0);
    assert_eq!(current.budget.resources, 0);
    let play = session.command(MediaCommand::Play).unwrap();
    assert_eq!(play.generation, seek.generation);
    assert_eq!(play.sequence, seek.sequence + 1);
    assert_eq!(session.close().await, Ok(MediaCloseResult::default()));
}

#[tokio::test]
async fn renewal_failure_during_close_is_retained() {
    let mut fixture = TestSource::new(0);
    fixture.renewable = true;
    fixture.renew_gate = Some(tokio::sync::Semaphore::new(0));
    fixture.renew_error = Some(MediaError::Io);
    let source = Arc::new(fixture);
    let session = source.session();
    let renewing_session = session.clone();
    let renewal = tokio::spawn(async move { renewing_session.renew_source().await });
    source.renew_entered.notified().await;
    assert!(session.close().now_or_never().is_none());
    let closing = session.snapshot();
    assert!(closing.generation > 1);
    assert_eq!(closing.phase, MediaPhase::Closing);
    assert_eq!(closing.budget.in_flight, 1);
    assert_eq!(closing.budget.compressed_bytes, 1);
    assert_eq!(source.closes.load(Ordering::SeqCst), 0);

    source.renew_gate.as_ref().unwrap().add_permits(1);
    assert_eq!(renewal.await.unwrap(), Err(MediaError::Io));
    assert!(source.renew_cancelled.load(Ordering::SeqCst));
    assert_eq!(
        session.close().await,
        Ok(MediaCloseResult {
            first_error: Some(MediaError::Io),
            ..MediaCloseResult::default()
        })
    );
    assert_eq!(
        session.close().await,
        Ok(MediaCloseResult {
            first_error: Some(MediaError::Io),
            ..MediaCloseResult::default()
        })
    );
    assert_eq!(session.snapshot().budget.resources, 0);
    assert_eq!(source.closes.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn mismatched_source_and_unbounded_adapter_response_are_rejected() {
    let source = Arc::new(TestSource::new(1));
    let session = source.session();
    source.changed.store(true, Ordering::SeqCst);
    assert!(matches!(
        session
            .read_at(1, 0, 1, WorkPriority::Visible)
            .unwrap()
            .wait()
            .await,
        Err(MediaError::SourceChanged)
    ));
    assert_eq!(
        session.close().await,
        Ok(MediaCloseResult {
            first_error: Some(MediaError::SourceChanged),
            ..MediaCloseResult::default()
        })
    );
    let mut fixture = TestSource::new(1);
    fixture.bad_length = true;
    let session = Arc::new(fixture).session();
    assert!(matches!(
        session
            .read_at(1, 0, 1, WorkPriority::Visible)
            .unwrap()
            .wait()
            .await,
        Err(MediaError::Integrity)
    ));
    assert_eq!(
        session.close().await,
        Ok(MediaCloseResult {
            first_error: Some(MediaError::Integrity),
            ..MediaCloseResult::default()
        })
    );
}

#[tokio::test]
async fn renewal_preserves_source_and_channel_and_does_not_claim_seamless_playback() {
    let mut fixture = TestSource::new(0);
    fixture.renewable = true;
    let source = Arc::new(fixture);
    let session = source.session();
    let initial = session.snapshot();
    session.renew_source().await.unwrap();
    let renewed = session.snapshot();
    assert_eq!(renewed.source, initial.source);
    assert_eq!(renewed.generation, initial.generation);
    assert_eq!(renewed.source_renewals, 1);
    assert!(renewed.capabilities.is_none());
    source.changed.store(true, Ordering::SeqCst);
    assert_eq!(session.renew_source().await, Err(MediaError::SourceChanged));
    assert_eq!(
        session.close().await,
        Ok(MediaCloseResult {
            first_error: Some(MediaError::SourceChanged),
            ..MediaCloseResult::default()
        })
    );
}

#[tokio::test]
async fn rates_tracks_and_source_cleanup_errors_are_typed() {
    let mut fixture = TestSource::new(0);
    fixture.close_error = Some(MediaError::Io);
    let session = Arc::new(fixture).session();
    let mut backend = session.attach_backend().unwrap();
    let request = backend.next().await.unwrap();
    report(
        &session,
        &request,
        BackendEvent::Opened {
            capabilities: capabilities(),
        },
    )
    .unwrap();
    assert!(matches!(
        session.command(MediaCommand::SetRate { rate: f64::NAN }),
        Err(MediaError::InvalidInput)
    ));
    assert!(matches!(
        session.command(MediaCommand::Seek {
            position_us: 60_000_001
        }),
        Err(MediaError::InvalidInput)
    ));
    assert!(matches!(
        session.command(MediaCommand::SelectTrack {
            kind: TrackKind::Audio,
            id: Some("missing".into())
        }),
        Err(MediaError::InvalidInput)
    ));
    let rate = session
        .command(MediaCommand::SetRate { rate: 2.0 })
        .unwrap();
    assert_eq!(session.snapshot().observed_rate, None);
    let track = session
        .command(MediaCommand::SelectTrack {
            kind: TrackKind::Audio,
            id: Some("audio-1".into()),
        })
        .unwrap();
    assert!(track.generation > rate.generation);
    report(
        &session,
        &track,
        BackendEvent::TracksSelected {
            audio: Some("audio-1".into()),
            subtitle: None,
        },
    )
    .unwrap();
    assert_eq!(
        session.snapshot().observed_audio_track.as_deref(),
        Some("audio-1")
    );
    let closing = session.command(MediaCommand::Close).unwrap();
    report(
        &session,
        &closing,
        BackendEvent::Closed {
            result: MediaCloseResult::default(),
        },
    )
    .unwrap();
    assert_eq!(
        session.close().await,
        Ok(MediaCloseResult {
            first_error: Some(MediaError::Io),
            ..MediaCloseResult::default()
        })
    );
}

#[tokio::test]
async fn retained_handle_count_is_bounded_even_for_tiny_buffers() {
    let session = Arc::new(TestSource::new(0)).session();
    let mut leases = Vec::new();
    for _ in 0..MAX_RESOURCES {
        let mut lease = session
            .reserve_resource(1, ResourceKind::Decoded, 1, WorkPriority::Visible)
            .unwrap();
        lease.finish().unwrap();
        leases.push(lease);
    }
    assert!(matches!(
        session.reserve_resource(1, ResourceKind::Decoded, 1, WorkPriority::Visible),
        Err(MediaError::Busy)
    ));
    drop(leases);
    assert_eq!(session.close().await, Ok(MediaCloseResult::default()));
}

#[tokio::test]
async fn stale_candidate_completion_releases_slot_but_keeps_allocation_charged() {
    let session = Arc::new(TestSource::new(0)).session();
    let mut candidate = session
        .reserve_resource(1, ResourceKind::Decoded, 4096, WorkPriority::Visible)
        .unwrap();
    let seek = session
        .command(MediaCommand::Seek { position_us: 1 })
        .unwrap();
    assert!(candidate.cancellation().is_cancelled());
    assert_eq!(session.snapshot().budget.in_flight, 1);
    assert_eq!(candidate.finish(), Err(MediaError::Stale));
    assert_eq!(session.snapshot().budget.in_flight, 0);
    assert_eq!(session.snapshot().budget.decoded_bytes, 4096);
    let current = session
        .reserve_resource(
            seek.generation,
            ResourceKind::Decoded,
            1024,
            WorkPriority::Visible,
        )
        .unwrap();
    assert_eq!(session.snapshot().budget.decoded_bytes, 5120);
    drop(candidate);
    assert_eq!(session.snapshot().budget.decoded_bytes, 1024);
    drop(current);
    assert_eq!(session.close().await, Ok(MediaCloseResult::default()));
}

#[tokio::test]
async fn state_observers_do_not_keep_an_unattached_session_open() {
    let source = Arc::new(TestSource::new(0));
    let session = source.session();
    let mut states = session.states();
    assert_eq!(states.next().await.unwrap().phase, MediaPhase::Opening);
    drop(session);
    loop {
        let state = states.next().await.unwrap();
        if state.phase == MediaPhase::Closed {
            assert_eq!(state.close_result, Some(MediaCloseResult::default()));
            break;
        }
    }
    assert!(states.next().await.is_none());
    assert_eq!(source.closes.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn track_change_during_seek_preserves_the_latest_target() {
    let session = Arc::new(TestSource::new(0)).session();
    let mut backend = session.attach_backend().unwrap();
    let opening = backend.next().await.unwrap();
    report(
        &session,
        &opening,
        BackendEvent::Opened {
            capabilities: capabilities(),
        },
    )
    .unwrap();
    let seeking = session
        .command(MediaCommand::Seek { position_us: 1234 })
        .unwrap();
    let track = session
        .command(MediaCommand::SelectTrack {
            kind: TrackKind::Audio,
            id: Some("audio-1".into()),
        })
        .unwrap();
    assert!(track.generation > seeking.generation);
    assert_eq!(track.target.seek_us, Some(1234));
    assert_eq!(
        report(
            &session,
            &seeking,
            BackendEvent::Seeked { position_us: 1234 }
        ),
        Err(MediaError::Stale)
    );
    report(&session, &track, BackendEvent::Seeked { position_us: 1234 }).unwrap();
    assert_eq!(session.snapshot().phase, MediaPhase::Ready);
    close_backend(&session).await;
}

#[tokio::test]
async fn close_retains_read_backend_and_source_failures_in_collection_order() {
    let mut fixture = TestSource::new(1);
    fixture.read_error = Some(MediaError::Io);
    fixture.close_error = Some(MediaError::Integrity);
    let source = Arc::new(fixture);
    let session = source.session();
    let mut states = session.states();
    let _backend = session.attach_backend().unwrap();
    let read = session.read_at(1, 0, 4, WorkPriority::Visible).unwrap();
    assert!(matches!(read.wait().await, Err(MediaError::Io)));
    assert_eq!(session.snapshot().error, Some(MediaError::Io));
    assert_eq!(session.snapshot().phase, MediaPhase::Failed);

    let closing = session.command(MediaCommand::Close).unwrap();
    assert_eq!(session.snapshot().close_result, None);
    assert_eq!(source.closes.load(Ordering::SeqCst), 0);
    report(
        &session,
        &closing,
        BackendEvent::Closed {
            result: MediaCloseResult {
                first_error: Some(MediaError::Backend),
                cleanup_errors: vec![MediaError::Worker],
                omitted_cleanup_errors: 0,
            },
        },
    )
    .unwrap();
    let expected = MediaCloseResult {
        first_error: Some(MediaError::Io),
        cleanup_errors: vec![
            MediaError::Backend,
            MediaError::Worker,
            MediaError::Integrity,
        ],
        omitted_cleanup_errors: 0,
    };
    let (first, second) = futures::join!(session.close(), session.close());
    assert_eq!(first, Ok(expected.clone()));
    assert_eq!(second, Ok(expected.clone()));
    assert_eq!(session.close().await, Ok(expected.clone()));
    assert_eq!(session.snapshot().close_result, Some(expected.clone()));
    assert_eq!(session.snapshot().error, expected.first_error);
    assert_eq!(session.snapshot().budget, BudgetUsage::default());
    loop {
        let state = states.next().await.unwrap();
        if state.phase == MediaPhase::Closed {
            assert_eq!(state.close_result, Some(expected));
            break;
        }
    }
    assert!(states.next().await.is_none());
    assert_eq!(source.closes.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn backend_primary_and_source_cleanup_preserve_equal_error_values() {
    let mut fixture = TestSource::new(0);
    fixture.close_error = Some(MediaError::Io);
    let source = Arc::new(fixture);
    let session = source.session();
    let mut backend = session.attach_backend().unwrap();
    let opening = backend.next().await.unwrap();
    report(
        &session,
        &opening,
        BackendEvent::Failed {
            error: MediaError::Io,
        },
    )
    .unwrap();
    let closing = session.command(MediaCommand::Close).unwrap();
    // Failed was already accepted; Closed must not replay that primary error.
    report(
        &session,
        &closing,
        BackendEvent::Closed {
            result: MediaCloseResult::default(),
        },
    )
    .unwrap();
    let expected = MediaCloseResult {
        first_error: Some(MediaError::Io),
        cleanup_errors: vec![MediaError::Io],
        omitted_cleanup_errors: 0,
    };
    assert_eq!(session.close().await, Ok(expected.clone()));
    assert_eq!(session.close().await, Ok(expected.clone()));
    assert_eq!(session.snapshot().close_result, Some(expected));
    assert_eq!(source.closes.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn close_bounds_cleanup_errors_and_saturates_explicit_omissions() {
    assert_eq!(MAX_MEDIA_CLEANUP_ERRORS, 16);
    for (early_failure, source_error, upstream_omitted) in [
        (false, None, 0),
        (false, Some(MediaError::Integrity), 0),
        (true, Some(MediaError::Integrity), 7),
        (true, Some(MediaError::Integrity), u32::MAX),
    ] {
        let mut fixture = TestSource::new(0);
        fixture.close_error = source_error.clone();
        let source = Arc::new(fixture);
        let session = source.session();
        let mut backend = session.attach_backend().unwrap();
        let opening = backend.next().await.unwrap();
        if early_failure {
            report(
                &session,
                &opening,
                BackendEvent::Failed {
                    error: MediaError::Io,
                },
            )
            .unwrap();
        }
        let closing = session.command(MediaCommand::Close).unwrap();
        report(
            &session,
            &closing,
            BackendEvent::Closed {
                result: MediaCloseResult {
                    first_error: Some(MediaError::Backend),
                    cleanup_errors: vec![MediaError::Worker; 16],
                    omitted_cleanup_errors: upstream_omitted,
                },
            },
        )
        .unwrap();
        let mut cleanup_errors = vec![MediaError::Worker; 16];
        if early_failure {
            cleanup_errors[0] = MediaError::Backend;
        }
        let expected = MediaCloseResult {
            first_error: Some(if early_failure {
                MediaError::Io
            } else {
                MediaError::Backend
            }),
            cleanup_errors,
            omitted_cleanup_errors: upstream_omitted
                .saturating_add(u32::from(early_failure))
                .saturating_add(u32::from(source_error.is_some())),
        };
        assert_eq!(session.close().await, Ok(expected.clone()));
        assert_eq!(session.close().await, Ok(expected.clone()));
        assert_eq!(session.snapshot().close_result, Some(expected));
        assert_eq!(session.snapshot().budget, BudgetUsage::default());
        // The source still ran once, even when no more diagnostics could fit.
        assert_eq!(source.closes.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn closed_ack_validates_shape_and_identity_before_releasing_and_merges_once() {
    let source = Arc::new(TestSource::new(0));
    let session = source.session();
    let mut backend = session.attach_backend().unwrap();
    let opening = backend.next().await.unwrap();
    report(
        &session,
        &opening,
        BackendEvent::Resources {
            decoder_scratch_bytes: Some(20),
            gpu_bytes: Some(30),
        },
    )
    .unwrap();
    let read = session.read_at(1, 0, 4, WorkPriority::Visible).unwrap();
    source.entered.notified().await;
    assert!(session.close().now_or_never().is_none());
    let closing = backend.next().await.unwrap();
    let pending = session.snapshot();
    assert_eq!(pending.close_result, None);
    let mut old_sequence = closing.clone();
    old_sequence.sequence -= 1;
    let mut old_generation = closing.clone();
    old_generation.generation -= 1;
    for stale in [&opening, &old_sequence, &old_generation] {
        assert_eq!(
            report(
                &session,
                stale,
                BackendEvent::Closed {
                    result: MediaCloseResult::default()
                }
            ),
            Err(MediaError::Stale)
        );
        assert_eq!(session.snapshot(), pending);
    }
    for malformed in [
        MediaCloseResult {
            first_error: None,
            cleanup_errors: vec![MediaError::Io],
            omitted_cleanup_errors: 0,
        },
        MediaCloseResult {
            first_error: None,
            cleanup_errors: vec![],
            omitted_cleanup_errors: 1,
        },
        MediaCloseResult {
            first_error: Some(MediaError::Backend),
            cleanup_errors: vec![MediaError::Io; 17],
            omitted_cleanup_errors: 0,
        },
    ] {
        assert_eq!(
            report(
                &session,
                &closing,
                BackendEvent::Closed { result: malformed }
            ),
            Err(MediaError::InvalidInput)
        );
        assert_eq!(session.snapshot(), pending);
        assert_eq!(source.closes.load(Ordering::SeqCst), 0);
    }
    let accepted = MediaCloseResult {
        first_error: Some(MediaError::Backend),
        cleanup_errors: vec![MediaError::Worker],
        omitted_cleanup_errors: 3,
    };
    report(
        &session,
        &closing,
        BackendEvent::Closed {
            result: accepted.clone(),
        },
    )
    .unwrap();
    let acknowledged = session.snapshot();
    assert_eq!(acknowledged.budget.decoder_scratch_bytes, Some(0));
    assert_eq!(acknowledged.budget.gpu_bytes, Some(0));
    assert_eq!(acknowledged.budget.in_flight, 1);
    assert_eq!(
        acknowledged.budget.compressed_bytes,
        READ_BLOCK_BYTES as u64 + 4
    );
    assert_eq!(acknowledged.close_result, None);
    for duplicate in [
        accepted.clone(),
        MediaCloseResult {
            first_error: Some(MediaError::Integrity),
            cleanup_errors: vec![MediaError::Io],
            omitted_cleanup_errors: u32::MAX,
        },
    ] {
        report(
            &session,
            &closing,
            BackendEvent::Closed { result: duplicate },
        )
        .unwrap();
        assert_eq!(session.snapshot(), acknowledged);
    }
    assert!(session.close().now_or_never().is_none());
    assert_eq!(source.closes.load(Ordering::SeqCst), 0);
    source.gate.add_permits(1);
    assert!(matches!(read.wait().await, Err(MediaError::Closed)));
    assert!(source.read_cancelled.load(Ordering::SeqCst));
    assert_eq!(session.close().await, Ok(accepted.clone()));
    assert_eq!(session.snapshot().close_result, Some(accepted.clone()));
    assert_eq!(source.closes.load(Ordering::SeqCst), 1);
    assert_eq!(session.snapshot().budget.resources, 0);
    assert_eq!(session.snapshot().budget.compressed_bytes, 0);
    assert_eq!(
        report(
            &session,
            &closing,
            BackendEvent::Closed {
                result: accepted.clone()
            }
        ),
        Err(MediaError::Closed)
    );
    assert_eq!(session.close().await, Ok(accepted));
}

#[tokio::test]
async fn dropped_close_and_read_observers_do_not_abandon_cleanup_or_its_report() {
    let mut fixture = TestSource::new(0);
    fixture.read_error = Some(MediaError::Io);
    fixture.close_error = Some(MediaError::Integrity);
    let source = Arc::new(fixture);
    let session = source.session();
    let read = session.read_at(1, 0, 4, WorkPriority::Visible).unwrap();
    source.entered.notified().await;
    let seek = session
        .command(MediaCommand::Seek { position_us: 10 })
        .unwrap();
    assert!(seek.generation > 1);
    assert!(session.close().now_or_never().is_none());
    assert!(session.snapshot().generation > seek.generation);
    drop(read);
    assert_eq!(session.snapshot().budget.in_flight, 1);
    assert_eq!(session.snapshot().close_result, None);
    assert_eq!(source.closes.load(Ordering::SeqCst), 0);
    source.gate.add_permits(1);
    let expected = MediaCloseResult {
        first_error: Some(MediaError::Io),
        cleanup_errors: vec![MediaError::Integrity],
        omitted_cleanup_errors: 0,
    };
    assert_eq!(session.close().await, Ok(expected.clone()));
    assert_eq!(session.close().await, Ok(expected.clone()));
    assert_eq!(session.snapshot().close_result, Some(expected));
    assert_eq!(session.snapshot().budget, BudgetUsage::default());
    assert_eq!(source.closes.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn normal_read_cancellation_does_not_replace_a_source_cleanup_error() {
    for close_error in [MediaError::Io, MediaError::Cancelled] {
        let mut fixture = TestSource::new(0);
        fixture.read_error = Some(MediaError::Cancelled);
        fixture.close_error = Some(close_error.clone());
        let source = Arc::new(fixture);
        let session = source.session();
        let read = session.read_at(1, 0, 4, WorkPriority::Visible).unwrap();
        source.entered.notified().await;
        assert!(session.close().now_or_never().is_none());
        assert_eq!(session.snapshot().error, None);
        source.gate.add_permits(1);
        assert!(matches!(read.wait().await, Err(MediaError::Cancelled)));
        assert!(source.read_cancelled.load(Ordering::SeqCst));
        let expected = MediaCloseResult {
            first_error: Some(close_error),
            ..MediaCloseResult::default()
        };
        assert_eq!(session.close().await, Ok(expected.clone()));
        assert_eq!(session.snapshot().close_result, Some(expected));
        assert_eq!(session.snapshot().budget, BudgetUsage::default());
        assert_eq!(source.closes.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn retained_lease_and_cancelled_work_drain_independently_across_reopens() {
    let source = Arc::new(TestSource::new(0));
    for cycle in 0..16 {
        let session = source.session();
        let mut resident = session
            .reserve_resource(1, ResourceKind::Decoded, 4000, WorkPriority::Visible)
            .unwrap();
        resident.finish().unwrap();
        let read = session.read_at(1, 0, 100, WorkPriority::Visible).unwrap();
        source.entered.notified().await;
        drop(read);
        assert!(session.close().now_or_never().is_none());
        let budget = session.snapshot().budget;
        assert_eq!(
            (budget.resources, budget.in_flight, budget.decoded_bytes),
            (2, 1, 4000)
        );
        drop(resident);
        assert!(session.close().now_or_never().is_none());
        assert_eq!(session.snapshot().budget.resources, 1);
        assert_eq!(source.closes.load(Ordering::SeqCst), cycle);
        source.gate.add_permits(1);
        let (a, b) = futures::join!(session.close(), session.close());
        assert_eq!(a, Ok(MediaCloseResult::default()));
        assert_eq!(a, b);
        assert_eq!(session.snapshot().budget, BudgetUsage::default());
        assert_eq!(source.closes.load(Ordering::SeqCst), cycle + 1);
    }
}
