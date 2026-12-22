// Appended to the real documents integration test only in the sampling copy.
// The response pump counts complete serialized MessagePort frames, not DTO sizes.
static ADOPTION_BYTES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
static ADOPTION_FRAMES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

#[tokio::test]
#[ignore = "release sampling only"]
async fn adoption_heartbeats() {
    use std::time::Instant;

    let expected = std::env::var("ADOPTION_SIDE").unwrap();
    let n: usize = std::env::var("ADOPTION_N").unwrap().parse().unwrap();
    let warmup: usize = std::env::var("ADOPTION_WARMUP").unwrap().parse().unwrap();
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let key = create(&owner, "aster", "document").await;
    let text = "abcdefg0".repeat(8192);
    let _ = edit(&owner, &key, "initial", &text).await;
    let bridge = Bridge::new(owner.clone(), 85);
    let client = Client::port(bridge.caller.clone());
    let session = ItemDocumentSession::open_selected(client.clone(), key.clone())
        .await
        .unwrap();
    ready(&session).await;
    two_watches(&bridge, &owner).await;
    let mut liveness = session.states();
    let mut display = session.changes();
    let initial = liveness.next().await.unwrap();
    assert_eq!(
        initial.body.as_ref().unwrap().text.as_deref(),
        Some(text.as_str())
    );
    assert_eq!(display.next().await.unwrap().body, initial.body);
    let mut sequence = initial.sequence;
    let mut samples = Vec::with_capacity(n);
    for i in 0..warmup + n {
        ADOPTION_BYTES.store(0, Ordering::Relaxed);
        ADOPTION_FRAMES.store(0, Ordering::Relaxed);
        let start = Instant::now();
        // Sample the same fixed wall-time window regardless of how many
        // liveness updates either implementation coalesced for a slow reader.
        tokio::time::sleep(Duration::from_millis(2200)).await;
        let elapsed = start.elapsed().as_nanos();
        let encoded_bytes = ADOPTION_BYTES.load(Ordering::Relaxed);
        let frames = ADOPTION_FRAMES.load(Ordering::Relaxed);
        let poll = Instant::now();
        let state = liveness
            .next()
            .now_or_never()
            .expect("missing heartbeat")
            .unwrap();
        let duplicate = display.next().now_or_never();
        let poll_ns = poll.elapsed().as_nanos();
        let projections = state.sequence.checked_sub(sequence).unwrap();
        sequence = state.sequence;
        assert!(projections > 0 && frames > 0);
        assert_eq!(state.phase, UiPhase::Ready);
        assert_eq!(state.body, initial.body);
        assert_eq!(state.metadata, initial.metadata);
        assert!(state.error.is_none());
        let duplicates = usize::from(duplicate.is_some());
        if let Some(value) = duplicate {
            let value = value.expect("display closed before session");
            assert_eq!(value.body, initial.body);
            assert_eq!(value.metadata, initial.metadata);
        }
        match expected.as_str() {
            "old" => assert_eq!(duplicates, 1),
            "new" => assert_eq!(duplicates, 0),
            _ => panic!("invalid comparison side"),
        }
        if i >= warmup {
            samples.push((
                elapsed,
                poll_ns,
                encoded_bytes,
                frames,
                projections,
                duplicates,
            ));
        }
    }
    // Suppressing liveness traffic must not suppress an actual edit or close.
    let changed = edit(&owner, &key, "after", "visible edit").await;
    tokio::time::timeout(Duration::from_secs(6), async {
        while display.next().await.unwrap().body.as_ref() != Some(&changed.snapshot) {}
    })
    .await
    .unwrap();
    session.close().await.unwrap();
    assert_eq!(display.next().await.unwrap().phase, UiPhase::Closed);
    assert!(display.next().await.is_none());
    assert_eq!(bridge.caller.active_calls(), 0);
    assert_eq!(owner.stats.watches.load(Ordering::Relaxed), 0);
    client.close().await;
    bridge.close().await;
    owner.close().await.unwrap();
    for (elapsed, poll_ns, encoded_bytes, frames, projections, duplicates) in samples {
        println!(
            "ADOPTION_SAMPLE elapsed_ns={elapsed} reader_poll_ns={poll_ns} encoded_bytes={encoded_bytes} wire_frames={frames} projections={projections} duplicate_frames={duplicates}"
        );
    }
}
