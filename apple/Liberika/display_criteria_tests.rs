use super::*;
use std::path::PathBuf;
use weft_media::*;

#[test]
fn fractional_rate_requires_one_valid_run() {
    let mut timing = [0; 16];
    timing[7] = 1;
    timing[11] = 10;
    assert_eq!(frame_rate(24000, &timing), Err(InvalidInput));
    timing[12..].copy_from_slice(&1001u32.to_be_bytes());
    assert_eq!(frame_rate(24000, &timing), Ok(24000.0 / 1001.0));
    timing[7] = 2;
    assert_eq!(frame_rate(24000, &timing), Err(Unsupported));
}

#[test]
fn incomplete_or_unconfigured_entries_are_rejected() {
    let mut data = [0; 94];
    data[7] = 1;
    data[11] = 86;
    data[40] = 1;
    data[42] = 1;
    for kind in [b"avc1", b"hvc1", b"dvh1", b"dvhe"] {
        data[12..16].copy_from_slice(kind);
        for len in 0..=data.len() {
            let mut boxes = MAX_BOXES;
            assert!(sample_entry(&data[..len], &mut boxes).is_err());
        }
    }
}

struct Blocked(tokio::sync::Notify);
impl MediaSource for Blocked {
    fn descriptor(&self) -> SourceDescriptor {
        SourceDescriptor {
            identity: SourceIdentity::Versioned {
                source_id: "blocked".into(),
                version: "1".into(),
            },
            size: 128,
            representation: Representation::Original,
            channel: ReadChannel::Pinned,
        }
    }

    fn read_at(
        &self,
        _: u64,
        _: usize,
        stop: CancellationToken,
    ) -> BoxFuture<'_, MediaResult<SourceRead>> {
        Box::pin(async move {
            self.0.notify_one();
            stop.cancelled().await;
            Err(MediaError::Cancelled)
        })
    }

    fn close(&self) -> BoxFuture<'_, MediaResult<()>> {
        Box::pin(async { Ok(()) })
    }
}

#[tokio::test]
async fn limits_apply_before_source_io() -> MediaResult<()> {
    let session = MediaSession::open(Arc::new(Blocked(Default::default())))?;
    let span = Span { start: 0, end: 128 };
    for (bytes, boxes) in [(7, MAX_BOXES), (MAX_BYTES, 0)] {
        let mut reader = Reader {
            session: &session,
            generation: session.snapshot().generation,
            bytes,
            boxes,
        };
        let result = tokio::time::timeout(Duration::from_secs(1), reader.children(span))
            .await
            .unwrap();
        assert_eq!(result.err(), Some(Unsupported));
    }
    session.close().await?;
    Ok(())
}

#[tokio::test]
async fn cancellation_and_timeout_drain_inflight_read() {
    for cancel in [true, false] {
        let source = Arc::new(Blocked(Default::default()));
        let session = MediaSession::open(source.clone()).unwrap();
        let stop = CancellationToken::new();
        let run = probe(&session, session.snapshot().generation, &stop);
        let (result, ()) = tokio::join!(run, async {
            source.0.notified().await;
            if cancel {
                stop.cancel();
            }
        });
        assert_eq!(
            result.err(),
            Some(if cancel {
                MediaError::Cancelled
            } else {
                MediaError::Busy
            })
        );
        tokio::time::timeout(Duration::from_secs(1), session.close())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(session.snapshot().budget, Default::default());
    }
}

unsafe extern "C" {
    fn CMFormatDescriptionGetMediaSubType(description: *const c_void) -> u32;
    fn CFRelease(value: *const c_void);
}

#[tokio::test]
#[ignore = "requires WEFT_AUDIO_FIXTURES and WEFT_AV_FIXTURES"]
async fn original_mp4_descriptions_reach_core_media() -> MediaResult<()> {
    let episodes = PathBuf::from(std::env::var_os("WEFT_AUDIO_FIXTURES").unwrap());
    let av = PathBuf::from(std::env::var_os("WEFT_AV_FIXTURES").unwrap());
    for (root, name, codec, rate) in [
        (&episodes, "e1.mp4", b"avc1", 30.),
        (&episodes, "e2.mp4", b"avc1", 30.),
        (&av, "hevc-4k.mp4", b"hvc1", 24.),
        (&av, "high10.mp4", b"avc1", 24.),
        (&av, "surround-51.mp4", b"avc1", 24.),
        (&av, "tail-index.mp4", b"avc1", 24.),
    ] {
        let session = MediaSession::open(Arc::new(LocalFileSource::open(root.join(name))?))?;
        let stop = CancellationToken::new();
        let generation = session.snapshot().generation;
        let criteria = probe(&session, generation, &stop).await?;
        assert_eq!(criteria.refresh_rate(), rate);
        assert_eq!(&criteria.entry[4..8], codec);
        let retained = criteria.retained_format_description().unwrap() as *const c_void;
        session.command(MediaCommand::Seek { position_us: 1 })?;
        assert!(criteria.retained_format_description().is_none());
        assert_eq!(
            probe(&session, generation, &stop).await.err(),
            Some(MediaError::Stale)
        );
        drop(criteria);
        session.close().await?;
        assert_eq!(session.snapshot().budget, Default::default());
        // SAFETY: the successful export supplied an independent +1 reference,
        // live through the subtype query and released exactly once here.
        let subtype = unsafe {
            let subtype = CMFormatDescriptionGetMediaSubType(retained);
            CFRelease(retained);
            subtype.to_be_bytes()
        };
        assert_eq!(&subtype, codec);
        println!("{name} {} {rate} fps", String::from_utf8_lossy(codec));
    }
    for name in ["corrupt.mp4", "multi-ass.mkv"] {
        let session = MediaSession::open(Arc::new(LocalFileSource::open(av.join(name))?))?;
        assert!(
            probe(
                &session,
                session.snapshot().generation,
                &CancellationToken::new()
            )
            .await
            .is_err()
        );
        session.close().await?;
    }
    Ok(())
}
