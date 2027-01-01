use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

pub(crate) struct Synthetic {
    data: Vec<u8>,
    pub(crate) furthest: AtomicUsize,
    pub(crate) reads: AtomicUsize,
}

impl Synthetic {
    pub(crate) fn new(data: Vec<u8>) -> Arc<Self> {
        Arc::new(Self {
            data,
            furthest: AtomicUsize::new(0),
            reads: AtomicUsize::new(0),
        })
    }
}

impl MediaSource for Synthetic {
    fn descriptor(&self) -> SourceDescriptor {
        SourceDescriptor {
            size: self.data.len() as u64,
            identity: SourceIdentity::Versioned {
                source_id: "synthetic".into(),
                version: "1".into(),
            },
            representation: Representation::Original,
            channel: ReadChannel::Pinned,
        }
    }

    fn read_at(
        &self,
        offset: u64,
        len: usize,
        _: CancellationToken,
    ) -> BoxFuture<'_, MediaResult<SourceRead>> {
        Box::pin(async move {
            let start = offset as usize;
            self.reads.fetch_add(1, Ordering::Relaxed);
            self.furthest.fetch_max(start + len, Ordering::Relaxed);
            Ok(SourceRead {
                source: self.descriptor(),
                bytes: self.data[start..start + len].to_vec().into(),
            })
        })
    }

    fn close(&self) -> BoxFuture<'_, MediaResult<()>> {
        Box::pin(async { Ok(()) })
    }
}

#[cfg(target_os = "macos")]
mod mov {
    use super::*;

    fn movie(name: &str, options: &[&str]) -> Vec<u8> {
        let path = std::env::var_os("WEFT_JOB_SCRATCH")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(std::env::temp_dir)
            .join(format!("weft-playback-{}-{name}", std::process::id()));
        let picture = concat!(
            "testsrc2=s=480x270:r=24:d=20,",
            "drawbox=w=240:h=270:c=black:t=fill:enable='lt(t,10)',",
            "drawbox=w=240:h=270:c=white:t=fill:enable='gte(t,10)'",
        );
        let status = std::process::Command::new("ffmpeg")
            .args(["-nostdin", "-v", "error", "-f", "lavfi", "-i", picture])
            .args([
                "-f",
                "lavfi",
                "-i",
                "sine=d=20",
                "-map",
                "0:v",
                "-map",
                "1:a",
                "-map",
                "1:a",
            ])
            .args([
                "-c:v",
                "libx264",
                "-threads",
                "1",
                "-preset",
                "ultrafast",
                "-g",
                "24",
                "-bf",
                "0",
                "-c:a",
                "aac",
            ])
            .args(options)
            .arg(&path)
            .status()
            .unwrap();
        assert!(status.success());
        let data = std::fs::read(&path).unwrap();
        std::fs::remove_file(path).unwrap();
        data
    }

    // Split the fixture's sole mdat at interleaved chunk boundaries. Shift
    // every track's stco entries by the inserted headers, keeping samples intact.
    fn split_media(mut bytes: Vec<u8>, large_index: bool) -> Vec<u8> {
        let word = |s: &[u8]| u32::from_be_bytes(s[..4].try_into().unwrap()) as usize;
        let mut mdat = 0;
        while &bytes[mdat + 4..mdat + 8] != b"mdat" {
            mdat += word(&bytes[mdat..]);
        }
        assert_eq!(mdat + word(&bytes[mdat..]), bytes.len());
        let tables: Vec<_> = bytes[..mdat]
            .windows(4)
            .enumerate()
            .filter_map(|(i, tag)| (tag == b"stco").then_some(i + 8))
            .collect();
        assert_eq!(tables.len(), 3);
        let mut starts = vec![mdat + 8];
        let video = tables[0];
        for i in 1..=word(&bytes[video..]) {
            let offset = word(&bytes[video + i * 4..]);
            if offset - starts.last().unwrap() >= 160 * 1024 {
                starts.push(offset);
            }
        }
        assert!(starts.len() >= 16, "only {} boxes", starts.len());
        // For a long movie, put the final child header across the 256 KiB
        // source boundary and the end of moov well past the first AVIO buffer.
        let movie = word(&bytes);
        assert_eq!(&bytes[movie + 4..movie + 8], b"moov");
        let end = movie + word(&bytes[movie..]);
        let padding = if large_index {
            369221 - (end - movie)
        } else {
            0
        };
        for table in tables {
            for i in 1..=word(&bytes[table..]) {
                let entry = &mut bytes[table + i * 4..][..4];
                let offset = word(entry);
                let inserted = starts[1..].partition_point(|&start| start <= offset);
                entry.copy_from_slice(&((offset + padding + inserted * 8) as u32).to_be_bytes());
            }
        }
        starts.push(bytes.len());
        let mut out = bytes[..end].to_vec();
        if large_index {
            out[movie..movie + 4].copy_from_slice(&369221u32.to_be_bytes());
            for next in [READ_BLOCK_BYTES - 3, end + padding] {
                out.extend_from_slice(&((next - out.len()) as u32).to_be_bytes());
                out.extend_from_slice(b"free");
                out.resize(next, 0);
            }
        }
        out.extend_from_slice(&bytes[end..mdat]);
        for pair in starts.windows(2) {
            out.extend_from_slice(&((pair[1] - pair[0] + 8) as u32).to_be_bytes());
            out.extend_from_slice(b"mdat");
            out.extend_from_slice(&bytes[pair[0]..pair[1]]);
        }
        out
    }

    async fn exercise(bytes: Vec<u8>) -> [(usize, usize); 3] {
        let source = Synthetic::new(bytes);
        let session = MediaSession::open(source.clone()).unwrap();
        let _requests = session.attach_backend().unwrap();
        let owner = session.clone();
        let counts = tokio::task::spawn_blocking(move || {
            let reads = || {
                (
                    source.reads.swap(0, Ordering::Relaxed),
                    source.furthest.swap(0, Ordering::Relaxed),
                )
            };
            let input = register_session(owner.clone(), owner.snapshot().generation);
            let probe = input.probe().unwrap();
            assert_eq!((probe.video.len(), probe.audio.len()), (1, 2));
            assert!(
                probe.duration.unwrap().abs_diff(Duration::from_secs(20))
                    < Duration::from_millis(100)
            );
            drop(input);
            let probe_reads = reads();
            let first = sample(&owner, owner.command(MediaCommand::Play).unwrap()).unwrap();
            let first_reads = reads();
            let position_us = 17_000_000;
            let later = sample(
                &owner,
                owner.command(MediaCommand::Seek { position_us }).unwrap(),
            )
            .unwrap();
            assert_ne!(first.generation, later.generation);
            assert!(first.pcm_frames > 0 && later.pcm_frames > 0);
            assert!(
                first.pts_us < 100_000 && later.pts_us.abs_diff(position_us) < 100_000,
                "{first:?} {later:?}"
            );
            assert!(later.luma_sum > first.luma_sum * 2);
            let seek_reads = reads();

            // The probe's alternate track must resolve on a fresh decoder.
            let input = register_session(owner.clone(), later.generation);
            let mut playback = erika::playback::PlaybackSession::open(
                &input.request(),
                PlaybackSessionConfig {
                    video_decode: VideoDecodePreference::Software,
                    ..Default::default()
                },
            )
            .unwrap();
            assert_eq!(playback.info().duration, probe.duration);
            assert_eq!(
                playback.info().selected_audio_track,
                Some(probe.audio[0].track_id)
            );
            let alternate = Some(probe.audio[1].track_id);
            playback.select_audio_track(alternate).unwrap();
            playback.seek(Duration::from_micros(position_us)).unwrap();
            assert_eq!(playback.info().selected_audio_track, alternate);
            // The asynchronous demuxer may still be filling its packet queue.
            let start = Instant::now();
            loop {
                if let Some(frame) = playback.next_audio_frame().unwrap() {
                    assert!(frame.frames > 0);
                    break;
                }
                assert!(!playback.is_eof() && start.elapsed() < Duration::from_secs(5));
                std::thread::sleep(Duration::from_millis(2));
            }
            [probe_reads, first_reads, seek_reads]
        })
        .await
        .unwrap();
        let close = session.command(MediaCommand::Close).unwrap();
        report(
            &session,
            &close,
            BackendEvent::Closed {
                result: MediaCloseResult::default(),
            },
        )
        .unwrap();
        assert_eq!(session.close().await.unwrap(), MediaCloseResult::default());
        assert_eq!(session.snapshot().budget, BudgetUsage::default());
        counts
    }

    #[tokio::test]
    async fn indexed_playback_skips_unneeded_media_boxes() {
        let movie = movie("indexed.mp4", &["-movflags", "+faststart"]);
        for large_index in [false, true] {
            let bytes = split_media(movie.clone(), large_index);
            let size = bytes.len();
            let [probe, first, later] = exercise(bytes).await;
            println!("size={size} (reads, end): probe={probe:?} first={first:?} seek={later:?}");
            // Leave room for the async packet queue. Neither open should
            // reach the final quarter, while the seek must reach later boxes.
            assert!(first.1 < size * 3 / 4);
            assert!(later.1 > size * 3 / 4);
            if large_index {
                assert!(probe.0 <= 10 && probe.1 <= 2 * READ_BLOCK_BYTES);
            } else {
                assert_eq!(probe, (1, 64 * 1024));
            }
        }
    }

    #[tokio::test]
    async fn fragmented_playback_preserves_tracks_and_late_seek() {
        exercise(movie(
            "fragmented.mp4",
            &["-movflags", "+frag_keyframe+empty_moov+default_base_moof"],
        ))
        .await;
    }

    #[tokio::test]
    async fn playback_autodetects_tail_index_and_matroska() {
        for name in ["tail.mp4", "video.mkv"] {
            exercise(movie(name, &[])).await;
        }
    }
}

#[tokio::test]
async fn registration_probe_preserves_initial_io_error() {
    let input = Registration::new(Handle::current(), 65536, |_, _, _| async {
        Err(SourceError::Io("first read".into()))
    });
    let error = tokio::task::spawn_blocking(move || input.probe().unwrap_err())
        .await
        .unwrap();
    assert!(error.to_string().contains("first read"), "{error}");
}

#[tokio::test]
async fn registration_probe_cancels_and_drains_initial_read() {
    use erika::{ffmpeg::FfmpegError, playback::PlaybackError};
    use tokio::sync::Notify;
    #[derive(Default)]
    struct Read {
        started: Notify,
        cancelled: Notify,
        release: Notify,
    }
    let read = Arc::new(Read::default());
    let worker_read = read.clone();
    let input = Arc::new(Registration::new(
        Handle::current(),
        65536,
        move |_, _, stop| {
            let read = worker_read.clone();
            async move {
                read.started.notify_one();
                stop.cancelled().await;
                read.cancelled.notify_one();
                read.release.notified().await;
                Err(SourceError::Cancelled)
            }
        },
    ));
    let worker = input.clone();
    let probe = tokio::task::spawn_blocking(move || worker.probe());
    let pending = tokio::time::timeout(Duration::from_secs(5), async {
        read.started.notified().await;
        input.cancel();
        read.cancelled.notified().await;
        !probe.is_finished()
    })
    .await;
    input.cancel();
    read.release.notify_one();
    assert!(pending.unwrap());
    assert!(matches!(
        probe.await.unwrap(),
        Err(PlaybackError::Ffmpeg(FfmpegError::SourceCancelled))
    ));
}
