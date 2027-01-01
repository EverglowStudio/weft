use super::*;
use tokio::{sync::Notify, time::timeout};
use weft_media::*;

#[test]
fn routing_uses_file_signatures_only() {
    assert!(matches!(
        route(b"\0\0\0\x18ftypisom"),
        Ok(PosterContainer::Mov)
    ));
    for header in [b"\0\0\0\x18ftypqt  ", b"\0\0\0\x18moovabcd"] {
        assert!(matches!(route(header), Ok(PosterContainer::Mov)));
    }
    assert!(matches!(route(b"RIFFxxxxAVI "), Ok(PosterContainer::Avi)));
    assert!(matches!(
        route(b"\x1a\x45\xdf\xa3abcdefgh"),
        Ok(PosterContainer::Matroska)
    ));
    for header in [b"RIFFxxxxWAVE", b"#EXTM3U\nfile"] {
        assert!(matches!(route(header), Err(MediaError::Unsupported)));
    }
    assert!(matches!(route(b"RIFF"), Err(MediaError::InvalidInput)));
}

#[test]
fn transport_stream_requires_five_aligned_headers() {
    let mut bytes = [0; PROBE_BYTES];
    for p in bytes.as_chunks_mut::<TS_PACKET>().0 {
        p[0] = 0x47;
        p[3] = 0x10;
    }
    assert!(matches!(route(&bytes), Ok(PosterContainer::MpegTs)));
    assert!(matches!(
        route(&bytes[..PROBE_BYTES - 1]),
        Err(MediaError::Unsupported)
    ));
    bytes[3 * TS_PACKET + 3] = 0;
    assert!(matches!(route(&bytes), Err(MediaError::Unsupported)));
    bytes[3 * TS_PACKET + 3] = 0x30;
    bytes[TS_PACKET] = 0x46;
    assert!(matches!(route(&bytes), Err(MediaError::Unsupported)));
}

#[derive(Default)]
struct HeldRead {
    header: [u8; 12],
    fail: bool,
    drain_error: Option<MediaError>,
    started: Notify,
    cancelled: Notify,
    release: Notify,
}

impl MediaSource for HeldRead {
    fn descriptor(&self) -> SourceDescriptor {
        SourceDescriptor {
            identity: SourceIdentity::Versioned {
                source_id: "held-poster".into(),
                version: "1".into(),
            },
            size: 1024 * 1024,
            representation: Representation::Original,
            channel: ReadChannel::Pinned,
        }
    }

    fn read_at(
        &self,
        offset: u64,
        len: usize,
        stop: CancellationToken,
    ) -> BoxFuture<'_, MediaResult<SourceRead>> {
        Box::pin(async move {
            if offset == 0 && len == PROBE_BYTES {
                let mut bytes = vec![0; len];
                bytes[..12].copy_from_slice(&self.header);
                return Ok(SourceRead {
                    source: self.descriptor(),
                    bytes: bytes.into(),
                });
            }
            if self.fail {
                return Err(MediaError::Io);
            }
            self.started.notify_one();
            stop.cancelled().await;
            self.cancelled.notify_one();
            self.release.notified().await;
            Err(self.drain_error.clone().unwrap_or(MediaError::Cancelled))
        })
    }

    fn close(&self) -> BoxFuture<'_, MediaResult<()>> {
        Box::pin(async { Ok(()) })
    }
}

#[tokio::test]
async fn cancelled_or_abandoned_poster_keeps_the_session_until_physical_drain() {
    timeout(Duration::from_secs(10), async {
        for header in [*b"RIFFxxxxAVI ", *b"\0\0\0\x18ftypisom"] {
            for abandon in [false, true] {
                let source = Arc::new(HeldRead {
                    header,
                    ..Default::default()
                });
                let session = MediaSession::open(source.clone()).unwrap();
                let gen_id = session.snapshot().generation;
                let stop = CancellationToken::new();
                let trigger = stop.clone();
                let media = session.clone();
                let job = tokio::spawn(async move { prepare(media, gen_id, 160, &trigger).await });
                source.started.notified().await;
                if abandon {
                    job.abort();
                } else {
                    stop.cancel();
                }
                source.cancelled.notified().await;
                assert!(session.snapshot().budget.decoded_bytes > 0);
                if !abandon {
                    assert!(!job.is_finished());
                }
                let close = session.close();
                tokio::pin!(close);
                assert!(
                    timeout(Duration::from_millis(30), &mut close)
                        .await
                        .is_err()
                );
                assert!(session.snapshot().budget.compressed_bytes > 0);
                source.release.notify_one();
                if abandon {
                    assert!(job.await.err().is_some_and(|e| e.is_cancelled()));
                } else {
                    assert!(matches!(job.await.unwrap(), Err(MediaError::Cancelled)));
                }
                assert_eq!(close.await.unwrap(), MediaCloseResult::default());
                assert_eq!(session.snapshot().budget, BudgetUsage::default());
            }
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn iso_preserves_the_first_read_error() {
    let session = MediaSession::open(Arc::new(HeldRead {
        header: *b"\0\0\0\x18ftypisom",
        fail: true,
        ..Default::default()
    }))
    .unwrap();
    let result = prepare(
        session.clone(),
        session.snapshot().generation,
        160,
        &CancellationToken::new(),
    )
    .await;
    assert_eq!(result.err(), Some(MediaError::Io));
    assert_eq!(session.snapshot().budget, BudgetUsage::default());
    assert_eq!(
        session.close().await.unwrap().first_error,
        Some(MediaError::Io)
    );
}

#[tokio::test]
async fn poster_preserves_source_changed_after_close() {
    check_interrupted_read(Interrupt::Close, Some(MediaError::SourceChanged)).await;
}

#[tokio::test]
async fn poster_preserves_io_after_close() {
    check_interrupted_read(Interrupt::Close, Some(MediaError::Io)).await;
}

#[tokio::test]
async fn poster_preserves_io_during_explicit_cancellation() {
    check_interrupted_read(Interrupt::Cancel, Some(MediaError::Io)).await;
}

#[tokio::test]
async fn poster_deadline_interrupts_but_waits_for_physical_drain() {
    check_interrupted_read(Interrupt::Deadline, None).await;
}

enum Interrupt {
    Close,
    Cancel,
    Deadline,
}

async fn check_interrupted_read(interrupt: Interrupt, error: Option<MediaError>) {
    let source = Arc::new(HeldRead {
        header: *b"\0\0\0\x18ftypisom",
        drain_error: error.clone(),
        ..Default::default()
    });
    let session = MediaSession::open(source.clone()).unwrap();
    let media = session.clone();
    let generation = session.snapshot().generation;
    let stop = CancellationToken::new();
    let trigger = stop.clone();
    let started = tokio::time::Instant::now();
    let mut job = tokio::spawn(async move { prepare(media, generation, 160, &trigger).await });
    source.started.notified().await;
    match interrupt {
        Interrupt::Close => {
            session.command(MediaCommand::Close).unwrap();
        }
        Interrupt::Cancel => stop.cancel(),
        Interrupt::Deadline => {}
    }
    let interrupted = timeout(Duration::from_secs(10), source.cancelled.notified()).await;
    let elapsed = started.elapsed();
    let pending = timeout(Duration::from_millis(30), &mut job).await.is_err();
    let draining = session.snapshot();
    source.release.notify_one();

    interrupted.unwrap();
    if matches!(interrupt, Interrupt::Deadline) {
        assert!(elapsed >= Duration::from_secs(8));
    }
    assert!(pending);
    assert_eq!(draining.error, None);
    assert!(draining.budget.decoded_bytes > 0 && draining.budget.compressed_bytes > 0);
    let result = job.await.unwrap();
    assert_eq!(session.close().await.unwrap().first_error, error);
    assert_eq!(session.snapshot().budget, BudgetUsage::default());
    assert_eq!(result.err(), Some(error.unwrap_or(MediaError::Backend)));
}

struct Synthetic {
    data: Vec<u8>,
    furthest: AtomicUsize,
    reads: AtomicUsize,
}

impl Synthetic {
    fn new(data: Vec<u8>) -> Arc<Self> {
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
            ..HeldRead::default().descriptor()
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

#[tokio::test]
async fn controlled_reads_share_the_limit_with_the_probe() {
    use crate::erika::source::{ByteRange, source_from_uri};
    let session = MediaSession::open(Synthetic::new(vec![0; READ_BLOCK_BYTES])).unwrap();
    let failure = Arc::new(OnceLock::new());
    let input = registration(
        session.clone(),
        session.snapshot().generation,
        failure.clone(),
    );
    tokio::task::spawn_blocking(move || {
        let mut source = source_from_uri(input.uri()).unwrap();
        let mut remaining = READ_LIMIT - PROBE_BYTES;
        while remaining > 0 {
            let len = READ_BLOCK_BYTES.min(remaining);
            let range = ByteRange {
                start: 0,
                length: Some(len as u64),
            };
            assert_eq!(source.read_range(range).unwrap().len(), len);
            remaining -= len;
        }
        assert!(
            source
                .read_range(ByteRange {
                    start: 0,
                    length: Some(1)
                })
                .is_err()
        );
    })
    .await
    .unwrap();
    assert_eq!(failure.get(), Some(&MediaError::Unsupported));
    assert_eq!(session.close().await.unwrap(), MediaCloseResult::default());
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn synthetic_video_posters() {
    use std::{fs, process::Command};

    let root = std::env::var_os("WEFT_JOB_SCRATCH")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(std::env::temp_dir)
        .join(format!("weft-posters-{}", std::process::id()));
    fs::create_dir(&root).unwrap();
    let generate = |name: &str, args: &[&str]| {
        assert!(
            Command::new("ffmpeg")
                .current_dir(&root)
                .args(["-nostdin", "-v", "error"])
                .args(args)
                .arg(name)
                .status()
                .unwrap()
                .success(),
            "{name}"
        );
    };
    let cases: &[(&str, &[&str])] = &[
        ("plain.mp4", &["-c:v", "libx264"]),
        ("one.mp4", &["-c:v", "libx264", "-frames:v", "1"]),
        ("three.mov", &["-c:v", "libx264", "-frames:v", "3"]),
        (
            "empty.mp4",
            &[
                "-c:v",
                "libx264",
                "-output_ts_offset",
                "13",
                "-use_editlist",
                "1",
            ],
        ),
        (
            "hevc.mp4",
            &[
                "-c:v",
                "libx265",
                "-vf",
                "scale=1024:768,setsar=1",
                "-x265-params",
                "pools=none:log-level=error",
                "-tag:v",
                "hev1",
            ],
        ),
        (
            "wide.mp4",
            &["-c:v", "libx264", "-s", "8208x16", "-frames:v", "1"],
        ),
        ("sample.avi", &["-c:v", "mpeg4"]),
        ("sample.webm", &["-c:v", "libvpx-vp9"]),
    ];
    for (name, options) in cases {
        let mut args = vec![
            "-f",
            "lavfi",
            "-i",
            "color=red:s=128x72:r=12:d=1,drawbox=x=64:y=0:w=64:h=72:color=blue:t=fill",
            "-threads",
            "1",
        ];
        args.extend_from_slice(options);
        generate(name, &args);
    }
    generate(
        "long.ts",
        &[
            "-f",
            "lavfi",
            "-i",
            "color=red:s=128x72:r=30:d=160,drawbox=x=64:y=0:w=64:h=72:color=blue:t=fill",
            "-c:v",
            "libx264",
            "-threads",
            "1",
            "-preset",
            "ultrafast",
            "-g",
            "300",
            "-bf",
            "0",
            "-x264-params",
            "open-gop=0:scenecut=0",
        ],
    );
    generate(
        "rotate.mp4",
        &["-display_rotation", "90", "-i", "plain.mp4", "-c", "copy"],
    );
    generate(
        "mirror.mov",
        &["-display_hflip", "-i", "plain.mp4", "-c", "copy"],
    );
    for name in cases
        .iter()
        .map(|c| c.0)
        .chain(["rotate.mp4", "mirror.mov", "long.ts"])
    {
        let session =
            MediaSession::open(Synthetic::new(fs::read(root.join(name)).unwrap())).unwrap();
        let result = prepare(
            session.clone(),
            session.snapshot().generation,
            64,
            &CancellationToken::new(),
        )
        .await;
        if name == "wide.mp4" {
            assert_eq!(result.err(), Some(MediaError::Backend));
            assert_eq!(session.close().await.unwrap(), MediaCloseResult::default());
            continue;
        }
        let raster = result.unwrap_or_else(|error| panic!("{name}: {error}"));
        let expected = match name {
            "rotate.mp4" => (36, 64),
            "hevc.mp4" => (64, 48),
            _ => (64, 36),
        };
        assert_eq!((raster.width, raster.height), expected, "{name}");
        let mut pixels = vec![0; (raster.width * raster.height * 4) as usize];
        raster.copy_into(&mut pixels).unwrap();
        let first = &pixels[..4];
        let last = &pixels[pixels.len() - 4..];
        let reversed = matches!(name, "rotate.mp4" | "mirror.mov");
        assert_eq!(first[2] > first[0], reversed, "{name}");
        assert_eq!(last[0] > last[2], reversed, "{name}");
        drop(raster);
        assert_eq!(session.close().await.unwrap(), MediaCloseResult::default());
    }
    fs::remove_dir_all(root).unwrap();
}

#[cfg(target_os = "macos")]
async fn check_black_lead(name: &str, duration: &str, black_frames: usize, visible: bool) {
    let filter = format!(
        "color=white:s=128x72:r=10:d={duration},drawbox=color=black:t=fill:enable='lt(n,{black_frames})'"
    );
    let pixels = lead_poster(name, &filter).await;
    assert_eq!(pixels[0] > 200, visible, "{name}");
}

#[cfg(target_os = "macos")]
fn encode_lead(name: &str, filter: &str, options: &[&str]) -> Vec<u8> {
    use std::{fs, process::Command};
    let path = std::env::var_os("WEFT_JOB_SCRATCH")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(std::env::temp_dir)
        .join(format!("weft-{}-{name}", std::process::id()));
    assert!(
        Command::new("ffmpeg")
            .args([
                "-nostdin",
                "-v",
                "error",
                "-f",
                "lavfi",
                "-i",
                filter,
                "-c:v",
                "libx264",
                "-threads",
                "1",
                "-preset",
                "ultrafast",
                "-g",
                "150",
                "-sc_threshold",
                "0",
                // Keep TS frame and packet order identical for the exact
                // budget boundary. The MOV case exercises delayed output.
                "-bf",
                if name.ends_with(".ts") { "0" } else { "2" },
            ])
            .args(options)
            .arg(&path)
            .status()
            .unwrap()
            .success()
    );
    let bytes = fs::read(&path).unwrap();
    fs::remove_file(path).unwrap();
    bytes
}

#[cfg(target_os = "macos")]
async fn lead_poster(name: &str, filter: &str) -> Vec<u8> {
    let data = Synthetic::new(encode_lead(name, filter, &[]));
    lead_pixels(data).await
}

#[cfg(target_os = "macos")]
async fn lead_pixels(data: Arc<Synthetic>) -> Vec<u8> {
    let session = MediaSession::open(data).unwrap();
    let raster = prepare(
        session.clone(),
        session.snapshot().generation,
        64,
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!((raster.width, raster.height), (64, 36));
    let mut pixels = vec![0; 64 * 36 * 4];
    raster.copy_into(&mut pixels).unwrap();
    drop(raster);
    assert_eq!(session.close().await.unwrap(), MediaCloseResult::default());
    pixels
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn poster_skips_unneeded_media_boxes_after_the_movie_index() {
    let mut bytes = encode_lead(
        "many.mp4",
        "color=red:s=128x72:r=30:d=1",
        &["-movflags", "+faststart"],
    );
    assert!(bytes.len() < READ_BLOCK_BYTES);
    // All required samples are in the first mdat. Walking every subsequent
    // box would force a separate range request for each header.
    for _ in 0..8 {
        bytes.extend_from_slice(&(READ_BLOCK_BYTES as u32).to_be_bytes());
        bytes.extend_from_slice(b"mdat");
        bytes.resize(bytes.len() + READ_BLOCK_BYTES - 8, 0);
    }
    let data = Synthetic::new(bytes);
    assert!(lead_pixels(data.clone()).await[0] > 200);
    let end = data.furthest.load(Ordering::Relaxed);
    assert!(end <= READ_BLOCK_BYTES, "read through byte {end}");
    // The signature and one AVIO buffer suffice, including the index check.
    assert_eq!(data.reads.load(Ordering::Relaxed), 2);
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn poster_can_seek_to_samples_in_a_later_media_box() {
    let mut bytes = encode_lead(
        "later.mp4",
        "color=red:s=128x72:r=30:d=160,drawbox=t=fill:c=black:enable='lt(t,10)'",
        &["-moov_size", "196608"],
    );
    // Reinterpret the reserved padding as the first mdat. Sample offsets
    // still reference the second mdat, past the initial AVIO buffer.
    let movie = u32::from_be_bytes(bytes[..4].try_into().unwrap()) as usize;
    assert_eq!(&bytes[movie + 4..movie + 8], b"moov");
    let padding = movie + u32::from_be_bytes(bytes[movie..movie + 4].try_into().unwrap()) as usize;
    assert_eq!(&bytes[padding + 4..padding + 8], b"free");
    bytes[padding + 4..padding + 8].copy_from_slice(b"mdat");
    assert!(lead_pixels(Synthetic::new(bytes)).await[0] > 200);
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn fragmented_poster_uses_the_full_timeline_past_a_black_first_fragment() {
    let bytes = encode_lead(
        "fragmented.mp4",
        "color=red:s=128x72:r=30:d=160,drawbox=t=fill:c=black:enable='lt(t,10)'",
        &[
            "-movflags",
            "+frag_keyframe+empty_moov+default_base_moof",
            "-bf",
            "0",
        ],
    );
    assert!(lead_pixels(Synthetic::new(bytes)).await[0] > 200);
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn long_mp4_seeks_past_a_black_intro_longer_than_the_packet_budget() {
    check_black_lead("intro.mp4", "160", 150, true).await;
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn black_lead_yields_to_a_visible_frame_even_during_decoder_drain() {
    check_black_lead("intro.ts", "1.2", 11, true).await;
    check_black_lead("short.mov", "0.3", 2, true).await;
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn black_frames_remain_valid_at_eof_and_at_the_packet_limit() {
    check_black_lead("single.mp4", "0.1", 1, false).await;
    check_black_lead("last.ts", "10", 63, true).await;
    check_black_lead("beyond.ts", "10", 64, false).await;
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn poster_finds_visible_content_during_a_two_second_fade_in() {
    let pixels = lead_poster(
        "fade.ts",
        "color=0x505050:s=1920x1080:r=60:d=2,drawbox=w=192:h=1080:color=white:t=fill,fade=in:d=2",
    )
    .await;
    let reds = pixels.as_chunks::<4>().0.iter().map(|pixel| pixel[0]);
    let peak = reds.clone().max().unwrap();
    let lit = reds.filter(|&value| value > 21).count();
    assert!(
        peak >= 90 && lit * 100 >= 95 * 64 * 36,
        "peak={peak}, lit={lit}"
    );
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn poster_keeps_the_brightest_dark_frame_during_drain() {
    let pixels = lead_poster(
        "dim.ts",
        "color=0x202020:s=128x72:r=10:d=1,fade=in:d=0.4,fade=out:st=0.5:d=0.4",
    )
    .await;
    assert!((28..=36).contains(&pixels[0]), "red={}", pixels[0]);
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn poster_keeps_the_first_picture_without_a_sampleable_plane() {
    let pixels = lead_poster(
        "no-plane.ts",
        "color=white:s=128x72:r=10:d=1,format=yuv444p,fade=in:d=0.5",
    )
    .await;
    assert!(pixels[0] < 5, "red={}", pixels[0]);
}
