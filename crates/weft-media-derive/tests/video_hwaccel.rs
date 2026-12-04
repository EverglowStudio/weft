#![cfg(unix)]

use std::path::PathBuf;
use weft_media_derive::{
    Error, ToolPaths, VideoCodec, VideoHwAccel, inspect_tools, validate_video_hwaccel,
};

#[test]
fn non_existent_dri_render_node_fails_loudly_on_hwaccel_validation_without_breaking_inspect_tools()
{
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let stub = dir.path().join("stub-tool");
    std::fs::write(&stub, "#!/bin/sh\necho 'ffmpeg version 8.0'\n").unwrap();
    std::fs::set_permissions(&stub, std::fs::Permissions::from_mode(0o700)).unwrap();

    for hwaccel in [
        VideoHwAccel::Vaapi {
            device: PathBuf::from("/dev/dri/nonexistent-renderD128"),
        },
        VideoHwAccel::Qsv {
            device: PathBuf::from("/dev/dri/nonexistent-renderD128"),
        },
    ] {
        let backend = hwaccel.backend_name();
        let tools = ToolPaths {
            ffmpeg: Some(stub.clone()),
            ffprobe: Some(stub.clone()),
            video_hwaccel: hwaccel,
            ..Default::default()
        };
        // Tool binary fingerprinting stays decoupled so lossless remux does not fail.
        assert!(inspect_tools(&tools).is_ok());

        // Hardware accelerator validation fails closed on the missing render node.
        let err = validate_video_hwaccel(&tools, VideoCodec::H264).unwrap_err();
        assert!(
            matches!(
                err,
                Error::HardwareAccel {
                    backend: actual,
                    reason: "hardware device node not found",
                    code: None
                } if actual == backend
            ),
            "expected structured missing device error for {backend}, got {err:?}"
        );
    }
}

#[cfg(target_os = "macos")]
#[path = "../../weft-ingest/tests/support/store.rs"]
mod fixture_store;

#[cfg(target_os = "macos")]
mod macos {
    use super::fixture_store;

    use std::{
        path::{Path, PathBuf},
        process::{Command, Stdio},
        sync::Arc,
        time::{Duration, Instant},
    };
    use weft_core::{files::FileStore, managed_files::ManagedFiles};
    use weft_ingest::{Config, IngestRuntime};
    use weft_media_derive::*;
    use weft_plugin_sdk::CancellationToken;
    use weft_storage::{Store, items::ItemSpaceKey};

    const WAIT: Duration = Duration::from_secs(120);
    // `weft_media_derive::start` owns one process-wide `RUNNING` permit; serialize
    // integration tests in this binary that run the full worker pipeline.
    static PIPELINE_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    fn locate_homebrew_video_tools() -> Option<(PathBuf, PathBuf)> {
        let ffmpeg = PathBuf::from("/opt/homebrew/bin/ffmpeg");
        let ffprobe = PathBuf::from("/opt/homebrew/bin/ffprobe");
        if ffmpeg.is_file() && ffprobe.is_file() {
            Some((ffmpeg, ffprobe))
        } else {
            None
        }
    }

    fn generate_synthetic_1080p_mp4(ffmpeg: &Path, output: &Path, duration_secs: u32) {
        let status = Command::new(ffmpeg)
            .args([
                "-nostdin",
                "-v",
                "error",
                "-y",
                "-f",
                "lavfi",
                "-i",
                &format!("testsrc2=size=1920x1080:rate=30:duration={duration_secs}"),
                "-f",
                "lavfi",
                "-i",
                &format!("sine=frequency=440:sample_rate=48000:duration={duration_secs}"),
                "-c:v",
                "libx264",
                "-preset",
                "veryfast",
                "-crf",
                "20",
                "-pix_fmt",
                "yuv420p",
                "-c:a",
                "aac",
                "-b:a",
                "128k",
                "-f",
                "mp4",
            ])
            .arg(output)
            .status()
            .expect("spawn ffmpeg to create synthetic video");
        assert!(status.success(), "failed to synthesize test video");
    }

    fn generate_synthetic_ffv1_mkv(ffmpeg: &Path, output: &Path) {
        let status = Command::new(ffmpeg)
            .args([
                "-nostdin",
                "-v",
                "error",
                "-y",
                "-f",
                "lavfi",
                "-i",
                "testsrc2=size=640x360:rate=15:duration=1",
                "-c:v",
                "ffv1",
                "-pix_fmt",
                "yuv420p",
                "-f",
                "matroska",
            ])
            .arg(output)
            .status()
            .expect("spawn ffmpeg to create synthetic FFV1 video");
        assert!(status.success(), "failed to synthesize FFV1 test video");
    }

    fn ffprobe_json(ffprobe: &Path, media: &Path) -> serde_json::Value {
        let output = Command::new(ffprobe)
            .args([
                "-v",
                "error",
                "-show_streams",
                "-count_packets",
                "-of",
                "json",
            ])
            .arg(media)
            .output()
            .expect("run ffprobe");
        assert!(
            output.status.success(),
            "ffprobe failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice(&output.stdout).expect("parse ffprobe JSON")
    }

    struct MeasuredProcess {
        wall: Duration,
        user_cpu: Duration,
        sys_cpu: Duration,
    }

    impl MeasuredProcess {
        fn total_cpu(&self) -> Duration {
            self.user_cpu + self.sys_cpu
        }
    }

    // Child is reaped directly via wait4(2) to collect exact per-child kernel rusage.
    #[allow(clippy::zombie_processes)]
    fn run_measured_ffmpeg(ffmpeg: &Path, workdir: &Path, args: &[String]) -> MeasuredProcess {
        let started = Instant::now();
        let child = Command::new(ffmpeg)
            .current_dir(workdir)
            .args(args)
            .env_clear()
            .env("LC_ALL", "C")
            .env("LANG", "C")
            .env("TMPDIR", workdir)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn ffmpeg");
        let pid = child.id() as nix::libc::pid_t;
        let mut stderr = child.stderr;
        let mut status: nix::libc::c_int = 0;
        let mut usage: nix::libc::rusage = unsafe { std::mem::zeroed() };
        // SAFETY: wait4 reaps the child we just spawned and populates status + rusage.
        let reaped = unsafe { nix::libc::wait4(pid, &mut status, 0, &mut usage) };
        let wall = started.elapsed();
        assert_eq!(
            reaped,
            pid,
            "wait4 failed: {}",
            std::io::Error::last_os_error()
        );
        let mut err_buf = String::new();
        if let Some(mut pipe) = stderr.take() {
            use std::io::Read;
            let _ = pipe.read_to_string(&mut err_buf);
        }
        assert!(
            nix::libc::WIFEXITED(status) && nix::libc::WEXITSTATUS(status) == 0,
            "ffmpeg exited abnormally (status={status}): {err_buf}"
        );
        let to_duration = |tv: nix::libc::timeval| {
            Duration::new(
                u64::try_from(tv.tv_sec).unwrap_or(0),
                u32::try_from(tv.tv_usec).unwrap_or(0) * 1_000,
            )
        };
        MeasuredProcess {
            wall,
            user_cpu: to_duration(usage.ru_utime),
            sys_cpu: to_duration(usage.ru_stime),
        }
    }

    struct SharedPipeline {
        root: tempfile::TempDir,
        runtime: Arc<IngestRuntime>,
        store: Arc<Store>,
        files: Arc<ManagedFiles>,
        space: ItemSpaceKey,
    }

    impl SharedPipeline {
        async fn open() -> Self {
            let root = tempfile::tempdir().unwrap();
            let cas = FileStore::open(root.path().join("cas")).unwrap();
            let files = Arc::new(ManagedFiles::new(cas));
            let store = Arc::new(
                fixture_store::open(&format!("sqlite:{}", root.path().join("jobs.db").display()))
                    .await
                    .unwrap(),
            );
            let runtime = Arc::new(
                IngestRuntime::open(
                    store.clone(),
                    files.clone(),
                    root.path().join("ingest"),
                    Config {
                        lease_ms: 1_000,
                        call_timeout: WAIT,
                        provider_capacity: Default::default(),
                        max_staging_bytes: 512 * 1024 * 1024,
                    },
                )
                .await
                .unwrap(),
            );
            let space = ItemSpaceKey {
                app_id: "media-hwaccel-contract".into(),
                workspace_id: uuid::Uuid::now_v7().to_string(),
            };
            Self {
                root,
                runtime,
                store,
                files,
                space,
            }
        }

        async fn run(
            &self,
            sample_path: &Path,
            scratch_name: &str,
            tools: ToolPaths,
            operation: Operation,
        ) -> Result<(ReadyDerivation, PathBuf)> {
            let inspect_paths = tools.clone();
            let identities = tokio::task::spawn_blocking(move || inspect_tools(&inspect_paths))
                .await
                .unwrap()?;
            let config = WorkerConfig {
                cas_root: self.root.path().join("cas"),
                scratch_root: self.root.path().join(scratch_name),
                tools,
            };
            let manifest = self.files.import_file(sample_path).await.unwrap();
            let request = DerivationRequest {
                recipe_version: RECIPE_VERSION,
                source: CasSource {
                    hash: manifest.hash,
                    size: manifest.size,
                    version: "hwaccel-test:1".into(),
                },
                tools: identities.video.clone().unwrap(),
                operation,
            };
            let submitted = request
                .submit(
                    self.store.identity().await.unwrap(),
                    self.space.clone(),
                    None,
                )
                .unwrap();
            let run = start(
                self.runtime.clone(),
                submitted,
                config,
                PathBuf::from(env!("CARGO_BIN_EXE_weft-media-derive")),
                self.files.acquire_use().await.unwrap(),
            )?;
            let outcome = tokio::time::timeout(WAIT, run.wait()).await.unwrap()?;
            let DerivationOutcome::Ready(ready) = outcome else {
                panic!("expected Ready derivation outcome, got {outcome:?}");
            };
            let ready_path = self.files.ready_path(&ready.file.hash).await.unwrap();
            Ok((*ready, ready_path))
        }

        async fn close(self, expect_runtime_error: bool) {
            assert_eq!(self.runtime.close().await.is_err(), expect_runtime_error);
            self.files.close().await.unwrap();
            drop(self.runtime);
            drop(self.files);
            Arc::try_unwrap(self.store)
                .ok()
                .expect("store owners drained")
                .close()
                .await
                .unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn real_apple_videotoolbox_end_to_end_proxy_remux_hevc_and_frame_derivation() {
        let Some((ffmpeg, ffprobe)) = locate_homebrew_video_tools() else {
            eprintln!("skipping Apple VideoToolbox test: /opt/homebrew/bin/ffmpeg not installed");
            return;
        };
        let synth_dir = tempfile::tempdir().unwrap();
        let sample = synth_dir.path().join("synthetic_1080p.mp4");
        generate_synthetic_1080p_mp4(&ffmpeg, &sample, 2);

        let sw_tools = ToolPaths {
            ffmpeg: Some(ffmpeg.clone()),
            ffprobe: Some(ffprobe.clone()),
            video_hwaccel: VideoHwAccel::None,
            ..Default::default()
        };
        let vt_tools = ToolPaths {
            ffmpeg: Some(ffmpeg.clone()),
            ffprobe: Some(ffprobe.clone()),
            video_hwaccel: VideoHwAccel::VideoToolbox,
            ..Default::default()
        };
        let missing_dri_tools = ToolPaths {
            ffmpeg: Some(ffmpeg.clone()),
            ffprobe: Some(ffprobe.clone()),
            video_hwaccel: VideoHwAccel::Vaapi {
                device: PathBuf::from("/dev/dri/nonexistent-renderD128"),
            },
            ..Default::default()
        };

        // Validate both H.264 and HEVC VideoToolbox capabilities against real Homebrew FFmpeg.
        validate_video_hwaccel(&vt_tools, VideoCodec::H264).unwrap();
        validate_video_hwaccel(&vt_tools, VideoCodec::Hevc).unwrap();

        let sw_op = Operation::H264Proxy {
            video_stream: 0,
            audio: Some(AudioProxy {
                stream: 1,
                bitrate_kbps: 128,
            }),
            max_edge: 1280,
            crf: 23,
            preset: Preset::Medium,
            hwaccel: VideoHwAccelBackend::None,
        };
        let vt_op = Operation::H264Proxy {
            video_stream: 0,
            audio: Some(AudioProxy {
                stream: 1,
                bitrate_kbps: 128,
            }),
            max_edge: 1280,
            crf: 23,
            preset: Preset::Medium,
            hwaccel: VideoHwAccelBackend::VideoToolbox,
        };

        // 1. Run BOTH software baseline and VideoToolbox proxy inside the SAME IngestRuntime
        //    to verify zero cache aliasing and distinct derivation keys/items.
        let _serial = PIPELINE_LOCK.lock().await;
        let pipeline = SharedPipeline::open().await;
        let (sw_ready, sw_out) = pipeline
            .run(&sample, "derive-sw", sw_tools, sw_op)
            .await
            .unwrap();
        let (vt_ready, vt_out) = pipeline
            .run(&sample, "derive-vt", vt_tools, vt_op)
            .await
            .unwrap();
        assert_eq!(sw_ready.job.state, weft_ingest::JobState::Completed);
        assert_eq!(vt_ready.job.state, weft_ingest::JobState::Completed);
        assert!(!sw_ready.reused);
        assert!(
            !vt_ready.reused,
            "VideoToolbox proxy must not alias software proxy in ingest cache"
        );
        assert_ne!(sw_ready.job.request.key, vt_ready.job.request.key);
        assert_ne!(sw_ready.item_id, vt_ready.item_id);
        assert_ne!(sw_ready.file.hash, vt_ready.file.hash);

        let sw_probe = ffprobe_json(&ffprobe, &sw_out);
        let vt_probe = ffprobe_json(&ffprobe, &vt_out);
        let sw_video = &sw_probe["streams"][0];
        let vt_video = &vt_probe["streams"][0];
        assert_eq!(sw_video["codec_name"], "h264");
        assert_eq!(vt_video["codec_name"], "h264");
        assert_eq!(vt_video["width"], 1280);
        assert_eq!(vt_video["height"], 720);
        assert_eq!(vt_video["pix_fmt"], "yuv420p");
        assert_eq!(vt_video["nb_read_packets"], "60");
        assert_eq!(vt_probe["streams"][1]["codec_name"], "aac");
        let vt_encoder = vt_video["tags"]["encoder"].as_str().unwrap_or("");
        assert!(
            vt_encoder.contains("h264_videotoolbox"),
            "expected h264_videotoolbox encoder tag, got {vt_encoder:?}"
        );
        let sw_encoder = sw_video["tags"]["encoder"].as_str().unwrap_or("");
        assert!(
            !sw_encoder.contains("videotoolbox"),
            "software baseline must not use videotoolbox: {sw_encoder:?}"
        );

        // 2. Lossless Operation::Remux AND render_remux succeed even when ToolPaths.video_hwaccel
        //    points to a non-existent /dev/dri render node.
        let (remux_ready, remux_out) = pipeline
            .run(
                &sample,
                "derive-remux",
                missing_dri_tools.clone(),
                Operation::Remux {
                    container: Container::Mp4,
                    streams: vec![0, 1],
                },
            )
            .await
            .unwrap();
        assert_eq!(remux_ready.job.state, weft_ingest::JobState::Completed);
        let remux_probe = ffprobe_json(&ffprobe, &remux_out);
        assert_eq!(remux_probe["streams"][0]["width"], 1920);
        assert_eq!(remux_probe["streams"][0]["height"], 1080);
        assert_eq!(remux_probe["streams"][0]["nb_read_packets"], "60");
        pipeline.close(false).await;
        drop(_serial);

        let render_dir = tempfile::tempdir().unwrap();
        std::fs::copy(&sample, render_dir.path().join("input")).unwrap();
        let bytes = std::fs::read(&sample).unwrap();
        let hash = blake3::hash(&bytes).to_hex().to_string();
        let remux_report = render_remux(
            render_dir.path(),
            CasSource {
                hash: hash.clone(),
                size: bytes.len() as u64,
                version: hash,
            },
            vec![0, 1],
            &missing_dri_tools,
            CancellationToken::new(),
        )
        .unwrap();
        assert!(remux_report.output_size > 0);
        let render_probe = ffprobe_json(&ffprobe, &render_dir.path().join("output.mp4"));
        assert_eq!(render_probe["streams"][0]["nb_read_packets"], "60");

        // 3. VideoToolbox HEVC transcode & hardware-decoded PNG frame derivation.
        let hevc_dir = tempfile::tempdir().unwrap();
        std::fs::copy(&sample, hevc_dir.path().join("input")).unwrap();
        let hevc_args = build_transcode_args(
            &VideoHwAccel::VideoToolbox,
            VideoCodec::Hevc,
            0,
            None,
            1280,
            23,
            Preset::Medium,
        )
        .unwrap();
        run_measured_ffmpeg(&ffmpeg, hevc_dir.path(), &hevc_args);
        let hevc_probe = ffprobe_json(&ffprobe, &hevc_dir.path().join("output.mp4"));
        assert_eq!(hevc_probe["streams"][0]["codec_name"], "hevc");
        assert_eq!(hevc_probe["streams"][0]["codec_tag_string"], "hvc1");
        assert_eq!(hevc_probe["streams"][0]["width"], 1280);
        assert_eq!(hevc_probe["streams"][0]["height"], 720);
        assert!(
            hevc_probe["streams"][0]["tags"]["encoder"]
                .as_str()
                .unwrap_or("")
                .contains("hevc_videotoolbox")
        );

        let frame_args = build_frame_derivation_args(&VideoHwAccel::VideoToolbox, 0, 640).unwrap();
        run_measured_ffmpeg(&ffmpeg, hevc_dir.path(), &frame_args);
        let frame_probe = ffprobe_json(&ffprobe, &hevc_dir.path().join("output.png"));
        assert_eq!(frame_probe["streams"][0]["codec_name"], "png");
        assert_eq!(frame_probe["streams"][0]["width"], 640);
        assert_eq!(frame_probe["streams"][0]["height"], 360);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn real_apple_videotoolbox_rejects_unsupported_ffv1_decode_fail_closed() {
        let Some((ffmpeg, ffprobe)) = locate_homebrew_video_tools() else {
            eprintln!(
                "skipping Apple VideoToolbox FFV1 test: /opt/homebrew/bin/ffmpeg not installed"
            );
            return;
        };
        let synth_dir = tempfile::tempdir().unwrap();
        let ffv1_mkv = synth_dir.path().join("unsupported_ffv1.mkv");
        generate_synthetic_ffv1_mkv(&ffmpeg, &ffv1_mkv);

        // 1. Full durable pipeline rejects FFV1 under VideoToolbox instead of CPU-decoding.
        let vt_tools = ToolPaths {
            ffmpeg: Some(ffmpeg.clone()),
            ffprobe: Some(ffprobe),
            video_hwaccel: VideoHwAccel::VideoToolbox,
            ..Default::default()
        };
        let _serial = PIPELINE_LOCK.lock().await;
        let pipeline = SharedPipeline::open().await;
        let result = pipeline
            .run(
                &ffv1_mkv,
                "derive-ffv1",
                vt_tools,
                Operation::H264Proxy {
                    video_stream: 0,
                    audio: None,
                    max_edge: 320,
                    crf: 23,
                    preset: Preset::Veryfast,
                    hwaccel: VideoHwAccelBackend::VideoToolbox,
                },
            )
            .await;
        let err = result.expect_err(
            "FFV1/Matroska must fail closed under VideoToolbox instead of CPU-decoding",
        );
        let primary = match &err {
            Error::Cleanup { primary, .. } => primary.as_ref(),
            other => other,
        };
        assert!(
            matches!(
                primary,
                Error::Ingest(ingest)
                    if format!("{ingest:?}")
                        .contains("configured hardware media acceleration unavailable or failed")
            ),
            "expected structured hardware acceleration rejection on FFV1, got {err:?}"
        );
        pipeline.close(true).await;
        drop(_serial);

        // 2. Direct FFmpeg invocation with build_transcode_args and build_frame_derivation_args
        //    also fails closed at FFmpeg filter negotiation (-hwaccel_output_format + hwdownload).
        let cli_dir = tempfile::tempdir().unwrap();
        std::fs::copy(&ffv1_mkv, cli_dir.path().join("input")).unwrap();
        let transcode_args = build_transcode_args(
            &VideoHwAccel::VideoToolbox,
            VideoCodec::H264,
            0,
            None,
            320,
            23,
            Preset::Veryfast,
        )
        .unwrap();
        let status = Command::new(&ffmpeg)
            .current_dir(cli_dir.path())
            .args(&transcode_args)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .unwrap();
        assert!(
            !status.success(),
            "FFmpeg VideoToolbox transcode must fail closed on FFV1 without CPU decode fallback"
        );

        let frame_args = build_frame_derivation_args(&VideoHwAccel::VideoToolbox, 0, 320).unwrap();
        let status = Command::new(&ffmpeg)
            .current_dir(cli_dir.path())
            .args(&frame_args)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .unwrap();
        assert!(
            !status.success(),
            "FFmpeg VideoToolbox frame derivation must fail closed on FFV1 without CPU decode fallback"
        );
    }

    #[test]
    fn real_apple_videotoolbox_vs_software_benchmark() {
        let Some((ffmpeg, ffprobe)) = locate_homebrew_video_tools() else {
            eprintln!(
                "skipping Apple VideoToolbox benchmark: /opt/homebrew/bin/ffmpeg not installed"
            );
            return;
        };
        let bench_dir = tempfile::tempdir().unwrap();
        let sample = bench_dir.path().join("synthetic_1080p_10s.mp4");
        generate_synthetic_1080p_mp4(&ffmpeg, &sample, 10);

        let sw_work = bench_dir.path().join("sw");
        let vt_work = bench_dir.path().join("vt");
        std::fs::create_dir(&sw_work).unwrap();
        std::fs::create_dir(&vt_work).unwrap();
        std::fs::copy(&sample, sw_work.join("input")).unwrap();
        std::fs::copy(&sample, vt_work.join("input")).unwrap();

        let audio = AudioProxy {
            stream: 1,
            bitrate_kbps: 128,
        };
        let sw_args = build_transcode_args(
            &VideoHwAccel::None,
            VideoCodec::H264,
            0,
            Some((&audio, 48_000)),
            1280,
            23,
            Preset::Medium,
        )
        .unwrap();
        let vt_args = build_transcode_args(
            &VideoHwAccel::VideoToolbox,
            VideoCodec::H264,
            0,
            Some((&audio, 48_000)),
            1280,
            23,
            Preset::Medium,
        )
        .unwrap();

        let sw = run_measured_ffmpeg(&ffmpeg, &sw_work, &sw_args);
        let vt = run_measured_ffmpeg(&ffmpeg, &vt_work, &vt_args);

        let sw_out = sw_work.join("output.mp4");
        let vt_out = vt_work.join("output.mp4");
        let sw_probe = ffprobe_json(&ffprobe, &sw_out);
        let vt_probe = ffprobe_json(&ffprobe, &vt_out);

        assert_eq!(sw_probe["streams"][0]["codec_name"], "h264");
        assert_eq!(sw_probe["streams"][0]["width"], 1280);
        assert_eq!(sw_probe["streams"][0]["height"], 720);
        assert_eq!(sw_probe["streams"][0]["pix_fmt"], "yuv420p");
        assert_eq!(sw_probe["streams"][0]["nb_read_packets"], "300");

        assert_eq!(vt_probe["streams"][0]["codec_name"], "h264");
        assert_eq!(vt_probe["streams"][0]["width"], 1280);
        assert_eq!(vt_probe["streams"][0]["height"], 720);
        assert_eq!(vt_probe["streams"][0]["pix_fmt"], "yuv420p");
        assert_eq!(vt_probe["streams"][0]["nb_read_packets"], "300");
        assert!(
            vt_probe["streams"][0]["tags"]["encoder"]
                .as_str()
                .unwrap_or("")
                .contains("h264_videotoolbox")
        );

        let sw_bytes = std::fs::metadata(&sw_out).unwrap().len();
        let vt_bytes = std::fs::metadata(&vt_out).unwrap().len();
        let cpu_reduction_pct = if sw.total_cpu().as_secs_f64() > 0.0 {
            (1.0 - vt.total_cpu().as_secs_f64() / sw.total_cpu().as_secs_f64()) * 100.0
        } else {
            0.0
        };
        println!(
            "{}",
            serde_json::json!({
                "benchmark": "apple_videotoolbox_vs_libx264_1080p_to_720p_300f",
                "software": {
                    "encoder": "libx264",
                    "wall_ms": sw.wall.as_millis(),
                    "cpu_user_ms": sw.user_cpu.as_millis(),
                    "cpu_sys_ms": sw.sys_cpu.as_millis(),
                    "cpu_total_ms": sw.total_cpu().as_millis(),
                    "output_bytes": sw_bytes,
                },
                "videotoolbox": {
                    "encoder": "h264_videotoolbox",
                    "wall_ms": vt.wall.as_millis(),
                    "cpu_user_ms": vt.user_cpu.as_millis(),
                    "cpu_sys_ms": vt.sys_cpu.as_millis(),
                    "cpu_total_ms": vt.total_cpu().as_millis(),
                    "output_bytes": vt_bytes,
                },
                "cpu_reduction_pct": (cpu_reduction_pct * 10.0).round() / 10.0,
            })
        );
        assert!(
            vt.total_cpu() < sw.total_cpu(),
            "expected VideoToolbox CPU time ({:?}) < software libx264 CPU time ({:?})",
            vt.total_cpu(),
            sw.total_cpu()
        );
    }
}
