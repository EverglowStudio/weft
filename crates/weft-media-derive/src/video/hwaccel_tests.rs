use super::*;
use crate::{ToolFingerprint, ToolIdentity, VideoHwAccelBackend};
use std::{
    fs::OpenOptions,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    time::Duration,
};

fn arg_value<'a>(args: &'a [String], flag: &str) -> Option<&'a str> {
    args.windows(2)
        .find(|pair| pair[0] == flag)
        .map(|pair| pair[1].as_str())
}

fn flag_index(args: &[String], flag: &str) -> Option<usize> {
    args.iter().position(|item| item == flag)
}

#[test]
fn transcode_args_match_each_backend_contract_for_h264_and_hevc() {
    let audio = AudioProxy {
        stream: 1,
        bitrate_kbps: 128,
    };

    // 1. Software baseline (VideoHwAccel::None)
    let sw_h264 = build_transcode_args(
        &VideoHwAccel::None,
        VideoCodec::H264,
        0,
        Some((&audio, 48_000)),
        1280,
        23,
        Preset::Medium,
    )
    .unwrap();
    assert!(!sw_h264.iter().any(|arg| arg == "-hwaccel"));
    assert_eq!(arg_value(&sw_h264, "-hwaccel_output_format"), None);
    assert_eq!(arg_value(&sw_h264, "-c:v"), Some("libx264"));
    assert_eq!(arg_value(&sw_h264, "-preset"), Some("medium"));
    assert_eq!(arg_value(&sw_h264, "-crf"), Some("23"));
    assert_eq!(arg_value(&sw_h264, "-pix_fmt"), Some("yuv420p"));
    assert_eq!(arg_value(&sw_h264, "-bf"), Some("0"));
    assert_eq!(arg_value(&sw_h264, "-c:a"), Some("aac"));
    assert_eq!(arg_value(&sw_h264, "-tag:v"), None);
    assert!(!arg_value(&sw_h264, "-vf").unwrap().contains("hwdownload"));

    let sw_hevc = build_transcode_args(
        &VideoHwAccel::None,
        VideoCodec::Hevc,
        0,
        None,
        1280,
        23,
        Preset::Veryfast,
    )
    .unwrap();
    assert_eq!(arg_value(&sw_hevc, "-c:v"), Some("libx265"));
    assert_eq!(arg_value(&sw_hevc, "-tag:v"), Some("hvc1"));
    assert_eq!(arg_value(&sw_hevc, "-preset"), Some("veryfast"));

    // 2. macOS Apple VideoToolbox
    let vt_h264 = build_transcode_args(
        &VideoHwAccel::VideoToolbox,
        VideoCodec::H264,
        0,
        Some((&audio, 48_000)),
        1280,
        23,
        Preset::Veryfast,
    )
    .unwrap();
    let input_pos = flag_index(&vt_h264, "-i").unwrap();
    assert!(flag_index(&vt_h264, "-hwaccel").unwrap() < input_pos);
    assert!(flag_index(&vt_h264, "-hwaccel_output_format").unwrap() < input_pos);
    assert_eq!(arg_value(&vt_h264, "-hwaccel"), Some("videotoolbox"));
    assert_eq!(
        arg_value(&vt_h264, "-hwaccel_output_format"),
        Some("videotoolbox_vld")
    );
    assert_eq!(arg_value(&vt_h264, "-c:v"), Some("h264_videotoolbox"));
    assert_eq!(arg_value(&vt_h264, "-allow_sw"), Some("0"));
    assert_eq!(arg_value(&vt_h264, "-prio_speed"), Some("1"));
    assert_eq!(arg_value(&vt_h264, "-q:v"), Some("65"));
    assert_eq!(arg_value(&vt_h264, "-pix_fmt"), Some("yuv420p"));
    assert_eq!(arg_value(&vt_h264, "-bf"), Some("0"));
    assert_eq!(arg_value(&vt_h264, "-crf"), None);
    assert_eq!(arg_value(&vt_h264, "-preset"), None);
    assert!(
        arg_value(&vt_h264, "-vf")
            .unwrap()
            .starts_with("hwdownload,format=nv12,scale=")
    );

    let vt_hevc = build_transcode_args(
        &VideoHwAccel::VideoToolbox,
        VideoCodec::Hevc,
        0,
        None,
        1920,
        18,
        Preset::Medium,
    )
    .unwrap();
    assert_eq!(arg_value(&vt_hevc, "-c:v"), Some("hevc_videotoolbox"));
    assert_eq!(arg_value(&vt_hevc, "-allow_sw"), Some("0"));
    assert_eq!(arg_value(&vt_hevc, "-prio_speed"), Some("0"));
    assert_eq!(arg_value(&vt_hevc, "-tag:v"), Some("hvc1"));
    assert_eq!(arg_value(&vt_hevc, "-q:v"), Some("75"));

    // 3. Linux VA-API (Intel 13th Gen i3-1315U Raptor Lake)
    let vaapi = VideoHwAccel::Vaapi {
        device: PathBuf::from("/dev/dri/renderD128"),
    };
    let vaapi_h264 =
        build_transcode_args(&vaapi, VideoCodec::H264, 0, None, 1280, 24, Preset::Medium).unwrap();
    let input_pos = flag_index(&vaapi_h264, "-i").unwrap();
    assert!(flag_index(&vaapi_h264, "-hwaccel").unwrap() < input_pos);
    assert!(flag_index(&vaapi_h264, "-hwaccel_output_format").unwrap() < input_pos);
    assert!(flag_index(&vaapi_h264, "-vaapi_device").unwrap() < input_pos);
    assert_eq!(arg_value(&vaapi_h264, "-hwaccel"), Some("vaapi"));
    assert_eq!(
        arg_value(&vaapi_h264, "-hwaccel_output_format"),
        Some("vaapi")
    );
    assert_eq!(
        arg_value(&vaapi_h264, "-vaapi_device"),
        Some("/dev/dri/renderD128")
    );
    assert_eq!(arg_value(&vaapi_h264, "-c:v"), Some("h264_vaapi"));
    assert_eq!(arg_value(&vaapi_h264, "-qp"), Some("24"));
    assert_eq!(arg_value(&vaapi_h264, "-bf"), Some("0"));
    assert_eq!(arg_value(&vaapi_h264, "-pix_fmt"), None);
    assert_eq!(arg_value(&vaapi_h264, "-crf"), None);
    let vf = arg_value(&vaapi_h264, "-vf").unwrap();
    assert!(
        vf.starts_with("hwdownload,format=nv12,scale=") && vf.ends_with(",format=nv12,hwupload"),
        "VA-API filter chain must download vaapi surface, scale, and re-upload nv12: {vf}"
    );

    let vaapi_hevc = build_transcode_args(
        &vaapi,
        VideoCodec::Hevc,
        0,
        None,
        1280,
        28,
        Preset::Veryfast,
    )
    .unwrap();
    assert_eq!(arg_value(&vaapi_hevc, "-c:v"), Some("hevc_vaapi"));
    assert_eq!(arg_value(&vaapi_hevc, "-tag:v"), Some("hvc1"));
    assert_eq!(arg_value(&vaapi_hevc, "-qp"), Some("28"));
    let vaapi_hevc_vf = arg_value(&vaapi_hevc, "-vf").unwrap();
    assert!(
        vaapi_hevc_vf.starts_with("hwdownload,format=nv12,scale=")
            && vaapi_hevc_vf.ends_with(",format=nv12,hwupload"),
        "{vaapi_hevc_vf}"
    );

    // 4. Linux Intel QSV (oneVPL)
    let qsv = VideoHwAccel::Qsv {
        device: PathBuf::from("/dev/dri/renderD128"),
    };
    let qsv_h264 =
        build_transcode_args(&qsv, VideoCodec::H264, 0, None, 1280, 23, Preset::Veryfast).unwrap();
    let input_pos = flag_index(&qsv_h264, "-i").unwrap();
    assert!(flag_index(&qsv_h264, "-hwaccel").unwrap() < input_pos);
    assert!(flag_index(&qsv_h264, "-hwaccel_output_format").unwrap() < input_pos);
    assert!(flag_index(&qsv_h264, "-qsv_device").unwrap() < input_pos);
    assert_eq!(arg_value(&qsv_h264, "-hwaccel"), Some("qsv"));
    assert_eq!(arg_value(&qsv_h264, "-hwaccel_output_format"), Some("qsv"));
    assert_eq!(
        arg_value(&qsv_h264, "-qsv_device"),
        Some("/dev/dri/renderD128")
    );
    assert_eq!(arg_value(&qsv_h264, "-c:v"), Some("h264_qsv"));
    assert_eq!(arg_value(&qsv_h264, "-preset"), Some("veryfast"));
    assert_eq!(arg_value(&qsv_h264, "-global_quality"), Some("23"));
    assert_eq!(arg_value(&qsv_h264, "-pix_fmt"), None);
    assert_eq!(arg_value(&qsv_h264, "-bf"), Some("0"));
    let qsv_vf = arg_value(&qsv_h264, "-vf").unwrap();
    assert!(
        qsv_vf.starts_with("hwdownload,format=nv12,scale=")
            && qsv_vf.ends_with(",format=nv12,hwupload=extra_hw_frames=64,format=qsv"),
        "QSV filter chain must hwdownload before scale and hwupload back to qsv: {qsv_vf}"
    );

    let qsv_hevc =
        build_transcode_args(&qsv, VideoCodec::Hevc, 0, None, 1280, 26, Preset::Medium).unwrap();
    assert_eq!(arg_value(&qsv_hevc, "-c:v"), Some("hevc_qsv"));
    assert_eq!(arg_value(&qsv_hevc, "-tag:v"), Some("hvc1"));
    assert_eq!(arg_value(&qsv_hevc, "-preset"), Some("medium"));
    assert_eq!(arg_value(&qsv_hevc, "-global_quality"), Some("26"));
    let qsv_hevc_vf = arg_value(&qsv_hevc, "-vf").unwrap();
    assert!(
        qsv_hevc_vf.starts_with("hwdownload,format=nv12,scale=")
            && qsv_hevc_vf.ends_with(",format=nv12,hwupload=extra_hw_frames=64,format=qsv"),
        "{qsv_hevc_vf}"
    );
}

#[test]
fn frame_derivation_downloads_hw_surfaces_for_png_without_hw_video_encoder() {
    for (hwaccel, expected_hwaccel, expected_out_fmt, expected_dev_flag) in [
        (VideoHwAccel::None, None, None, None),
        (
            VideoHwAccel::VideoToolbox,
            Some("videotoolbox"),
            Some("videotoolbox_vld"),
            None,
        ),
        (
            VideoHwAccel::Vaapi {
                device: PathBuf::from("/dev/dri/renderD128"),
            },
            Some("vaapi"),
            Some("vaapi"),
            Some(("-vaapi_device", "/dev/dri/renderD128")),
        ),
        (
            VideoHwAccel::Qsv {
                device: PathBuf::from("/dev/dri/renderD128"),
            },
            Some("qsv"),
            Some("qsv"),
            Some(("-qsv_device", "/dev/dri/renderD128")),
        ),
    ] {
        let args = build_frame_derivation_args(&hwaccel, 0, 1024).unwrap();
        assert_eq!(arg_value(&args, "-hwaccel"), expected_hwaccel);
        assert_eq!(arg_value(&args, "-hwaccel_output_format"), expected_out_fmt);
        if let Some((flag, dev)) = expected_dev_flag {
            assert_eq!(arg_value(&args, flag), Some(dev));
            assert!(flag_index(&args, flag).unwrap() < flag_index(&args, "-i").unwrap());
        }
        let vf = arg_value(&args, "-vf").unwrap();
        if hwaccel.is_none() {
            assert!(vf.starts_with("scale="), "{vf}");
            assert!(!vf.contains("hwdownload"), "{vf}");
        } else {
            assert!(
                vf.starts_with("hwdownload,format=nv12,scale="),
                "hardware PNG derivation must download surface before software scale: {vf}"
            );
        }
        assert!(!vf.contains("hwupload"), "{vf}");
        assert_eq!(arg_value(&args, "-frames:v"), Some("1"));
        assert_eq!(arg_value(&args, "-update"), Some("1"));
        assert_eq!(arg_value(&args, "-c:v"), Some("png"));
        assert_eq!(arg_value(&args, "-f"), Some("image2"));
    }
}

#[test]
fn lossless_remux_never_emits_hardware_acceleration_flags() {
    let source: Probe = serde_json::from_value(serde_json::json!({
        "streams": [
            {"index": 0, "codec_name": "h264", "codec_type": "video", "time_base": "1/90000", "width": 1920, "height": 1080},
            {"index": 1, "codec_name": "aac", "codec_type": "audio", "time_base": "1/48000", "sample_rate": "48000", "channels": 2}
        ]
    }))
    .unwrap();
    for container in [Container::Mp4, Container::Matroska] {
        let args = remux_args(&source, container, &[0, 1]).unwrap();
        assert_eq!(arg_value(&args, "-c"), Some("copy"));
        assert!(!args.iter().any(|arg| {
            arg == "-hwaccel"
                || arg == "-hwaccel_output_format"
                || arg == "-vaapi_device"
                || arg == "-qsv_device"
                || arg.contains("videotoolbox")
                || arg.contains("vaapi")
                || arg.contains("qsv")
        }));
    }
}

fn write_script(path: &Path, body: &str) {
    std::fs::write(path, format!("#!/bin/sh\n{body}\n")).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
}

fn dummy_request(operation: Operation) -> DerivationRequest {
    let fp = ToolFingerprint {
        version: "ffmpeg version 8.0".into(),
        executable_blake3: "a".repeat(64),
        version_output_blake3: "b".repeat(64),
    };
    DerivationRequest {
        recipe_version: crate::RECIPE_VERSION,
        source: crate::CasSource {
            hash: "c".repeat(64),
            size: 128,
            version: "c".repeat(64),
        },
        operation,
        tools: ToolIdentity::Ffmpeg {
            ffmpeg: fp.clone(),
            ffprobe: fp,
        },
    }
}

#[test]
fn generate_fails_closed_on_missing_device_unsupported_decode_mismatch_and_runtime_error() {
    let dir = tempfile::tempdir().unwrap();
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.path().join("worker.lock"))
        .unwrap();
    lock.try_lock().unwrap();

    let work = dir.path().join("work");
    std::fs::create_dir(&work).unwrap();
    std::fs::write(work.join("input"), b"stub").unwrap();

    let h264_probe = r#"{"streams":[{"index":0,"codec_name":"h264","codec_type":"video","time_base":"1/30","width":1280,"height":720,"pix_fmt":"yuv420p"}],"packets":[{"stream_index":0,"pts":0,"dts":0,"duration":1,"data_hash":"00"}]}"#;
    let ffv1_probe = r#"{"streams":[{"index":0,"codec_name":"ffv1","codec_type":"video","time_base":"1/30","width":1280,"height":720,"pix_fmt":"yuv420p"}],"packets":[{"stream_index":0,"pts":0,"dts":0,"duration":1,"data_hash":"00"}]}"#;
    let ffprobe_h264 = dir.path().join("ffprobe-h264");
    let ffprobe_ffv1 = dir.path().join("ffprobe-ffv1");
    write_script(&ffprobe_h264, &format!("printf '%s\\n' '{h264_probe}'"));
    write_script(&ffprobe_ffv1, &format!("printf '%s\\n' '{ffv1_probe}'"));

    #[cfg(target_os = "macos")]
    let host_backend = VideoHwAccel::VideoToolbox;
    #[cfg(target_os = "linux")]
    let host_backend = VideoHwAccel::Vaapi {
        device: PathBuf::from("/dev/null"),
    };
    let expected_backend = host_backend.backend_name();
    let hw_name = host_backend.ffmpeg_hwaccel_name().unwrap();
    let expected_encoder = host_backend.encoder_for(VideoCodec::H264);

    let invocations = dir.path().join("ffmpeg.calls");
    let ffmpeg_fail = dir.path().join("ffmpeg-fail");
    write_script(
        &ffmpeg_fail,
        &format!(
            r#"case "$*" in
              *-hwaccels*) printf 'Hardware acceleration methods:\n{hw_name}\n' ;;
              *-encoders*) printf 'Encoders:\n ------\n V....D {expected_encoder} H.264\n' ;;
              *) printf '%s\n' "$*" >> '{}'; exit 17 ;;
            esac"#,
            invocations.display()
        ),
    );
    let stop = Stop::standalone(Duration::from_secs(30));

    // 1. Missing /dev/dri device fails BEFORE spawning ffmpeg transcode (0 transcode invocations).
    let missing_dev_tools = ToolPaths {
        ffmpeg: Some(ffmpeg_fail.clone()),
        ffprobe: Some(ffprobe_h264.clone()),
        video_hwaccel: VideoHwAccel::Vaapi {
            device: PathBuf::from("/dev/dri/nonexistent-renderD128"),
        },
        ..Default::default()
    };
    let vaapi_req = dummy_request(Operation::H264Proxy {
        video_stream: 0,
        audio: None,
        max_edge: 640,
        crf: 23,
        preset: Preset::Veryfast,
        hwaccel: VideoHwAccelBackend::Vaapi,
    });
    let err = generate(&missing_dev_tools, &lock, &work, &vaapi_req, &stop, false)
        .err()
        .expect("missing DRI render device must fail");
    assert!(
        matches!(
            err,
            Error::HardwareAccel {
                backend: "vaapi",
                reason: "hardware device node not found",
                code: None
            }
        ),
        "expected structured missing device error, got {err:?}"
    );
    assert!(
        !invocations.exists(),
        "ffmpeg transcode must not be spawned when hardware device node is missing"
    );

    // 2. Request backend mismatch against worker backend fails closed without spawning ffmpeg.
    let sw_only_tools = ToolPaths {
        ffmpeg: Some(ffmpeg_fail.clone()),
        ffprobe: Some(ffprobe_h264.clone()),
        video_hwaccel: VideoHwAccel::None,
        ..Default::default()
    };
    let mismatch_req = dummy_request(Operation::H264Proxy {
        video_stream: 0,
        audio: None,
        max_edge: 640,
        crf: 23,
        preset: Preset::Veryfast,
        hwaccel: host_backend.backend(),
    });
    let err = generate(&sw_only_tools, &lock, &work, &mismatch_req, &stop, false)
        .err()
        .expect("backend mismatch must fail closed");
    assert!(
        matches!(
            err,
            Error::HardwareAccel {
                backend,
                reason: "worker hardware backend does not match requested backend",
                code: None
            } if backend == expected_backend
        ),
        "expected backend mismatch error, got {err:?}"
    );
    assert!(!invocations.exists());

    // 3. Unsupported decode codec (FFV1) fails closed BEFORE spawning ffmpeg transcode.
    let ffv1_tools = ToolPaths {
        ffmpeg: Some(ffmpeg_fail.clone()),
        ffprobe: Some(ffprobe_ffv1),
        video_hwaccel: host_backend.clone(),
        ..Default::default()
    };
    let err = generate(&ffv1_tools, &lock, &work, &mismatch_req, &stop, false)
        .err()
        .expect("FFV1 input must fail closed on hardware decoder");
    assert!(
        matches!(
            err,
            Error::HardwareAccel {
                backend,
                reason: "input video codec or pixel format unsupported by hardware decoder",
                code: None
            } if backend == expected_backend
        ),
        "expected unsupported decode error, got {err:?}"
    );
    assert!(!invocations.exists());

    // 4. Runtime hardware transcode failure returns Error::HardwareAccel and invokes
    //    ffmpeg transcode strictly once (zero silent software fallback).
    let hw_tools = ToolPaths {
        ffmpeg: Some(ffmpeg_fail),
        ffprobe: Some(ffprobe_h264.clone()),
        video_hwaccel: host_backend,
        ..Default::default()
    };
    let err = generate(&hw_tools, &lock, &work, &mismatch_req, &stop, false)
        .err()
        .expect("hardware transcode failure must return structured error");
    assert!(
        matches!(
            err,
            Error::HardwareAccel {
                backend,
                reason: "hardware-accelerated ffmpeg execution failed",
                code: Some(17)
            } if backend == expected_backend
        ),
        "expected structured hardware execution error, got {err:?}"
    );
    let logged = std::fs::read_to_string(&invocations).unwrap();
    let lines: Vec<_> = logged.lines().collect();
    assert_eq!(
        lines.len(),
        1,
        "must invoke ffmpeg transcode exactly once with zero silent software fallback: {lines:?}"
    );
    assert!(lines[0].contains(expected_encoder), "logged: {}", lines[0]);
    assert!(
        !lines[0].contains("libx264"),
        "software encoder must never be invoked: {}",
        lines[0]
    );

    // 5. Lossless remux succeeds even when video_hwaccel points to a missing /dev/dri node
    //    and passes NO hwaccel flags.
    let remux_calls = dir.path().join("remux.calls");
    let ffmpeg_ok = dir.path().join("ffmpeg-ok");
    write_script(
        &ffmpeg_ok,
        &format!(
            "printf '%s\\n' \"$*\" >> '{}'\nprintf 'out_time_us=0\\nprogress=end\\n'\n",
            remux_calls.display()
        ),
    );
    let remux_tools_missing_dev = ToolPaths {
        ffmpeg: Some(ffmpeg_ok),
        ffprobe: Some(ffprobe_h264),
        video_hwaccel: VideoHwAccel::Vaapi {
            device: PathBuf::from("/dev/dri/nonexistent-renderD128"),
        },
        ..Default::default()
    };
    let remux_req = dummy_request(Operation::Remux {
        container: Container::Mp4,
        streams: vec![0],
    });
    generate(
        &remux_tools_missing_dev,
        &lock,
        &work,
        &remux_req,
        &stop,
        false,
    )
    .unwrap();
    let remux_logged = std::fs::read_to_string(&remux_calls).unwrap();
    assert!(remux_logged.contains("-c copy"), "{remux_logged}");
    assert!(!remux_logged.contains("-hwaccel"), "{remux_logged}");
    assert!(!remux_logged.contains("videotoolbox"), "{remux_logged}");
    assert!(!remux_logged.contains("vaapi"), "{remux_logged}");
    assert!(!remux_logged.contains("qsv"), "{remux_logged}");
}
