//! Central-only probe contracts, reusing the fixed corpus and native harness.
use super::support::*;
use std::{
    collections::BTreeMap,
    fs,
    io::Write,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};
use weft_media_derive::*;

fn quote(path: &Path) -> String {
    format!("'{}'", path.to_str().unwrap().replace('\'', "'\\''"))
}

struct Control {
    files: std::sync::Arc<weft_core::managed_files::ManagedFiles>,
    root: PathBuf,
    executable: PathBuf,
    config: WorkerConfig,
    tools: ToolIdentity,
}

impl Control {
    async fn new(h: &Harness) -> Self {
        let root = h._root.path().join("probe-control");
        fs::create_dir(&root).unwrap();
        let executable = root.join("worker");
        // These test-owned gates retain the actual Host Child PID through exec.
        // They never synthesize a handshake, ffprobe output or production flag.
        fs::write(
            &executable,
            format!(
                r#"#!/bin/sh
exec {python} -c '
import json,os,pathlib,sys,time
root=pathlib.Path(sys.argv[1]); real=sys.argv[2]
marker=root/"worker.json"; temporary=root/"worker.tmp"
temporary.write_text(json.dumps({{"pid":os.getpid(),"socket":os.environ["WEFT_PLUGIN_SOCKET"]}}))
temporary.replace(marker)
while (root/"startup-gate").exists(): time.sleep(0.02)
if (root/"exit23").exists(): sys.exit(23)
os.execv(real,[real])
' {root} {real}
"#,
                python = quote(&env_path("WEFT_M10_PYTHON")),
                root = quote(&root),
                real = quote(Path::new(env!("CARGO_BIN_EXE_weft-media-derive")))
            ),
        )
        .unwrap();
        fs::set_permissions(&executable, fs::Permissions::from_mode(0o700)).unwrap();
        let ffprobe = root.join("ffprobe");
        fs::write(&ffprobe, format!(r#"#!/bin/sh
exec {python} -c '
import json,os,pathlib,sys,time
root=pathlib.Path(sys.argv[1]); real=sys.argv[2]; args=sys.argv[3:]
if "-show_streams" in args:
    marker=root/"probe.json"; temporary=root/"probe.tmp"
    temporary.write_text(json.dumps({{"pid":os.getpid(),"input":str(pathlib.Path.cwd()/"input"),"args":args}}))
    temporary.replace(marker)
    while (root/"probe-gate").exists(): time.sleep(0.02)
os.execv(real,[real]+args)
' {root} {real} "$@"
"#, python=quote(&env_path("WEFT_M10_PYTHON")), root=quote(&root), real=quote(h.config.tools.ffprobe.as_ref().unwrap()))).unwrap();
        fs::set_permissions(&ffprobe, fs::Permissions::from_mode(0o700)).unwrap();
        let mut config = h.config.clone();
        config.tools.ffprobe = Some(ffprobe);
        let paths = config.tools.clone();
        let tools = tokio::task::spawn_blocking(move || inspect_tools(&paths))
            .await
            .unwrap()
            .unwrap()
            .video
            .unwrap();
        Self {
            files: h.files.clone(),
            root,
            executable,
            config,
            tools,
        }
    }

    async fn start(&self, source: &CasSource) -> Result<VideoProbeRun> {
        start_video_probe(
            source.clone(),
            self.tools.clone(),
            self.config.clone(),
            self.executable.clone(),
            self.files.acquire_use().await.unwrap(),
        )
    }

    fn hold(&self, gate: &str) {
        fs::write(self.root.join(gate), b"").unwrap();
    }

    fn release(&self, gate: &str) {
        fs::remove_file(self.root.join(gate)).unwrap();
    }

    async fn marker(&self, name: &str) -> serde_json::Value {
        tokio::time::timeout(WAIT, async {
            loop {
                if let Ok(bytes) = fs::read(self.root.join(name)) {
                    return serde_json::from_slice(&bytes).unwrap();
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("owned worker/tool was never observed")
    }

    fn assert_reaped(&self) {
        let worker: serde_json::Value =
            serde_json::from_slice(&fs::read(self.root.join("worker.json")).unwrap()).unwrap();
        assert!(
            !process_exists(worker["pid"].as_u64().unwrap()),
            "Host-owned worker still exists"
        );
        let socket = Path::new(worker["socket"].as_str().unwrap());
        assert!(
            !socket.parent().unwrap().exists(),
            "Host socket directory was not removed"
        );
        if let Ok(bytes) = fs::read(self.root.join("probe.json")) {
            let probe: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert!(
                !process_exists(probe["pid"].as_u64().unwrap()),
                "actual ffprobe child still exists"
            );
            assert!(
                !probe["args"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter_map(serde_json::Value::as_str)
                    .any(|arg| arg == "-show_packets"
                        || arg.split(':').any(|s| s.starts_with("packet=")))
            );
        }
    }
}

fn process_exists(pid: u64) -> bool {
    Command::new("kill")
        .args(["-0", &pid.to_string()])
        .output()
        .unwrap()
        .status
        .success()
}

async fn source(h: &Harness) -> CasSource {
    let manifest = h.files.import_file(sample("video-tracks")).await.unwrap();
    CasSource {
        version: manifest.hash.clone(),
        hash: manifest.hash,
        size: manifest.size,
    }
}

fn cas_snapshot(root: &Path) -> BTreeMap<PathBuf, String> {
    fn visit(root: &Path, path: &Path, result: &mut BTreeMap<PathBuf, String>) {
        for entry in fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                visit(root, &entry.path(), result);
            } else {
                assert!(entry.file_type().unwrap().is_file());
                result.insert(
                    entry.path().strip_prefix(root).unwrap().to_owned(),
                    sha256(&entry.path()),
                );
            }
        }
    }
    let mut result = BTreeMap::new();
    visit(root, root, &mut result);
    result
}

async fn assert_read_only(h: &Harness, before: &BTreeMap<PathBuf, String>) {
    assert_eq!(&cas_snapshot(&h.config.cas_root), before, "probe wrote CAS");
    assert!(
        h.runtime
            .jobs()
            .list(PLUGIN_ID, "", 1)
            .await
            .unwrap()
            .is_empty(),
        "probe submitted ingest"
    );
    if h.config.scratch_root.exists() {
        let entries: Vec<_> = fs::read_dir(&h.config.scratch_root)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(
            entries,
            [std::ffi::OsString::from("worker.lock")],
            "probe retained/generated media"
        );
        let lock = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(h.config.scratch_root.join("worker.lock"))
            .unwrap();
        lock.try_lock()
            .expect("worker/tool lock still held after completion");
    }
}

fn primary(mut error: &Error) -> &Error {
    while let Error::Cleanup { primary, .. } = error {
        error = primary;
    }
    error
}

async fn assert_shared_busy(h: &Harness, control: &Control, source: &CasSource) {
    assert!(matches!(control.start(source).await, Err(Error::Capacity)));
    let ToolIdentity::Ffmpeg { ffmpeg, ffprobe } = &control.tools else {
        unreachable!()
    };
    // Only syntactic admission is relevant here. Capacity must reject before
    // inspecting this image sentinel or trying to run its unconfigured tools.
    let image = DerivationRequest {
        recipe_version: RECIPE_VERSION,
        source: source.clone(),
        operation: Operation::Thumbnail { max_edge: 64 },
        tools: ToolIdentity::Vips {
            vips: ffmpeg.clone(),
            vipsheader: ffprobe.clone(),
        },
    };
    let submitted = h.submit(&image).await;
    assert!(matches!(
        start(
            h.runtime.clone(),
            submitted.clone(),
            control.config.clone(),
            control.executable.clone(),
            h.files.acquire_use().await.unwrap(),
        ),
        Err(Error::Capacity)
    ));
    assert!(matches!(
        start_image(
            h.runtime.clone(),
            submitted,
            control.config.clone(),
            control.executable.clone(),
            h.files.acquire_use().await.unwrap(),
        ),
        Err(Error::Capacity)
    ));
    assert!(
        h.runtime
            .jobs()
            .list(PLUGIN_ID, "", 1)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: real FFprobe/plugin host, media fixture corpus and SQLite; --test-threads=1"]
async fn real_facts_match_all_actual_streams_without_publication_or_cas_writes() {
    let h = Harness::open(false).await;
    let source = source(&h).await;
    let control = Control::new(&h).await;
    let before = cas_snapshot(&h.config.cas_root);
    let run = control.start(&source).await.unwrap();
    let info = tokio::time::timeout(WAIT, run.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(info.source, source);
    assert_eq!(info.tools, control.tools);
    assert_eq!(run.wait().await.unwrap(), info);
    assert_eq!(run.cancel_and_wait().await.unwrap(), info);
    let oracle = Command::new(env_path("WEFT_M10_FFPROBE"))
        .args(["-v", "error", "-show_streams", "-of", "json"])
        .arg(sample("video-tracks"))
        .output()
        .unwrap();
    assert!(oracle.status.success());
    let oracle: serde_json::Value = serde_json::from_slice(&oracle.stdout).unwrap();
    let streams = oracle["streams"].as_array().unwrap();
    assert_eq!(info.streams.len(), streams.len());
    for (actual, expected) in info.streams.iter().zip(streams) {
        assert_eq!(u64::from(actual.index), expected["index"].as_u64().unwrap());
        assert_eq!(actual.codec, expected["codec_name"].as_str().unwrap());
        assert_eq!(actual.time_base, expected["time_base"].as_str().unwrap());
        let kind = match expected["codec_type"].as_str().unwrap() {
            "video" => VideoStreamKind::Video,
            "audio" => VideoStreamKind::Audio,
            "subtitle" => VideoStreamKind::Subtitle,
            _ => VideoStreamKind::Other,
        };
        assert_eq!(actual.kind, kind);
        assert_eq!(actual.width.map(u64::from), expected["width"].as_u64());
        assert_eq!(actual.height.map(u64::from), expected["height"].as_u64());
        assert_eq!(
            actual.channels.map(u64::from),
            expected["channels"].as_u64()
        );
        assert_eq!(
            actual.sample_rate,
            expected["sample_rate"]
                .as_str()
                .map(|rate| rate.parse::<u32>().unwrap())
        );
    }
    for kind in [
        VideoStreamKind::Video,
        VideoStreamKind::Audio,
        VideoStreamKind::Subtitle,
    ] {
        assert!(info.streams.iter().any(|stream| stream.kind == kind));
    }
    control.assert_reaped();
    assert_read_only(&h, &before).await;
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: pinned source/tool mismatch and unsupported real bytes; --test-threads=1"]
async fn changed_inputs_and_tool_errors_are_sticky_and_do_not_publish() {
    let h = Harness::open(false).await;
    let source = source(&h).await;
    let control = Control::new(&h).await;
    let mut labelled = source.clone();
    labelled.version = "caller-label".into();
    assert!(matches!(
        control.start(&labelled).await,
        Err(Error::Invalid(_))
    ));
    let image = h.files.import_file(sample("image-alpha")).await.unwrap();
    let unsupported = CasSource {
        version: image.hash.clone(),
        hash: image.hash,
        size: image.size,
    };
    let before = cas_snapshot(&h.config.cas_root);
    for mode in 0..3 {
        let mut requested = source.clone();
        let mut tools = control.tools.clone();
        match mode {
            0 => requested.size += 1,
            1 => {
                let ToolIdentity::Ffmpeg { ffprobe, .. } = &mut tools else {
                    unreachable!()
                };
                ffprobe.executable_blake3 = "0".repeat(64);
            }
            _ => requested = unsupported.clone(),
        }
        let run = start_video_probe(
            requested,
            tools,
            control.config.clone(),
            control.executable.clone(),
            h.files.acquire_use().await.unwrap(),
        )
        .unwrap();
        let error = tokio::time::timeout(WAIT, run.wait())
            .await
            .unwrap()
            .unwrap_err();
        if mode < 2 {
            assert!(matches!(primary(&error), Error::Changed), "{error:?}");
        }
        assert_eq!(
            format!("{error:?}"),
            format!("{:?}", run.wait().await.unwrap_err())
        );
        control.assert_reaped();
        assert_read_only(&h, &before).await;
    }
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: real tool gate and post-probe source/tool changes; --test-threads=1"]
async fn changes_during_probe_are_detected_before_delivering_facts() {
    for change_tool in [false, true] {
        let h = Harness::open(false).await;
        let source = source(&h).await;
        let control = Control::new(&h).await;
        let original = h.files.ready_path(&source.hash).await.unwrap();
        control.hold("probe-gate");
        let run = control.start(&source).await.unwrap();
        control.marker("probe.json").await;
        if change_tool {
            fs::OpenOptions::new()
                .append(true)
                .open(control.config.tools.ffprobe.as_ref().unwrap())
                .unwrap()
                .write_all(b"\n# changed executable identity\n")
                .unwrap();
        } else {
            // The scratch input is unaffected; the final original-CAS re-read is essential.
            fs::OpenOptions::new()
                .write(true)
                .open(original)
                .unwrap()
                .set_len(0)
                .unwrap();
        }
        let before = cas_snapshot(&h.config.cas_root);
        control.release("probe-gate");
        let error = tokio::time::timeout(WAIT, run.wait())
            .await
            .unwrap()
            .unwrap_err();
        assert!(matches!(primary(&error), Error::Changed), "{error:?}");
        assert_eq!(
            format!("{error:?}"),
            format!("{:?}", run.wait().await.unwrap_err())
        );
        control.assert_reaped();
        assert_read_only(&h, &before).await;
        h.close(false).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: actual probe cancellation/cleanup and shared admission; --test-threads=1"]
async fn cancel_resolve_joins_tools_keeps_first_cause_and_shares_one_permit() {
    for foreign_entry in [false, true] {
        let h = Harness::open(false).await;
        let source = source(&h).await;
        let control = Control::new(&h).await;
        let before = cas_snapshot(&h.config.cas_root);
        control.hold("probe-gate");
        let run = control.start(&source).await.unwrap();
        control.marker("probe.json").await;
        assert_shared_busy(&h, &control, &source).await;
        let foreign = control.config.scratch_root.join("test-owned-foreign");
        if foreign_entry {
            fs::write(&foreign, b"do not sweep").unwrap();
        }
        {
            let waiting = run.cancel_and_wait();
            tokio::pin!(waiting);
            assert!(futures::poll!(waiting.as_mut()).is_pending());
            // Cancel is actually polled; dropping the observer must retain the join.
        }
        let error = tokio::time::timeout(WAIT, run.wait())
            .await
            .unwrap()
            .unwrap_err();
        assert!(matches!(primary(&error), Error::Cancelled), "{error:?}");
        if foreign_entry {
            assert!(matches!(&error, Error::Cleanup { .. }));
            assert_eq!(fs::read(&foreign).unwrap(), b"do not sweep");
            fs::remove_file(foreign).unwrap(); // Only this test's own injected entry.
        } else {
            assert!(matches!(&error, Error::Cancelled));
        }
        assert_eq!(
            format!("{error:?}"),
            format!("{:?}", run.wait().await.unwrap_err())
        );
        control.assert_reaped();
        assert_read_only(&h, &before).await;
        control.release("probe-gate");
        let retry = control.start(&source).await.unwrap();
        assert_eq!(
            tokio::time::timeout(WAIT, retry.wait())
                .await
                .unwrap()
                .unwrap()
                .source,
            source
        );
        control.assert_reaped();
        assert_read_only(&h, &before).await;
        h.close(false).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: registration join and exact startup exit 23; --test-threads=1"]
async fn cancelled_startup_joins_registration_and_retains_the_exact_failure() {
    for exit23 in [false, true] {
        let h = Harness::open(false).await;
        let source = source(&h).await;
        let control = Control::new(&h).await;
        let before = cas_snapshot(&h.config.cas_root);
        control.hold("startup-gate");
        if exit23 {
            control.hold("exit23");
        }
        let run = control.start(&source).await.unwrap();
        let worker = control.marker("worker.json").await;
        {
            let waiting = run.cancel_and_wait();
            tokio::pin!(waiting);
            assert!(futures::poll!(waiting.as_mut()).is_pending());
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(100), run.wait())
                .await
                .is_err(),
            "registration was dropped before the gated Child joined"
        );
        assert!(process_exists(worker["pid"].as_u64().unwrap()));
        assert!(!control.config.scratch_root.exists());
        assert_shared_busy(&h, &control, &source).await;
        control.release("startup-gate");
        let error = tokio::time::timeout(WAIT, run.wait())
            .await
            .unwrap()
            .unwrap_err();
        let repeated = run.wait().await.unwrap_err();
        if exit23 {
            let Error::Cleanup { primary, cleanup } = &error else {
                panic!("lost startup failure: {error:?}")
            };
            assert!(matches!(primary.as_ref(), Error::Cancelled));
            assert!(
                matches!(cleanup.as_ref(), Error::Host(error) if matches!(error.as_ref(), weft_plugin_host::Error::Crashed(status) if status.code() == Some(23)))
            );
            let Error::Cleanup {
                primary: again_primary,
                cleanup: again_cleanup,
            } = &repeated
            else {
                panic!("lost retained failure")
            };
            assert!(std::sync::Arc::ptr_eq(primary, again_primary));
            assert!(std::sync::Arc::ptr_eq(cleanup, again_cleanup));
            control.release("exit23");
        } else {
            assert!(matches!(error, Error::Cancelled));
            assert!(matches!(repeated, Error::Cancelled));
        }
        control.assert_reaped();
        assert_read_only(&h, &before).await;
        let retry = control.start(&source).await.unwrap();
        tokio::time::timeout(WAIT, retry.wait())
            .await
            .unwrap()
            .unwrap();
        control.assert_reaped();
        assert_read_only(&h, &before).await;
        h.close(false).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: dropping all accepted observers must retain real worker cleanup; --test-threads=1"]
async fn dropping_all_observers_keeps_the_accepted_probe_until_normal_reap() {
    let h = Harness::open(false).await;
    let source = source(&h).await;
    let control = Control::new(&h).await;
    let before = cas_snapshot(&h.config.cas_root);
    control.hold("probe-gate");
    let run = control.start(&source).await.unwrap();
    let held = control.marker("probe.json").await;
    let worker = control.marker("worker.json").await;
    {
        let waiting = run.wait();
        tokio::pin!(waiting);
        assert!(futures::poll!(waiting.as_mut()).is_pending());
    }
    drop(run);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_shared_busy(&h, &control, &source).await;
    assert!(process_exists(held["pid"].as_u64().unwrap()));
    assert!(process_exists(worker["pid"].as_u64().unwrap()));
    control.release("probe-gate");
    // Observe that the detached task releases its real permit; the successful
    // next explicit run must then open the same scratch and complete normally.
    let next = tokio::time::timeout(WAIT, async {
        loop {
            match control.start(&source).await {
                Err(Error::Capacity) => tokio::time::sleep(Duration::from_millis(2)).await,
                result => break result.unwrap(),
            }
        }
    })
    .await
    .expect("detached probe never released its owned permit");
    assert!(!process_exists(held["pid"].as_u64().unwrap()));
    assert!(!process_exists(worker["pid"].as_u64().unwrap()));
    assert!(
        !Path::new(worker["socket"].as_str().unwrap())
            .parent()
            .unwrap()
            .exists()
    );
    tokio::time::timeout(WAIT, next.wait())
        .await
        .unwrap()
        .unwrap();
    control.assert_reaped();
    assert_read_only(&h, &before).await;
    h.close(false).await;
}
