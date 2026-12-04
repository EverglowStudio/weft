use super::*;
use std::{
    fs,
    os::unix::{
        fs::PermissionsExt,
        net::{UnixListener, UnixStream},
    },
    sync::{Arc, mpsc},
};
use weft_core::files::{FileError, FileStore, Manifest};

const CHILD: &str = "process::use_tests::controlled_child";
const STARTUP_CHILD: &str = "process::use_tests::startup_child";
const BOUND: Duration = Duration::from_secs(15);

fn fixture() -> (tempfile::TempDir, PathBuf, FileStore, Manifest, File) {
    let root = tempfile::tempdir().unwrap();
    let work = root.path().join("scratch");
    fs::create_dir(&work).unwrap();
    let store = FileStore::open(root.path().join("cas")).unwrap();
    let source = root.path().join("source");
    fs::write(&source, b"real immutable CAS source\n").unwrap();
    let manifest = store.import_file(&source).unwrap();
    let lock = File::create(work.join("worker.lock")).unwrap();
    lock.try_lock().unwrap();
    (root, work, store, manifest, lock)
}

fn accept(listener: &UnixListener) -> UnixStream {
    let mut fd = nix::libc::pollfd {
        fd: listener.as_raw_fd(),
        events: nix::libc::POLLIN,
        revents: 0,
    };
    // SAFETY: one initialized pollfd remains live for this synchronous call;
    // listener owns its descriptor and is not closed concurrently.
    assert_eq!(
        unsafe { nix::libc::poll(&mut fd, 1, BOUND.as_millis() as i32) },
        1
    );
    let (stream, _) = listener.accept().unwrap();
    stream.set_read_timeout(Some(BOUND)).unwrap();
    stream.set_write_timeout(Some(BOUND)).unwrap();
    stream
}

fn ready(stream: &mut UnixStream) {
    let mut byte = [0];
    stream.read_exact(&mut byte).unwrap();
    assert_eq!(byte, *b"R");
}

fn busy(store: &FileStore, manifest: &Manifest, work: &Path) {
    assert!(matches!(
        store.try_release_exact(manifest),
        Err(FileError::Busy)
    ));
    assert!(matches!(
        File::open(work.join("worker.lock")).unwrap().try_lock(),
        Err(std::fs::TryLockError::WouldBlock)
    ));
}

fn intact_and_unlocked(store: &FileStore, manifest: &Manifest, work: &Path) {
    drop(store.try_release_exact(manifest).unwrap());
    File::open(work.join("worker.lock"))
        .unwrap()
        .try_lock()
        .unwrap();
    let mut reader = store.open_reader(&manifest.hash).unwrap();
    assert_eq!(
        reader.read_at(0, manifest.size).unwrap().as_ref(),
        b"real immutable CAS source\n"
    );
    assert!(
        reader
            .read_at(manifest.size, manifest.size)
            .unwrap()
            .is_empty()
    );
}

#[test]
#[ignore = "helper subprocess only; real inherited descriptors, no media result"]
fn controlled_child() {
    let root = PathBuf::from(std::env::var_os("TMPDIR").expect("owned child directory"));
    let mut stream = UnixStream::connect(root.with_file_name("child.sock")).unwrap();
    stream.set_read_timeout(Some(BOUND)).unwrap();
    // Both real pipes must be read and joined by the production runner.
    std::io::stdout().write_all(&[b'o'; 4096]).unwrap();
    std::io::stdout().flush().unwrap();
    std::io::stderr().write_all(&[b'e'; 4096]).unwrap();
    std::io::stderr().flush().unwrap();
    stream.write_all(b"R").unwrap();
    if std::env::var_os("WEFT_MEDIA_TEST_REPORT_PID").is_some() {
        stream.write_all(&std::process::id().to_be_bytes()).unwrap();
    }
    let mut byte = [0];
    stream.read_exact(&mut byte).unwrap();
    std::process::exit(match byte[0] {
        b'E' => 0,
        b'F' => 19,
        _ => 23,
    });
}

#[test]
#[ignore = "central queue: actual exec child owns last CAS and scratch duplicates"]
fn child_retains_both_locks_after_every_parent_duplicate_closes() {
    let (_root, work, store, manifest, lock) = fixture();
    let listener = UnixListener::bind(work.with_file_name("child.sock")).unwrap();
    let file_use = store.acquire_use().unwrap();
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", CHILD, "--ignored", "--nocapture"])
        .env_clear()
        .env("TMPDIR", &work)
        .stdin(Stdio::from(lock))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    inherit_file_use(&mut command, &file_use).unwrap();
    drop(file_use);
    // The real Command duplicate already covers the admission-to-spawn gap.
    busy(&store, &manifest, &work);
    let mut child = Reap(command.spawn().unwrap());
    drop(command);
    let mut stream = accept(&listener);
    ready(&mut stream);
    // Only the exec'd child's duplicates remain; no parent FileUse is alive.
    busy(&store, &manifest, &work);
    stream.write_all(b"E").unwrap();
    let stdout = child.0.stdout.take().unwrap();
    let stderr = child.0.stderr.take().unwrap();
    let wakeup = Wakeup::new();
    let out = capture(stdout, CAPTURE_BYTES, &wakeup).unwrap();
    let err = capture(stderr, STDERR_BYTES, &wakeup).unwrap();
    assert!(child.0.wait().unwrap().success());
    assert!(out.windows(4096).any(|bytes| bytes == [b'o'; 4096]));
    assert!(err.windows(4096).any(|bytes| bytes == [b'e'; 4096]));
    assert!(!wakeup.is_overflow());
    intact_and_unlocked(&store, &manifest, &work);
}

#[test]
#[ignore = "central queue: real child status, EOF, and blocked pipe join keep CAS busy"]
fn production_runner_holds_use_through_child_exit_and_both_pipe_joins() {
    for exit in *b"EF" {
        let (_root, work, store, manifest, lock) = fixture();
        let listener = UnixListener::bind(work.with_file_name("child.sock")).unwrap();
        let paths = ToolPaths {
            ffmpeg: Some(std::env::current_exe().unwrap()),
            ffprobe: None,
            vips: None,
            vipsheader: None,
            ..Default::default()
        };
        let stop = Stop::standalone(BOUND).with_file_use(Arc::new(store.acquire_use().unwrap()));
        let args = ["--exact", CHILD, "--ignored", "--nocapture"].map(String::from);
        let (eof, reached_eof) = mpsc::channel();
        let (release, blocked) = mpsc::channel();
        let directory = work.clone();
        std::thread::scope(|scope| {
            let runner = scope.spawn(move || {
                run_with(
                    &paths,
                    "ffmpeg",
                    &args,
                    Some(Directory::new(&directory, &lock)),
                    &stop,
                    move |pipe, failed| {
                        let bytes = capture(pipe, CAPTURE_BYTES, failed)?;
                        eof.send(()).unwrap();
                        blocked.recv_timeout(BOUND).unwrap();
                        Ok(bytes)
                    },
                )
            });
            let mut stream = accept(&listener);
            ready(&mut stream);
            busy(&store, &manifest, &work);
            stream.write_all(&[exit]).unwrap();
            reached_eof.recv_timeout(BOUND).unwrap();
            // Actual stdout EOF is not the owned tool/reader cleanup terminal.
            busy(&store, &manifest, &work);
            release.send(()).unwrap();
            let result = runner.join().unwrap();
            if exit == b'E' {
                assert!(
                    result
                        .unwrap()
                        .windows(4096)
                        .any(|bytes| bytes == [b'o'; 4096])
                );
            } else {
                assert!(
                    matches!(result, Err(Error::Tool { code: Some(19), .. })),
                    "{result:?}"
                );
            }
        });
        assert!(!work.join("tool.pid").exists());
        intact_and_unlocked(&store, &manifest, &work);
    }
}

#[test]
#[ignore = "central queue: actual failed spawn closes Command's duplicate"]
fn failed_spawn_does_not_leak_a_cas_duplicate() {
    let (_root, work, store, manifest, lock) = fixture();
    let paths = ToolPaths {
        ffmpeg: Some(work.join("missing-tool")),
        ffprobe: None,
        vips: None,
        vipsheader: None,
        ..Default::default()
    };
    let stop = Stop::standalone(BOUND).with_file_use(Arc::new(store.acquire_use().unwrap()));
    let result = run(
        &paths,
        "ffmpeg",
        &[],
        Some(Directory::new(&work, &lock)),
        &stop,
        64,
    );
    assert!(matches!(result, Err(Error::Io(_))), "{result:?}");
    busy(&store, &manifest, &work);
    drop(stop);
    drop(lock);
    intact_and_unlocked(&store, &manifest, &work);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: cancel actual Work child and retain use through blocked EOF reader"]
async fn cancelled_work_joins_child_and_pipes_before_releasing_use() {
    use weft_plugin_sdk::{Call, CancellationToken, Invocation, ProgressReporter};
    let (_root, directory, store, manifest, lock) = fixture();
    let listener = UnixListener::bind(directory.with_file_name("child.sock")).unwrap();
    let paths = ToolPaths {
        ffmpeg: Some(std::env::current_exe().unwrap()),
        ffprobe: None,
        vips: None,
        vipsheader: None,
        ..Default::default()
    };
    let file_use = Arc::new(store.acquire_use().unwrap());
    let args = ["--exact", CHILD, "--ignored", "--nocapture"].map(String::from);
    let (eof, reached_eof) = tokio::sync::oneshot::channel();
    let (release, blocked) = mpsc::channel();
    let invocation = Invocation {
        instance_id: "cas-media-contract".into(),
        request_id: "cancel".into(),
        attempt: 1,
        lease_id: 1,
        ..Default::default()
    };
    let call = Call {
        progress: ProgressReporter::new(invocation.clone()).unwrap(),
        invocation,
        cancelled: CancellationToken::new(),
    };
    let work = Arc::new(crate::work::Work::new());
    let owned = work.clone();
    let invocation = call.clone();
    let path = directory.clone();
    let task = tokio::spawn(async move {
        owned
            .run(&invocation, move |stop| {
                let stop = stop.clone().with_file_use(file_use);
                run_with(
                    &paths,
                    "ffmpeg",
                    &args,
                    Some(Directory::new(&path, &lock)),
                    &stop,
                    move |pipe, failed| {
                        let result = capture(pipe, CAPTURE_BYTES, failed);
                        eof.send(()).unwrap();
                        blocked.recv_timeout(BOUND).unwrap();
                        result
                    },
                )
            })
            .await
    });
    let _child = tokio::task::spawn_blocking(move || {
        let mut stream = accept(&listener);
        ready(&mut stream);
        stream
    })
    .await
    .unwrap();
    busy(&store, &manifest, &directory);
    call.cancelled.cancel();
    tokio::time::timeout(BOUND, reached_eof)
        .await
        .unwrap()
        .unwrap();
    assert!(
        !task.is_finished(),
        "EOF cannot finish Work while a reader is unjoined"
    );
    busy(&store, &manifest, &directory);
    release.send(()).unwrap();
    assert!(matches!(
        tokio::time::timeout(BOUND, task).await.unwrap().unwrap(),
        Err(Error::Cancelled)
    ));
    work.finish(&call).await.unwrap();
    work.close().await.unwrap();
    assert!(!directory.join("tool.pid").exists());
    intact_and_unlocked(&store, &manifest, &directory);
}

#[test]
#[ignore = "startup-only child helper: never serves a fake plugin handshake"]
fn startup_child() {
    let config: crate::WorkerConfig =
        serde_json::from_str(&std::env::var("WEFT_MEDIA_DERIVE_CONFIG").unwrap()).unwrap();
    let mut stream = UnixStream::connect(config.scratch_root.join("startup.sock")).unwrap();
    stream.set_read_timeout(Some(BOUND)).unwrap();
    stream.write_all(b"R").unwrap();
    let mut byte = [0];
    stream.read_exact(&mut byte).unwrap();
    assert_eq!(byte, *b"E");
    // No FileStore has opened in this process. The Host-side admission guard is essential.
    std::process::exit(23);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue serially: actual Host startup gap and all observer drop; expected startup failure"]
async fn probe_admission_guard_survives_all_observers_until_owned_startup_reap() {
    let (_root, work, store, manifest, lock) = fixture();
    drop(lock);
    let listener = UnixListener::bind(work.join("startup.sock")).unwrap();
    let wrapper = work.join("startup-worker");
    let executable = std::env::current_exe().unwrap();
    let quoted = format!("'{}'", executable.to_str().unwrap().replace('\'', "'\\''"));
    fs::write(
        &wrapper,
        format!("#!/bin/sh\nexec {quoted} --exact {STARTUP_CHILD} --ignored --nocapture\n"),
    )
    .unwrap();
    fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o700)).unwrap();
    let tool = crate::ToolFingerprint {
        version: "startup-contract".into(),
        executable_blake3: "a".repeat(64),
        version_output_blake3: "b".repeat(64),
    };
    let run = crate::start_video_probe(
        crate::CasSource {
            hash: manifest.hash.clone(),
            size: manifest.size,
            version: manifest.hash.clone(),
        },
        ToolIdentity::Ffmpeg {
            ffmpeg: tool.clone(),
            ffprobe: tool,
        },
        crate::WorkerConfig {
            cas_root: _root.path().join("cas"),
            scratch_root: work,
            tools: ToolPaths {
                ffmpeg: None,
                ffprobe: None,
                vips: None,
                vipsheader: None,
                ..Default::default()
            },
        },
        wrapper,
        store.acquire_use().unwrap(),
    )
    .unwrap();
    let mut child = tokio::task::spawn_blocking(move || {
        let mut child = accept(&listener);
        ready(&mut child);
        child
    })
    .await
    .unwrap();
    // Dropping an unpolled wait and then all handles must not cancel the owned startup.
    drop(run.wait());
    drop(run);
    assert!(matches!(
        store.try_release_exact(&manifest),
        Err(FileError::Busy)
    ));
    assert!(crate::run::RUNNING.try_acquire().is_err());
    child.write_all(b"E").unwrap();
    // The original task releases this permit only after finish_worker and its FileUse.
    let _finished = tokio::time::timeout(BOUND, crate::run::RUNNING.acquire())
        .await
        .unwrap()
        .unwrap();
    drop(store.try_release_exact(&manifest).unwrap());
    assert_eq!(store.manifest(&manifest.hash).unwrap(), manifest);
}

#[test]
fn overlapping_media_checks_cancel_and_reap_both_tools_on_any_failure() {
    // A fork in another test thread can temporarily inherit our locked descriptors.
    // Open the CAS and scratch locks in a process that spawns only the two tools.
    let output = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "process::use_tests::overlap_child_entry",
            "--ignored",
            "--nocapture",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "isolated overlap contract exited {}\n{}{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
#[ignore = "helper subprocess only: isolated CAS and scratch descriptor checks"]
fn overlap_child_entry() {
    enum Check {
        Video,
        PublishedImage,
    }
    for check in [Check::Video, Check::PublishedImage] {
        // Fail the probe, fail the decoder, or cancel the caller while both run.
        for fail in [Some(0), Some(1), None] {
            let (root, work, store, manifest, lock) = fixture();
            let make_tool = |name: &str| {
                let home = root.path().join(name);
                fs::create_dir(&home).unwrap();
                let listener = UnixListener::bind(home.join("child.sock")).unwrap();
                let path = home.join("tool");
                let executable = std::env::current_exe().unwrap();
                let quote = |path: &Path| {
                    format!("'{}'", path.display().to_string().replace('\'', r"'\''"))
                };
                fs::write(&path, format!(
                    "#!/bin/sh\nexport WEFT_MEDIA_TEST_REPORT_PID=1 TMPDIR={}\nexec {} --exact {CHILD} --ignored --nocapture\n",
                    quote(&home.join("child")), quote(&executable)
                )).unwrap();
                fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
                (listener, path)
            };
            let (header, header_path) = make_tool("header");
            let (decode, decode_path) = make_tool("decode");
            let paths = ToolPaths {
                ffmpeg: Some(decode_path.clone()),
                ffprobe: Some(header_path.clone()),
                vips: Some(decode_path),
                vipsheader: Some(header_path),
                ..Default::default()
            };
            let fp = ToolFingerprint {
                version: "ffmpeg version 7.1.1-Jellyfin".into(),
                executable_blake3: "a".repeat(64),
                version_output_blake3: "b".repeat(64),
            };
            let source = crate::CasSource {
                hash: manifest.hash.clone(),
                size: manifest.size,
                version: manifest.hash.clone(),
            };
            let identity = ToolIdentity::Ffmpeg {
                ffmpeg: fp.clone(),
                ffprobe: fp,
            };
            let video = crate::DerivationRequest {
                recipe_version: crate::RECIPE_VERSION,
                source: source.clone(),
                tools: identity.clone(),
                operation: crate::Operation::Remux {
                    container: crate::Container::Mp4,
                    streams: vec![0],
                },
            };
            let probe = serde_json::from_str(r#"{"streams":[]}"#).unwrap();
            let image = crate::image::ImageInfoRequest {
                source,
                tools: identity,
                kind: crate::image::ImageInfoKind::PublishedPng,
            };
            fs::write(
                work.join("input"),
                b"\x89PNG\r\n\x1a\n\x00\x00\x00\x0dIHDR\x00\x00\x00\x01\x00\x00\x00\x01",
            )
            .unwrap();
            let (stop, cancel) = Stop::standalone(BOUND).child();
            let stop = stop.with_file_use(Arc::new(store.acquire_use().unwrap()));
            std::thread::scope(|scope| {
                let runner = scope.spawn(|| match check {
                    Check::Video => {
                        crate::video::verify(&paths, &lock, &work, &video, &probe, &stop)
                    }
                    Check::PublishedImage => {
                        crate::image::inspect(&paths, &lock, &work, &image, &stop).map(|_| ())
                    }
                });
                let mut streams = [accept(&header), accept(&decode)];
                let pids: Vec<_> = streams
                    .iter_mut()
                    .map(|s| {
                        ready(s);
                        let mut pid = [0; 4];
                        s.read_exact(&mut pid).unwrap();
                        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
                        u32::from_be_bytes(pid)
                    })
                    .collect();
                busy(&store, &manifest, &work);
                match fail {
                    Some(index) => streams[index].write_all(b"F").unwrap(),
                    None => cancel.cancel(),
                }
                for stream in &mut streams {
                    assert_eq!(
                        stream.read(&mut [0]).unwrap(),
                        0,
                        "child must close its gate promptly"
                    );
                }
                let error = runner.join().unwrap().unwrap_err();
                match (fail, &check) {
                    (None, _) => assert!(matches!(error, Error::Cancelled), "{error:?}"),
                    (Some(index), check) => {
                        let tool = match check {
                            Check::Video => ["ffprobe", "ffmpeg"][index],
                            Check::PublishedImage => ["vipsheader", "vips"][index],
                        };
                        assert!(
                            matches!(error, Error::Tool { tool: actual, code: Some(19) } if actual == tool),
                            "{error:?}"
                        );
                    }
                }
                assert!(!work.join("tool.pid").exists() && !work.join("probe.pid").exists());
                for pid in pids {
                    // SAFETY: signal zero observes existence without sending a signal.
                    assert_eq!(unsafe { nix::libc::kill(pid as i32, 0) }, -1);
                    assert_eq!(
                        std::io::Error::last_os_error().raw_os_error(),
                        Some(nix::libc::ESRCH)
                    );
                }
            });
            drop(stop);
            drop(lock);
            intact_and_unlocked(&store, &manifest, &work);
        }
    }
}
