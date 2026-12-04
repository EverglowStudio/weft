#![cfg(unix)]
//! Direct tempCAS/exec contracts. Only the central queue may run these helpers.
//! No database, media-tool doubles, product removal, or fake filesystem is used.

use std::{
    fs::{self, File},
    io::{Read, Write},
    os::{
        fd::{AsFd, AsRawFd},
        unix::net::{UnixListener, UnixStream},
    },
    path::PathBuf,
    sync::Arc,
    time::Duration,
};
#[cfg(target_os = "linux")]
use std::{
    process::{Child, Command, Stdio},
    time::Instant,
};
use weft_core::files::{FileError, FileStore, FileUse, Manifest};
use weft_media_derive::{ARTIFACT, PLUGIN_ID, ToolPaths, WorkerConfig};
use weft_plugin_host::{Endpoint, Executable, Host, Registration};

const BOUND: Duration = Duration::from_secs(15);
const WORKER: &str = "descriptor_worker";

struct Fixture {
    root: tempfile::TempDir,
    store: FileStore,
    manifest: Manifest,
}

fn fixture() -> Fixture {
    let root = tempfile::tempdir().unwrap();
    let store = FileStore::open(root.path().join("cas")).unwrap();
    let source = root.path().join("source");
    fs::write(
        &source,
        b"same OFD remains held across actual exec and parent death",
    )
    .unwrap();
    let manifest = store.import_file(source).unwrap();
    Fixture {
        root,
        store,
        manifest,
    }
}

fn busy(f: &Fixture) {
    assert!(matches!(
        f.store.try_release_exact(&f.manifest),
        Err(FileError::Busy)
    ));
}

fn available(f: &Fixture) {
    drop(f.store.try_release_exact(&f.manifest).unwrap());
    let mut reader = f.store.open_reader(&f.manifest.hash).unwrap();
    assert_eq!(
        reader.read_at(0, f.manifest.size).unwrap().as_ref(),
        b"same OFD remains held across actual exec and parent death"
    );
}

fn registration(program: Executable, identity: (&str, &str)) -> Registration {
    Registration {
        plugin_id: identity.0.into(),
        artifact: identity.1.into(),
        endpoint: Endpoint::Executable(program),
        startup_timeout: Duration::from_secs(60),
        shutdown_timeout: Duration::from_millis(100),
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

fn inherited(f: &Fixture, executable: PathBuf) -> Executable {
    let file_use = f.store.acquire_use().unwrap();
    let mut program = Executable::new(executable);
    program.inherited_fd = Some(file_use.as_fd().try_clone_to_owned().unwrap());
    // Only the executable's owned duplicate remains before Host admission.
    drop(file_use);
    program
}

fn accept(listener: &UnixListener) -> UnixStream {
    let mut fd = nix::libc::pollfd {
        fd: listener.as_raw_fd(),
        events: nix::libc::POLLIN,
        revents: 0,
    };
    // SAFETY: one initialized pollfd and its owned listener remain live for the call.
    assert_eq!(
        unsafe { nix::libc::poll(&mut fd, 1, BOUND.as_millis() as i32) },
        1
    );
    let (stream, _) = listener.accept().unwrap();
    stream.set_read_timeout(Some(BOUND)).unwrap();
    stream.set_write_timeout(Some(BOUND)).unwrap();
    stream
}

fn ready(stream: &mut UnixStream) -> i32 {
    let mut message = [0; 5];
    stream.read_exact(&mut message).unwrap();
    assert_eq!(message[4], 0, "plugin host stdin must remain /dev/null");
    i32::from_le_bytes(message[..4].try_into().unwrap())
}

fn validate_child(stream: &mut UnixStream) {
    stream.write_all(b"V").unwrap();
    let mut reply = [0];
    stream.read_exact(&mut reply).unwrap();
    assert_eq!(&reply, b"V");
}

#[test]
#[ignore = "central queue: real CAS descriptor identity"]
fn real_descriptor_identity_rejects_foreign_cas_without_relocking() {
    let a = fixture();
    let b = fixture();
    let use_a = a.store.acquire_use().unwrap();
    FileUse::validate_descriptor(&a.root.path().join("cas"), use_a.as_fd()).unwrap();
    assert!(matches!(
        FileUse::validate_descriptor(&b.root.path().join("cas"), use_a.as_fd()),
        Err(FileError::Invalid(_))
    ));
    let unrelated = File::open(a.root.path().join("source")).unwrap();
    assert!(matches!(
        FileUse::validate_descriptor(&a.root.path().join("cas"), unrelated.as_fd()),
        Err(FileError::Invalid(_))
    ));
    busy(&a);
    available(&b);
    drop(use_a);
    available(&a);
}

#[test]
#[ignore = "central queue: actual plugin host failed spawn and descriptor cleanup"]
fn failed_spawn_drops_executable_and_command_duplicates() {
    let f = fixture();
    let program = inherited(&f, f.root.path().join("missing-worker"));
    busy(&f);
    let host = Host::new();
    let rt = runtime();
    assert!(matches!(
        rt.block_on(host.register(registration(program, ("fixture", "v1")))),
        Err(weft_plugin_host::Error::Io(_))
    ));
    rt.block_on(host.close()).unwrap();
    available(&f);
}

#[test]
#[ignore = "central queue: plugin host registration observer loss still kills and actually reaps"]
fn dropped_registration_reaps_child_before_releasing_its_descriptor() {
    let f = fixture();
    let socket = f.root.path().join("control.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let mut program = inherited(&f, std::env::current_exe().unwrap());
    program.args = ["--exact", WORKER, "--ignored", "--nocapture"]
        .into_iter()
        .map(Into::into)
        .collect();
    program.env.insert(
        "TEST_CAS_ROOT".into(),
        f.root.path().join("cas").into_os_string(),
    );
    program
        .env
        .insert("TEST_CONTROL".into(), socket.into_os_string());
    let host = Arc::new(Host::new());
    let rt = runtime();
    let registering = rt.spawn({
        let host = host.clone();
        async move {
            host.register(registration(program, ("fixture", "v1")))
                .await
        }
    });
    let mut stream = accept(&listener);
    let pid = ready(&mut stream);
    busy(&f);
    validate_child(&mut stream);
    registering.abort();
    let result = rt.block_on(async {
        assert!(matches!(registering.await, Err(error) if error.is_cancelled()));
        tokio::time::timeout(BOUND, host.close()).await.unwrap()
    });
    assert!(matches!(result, Err(weft_plugin_host::Error::Closed)));
    let mut eof = [0];
    assert_eq!(stream.read(&mut eof).unwrap(), 0);
    // SAFETY: kill(pid, 0) only probes the known child's process identity.
    assert_eq!(unsafe { nix::libc::kill(pid, 0) }, -1);
    assert_eq!(
        std::io::Error::last_os_error().raw_os_error(),
        Some(nix::libc::ESRCH)
    );
    available(&f);
}

#[test]
#[ignore = "central queue: actual worker rejects wrong CAS or env-only descriptor before Scratch/tools"]
fn media_entry_rejects_wrong_cas_and_locator_without_descriptor() {
    for wrong_cas in [true, false] {
        let f = fixture();
        let foreign = fixture();
        let config = WorkerConfig {
            cas_root: f.root.path().join("cas"),
            scratch_root: f.root.path().join("never-opened-scratch"),
            tools: ToolPaths {
                ffmpeg: Some(f.root.path().join("must-not-run")),
                ffprobe: None,
                vips: None,
                vipsheader: None,
                ..Default::default()
            },
        };
        let mut program = if wrong_cas {
            inherited(&foreign, env!("CARGO_BIN_EXE_weft-media-derive").into())
        } else {
            Executable::new(env!("CARGO_BIN_EXE_weft-media-derive"))
        };
        program.env.insert(
            "WEFT_MEDIA_DERIVE_CONFIG".into(),
            serde_json::to_string(&config).unwrap().into(),
        );
        // `weft-plugin-host` replaces/removes this locator; a user environment is not fd ownership.
        program
            .env
            .insert(Executable::INHERITED_FD_ENV.into(), "12345".into());
        let host = Host::new();
        let rt = runtime();
        let result = rt.block_on(host.register(registration(program, (PLUGIN_ID, ARTIFACT))));
        assert!(
            matches!(result, Err(weft_plugin_host::Error::Crashed(status)) if !status.success())
        );
        rt.block_on(host.close()).unwrap();
        assert!(!config.scratch_root.exists());
        available(&f);
        available(&foreign);
    }
}

// No self-acquisition or FileStore open occurs in this worker. At R it owns only
// the inherited OFD, before even validating the CAS path. It is not a fake Hello.
#[test]
#[ignore = "helper only: actual descriptor child paused before CAS access"]
fn descriptor_worker() {
    // SAFETY: fresh exec fixture entered through `weft-plugin-host`; exactly one owner is taken.
    let inherited = unsafe { Executable::take_inherited_fd().unwrap() };
    let mut input = [0];
    let stdin_count = std::io::stdin().read(&mut input).unwrap();
    let mut stream = UnixStream::connect(std::env::var_os("TEST_CONTROL").unwrap()).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(60)))
        .unwrap();
    let mut ready = Vec::from((std::process::id() as i32).to_le_bytes());
    ready.push(stdin_count as u8);
    stream.write_all(&ready).unwrap();
    let mut command = [0];
    stream.read_exact(&mut command).unwrap();
    assert_eq!(&command, b"V");
    let root = PathBuf::from(std::env::var_os("TEST_CAS_ROOT").unwrap());
    FileUse::validate_descriptor(&root, inherited.as_fd()).unwrap();
    stream.write_all(b"V").unwrap();
    stream.read_exact(&mut command).unwrap();
    assert_eq!(&command, b"Q");
    // Kernel process exit closes the last inherited descriptor; no explicit unlock.
    std::process::exit(0);
}

#[cfg(target_os = "linux")]
struct ReapedPid(i32, bool);
#[cfg(target_os = "linux")]
impl ReapedPid {
    fn wait(&mut self) -> i32 {
        let deadline = Instant::now() + BOUND;
        loop {
            let mut status = 0;
            // SAFETY: status is writable; pid belongs to this isolated subreaper.
            let result = unsafe { nix::libc::waitpid(self.0, &mut status, nix::libc::WNOHANG) };
            if result == self.0 {
                self.1 = true;
                return status;
            }
            assert_eq!(result, 0);
            assert!(Instant::now() < deadline, "adopted child did not exit");
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}
#[cfg(target_os = "linux")]
impl Drop for ReapedPid {
    fn drop(&mut self) {
        if !self.1 {
            // SAFETY: isolate owns this adopted child; cleanup always attempts wait.
            unsafe {
                nix::libc::kill(self.0, nix::libc::SIGKILL);
                nix::libc::waitpid(self.0, std::ptr::null_mut(), 0);
            }
        }
    }
}

#[cfg(target_os = "linux")]
struct Process(Child);
#[cfg(target_os = "linux")]
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[cfg(target_os = "linux")]
fn pipe(mut input: impl Read) -> Vec<u8> {
    let mut bytes = Vec::new();
    input
        .by_ref()
        .take(64 * 1024 + 1)
        .read_to_end(&mut bytes)
        .unwrap();
    assert!(bytes.len() <= 64 * 1024);
    bytes
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "central queue: isolated real SIGKILL/subreaper/dual-EOF contract"]
fn parent_kill_before_worker_cas_open_retains_ofd_until_actual_child_reap() {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args([
            "--exact",
            "subreaper_controller",
            "--ignored",
            "--nocapture",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = Process(command.spawn().unwrap());
    let out = child.0.stdout.take().unwrap();
    let err = child.0.stderr.take().unwrap();
    std::thread::scope(|scope| {
        let out = scope.spawn(|| pipe(out));
        let err = scope.spawn(|| pipe(err));
        assert!(child.0.wait().unwrap().success());
        let _ = out.join().unwrap();
        let _ = err.join().unwrap();
    });
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "helper only: dedicated process, never changes the suite process subreaper"]
fn subreaper_controller() {
    // SAFETY: this dedicated helper process intentionally adopts its descendants.
    assert_eq!(
        unsafe { nix::libc::prctl(nix::libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) },
        0
    );
    let f = fixture();
    let socket = f.root.path().join("control.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let mut parent = Process(
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "host_parent", "--ignored", "--nocapture"])
            .env("TEST_CAS_ROOT", f.root.path().join("cas"))
            .env("TEST_CONTROL", &socket)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let out = parent.0.stdout.take().unwrap();
    let err = parent.0.stderr.take().unwrap();
    std::thread::scope(|scope| {
        let out = scope.spawn(|| pipe(out));
        let err = scope.spawn(|| pipe(err));
        let mut stream = accept(&listener);
        let pid = ready(&mut stream);
        busy(&f);
        parent.0.kill().unwrap();
        assert!(!parent.0.wait().unwrap().success());
        let mut orphan = ReapedPid(pid, false);
        // `weft-plugin-host` parent is actually reaped. The worker has not opened/locked a CAS.
        busy(&f);
        validate_child(&mut stream);
        busy(&f);
        stream.write_all(b"Q").unwrap();
        let status = orphan.wait();
        assert!(nix::libc::WIFEXITED(status));
        assert_eq!(nix::libc::WEXITSTATUS(status), 0);
        let mut eof = [0];
        assert_eq!(stream.read(&mut eof).unwrap(), 0);
        let out = out.join().unwrap();
        let err = err.join().unwrap();
        assert!(out.windows(4096).any(|b| b == [b'o'; 4096]));
        assert!(err.windows(4096).any(|b| b == [b'e'; 4096]));
        available(&f);
    });
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "helper only: real original Host prepare/supervise, killed by its controller"]
fn host_parent() {
    std::io::stdout().write_all(&[b'o'; 4096]).unwrap();
    std::io::stdout().flush().unwrap();
    std::io::stderr().write_all(&[b'e'; 4096]).unwrap();
    std::io::stderr().flush().unwrap();
    let root = PathBuf::from(std::env::var_os("TEST_CAS_ROOT").unwrap());
    let store = FileStore::open(&root).unwrap();
    let guard = store.acquire_use().unwrap();
    let mut program = Executable::new(std::env::current_exe().unwrap());
    program.inherited_fd = Some(guard.as_fd().try_clone_to_owned().unwrap());
    program.args = ["--exact", WORKER, "--ignored", "--nocapture"]
        .into_iter()
        .map(Into::into)
        .collect();
    program
        .env
        .insert("TEST_CAS_ROOT".into(), root.into_os_string());
    program.env.insert(
        "TEST_CONTROL".into(),
        std::env::var_os("TEST_CONTROL").unwrap(),
    );
    drop(guard);
    let host = Host::new();
    let _ = runtime().block_on(host.register(registration(program, ("fixture", "v1"))));
    panic!("controller must kill this parent while registration is still pending");
}
