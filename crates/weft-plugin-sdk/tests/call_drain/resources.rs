use std::{
    collections::HashMap,
    future::Future,
    io::{self, Read},
    os::unix::net::UnixStream as StdUnixStream,
    path::{Path, PathBuf},
    process::{ExitStatus, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    process::{Child, ChildStdin, Command},
    sync::{mpsc, oneshot},
    task::JoinHandle,
};
use weft_plugin_sdk::*;

pub const DEADLINE: Duration = Duration::from_secs(5);
pub const PENDING: Duration = Duration::from_millis(40);

static SPAWN_GATE: Mutex<()> = Mutex::new(());

type Key = (String, String, u64, u64);
fn key(call: &Invocation) -> Key {
    (
        call.instance_id.clone(),
        call.request_id.clone(),
        call.attempt,
        call.lease_id,
    )
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Finish {
    Ok,
    UnlinkError,
    PanicDuringPoll,
    PanicDuringConstruction,
}

struct Job {
    child: Child,
    _stdin: ChildStdin,
    stdout: JoinHandle<io::Result<Vec<u8>>>,
    stderr: JoinHandle<io::Result<Vec<u8>>>,
    provider_gone: StdUnixStream,
    release: UnixStream,
    scratch: PathBuf,
}

pub struct Started {
    pub invocation: Invocation,
    pub progress: ProgressReporter,
    pub pid: u32,
    pub scratch: PathBuf,
    pub release: UnixStream,
    pub output: oneshot::Receiver<Vec<u8>>,
    pub error_output: oneshot::Receiver<Vec<u8>>,
}

pub struct Reaped {
    pub invocation: Invocation,
    pub status: ExitStatus,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}

pub struct Observers {
    pub started: mpsc::Receiver<Started>,
    pub finishing: mpsc::Receiver<Invocation>,
    pub reaped: mpsc::Receiver<Reaped>,
}

pub struct Resources {
    root: PathBuf,
    finish: Finish,
    jobs: Mutex<HashMap<Key, Job>>,
    pub hooks: AtomicUsize,
    started: mpsc::Sender<Started>,
    finishing: mpsc::Sender<Invocation>,
    reaped: mpsc::Sender<Reaped>,
}

#[derive(Clone)]
pub struct ToolPlugin(pub Arc<Resources>);

impl ToolPlugin {
    pub fn new(root: &Path, finish: Finish) -> (Self, Observers) {
        let (started, started_rx) = mpsc::channel(PLUGIN_SLOTS);
        let (finishing, finishing_rx) = mpsc::channel(PLUGIN_SLOTS);
        let (reaped, reaped_rx) = mpsc::channel(PLUGIN_SLOTS);
        (
            Self(Arc::new(Resources {
                root: root.to_owned(),
                finish,
                jobs: Mutex::new(HashMap::new()),
                hooks: AtomicUsize::new(0),
                started,
                finishing,
                reaped,
            })),
            Observers {
                started: started_rx,
                finishing: finishing_rx,
                reaped: reaped_rx,
            },
        )
    }

    fn start(&self, call: &Call) -> StdUnixStream {
        let stage = call
            .progress
            .begin(
                ProgressPhase::SourceDownload,
                ProgressUnit::Bytes,
                Some(2),
                ProgressTotalKind::Exact,
            )
            .unwrap();
        call.progress
            .report(Progress {
                stage_instance: stage,
                completed: 1,
                ..call.progress.latest().unwrap()
            })
            .unwrap();
        let scratch = self
            .0
            .root
            .join(format!("call-{}", call.invocation.lease_id));
        std::fs::create_dir(&scratch).unwrap();
        std::fs::write(scratch.join("partial-output"), b"unpublished bytes").unwrap();
        let (provider, provider_gone, release, observer_release, mut child) = {
            let _gate = SPAWN_GATE.lock().unwrap();
            let (provider, provider_gone) = StdUnixStream::pair().unwrap();
            provider_gone.set_nonblocking(true).unwrap();
            let (release, observer_release) = UnixStream::pair().unwrap();
            // The shell uses builtins and then execs cat: one direct child, with
            // real stdin/stdout/stderr pipes and no descendant process tree.
            let child = Command::new("/bin/sh")
                .args([
                    "-c",
                    "printf 'stdout\n'; printf 'stderr\n' >&2; exec /bin/cat",
                ])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .kill_on_drop(true)
                .spawn()
                .unwrap();
            (provider, provider_gone, release, observer_release, child)
        };
        let pid = child.id().unwrap();
        let stdin = child.stdin.take().unwrap();
        let mut stdout = child.stdout.take().unwrap();
        let mut stderr = child.stderr.take().unwrap();
        let (ready, output) = oneshot::channel();
        let (error_ready, error_output) = oneshot::channel();
        let stdout = tokio::spawn(async move {
            let mut bytes = vec![0; b"stdout\n".len()];
            stdout.read_exact(&mut bytes).await?;
            let _ = ready.send(bytes.clone());
            stdout.read_to_end(&mut bytes).await?;
            Ok(bytes)
        });
        let stderr = tokio::spawn(async move {
            let mut bytes = vec![0; b"stderr\n".len()];
            stderr.read_exact(&mut bytes).await?;
            let _ = error_ready.send(bytes.clone());
            stderr.read_to_end(&mut bytes).await?;
            Ok(bytes)
        });
        // Register ownership before yielding from any provider method.
        assert!(
            self.0
                .jobs
                .lock()
                .unwrap()
                .insert(
                    key(&call.invocation),
                    Job {
                        child,
                        _stdin: stdin,
                        stdout,
                        stderr,
                        provider_gone,
                        release,
                        scratch: scratch.clone(),
                    },
                )
                .is_none()
        );
        self.0
            .started
            .try_send(Started {
                invocation: call.invocation.clone(),
                progress: call.progress.clone(),
                pid,
                scratch,
                release: observer_release,
                output,
                error_output,
            })
            .unwrap();
        provider
    }

    async fn finish(&self, call: Call) -> Result<(), ConnectError> {
        self.0.hooks.fetch_add(1, Ordering::SeqCst);
        let job = self.0.jobs.lock().unwrap().remove(&key(&call.invocation));
        let Some(mut job) = job else {
            return Ok(());
        };
        assert!(call.cancelled.is_cancelled());
        // EOF is proof that the provider future/stream released its descriptor,
        // independent of its cancellation token or a synthetic completion flag.
        let mut byte = [0];
        let order_error = {
            let _gate = SPAWN_GATE.lock().unwrap();
            match job.provider_gone.read(&mut byte) {
                Ok(0) => None,
                _ => Some(ConnectError::internal(
                    "provider was not dropped before cleanup",
                )),
            }
        };
        self.0.finishing.try_send(call.invocation.clone()).unwrap();
        // A real pipe controls the test boundary; the child and scratch remain
        // live until the observer writes to it, even if that observer drops an RPC.
        job.release.read_exact(&mut byte).await.unwrap();
        let killed = job.child.start_kill();
        let waited = job.child.wait().await;
        drop(job._stdin);
        let stdout = job.stdout.await.unwrap();
        let stderr = job.stderr.await.unwrap();
        let unlink_error = if self.0.finish == Finish::UnlinkError {
            // This is an actual OS unlink failure, not a supplied error flag:
            // remove_file cannot unlink the nonempty scratch directory.
            Some(std::fs::remove_file(&job.scratch).unwrap_err())
        } else {
            None
        };
        std::fs::remove_dir_all(&job.scratch).unwrap();
        killed.map_err(|e| ConnectError::internal("tool kill failed").with_source(e))?;
        let status =
            waited.map_err(|e| ConnectError::internal("tool wait failed").with_source(e))?;
        let stdout =
            stdout.map_err(|e| ConnectError::internal("stdout drain failed").with_source(e))?;
        let stderr =
            stderr.map_err(|e| ConnectError::internal("stderr drain failed").with_source(e))?;
        self.0
            .reaped
            .try_send(Reaped {
                invocation: call.invocation,
                status,
                stdout,
                stderr,
            })
            .unwrap();
        assert!(
            self.0.finish != Finish::PanicDuringPoll,
            "cleanup poll panic after resource drain"
        );
        if let Some(error) = order_error {
            return Err(error);
        }
        match unlink_error {
            Some(error) => Err(ConnectError::internal("scratch unlink failed").with_source(error)),
            None => Ok(()),
        }
    }

    pub fn assert_hooks(&self, expected: usize) {
        assert_eq!(self.0.hooks.load(Ordering::SeqCst), expected);
        assert!(self.0.jobs.lock().unwrap().is_empty());
    }
}

pub fn target() -> Target {
    Target {
        id: "tool".into(),
        version: "1".into(),
        size: Some(1),
        ..Default::default()
    }
}

impl Plugin for ToolPlugin {
    fn manifest(&self) -> Manifest {
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: "call-drain".into(),
            artifact: "source-contract".into(),
            capabilities: vec!["discover".into(), "resolve".into(), "read".into()],
            ..Default::default()
        }
    }

    async fn discover(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> Result<DiscoverResponse, ConnectError> {
        if request.target != "no-resource" {
            let _provider = self.start(&call);
            match request.target.as_str() {
                "pending" => std::future::pending::<()>().await,
                "error" => return Err(ConnectError::data_loss("provider business error")),
                _ => {}
            }
        }
        Ok(DiscoverResponse {
            invocation: Some(call.invocation).into(),
            ..Default::default()
        })
    }

    async fn resolve(
        &self,
        call: Call,
        request: ResolveRequest,
    ) -> Result<ResolveResponse, ConnectError> {
        let _provider = self.start(&call);
        if request.target == "progress-pending" {
            std::future::pending::<()>().await;
        }
        Ok(ResolveResponse {
            invocation: Some(call.invocation).into(),
            target: Some(target()).into(),
            ..Default::default()
        })
    }

    async fn read(&self, call: Call, request: ReadRequest) -> Result<PluginStream, ConnectError> {
        let provider = self.start(&call);
        if request.context == b"future-pending" {
            std::future::pending::<()>().await;
        }
        let output: PluginStream = Box::pin(async_stream::try_stream! {
            let _provider = provider;
            yield ReadFrame { invocation: Some(call.invocation.clone()).into(), sequence: 1, data: vec![7], ..Default::default() };
            match request.context.as_slice() {
                b"success" => yield ReadFrame { invocation: Some(call.invocation).into(), sequence: 2, offset: 1, complete: true, ..Default::default() },
                b"error" => Err(ConnectError::data_loss("provider stream error"))?,
                _ => std::future::pending::<()>().await,
            }
        });
        Ok(output)
    }

    fn finish_call(&self, call: Call) -> impl Future<Output = Result<(), ConnectError>> + Send {
        assert!(
            self.0.finish != Finish::PanicDuringConstruction,
            "cleanup construction panic"
        );
        self.finish(call)
    }
}

pub async fn receive<T>(receiver: &mut mpsc::Receiver<T>) -> T {
    tokio::time::timeout(DEADLINE, receiver.recv())
        .await
        .unwrap()
        .unwrap()
}

pub async fn started(observers: &mut Observers) -> Started {
    let mut started = receive(&mut observers.started).await;
    assert_eq!(
        tokio::time::timeout(DEADLINE, &mut started.output)
            .await
            .unwrap()
            .unwrap(),
        b"stdout\n"
    );
    assert_eq!(
        tokio::time::timeout(DEADLINE, &mut started.error_output)
            .await
            .unwrap()
            .unwrap(),
        b"stderr\n"
    );
    assert_live(&started);
    started
}

pub fn assert_live(started: &Started) {
    assert!(started.scratch.join("partial-output").is_file());
    assert!(pid_alive(started.pid));
}

fn pid_alive(pid: u32) -> bool {
    let _gate = SPAWN_GATE.lock().unwrap();
    std::process::Command::new("/bin/kill")
        .args(["-0", &pid.to_string()])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .unwrap()
        .success()
}

pub async fn release(started: &mut Started) {
    started.release.write_all(&[1]).await.unwrap();
}

pub async fn assert_reaped(observers: &mut Observers, started: &Started) {
    let reaped = receive(&mut observers.reaped).await;
    assert_eq!(reaped.invocation, started.invocation);
    assert!(
        !reaped.status.success(),
        "the controlled live child was killed and waited"
    );
    assert_eq!(reaped.stdout, b"stdout\n");
    assert_eq!(reaped.stderr, b"stderr\n");
    assert!(
        !pid_alive(started.pid),
        "wait must reap the direct child before ACK"
    );
    assert!(
        !started.scratch.exists(),
        "scratch must be removed before ACK"
    );
}
