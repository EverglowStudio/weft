//! Action-only contract resources: a real pipe worker, scratch and release socket.
use crate::Fixture;
use std::{
    collections::HashMap,
    io,
    path::{Path, PathBuf},
    sync::Mutex,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream},
    task::JoinHandle,
};
use weft_plugin_sdk::*;

type Key = (String, String, u64, u64);
struct Work {
    worker: JoinHandle<io::Result<()>>,
    scratch: PathBuf,
    gate: PathBuf,
}
pub(crate) struct ActionFixture {
    fixture: Fixture,
    directory: PathBuf,
    work: Mutex<HashMap<Key, Work>>,
}

fn key(call: &Call) -> Key {
    let invocation = &call.invocation;
    (
        invocation.instance_id.clone(),
        invocation.request_id.clone(),
        invocation.attempt,
        invocation.lease_id,
    )
}

impl ActionFixture {
    pub(crate) fn new(fixture: Fixture, socket: &Path) -> Self {
        Self {
            fixture,
            directory: socket.parent().expect("private socket directory").into(),
            work: Mutex::new(HashMap::new()),
        }
    }

    fn begin(&self, call: &Call) -> UnixStream {
        let scratch = self
            .directory
            .join(format!("{}.scratch", call.invocation.lease_id));
        let gate = self
            .directory
            .join(format!("{}.gate", call.invocation.lease_id));
        if self.fixture.mode == "action-cleanup-error" {
            std::fs::create_dir(&scratch).unwrap();
            std::fs::write(scratch.join("occupied"), b"real unlink failure").unwrap();
        } else {
            std::fs::write(&scratch, b"owned action scratch").unwrap();
        }
        let (lifetime, mut reader) = UnixStream::pair().unwrap();
        let listener = UnixListener::bind(&gate).unwrap();
        let fixture = self.fixture.clone();
        let lease = call.invocation.lease_id;
        let worker = tokio::spawn(async move {
            // The provider future owns the writer. Cleanup cannot join this
            // worker until that future has dropped and the pipe reaches EOF.
            let mut byte = [0];
            if reader.read(&mut byte).await? != 0 {
                return Err(io::Error::other("unexpected action pipe input"));
            }
            fixture.mark(&format!("action-dropped:{lease}"));
            let (mut release, _) = listener.accept().await?;
            release.read_exact(&mut byte).await?;
            release.write_all(b"joined").await?;
            Ok(())
        });
        assert!(
            self.work
                .lock()
                .unwrap()
                .insert(
                    key(call),
                    Work {
                        worker,
                        scratch: scratch.clone(),
                        gate: gate.clone()
                    }
                )
                .is_none()
        );
        self.fixture.mark(&format!(
            "action:{}:{}:{}:{}",
            call.invocation.instance_id,
            call.invocation.request_id,
            call.invocation.attempt,
            call.invocation.lease_id,
        ));
        self.fixture.mark(&format!("scratch:{}", scratch.display()));
        self.fixture.mark(&format!("gate:{}", gate.display()));
        lifetime
    }
}

impl Plugin for ActionFixture {
    fn manifest(&self) -> Manifest {
        let mut manifest = self.fixture.manifest();
        manifest.capabilities.push("action".into());
        manifest
    }

    async fn discover(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> Result<DiscoverResponse, ConnectError> {
        self.fixture.discover(call, request).await
    }

    async fn discover_stream(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> Result<DiscoveryStream, ConnectError> {
        self.fixture.discover_stream(call, request).await
    }

    async fn resolve(
        &self,
        call: Call,
        request: ResolveRequest,
    ) -> Result<ResolveResponse, ConnectError> {
        self.fixture.resolve(call, request).await
    }

    async fn read(&self, call: Call, request: ReadRequest) -> Result<PluginStream, ConnectError> {
        self.fixture.read(call, request).await
    }

    async fn action(
        &self,
        call: Call,
        request: ActionRequest,
    ) -> Result<ActionResponse, ConnectError> {
        check_echo(request.invocation.as_option(), &call.invocation)?;
        if request.context != b"opaque\0context\xff" {
            return Err(ConnectError::invalid_argument("fixture context changed"));
        }
        let _lifetime = self.begin(&call);
        match request.action.as_str() {
            "fixture.pending.v1" => std::future::pending::<()>().await,
            "fixture.error.v1" => return Err(ConnectError::unavailable("accepted action failed")),
            "fixture.denied.v1" => return Err(ConnectError::permission_denied("action denied")),
            "fixture.crash.v1" => std::process::exit(23),
            "fixture.echo.v1" | "fixture.stale.v1" | "fixture.oversize.v1" => {}
            _ => return Err(ConnectError::unimplemented("fixture action unavailable")),
        }
        let mut invocation = call.invocation;
        if request.action == "fixture.stale.v1" {
            invocation.lease_id += 1;
        }
        Ok(ActionResponse {
            invocation: Some(invocation).into(),
            payload: if request.action == "fixture.oversize.v1" {
                vec![0; MAX_CONTROL_BYTES]
            } else {
                request.payload
            },
            ..Default::default()
        })
    }

    async fn finish_call(&self, call: Call) -> Result<(), ConnectError> {
        let work = self.work.lock().unwrap().remove(&key(&call));
        let Some(work) = work else {
            return Ok(());
        };
        let joined = work.worker.await;
        // Attempt both removals even after worker or scratch failure. The
        // nonempty directory mode creates a real filesystem cleanup error.
        let scratch = if self.fixture.mode == "action-cleanup-error" {
            std::fs::remove_dir(&work.scratch)
        } else {
            std::fs::remove_file(&work.scratch)
        };
        let gate = std::fs::remove_file(&work.gate);
        self.fixture
            .mark(&format!("action-finished:{}", call.invocation.lease_id));
        joined
            .map_err(|_| ConnectError::internal("action worker join failed"))?
            .map_err(|_| ConnectError::internal("action worker I/O failed"))?;
        scratch.map_err(|_| ConnectError::unavailable("action scratch cleanup failed"))?;
        gate.map_err(|_| ConnectError::internal("action release socket cleanup failed"))?;
        Ok(())
    }
}
