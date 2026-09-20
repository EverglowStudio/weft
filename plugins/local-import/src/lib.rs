//! Bounded local-file provider. It observes sources; CAS/Item publication belongs to the host.
#![cfg(unix)]

mod discover;
mod metadata;
mod source;
mod work;

pub use discover::{MAX_CURSOR_BYTES, MAX_PAGE_BYTES};
pub use metadata::{
    Fields, LocalMetadata, MAX_METADATA_BYTES, MAX_SIDECAR_BYTES, Sidecar, SidecarStatus,
    SourceIssue,
};
pub use source::{MAX_CONTEXT_BYTES, MAX_RELATIVE_BYTES};
use source::{ReadState, Root};
use std::sync::Arc;
use weft_plugin_sdk::*;

pub const PLUGIN_ID: &str = "weft.local-import";
pub const ARTIFACT: &str = env!("WEFT_LOCAL_IMPORT_ARTIFACT");

/// A provider and its blocking-I/O lifecycle. Call close after Server::serve has stopped.
#[derive(Clone)]
pub struct LocalImport {
    work: Arc<work::Work>,
}

impl Default for LocalImport {
    fn default() -> Self {
        Self::new()
    }
}

impl LocalImport {
    pub fn new() -> Self {
        Self {
            work: Arc::new(work::Work::new()),
        }
    }

    /// Stop admission, cancel and drain I/O. Repeated/cancelled close calls retain all joins.
    pub async fn close(&self) -> Result<(), ConnectError> {
        self.work.close().await
    }
}

impl Plugin for LocalImport {
    fn manifest(&self) -> Manifest {
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: PLUGIN_ID.into(),
            artifact: ARTIFACT.into(),
            capabilities: vec!["discover".into(), "resolve".into(), "read".into()],
            ..Default::default()
        }
    }

    async fn discover(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> Result<DiscoverResponse, ConnectError> {
        let mut response = self
            .work
            .run(&call.cancelled, move |stop| {
                let root = Root::open(&request.context, stop)?;
                discover::discover(root, request, stop)
            })
            .await?;
        response.invocation = Some(call.invocation).into();
        Ok(response)
    }

    async fn resolve(
        &self,
        call: Call,
        request: ResolveRequest,
    ) -> Result<ResolveResponse, ConnectError> {
        let target = self
            .work
            .run(&call.cancelled, move |stop| {
                let root = Root::open(&request.context, stop)?;
                let relative = root.relative(&request.target)?;
                let target = metadata::target(&root, &relative, stop)?;
                if target.version.is_empty() {
                    return Err(ConnectError::failed_precondition(
                        "entry is not a readable regular file or directory",
                    ));
                }
                Ok(target)
            })
            .await?;
        Ok(ResolveResponse {
            invocation: Some(call.invocation).into(),
            target: Some(target).into(),
            ..Default::default()
        })
    }

    async fn read(&self, call: Call, request: ReadRequest) -> Result<PluginStream, ConnectError> {
        let mut state = self
            .work
            .run(&call.cancelled, move |stop| {
                let root = Root::open(&request.context, stop)?;
                let target = request
                    .target
                    .as_option()
                    .ok_or_else(|| ConnectError::invalid_argument("read target required"))?;
                ReadState::open(root, target, request.offset, request.length, stop)
            })
            .await?;
        let work = self.work.clone();
        let stream: PluginStream = Box::pin(async_stream::try_stream! {
            let mut sequence = 1;
            loop {
                let offset = state.offset;
                let complete = offset == state.end;
                // Even empty reads and EOF are revalidated before the completion frame.
                let (next, data) = work.run(&call.cancelled, move |stop| state.next(stop)).await?;
                state = next;
                if call.cancelled.is_cancelled() { Err(ConnectError::canceled("local import cancelled"))?; }
                yield ReadFrame { invocation: Some(call.invocation.clone()).into(), sequence, offset, data, complete, ..Default::default() };
                if complete { break; }
                sequence += 1;
            }
        });
        Ok(stream)
    }
}
