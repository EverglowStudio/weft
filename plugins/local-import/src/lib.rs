//! Bounded local-file provider. It observes sources; CAS/Item publication belongs to the host.
#![cfg(unix)]

mod discover;
mod metadata;
mod plist;
mod source;
mod work;
mod xattr;

pub use discover::{MAX_CURSOR_BYTES, MAX_PAGE_BYTES};
pub use metadata::{
    Fields, LOCAL_OBSERVATION_SCHEMA_VERSION, LocalMetadata, LocalObservation, MAX_METADATA_BYTES,
    MAX_PUBLIC_OBSERVATION_BYTES, MAX_SIDECAR_BYTES, Sidecar, SidecarStatus, SourceIssue,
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
    files: Arc<work::Work>,
    listings: Arc<work::Work>,
}

impl LocalImport {
    pub fn new() -> Result<Self, ConnectError> {
        let slots = process_slots()?;
        Ok(Self {
            files: Arc::new(work::Work::new(slots)),
            listings: Arc::new(work::Work::new(slots)),
        })
    }

    /// Stop admission, cancel and drain I/O. Repeated/cancelled close calls retain all joins.
    pub async fn close(&self) -> Result<(), ConnectError> {
        let (files, listings) = tokio::join!(self.files.close(), self.listings.close());
        files.and(listings)
    }
}

impl Plugin for LocalImport {
    fn manifest(&self) -> Manifest {
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: PLUGIN_ID.into(),
            artifact: ARTIFACT.into(),
            capabilities: vec!["discover".into(), "read".into()],
            ..Default::default()
        }
    }

    async fn discover_stream(
        &self,
        call: Call,
        mut request: DiscoverRequest,
    ) -> Result<DiscoveryStream, ConnectError> {
        let work = if request.describe_only {
            &self.files
        } else {
            &self.listings
        }
        .clone();
        let context = request.context.clone();
        let mut root = work
            .run(&call.cancelled, move |stop| Root::open(&context, stop))
            .await?;
        Ok(Box::pin(async_stream::try_stream! {
            let mut sequence = 0;
            loop {
                let (next_root, next_request, mut frame) = work.run(&call.cancelled, move |stop| {
                    let frame = discover::discover(&root, &request, stop)?;
                    request.cursor.clone_from(&frame.cursor);
                    Ok((root, request, frame))
                }).await?;
                root = next_root;
                request = next_request;
                sequence += 1;
                frame.invocation = Some(call.invocation.clone()).into();
                frame.sequence = sequence;
                let finished = frame.r#final;
                yield frame;
                if finished { break; }
            }
        }))
    }

    async fn read(&self, call: Call, request: ReadRequest) -> Result<PluginStream, ConnectError> {
        let mut state = self
            .files
            .run(&call.cancelled, move |stop| {
                let root = Root::open(&request.context, stop)?;
                let target = request
                    .target
                    .as_option()
                    .ok_or_else(|| ConnectError::invalid_argument("read target required"))?;
                ReadState::open(root, target, request.offset, request.length, stop)
            })
            .await?;
        let work = self.files.clone();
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
