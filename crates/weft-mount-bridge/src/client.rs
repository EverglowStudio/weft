use crate::{
    api as p,
    wire::{Reply, Wire},
    *,
};
use connectrpc::{ConnectError, ErrorCode};
use std::{sync::Arc, time::Duration};
use weft_core::{client::Client, transport::Transport};

/// Shares the platform's transport and authentication. Completion has a separate
/// physical connection so waiting Begin requests cannot exhaust its HTTP/2 pool.
#[derive(Clone)]
pub struct MountClient {
    ordinary: Arc<Client>,
    completion: Arc<Client>,
}

impl MountClient {
    pub fn authenticated_loopback(url: &str, token: &str) -> Result<Self> {
        Self::from_connections(
            Client::authenticated_loopback(url, token).map_err(transport_error)?,
            Client::authenticated_loopback(url, token).map_err(transport_error)?,
        )
    }

    /// The caller must establish sandbox permission to this private socket.
    /// Production FSKit uses the authenticated numeric-loopback constructor.
    pub fn unix(path: &str) -> Result<Self> {
        Self::from_connections(
            Client::unix(path).map_err(transport_error)?,
            Client::unix(path).map_err(transport_error)?,
        )
    }

    pub fn from_connections(ordinary: Client, completion: Client) -> Result<Self> {
        if ordinary.connection().is_none() || completion.connection().is_none() {
            return Err(MountError::invalid(
                "mount bridge requires Connect connections",
            ));
        }
        Ok(Self {
            ordinary: Arc::new(ordinary),
            completion: Arc::new(completion),
        })
    }

    fn rpc(&self, complete: bool) -> Result<p::MountServiceClient<Transport>> {
        let client = if complete {
            &self.completion
        } else {
            &self.ordinary
        };
        if client.lifetime().is_cancelled() {
            return Err(MountError::new(
                FailureCode::Closed,
                "mount connection closed",
            ));
        }
        let (transport, config) = client
            .connection()
            .ok_or_else(|| MountError::invalid("missing Connect transport"))?;
        Ok(p::MountServiceClient::new(
            transport,
            config
                .with_default_max_message_size(MAX_MESSAGE_BYTES)
                .with_default_element_memory_limit(MAX_MESSAGE_BYTES * 2)
                .with_default_timeout(Duration::from_secs(30)),
        ))
    }

    /// Call only after native handlers, retained replies and host detach drain.
    pub async fn close_transport(&self) {
        self.ordinary.close().await;
        self.completion.close().await;
    }
}

macro_rules! method {
    ($method:ident, $request:ty, $response:ty, $completion:literal) => {
        pub async fn $method(&self, request: $request) -> Result<$response> {
            request.validate()?;
            let rpc = self.rpc($completion)?;
            let reply = weft_core::timeout(Duration::from_secs(35), rpc.$method(request.encode()))
                .await
                .map_err(transport_error)?
                .map_err(transport_error)?;
            let result = reply.into_owned().unpack()?;
            result.validate()?;
            Ok(result)
        }
    };
}
impl MountClient {
    method!(get_root, String, Snapshot, false);
    method!(bootstrap, BootstrapRequest, MountInfo, false);
    method!(native_ready, MountSession, (), false);
    method!(attach, AttachRequest, MountInfo, false);
    method!(detach, MountSession, (), false);
    method!(disconnect, MountSession, (), true);
    method!(synchronize, MountSession, (), false);
    method!(statistics, MountSession, VolumeStatistics, false);
    method!(
        watch_live_directories,
        WatchLiveDirectoriesRequest,
        LiveDirectoryChanges,
        false
    );
    method!(lookup, LookupRequest, Snapshot, false);
    method!(get, ItemRequest, Snapshot, false);
    pub async fn page(&self, request: PageRequest) -> Result<DirectoryPage> {
        let wire_error = |error: MountError| {
            error.with_resource(ResourceDiagnostic::at(ResourceSite::BridgePageWire))
        };
        request.validate().map_err(wire_error)?;
        let limit = request.limit;
        let directory = request.target.item.clone();
        let native = request.target.native_incarnation;
        let dots = request.include_dots;
        let rpc = self.rpc(false)?;
        let reply = weft_core::timeout(Duration::from_secs(35), rpc.page(request.encode()))
            .await
            .map_err(transport_error)?
            .map_err(transport_error)?;
        let reply = reply.into_owned();
        let host_rejected = reply.error.is_set();
        let page = reply.unpack().map_err(|error| {
            if host_rejected {
                error
            } else {
                wire_error(error)
            }
        })?;
        page.validate_for(&directory, native, dots, limit)
            .map_err(|error| match error {
                MountError::Failure {
                    resource: Some(_), ..
                } => error,
                _ => wire_error(error),
            })?;
        Ok(page)
    }
    method!(
        begin_directory,
        BeginDirectoryRequest,
        DirectoryLease,
        false
    );
    method!(end_directory, EndDirectoryRequest, (), true);
    method!(readlink, ItemRequest, String, false);
    method!(set_attributes, SetAttributesRequest, Snapshot, false);
    method!(get_xattr, XattrRequest, Vec<u8>, false);
    method!(list_xattrs, ItemRequest, Vec<String>, false);
    method!(set_xattr, SetXattrRequest, Snapshot, false);
    method!(open, OpenRequest, OpenedHandle, false);
    method!(read, ReadRequest, ReadResult, false);
    method!(write, WriteRequest, WriteResult, false);
    method!(truncate, TruncateRequest, Snapshot, false);
    method!(flush, HandleRequest, Snapshot, false);
    method!(close, HandleRequest, (), true);
    method!(reclaim, ReclaimRequest, (), true);
    method!(create, CreateRequest, MutationResult, false);
    method!(rename, RenameRequest, MutationResult, false);
    method!(remove, RemoveRequest, MutationResult, false);
    method!(
        capture_callback,
        CaptureCallbackRequest,
        Option<CallbackTicket>,
        false
    );
    method!(
        callback_ticket,
        CallbackTicketRequest,
        CallbackTicket,
        false
    );
    method!(
        begin_callback,
        BeginCallbackRequest,
        CallbackDelivery,
        false
    );
    method!(complete_callback, CompleteCallbackRequest, (), true);
}

pub(crate) fn transport_error(error: ConnectError) -> MountError {
    let code = match error.code {
        ErrorCode::DeadlineExceeded => FailureCode::DeadlineExceeded,
        ErrorCode::InvalidArgument | ErrorCode::OutOfRange => FailureCode::InvalidArgument,
        ErrorCode::PermissionDenied | ErrorCode::Unauthenticated => FailureCode::PermissionDenied,
        ErrorCode::ResourceExhausted => FailureCode::Capacity,
        ErrorCode::NotFound => FailureCode::NotFound,
        _ => FailureCode::Unavailable,
    };
    // Do not include the configured resource URL, token, or raw transport error.
    MountError::new(
        code,
        format!("Connect mount request failed ({:?})", error.code),
    )
}

pub(crate) trait Validate {
    fn validate(&self) -> Result<()>;
}
pub(crate) fn bound(ok: bool) -> Result<()> {
    if ok {
        Ok(())
    } else {
        Err(MountError::invalid(
            "mount request/response exceeds its contract",
        ))
    }
}
pub(crate) fn name(value: &str) -> Result<()> {
    if value.len() > 255 {
        return Err(MountError::new(
            FailureCode::NameTooLong,
            "filename exceeds 255 UTF-8 bytes",
        ));
    }
    bound(
        !value.is_empty()
            && value.len() <= 255
            && !value.contains(['\0', '/'])
            && value != "."
            && value != "..",
    )
}
fn id(value: &str) -> Result<()> {
    bound(!value.is_empty() && value.len() <= 128 && !value.contains('\0'))
}
fn operation(value: &str) -> Result<()> {
    bound(uuid::Uuid::parse_str(value).is_ok())
}

impl Validate for String {
    fn validate(&self) -> Result<()> {
        bound(self.len() <= 4096 && !self.contains('\0'))
    }
}
impl Validate for () {
    fn validate(&self) -> Result<()> {
        Ok(())
    }
}
impl Validate for VolumeStatistics {
    fn validate(&self) -> Result<()> {
        bound(
            self.block_size > 0
                && self.available_bytes <= self.free_bytes
                && self.free_bytes <= self.total_bytes,
        )
    }
}
impl Validate for MountSession {
    fn validate(&self) -> Result<()> {
        id(&self.mount_id)?;
        id(&self.session_id)
    }
}
impl Validate for ExtensionProcess {
    fn validate(&self) -> Result<()> {
        bound(
            self.pid > 0
                && self.start_identity.len() <= 64
                && self.start_identity.split_once(':').is_some_and(|(s, u)| {
                    s.parse::<u64>().is_ok() && u.parse::<u32>().is_ok_and(|v| v < 1_000_000)
                }),
        )?;
        operation(&self.launch_nonce)
    }
}
impl Validate for BootstrapRequest {
    fn validate(&self) -> Result<()> {
        id(&self.mount_id)?;
        self.process.validate()
    }
}
impl Validate for AttachRequest {
    fn validate(&self) -> Result<()> {
        id(&self.mount_id)?;
        self.process.validate()?;
        bound(self.path.starts_with('/') && self.path.len() <= 4096 && !self.path.contains('\0'))
    }
}
impl Validate for Snapshot {
    fn validate(&self) -> Result<()> {
        if let Some(retain_id) = &self.retain_id {
            operation(retain_id)?;
        }
        bound(
            self.entry.file_id != 0
                && self.entry.occurrence_id != 0
                && self.native_incarnation != 0
                && (matches!(self.entry.kind, EntryKind::File | EntryKind::Directory)
                    || self.native_incarnation == self.entry.file_id)
                && self.sequence != 0
                && self.entry.name.len() <= 255
                && self
                    .entry
                    .link_target
                    .as_ref()
                    .is_none_or(|v| v.len() <= 4096),
        )
    }
}
impl Validate for MountInfo {
    fn validate(&self) -> Result<()> {
        self.session.validate()?;
        self.root.validate()?;
        self.statistics.validate()?;
        bound(self.volume_name.len() <= 255 && uuid::Uuid::parse_str(&self.volume_uuid).is_ok())
    }
}
impl Validate for ItemRequest {
    fn validate(&self) -> Result<()> {
        self.session.validate()?;
        bound(
            self.item.file_id != 0 && self.item.occurrence_id != 0 && self.native_incarnation != 0,
        )
    }
}
impl Validate for ReclaimRequest {
    fn validate(&self) -> Result<()> {
        self.target.validate()?;
        operation(&self.retain_id)
    }
}
impl Validate for LookupRequest {
    fn validate(&self) -> Result<()> {
        self.target.validate()?;
        if self.name == "." || self.name == ".." {
            Ok(())
        } else {
            name(&self.name)
        }
    }
}
impl Validate for PageRequest {
    fn validate(&self) -> Result<()> {
        self.target.validate()?;
        if let Some(id) = &self.lease_id {
            operation(id)?;
        }
        bound(self.child_limit().is_some() && self.through.len() <= MAX_DIRECTORY_CURSOR_BYTES)
    }
}
impl Validate for BeginDirectoryRequest {
    fn validate(&self) -> Result<()> {
        self.target.validate()?;
        operation(&self.lease_id)
    }
}
impl Validate for EndDirectoryRequest {
    fn validate(&self) -> Result<()> {
        self.session.validate()?;
        operation(&self.lease_id)
    }
}
impl Validate for DirectoryLease {
    fn validate(&self) -> Result<()> {
        operation(&self.lease_id)?;
        bound(self.generation.len() <= 128)
    }
}
impl Validate for WatchLiveDirectoriesRequest {
    fn validate(&self) -> Result<()> {
        self.session.validate()
    }
}
impl Validate for LiveDirectoryChanges {
    fn validate(&self) -> Result<()> {
        bound(
            self.roots.len() <= 32
                && self
                    .roots
                    .iter()
                    .all(|id| (2..=Self::ALIAS_ROOT_MASK).contains(id)),
        )
    }
}
impl Validate for DirectoryPage {
    fn validate(&self) -> Result<()> {
        let header_len = if self.dots.is_some() { 2 } else { 0 };
        bound(
            self.entries.len() <= MAX_PAGE_ENTRIES as usize - header_len
                && self.through.len() <= MAX_DIRECTORY_CURSOR_BYTES
                && (!self.has_more || !self.through.is_empty()),
        )?;
        if self
            .dots
            .as_ref()
            .is_some_and(|dots| !dots.has_exact_parent())
        {
            return Err(
                MountError::new(FailureCode::Stale, "directory page parent mismatch")
                    .with_resource(ResourceDiagnostic::at(ResourceSite::BridgePageParent)),
            );
        }
        for snapshot in self.entries.iter().chain(
            self.dots
                .iter()
                .flat_map(|dots| [&dots.current, &dots.parent]),
        ) {
            bound(snapshot.retain_id.is_none())?;
            snapshot.validate()?;
        }
        Ok(())
    }
}

impl DirectoryPage {
    pub(crate) fn validate_for(
        &self,
        directory: &ItemIdentity,
        native: u64,
        include_dots: bool,
        limit: u32,
    ) -> Result<()> {
        self.validate()?;
        bound(self.entries.len() <= limit as usize)?;
        if self.dots.is_some() != include_dots
            || self.dots.as_ref().is_some_and(|dots| {
                dots.current.entry.identity() != *directory
                    || dots.current.native_incarnation != native
            })
            || self.entries.iter().any(|child| {
                child.entry.parent != directory.occurrence_id
                    || child.parent_file_id != directory.file_id
            })
        {
            return Err(
                MountError::new(FailureCode::Stale, "directory page target mismatch")
                    .with_resource(ResourceDiagnostic::at(ResourceSite::BridgePageTarget)),
            );
        }
        Ok(())
    }
}
impl Validate for SetAttributesRequest {
    fn validate(&self) -> Result<()> {
        self.target.validate()?;
        operation(&self.operation_id)
    }
}
impl Validate for XattrRequest {
    fn validate(&self) -> Result<()> {
        self.target.validate()?;
        bound(!self.name.is_empty() && self.name.len() <= 255 && !self.name.contains('\0'))
    }
}
impl Validate for SetXattrRequest {
    fn validate(&self) -> Result<()> {
        XattrRequest {
            target: self.target.clone(),
            name: self.name.clone(),
        }
        .validate()?;
        operation(&self.operation_id)?;
        bound(
            self.value.len() <= MAX_XATTR_BYTES
                && (self.policy != XattrPolicy::Delete || self.value.is_empty()),
        )
    }
}
impl Validate for Vec<u8> {
    fn validate(&self) -> Result<()> {
        bound(self.len() <= MAX_XATTR_BYTES)
    }
}
impl Validate for Vec<String> {
    fn validate(&self) -> Result<()> {
        bound(
            self.len() <= MAX_XATTR_NAMES
                && self
                    .iter()
                    .all(|v| !v.is_empty() && v.len() <= 255 && !v.contains('\0')),
        )
    }
}
impl Validate for OpenRequest {
    fn validate(&self) -> Result<()> {
        self.target.validate()?;
        operation(&self.handle_id)
    }
}
impl Validate for HandleRequest {
    fn validate(&self) -> Result<()> {
        self.session.validate()?;
        operation(&self.handle_id)
    }
}
impl Validate for OpenedHandle {
    fn validate(&self) -> Result<()> {
        operation(&self.handle_id)?;
        self.snapshot.validate()
    }
}
impl Validate for ReadRequest {
    fn validate(&self) -> Result<()> {
        self.handle.validate()?;
        bound(
            self.length as usize <= MAX_BLOCK_BYTES
                && self.offset.checked_add(self.length as u64).is_some(),
        )
    }
}
impl Validate for ReadResult {
    fn validate(&self) -> Result<()> {
        bound(self.data.len() <= MAX_BLOCK_BYTES)?;
        self.snapshot.validate()
    }
}
impl Validate for WriteRequest {
    fn validate(&self) -> Result<()> {
        self.handle.validate()?;
        operation(&self.operation_id)?;
        bound(
            self.data.len() <= MAX_BLOCK_BYTES
                && self.offset.checked_add(self.data.len() as u64).is_some(),
        )
    }
}
impl Validate for WriteResult {
    fn validate(&self) -> Result<()> {
        bound(self.written as usize <= MAX_BLOCK_BYTES)?;
        self.snapshot.validate()
    }
}
impl Validate for TruncateRequest {
    fn validate(&self) -> Result<()> {
        self.handle.validate()?;
        operation(&self.operation_id)?;
        bound(self.size <= i64::MAX as u64)
    }
}
impl Validate for CreateRequest {
    fn validate(&self) -> Result<()> {
        self.session.validate()?;
        operation(&self.operation_id)?;
        name(&self.name)?;
        bound(
            self.parent != 0
                && !matches!(self.kind, EntryKind::CycleLink | EntryKind::GenerationLink),
        )
    }
}
impl Validate for RenameRequest {
    fn validate(&self) -> Result<()> {
        self.session.validate()?;
        operation(&self.operation_id)?;
        name(&self.name)?;
        bound(self.source.occurrence_id != 0 && self.destination_parent != 0)
    }
}
impl Validate for RemoveRequest {
    fn validate(&self) -> Result<()> {
        self.session.validate()?;
        operation(&self.operation_id)?;
        bound(self.expected.occurrence_id != 0)
    }
}
impl Validate for MutationResult {
    fn validate(&self) -> Result<()> {
        self.item.validate()?;
        self.source_directory.validate()?;
        if let Some(v) = &self.destination_directory {
            v.validate()?;
        }
        if let Some(v) = &self.over_item {
            v.validate()?;
        }
        Ok(())
    }
}
impl Validate for ActualCallback {
    fn validate(&self) -> Result<()> {
        match self {
            Self::Create {
                parent,
                name: n,
                link_target,
                ..
            } => {
                bound(
                    *parent != 0
                        && link_target
                            .as_ref()
                            .is_none_or(|v| v.len() <= 4096 && !v.contains('\0')),
                )?;
                name(n)
            }
            Self::Rename {
                file_id,
                native_incarnation,
                source_parent,
                source_name,
                destination_parent,
                destination_name,
                over_file_id,
                over_native_incarnation,
            } => {
                bound(
                    *file_id != 0
                        && *native_incarnation != 0
                        && *source_parent != 0
                        && *destination_parent != 0,
                )?;
                bound(match (over_file_id, over_native_incarnation) {
                    (None, None) => true,
                    (Some(file), Some(incarnation)) => *file != 0 && *incarnation != 0,
                    _ => false,
                })?;
                name(source_name)?;
                name(destination_name)
            }
            Self::Remove {
                file_id,
                native_incarnation,
                parent,
                name: n,
            } => {
                bound(*file_id != 0 && *native_incarnation != 0 && *parent != 0)?;
                name(n)
            }
        }
    }
}
impl Validate for CallbackTicket {
    fn validate(&self) -> Result<()> {
        id(&self.session_id)?;
        operation(&self.operation_id)?;
        bound(self.step != 0)
    }
}
impl Validate for Option<CallbackTicket> {
    fn validate(&self) -> Result<()> {
        self.as_ref().map_or(Ok(()), Validate::validate)
    }
}
impl Validate for CaptureCallbackRequest {
    fn validate(&self) -> Result<()> {
        self.session.validate()?;
        self.actual.validate()
    }
}
impl Validate for CallbackTicketRequest {
    fn validate(&self) -> Result<()> {
        self.session.validate()?;
        operation(&self.operation_id)
    }
}
impl Validate for BeginCallbackRequest {
    fn validate(&self) -> Result<()> {
        self.session.validate()?;
        operation(&self.reply_id)?;
        self.ticket.validate()?;
        self.actual.validate()
    }
}
impl Validate for CompleteCallbackRequest {
    fn validate(&self) -> Result<()> {
        self.begin.validate()
    }
}
impl Validate for CallbackDelivery {
    fn validate(&self) -> Result<()> {
        match self {
            Self::Applied {
                entry, mutation, ..
            } => {
                if let Some(e) = entry {
                    e.validate()?;
                }
                mutation.validate()
            }
            Self::Failed { .. } => Ok(()),
        }
    }
}
