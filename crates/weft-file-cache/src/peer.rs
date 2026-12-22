use crate::{CacheError, CacheResult, lifetime::lock};
use http::header::AUTHORIZATION;
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio::sync::OnceCell;
use weft_core::{
    ConnectError, ErrorCode,
    client::Client,
    files::{CHUNK_SIZE, FileError, FileRemote, FileResult, Manifest, ManifestPage},
    peer::{ATTEMPT_TIMEOUT, PeerScope, RouteError},
    transport::Transport,
};

/// The existing credentialed read connection. All mounted files share its
/// lifetime and, for a scoped peer, a single successful identity check.
#[derive(Clone)]
pub struct ReadPeer(Arc<Connection>);

struct Connection {
    client: Client,
    identity: Option<Expected>,
    initial_epoch: u64,
    // Only hashes that have actually been denied need an entry. Keep their
    // epochs across reauthorization for outstanding daemon capabilities.
    denials: Mutex<HashMap<String, FileAccess>>,
}

struct FileAccess {
    epoch: u64,
    denied: bool,
}

fn next_epoch() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

struct Expected {
    scope: PeerScope,
    node: String,
    state: Mutex<Verification>,
}

enum Verification {
    // Only current readers own an attempt. Dropping the last waiter cancels
    // it; a later read can then start a fresh attempt on the same client.
    Needed(Weak<OnceCell<CacheResult<()>>>),
    Verified,
}

impl From<Client> for ReadPeer {
    /// Already authorized under the caller's existing pairing contract.
    fn from(client: Client) -> Self {
        Self(Arc::new(Connection {
            client,
            initial_epoch: next_epoch(),
            denials: Mutex::default(),
            identity: None,
        }))
    }
}

impl ReadPeer {
    /// Bind a particular HTTPS peer without performing I/O. The first cache
    /// miss must Identify this scope and node before any file RPC is sent.
    pub fn scoped(client: Client, scope: PeerScope, expected_node_id: String) -> CacheResult<Self> {
        scope
            .validate()
            .map_err(|_| CacheError::Invalid("invalid remote peer scope"))?;
        if expected_node_id.is_empty()
            || expected_node_id.len() > 128
            || !expected_node_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
        {
            return Err(CacheError::Invalid("invalid expected remote node"));
        }
        let Some((Transport::Http(_), config)) = client.connection() else {
            return Err(CacheError::Invalid(
                "authenticated HTTPS read peer required",
            ));
        };
        let headers = config.default_headers();
        if config.base_uri().scheme_str() != Some("https")
            || !headers.get(AUTHORIZATION).is_some_and(|value| {
                value.is_sensitive() && value.as_bytes().starts_with(b"Bearer ")
            })
            || headers.contains_key("x-weft-pair")
            || headers.contains_key("x-weft-remote")
        {
            return Err(CacheError::Invalid(
                "authenticated HTTPS read peer required",
            ));
        }
        Ok(Self(Arc::new(Connection {
            client,
            initial_epoch: next_epoch(),
            denials: Mutex::default(),
            identity: Some(Expected {
                scope,
                node: expected_node_id,
                state: Mutex::new(Verification::Needed(Weak::new())),
            }),
        })))
    }

    /// Bind a process-local read ticket to this peer and hash. Recheck the
    /// epoch before serving it, even if the same hash has been rebound.
    pub fn file_epoch(&self, hash: &str) -> u64 {
        lock(&self.0.denials)
            .get(hash)
            .map_or(self.0.initial_epoch, |access| access.epoch)
    }

    // Only the first denial for a request epoch revokes access. A later
    // response from that epoch must not invalidate a renewed ticket.
    pub(crate) fn deny(&self, hash: &str, epoch: u64) {
        let mut denials = lock(&self.0.denials);
        let current = denials
            .get(hash)
            .map_or(self.0.initial_epoch, |access| access.epoch);
        if current != epoch {
            return;
        }
        denials.insert(
            hash.to_owned(),
            FileAccess {
                epoch: next_epoch(),
                denied: true,
            },
        );
    }

    // Only a live response for the current epoch may restore offline reads.
    pub(crate) fn authorize(&self, hash: &str, epoch: u64) -> FileResult<()> {
        if let Some(access) = lock(&self.0.denials).get_mut(hash) {
            if access.epoch != epoch {
                return Err(revoked());
            }
            access.denied = false;
        }
        Ok(())
    }

    pub(crate) fn cache_allowed(&self, hash: &str, epoch: u64) -> FileResult<bool> {
        let denials = lock(&self.0.denials);
        let Some(access) = denials.get(hash) else {
            return Ok(true);
        };
        if access.epoch != epoch {
            return Err(revoked());
        }
        Ok(!access.denied)
    }

    /// Reuse the mount's authenticated connection without exposing credentials.
    /// Unscoped peers and workspace translations cannot serve daemon reads.
    pub async fn scoped_file(
        &self,
        scope: &PeerScope,
        manifest: Manifest,
        cache: Arc<crate::FileCache>,
    ) -> FileResult<Arc<dyn FileRemote>> {
        if self
            .0
            .identity
            .as_ref()
            .is_none_or(|expected| &expected.scope != scope)
        {
            return Err(ConnectError::permission_denied("read peer scope mismatch").into());
        }
        self.verify().await.map_err(peer_error)?;
        Ok(Arc::new(CachedFile {
            remote: weft_core::files::fixed_file_remote(self.client().clone(), manifest.clone())?,
            epoch: self.file_epoch(&manifest.hash),
            peer: self.clone(),
            cache,
            manifest,
        }))
    }

    pub(crate) fn client(&self) -> &Client {
        &self.0.client
    }

    pub async fn close(&self) {
        self.client().close().await;
    }

    pub(crate) async fn verify(&self) -> CacheResult<()> {
        let Some(expected) = &self.0.identity else {
            return Ok(());
        };
        let attempt = {
            let mut state = lock(&expected.state);
            let Verification::Needed(pending) = &mut *state else {
                return Ok(());
            };
            match pending.upgrade().filter(|cell| cell.get().is_none()) {
                Some(active) => active,
                None => {
                    let next = Arc::new(OnceCell::new());
                    *pending = Arc::downgrade(&next);
                    next
                }
            }
        };
        attempt
            .get_or_init(|| async {
                let identity = weft_core::timeout(
                    ATTEMPT_TIMEOUT,
                    self.client().peer_identity(expected.scope.clone()),
                )
                .await
                .map_err(|_| failure(RouteError::Timeout))?
                .map_err(|error| match error.code {
                    ErrorCode::Unauthenticated => failure(RouteError::Unauthenticated),
                    ErrorCode::PermissionDenied => failure(RouteError::ScopeMismatch),
                    ErrorCode::DeadlineExceeded => failure(RouteError::Timeout),
                    _ => failure(RouteError::Unavailable),
                })?;
                if identity.app_id != expected.scope.app_id
                    || identity.workspace_id != expected.scope.workspace_id
                {
                    return Err(failure(RouteError::ScopeMismatch));
                }
                if identity.node_id != expected.node {
                    return Err(failure(RouteError::NodeMismatch));
                }
                if identity.service_generation.is_empty() {
                    return Err(failure(RouteError::GenerationMismatch));
                }
                *lock(&expected.state) = Verification::Verified;
                Ok(())
            })
            .await
            .clone()
    }
}

pub(crate) fn revoked() -> FileError {
    ConnectError::permission_denied("peer file authorization revoked").into()
}

fn peer_error(error: CacheError) -> FileError {
    match error {
        CacheError::Busy => FileError::Busy,
        CacheError::Closed | CacheError::Cancelled => FileError::Cancelled,
        CacheError::Integrity(message) => FileError::Integrity(message),
        CacheError::Invalid(message) => FileError::Invalid(message),
        CacheError::Http(401 | 403) => ConnectError::permission_denied("peer read denied").into(),
        CacheError::Source(ref source) if let FileError::Remote(error) = source.as_ref() => {
            error.clone().into()
        }
        _ => ConnectError::unavailable("peer read failed").into(),
    }
}

struct CachedFile {
    remote: Arc<dyn FileRemote>,
    peer: ReadPeer,
    epoch: u64,
    cache: Arc<crate::FileCache>,
    manifest: Manifest,
}

impl CachedFile {
    fn checked<T>(&self, result: FileResult<T>) -> FileResult<T> {
        let value = result.inspect_err(|error| {
            if crate::types::file_denied(error) {
                self.peer.deny(&self.manifest.hash, self.epoch);
            }
        })?;
        self.peer.authorize(&self.manifest.hash, self.epoch)?;
        Ok(value)
    }
}

impl FileRemote for CachedFile {
    fn manifest<'a>(
        &'a self,
        hash: &'a str,
    ) -> futures::future::BoxFuture<'a, FileResult<Manifest>> {
        Box::pin(async move {
            self.peer.cache_allowed(&self.manifest.hash, self.epoch)?;
            self.checked(self.remote.manifest(hash).await)
        })
    }

    fn manifest_page<'a>(
        &'a self,
        hash: &'a str,
        start: u64,
    ) -> futures::future::BoxFuture<'a, FileResult<ManifestPage>> {
        Box::pin(async move {
            self.manifest(hash).await?;
            let page = self.checked(self.remote.manifest_page(hash, start).await)?;
            page.validate(&self.manifest, start)?;
            Ok(page)
        })
    }

    fn chunk<'a>(
        &'a self,
        hash: &'a str,
        index: u64,
    ) -> futures::future::BoxFuture<'a, FileResult<Vec<u8>>> {
        Box::pin(async move {
            let len = self.manifest.chunk_len(index)?;
            // A warm mount cache is never authority to serve this peer's bytes.
            let page = self.manifest_page(hash, index).await?;
            let start = index * CHUNK_SIZE as u64;
            let cache = self.cache.clone();
            let manifest = self.manifest.clone();
            let peer = self.peer.clone();
            let reader = tokio::task::spawn_blocking(move || cache.open_remote(manifest, peer, 60))
                .await?
                .map_err(peer_error)?;
            let bytes = reader
                .read_at(
                    start,
                    start + len as u64,
                    crate::Priority::Foreground,
                    weft_core::CancellationToken::new(),
                )
                .map_err(peer_error)?
                .wait()
                .await
                .map_err(peer_error)?;
            if bytes.as_slice().len() != len
                || page.chunk_hashes.first() != Some(blake3::hash(bytes.as_slice()).as_bytes())
            {
                return Err(FileError::Integrity("cached peer chunk mismatch"));
            }
            let data = bytes.as_slice().to_vec();
            self.peer.cache_allowed(&self.manifest.hash, self.epoch)?;
            Ok(data)
        })
    }
}

// Keep the normal file RPC error surface and carry the local, redacted route
// cause. A peer denying a read must not poison an otherwise healthy mount.
fn failure(reason: RouteError) -> CacheError {
    let error = match reason {
        RouteError::Unauthenticated => {
            ConnectError::unauthenticated("read peer authentication failed")
        }
        RouteError::ScopeMismatch | RouteError::NodeMismatch | RouteError::GenerationMismatch => {
            ConnectError::permission_denied("read peer identity rejected")
        }
        RouteError::Timeout => ConnectError::deadline_exceeded("read peer identity timed out"),
        _ => ConnectError::unavailable("read peer identity unavailable"),
    };
    FileError::Remote(error.with_source(IdentifyFailure(reason))).into()
}

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub(crate) struct IdentifyFailure(pub RouteError);
