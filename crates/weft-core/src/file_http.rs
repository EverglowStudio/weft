//! Bounded, read-only CAS HTTP data plane; authenticated Rust Connect OpenRead issues tickets.
#![cfg(not(target_arch = "wasm32"))]

pub use crate::file_reads::ReadTicket;
use crate::files::{
    CHUNK_SIZE, FileError, FileReader, FileRemote, FileResult, FileStore, Manifest,
    ScopedFileSource, validate_hash,
};
use bytes::Bytes;
use connectrpc::ConnectRpcBody;
use http::{HeaderMap, Method, Request, Response, StatusCode, header};
use http_body::{Body, Frame, SizeHint};
use http_body_util::{BodyExt, Empty, combinators::UnsyncBoxBody};
use std::{
    collections::HashMap,
    convert::Infallible,
    future::Future,
    io,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use subtle::ConstantTimeEq;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

const CAP_DOMAIN: &[u8] = b"weft.file_http.cap.v1";
const SCOPED_CAP_DOMAIN: &[u8] = b"weft.file_http.cap.scoped.v1";

pub const FILE_HTTP_PREFIX: &str = "/weft/files/";
pub const MAX_READ_TTL: Duration = Duration::from_secs(300);
pub const MAX_READ_TICKETS: usize = 1024;
pub const MAX_HTTP_READERS: usize = 16;

pub type FileHttpBody = UnsyncBoxBody<Bytes, FileError>;

/// Live per-request revalidation hook for issued HTTP read tickets.
/// Called on every GET/HEAD request with `(hash, bound_scope)`; returning `false`
/// immediately revokes the ticket and responds `403 Forbidden`.
pub type TicketAuthorizer =
    Arc<dyn Fn(&str, Option<&str>) -> Pin<Box<dyn Future<Output = bool> + Send>> + Send + Sync>;

/// Live per-request canonical scope resolver for stateless signed HTTP read tickets.
/// Called on every GET/HEAD request with `hash`; returns the current canonical
/// authorization scope string (or `None` if `hash` is not currently authorized),
/// which is authenticated into the keyed-BLAKE3 ticket MAC under `SCOPED_CAP_DOMAIN`.
pub type TicketScopeResolver =
    Arc<dyn Fn(&str) -> Pin<Box<dyn Future<Output = Option<String>> + Send>> + Send + Sync>;

struct Capability {
    hash: String,
    // Only GET/HEAD are allowed; the capability grants no other methods or blobs.
    expires: Instant,
    scope: Option<String>,
}

#[derive(Clone)]
pub struct FileHttp {
    store: FileStore,
    tickets: Arc<Mutex<HashMap<String, Capability>>>,
    readers: Arc<Semaphore>,
    closing: Arc<AtomicBool>,
    validator: Option<TicketAuthorizer>,
    source: Option<ScopedFileSource>,
    signing_key: Option<[u8; 32]>,
    scope_resolver: Option<TicketScopeResolver>,
}

impl FileHttp {
    /// Create once per listener/namespace; OpenRead and the HTTP handler use clones of this instance.
    pub fn new(store: FileStore) -> Self {
        Self {
            store,
            tickets: Arc::new(Mutex::new(HashMap::new())),
            readers: Arc::new(Semaphore::new(MAX_HTTP_READERS)),
            closing: Arc::new(AtomicBool::new(false)),
            source: None,
            validator: None,
            signing_key: None,
            scope_resolver: None,
        }
    }

    /// Create an instance that issues and validates stateless keyed-BLAKE3 read capabilities
    /// shareable across hosts holding the same 32-byte signing key.
    pub fn with_signing_key(store: FileStore, key: [u8; 32]) -> Self {
        Self {
            store,
            tickets: Arc::new(Mutex::new(HashMap::new())),
            readers: Arc::new(Semaphore::new(MAX_HTTP_READERS)),
            closing: Arc::new(AtomicBool::new(false)),
            source: None,
            validator: None,
            signing_key: Some(key),
            scope_resolver: None,
        }
    }

    /// Create an instance that issues and validates stateless keyed-BLAKE3 read capabilities
    /// bound to a live canonical authorization scope resolved on every GET/HEAD request.
    /// Tickets use a distinct MAC domain from unscoped signed tickets and never fall back
    /// to unscoped verification.
    pub fn with_signing_key_and_scope_resolver(
        store: FileStore,
        key: [u8; 32],
        scope_resolver: TicketScopeResolver,
    ) -> Self {
        Self {
            store,
            tickets: Arc::new(Mutex::new(HashMap::new())),
            readers: Arc::new(Semaphore::new(MAX_HTTP_READERS)),
            closing: Arc::new(AtomicBool::new(false)),
            source: None,
            validator: None,
            signing_key: Some(key),
            scope_resolver: Some(scope_resolver),
        }
    }

    /// Create a `FileHttp` that revalidates every GET/HEAD request against live authorization state.
    pub fn with_ticket_authorizer(store: FileStore, validator: TicketAuthorizer) -> Self {
        Self {
            store,
            tickets: Arc::new(Mutex::new(HashMap::new())),
            readers: Arc::new(Semaphore::new(MAX_HTTP_READERS)),
            closing: Arc::new(AtomicBool::new(false)),
            source: None,
            validator: Some(validator),
            signing_key: None,
            scope_resolver: None,
        }
    }

    /// Only server-generated, live-revalidated scopes may select a peer.
    pub fn with_scoped_source(
        store: FileStore,
        validator: TicketAuthorizer,
        source: ScopedFileSource,
    ) -> Self {
        Self {
            source: Some(source),
            ..Self::with_ticket_authorizer(store, validator)
        }
    }

    pub(crate) async fn source(
        &self,
        hash: &str,
        scope: Option<&str>,
    ) -> FileResult<Option<Arc<dyn FileRemote>>> {
        match &self.source {
            Some(resolve) => {
                resolve(hash, scope.ok_or(FileError::Invalid("missing file scope"))?).await
            }
            None => Ok(None),
        }
    }

    async fn open(
        &self,
        hash: &str,
        scope: Option<&str>,
        permit: OwnedSemaphorePermit,
    ) -> FileResult<PinnedReader> {
        if let Some(remote) = self.source(hash, scope).await? {
            let manifest = remote.manifest(hash).await?;
            return Ok(PinnedReader {
                reader: Reader::Peer(remote, manifest),
                _permit: permit,
            });
        }
        let store = self.store.clone();
        let hash = hash.to_owned();
        tokio::task::spawn_blocking(move || {
            Ok(PinnedReader {
                reader: Reader::Local(store.open_reader(&hash)?),
                _permit: permit,
            })
        })
        .await?
    }

    pub(crate) fn store(&self) -> FileStore {
        self.store.clone()
    }

    /// Immediately invalidate all issued read tickets for `hash` (for example after deletion or revocation).
    ///
    /// Returns `Err(FileError::Invalid(_))` for stateless signed ticket issuers, which require a
    /// durable revocation epoch rather than in-memory ticket eviction.
    pub fn revoke_hash(&self, hash: &str) -> FileResult<()> {
        if self.signing_key.is_some() {
            return Err(FileError::Invalid(
                "stateless signed read tickets require durable revocation epoch",
            ));
        }
        let mut tickets = self
            .tickets
            .lock()
            .map_err(|_| FileError::Invalid("ticket registry unavailable"))?;
        tickets.retain(|_, value| value.hash != hash);
        Ok(())
    }

    /// Immediately invalidate all issued read tickets bound to `scope`.
    ///
    /// Returns `Err(FileError::Invalid(_))` for stateless signed ticket issuers, which require a
    /// durable revocation epoch rather than in-memory ticket eviction.
    pub fn revoke_scope(&self, scope: &str) -> FileResult<()> {
        if self.signing_key.is_some() {
            return Err(FileError::Invalid(
                "stateless signed read tickets require durable revocation epoch",
            ));
        }
        let mut tickets = self
            .tickets
            .lock()
            .map_err(|_| FileError::Invalid("ticket registry unavailable"))?;
        tickets.retain(|_, value| value.scope.as_deref() != Some(scope));
        Ok(())
    }

    /// Stop issuing new read tickets and reject new HTTP/body reads while in-flight reads drain.
    pub fn begin_close(&self) {
        self.closing.store(true, Ordering::Release);
        if let Ok(mut tickets) = self.tickets.lock() {
            tickets.clear();
        }
    }

    /// Wait until every in-flight blocking CAS reader and permit has finished and released its pin.
    pub async fn drain(&self) {
        self.begin_close();
        let _all = self.readers.acquire_many(MAX_HTTP_READERS as u32).await;
    }

    /// Current idle reader capacity (`MAX_HTTP_READERS` once all in-flight CAS reads have drained).
    pub fn available_readers(&self) -> usize {
        self.readers.available_permits()
    }

    /// Only call from a Rust OpenRead handler after authentication and blob authorization.
    /// Unsigned tickets are memory-only and expire on restart; signed tickets are stateless and
    /// remain valid across hosts sharing the same signing key until `expires_unix_ms`.
    pub async fn issue_read(&self, hash: &str, ttl: Duration) -> FileResult<ReadTicket> {
        self.issue_read_scoped(hash, ttl, None).await
    }

    /// Issue a read ticket bound to an opaque authorization `scope` (e.g. workspace ID) that is
    /// passed to `TicketAuthorizer` on every GET/HEAD request and can be revoked via `revoke_scope`.
    pub async fn issue_read_scoped(
        &self,
        hash: &str,
        ttl: Duration,
        scope: Option<String>,
    ) -> FileResult<ReadTicket> {
        if self.closing.load(Ordering::Acquire) {
            return Err(FileError::Busy);
        }
        validate_hash(hash)?;
        if ttl.is_zero() || ttl > MAX_READ_TTL {
            return Err(FileError::Invalid("read ticket TTL must be in (0, 300s]"));
        }
        if self.signing_key.is_some() && self.scope_resolver.is_some() && scope.is_none() {
            return Err(FileError::Invalid(
                "scoped signed read ticket requires authorization scope",
            ));
        }
        let permit = self
            .readers
            .clone()
            .try_acquire_owned()
            .map_err(|_| FileError::Busy)?;
        let manifest = self
            .open(hash, scope.as_deref(), permit)
            .await?
            .manifest()
            .clone();
        if self.closing.load(Ordering::Acquire) {
            return Err(FileError::Busy);
        }
        let expires_unix_ms = SystemTime::now()
            .checked_add(ttl)
            .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
            .and_then(|time| u64::try_from(time.as_millis()).ok())
            .ok_or(FileError::Invalid("read ticket clock unavailable"))?;
        let token = if let Some(key) = &self.signing_key {
            let random_hex = crate::random_secret_hex()
                .map_err(|_| FileError::Invalid("read ticket randomness unavailable"))?;
            let random_bytes = decode_hex_32(&random_hex)
                .ok_or(FileError::Invalid("read ticket randomness unavailable"))?;
            let mut nonce = [0u8; 8];
            nonce.copy_from_slice(&random_bytes[..8]);
            if self.scope_resolver.is_some() {
                let bound_scope = scope.as_deref().ok_or(FileError::Invalid(
                    "scoped signed read ticket requires authorization scope",
                ))?;
                sign_scoped_ticket_token(key, &manifest.hash, expires_unix_ms, &nonce, bound_scope)
            } else {
                sign_ticket_token(key, &manifest.hash, expires_unix_ms, &nonce)
            }
        } else {
            let mut tickets = self
                .tickets
                .lock()
                .map_err(|_| FileError::Invalid("ticket registry unavailable"))?;
            let now = Instant::now();
            tickets.retain(|_, value| value.expires > now);
            if tickets.len() >= MAX_READ_TICKETS {
                return Err(FileError::Busy);
            }
            let token = loop {
                let token = crate::random_secret_hex()
                    .map_err(|_| FileError::Invalid("read ticket randomness unavailable"))?;
                if !tickets.contains_key(&token) {
                    break token;
                }
            };
            tickets.insert(
                token.clone(),
                Capability {
                    hash: manifest.hash.clone(),
                    expires: now + ttl,
                    scope,
                },
            );
            token
        };
        Ok(ReadTicket {
            path: format!("{FILE_HTTP_PREFIX}{}?cap={token}", manifest.hash),
            etag: etag(&manifest.hash),
            hash: manifest.hash,
            size: manifest.size,
            expires_unix_ms,
        })
    }

    /// B need not be collected or decoded; GET/HEAD request bodies are not read into memory.
    pub async fn handle<B>(&self, request: Request<B>) -> Response<FileHttpBody> {
        if self.closing.load(Ordering::Acquire) {
            return empty(StatusCode::SERVICE_UNAVAILABLE);
        }
        let (parts, _) = request.into_parts();
        let Some(hash) = parts.uri.path().strip_prefix(FILE_HTTP_PREFIX) else {
            return empty(StatusCode::NOT_FOUND);
        };
        if validate_hash(hash).is_err() {
            return empty(StatusCode::BAD_REQUEST);
        }
        let Some(token) = parts
            .uri
            .query()
            .and_then(|query| query.strip_prefix("cap="))
        else {
            return empty(StatusCode::FORBIDDEN);
        };
        // Do not decode paths or percent escapes, or accept duplicate or extra parameters; reject aliases and traversal.
        if token.len() != 64
            || !token
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return empty(StatusCode::FORBIDDEN);
        }
        let (expires, scope) = match self.authorize(token, hash).await {
            Some(found) => found,
            None => return empty(StatusCode::FORBIDDEN),
        };
        if let Some(validator) = &self.validator
            && !(validator)(hash, scope.as_deref()).await
        {
            if let Ok(mut tickets) = self.tickets.lock() {
                tickets.remove(token);
            }
            return empty(StatusCode::FORBIDDEN);
        }
        if parts.method != Method::GET && parts.method != Method::HEAD {
            let mut response = empty(StatusCode::METHOD_NOT_ALLOWED);
            response
                .headers_mut()
                .insert(header::ALLOW, "GET, HEAD".parse().unwrap());
            return response;
        }
        let permit = match self.readers.clone().try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => return empty(StatusCode::SERVICE_UNAVAILABLE),
        };
        if self.closing.load(Ordering::Acquire) {
            return empty(StatusCode::SERVICE_UNAVAILABLE);
        }
        let reader = match self.open(hash, scope.as_deref(), permit).await {
            Ok(reader) => reader,
            Err(FileError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {
                return empty(StatusCode::NOT_FOUND);
            }
            Err(FileError::Remote(error)) => {
                return empty(match error.code {
                    connectrpc::ErrorCode::PermissionDenied
                    | connectrpc::ErrorCode::Unauthenticated => StatusCode::FORBIDDEN,
                    connectrpc::ErrorCode::NotFound => StatusCode::NOT_FOUND,
                    _ => StatusCode::BAD_GATEWAY,
                });
            }
            _ => return empty(StatusCode::INTERNAL_SERVER_ERROR),
        };
        if expires <= Instant::now() {
            return empty(StatusCode::FORBIDDEN);
        }
        let size = reader.manifest().size;
        let tag = etag(&reader.manifest().hash);
        let mut response = empty(StatusCode::OK);
        let headers = response.headers_mut();
        headers.insert(header::ETAG, tag.parse().unwrap());
        headers.insert(header::ACCEPT_RANGES, "bytes".parse().unwrap());
        headers.insert(
            header::CONTENT_TYPE,
            "application/octet-stream".parse().unwrap(),
        );

        // Evaluate preconditions before Range; If-Match uses strong comparison, If-None-Match uses weak comparison.
        if parts.headers.contains_key(header::IF_MATCH)
            && !matches_etag(&parts.headers, header::IF_MATCH, &tag, false)
        {
            *response.status_mut() = StatusCode::PRECONDITION_FAILED;
            return response;
        }
        if matches_etag(&parts.headers, header::IF_NONE_MATCH, &tag, true) {
            *response.status_mut() = StatusCode::NOT_MODIFIED;
            return response;
        }
        let range = if parts.method == Method::GET && if_range_matches(&parts.headers, &tag) {
            parse_range(&parts.headers, size)
        } else {
            Ok(None)
        };
        let (start, end) = match range {
            Ok(Some((start, end))) => {
                *response.status_mut() = StatusCode::PARTIAL_CONTENT;
                response.headers_mut().insert(
                    header::CONTENT_RANGE,
                    format!("bytes {start}-{}/{size}", end - 1).parse().unwrap(),
                );
                (start, end)
            }
            Ok(None) => (0, size),
            Err(status) => {
                *response.status_mut() = status;
                if status == StatusCode::RANGE_NOT_SATISFIABLE {
                    response.headers_mut().insert(
                        header::CONTENT_RANGE,
                        format!("bytes */{size}").parse().unwrap(),
                    );
                }
                response
                    .headers_mut()
                    .insert(header::CONTENT_LENGTH, "0".parse().unwrap());
                return response;
            }
        };
        response.headers_mut().insert(
            header::CONTENT_LENGTH,
            (end - start).to_string().parse().unwrap(),
        );
        if parts.method == Method::GET && start < end {
            *response.body_mut() = FileBody {
                reader: Some(reader),
                pending: None,
                closing: self.closing.clone(),
                position: start,
                end,
            }
            .boxed_unsync();
        }
        response
    }

    async fn authorize(&self, token: &str, hash: &str) -> Option<(Instant, Option<String>)> {
        if let Some(key) = &self.signing_key {
            let raw = decode_hex_32(token)?;
            let expires_be: [u8; 8] = raw[..8].try_into().ok()?;
            let nonce: [u8; 8] = raw[8..16].try_into().ok()?;
            let provided_mac = &raw[16..32];
            let now_instant = Instant::now();
            let expires_unix_ms = u64::from_be_bytes(expires_be);
            let now_unix_ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .ok()
                .and_then(|duration| u64::try_from(duration.as_millis()).ok())?;
            let max_expires_unix_ms = now_unix_ms.saturating_add(MAX_READ_TTL.as_millis() as u64);
            if expires_unix_ms <= now_unix_ms || expires_unix_ms > max_expires_unix_ms {
                return None;
            }
            let remaining = Duration::from_millis(expires_unix_ms - now_unix_ms);
            let expires = now_instant.checked_add(remaining)?;
            if let Some(resolver) = &self.scope_resolver {
                let scope = (resolver)(hash).await?;
                let expected_mac = scoped_cap_mac(key, hash, &expires_be, &nonce, &scope);
                if !bool::from(provided_mac.ct_eq(&expected_mac)) {
                    return None;
                }
                return Some((expires, Some(scope)));
            }
            let expected_mac = cap_mac(key, hash, &expires_be, &nonce);
            if !bool::from(provided_mac.ct_eq(&expected_mac)) {
                return None;
            }
            return Some((expires, None));
        }
        let mut tickets = self.tickets.lock().ok()?;
        let now = Instant::now();
        tickets.retain(|_, value| value.expires > now);
        let capability = tickets.get(token)?;
        (capability.hash == hash).then(|| (capability.expires, capability.scope.clone()))
    }
}

fn cap_mac(key: &[u8; 32], hash: &str, expires_be: &[u8; 8], nonce: &[u8; 8]) -> [u8; 16] {
    let mut hasher = blake3::Hasher::new_keyed(key);
    hasher.update(CAP_DOMAIN);
    hasher.update(hash.as_bytes());
    hasher.update(expires_be);
    hasher.update(nonce);
    let mut mac = [0u8; 16];
    mac.copy_from_slice(&hasher.finalize().as_bytes()[..16]);
    mac
}

fn scoped_cap_mac(
    key: &[u8; 32],
    hash: &str,
    expires_be: &[u8; 8],
    nonce: &[u8; 8],
    scope: &str,
) -> [u8; 16] {
    let mut hasher = blake3::Hasher::new_keyed(key);
    hasher.update(SCOPED_CAP_DOMAIN);
    hasher.update(hash.as_bytes());
    hasher.update(expires_be);
    hasher.update(nonce);
    hasher.update(scope.as_bytes());
    let mut mac = [0u8; 16];
    mac.copy_from_slice(&hasher.finalize().as_bytes()[..16]);
    mac
}

fn sign_ticket_token(key: &[u8; 32], hash: &str, expires_unix_ms: u64, nonce: &[u8; 8]) -> String {
    let expires_be = expires_unix_ms.to_be_bytes();
    let mac = cap_mac(key, hash, &expires_be, nonce);
    encode_signed_token(&expires_be, nonce, &mac)
}

fn sign_scoped_ticket_token(
    key: &[u8; 32],
    hash: &str,
    expires_unix_ms: u64,
    nonce: &[u8; 8],
    scope: &str,
) -> String {
    let expires_be = expires_unix_ms.to_be_bytes();
    let mac = scoped_cap_mac(key, hash, &expires_be, nonce, scope);
    encode_signed_token(&expires_be, nonce, &mac)
}

fn encode_signed_token(expires_be: &[u8; 8], nonce: &[u8; 8], mac: &[u8; 16]) -> String {
    let mut raw = [0u8; 32];
    raw[..8].copy_from_slice(expires_be);
    raw[8..16].copy_from_slice(nonce);
    raw[16..32].copy_from_slice(mac);
    encode_hex_32(&raw)
}

fn encode_hex_32(bytes: &[u8; 32]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(64);
    for &byte in bytes {
        out.push(HEX[usize::from(byte >> 4)] as char);
        out.push(HEX[usize::from(byte & 0x0f)] as char);
    }
    out
}

fn decode_hex_32(token: &str) -> Option<[u8; 32]> {
    let bytes = token.as_bytes();
    if bytes.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    let (pairs, _) = bytes.as_chunks::<2>();
    for (slot, pair) in out.iter_mut().zip(pairs) {
        let hi = decode_hex_nibble(pair[0])?;
        let lo = decode_hex_nibble(pair[1])?;
        *slot = (hi << 4) | lo;
    }
    Some(out)
}

fn decode_hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    }
}

pub fn service(
    files: FileHttp,
) -> tower::util::BoxCloneService<Request<hyper::body::Incoming>, Response<FileHttpBody>, Infallible>
{
    tower::util::BoxCloneService::new(tower::service_fn(move |request| {
        let files = files.clone();
        async move { Ok(files.handle(request).await) }
    }))
}

/// Use response.map(connect_body) in the Connect branch of the same hyper/tower listener.
pub fn connect_body(body: ConnectRpcBody) -> FileHttpBody {
    body.map_err(|never| -> FileError { match never {} })
        .boxed_unsync()
}

fn empty(status: StatusCode) -> Response<FileHttpBody> {
    let body = Empty::<Bytes>::new()
        .map_err(|never| -> FileError { match never {} })
        .boxed_unsync();
    let mut response = Response::new(body);
    *response.status_mut() = status;
    let headers = response.headers_mut();
    headers.insert(header::CACHE_CONTROL, "private, no-store".parse().unwrap());
    headers.insert("referrer-policy", "no-referrer".parse().unwrap());
    headers.insert("x-content-type-options", "nosniff".parse().unwrap());
    response
}

fn etag(hash: &str) -> String {
    format!("\"{hash}\"")
}

fn matches_etag(headers: &HeaderMap, name: header::HeaderName, tag: &str, weak: bool) -> bool {
    headers.get_all(name).iter().any(|value| {
        let Ok(mut value) = value.to_str() else {
            return false;
        };
        if value.trim() == "*" {
            return true;
        }
        // Opaque ETag values may contain commas, so split(',') is not sufficient.
        while !value.trim().is_empty() {
            value = value.trim_start();
            let is_weak = value.starts_with("W/");
            if is_weak {
                value = &value[2..];
            }
            let Some(rest) = value.strip_prefix('"') else {
                return false;
            };
            let Some(end) = rest.find('"') else {
                return false;
            };
            let candidate = &value[..end + 2];
            let matched = (weak || !is_weak) && candidate == tag;
            value = value[end + 2..].trim_start();
            if !value.is_empty() {
                let Some(rest) = value.strip_prefix(',') else {
                    return false;
                };
                value = rest;
            }
            if matched {
                return true;
            }
        }
        false
    })
}

fn if_range_matches(headers: &HeaderMap, tag: &str) -> bool {
    let mut values = headers.get_all(header::IF_RANGE).iter();
    let Some(value) = values.next() else {
        return true;
    };
    // No Last-Modified is provided; dates, weak ETags, and unknown validators produce a full 200 response.
    values.next().is_none() && value.to_str().is_ok_and(|value| value.trim() == tag)
}

fn parse_range(headers: &HeaderMap, size: u64) -> Result<Option<(u64, u64)>, StatusCode> {
    let mut values = headers.get_all(header::RANGE).iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    // Multipart is not implemented; ignore duplicate Range headers or multiple ranges and return the full representation.
    if values.next().is_some() {
        return Ok(None);
    }
    let value = value.to_str().map_err(|_| StatusCode::BAD_REQUEST)?.trim();
    let Some((unit, range)) = value.split_once('=') else {
        return Err(StatusCode::BAD_REQUEST);
    };
    if !unit.eq_ignore_ascii_case("bytes") || range.contains(',') {
        return Ok(None);
    }
    let Some((start, end)) = range.split_once('-') else {
        return Err(StatusCode::BAD_REQUEST);
    };
    let (start, end) = if start.is_empty() {
        let suffix = decimal(end)?;
        if suffix == 0 {
            return Err(StatusCode::RANGE_NOT_SATISFIABLE);
        }
        (size.saturating_sub(suffix), size)
    } else {
        let start = decimal(start)?;
        let end = if end.is_empty() {
            size
        } else {
            let last = decimal(end)?;
            if last < start {
                return Err(StatusCode::BAD_REQUEST);
            }
            last.saturating_add(1).min(size)
        };
        (start, end)
    };
    // End is clamped to size, so this rejects both empty and out-of-bounds ranges.
    if start >= end {
        return Err(StatusCode::RANGE_NOT_SATISFIABLE);
    }
    Ok(Some((start, end)))
}

fn decimal(value: &str) -> Result<u64, StatusCode> {
    if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
        return Err(StatusCode::BAD_REQUEST);
    }
    // Unsigned decimal values have no fixed digit limit; oversized ends/suffixes are valid, but oversized starts are unsatisfiable.
    Ok(value.bytes().fold(0u64, |n, digit| {
        n.saturating_mul(10).saturating_add(u64::from(digit - b'0'))
    }))
}

enum Reader {
    Local(FileReader),
    Peer(Arc<dyn FileRemote>, Manifest),
}

struct PinnedReader {
    reader: Reader,
    _permit: OwnedSemaphorePermit,
}

impl PinnedReader {
    fn manifest(&self) -> &Manifest {
        match &self.reader {
            Reader::Local(reader) => reader.manifest(),
            Reader::Peer(_, manifest) => manifest,
        }
    }

    async fn read(mut self, start: u64, end: u64) -> FileResult<(Self, Bytes)> {
        if let Reader::Peer(remote, manifest) = &self.reader {
            let index = start / CHUNK_SIZE as u64;
            let base = index * CHUNK_SIZE as u64;
            let data = remote.chunk(&manifest.hash, index).await?;
            if data.len() != manifest.chunk_len(index)? {
                return Err(FileError::Integrity("peer chunk length"));
            }
            let range = (start - base) as usize..(end - base).min(data.len() as u64) as usize;
            return Ok((self, Bytes::from(data).slice(range)));
        }
        tokio::task::spawn_blocking(move || {
            let Reader::Local(reader) = &mut self.reader else {
                unreachable!()
            };
            let data = reader.read_at(start, end)?;
            Ok((self, data))
        })
        .await?
    }
}

type ReadTask = futures::future::BoxFuture<'static, FileResult<(PinnedReader, Bytes)>>;
struct FileBody {
    reader: Option<PinnedReader>,
    pending: Option<ReadTask>,
    closing: Arc<AtomicBool>,
    position: u64,
    end: u64,
}

impl Body for FileBody {
    type Data = Bytes;
    type Error = FileError;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, FileError>>> {
        let this = self.get_mut();
        if this.position == this.end {
            return Poll::Ready(None);
        }
        if this.pending.is_none() {
            if this.closing.load(Ordering::Acquire) {
                this.reader = None;
                this.position = this.end;
                return Poll::Ready(Some(Err(FileError::Busy)));
            }
            let reader = this.reader.take().expect("active body owns reader");
            this.pending = Some(Box::pin(reader.read(this.position, this.end)));
        }
        let result = std::task::ready!(this.pending.as_mut().unwrap().as_mut().poll(cx));
        this.pending = None;
        match result {
            Ok((reader, bytes)) => {
                this.position += bytes.len() as u64;
                if this.position < this.end {
                    this.reader = Some(reader);
                }
                Poll::Ready(Some(Ok(Frame::data(bytes))))
            }
            Err(error) => {
                this.position = this.end;
                Poll::Ready(Some(Err(error)))
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.position == self.end
    }
    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.end - self.position)
    }
}
