//! Explicitly paired HTTPS and Bearer-authenticated loopback HTTP share authorization dispatch.
use crate::{
    file_http::{self, FILE_HTTP_PREFIX, FileHttp, FileHttpBody},
    rpc::Handler,
    service::Owner,
};
use bytes::Bytes;
use connectrpc::{
    ConnectError, ConnectRpcBody,
    client::{ClientConfig, HttpClient},
};
use http::{HeaderValue, Method, StatusCode, header};
use http_body_util::Full;
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    service::TowerToHyperService,
};
use rust_runtime::CancellationToken;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use std::{convert::Infallible, io, sync::Arc, time::Duration};
use subtle::ConstantTimeEq;
use tokio::{net::TcpListener, task::JoinSet};
use tower::Service;

const FILE_ALLOWED_HEADERS: &str = "range, if-range, if-none-match, if-match";

const ALLOWED_HEADERS: &str = "authorization, content-type, connect-protocol-version, connect-timeout-ms, connect-accept-encoding, connect-content-encoding, x-weft-account-capability";

/// Configuration does not expose certificate private keys or bearer tokens; certificates and tokens must be paired out of band.
#[derive(Clone)]
pub struct LanConfig {
    tls: Arc<rustls::ServerConfig>,
    access: AccessConfig,
}

/// A shared access boundary for TLS and authenticated loopback; loopback can serve an HTTPS reverse proxy or SSH tunnel.
/// Do not implement Debug, to keep bearer credentials out of logs.
#[derive(Clone)]
pub struct AccessConfig {
    token: Arc<str>,
    files: Option<LanFileAccess>,
}

/// Authorized CAS file access mounted on an authenticated LAN or loopback listener.
///
/// Every `FileService` RPC (`Manifest`, `ManifestPage`, `DownloadChunk`, `OpenRead`)
/// invokes `authorize` before touching CAS, and every `FileHttp` GET/HEAD ticket read
/// revalidates live authorization through `http`'s configured `TicketAuthorizer`.
#[derive(Clone)]
pub struct LanFileAccess {
    store: crate::files::FileStore,
    http: FileHttp,
    authorize: crate::files::FileScopeAuthorizer,
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct BoundWorkspaceTicketScope {
    app_id: String,
    workspace_id: String,
    space_epoch: String,
    lineage: Vec<(String, u64)>,
}

impl LanFileAccess {
    /// Bind LAN/loopback file serving strictly to one `(app_id, workspace_id)` space on `owner`.
    ///
    /// Both `FileService` RPCs and `FileHttp` GET/HEAD ticket reads verify live that
    /// `owner` currently holds a live authorized Ready `File` Item lineage for the requested
    /// hash (including source lineage for derived media outputs) and that no bound lineage
    /// hash has experienced a revocation epoch bump since ticket issuance. Empty or invalid
    /// space components fail closed and deny every request and ticket.
    pub fn for_workspace(
        store: crate::files::FileStore,
        owner: Arc<Owner>,
        app_id: impl Into<String>,
        workspace_id: impl Into<String>,
    ) -> Self {
        let space = crate::items::ItemSpaceKey {
            app_id: app_id.into(),
            workspace_id: workspace_id.into(),
        };
        let valid_space =
            valid_space_component(&space.app_id) && valid_space_component(&space.workspace_id);
        let authorize = workspace_file_authorizer(owner.clone(), space.clone(), valid_space);

        let ticket_owner = owner;
        let ticket_space = space;
        let ticket_authorizer: crate::file_http::TicketAuthorizer =
            Arc::new(move |hash, bound_scope| {
                let owner = ticket_owner.clone();
                let space = ticket_space.clone();
                let parsed = if valid_space {
                    bound_scope
                        .and_then(|raw| serde_json::from_str::<BoundWorkspaceTicketScope>(raw).ok())
                } else {
                    None
                };
                let hash = hash.to_owned();
                Box::pin(async move {
                    let Some(bound) = parsed else {
                        return false;
                    };
                    if bound.app_id != space.app_id || bound.workspace_id != space.workspace_id {
                        return false;
                    }
                    let expected = crate::items::FileHashAuthorization {
                        space_epoch: bound.space_epoch,
                        lineage: bound.lineage,
                    };
                    owner
                        .verify_file_hash_authorization(space, hash, expected)
                        .await
                        .unwrap_or(false)
                })
            });

        Self::with_authorizers(store, authorize, ticket_authorizer)
    }

    /// Bind LAN/loopback file serving strictly to one `(app_id, workspace_id)` space on `owner`
    /// using a server-only signing key shared across rolling host generations.
    ///
    /// Never derive `signing_key` from the client bearer token. Every `FileHttp` GET/HEAD
    /// request resolves the live canonical workspace authorization witness (including derived
    /// lineage and per-hash revocation epochs) and authenticates it into the keyed-BLAKE3
    /// capability MAC. Empty or invalid space components fail closed.
    pub fn for_workspace_with_signing_key(
        store: crate::files::FileStore,
        owner: Arc<Owner>,
        app_id: impl Into<String>,
        workspace_id: impl Into<String>,
        signing_key: [u8; 32],
    ) -> Self {
        let space = crate::items::ItemSpaceKey {
            app_id: app_id.into(),
            workspace_id: workspace_id.into(),
        };
        let valid_space =
            valid_space_component(&space.app_id) && valid_space_component(&space.workspace_id);
        let authorize = workspace_file_authorizer(owner.clone(), space.clone(), valid_space);

        let resolver_owner = owner;
        let resolver_space = space;
        let scope_resolver: crate::file_http::TicketScopeResolver = Arc::new(move |hash| {
            let owner = resolver_owner.clone();
            let space = resolver_space.clone();
            let hash = hash.to_owned();
            Box::pin(async move {
                if !valid_space || crate::files::validate_hash(&hash).is_err() {
                    return None;
                }
                let auth = owner
                    .authorize_ready_file_hash(space.clone(), hash)
                    .await
                    .ok()??;
                encode_workspace_ticket_scope(&space, auth).ok()
            })
        });

        Self {
            http: FileHttp::with_signing_key_and_scope_resolver(
                store.clone(),
                signing_key,
                scope_resolver,
            ),
            store,
            authorize,
        }
    }

    /// Construct authorized LAN/loopback file access with explicit `FileScopeAuthorizer`
    /// and `TicketAuthorizer` hooks. Both `FileService` RPCs and `FileHttp` GET/HEAD
    /// ticket reads enforce their respective authorizers before touching CAS.
    pub fn with_authorizers(
        store: crate::files::FileStore,
        authorize: crate::files::FileScopeAuthorizer,
        ticket_authorizer: crate::file_http::TicketAuthorizer,
    ) -> Self {
        Self {
            http: FileHttp::with_ticket_authorizer(store.clone(), ticket_authorizer),
            store,
            authorize,
        }
    }

    pub fn file_http(&self) -> FileHttp {
        self.http.clone()
    }

    pub fn file_store(&self) -> crate::files::FileStore {
        self.store.clone()
    }
}

fn workspace_file_authorizer(
    owner: Arc<Owner>,
    space: crate::items::ItemSpaceKey,
    valid_space: bool,
) -> crate::files::FileScopeAuthorizer {
    Arc::new(move |_ctx, hash| {
        let owner = owner.clone();
        let space = space.clone();
        let hash = hash.to_owned();
        Box::pin(async move {
            if !valid_space {
                return Err(ConnectError::permission_denied(
                    "item space is not authorized for this endpoint",
                ));
            }
            if crate::files::validate_hash(&hash).is_err() {
                return Err(ConnectError::invalid_argument(
                    "hash must be 64 lowercase hexadecimal characters",
                ));
            }
            let Some(auth) = owner.authorize_ready_file_hash(space.clone(), hash).await? else {
                return Err(ConnectError::permission_denied(
                    "blob is not bound to an authorized ready file item",
                ));
            };
            let encoded = encode_workspace_ticket_scope(&space, auth)?;
            Ok(Some(encoded))
        })
    })
}

fn encode_workspace_ticket_scope(
    space: &crate::items::ItemSpaceKey,
    auth: crate::items::FileHashAuthorization,
) -> Result<String, ConnectError> {
    serde_json::to_string(&BoundWorkspaceTicketScope {
        app_id: space.app_id.clone(),
        workspace_id: space.workspace_id.clone(),
        space_epoch: auth.space_epoch,
        lineage: auth.lineage,
    })
    .map_err(|_| ConnectError::internal("failed to encode ticket scope"))
}

fn valid_space_component(value: &str) -> bool {
    !value.is_empty() && value.len() <= 128 && !value.contains('\0')
}

impl AccessConfig {
    pub fn new(token: &str) -> Result<Self, ConnectError> {
        Ok(Self {
            token: Arc::from(token_text(token)?),
            files: None,
        })
    }

    /// Mount authorized CAS file access. Configure once so `FileService` and `FileHttp`
    /// share the same ticket registry, authorizers, and reader quota.
    /// Never derive a capability signing key from the client bearer token.
    pub fn with_files(mut self, files: LanFileAccess) -> Self {
        self.files = Some(files);
        self
    }

    /// Mount CAS file access strictly scoped to one `(app_id, workspace_id)` space on `owner`.
    pub fn with_workspace_files(
        self,
        store: crate::files::FileStore,
        owner: Arc<Owner>,
        app_id: impl Into<String>,
        workspace_id: impl Into<String>,
    ) -> Self {
        self.with_files(LanFileAccess::for_workspace(
            store,
            owner,
            app_id,
            workspace_id,
        ))
    }

    /// Mount workspace-scoped CAS file access with a server-only signing key shared
    /// across rolling host generations.
    pub fn with_workspace_files_signing_key(
        self,
        store: crate::files::FileStore,
        owner: Arc<Owner>,
        app_id: impl Into<String>,
        workspace_id: impl Into<String>,
        signing_key: [u8; 32],
    ) -> Self {
        self.with_files(LanFileAccess::for_workspace_with_signing_key(
            store,
            owner,
            app_id,
            workspace_id,
            signing_key,
        ))
    }

    pub fn file_http(&self) -> Option<FileHttp> {
        self.files.as_ref().map(LanFileAccess::file_http)
    }
    /// Attach this same CAS to Owner before serving it. HTTP only reads published blobs.
    pub fn file_store(&self) -> Option<crate::files::FileStore> {
        self.files.as_ref().map(LanFileAccess::file_store)
    }
}

impl LanConfig {
    pub fn from_pem(cert: &[u8], key: &[u8], token: &str) -> Result<Self, ConnectError> {
        let access = AccessConfig::new(token)?;
        let certificates = certificates(cert)?;
        let key = PrivateKeyDer::from_pem_slice(key)
            .map_err(|_| invalid("invalid LAN private key PEM"))?;
        // Select ring explicitly so the platform's global provider and feature unification from other dependencies do not affect configuration.
        let mut tls = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .map_err(|_| invalid("invalid LAN TLS protocol configuration"))?
        .with_no_client_auth()
        .with_single_cert(certificates, key)
        .map_err(|_| invalid("invalid LAN certificate or private key"))?;
        tls.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        Ok(Self {
            tls: Arc::new(tls),
            access,
        })
    }

    /// Mount authorized file access only on authenticated entry points, not on old TCP fixtures without tokens.
    pub fn with_files(mut self, files: LanFileAccess) -> Self {
        self.access = self.access.with_files(files);
        self
    }

    /// Mount CAS file access strictly scoped to one `(app_id, workspace_id)` space on `owner`.
    pub fn with_workspace_files(
        mut self,
        store: crate::files::FileStore,
        owner: Arc<Owner>,
        app_id: impl Into<String>,
        workspace_id: impl Into<String>,
    ) -> Self {
        self.access = self
            .access
            .with_workspace_files(store, owner, app_id, workspace_id);
        self
    }

    /// Mount workspace-scoped CAS file access with a server-only signing key shared
    /// across rolling host generations.
    pub fn with_workspace_files_signing_key(
        mut self,
        store: crate::files::FileStore,
        owner: Arc<Owner>,
        app_id: impl Into<String>,
        workspace_id: impl Into<String>,
        signing_key: [u8; 32],
    ) -> Self {
        self.access = self.access.with_workspace_files_signing_key(
            store,
            owner,
            app_id,
            workspace_id,
            signing_key,
        );
        self
    }

    pub fn file_http(&self) -> Option<FileHttp> {
        self.access.file_http()
    }
    pub fn file_store(&self) -> Option<crate::files::FileStore> {
        self.access.file_store()
    }
}

/// Return the HTTPS transport and default authentication configuration for the same Connect client.
/// An empty PEM uses Mozilla public CA roots from webpki-roots; a nonempty PEM trusts only the supplied certificates. Both validate names.
pub fn client_config(
    url: &str,
    trusted_pem: &[u8],
    token: &str,
) -> Result<(HttpClient, ClientConfig), ConnectError> {
    let uri: http::Uri = url.parse().map_err(|_| invalid("invalid LAN HTTPS URL"))?;
    if uri.scheme_str() != Some("https")
        || uri.authority().is_none()
        || uri
            .authority()
            .is_some_and(|authority| authority.as_str().contains('@'))
        || uri.query().is_some()
        || url.contains('#')
    {
        return Err(invalid(
            "LAN URL must be HTTPS without credentials, query or fragment",
        ));
    }
    let mut authorization = HeaderValue::from_str(&format!("Bearer {}", token_text(token)?))
        .map_err(|_| invalid("invalid LAN token"))?;
    authorization.set_sensitive(true);
    let trusted_pem = std::str::from_utf8(trusted_pem)
        .map_err(|_| invalid("invalid trusted LAN certificate PEM"))?;
    let client = http_client(trusted_pem)?;
    let config = ClientConfig::new(uri)
        .with_protocol(connectrpc::Protocol::Connect)
        .proto()
        .with_default_max_message_size(70_000)
        .with_default_header(header::AUTHORIZATION, authorization);
    Ok((client, config))
}

/// Transport constructor for native Client::peer calls; the caller configures the URL and authentication headers.
/// An empty PEM uses Mozilla roots from the pinned webpki-roots 1.0.9, without reading the OS trust store.
pub fn http_client(trusted_cert_pem: &str) -> Result<HttpClient, ConnectError> {
    let mut roots = rustls::RootCertStore::empty();
    if trusted_cert_pem.is_empty() {
        // Use consistent Mozilla CA roots across native platforms without disabling certificate chain or hostname validation.
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    } else {
        for certificate in certificates(trusted_cert_pem.as_bytes())? {
            roots
                .add(certificate)
                .map_err(|_| invalid("invalid trusted LAN certificate"))?;
        }
    }
    let tls = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|_| invalid("invalid LAN TLS protocol configuration"))?
    .with_root_certificates(roots)
    .with_no_client_auth();
    Ok(HttpClient::with_tls(Arc::new(tls)))
}

/// Return the one public certificate shown for an explicit trust decision.
/// Presenting the fingerprint of only one root in a bundle would be misleading.
pub fn single_certificate_der(pem: &[u8]) -> Result<Vec<u8>, ConnectError> {
    let certs = certificates(pem)?;
    let [cert] = certs.as_slice() else {
        return Err(invalid("expected one trusted certificate"));
    };
    Ok(cert.as_ref().to_vec())
}

fn certificates(pem: &[u8]) -> Result<Vec<CertificateDer<'static>>, ConnectError> {
    let certificates = CertificateDer::pem_slice_iter(pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| invalid("invalid LAN certificate PEM"))?;
    if certificates.is_empty() {
        return Err(invalid("LAN certificate PEM is empty"));
    }
    Ok(certificates)
}

fn token_text(token: &str) -> Result<&str, ConnectError> {
    // Allow one conventional newline at the end of the file; other whitespace is not part of the token.
    let token = token
        .strip_suffix("\r\n")
        .or_else(|| token.strip_suffix('\n'))
        .unwrap_or(token);
    if !(32..=512).contains(&token.len())
        || !token
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-._~+/=".contains(&byte))
    {
        return Err(invalid(
            "LAN token must contain 32 to 512 bearer-token characters",
        ));
    }
    Ok(token)
}

fn invalid(message: &'static str) -> ConnectError {
    ConnectError::invalid_argument(message)
}

/// The caller owns the Owner lifecycle and may also start UDS with the same Owner.
/// Remote listeners require an explicit `ItemSpaceAuthorizer` to enforce space isolation.
/// On shutdown, cancel incomplete handshakes and allow up to two seconds to join in-flight connections.
pub async fn serve_lan(
    listener: TcpListener,
    owner: Arc<Owner>,
    authorize: crate::rpc::ItemSpaceAuthorizer,
    stop: CancellationToken,
    config: LanConfig,
) -> io::Result<()> {
    serve_lan_service(
        listener,
        crate::rpc::service(Handler::scoped_owner(owner, false, authorize)),
        stop,
        config,
    )
    .await
}
pub async fn serve_ssh_loopback(
    listener: TcpListener,
    owner: Arc<Owner>,
    authorize: crate::rpc::ItemSpaceAuthorizer,
    stop: CancellationToken,
    access: AccessConfig,
) -> io::Result<()> {
    serve_ssh_loopback_service(
        listener,
        crate::rpc::service(Handler::scoped_owner(owner, false, authorize)),
        stop,
        access,
    )
    .await
}
pub async fn serve_lan_service(
    listener: TcpListener,
    service: crate::rpc::Service,
    stop: CancellationToken,
    config: LanConfig,
) -> io::Result<()> {
    serve_lan_service_with_grace(listener, service, stop, config, Duration::from_secs(2)).await
}

/// Serve TLS-authenticated LAN requests with an explicit graceful drain budget
/// after `stop` is cancelled.
pub async fn serve_lan_service_with_grace(
    listener: TcpListener,
    service: crate::rpc::Service,
    stop: CancellationToken,
    config: LanConfig,
    grace: Duration,
) -> io::Result<()> {
    serve_authenticated(
        listener,
        service,
        stop,
        config.access,
        Some(config.tls),
        grace,
    )
    .await
}

/// Authenticated loopback HTTP entry point for a Caddy HTTPS reverse proxy upstream or SSH tunnel target.
/// This function neither detects SSH nor terminates TLS; the reverse proxy handles public HTTPS.
/// Reject non-loopback listeners even when called directly without the server CLI.
pub async fn serve_ssh_loopback_service(
    listener: TcpListener,
    service: crate::rpc::Service,
    stop: CancellationToken,
    access: AccessConfig,
) -> io::Result<()> {
    serve_ssh_loopback_service_with_grace(listener, service, stop, access, Duration::from_secs(2))
        .await
}

/// Authenticated loopback HTTP entry point with an explicit graceful drain budget
/// after `stop` is cancelled.
pub async fn serve_ssh_loopback_service_with_grace(
    listener: TcpListener,
    service: crate::rpc::Service,
    stop: CancellationToken,
    access: AccessConfig,
    grace: Duration,
) -> io::Result<()> {
    if !listener.local_addr()?.ip().is_loopback() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "authenticated HTTP requires a loopback listener",
        ));
    }
    serve_authenticated(listener, service, stop, access, None, grace).await
}

async fn serve_authenticated(
    listener: TcpListener,
    service: crate::rpc::Service,
    stop: CancellationToken,
    access: AccessConfig,
    tls: Option<Arc<rustls::ServerConfig>>,
    grace: Duration,
) -> io::Result<()> {
    let acceptor = tls.map(tokio_rustls::TlsAcceptor::from);
    let file_http = access.files.as_ref().map(LanFileAccess::file_http);
    let file_handler = access.files.as_ref().map(|files| {
        crate::files::handler_with_http_scoped_authorized(
            files.store.clone(),
            files.http.clone(),
            files.authorize.clone(),
        )
    });
    let service = authenticated(
        service,
        access.token.clone(),
        file_http.clone(),
        file_handler.clone(),
    );
    let mut connections = JoinSet::new();
    let result = loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => break Ok(()),
            Some(_) = connections.join_next() => {},
            accepted = listener.accept() => {
                let (stream, _) = match accepted { Ok(value) => value, Err(error) => break Err(error) };
                let acceptor = acceptor.clone();
                let cancelled = stop.clone();
                let service = service.clone();
                connections.spawn(async move {
                    if let Some(acceptor) = acceptor {
                        let stream = tokio::select! {
                            biased;
                            _ = cancelled.cancelled() => return,
                            handshake = tokio::time::timeout(Duration::from_secs(10), acceptor.accept(stream)) => {
                                match handshake { Ok(Ok(stream)) => stream, _ => return }
                            }
                        };
                        serve_connection(stream, service, cancelled).await;
                    } else {
                        serve_connection(stream, service, cancelled).await;
                    }
                });
            }
        }
    };
    drop(listener);
    stop.cancel();
    if tokio::time::timeout(grace, async {
        while connections.join_next().await.is_some() {}
    })
    .await
    .is_err()
    {
        if let Some(handler) = &file_handler {
            handler.begin_close();
        }
        if let Some(http) = &file_http {
            http.begin_close();
        }
        connections.abort_all();
        while connections.join_next().await.is_some() {}
    }
    if let Some(handler) = &file_handler {
        handler.drain().await;
    }
    if let Some(http) = &file_http {
        http.drain().await;
    }
    result
}

async fn serve_connection<S>(
    stream: S,
    service: tower::util::BoxCloneService<
        http::Request<hyper::body::Incoming>,
        http::Response<FileHttpBody>,
        Infallible,
    >,
    cancelled: CancellationToken,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let builder = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new());
    let connection =
        builder.serve_connection(TokioIo::new(stream), TowerToHyperService::new(service));
    tokio::pin!(connection);
    tokio::select! {
        _ = &mut connection => {},
        _ = cancelled.cancelled() => {
            connection.as_mut().graceful_shutdown();
            let _ = connection.await;
        }
    }
}

fn authenticated(
    service: crate::rpc::Service,
    token: Arc<str>,
    file_http: Option<FileHttp>,
    file_handler: Option<crate::files::FileHandler>,
) -> tower::util::BoxCloneService<
    http::Request<hyper::body::Incoming>,
    http::Response<FileHttpBody>,
    Infallible,
> {
    let file_service = file_handler.map(crate::files::service_from_handler);
    tower::util::BoxCloneService::new(tower::service_fn(
        move |request: http::Request<hyper::body::Incoming>| {
            let service = service.clone();
            let token = token.clone();
            let file_http = file_http.clone();
            let file_service = file_service.clone();
            async move {
                let file_route = request.uri().path().starts_with(FILE_HTTP_PREFIX);
                let mut response = if file_route {
                    // Limited to this file prefix; actual GET/HEAD requests must still pass FileHttp capability validation.
                    if has_proxy_header(request.headers()) {
                        error_response(StatusCode::FORBIDDEN, br#"{"code":"permission_denied","message":"remote routing requires a local endpoint"}"#).map(file_http::connect_body)
                    } else if request.method() == Method::OPTIONS && valid_file_preflight(&request)
                    {
                        empty_response(StatusCode::NO_CONTENT).map(file_http::connect_body)
                    } else {
                        match &file_http {
                            Some(http) => http.handle(request).await,
                            None => error_response(StatusCode::NOT_FOUND, br#"{"code":"unimplemented","message":"file service is not enabled"}"#).map(file_http::connect_body),
                        }
                    }
                } else {
                    // Connect preflight does not execute RPCs; all other methods first validate the long-lived Bearer token.
                    let response = if request.method() == Method::OPTIONS
                        && valid_preflight(&request)
                    {
                        empty_response(StatusCode::NO_CONTENT)
                    } else if !authorized(request.headers(), &token) {
                        let mut response = error_response(
                            StatusCode::UNAUTHORIZED,
                            br#"{"code":"unauthenticated","message":"LAN authorization required"}"#,
                        );
                        response
                            .headers_mut()
                            .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
                        response
                    } else if has_proxy_header(request.headers()) {
                        error_response(StatusCode::FORBIDDEN, br#"{"code":"permission_denied","message":"remote routing requires a local endpoint"}"#)
                    } else if request
                        .uri()
                        .path()
                        .rsplit('/')
                        .next()
                        .is_some_and(|method| method.eq_ignore_ascii_case("PrivateClientSetConfig"))
                    {
                        error_response(StatusCode::FORBIDDEN, br#"{"code":"permission_denied","message":"client configuration requires a local endpoint"}"#)
                    } else if request
                        .uri()
                        .path()
                        .starts_with("/weft.files.v1.FileService/")
                    {
                        match file_service {
                            // OpenRead ticket issuance and the capability handler above share the same authorized FileHttp.
                            Some(mut file_service) => file_service.call(request).await?,
                            None => error_response(StatusCode::NOT_FOUND, br#"{"code":"unimplemented","message":"file service is not enabled"}"#),
                        }
                    } else {
                        service.clone().call(request).await?
                    };
                    response.map(file_http::connect_body)
                };
                let headers = response.headers_mut();
                headers.insert("access-control-allow-origin", HeaderValue::from_static("*"));
                headers.insert(
                    "access-control-allow-methods",
                    HeaderValue::from_static(if file_route {
                        "GET, HEAD, OPTIONS"
                    } else {
                        "POST, OPTIONS"
                    }),
                );
                headers.insert(
                    "access-control-allow-headers",
                    HeaderValue::from_static(if file_route {
                        FILE_ALLOWED_HEADERS
                    } else {
                        ALLOWED_HEADERS
                    }),
                );
                headers.insert(
                    "access-control-expose-headers",
                    HeaderValue::from_static(if file_route {
                        "etag, content-range, content-length, accept-ranges"
                    } else {
                        "x-weft-owner, connect-content-encoding, connect-accept-encoding"
                    }),
                );
                Ok::<_, Infallible>(response)
            }
        },
    ))
}

fn has_proxy_header(headers: &http::HeaderMap) -> bool {
    headers.contains_key("x-weft-remote") || headers.contains_key("x-weft-pair")
}

fn valid_file_preflight(request: &http::Request<hyper::body::Incoming>) -> bool {
    !has_proxy_header(request.headers())
        && request.headers().contains_key(header::ORIGIN)
        && request
            .headers()
            .get("access-control-request-method")
            .is_some_and(|method| method == "GET" || method == "HEAD")
        && request
            .headers()
            .get("access-control-request-headers")
            .is_none_or(|value| {
                value.to_str().ok().is_some_and(|value| {
                    value.split(',').map(str::trim).all(|name| {
                        FILE_ALLOWED_HEADERS
                            .split(", ")
                            .any(|allowed| name.eq_ignore_ascii_case(allowed))
                    })
                })
            })
}

fn authorized(headers: &http::HeaderMap, token: &str) -> bool {
    let mut values = headers.get_all(header::AUTHORIZATION).iter();
    let Some(value) = values.next() else {
        return false;
    };
    if values.next().is_some() {
        return false;
    }
    let Ok(value) = value.to_str() else {
        return false;
    };
    let Some((scheme, supplied)) = value.split_once(' ') else {
        return false;
    };
    scheme.eq_ignore_ascii_case("Bearer") && bool::from(supplied.as_bytes().ct_eq(token.as_bytes()))
}

fn valid_preflight(request: &http::Request<hyper::body::Incoming>) -> bool {
    request.headers().contains_key(header::ORIGIN)
        && !has_proxy_header(request.headers())
        && request
            .headers()
            .get("access-control-request-method")
            .is_some_and(|value| value == "POST")
        && request
            .headers()
            .get("access-control-request-headers")
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| {
                let names: Vec<_> = value.split(',').map(str::trim).collect();
                names
                    .iter()
                    .any(|name| name.eq_ignore_ascii_case("authorization"))
                    && names.iter().all(|name| {
                        ALLOWED_HEADERS
                            .split(", ")
                            .any(|allowed| name.eq_ignore_ascii_case(allowed))
                    })
            })
}

fn empty_response(status: StatusCode) -> http::Response<ConnectRpcBody> {
    let mut response = http::Response::new(ConnectRpcBody::Full(Full::new(Bytes::new())));
    *response.status_mut() = status;
    response
}

fn error_response(status: StatusCode, body: &'static [u8]) -> http::Response<ConnectRpcBody> {
    let mut response =
        http::Response::new(ConnectRpcBody::Full(Full::new(Bytes::from_static(body))));
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    response
}
