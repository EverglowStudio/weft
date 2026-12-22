use super::{DEADLINE, PAIRING, Server};
use connectrpc::{RequestContext, ServiceRequest, ServiceResult};
use std::sync::{Arc, Mutex};
use tokio::{net::TcpListener, sync::oneshot};
use tokio_rustls::{TlsAcceptor, rustls, rustls::pki_types::PrivatePkcs8KeyDer};
use weft_core::{
    ConnectError,
    client::Client,
    file_http::FILE_HTTP_PREFIX,
    files::FileStore,
    peer::{PeerScope, PeerService},
    proto::weft::peers::v1::{
        IdentifyRequest, PeerIdentity, PeerService as PeerRpc, PeerServiceExt,
    },
    rpc,
    service::Owner,
};

pub(super) const IDENTIFY: &str = "/weft.peers.v1.PeerService/Identify";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Call {
    Identify,
    Manifest,
    ManifestPage,
    OpenRead,
    Range,
    Other,
}

#[derive(Clone)]
pub(super) struct TlsPeer {
    pub(super) acceptor: TlsAcceptor,
    pub(super) service: rpc::Service,
    calls: Arc<Mutex<Vec<Call>>>,
}

impl TlsPeer {
    // Observe every route before checking the bearer token; retain no headers, hashes or ticket queries.
    pub(super) fn record(&self, path: &str) {
        let call = match path {
            IDENTIFY => Call::Identify,
            "/weft.files.v1.FileService/Manifest" => Call::Manifest,
            "/weft.files.v1.FileService/ManifestPage" => Call::ManifestPage,
            "/weft.files.v1.FileService/OpenRead" => Call::OpenRead,
            _ if path.starts_with(FILE_HTTP_PREFIX) => Call::Range,
            _ => Call::Other,
        };
        self.calls.lock().unwrap().push(call);
    }
}

struct NextIdentify {
    entered: oneshot::Sender<()>,
    reply: oneshot::Receiver<Result<(), ConnectError>>,
}

pub struct IdentifyGate {
    entered: oneshot::Receiver<()>,
    reply: oneshot::Sender<Result<(), ConnectError>>,
}

impl IdentifyGate {
    pub async fn entered(&mut self) {
        tokio::time::timeout(DEADLINE, &mut self.entered)
            .await
            .expect("Identify never arrived")
            .unwrap();
    }

    pub fn reply(self, result: Result<(), ConnectError>) {
        self.reply.send(result).expect("Identify was abandoned");
    }
}

struct ControlledIdentity {
    service: PeerService,
    next: Arc<Mutex<Option<NextIdentify>>>,
}

#[allow(refining_impl_trait)]
impl PeerRpc for ControlledIdentity {
    async fn identify(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, IdentifyRequest>,
    ) -> ServiceResult<PeerIdentity> {
        let next = self.next.lock().unwrap().take();
        if let Some(next) = next {
            let _ = next.entered.send(());
            next.reply
                .await
                .map_err(|_| ConnectError::canceled("fixture closed"))??;
        }
        self.service.identify(ctx, request).await
    }
}

pub fn scope() -> PeerScope {
    PeerScope {
        app_id: "cache-tests".into(),
        workspace_id: "synthetic-workspace".into(),
    }
}

pub struct PeerServer {
    server: Server,
    pub node_id: String,
    owner: Arc<Owner>,
    calls: Arc<Mutex<Vec<Call>>>,
    next: Arc<Mutex<Option<NextIdentify>>>,
}

impl PeerServer {
    pub async fn start(store: FileStore) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("https://{}/", listener.local_addr().unwrap());
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_owned()]).unwrap();
        let mut tls = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![cert.der().clone()],
            PrivatePkcs8KeyDer::from(signing_key.serialize_der()).into(),
        )
        .unwrap();
        tls.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        let client = Client::peer(&url, &cert.pem(), PAIRING).unwrap();

        let owner = Owner::open("sqlite::memory:").await.unwrap();
        let service = PeerService::new(owner.clone(), scope()).unwrap();
        let node_id = service.identity().node_id;
        let next = Arc::new(Mutex::new(None));
        let identity = Arc::new(ControlledIdentity {
            service,
            next: next.clone(),
        });
        let calls = Arc::new(Mutex::new(Vec::new()));
        let peer = TlsPeer {
            acceptor: TlsAcceptor::from(Arc::new(tls)),
            service: rpc::configured_service(PeerServiceExt::register(
                identity,
                connectrpc::Router::new(),
            )),
            calls: calls.clone(),
        };
        let server = Server::serve(store, listener, client, Some(peer));
        Self {
            server,
            node_id,
            owner,
            calls,
            next,
        }
    }

    pub fn probe(&self) -> &super::Probe {
        &self.server.probe
    }

    pub fn calls(&self) -> Vec<Call> {
        self.calls.lock().unwrap().clone()
    }

    pub fn client(&self) -> Client {
        self.server.client.clone()
    }

    pub fn gate_next_identify(&self) -> IdentifyGate {
        let (tx, entered) = oneshot::channel();
        let (reply, rx) = oneshot::channel();
        let old = self.next.lock().unwrap().replace(NextIdentify {
            entered: tx,
            reply: rx,
        });
        assert!(old.is_none(), "an Identify gate was already installed");
        IdentifyGate { entered, reply }
    }

    pub async fn close(self) {
        self.server.close().await;
        self.owner.close().await.unwrap();
    }
}
