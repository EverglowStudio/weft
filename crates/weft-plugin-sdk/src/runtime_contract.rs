use super::*;
use buffa::{Message, view::HasMessageView};
use std::sync::atomic::AtomicUsize;

struct UnpolledProvider(Arc<AtomicUsize>);
impl Plugin for UnpolledProvider {
    fn manifest(&self) -> Manifest {
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: "unpolled".into(),
            artifact: "source-contract".into(),
            capabilities: vec!["discover".into()],
            ..Default::default()
        }
    }
    async fn discover(
        &self,
        _: Call,
        _: DiscoverRequest,
    ) -> Result<DiscoverResponse, ConnectError> {
        panic!("provider future must not be polled in this contract")
    }
    async fn resolve(&self, _: Call, _: ResolveRequest) -> Result<ResolveResponse, ConnectError> {
        unreachable!()
    }
    async fn read(&self, _: Call, _: ReadRequest) -> Result<PluginStream, ConnectError> {
        unreachable!()
    }
    async fn finish_call(&self, call: Call) -> Result<(), ConnectError> {
        assert!(call.cancelled.is_cancelled());
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test]
async fn begun_lease_finishes_once_even_when_provider_future_was_not_polled() {
    let hooks = Arc::new(AtomicUsize::new(0));
    let server = Server::new(UnpolledProvider(hooks.clone())).unwrap();
    let invocation = Invocation {
        instance_id: server.manifest.instance_id.clone(),
        request_id: "unpolled".into(),
        attempt: 1,
        ..Default::default()
    };
    let bytes = bytes::Bytes::from(invocation.encode_to_vec());
    let view = Invocation::decode_view(&bytes).unwrap();
    let lease = server
        .open(
            RequestContext::default(),
            ServiceRequest::from_parts(&view, &bytes),
        )
        .await
        .unwrap()
        .body;
    assert_eq!(hooks.load(Ordering::SeqCst), 0);
    let guard = server.begin(Some(&lease), "discover").unwrap();
    let future = server
        .plugin
        .discover(guard.call(), DiscoverRequest::default());
    drop(future);
    drop(guard);
    server.state.close();
    tokio::time::timeout(Duration::from_secs(5), server.state.tracker.wait())
        .await
        .unwrap();
    server.state.cleanup_result().unwrap();
    assert_eq!(hooks.load(Ordering::SeqCst), 1);
    assert!(server.state.calls.lock().unwrap().active.is_empty());
}
