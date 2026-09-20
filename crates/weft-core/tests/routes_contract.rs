//! Actual local Connect transport contracts. No subscription or external exit is contacted.
#![cfg(all(unix, not(target_arch = "wasm32")))]
use connectrpc::client::{ClientConfig, Http2Connection, HttpClient};
use std::time::Duration;
use weft_core::{CancellationToken, ErrorCode, proto::weft::routes::v1 as pb, service::Owner};

#[tokio::test]
async fn unix_lease_stream_disconnect_releases_and_stop_notifies_client() {
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("routes.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let runtime = owner.attach_routes(None).await.unwrap();
    let stop = CancellationToken::new();
    let server = tokio::spawn(weft_core::server::serve_unix(
        listener,
        owner.clone(),
        stop.clone(),
    ));
    let client = pb::RouteServiceClient::new(
        Http2Connection::lazy_unix(socket, "http://weft.local".parse().unwrap()).shared(8),
        ClientConfig::new("http://weft.local".parse().unwrap()),
    );
    let request = pb::AcquireRouteRequest {
        plugin_id: "provider-fixture".into(),
        request_id: "request-fixture".into(),
        attempt: 1,
        selection: "direct".into(),
        ..Default::default()
    };
    let mut stream = client.acquire(request.clone()).await.unwrap();
    let event = tokio::time::timeout(Duration::from_secs(2), stream.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .to_owned_message();
    assert!(!event.revoked);
    let lease = event.lease.as_option().unwrap();
    assert_eq!(lease.endpoint, "direct");
    assert!(lease.mixed_address.is_empty());
    let revoked = runtime.watch_lease(lease.lease_id.clone()).await.unwrap();
    drop(stream);
    tokio::time::timeout(Duration::from_secs(2), revoked.cancelled())
        .await
        .unwrap();
    let mut newer = client
        .acquire(pb::AcquireRouteRequest {
            attempt: 2,
            ..request
        })
        .await
        .unwrap();
    let issued = newer.message().await.unwrap().unwrap().to_owned_message();
    runtime.set_enabled("direct".into(), false).await.unwrap();
    let ended = tokio::time::timeout(Duration::from_secs(2), newer.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .to_owned_message();
    assert!(ended.revoked);
    assert_eq!(
        issued.lease.as_option().unwrap().lease_id,
        ended.lease.as_option().unwrap().lease_id
    );
    assert!(newer.message().await.unwrap().is_none());
    let catalog = client
        .list(pb::RouteListRequest::default())
        .await
        .unwrap()
        .into_owned();
    assert!(!catalog.direct_enabled);
    owner.close().await.unwrap();
    stop.cancel();
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn network_endpoint_cannot_issue_or_inspect_local_routes() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    owner.attach_routes(None).await.unwrap();
    let stop = CancellationToken::new();
    let server = tokio::spawn(weft_core::server::serve_tcp(
        listener,
        owner.clone(),
        stop.clone(),
    ));
    let client = pb::RouteServiceClient::new(
        HttpClient::plaintext(),
        ClientConfig::new(url.parse().unwrap()),
    );
    let error = match client.list(pb::RouteListRequest::default()).await {
        Ok(_) => panic!("network routes must require the local endpoint"),
        Err(error) => error,
    };
    assert_eq!(error.code, ErrorCode::PermissionDenied);
    owner.close().await.unwrap();
    stop.cancel();
    server.await.unwrap().unwrap();
}
