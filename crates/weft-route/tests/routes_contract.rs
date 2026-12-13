//! Actual local Connect transport contracts. No subscription or external exit is contacted.
#![cfg(all(unix, not(target_arch = "wasm32")))]
#[path = "support/store.rs"]
mod fixture_store;
use connectrpc::client::{ClientConfig, Http2Connection, HttpClient};
use std::time::Duration;
use weft_core::{CancellationToken, ErrorCode, service::Owner};
use weft_route::proto::weft::routes::v1 as pb;

#[tokio::test]
async fn unix_lease_stream_disconnect_releases_and_stop_notifies_client() {
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("routes.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let owner = fixture_store::owner("sqlite::memory:").await.unwrap();
    let runtime = weft_route::attach_routes(&owner, None, Default::default())
        .await
        .unwrap();
    let stop = CancellationToken::new();
    let server = tokio::spawn(weft_core::server::serve_unix_service(
        listener,
        service(owner.clone(), true),
        stop.clone(),
    ));
    let client = pb::RouteServiceClient::new(
        Http2Connection::lazy_unix(socket, "http://weft.local".parse().unwrap()).shared(8),
        ClientConfig::new("http://weft.local".parse().unwrap()),
    );
    let error = client
        .put_pool(pb::RoutePool {
            id: "x".repeat(1024 * 1024),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::ResourceExhausted);
    runtime
        .import_subscription(
            "fixture".into(),
            "https://subscription.invalid/feed".into(),
            b"proxies: [{name: cached, type: trojan, server: exit.invalid, port: 443, password: synthetic}]".to_vec(),
            18001,
        )
        .await
        .unwrap();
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
    assert_eq!(catalog.nodes.len(), 1);
    assert_eq!(catalog.nodes[0].subscription_id, "fixture");
    assert_eq!(catalog.nodes[0].name, "cached");
    assert!(!catalog.nodes[0].enabled);
    owner.close().await.unwrap();
    stop.cancel();
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn unix_list_redacts_stored_labels_and_refresh_cannot_choose_direct() {
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("routes.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let owner = fixture_store::owner("sqlite::memory:").await.unwrap();
    let runtime = weft_route::attach_routes(&owner, None, Default::default())
        .await
        .unwrap();
    let stop = CancellationToken::new();
    let server = tokio::spawn(weft_core::server::serve_unix_service(
        listener,
        service(owner.clone(), true),
        stop.clone(),
    ));
    let client = pb::RouteServiceClient::new(
        Http2Connection::lazy_unix(socket, "http://weft.local".parse().unwrap()).shared(8),
        ClientConfig::new("http://weft.local".parse().unwrap()),
    );
    let origin = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let link = format!(
        "https://{}/feed?token=private-marker",
        origin.local_addr().unwrap()
    );
    let mut catalog = weft_route::parse_subscription(
        &Default::default(),
        "fixture",
        &link,
        br#"
proxies:
  - {name: first, type: trojan, server: exit.invalid, port: 443, password: synthetic}
  - {name: second, type: trojan, server: exit.invalid, port: 443, password: synthetic}
  - {name: third, type: trojan, server: exit.invalid, port: 443, password: synthetic}
  - {name: fourth, type: trojan, server: exit.invalid, port: 443, password: synthetic}
"#,
        18001,
    )
    .unwrap();
    // Simulate labels persisted before import sanitization. Listing must also
    // protect these nodes without rewriting the stored catalog.
    for (node, label) in
        catalog
            .nodes
            .iter_mut()
            .zip([link.as_str(), "private-marker", "exit.invalid", "synthetic"])
    {
        node.name = label.to_owned();
        node.enabled = false;
    }
    runtime.stage_catalog(catalog.clone()).await.unwrap();
    for enabled in [true, false] {
        runtime.set_enabled("direct".into(), enabled).await.unwrap();
        let before = weft_route::route_catalog(&owner).await.unwrap();
        let listing = client
            .list(pb::RouteListRequest::default())
            .await
            .unwrap()
            .into_owned();
        assert_eq!(listing.direct_enabled, enabled);
        assert_eq!(listing.nodes.len(), catalog.nodes.len());
        for (shown, stored) in listing.nodes.iter().zip(&catalog.nodes) {
            assert_eq!(shown.id, stored.id);
            assert!(shown.name.is_empty());
        }
        let refresh = client.refresh(pb::RefreshRouteRequest {
            subscription_id: "fixture".into(),
            https_url: link.clone(),
            first_mixed_port: 18001,
            ..Default::default()
        });
        let error = tokio::select! { biased;
            _ = origin.accept() => panic!("refresh attempted an implicit direct connection"),
            result = tokio::time::timeout(Duration::from_secs(2), refresh) => result.unwrap().unwrap_err(),
        };
        assert_eq!(error.code, ErrorCode::FailedPrecondition);
        assert!(!error.to_string().contains("private-marker"));
        assert!(weft_route::route_catalog(&owner).await.unwrap() == before);
        assert_eq!(runtime.attempt_watermark(), 0);
        assert_eq!(runtime.status().borrow().active_leases, 0);
    }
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
    let owner = fixture_store::owner("sqlite::memory:").await.unwrap();
    weft_route::attach_routes(&owner, None, Default::default())
        .await
        .unwrap();
    let stop = CancellationToken::new();
    let server = tokio::spawn(weft_core::server::serve_tcp_service(
        listener,
        service(owner.clone(), false),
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

fn service(owner: std::sync::Arc<Owner>, allow_proxy: bool) -> weft_core::rpc::Service {
    let handler = weft_core::rpc::Handler::Owner { owner, allow_proxy };
    weft_core::rpc::configured_service(weft_route::register(
        handler.clone(),
        weft_core::rpc::router(handler),
    ))
}
