use super::*;

#[tokio::test]
async fn scheduler_enforces_configured_execution_slots_and_128_waiters() {
    let owner = fixture_store::owner("sqlite::memory:").await.unwrap();
    let capacity = ProviderCapacity::new(6, 3).unwrap();
    let runtime = crate::routes::attach_routes(&owner, None, capacity)
        .await
        .unwrap();
    let mut active = Vec::new();
    for plugin in 0..capacity.global() / capacity.per_provider() {
        for task in 0..capacity.per_provider() {
            active.push(
                runtime
                    .acquire(
                        request(
                            &format!("provider-{plugin}"),
                            &format!("request-{task}"),
                            1,
                            RouteSelection::Direct,
                        ),
                        CancellationToken::new(),
                    )
                    .await
                    .unwrap(),
            );
        }
    }
    let stop = CancellationToken::new();
    let mut waiting = Vec::new();
    for index in 0..MAX_QUEUED_LEASES {
        let runtime = runtime.clone();
        let stop = stop.clone();
        waiting.push(tokio::spawn(async move {
            runtime
                .acquire(
                    request(
                        "waiting-provider",
                        &format!("wait-{index}"),
                        1,
                        RouteSelection::Direct,
                    ),
                    stop,
                )
                .await
        }));
    }
    let mut status = runtime.status();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let value = status.borrow_and_update().clone();
            assert_eq!(value.active_leases, capacity.global());
            if value.queued_leases == MAX_QUEUED_LEASES {
                break;
            }
            status.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert!(matches!(
        runtime
            .acquire(
                request("overflow", "overflow", 1, RouteSelection::Direct),
                CancellationToken::new()
            )
            .await,
        Err(RouteError::Capacity)
    ));
    stop.cancel();
    for waiter in waiting {
        assert!(matches!(waiter.await.unwrap(), Err(RouteError::Cancelled)));
    }
    drop(active);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn new_attempt_can_supersede_its_lease_when_both_plugin_slots_are_full() {
    let owner = fixture_store::owner("sqlite::memory:").await.unwrap();
    let runtime = crate::routes::attach_routes(&owner, None, ProviderCapacity::new(8, 2).unwrap())
        .await
        .unwrap();
    let first = runtime
        .acquire(
            request("provider", "first", 1, RouteSelection::Direct),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let second = runtime
        .acquire(
            request("provider", "second", 1, RouteSelection::Direct),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let newer = tokio::time::timeout(
        Duration::from_secs(2),
        runtime.acquire(
            request("provider", "first", 2, RouteSelection::Direct),
            CancellationToken::new(),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(first.cancellation().is_cancelled());
    assert!(!second.cancellation().is_cancelled());
    assert_eq!(newer.lease().attempt, 2);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn proxy_http_still_validates_target_tls() {
    use weft_route_client::{Method, RouteClientError, Url};
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let address = listener.local_addr().unwrap();
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["target.invalid".into()]).unwrap();
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(
        vec![cert.der().clone()],
        rustls::pki_types::PrivatePkcs8KeyDer::from(signing_key.serialize_der()).into(),
    )
    .unwrap();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            request.push(socket.read_u8().await.unwrap());
            assert!(request.len() < 16 * 1024);
        }
        assert!(
            String::from_utf8(request)
                .unwrap()
                .starts_with("CONNECT target.invalid:443 ")
        );
        socket
            .write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
            .await
            .unwrap();
        if let Ok(mut tls) = tokio_rustls::TlsAcceptor::from(Arc::new(config))
            .accept(socket)
            .await
        {
            // If validation is accidentally disabled, make the HTTP request succeed so the test fails.
            let mut buffer = [0; 4096];
            let _ = tls.read(&mut buffer).await;
            let _ = tls
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                .await;
        }
    });
    let catalog = parsed(address.port());
    let node = &catalog.nodes[0];
    assert!(node.trojan.skip_cert_verify);
    let client = RouteClient::new(
        RouteLease {
            plugin_id: "provider".into(),
            request_id: "tls-target".into(),
            attempt: 1,
            lease_id: "lease-tls".into(),
            node_id: node.id.clone(),
            node_revision: node.revision.clone(),
            engine_generation: 1,
            endpoint: RouteEndpoint::Mixed { address },
        },
        CancellationToken::new(),
    )
    .unwrap();
    let response = tokio::time::timeout(
        Duration::from_secs(5),
        client
            .request(
                Method::GET,
                Url::parse("https://target.invalid/private").unwrap(),
            )
            .unwrap()
            .send(),
    )
    .await
    .unwrap();
    assert!(matches!(response, Err(RouteClientError::Transport)));
    server.await.unwrap();
}
