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

#[tokio::test]
async fn runtime_reclaims_stale_attempts_at_capacity_and_supports_retire_and_prune() {
    use sea_orm::{
        ConnectionTrait as _,
        sea_query::{Alias, Expr, Query},
    };

    let owner = fixture_store::owner("sqlite::memory:").await.unwrap();
    // Pre-populate MAX_ROUTE_REQUESTS historical rows before starting RouteRuntime.
    owner
        .storage_write(|store| {
            Box::pin(async move {
                for start in (0..crate::storage::MAX_ROUTE_REQUESTS).step_by(256) {
                    let mut insert = Query::insert()
                        .into_table(Alias::new("weft_route_attempt"))
                        .columns([
                            Alias::new("plugin_id"),
                            Alias::new("request_id"),
                            Alias::new("attempt"),
                        ])
                        .to_owned();
                    let end = (start + 256).min(crate::storage::MAX_ROUTE_REQUESTS);
                    for i in start..end {
                        insert.values_panic([
                            Expr::val("historical"),
                            Expr::val(format!("old-{i:06}")),
                            Expr::val(1i64),
                        ]);
                    }
                    store
                        .connection()
                        .execute(&insert)
                        .await
                        .map_err(|e| weft_core::ConnectError::internal(e.to_string()))?;
                }
                Ok(())
            })
        })
        .await
        .unwrap();

    let runtime = crate::routes::attach_routes(&owner, None, ProviderCapacity::new(8, 4).unwrap())
        .await
        .unwrap();

    // Acquiring on a full table must automatically reclaim stale historical attempts.
    let active = runtime
        .acquire(
            request("provider", "live-job", 1, RouteSelection::Direct),
            CancellationToken::new(),
        )
        .await
        .unwrap();

    // Refuses to retire an active lease's fence.
    assert!(
        !runtime
            .retire_attempt("provider".into(), "live-job".into(), 1)
            .await
            .unwrap()
    );

    // Ephemeral lease retired atomically on release_and_retire.
    let ephemeral = runtime
        .acquire(
            request("provider", "ephemeral-1", 1, RouteSelection::Direct),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    ephemeral.release_and_retire().await.unwrap();
    // Because the ephemeral receipt was retired, retiring again returns false.
    assert!(
        !runtime
            .retire_attempt("provider".into(), "ephemeral-1".into(), 1)
            .await
            .unwrap()
    );

    // Snapshot watermark before another claim lands and releases; prune must preserve it (TOCTOU safe).
    let watermark = runtime.attempt_watermark();
    let mid_scan = runtime
        .acquire(
            request("provider", "claimed-during-scan", 1, RouteSelection::Direct),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    mid_scan.release().await.unwrap();

    // prune_attempts_except preserves `keep`, active leases, AND anything claimed after `watermark`.
    let keep = vec![("historical".to_owned(), "old-004095".to_owned())];
    let pruned = runtime
        .prune_attempts_except(keep, watermark)
        .await
        .unwrap();
    assert!(pruned > 0);
    assert!(matches!(
        runtime
            .acquire(
                request("provider", "claimed-during-scan", 1, RouteSelection::Direct),
                CancellationToken::new(),
            )
            .await,
        Err(RouteError::StaleAttempt)
    ));

    // Active lease fence is still durable after release + stale retry check.
    active.release().await.unwrap();
    assert!(matches!(
        runtime
            .acquire(
                request("provider", "live-job", 1, RouteSelection::Direct),
                CancellationToken::new(),
            )
            .await,
        Err(RouteError::StaleAttempt)
    ));
    // Now that the job is settled and released, explicit retire removes its fence.
    assert!(
        runtime
            .retire_attempt("provider".into(), "live-job".into(), 1)
            .await
            .unwrap()
    );

    // Queue a stale duplicate waiter while a candidate drain is in progress; release_and_retire
    // must NOT delete the persisted fence while that waiter sits in Actor::pending.
    let gated = runtime
        .acquire(
            request("provider", "pending-fence", 1, RouteSelection::Direct),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    runtime
        .stage_catalog(RouteCatalog::default())
        .await
        .unwrap();
    let queued_runtime = runtime.clone();
    let stale_waiter = tokio::spawn(async move {
        queued_runtime
            .acquire(
                request("provider", "pending-fence", 1, RouteSelection::Direct),
                CancellationToken::new(),
            )
            .await
    });
    let mut status = runtime.status();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if status.borrow_and_update().queued_leases >= 1 {
                break;
            }
            status.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    // release_and_retire reaps `gated` without deleting its fence because `stale_waiter` is queued.
    gated.release_and_retire().await.unwrap();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), stale_waiter)
            .await
            .unwrap()
            .unwrap(),
        Err(RouteError::StaleAttempt)
    ));

    owner.close().await.unwrap();
    assert_eq!(
        runtime
            .retire_attempt("provider".into(), "after-close".into(), 1)
            .await,
        Err(RouteError::Unavailable)
    );
    assert_eq!(
        runtime.prune_attempts_except(Vec::new(), 0).await,
        Err(RouteError::Unavailable)
    );
}
