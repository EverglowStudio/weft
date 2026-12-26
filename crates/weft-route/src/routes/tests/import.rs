use super::*;

const URL: &str = "https://subscription.invalid/feed";
const REFRESHED: &str = r#"
proxies:
  - {name: fixture-node, type: trojan, server: changed.invalid, port: 443, password: synthetic}
  - {name: added-node, type: trojan, server: added.invalid, port: 443, password: synthetic}
"#;

async fn import(runtime: &RouteRuntime, bytes: &str, port: u16) -> Result<(), RouteError> {
    runtime
        .import_subscription(
            "fixture".into(),
            URL.into(),
            bytes.as_bytes().to_vec(),
            port,
        )
        .await
}

async fn acquire(
    runtime: &RouteRuntime,
    selection: RouteSelection,
) -> Result<RoutePermit, RouteError> {
    runtime
        .acquire(
            request("provider", "import", 1, selection),
            CancellationToken::new(),
        )
        .await
}

#[test]
fn private_feed_labels_keep_their_original_identity_across_refreshes() {
    let link = "https://subscription.invalid/feed?token=synthetic%2Dmarker";
    for label in [
        link,
        "label synthetic-secret",
        "label exit.invalid",
        "access_token=other-private-value",
        "copied synthetic-marker",
    ] {
        let bytes = SUBSCRIPTION.replace("fixture-node", &format!("'{label}'"));
        let feed = |catalog: &RouteCatalog, port| {
            parse_subscription(catalog, "fixture", link, bytes.as_bytes(), port).unwrap()
        };
        let mut catalog = feed(&RouteCatalog::default(), 18001);
        let id = format!(
            "node-{}",
            blake3::hash(format!("fixture\0{label}").as_bytes()).to_hex()
        );
        assert_eq!(catalog.nodes[0].id, id);
        assert_eq!(catalog.nodes[0].name, id);
        assert!(subscription::public_name(&catalog.nodes[0], &catalog.subscriptions).is_none());
        catalog.nodes[0].enabled = false;
        let updated = feed(&catalog, 20000);
        assert!(updated == catalog);
    }
}

#[tokio::test]
async fn direct_only_import_survives_reopen_and_refresh_preserves_the_direct_switch() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite:{}",
        directory.path().join("routes.sqlite").display()
    );
    let owner = fixture_store::owner(&url).await.unwrap();
    let runtime = attach_routes(&owner, None, Default::default())
        .await
        .unwrap();
    runtime.set_enabled("direct".into(), false).await.unwrap();
    import(&runtime, SUBSCRIPTION, 18001).await.unwrap();
    // A subsequent command observes the activated catalog once all leases have drained.
    assert!(matches!(
        acquire(&runtime, RouteSelection::Direct).await,
        Err(RouteError::Unavailable)
    ));
    let mut expected = parsed(18001);
    expected.direct_enabled = false;
    expected.nodes[0].enabled = false;
    let saved = route_catalog(&owner).await.unwrap();
    assert!(saved.active == expected && saved.candidate.is_none());
    owner.close().await.unwrap();

    let owner = Owner::open_existing(&url).await.unwrap();
    let runtime = attach_routes(&owner, None, Default::default())
        .await
        .unwrap();
    let reopened = route_catalog(&owner).await.unwrap();
    assert!(reopened.active == expected && reopened.candidate.is_none());
    assert_eq!(
        import(&runtime, "proxies: []", 20000).await,
        Err(RouteError::Invalid)
    );
    assert!(route_catalog(&owner).await.unwrap() == reopened);

    import(&runtime, REFRESHED, 20000).await.unwrap();
    assert!(matches!(
        acquire(&runtime, RouteSelection::Direct).await,
        Err(RouteError::Unavailable)
    ));
    let refreshed = route_catalog(&owner).await.unwrap();
    assert!(refreshed.candidate.is_none());
    let catalog = refreshed.active;
    assert!(!catalog.direct_enabled);
    assert_eq!(catalog.subscriptions.len(), 1);
    assert_ne!(
        catalog.subscriptions[0].revision,
        expected.subscriptions[0].revision
    );
    assert_eq!(catalog.nodes.len(), 2);
    assert!(catalog.nodes.iter().all(|node| !node.enabled));
    let old = &expected.nodes[0];
    let updated = catalog.nodes.iter().find(|node| node.id == old.id).unwrap();
    assert_eq!(updated.mixed_port, old.mixed_port);
    assert_ne!(updated.revision, old.revision);
    runtime.set_enabled("direct".into(), true).await.unwrap();
    let permit = acquire(&runtime, RouteSelection::Direct).await.unwrap();
    assert!(matches!(permit.lease().endpoint, RouteEndpoint::Direct));
    permit.release().await.unwrap();
    owner.close().await.unwrap();
}

#[tokio::test]
async fn direct_only_rejects_enabled_catalogs_and_proxy_requests_even_while_draining() {
    let owner = fixture_store::owner("sqlite::memory:").await.unwrap();
    let runtime = attach_routes(&owner, None, Default::default())
        .await
        .unwrap();
    import(&runtime, SUBSCRIPTION, 18001).await.unwrap();
    let permit = acquire(&runtime, RouteSelection::Direct).await.unwrap();
    let node = parsed(18001).nodes[0].id.clone();
    runtime
        .put_pool(RoutePool {
            id: "pool".into(),
            node_ids: vec![node.clone()],
            selected_node: node.clone(),
        })
        .await
        .unwrap();
    let pending = route_catalog(&owner).await.unwrap();
    assert!(pending.candidate.is_some());
    assert_eq!(
        runtime.stage_catalog(parsed(18001)).await,
        Err(RouteError::Unavailable)
    );
    assert_eq!(
        runtime.set_enabled(node.clone(), true).await,
        Err(RouteError::Unavailable)
    );
    assert!(route_catalog(&owner).await.unwrap() == pending);
    for selection in [
        RouteSelection::Node(node),
        RouteSelection::Pool("pool".into()),
    ] {
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(2), acquire(&runtime, selection))
                .await
                .unwrap(),
            Err(RouteError::Unavailable)
        ));
    }
    assert!(!permit.cancellation().is_cancelled());
    permit.release().await.unwrap();
    assert!(matches!(
        acquire(&runtime, RouteSelection::Pool("pool".into())).await,
        Err(RouteError::Unavailable)
    ));
    assert!(route_catalog(&owner).await.unwrap().active == pending.candidate.unwrap());
    owner.close().await.unwrap();
}

#[tokio::test]
async fn direct_only_import_does_not_overwrite_an_enabled_candidate_staged_by_the_owner() {
    let owner = fixture_store::owner("sqlite::memory:").await.unwrap();
    let runtime = attach_routes(&owner, None, Default::default())
        .await
        .unwrap();
    owner
        .storage_write(|store| {
            Box::pin(async move {
                store
                    .route_stage_catalog(parsed(18001))
                    .await
                    .map_err(|error| connect_error(error.into()))
            })
        })
        .await
        .unwrap();
    let before = route_catalog(&owner).await.unwrap();
    assert_eq!(
        runtime
            .import_subscription(
                "another".into(),
                URL.into(),
                SUBSCRIPTION.as_bytes().to_vec(),
                20000
            )
            .await,
        Err(RouteError::Unavailable)
    );
    assert!(route_catalog(&owner).await.unwrap() == before);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn direct_only_reopen_rejects_enabled_active_or_candidate_without_replacing_either() {
    for (active, candidate) in [(true, None), (true, Some(false)), (false, Some(true))] {
        let directory = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite:{}",
            directory.path().join("routes.sqlite").display()
        );
        let store = fixture_store::open(&url).await.unwrap();
        let mut catalog = parsed(18001);
        catalog.nodes[0].enabled = active;
        store.route_stage_catalog(catalog.clone()).await.unwrap();
        let staged = store.route_reserve_generation().await.unwrap();
        store.route_activate_catalog(&staged).await.unwrap();
        if let Some(enabled) = candidate {
            catalog.nodes[0].enabled = enabled;
            store.route_stage_catalog(catalog).await.unwrap();
        }
        let before = store.route_catalog().await.unwrap();
        store.close().await.unwrap();
        let owner = Owner::open_existing(&url).await.unwrap();
        assert!(matches!(
            attach_routes(&owner, None, Default::default()).await,
            Err(error) if error.code == weft_core::ErrorCode::Unavailable
        ));
        let after = route_catalog(&owner).await.unwrap();
        assert!(after.active == before.active && after.candidate == before.candidate);
        assert_eq!(after.generation, before.generation + 1);
        assert_eq!(
            owner.close().await.unwrap_err().code,
            weft_core::ErrorCode::Unavailable
        );
    }
}

#[cfg(all(unix, not(target_os = "tvos")))]
#[tokio::test]
async fn engine_import_preserves_disabled_nodes_and_enables_new_ones() {
    let (_directory, owner, runtime, node) = fixture("normal").await;
    runtime.set_enabled(node, false).await.unwrap();
    let before = route_catalog(&owner).await.unwrap().active;
    let inlet = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let port = inlet.local_addr().unwrap().port();
    let expected = parse_subscription(&before, "fixture", URL, REFRESHED.as_bytes(), port).unwrap();
    let added = expected
        .nodes
        .iter()
        .find(|node| node.name == "added-node")
        .unwrap();
    assert!(added.enabled);
    drop(inlet);
    import(&runtime, REFRESHED, port).await.unwrap();
    let permit = acquire(&runtime, RouteSelection::Node(added.id.clone()))
        .await
        .unwrap();
    assert!(matches!(
        permit.lease().endpoint,
        RouteEndpoint::Mixed { .. }
    ));
    assert!(route_catalog(&owner).await.unwrap().active == expected);
    permit.release().await.unwrap();
    owner.close().await.unwrap();
}
