use super::*;
use engine::EngineSource;
use std::{os::unix::fs::PermissionsExt, path::Path};

async fn setup(mode: &str) -> (tempfile::TempDir, Arc<Owner>, EngineSource, RouteCatalog) {
    let directory = tempfile::tempdir().unwrap();
    let executable = directory.path().join("fixture-engine.py");
    std::fs::write(&executable, include_str!("fixture_engine.py")).unwrap();
    std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();
    let controller = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let inlet = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let catalog = parsed(inlet.local_addr().unwrap().port());
    let owner = fixture_store::owner(&database_url(directory.path()))
        .await
        .unwrap();
    stage(&owner, catalog.clone()).await;
    let source = EngineSource::Fixture {
        executable,
        directory: directory.path().to_path_buf(),
        controller: controller.local_addr().unwrap(),
        mode: mode.into(),
    };
    (directory, owner, source, catalog)
}

fn database_url(directory: &Path) -> String {
    format!("sqlite:{}", directory.join("routes.sqlite").display())
}

async fn stage(owner: &Owner, catalog: RouteCatalog) {
    owner
        .storage_write(move |store| {
            Box::pin(async move {
                store
                    .route_stage_catalog(catalog)
                    .await
                    .map_err(|error| connect_error(error.into()))
            })
        })
        .await
        .unwrap();
}

async fn validation_pid(directory: &Path) -> i32 {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            for entry in std::fs::read_dir(directory).unwrap() {
                if let Ok(pid) =
                    std::fs::read_to_string(entry.unwrap().path().join("validation-pid"))
                    && let Ok(pid) = pid.parse()
                {
                    return pid;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn dropped_attach_and_concurrent_close_reap_validation_before_owner_returns() {
    for drop_attach in [true, false] {
        let (directory, owner, source, catalog) = setup("hold-validation").await;
        let attaching_owner = owner.clone();
        let attaching = tokio::spawn(async move {
            crate::routes::runtime::attach_route_source(
                &attaching_owner,
                Some(source),
                Default::default(),
            )
            .await
        });
        let pid = validation_pid(directory.path()).await;
        assert!(owner.close_hook::<RouteRuntime>().is_some());
        if drop_attach {
            attaching.abort();
        }
        tokio::time::timeout(Duration::from_secs(7), owner.close())
            .await
            .unwrap()
            .unwrap();
        match attaching.await {
            Err(error) => assert!(drop_attach && error.is_cancelled()),
            Ok(result) => assert!(result.is_err()),
        }
        assert_eq!(
            nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None),
            Err(nix::errno::Errno::ESRCH)
        );
        assert!(!directory.path().join("launch-events").exists());
        let store = fixture_store::open(&database_url(directory.path()))
            .await
            .unwrap();
        let state = store.route_catalog().await.unwrap();
        assert!(state.active == RouteCatalog::default());
        assert!(state.candidate == Some(catalog));
        // Failed validation consumes a reservation, never a catalog commit.
        assert_eq!(state.generation, 1);
        store.close().await.unwrap();
    }
}

#[tokio::test]
async fn dropped_acquire_during_validation_cannot_launch_after_owner_close() {
    let (directory, owner, runtime, node) = fixture("normal").await;
    let existing = runtime
        .acquire(
            request(
                "provider-b",
                "existing",
                1,
                RouteSelection::Node(node.clone()),
            ),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let events = std::fs::read_to_string(directory.path().join("launch-events")).unwrap();
    std::fs::write(directory.path().join("hold-next-validation"), b"").unwrap();
    let starting = tokio::spawn(async move {
        runtime
            .acquire(
                request("provider-a", "starting", 1, RouteSelection::Node(node)),
                CancellationToken::new(),
            )
            .await
    });
    let pid = validation_pid(directory.path()).await;
    starting.abort();
    match starting.await {
        Err(error) => assert!(error.is_cancelled()),
        Ok(_) => panic!("dropped acquire must remain cancelled"),
    }
    tokio::time::timeout(Duration::from_secs(7), owner.close())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None),
        Err(nix::errno::Errno::ESRCH)
    );
    assert!(existing.cancellation().is_cancelled());
    assert_eq!(
        std::fs::read_to_string(directory.path().join("launch-events")).unwrap(),
        events
    );
}

#[tokio::test]
async fn failed_candidate_preserves_last_good_and_can_be_explicitly_restored_after_reopen() {
    for (server, error) in [
        ("reject-config.invalid", RouteError::Engine),
        ("wrong-version.invalid", RouteError::Artifact),
    ] {
        let (directory, owner, source, good) = setup("normal").await;
        let runtime = crate::routes::runtime::attach_route_source(
            &owner,
            Some(source.clone()),
            Default::default(),
        )
        .await
        .unwrap();
        let permit = runtime
            .acquire(
                request(
                    "provider",
                    "last-good",
                    1,
                    RouteSelection::Node(good.nodes[0].id.clone()),
                ),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let generation = crate::routes::route_catalog(&owner)
            .await
            .unwrap()
            .generation;
        let old_pid: i32 =
            std::fs::read_to_string(generation_directory(directory.path()).join("pid"))
                .unwrap()
                .parse()
                .unwrap();
        let mut bad = good.clone();
        bad.nodes[0].trojan.server = server.into();
        bad.nodes[0].revision = "failed-candidate".into();
        runtime.stage_catalog(bad.clone()).await.unwrap();
        permit.release().await.unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), runtime.failure())
                .await
                .unwrap(),
            error
        );
        assert!(runtime.status().borrow().closed);
        assert_eq!(
            nix::sys::signal::kill(nix::unistd::Pid::from_raw(old_pid), None),
            Err(nix::errno::Errno::ESRCH)
        );
        assert_eq!(
            owner.close().await.unwrap_err().code,
            weft_core::ErrorCode::Unavailable
        );

        let owner = fixture_store::owner(&database_url(directory.path()))
            .await
            .unwrap();
        let state = crate::routes::route_catalog(&owner).await.unwrap();
        assert!(state.active == good);
        assert!(state.candidate == Some(bad));
        assert!(state.generation > generation);
        // Recovery is an explicit host action using the existing storage API.
        // No request is replayed and no alternate node is selected.
        stage(&owner, state.active).await;
        let restored =
            crate::routes::runtime::attach_route_source(&owner, Some(source), Default::default())
                .await
                .unwrap();
        let state = crate::routes::route_catalog(&owner).await.unwrap();
        assert!(state.active == good);
        assert!(state.candidate.is_none());
        assert!(state.generation > generation);
        assert_eq!(restored.status().borrow().active_leases, 0);
        owner.close().await.unwrap();
    }
}

#[tokio::test]
async fn standby_verification_makes_zero_db_writes_and_activates_only_on_promotion() {
    use sea_orm::{SqliteTransactionMode, TransactionOptions, TransactionTrait};

    let directory = tempfile::tempdir().unwrap();
    let url = database_url(directory.path());
    let writer = fixture_store::open(&url).await.unwrap();
    let inlet = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let catalog = parsed(inlet.local_addr().unwrap().port());
    drop(inlet);
    writer.route_stage_catalog(catalog.clone()).await.unwrap();

    let owner = Owner::open_existing(&url).await.unwrap();
    let executable = directory.path().join("fixture-engine.py");
    std::fs::write(&executable, include_str!("fixture_engine.py")).unwrap();
    std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();

    // Hold a real SQLite IMMEDIATE write transaction in another pool so any DB
    // write from standby verification would block or fail.
    let held_write = writer
        .connection()
        .begin_with_options(TransactionOptions {
            sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
            ..Default::default()
        })
        .await
        .unwrap();

    // Direct-only standby fails closed when catalog has enabled proxy nodes, without writing.
    let no_engine = tokio::time::timeout(
        Duration::from_secs(2),
        attach_routes_standby(&owner, None, Default::default()),
    )
    .await
    .expect("standby check must not block on held DB writer");
    assert!(matches!(no_engine, Err(RouteError::Unavailable)));

    // Standby with an engine verifies artifact + catalog strictly read-only.
    let source = EngineSource::Fixture {
        executable,
        directory: directory.path().to_path_buf(),
        controller: "127.0.0.1:0".parse().unwrap(),
        mode: "normal".into(),
    };
    let standby = tokio::time::timeout(
        Duration::from_secs(2),
        crate::routes::runtime::attach_route_source_standby(
            &owner,
            Some(source),
            Default::default(),
        ),
    )
    .await
    .expect("standby must not attempt DB writes while writer transaction is held")
    .unwrap();

    assert_eq!(standby.catalog().generation, 0);
    assert!(standby.catalog().candidate.as_ref() == Some(&catalog));
    assert!(routes(&owner).is_err());

    // Confirm zero mutations occurred while the writer transaction is still held,
    // then release it and double-check via the writer pool too.
    let before_owner = route_catalog(&owner).await.unwrap();
    assert_eq!(before_owner.generation, 0);
    assert!(before_owner.candidate.as_ref() == Some(&catalog));
    assert!(before_owner.active == RouteCatalog::default());

    held_write.commit().await.unwrap();
    let before = writer.route_catalog().await.unwrap();
    assert_eq!(before.generation, 0);
    assert!(before.candidate.as_ref() == Some(&catalog));
    assert!(before.active == RouteCatalog::default());

    // Promotion runs Actor::rebuild() and attaches active routing.
    let runtime = standby.activate().await.unwrap();
    assert!(routes(&owner).is_ok());
    let after = writer.route_catalog().await.unwrap();
    assert!(after.generation >= 1);
    assert!(after.active == catalog);
    assert!(after.candidate.is_none());

    let permit = runtime
        .acquire(
            request(
                "provider",
                "post-promotion",
                1,
                RouteSelection::Node(after.active.nodes[0].id.clone()),
            ),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    permit.release().await.unwrap();
    owner.close().await.unwrap();
    writer.close().await.unwrap();
}

#[tokio::test]
async fn standby_rejects_tampered_mihomo_archive_without_db_writes() {
    let directory = tempfile::tempdir().unwrap();
    let url = database_url(directory.path());
    let owner = fixture_store::owner(&url).await.unwrap();
    let archive_path = directory.path().join("mihomo.gz");
    let expected = b"verified-archive-bytes".to_vec();
    std::fs::write(&archive_path, &expected).unwrap();
    let artifact = MihomoArtifact::test_fixture(archive_path.clone(), expected);

    // Intact archive passes standby verification with zero generation bumps.
    let standby = RouteRuntime::open_standby(
        &owner,
        Some(RouteEngineConfig {
            artifact: artifact.clone(),
            directory: directory.path().to_path_buf(),
            controller: "127.0.0.1:0".parse().unwrap(),
        }),
        Default::default(),
    )
    .await
    .unwrap();
    assert_eq!(standby.catalog().generation, 0);
    drop(standby);

    // Tamper with the on-disk archive and confirm standby fails closed with Artifact.
    std::fs::write(&archive_path, b"tampered-archive-bytes").unwrap();
    let result = attach_routes_standby(
        &owner,
        Some(RouteEngineConfig {
            artifact,
            directory: directory.path().to_path_buf(),
            controller: "127.0.0.1:0".parse().unwrap(),
        }),
        Default::default(),
    )
    .await;
    assert!(matches!(result, Err(RouteError::Artifact)));
    assert_eq!(route_catalog(&owner).await.unwrap().generation, 0);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn validation_binds_ephemeral_controller_port_and_avoids_fixed_port_collision() {
    let directory = tempfile::tempdir().unwrap();
    let executable = directory.path().join("fixture-engine.py");
    std::fs::write(&executable, include_str!("fixture_engine.py")).unwrap();
    std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();

    // Occupy the configured fixed controller port for the entire duration of validation,
    // simulating an active host's fixed controller port.
    let occupied_controller = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let fixed_controller = occupied_controller.local_addr().unwrap();

    let inlet = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let catalog = parsed(inlet.local_addr().unwrap().port());
    drop(inlet);

    let owner = fixture_store::owner(&database_url(directory.path()))
        .await
        .unwrap();
    stage(&owner, catalog.clone()).await;

    // Non-loopback controller must still be rejected.
    let bad_source = EngineSource::Fixture {
        executable: executable.clone(),
        directory: directory.path().to_path_buf(),
        controller: "0.0.0.0:19090".parse().unwrap(),
        mode: "normal".into(),
    };
    assert!(matches!(
        crate::routes::runtime::attach_route_source_standby(
            &owner,
            Some(bad_source),
            Default::default(),
        )
        .await,
        Err(RouteError::Invalid)
    ));

    // With fixed_controller held open by `occupied_controller`, standby + activate
    // must validate on an ephemeral loopback port without EADDRINUSE.
    let source = EngineSource::Fixture {
        executable,
        directory: directory.path().to_path_buf(),
        controller: fixed_controller,
        mode: "normal".into(),
    };
    let standby = crate::routes::runtime::attach_route_source_standby(
        &owner,
        Some(source),
        Default::default(),
    )
    .await
    .unwrap();
    let runtime = standby.activate().await.unwrap();
    assert!(route_catalog(&owner).await.unwrap().active == catalog);

    drop(occupied_controller);
    runtime.close().await.unwrap();
    owner.close().await.unwrap();
}
