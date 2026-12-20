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
async fn validation_uses_private_unix_controller_socket_and_never_touches_tcp_listener() {
    let directory = tempfile::tempdir().unwrap();
    let executable = directory.path().join("fixture-engine.py");
    std::fs::write(&executable, include_str!("fixture_engine.py")).unwrap();
    std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::write(directory.path().join("record-controller-config"), b"").unwrap();

    // Occupy the configured fixed controller TCP port for the entire duration of validation,
    // simulating an active host or competing local listener. Assert zero TCP connections ever
    // reach it (no bearer secret can ever be sent to an unowned TCP listener).
    let occupied_controller = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let fixed_controller = occupied_controller.local_addr().unwrap();
    let tcp_hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let tcp_hits_task = tcp_hits.clone();
    let tcp_watch = tokio::spawn(async move {
        if occupied_controller.accept().await.is_ok() {
            tcp_hits_task.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    });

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
    // validates over a private 0700 Unix domain socket (`external-controller-unix`)
    // without binding or sending bearer secrets over TCP.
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

    // Inspect the recorded controller config from validation.
    let log = std::fs::read_to_string(directory.path().join("controller-configs.jsonl")).unwrap();
    let entries: Vec<serde_json::Value> = log
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(entries.len(), 1);
    assert!(
        entries[0]["external-controller"].is_null(),
        "validation must not configure a TCP external-controller"
    );
    let unix_socket = entries[0]["external-controller-unix"]
        .as_str()
        .expect("validation must use external-controller-unix");
    assert!(unix_socket.ends_with(".sock"));
    assert_eq!(entries[0]["dir_mode"].as_u64(), Some(0o700));
    assert_eq!(entries[0]["config_mode"].as_u64(), Some(0o600));
    assert_eq!(entries[0]["unix_parent_mode"].as_u64(), Some(0o700));
    assert_eq!(entries[0]["has_secret"].as_bool(), Some(true));
    assert_eq!(tcp_hits.load(std::sync::atomic::Ordering::SeqCst), 0);

    tcp_watch.abort();
    runtime.close().await.unwrap();
    owner.close().await.unwrap();
}

#[tokio::test]
async fn standby_activation_and_route_mutations_fail_closed_when_store_is_fenced() {
    use weft_storage::WriterFence;

    let directory = tempfile::tempdir().unwrap();
    let url = database_url(directory.path());
    let observer = fixture_store::open(&url).await.unwrap();

    // Case 1: StandbyRoutes::activate() fails cleanly with Aborted (StaleAttempt)
    // when Owner's underlying Store is ReadOnly, without bumping generation.
    {
        let owner = Owner::open_existing(&url).await.unwrap();
        owner
            .storage(|store| {
                Box::pin(async move {
                    store.set_writer_fence(WriterFence::ReadOnly);
                    Ok(())
                })
            })
            .await
            .unwrap();
        let standby = attach_routes_standby(&owner, None, Default::default())
            .await
            .unwrap();
        assert_eq!(standby.catalog().generation, 0);
        let err = standby
            .activate()
            .await
            .err()
            .expect("ReadOnly activate must fail");
        assert_eq!(err.code, weft_core::ErrorCode::Aborted);
        assert_eq!(observer.route_catalog().await.unwrap().generation, 0);
        assert!(owner.close().await.is_err());
    }

    // Case 2: StandbyRoutes::activate() fails cleanly when Owner's Active writer
    // epoch has been superseded by a successor host.
    {
        let owner = Owner::open_existing(&url).await.unwrap();
        let old_epoch = owner
            .storage(|store| {
                Box::pin(async move {
                    store
                        .promote_writer_epoch(None, "stale-standby")
                        .await
                        .map_err(Owner::storage_error)
                })
            })
            .await
            .unwrap();
        let standby = attach_routes_standby(&owner, None, Default::default())
            .await
            .unwrap();
        let new_epoch = observer
            .promote_writer_epoch(Some(old_epoch), "successor-host")
            .await
            .unwrap();
        assert!(new_epoch > old_epoch);

        let err = standby
            .activate()
            .await
            .err()
            .expect("superseded-epoch activate must fail");
        assert_eq!(err.code, weft_core::ErrorCode::Aborted);
        assert_eq!(observer.route_catalog().await.unwrap().generation, 0);
        assert!(owner.close().await.is_err());
    }

    // Case 3: An active RouteRuntime whose Store epoch is superseded cannot mutate
    // catalog, enablement, or attempt tables.
    {
        let owner = Owner::open_existing(&url).await.unwrap();
        let active_epoch = owner
            .storage(|store| {
                Box::pin(async move {
                    store
                        .promote_writer_epoch(None, "host-blue")
                        .await
                        .map_err(Owner::storage_error)
                })
            })
            .await
            .unwrap();
        let runtime = attach_routes(&owner, None, Default::default())
            .await
            .unwrap();
        let permit = runtime
            .acquire(
                request("provider", "before-fence", 1, RouteSelection::Direct),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        permit.release().await.unwrap();

        let before = observer.route_catalog().await.unwrap();
        assert!(before.generation >= 1);

        // Supersede host-blue's writer epoch from another host.
        observer
            .promote_writer_epoch(Some(active_epoch), "host-green")
            .await
            .unwrap();

        assert_eq!(
            runtime.stage_catalog(RouteCatalog::default()).await,
            Err(RouteError::StaleAttempt)
        );
        assert!(matches!(
            runtime
                .acquire(
                    request("provider", "after-fence", 1, RouteSelection::Direct),
                    CancellationToken::new(),
                )
                .await,
            Err(RouteError::StaleAttempt)
        ));
        assert_eq!(
            runtime
                .retire_attempt("provider".into(), "before-fence".into(), 1)
                .await,
            Err(RouteError::StaleAttempt)
        );
        let watermark = runtime.attempt_watermark();
        assert_eq!(
            runtime.prune_attempts_except(vec![], watermark).await,
            Err(RouteError::StaleAttempt)
        );
        assert_eq!(
            runtime.set_enabled("direct".into(), false).await,
            Err(RouteError::StaleAttempt)
        );

        // Confirm zero DB mutations occurred after fencing.
        let after = observer.route_catalog().await.unwrap();
        assert!(after == before);
        assert!(after.active.direct_enabled);
        assert!(after.candidate.is_none());
        // Original attempt fence is still intact (neither retired nor pruned).
        assert_eq!(
            observer
                .route_claim_attempt("provider", "before-fence", 1)
                .await,
            Err(crate::storage::RouteStoreError::StaleAttempt)
        );

        runtime.close().await.unwrap();
        owner.close().await.unwrap();
    }

    observer.close().await.unwrap();
}

#[tokio::test]
async fn repromoted_host_reload_preserves_direct_disabled_across_pool_change_and_restart() {
    use weft_storage::WriterFence;

    let directory = tempfile::tempdir().unwrap();
    let url = database_url(directory.path());
    let executable = directory.path().join("fixture-engine.py");
    std::fs::write(&executable, include_str!("fixture_engine.py")).unwrap();
    std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();
    let inlet = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let catalog = parsed(inlet.local_addr().unwrap().port());
    drop(inlet);
    let node_id = catalog.nodes[0].id.clone();

    let source = EngineSource::Fixture {
        executable,
        directory: directory.path().to_path_buf(),
        controller: "127.0.0.1:0".parse().unwrap(),
        mode: "normal".into(),
    };

    // Bootstrap schema and stage initial catalog with direct_enabled = true.
    let bootstrap = fixture_store::owner(&url).await.unwrap();
    stage(&bootstrap, catalog.clone()).await;
    bootstrap.close().await.unwrap();

    // Host A promotes 1 -> 2, attaches routes, and serves Direct.
    let owner_a = Owner::open_existing(&url).await.unwrap();
    let epoch_a = owner_a
        .storage(|store| {
            Box::pin(async move {
                store
                    .promote_writer_epoch(Some(1), "host-a")
                    .await
                    .map_err(Owner::storage_error)
            })
        })
        .await
        .unwrap();
    assert_eq!(epoch_a, 2);

    let runtime_a = crate::routes::runtime::attach_route_source(
        &owner_a,
        Some(source.clone()),
        Default::default(),
    )
    .await
    .unwrap();
    let direct_permit_a = runtime_a
        .acquire(
            request(
                "provider",
                "direct-before-demote",
                1,
                RouteSelection::Direct,
            ),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let direct_cancel = direct_permit_a.cancellation();

    // Demote Host A (ReadOnly fence) while keeping runtime_a alive in memory.
    owner_a
        .storage(|store| {
            Box::pin(async move {
                store.set_writer_fence(WriterFence::ReadOnly);
                Ok(())
            })
        })
        .await
        .unwrap();

    // Host B promotes 2 -> 3, attaches routes, disables direct, and closes cleanly.
    let owner_b = Owner::open_existing(&url).await.unwrap();
    let epoch_b = owner_b
        .storage(move |store| {
            Box::pin(async move {
                store
                    .promote_writer_epoch(Some(epoch_a), "host-b")
                    .await
                    .map_err(Owner::storage_error)
            })
        })
        .await
        .unwrap();
    assert_eq!(epoch_b, 3);
    let runtime_b = crate::routes::runtime::attach_route_source(
        &owner_b,
        Some(source.clone()),
        Default::default(),
    )
    .await
    .unwrap();
    runtime_b.set_enabled("direct".into(), false).await.unwrap();
    assert!(!route_catalog(&owner_b).await.unwrap().active.direct_enabled);
    runtime_b.close().await.unwrap();
    owner_b.close().await.unwrap();

    // Original Host A re-promotes 3 -> 4 and reloads from authoritative DB.
    let epoch_a2 = owner_a
        .storage(move |store| {
            Box::pin(async move {
                store
                    .promote_writer_epoch(Some(epoch_b), "host-a")
                    .await
                    .map_err(Owner::storage_error)
            })
        })
        .await
        .unwrap();
    assert_eq!(epoch_a2, 4);

    runtime_a.reload_from_store().await.unwrap();
    // Stale direct lease held across demotion must be revoked when direct is disabled.
    assert!(direct_cancel.is_cancelled());
    drop(direct_permit_a);

    // Direct is now unavailable on re-promoted Host A.
    assert!(matches!(
        runtime_a
            .acquire(
                request("provider", "direct-after-reload", 1, RouteSelection::Direct),
                CancellationToken::new(),
            )
            .await,
        Err(RouteError::Unavailable)
    ));

    // Modify a pool on original Host A; wait deterministically via watch::Receiver for activation.
    let mut status = runtime_a.status();
    let generation_before = status.borrow_and_update().generation;
    let pool = RoutePool {
        id: "pool-after-repromote".into(),
        node_ids: vec![node_id.clone()],
        selected_node: node_id.clone(),
    };
    runtime_a.put_pool(pool.clone()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = status.borrow_and_update().clone();
            if !current.draining && current.generation > generation_before {
                break;
            }
            status.changed().await.unwrap();
        }
    })
    .await
    .expect("pool update should activate cleanly after reload");

    let committed = route_catalog(&owner_a).await.unwrap();
    assert!(
        !committed.active.direct_enabled,
        "pool modification after reload must preserve direct_enabled = false"
    );
    assert!(committed.candidate.is_none());
    assert!(committed.active.pools.contains(&pool));

    // Proxy lease via the updated pool succeeds cleanly with matching generation.
    let proxy_permit = runtime_a
        .acquire(
            request(
                "provider",
                "pool-after-reload",
                1,
                RouteSelection::Pool(pool.id.clone()),
            ),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    proxy_permit.release().await.unwrap();

    runtime_a.close().await.unwrap();
    owner_a.close().await.unwrap();

    // Restart / reopen DB and verify direct_enabled stays false and pool persists.
    let reopened = Owner::open_existing(&url).await.unwrap();
    let after_restart = route_catalog(&reopened).await.unwrap();
    assert!(!after_restart.active.direct_enabled);
    assert!(after_restart.candidate.is_none());
    assert!(after_restart.active.pools.contains(&pool));
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn failed_reload_on_direct_only_host_suspends_admission_until_valid_reload_succeeds() {
    use weft_storage::WriterFence;

    let directory = tempfile::tempdir().unwrap();
    let url = database_url(directory.path());
    let executable = directory.path().join("fixture-engine.py");
    std::fs::write(&executable, include_str!("fixture_engine.py")).unwrap();
    std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();
    let inlet = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let catalog = parsed(inlet.local_addr().unwrap().port());
    drop(inlet);
    let node_id = catalog.nodes[0].id.clone();

    let proxy_source = EngineSource::Fixture {
        executable,
        directory: directory.path().to_path_buf(),
        controller: "127.0.0.1:0".parse().unwrap(),
        mode: "normal".into(),
    };

    // Bootstrap empty direct-enabled database.
    let bootstrap = fixture_store::owner(&url).await.unwrap();
    bootstrap.close().await.unwrap();

    // Direct-only Host A starts and grants direct leases.
    let owner_a = Owner::open_existing(&url).await.unwrap();
    let epoch_a = owner_a
        .storage(|store| {
            Box::pin(async move {
                store
                    .promote_writer_epoch(Some(1), "direct-host-a")
                    .await
                    .map_err(Owner::storage_error)
            })
        })
        .await
        .unwrap();
    let runtime_a = attach_routes(&owner_a, None, Default::default())
        .await
        .unwrap();
    let active_direct = runtime_a
        .acquire(
            request("provider", "direct-initial", 1, RouteSelection::Direct),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let active_direct_cancel = active_direct.cancellation();

    // Demote Host A.
    owner_a
        .storage(|store| {
            Box::pin(async move {
                store.set_writer_fence(WriterFence::ReadOnly);
                Ok(())
            })
        })
        .await
        .unwrap();

    // Proxy-capable Host B promotes, stages an enabled proxy node, and disables direct.
    let owner_b = Owner::open_existing(&url).await.unwrap();
    let epoch_b = owner_b
        .storage(move |store| {
            Box::pin(async move {
                store
                    .promote_writer_epoch(Some(epoch_a), "proxy-host-b")
                    .await
                    .map_err(Owner::storage_error)
            })
        })
        .await
        .unwrap();
    let runtime_b = crate::routes::runtime::attach_route_source(
        &owner_b,
        Some(proxy_source.clone()),
        Default::default(),
    )
    .await
    .unwrap();
    let mut status_b = runtime_b.status();
    let gen_before = status_b.borrow_and_update().generation;
    runtime_b.stage_catalog(catalog).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = status_b.borrow_and_update().clone();
            if !current.draining && current.generation > gen_before {
                break;
            }
            status_b.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    runtime_b.set_enabled("direct".into(), false).await.unwrap();

    // Host A re-promotes (while Host B demotes) and attempts reload_from_store:
    // fails with Unavailable because proxies are enabled and direct is disabled.
    owner_b
        .storage(|store| {
            Box::pin(async move {
                store.set_writer_fence(WriterFence::ReadOnly);
                Ok(())
            })
        })
        .await
        .unwrap();
    let epoch_a2 = owner_a
        .storage(move |store| {
            Box::pin(async move {
                store
                    .promote_writer_epoch(Some(epoch_b), "direct-host-a")
                    .await
                    .map_err(Owner::storage_error)
            })
        })
        .await
        .unwrap();

    assert_eq!(
        runtime_a.reload_from_store().await,
        Err(RouteError::Unavailable)
    );
    assert!(
        active_direct_cancel.is_cancelled(),
        "stale active direct lease must be cancelled when fresh catalog disables direct"
    );
    drop(active_direct);

    // Admission and catalog mutations MUST remain suspended (fail closed) instead of serving stale state.
    assert_eq!(
        runtime_a
            .acquire(
                request(
                    "provider",
                    "direct-while-suspended-1",
                    1,
                    RouteSelection::Direct
                ),
                CancellationToken::new(),
            )
            .await
            .err(),
        Some(RouteError::Unavailable)
    );
    assert_eq!(
        runtime_a.stage_catalog(RouteCatalog::default()).await,
        Err(RouteError::Unavailable)
    );
    assert_eq!(
        runtime_a.set_enabled("direct".into(), true).await,
        Err(RouteError::Unavailable)
    );
    // Repeated failed reload keeps admission suspended.
    assert_eq!(
        runtime_a.reload_from_store().await,
        Err(RouteError::Unavailable)
    );
    assert_eq!(
        runtime_a
            .acquire(
                request(
                    "provider",
                    "direct-while-suspended-2",
                    1,
                    RouteSelection::Direct
                ),
                CancellationToken::new(),
            )
            .await
            .err(),
        Some(RouteError::Unavailable)
    );

    // Restore a direct-only valid catalog via Host B, then reload on Host A.
    owner_a
        .storage(|store| {
            Box::pin(async move {
                store.set_writer_fence(WriterFence::ReadOnly);
                Ok(())
            })
        })
        .await
        .unwrap();
    let epoch_b2 = owner_b
        .storage(move |store| {
            Box::pin(async move {
                store
                    .promote_writer_epoch(Some(epoch_a2), "proxy-host-b")
                    .await
                    .map_err(Owner::storage_error)
            })
        })
        .await
        .unwrap();
    runtime_b.reload_from_store().await.unwrap();
    runtime_b.set_enabled(node_id, false).await.unwrap();
    runtime_b.set_enabled("direct".into(), true).await.unwrap();
    runtime_b.close().await.unwrap();
    owner_b.close().await.unwrap();

    owner_a
        .storage(move |store| {
            Box::pin(async move {
                store
                    .promote_writer_epoch(Some(epoch_b2), "direct-host-a")
                    .await
                    .map_err(Owner::storage_error)
            })
        })
        .await
        .unwrap();

    // Valid reload succeeds and restores direct admission cleanly.
    runtime_a.reload_from_store().await.unwrap();
    let restored = runtime_a
        .acquire(
            request(
                "provider",
                "direct-after-recovery",
                1,
                RouteSelection::Direct,
            ),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    restored.release().await.unwrap();

    runtime_a.close().await.unwrap();
    owner_a.close().await.unwrap();
}
