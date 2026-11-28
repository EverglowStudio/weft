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
