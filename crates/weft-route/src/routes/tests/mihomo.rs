//! Opt-in release artifact readiness. This does not test an external exit or provider business request.
use super::*;

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[tokio::test]
#[ignore = "requires a preprovisioned pinned Mihomo Linux amd64 archive"]
async fn fixed_mihomo_archive_configuration_and_readiness() {
    use std::os::unix::fs::PermissionsExt;
    let archive =
        std::env::var_os("WEFT_P06_MIHOMO_ARCHIVE").expect("explicit fixture archive path");
    let artifact = MihomoArtifact::verify(archive.into()).await.unwrap();
    let directory = tempfile::tempdir().unwrap();
    let controller = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let inlet = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let address = controller.local_addr().unwrap();
    let catalog = parsed(inlet.local_addr().unwrap().port());
    let node = catalog.nodes[0].id.clone();
    let owner = fixture_store::owner("sqlite::memory:").await.unwrap();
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
    drop((controller, inlet));
    let runtime = crate::routes::attach_routes(
        &owner,
        Some(RouteEngineConfig {
            artifact,
            directory: directory.path().to_path_buf(),
            controller: address,
        }),
        Default::default(),
    )
    .await
    .unwrap();
    let _permit = runtime
        .acquire(
            request("readiness", "readiness", 1, RouteSelection::Node(node)),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let generation = generation_directory(directory.path());
    assert_eq!(
        std::fs::metadata(&generation).unwrap().permissions().mode() & 0o777,
        0o700
    );
    assert_eq!(
        std::fs::metadata(generation.join("config.yaml"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    let status = runtime.status().borrow().clone();
    assert!(!status.closed);
    assert!(status.failure.is_none());
    owner.close().await.unwrap();
    assert!(!generation.exists());
}
