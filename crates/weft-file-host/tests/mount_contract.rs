//! Real host/SQLite/CAS/Connect contracts. No filesystem mount is emulated.
#![cfg(any(target_os = "macos", target_os = "linux"))]

use std::{path::Path, sync::Arc, time::Duration};
use weft_file_host::{
    Config, FileHost,
    mount::{MountHost, MountOptions},
};
use weft_mount_bridge as wire;
use weft_mount_catalog::{CatalogStore, MountConfig};
use weft_storage::items::{ItemContentKind, ItemMutation, ItemSpaceKey};

#[path = "mount_contract/derived.rs"]
mod derived;

fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}
fn config(root: &Path) -> Config {
    Config {
        data_root: root.to_owned(),
        log_filter: "off".into(),
        ingest: weft_ingest::Config {
            lease_ms: 3000,
            call_timeout: Duration::from_secs(30),
            provider_capacity: Default::default(),
            max_staging_bytes: 8 * 1024 * 1024,
        },
    }
}

struct Fixture {
    temporary: tempfile::TempDir,
    host: Arc<FileHost>,
    mount: Arc<MountHost>,
    options: MountOptions,
}
impl Fixture {
    async fn new() -> Self {
        Self::with_namespace(None).await
    }

    async fn with_namespace(
        namespace: Option<Arc<dyn weft_mount_catalog::DerivedNamespace>>,
    ) -> Self {
        Self::with_sources(namespace, None).await
    }

    async fn with_sources(
        namespace: Option<Arc<dyn weft_mount_catalog::DerivedNamespace>>,
        remote: Option<weft_file_cache::ReadPeer>,
    ) -> Self {
        let temporary = tempfile::tempdir().unwrap();
        let host = FileHost::initialize(config(&temporary.path().join("library")))
            .await
            .unwrap();
        let space = ItemSpaceKey {
            app_id: "mount-host-contract".into(),
            workspace_id: id(),
        };
        let root = host
            .platform()
            .item_mutate(
                &space,
                &id(),
                None,
                &[ItemMutation::Create {
                    types: vec![weft_storage::items::DIRECTORY_TYPE.into()],
                    temp_id: "root".into(),
                    kind: ItemContentKind::Metadata,
                    title: "Root".into(),
                    properties: Default::default(),
                    file: None,
                }],
            )
            .await
            .unwrap();
        let options = MountOptions {
            filesystem_type: weft_mount_bridge::FileSystemType::parse("weftfs".into()).unwrap(),
            derived_namespace: namespace,
            catalog: MountConfig {
                mount_id: id(),
                space,
                root_item_id: root.created_items["root"].clone(),
                max_realized_entries: 10_000,
            },
            cache: Default::default(),
            writeback: weft_writeback::Limits {
                max_dirty_bytes: 32 * 1024 * 1024,
                max_sessions: 128,
                max_operations_per_session: 1024,
            },
            uid: 501,
            gid: 20,
            volume_name: "Weft contract".into(),
            remote,
        };
        let mount = host.initialize_mount(options.clone()).await.unwrap();
        Self {
            temporary,
            host,
            mount,
            options,
        }
    }
}

#[cfg(target_os = "macos")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_remote_body_preserves_the_mount_and_the_open_reader() {
    use futures::FutureExt;
    use weft_core::{
        client::Client,
        files::FileStore,
        lan::{AccessConfig, serve_ssh_loopback},
        service::Owner,
    };
    use weft_storage::items::{DIRECTORY_RELATION, ItemFile, ItemOrderTarget, ItemRef};

    const HELD: &[u8] = b"fixed content that has not been adopted yet";
    const PRESENT: &[u8] = b"cold content already published on the peer";

    let source = tempfile::tempdir().unwrap();
    let files = FileStore::open(source.path().join("cas")).unwrap();
    let held_input = source.path().join("held.bin");
    let present_input = source.path().join("present.bin");
    std::fs::write(&held_input, HELD).unwrap();
    std::fs::write(&present_input, PRESENT).unwrap();
    let present = files.import_file(&present_input).unwrap();
    let held_hash = blake3::hash(HELD).to_hex().to_string();

    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let peer = weft_file_cache::ReadPeer::from(
        Client::authenticated_loopback(&origin, MOUNT_TOKEN).unwrap(),
    );
    let access = AccessConfig::new(MOUNT_TOKEN).unwrap().with_files(
        weft_core::lan::LanFileAccess::with_authorizers(
            files.clone(),
            std::sync::Arc::new(|_, _| Box::pin(async { Ok(None) })),
            std::sync::Arc::new(|_, _| Box::pin(async { true })),
        ),
    );
    let remote_stop = weft_core::CancellationToken::new();
    let remote = tokio::spawn(serve_ssh_loopback(
        listener,
        owner.clone(),
        std::sync::Arc::new(|_, _| Ok(())),
        remote_stop.clone(),
        access,
    ));

    let f = Fixture::with_sources(None, Some(peer.clone())).await;
    let mut mutations = Vec::new();
    for (name, hash, size) in [
        ("held.bin", held_hash.clone(), HELD.len() as u64),
        ("present.bin", present.hash, present.size),
    ] {
        mutations.extend([
            ItemMutation::Create {
                temp_id: name.into(),
                kind: ItemContentKind::File,
                types: Vec::new(),
                title: name.into(),
                properties: Default::default(),
                file: Some(ItemFile {
                    hash,
                    size,
                    media_type: "application/octet-stream".into(),
                }),
            },
            ItemMutation::Link {
                temp_id: id(),
                relation: DIRECTORY_RELATION.into(),
                parent: ItemRef::Id(f.options.catalog.root_item_id.clone()),
                child: ItemRef::Temp(name.into()),
                name: name.into(),
                order: ItemOrderTarget::End,
                types: Vec::new(),
                properties: Default::default(),
            },
        ]);
    }
    f.host
        .platform()
        .item_mutate(&f.options.catalog.space, &id(), None, &mutations)
        .await
        .unwrap();

    let (url, stop, server) = serve_mount(f.mount.clone()).await;
    let client = wire::MountClient::authenticated_loopback(&url, MOUNT_TOKEN).unwrap();
    let mount_id = f.options.catalog.mount_id.clone();
    let info = client
        .bootstrap(wire::BootstrapRequest {
            mount_id: mount_id.clone(),
            process: weft_file_host::mount::extension_process_identity(std::process::id(), id())
                .unwrap(),
        })
        .await
        .unwrap();
    let root = client.get_root(mount_id).await.unwrap();
    let root_target = wire::ItemRequest {
        session: info.session.clone(),
        item: root.entry.identity(),
        native_incarnation: root.native_incarnation,
    };

    let mut reads = Vec::new();
    for name in ["held.bin", "present.bin"] {
        let file = client
            .lookup(wire::LookupRequest {
                target: root_target.clone(),
                name: name.into(),
            })
            .await
            .unwrap();
        let opened = client
            .open(wire::OpenRequest {
                target: wire::ItemRequest {
                    session: info.session.clone(),
                    item: file.entry.identity(),
                    native_incarnation: file.native_incarnation,
                },
                handle_id: id(),
                mode: wire::OpenMode::Read,
            })
            .await
            .unwrap();
        reads.push(wire::ReadRequest {
            handle: wire::HandleRequest {
                session: info.session.clone(),
                handle_id: opened.handle_id,
            },
            offset: 0,
            length: 1024,
        });
    }
    let [held, present]: [_; 2] = reads.try_into().unwrap();
    assert!(
        matches!(
            client.read(held.clone()).await,
            Err(wire::MountError::Failure {
                code: wire::FailureCode::Unavailable,
                message,
                resource: None,
            }) if message == "remote file content unavailable"
        ),
        "only the unavailable read should fail"
    );
    assert!(
        f.mount.wait_failure().now_or_never().is_none(),
        "an ordinary missing remote body must not fail the mount"
    );
    assert_eq!(client.read(present.clone()).await.unwrap().data, PRESENT);
    assert_eq!(files.import_file(&held_input).unwrap().hash, held_hash);
    assert_eq!(client.read(held.clone()).await.unwrap().data, HELD);
    client.close(held.handle).await.unwrap();
    client.close(present.handle).await.unwrap();
    client.detach(info.session).await.unwrap();
    f.host.close().await.unwrap();
    client.close_transport().await;
    stop.cancel();
    server.await.unwrap().unwrap();
    peer.close().await;
    remote_stop.cancel();
    remote.await.unwrap().unwrap();
    owner.close().await.unwrap();
}

#[cfg(target_os = "macos")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn transient_remote_outage_preserves_the_mount_and_the_open_reader() {
    use futures::FutureExt;
    use weft_core::{
        client::Client,
        files::{CHUNK_SIZE, FileStore},
        lan::{AccessConfig, serve_ssh_loopback},
        service::Owner,
    };
    use weft_storage::items::{DIRECTORY_RELATION, ItemFile, ItemOrderTarget, ItemRef};

    let payload: Vec<u8> = (0..(CHUNK_SIZE * 2)).map(|i| (i % 251) as u8).collect();
    let source = tempfile::tempdir().unwrap();
    let files = FileStore::open(source.path().join("cas")).unwrap();
    let input = source.path().join("restarting.bin");
    std::fs::write(&input, &payload).unwrap();
    let manifest = files.import_file(&input).unwrap();

    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let origin = format!("http://{addr}");
    let peer = weft_file_cache::ReadPeer::from(
        Client::authenticated_loopback(&origin, MOUNT_TOKEN).unwrap(),
    );
    let access = AccessConfig::new(MOUNT_TOKEN).unwrap().with_files(
        weft_core::lan::LanFileAccess::with_authorizers(
            files.clone(),
            std::sync::Arc::new(|_, _| Box::pin(async { Ok(None) })),
            std::sync::Arc::new(|_, _| Box::pin(async { true })),
        ),
    );
    let remote_stop = weft_core::CancellationToken::new();
    let remote = tokio::spawn(serve_ssh_loopback(
        listener,
        owner.clone(),
        std::sync::Arc::new(|_, _| Ok(())),
        remote_stop.clone(),
        access,
    ));

    let f = Fixture::with_sources(None, Some(peer.clone())).await;
    f.host
        .platform()
        .item_mutate(
            &f.options.catalog.space,
            &id(),
            None,
            &[
                ItemMutation::Create {
                    temp_id: "restarting.bin".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: "restarting.bin".into(),
                    properties: Default::default(),
                    file: Some(ItemFile {
                        hash: manifest.hash.clone(),
                        size: manifest.size,
                        media_type: "application/octet-stream".into(),
                    }),
                },
                ItemMutation::Link {
                    temp_id: id(),
                    relation: DIRECTORY_RELATION.into(),
                    parent: ItemRef::Id(f.options.catalog.root_item_id.clone()),
                    child: ItemRef::Temp("restarting.bin".into()),
                    name: "restarting.bin".into(),
                    order: ItemOrderTarget::End,
                    types: Vec::new(),
                    properties: Default::default(),
                },
            ],
        )
        .await
        .unwrap();

    let (url, stop, server) = serve_mount(f.mount.clone()).await;
    let client = wire::MountClient::authenticated_loopback(&url, MOUNT_TOKEN).unwrap();
    let mount_id = f.options.catalog.mount_id.clone();
    let info = client
        .bootstrap(wire::BootstrapRequest {
            mount_id: mount_id.clone(),
            process: weft_file_host::mount::extension_process_identity(std::process::id(), id())
                .unwrap(),
        })
        .await
        .unwrap();
    let root = client.get_root(mount_id).await.unwrap();
    let root_target = wire::ItemRequest {
        session: info.session.clone(),
        item: root.entry.identity(),
        native_incarnation: root.native_incarnation,
    };
    let file = client
        .lookup(wire::LookupRequest {
            target: root_target,
            name: "restarting.bin".into(),
        })
        .await
        .unwrap();
    let opened = client
        .open(wire::OpenRequest {
            target: wire::ItemRequest {
                session: info.session.clone(),
                item: file.entry.identity(),
                native_incarnation: file.native_incarnation,
            },
            handle_id: id(),
            mode: wire::OpenMode::Read,
        })
        .await
        .unwrap();
    let handle = wire::HandleRequest {
        session: info.session.clone(),
        handle_id: opened.handle_id,
    };
    let chunk0 = wire::ReadRequest {
        handle: handle.clone(),
        offset: 0,
        length: 64,
    };
    let chunk1 = wire::ReadRequest {
        handle: handle.clone(),
        offset: CHUNK_SIZE as u64,
        length: 64,
    };

    // Prime chunk 0 and a cached ticket before stopping the remote peer.
    assert_eq!(
        client.read(chunk0.clone()).await.unwrap().data,
        &payload[0..64]
    );

    // Stop the remote server so cold reads fail with a transient transport error.
    remote_stop.cancel();
    remote.await.unwrap().unwrap();

    assert!(
        matches!(
            client.read(chunk1.clone()).await,
            Err(wire::MountError::Failure {
                code: wire::FailureCode::Unavailable,
                message,
                resource: None,
            }) if message == "remote read peer unavailable"
        ),
        "cold read against stopped peer should fail with Unavailable"
    );
    assert!(
        f.mount.wait_failure().now_or_never().is_none(),
        "a transient remote outage must not fail the mount"
    );
    // Warm cached chunks stay readable while the remote peer is down.
    assert_eq!(client.read(chunk0).await.unwrap().data, &payload[0..64]);

    // Restart the remote server on the same address and verify the same handle recovers.
    let restarted_listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    let restarted_access = AccessConfig::new(MOUNT_TOKEN).unwrap().with_files(
        weft_core::lan::LanFileAccess::with_authorizers(
            files.clone(),
            std::sync::Arc::new(|_, _| Box::pin(async { Ok(None) })),
            std::sync::Arc::new(|_, _| Box::pin(async { true })),
        ),
    );
    let restarted_stop = weft_core::CancellationToken::new();
    let restarted = tokio::spawn(serve_ssh_loopback(
        restarted_listener,
        owner.clone(),
        std::sync::Arc::new(|_, _| Ok(())),
        restarted_stop.clone(),
        restarted_access,
    ));

    assert_eq!(
        client.read(chunk1).await.unwrap().data,
        &payload[CHUNK_SIZE..CHUNK_SIZE + 64]
    );
    assert!(f.mount.wait_failure().now_or_never().is_none());

    client.close(handle).await.unwrap();
    client.detach(info.session).await.unwrap();
    f.host.close().await.unwrap();
    client.close_transport().await;
    stop.cancel();
    server.await.unwrap().unwrap();
    peer.close().await;
    restarted_stop.cancel();
    restarted.await.unwrap().unwrap();
    owner.close().await.unwrap();
}

#[cfg(target_os = "macos")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_write_open_during_remote_outage_preserves_bridge_reads_and_writeback() {
    use futures::FutureExt;
    use weft_core::{
        client::Client,
        files::{CHUNK_SIZE, FileStore},
        lan::{AccessConfig, serve_ssh_loopback},
        service::Owner,
    };
    use weft_storage::items::{DIRECTORY_RELATION, ItemFile, ItemOrderTarget, ItemRef};

    let payload: Vec<u8> = (0..(CHUNK_SIZE * 2)).map(|i| (i % 251) as u8).collect();
    let source = tempfile::tempdir().unwrap();
    let remote_files = FileStore::open(source.path().join("remote-cas")).unwrap();
    let remote_input = source.path().join("remote.bin");
    std::fs::write(&remote_input, &payload).unwrap();
    let remote_manifest = remote_files.import_file(&remote_input).unwrap();

    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let origin = format!("http://{addr}");
    let peer = weft_file_cache::ReadPeer::from(
        Client::authenticated_loopback(&origin, MOUNT_TOKEN).unwrap(),
    );
    let access = AccessConfig::new(MOUNT_TOKEN).unwrap().with_files(
        weft_core::lan::LanFileAccess::with_authorizers(
            remote_files.clone(),
            std::sync::Arc::new(|_, _| Box::pin(async { Ok(None) })),
            std::sync::Arc::new(|_, _| Box::pin(async { true })),
        ),
    );
    let remote_stop = weft_core::CancellationToken::new();
    let remote = tokio::spawn(serve_ssh_loopback(
        listener,
        owner.clone(),
        std::sync::Arc::new(|_, _| Ok(())),
        remote_stop.clone(),
        access,
    ));

    let f = Fixture::with_sources(None, Some(peer.clone())).await;
    let local_input = source.path().join("local.bin");
    std::fs::write(&local_input, b"local-initial-data").unwrap();
    let local_manifest = f.host.files().import_file(local_input).await.unwrap();

    f.host
        .platform()
        .item_mutate(
            &f.options.catalog.space,
            &id(),
            None,
            &[
                ItemMutation::Create {
                    temp_id: "remote.bin".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: "remote.bin".into(),
                    properties: Default::default(),
                    file: Some(ItemFile {
                        hash: remote_manifest.hash.clone(),
                        size: remote_manifest.size,
                        media_type: "application/octet-stream".into(),
                    }),
                },
                ItemMutation::Link {
                    temp_id: id(),
                    relation: DIRECTORY_RELATION.into(),
                    parent: ItemRef::Id(f.options.catalog.root_item_id.clone()),
                    child: ItemRef::Temp("remote.bin".into()),
                    name: "remote.bin".into(),
                    order: ItemOrderTarget::End,
                    types: Vec::new(),
                    properties: Default::default(),
                },
                ItemMutation::Create {
                    temp_id: "local.bin".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: "local.bin".into(),
                    properties: Default::default(),
                    file: Some(ItemFile {
                        hash: local_manifest.hash.clone(),
                        size: local_manifest.size,
                        media_type: "application/octet-stream".into(),
                    }),
                },
                ItemMutation::Link {
                    temp_id: id(),
                    relation: DIRECTORY_RELATION.into(),
                    parent: ItemRef::Id(f.options.catalog.root_item_id.clone()),
                    child: ItemRef::Temp("local.bin".into()),
                    name: "local.bin".into(),
                    order: ItemOrderTarget::End,
                    types: Vec::new(),
                    properties: Default::default(),
                },
            ],
        )
        .await
        .unwrap();

    let (url, stop, server) = serve_mount(f.mount.clone()).await;
    let mount_id = f.options.catalog.mount_id.clone();
    let resource_url = format!(
        "{}?token={MOUNT_TOKEN}&mount={mount_id}",
        url.replacen("http://", "weftfs://", 1)
    );
    let bridge = wire::MountBridge::connect(
        resource_url,
        "weftfs".into(),
        weft_file_host::mount::extension_process_identity(std::process::id(), id()).unwrap(),
    )
    .await
    .unwrap();
    let root = bridge.root_item().await.unwrap();
    let root_id = bridge.retain_item(root).unwrap();
    let remote_snap = bridge
        .lookup_item(root_id, "remote.bin".into())
        .await
        .unwrap();
    let remote_id = bridge.retain_item(remote_snap).unwrap();
    let local_snap = bridge
        .lookup_item(root_id, "local.bin".into())
        .await
        .unwrap();
    let local_id = bridge.retain_item(local_snap).unwrap();

    // Warm chunk 0 on the bridge read handle.
    assert_eq!(
        bridge.read_item(remote_id, 0, 64).await.unwrap().data,
        &payload[0..64]
    );

    // Stop the remote peer, then attempt a write open that requires hydrating chunk 1.
    remote_stop.cancel();
    remote.await.unwrap().unwrap();
    assert!(matches!(
        bridge.open_item(remote_id, wire::OpenMode::Write).await,
        Err(wire::MountError::Failure {
            code: wire::FailureCode::Unavailable,
            message,
            resource: None,
        }) if message == "remote read peer unavailable"
    ));
    assert!(
        f.mount.wait_failure().now_or_never().is_none(),
        "failed remote hydration must not fail the mount"
    );

    // Warm reads and flush on the same item must still use the active read handle, not fail Conflict.
    assert_eq!(
        bridge.read_item(remote_id, 0, 64).await.unwrap().data,
        &payload[0..64]
    );
    bridge.flush_item(remote_id).await.unwrap();

    // Unrelated local writes on the same Writeback runtime must NOT fail with RecoveryRequired.
    bridge
        .write_item(local_id, 0, b"local-ok".to_vec())
        .await
        .unwrap();
    bridge.flush_item(local_id).await.unwrap();
    bridge.close_item(local_id).await.unwrap();

    // Restart the remote peer; cold reads and retrying the pending write open both recover cleanly.
    let restarted_listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    let restarted_access = AccessConfig::new(MOUNT_TOKEN).unwrap().with_files(
        weft_core::lan::LanFileAccess::with_authorizers(
            remote_files.clone(),
            std::sync::Arc::new(|_, _| Box::pin(async { Ok(None) })),
            std::sync::Arc::new(|_, _| Box::pin(async { true })),
        ),
    );
    let restarted_stop = weft_core::CancellationToken::new();
    let restarted = tokio::spawn(serve_ssh_loopback(
        restarted_listener,
        owner.clone(),
        std::sync::Arc::new(|_, _| Ok(())),
        restarted_stop.clone(),
        restarted_access,
    ));

    assert_eq!(
        bridge
            .read_item(remote_id, CHUNK_SIZE as u64, 64)
            .await
            .unwrap()
            .data,
        &payload[CHUNK_SIZE..CHUNK_SIZE + 64]
    );
    bridge
        .open_item(remote_id, wire::OpenMode::Write)
        .await
        .unwrap();
    bridge
        .write_item(remote_id, 0, b"edited".to_vec())
        .await
        .unwrap();
    bridge.flush_item(remote_id).await.unwrap();
    bridge.close_item(remote_id).await.unwrap();

    bridge.detach().await.unwrap();
    f.host.close().await.unwrap();
    stop.cancel();
    server.await.unwrap().unwrap();
    peer.close().await;
    restarted_stop.cancel();
    restarted.await.unwrap().unwrap();
    owner.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_unmounted_catalog_and_strict_storage_reopen() {
    let f = Fixture::new().await;
    let catalog = CatalogStore::open(&f.host.platform()).await.unwrap();
    let root = catalog
        .attributes(
            &f.options.catalog.mount_id,
            weft_mount_catalog::OccurrenceId::ROOT,
        )
        .await
        .unwrap();
    assert_eq!(root.entry.file_id.0, 2);
    assert_eq!(root.entry.canonical_item_id, f.options.catalog.root_item_id);
    f.mount.recover_writeback().await.unwrap();
    let before = CatalogStore::open(&f.host.platform())
        .await
        .unwrap()
        .cursor(&f.options.catalog.mount_id)
        .await
        .unwrap();
    assert_eq!(
        before.through, 0,
        "no actual attach means no fabricated applied cursor"
    );
    f.host.close().await.unwrap();
    f.host.close().await.unwrap();
    let opened = FileHost::open(config(f.host.root())).await.unwrap();
    opened.open_mount(f.options.clone()).await.unwrap();
    assert_eq!(
        CatalogStore::open(&opened.platform())
            .await
            .unwrap()
            .attributes(
                &f.options.catalog.mount_id,
                weft_mount_catalog::OccurrenceId::ROOT
            )
            .await
            .unwrap()
            .entry,
        root.entry
    );
    opened.close().await.unwrap();
    std::fs::remove_file(f.host.root().join("mount-cache/format")).unwrap();
    let strict = FileHost::open(config(f.host.root())).await.unwrap();
    assert!(strict.open_mount(f.options).await.is_err());
    assert!(!f.host.root().join("mount-cache/format").exists());
    assert!(strict.close().await.is_err());
    assert!(f.temporary.path().exists());
}

const MOUNT_TOKEN: &str = "mount-contract-auth-token-0000000000000001";

async fn serve_mount(
    mount: Arc<MountHost>,
) -> (
    String,
    weft_core::CancellationToken,
    tokio::task::JoinHandle<std::io::Result<()>>,
) {
    let expected = format!("Bearer {MOUNT_TOKEN}");
    let authorize: wire::rpc::Authorizer = Arc::new(move |context| {
        if context
            .header("authorization")
            .and_then(|value| value.to_str().ok())
            == Some(expected.as_str())
        {
            Ok(())
        } else {
            Err(weft_core::ConnectError::unauthenticated(
                "mount authentication required",
            ))
        }
    });
    let router = wire::rpc::register(mount, authorize, connectrpc::Router::new());
    let service = weft_core::rpc::configured_service(router);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let stop = weft_core::CancellationToken::new();
    let server = tokio::spawn(weft_core::server::serve_tcp_service(
        listener,
        service,
        stop.clone(),
    ));
    (url, stop, server)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_authenticated_connect_queries_the_composed_host() {
    let f = Fixture::new().await;
    let (url, stop, server) = serve_mount(f.mount.clone()).await;
    let client = wire::MountClient::authenticated_loopback(&url, MOUNT_TOKEN).unwrap();
    #[cfg(target_os = "macos")]
    let info = client
        .bootstrap(wire::BootstrapRequest {
            mount_id: f.options.catalog.mount_id.clone(),
            process: weft_file_host::mount::extension_process_identity(std::process::id(), id())
                .unwrap(),
        })
        .await
        .unwrap();
    #[cfg(target_os = "macos")]
    {
        let root = client
            .get_root(f.options.catalog.mount_id.clone())
            .await
            .unwrap();
        assert_eq!(root.entry.file_id, 2);
        client
            .reclaim(wire::ReclaimRequest {
                target: wire::ItemRequest {
                    session: info.session.clone(),
                    item: root.entry.identity(),
                    native_incarnation: root.native_incarnation,
                },
                retain_id: root.retain_id.unwrap(),
            })
            .await
            .unwrap();
    }
    #[cfg(not(target_os = "macos"))]
    {
        let root = client
            .get_root(f.options.catalog.mount_id.clone())
            .await
            .unwrap_err();
        assert!(
            matches!(
                root,
                wire::MountError::Failure {
                    code: wire::FailureCode::Stale,
                    ..
                }
            ),
            "native root delivery requires a real process bootstrap first"
        );
    }
    let wrong =
        wire::MountClient::authenticated_loopback(&url, "wrong-auth-token-00000000000000000000")
            .unwrap();
    assert!(
        wrong
            .get_root(f.options.catalog.mount_id.clone())
            .await
            .is_err()
    );
    wrong.close_transport().await;
    // Root/bootstrap cannot manufacture a `weft-mount-publisher` attached publication ticket.
    assert!(
        client
            .callback_ticket(wire::CallbackTicketRequest {
                session: wire::MountSession {
                    mount_id: f.options.catalog.mount_id.clone(),
                    session_id: id()
                },
                operation_id: id(),
            })
            .await
            .is_err()
    );
    #[cfg(target_os = "macos")]
    client.detach(info.session).await.unwrap();
    f.host.close().await.unwrap();
    client.close_transport().await;
    stop.cancel();
    server.await.unwrap().unwrap();
}

#[cfg(target_os = "macos")]
mod macos {
    use super::*;
    use weft_file_host::mount::extension_process_identity;
    use weft_mount_bridge::MountService;

    struct Process(std::process::Child);
    impl Process {
        fn new() -> Self {
            Self(
                std::process::Command::new("/bin/sleep")
                    .arg("60")
                    .spawn()
                    .unwrap(),
            )
        }
        fn identity(&self) -> wire::ExtensionProcess {
            extension_process_identity(self.0.id(), id()).unwrap()
        }
    }
    impl Drop for Process {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    async fn bootstrap(
        f: &Fixture,
        process: &Process,
    ) -> (wire::MountInfo, wire::ExtensionProcess) {
        let identity = process.identity();
        let request = wire::BootstrapRequest {
            mount_id: f.options.catalog.mount_id.clone(),
            process: identity.clone(),
        };
        let first = f.mount.bootstrap(request.clone()).await.unwrap();
        let second = f.mount.bootstrap(request).await.unwrap();
        assert!(first.root.retain_id.is_none() && second.root.retain_id.is_none());
        assert_eq!(
            first.session, second.session,
            "probe and load share an exact process session"
        );
        f.mount.native_ready(first.session.clone()).await.unwrap();
        (first, identity)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn directory_page_matches_exact_snapshots_with_dirty_writer() {
        let f = Fixture::new().await;
        let process = Process::new();
        let (info, _) = bootstrap(&f, &process).await;
        let (url, stop, server) = serve_mount(f.mount.clone()).await;
        let client = wire::MountClient::authenticated_loopback(&url, MOUNT_TOKEN).unwrap();
        let target = |item: &wire::Snapshot| wire::ItemRequest {
            session: info.session.clone(),
            item: item.entry.identity(),
            native_incarnation: item.native_incarnation,
        };
        let create = |name: &str, kind| {
            client.create(wire::CreateRequest {
                session: info.session.clone(),
                operation_id: id(),
                parent: info.root.entry.occurrence_id,
                name: name.into(),
                kind,
                attributes: Default::default(),
            })
        };
        let dirty = create("dirty", wire::EntryKind::File).await.unwrap().item;
        create("clean", wire::EntryKind::File).await.unwrap();
        let folder = create("folder", wire::EntryKind::Directory)
            .await
            .unwrap()
            .item;
        let handle = wire::HandleRequest {
            session: info.session.clone(),
            handle_id: id(),
        };
        client
            .open(wire::OpenRequest {
                target: target(&dirty),
                handle_id: handle.handle_id.clone(),
                mode: wire::OpenMode::Write,
            })
            .await
            .unwrap();
        let bytes = b"unflushed bytes";
        client
            .write(wire::WriteRequest {
                handle: handle.clone(),
                operation_id: id(),
                offset: 0,
                data: bytes.to_vec(),
            })
            .await
            .unwrap();

        let catalog = CatalogStore::open(&f.host.platform()).await.unwrap();
        let mut through = String::new();
        let mut seen = Vec::new();
        for (len, more) in [(2, true), (1, false), (0, false)] {
            let listed = catalog
                .page(
                    &info.session.mount_id,
                    weft_mount_catalog::OccurrenceId::ROOT,
                    &through,
                    2,
                )
                .await
                .unwrap();
            assert_eq!((listed.entries.len(), listed.has_more), (len, more));
            let mut expected = Vec::new();
            for entry in listed.entries {
                let mut exact = client
                    .get(wire::ItemRequest {
                        session: info.session.clone(),
                        item: wire::ItemIdentity {
                            occurrence_id: entry.occurrence_id.0,
                            file_id: entry.file_id.0,
                        },
                        native_incarnation: entry.native_incarnation,
                    })
                    .await
                    .unwrap();
                // This session's next observations are the same rows in one page.
                exact.sequence += len as u64;
                expected.push(exact);
            }
            let page = client
                .page(wire::PageRequest {
                    target: target(&info.root),
                    through,
                    limit: 2,
                    lease_id: None,
                    include_dots: false,
                })
                .await
                .unwrap();
            assert_eq!(
                page,
                wire::DirectoryPage {
                    entries: expected,
                    through: listed.through,
                    has_more: listed.has_more,
                    dots: None,
                }
            );
            through = page.through;
            seen.extend(page.entries);
        }
        assert!(seen.iter().all(|item| item.retain_id.is_none()));
        let displayed = seen
            .iter()
            .find(|item| item.entry.occurrence_id == dirty.entry.occurrence_id)
            .unwrap();
        assert_eq!(displayed.entry.file.as_ref().unwrap().size, 0);
        assert_eq!(displayed.attributes.size, bytes.len() as u64);
        assert_eq!(displayed.attributes.allocated_size, bytes.len() as u64);

        // A bounded, independent Page has the same exact unretained header as
        // a leased one. A directory with no children still returns that header.
        for (directory, count, more) in [(&info.root, 1, true), (&folder, 0, false)] {
            let page = client
                .page(wire::PageRequest {
                    target: target(directory),
                    through: String::new(),
                    limit: 1,
                    lease_id: None,
                    include_dots: true,
                })
                .await
                .unwrap();
            assert_eq!((page.entries.len(), page.has_more), (count, more));
            let dots = page.dots.unwrap();
            assert_eq!(target(&dots.current), target(directory));
            assert_eq!(target(&dots.parent), target(&info.root));
            assert_eq!(dots.current.entry.parent, dots.parent.entry.occurrence_id);
            assert_eq!(dots.current.parent_file_id, dots.parent.entry.file_id);
            assert!(dots.current.retain_id.is_none() && dots.parent.retain_id.is_none());
        }

        client.close(handle).await.unwrap();
        client.detach(info.session).await.unwrap();
        f.host.close().await.unwrap();
        client.close_transport().await;
        stop.cancel();
        server.await.unwrap().unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn owner_attach_requires_ready_bootstrap_and_real_mount_before_detach() {
        let f = Fixture::new().await;
        let path = std::fs::canonicalize(f.host.root()).unwrap();
        assert!(matches!(
            f.mount.attach_mounted(path.clone()).await,
            Err(weft_file_host::Error::Conflict)
        ));
        let process = Process::new();
        let request = wire::BootstrapRequest {
            mount_id: f.options.catalog.mount_id.clone(),
            process: process.identity(),
        };
        let info = f.mount.bootstrap(request.clone()).await.unwrap();
        assert!(matches!(
            f.mount.attach_mounted(path.clone()).await,
            Err(weft_file_host::Error::Conflict)
        ));
        f.mount.native_ready(info.session.clone()).await.unwrap();
        let catalog = CatalogStore::open(&f.host.platform()).await.unwrap();
        let before = catalog.cursor(&info.session.mount_id).await.unwrap();
        assert!(matches!(
            f.mount.attach_mounted(path.clone()).await,
            Err(weft_file_host::Error::Invalid(
                "path is not an OS mount point"
            ))
        ));
        assert_eq!(
            f.mount.bootstrap(request).await.unwrap().session,
            info.session,
            "owner attach preserves the exact registered process and public session"
        );
        assert_eq!(
            catalog
                .cursor(&info.session.mount_id)
                .await
                .unwrap()
                .through,
            before.through,
            "a rejected OS mount point cannot advance publication"
        );
        // This timeout observes retained native ownership; it is not exit evidence.
        assert!(
            tokio::time::timeout(Duration::from_millis(30), f.mount.close())
                .await
                .is_err(),
            "bootstrap without attach still requires native detach or actual exit"
        );
        assert!(matches!(
            f.mount.attach_mounted(path).await,
            Err(weft_file_host::Error::Closed)
        ));
        f.mount.detach(info.session.clone()).await.unwrap();
        f.mount.detach(info.session).await.unwrap();
        f.mount.close().await.unwrap();
        let owner = f.host.owner();
        owner
            .storage_write(|_| Box::pin(async { Ok(()) }))
            .await
            .unwrap();
        assert!(!owner.lifetime().is_cancelled());
        f.host.close().await.unwrap();
        assert!(owner.lifetime().is_cancelled());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ordinary_create_write_close_uses_same_cas_and_old_reader_stays_fixed() {
        let f = Fixture::new().await;
        let process = Process::new();
        let (info, identity) = bootstrap(&f, &process).await;
        assert!(
            f.mount
                .attach(wire::AttachRequest {
                    mount_id: info.session.mount_id.clone(),
                    path: f.host.root().to_string_lossy().into(),
                    process: identity,
                })
                .await
                .is_err(),
            "an ordinary directory is not a real FSKit mount"
        );
        let created = f
            .mount
            .create(wire::CreateRequest {
                session: info.session.clone(),
                operation_id: id(),
                parent: 2,
                name: "actual.bin".into(),
                kind: wire::EntryKind::File,
                attributes: Default::default(),
            })
            .await
            .unwrap();
        let target = wire::ItemRequest {
            session: info.session.clone(),
            item: created.item.entry.identity(),
            native_incarnation: created.item.native_incarnation,
        };
        let empty = created.item.entry.file.as_ref().unwrap();
        assert_eq!(empty.hash, blake3::hash(b"").to_hex().to_string());
        assert_eq!(
            f.host
                .files()
                .open_reader(&empty.hash)
                .await
                .unwrap()
                .manifest()
                .size,
            0
        );
        let old = f
            .mount
            .open(wire::OpenRequest {
                target: target.clone(),
                handle_id: id(),
                mode: wire::OpenMode::Read,
            })
            .await
            .unwrap();
        let write_request = wire::OpenRequest {
            target: target.clone(),
            handle_id: id(),
            mode: wire::OpenMode::Write,
        };
        let write = f.mount.open(write_request.clone()).await.unwrap();
        assert_eq!(f.mount.open(write_request).await.unwrap(), write);
        let handle = wire::HandleRequest {
            session: info.session.clone(),
            handle_id: write.handle_id.clone(),
        };
        let request = wire::WriteRequest {
            handle: handle.clone(),
            operation_id: id(),
            offset: 0,
            data: b"real dirty bytes".to_vec(),
        };
        let changed = f.mount.write(request.clone()).await.unwrap();
        let retry = f.mount.write(request.clone()).await.unwrap();
        assert_eq!(
            retry.snapshot.attributes.modify_time_ns,
            changed.snapshot.attributes.modify_time_ns
        );
        f.mount
            .set_attributes(wire::SetAttributesRequest {
                target: target.clone(),
                operation_id: id(),
                update: wire::AttributeUpdate {
                    modify_time_ns: Some(1234),
                    ..Default::default()
                },
            })
            .await
            .unwrap();
        let late_retry = f.mount.write(request).await.unwrap();
        assert_eq!(
            late_retry.snapshot.attributes.modify_time_ns, 1234,
            "write replay must neither touch again nor assign new sequence to its old attrs"
        );
        assert!(late_retry.snapshot.sequence > retry.snapshot.sequence);
        assert_eq!(changed.snapshot.attributes.size, 16);
        let old_read = f
            .mount
            .read(wire::ReadRequest {
                handle: wire::HandleRequest {
                    session: info.session.clone(),
                    handle_id: old.handle_id.clone(),
                },
                offset: 0,
                length: 256,
            })
            .await
            .unwrap();
        assert!(old_read.data.is_empty());
        assert_eq!(old_read.snapshot.attributes.size, 0);
        assert_eq!(old_read.snapshot.sequence, old.snapshot.sequence);
        assert!(old_read.snapshot.sequence < changed.snapshot.sequence);
        f.mount.flush(handle.clone()).await.unwrap();
        MountService::close(f.mount.as_ref(), handle.clone())
            .await
            .unwrap();
        MountService::close(f.mount.as_ref(), handle).await.unwrap();
        let current = f
            .host
            .read_item(
                f.options.catalog.space.clone(),
                created.item.entry.canonical_item_id.clone(),
                0,
                16,
            )
            .await
            .unwrap();
        assert_eq!(current.bytes, b"real dirty bytes");
        assert_ne!(current.hash, empty.hash);

        let resize_id = uuid::Uuid::now_v7();
        let resize = wire::SetAttributesRequest {
            target: target.clone(),
            operation_id: resize_id.to_string(),
            update: wire::AttributeUpdate {
                size: Some(4),
                ..Default::default()
            },
        };
        assert_eq!(
            f.mount
                .set_attributes(resize.clone())
                .await
                .unwrap()
                .attributes
                .size,
            4
        );
        assert_eq!(
            f.mount
                .set_attributes(resize)
                .await
                .unwrap()
                .attributes
                .size,
            4
        );
        let sessions = f.host.writeback_page(String::new(), 16).await.unwrap();
        assert_eq!(
            sessions.entries.len(),
            2,
            "resize replay reuses its session"
        );
        let implicit = sessions
            .entries
            .iter()
            .find(|session| session.request.session_id != write.handle_id)
            .unwrap();
        let implicit_id = uuid::Uuid::parse_str(&implicit.request.session_id).unwrap();
        assert_ne!(implicit_id, resize_id);
        assert_eq!(implicit_id.get_version(), Some(uuid::Version::SortRand));
        assert_eq!(implicit_id.get_timestamp(), resize_id.get_timestamp());

        let ordinary = f
            .mount
            .capture_callback(wire::CaptureCallbackRequest {
                session: info.session.clone(),
                actual: wire::ActualCallback::Remove {
                    file_id: created.item.entry.file_id,
                    native_incarnation: created.item.native_incarnation,
                    parent: 2,
                    name: "actual.bin".into(),
                },
            })
            .await
            .unwrap();
        assert!(
            ordinary.is_none(),
            "same FileId never classifies a user mutation as publication"
        );
        f.mount.detach(info.session.clone()).await.unwrap();
        f.mount.detach(info.session).await.unwrap();
        f.host.close().await.unwrap();
        let reopened = FileHost::open(config(f.host.root())).await.unwrap();
        let mounted = reopened.open_mount(f.options).await.unwrap();
        mounted.recover_writeback().await.unwrap();
        reopened.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn failed_open_unknown_close_is_current_session_only() {
        let f = Fixture::new().await;
        let process = Process::new();
        let (info, _) = bootstrap(&f, &process).await;
        let handle = wire::HandleRequest {
            session: info.session.clone(),
            handle_id: id(),
        };
        assert!(
            f.mount
                .open(wire::OpenRequest {
                    target: wire::ItemRequest {
                        session: info.session.clone(),
                        item: info.root.entry.identity(),
                        native_incarnation: info.root.native_incarnation,
                    },
                    handle_id: handle.handle_id.clone(),
                    mode: wire::OpenMode::Read,
                })
                .await
                .is_err(),
            "directories cannot create file handles"
        );
        MountService::close(f.mount.as_ref(), handle.clone())
            .await
            .unwrap();
        MountService::close(f.mount.as_ref(), handle.clone())
            .await
            .unwrap();
        let mut stale = handle.clone();
        stale.session.session_id = id();
        assert!(matches!(
            MountService::close(f.mount.as_ref(), stale)
                .await
                .unwrap_err(),
            wire::MountError::Failure {
                code: wire::FailureCode::Stale,
                ..
            }
        ));
        f.mount.detach(info.session).await.unwrap();
        assert!(matches!(
            MountService::close(f.mount.as_ref(), handle)
                .await
                .unwrap_err(),
            wire::MountError::Failure {
                code: wire::FailureCode::Stale,
                ..
            }
        ));
        f.host.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn disconnected_observer_does_not_turn_a_live_process_into_drained_success() {
        let f = Fixture::new().await;
        let mut process = Process::new();
        let (info, _) = bootstrap(&f, &process).await;
        assert!(f.mount.disconnect(info.session.clone()).await.is_err());
        assert!(matches!(
            f.mount.wait_failure().await,
            weft_file_host::Error::Disconnected
        ));
        let host = f.host.clone();
        let observer = tokio::spawn(async move { host.close().await });
        tokio::task::yield_now().await;
        observer.abort();
        // This timeout only observes noncompletion; it is never exit evidence.
        assert!(
            tokio::time::timeout(Duration::from_millis(30), f.host.close())
                .await
                .is_err()
        );
        process.0.kill().unwrap();
        process.0.wait().unwrap();
        assert!(
            tokio::time::timeout(Duration::from_secs(5), f.host.close())
                .await
                .unwrap()
                .is_err()
        );
        assert!(
            f.host.close().await.is_err(),
            "the first disconnect failure remains retained"
        );
        let reopened = FileHost::open(config(f.host.root())).await.unwrap();
        reopened.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropped_write_observer_and_dropped_close_still_join_owner_refresh() {
        let f = Fixture::new().await;
        let process = Process::new();
        let (info, _) = bootstrap(&f, &process).await;
        let created = f
            .mount
            .create(wire::CreateRequest {
                session: info.session.clone(),
                operation_id: id(),
                parent: 2,
                name: "owned".into(),
                kind: wire::EntryKind::File,
                attributes: Default::default(),
            })
            .await
            .unwrap();
        let opened = f
            .mount
            .open(wire::OpenRequest {
                target: wire::ItemRequest {
                    session: info.session.clone(),
                    item: created.item.entry.identity(),
                    native_incarnation: created.item.native_incarnation,
                },
                handle_id: id(),
                mode: wire::OpenMode::Write,
            })
            .await
            .unwrap();
        let (entered, entry) = tokio::sync::oneshot::channel();
        let (release, released) = tokio::sync::oneshot::channel();
        let owner = f.host.owner();
        let barrier = tokio::spawn(async move {
            owner
                .storage(move |_| {
                    Box::pin(async move {
                        entered.send(()).unwrap();
                        released.await.unwrap();
                        Ok(())
                    })
                })
                .await
        });
        entry.await.unwrap();
        let mut write = Box::pin(f.mount.write(wire::WriteRequest {
            handle: wire::HandleRequest {
                session: info.session.clone(),
                handle_id: opened.handle_id,
            },
            operation_id: id(),
            offset: 0,
            data: b"owned after observer drop".to_vec(),
        }));
        assert!(futures::poll!(write.as_mut()).is_pending());
        drop(write);
        let mut closing = Box::pin(f.mount.detach(info.session.clone()));
        assert!(futures::poll!(closing.as_mut()).is_pending());
        drop(closing);
        assert!(
            tokio::time::timeout(Duration::from_millis(30), f.host.close())
                .await
                .is_err()
        );
        release.send(()).unwrap();
        barrier.await.unwrap().unwrap();
        f.mount.detach(info.session).await.unwrap();
        f.host.close().await.unwrap();
        let opened = FileHost::open(config(f.host.root())).await.unwrap();
        let bytes = opened
            .read_item(
                f.options.catalog.space,
                created.item.entry.canonical_item_id,
                0,
                25,
            )
            .await
            .unwrap();
        assert_eq!(bytes.bytes, b"owned after observer drop");
        opened.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn attributes_replay_reads_current_sql_and_xattrs_keep_empty_values() {
        let f = Fixture::new().await;
        let process = Process::new();
        let (info, _) = bootstrap(&f, &process).await;
        let target = wire::ItemRequest {
            session: info.session.clone(),
            item: info.root.entry.identity(),
            native_incarnation: info.root.native_incarnation,
        };
        let first = wire::SetAttributesRequest {
            target: target.clone(),
            operation_id: id(),
            update: wire::AttributeUpdate {
                mode: Some(0o700),
                size: Some(10),
                ..Default::default()
            },
        };
        let one = f.mount.set_attributes(first.clone()).await.unwrap();
        assert_eq!(one.attributes.size, 0, "directory size changes are ignored");
        let two = f
            .mount
            .set_attributes(wire::SetAttributesRequest {
                target: target.clone(),
                operation_id: id(),
                update: wire::AttributeUpdate {
                    mode: Some(0o755),
                    ..Default::default()
                },
            })
            .await
            .unwrap();
        let replay = f.mount.set_attributes(first).await.unwrap();
        assert_eq!(replay.attributes.mode, 0o755);
        assert!(one.sequence < two.sequence && two.sequence < replay.sequence);
        f.mount
            .set_xattr(wire::SetXattrRequest {
                target: target.clone(),
                operation_id: id(),
                name: "user.empty".into(),
                value: vec![],
                policy: wire::XattrPolicy::Create,
            })
            .await
            .unwrap();
        assert!(
            f.mount
                .get_xattr(wire::XattrRequest {
                    target: target.clone(),
                    name: "user.empty".into()
                })
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            f.mount.list_xattrs(target.clone()).await.unwrap(),
            vec!["user.empty"]
        );
        assert!(
            f.mount
                .get_xattr(wire::XattrRequest {
                    target,
                    name: "user.missing".into()
                })
                .await
                .is_err()
        );
        f.mount.detach(info.session).await.unwrap();
        f.host.close().await.unwrap();
    }
}
