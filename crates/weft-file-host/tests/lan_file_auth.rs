#![cfg(unix)]

use std::{fs, net::SocketAddr, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use weft_core::{
    CancellationToken, ErrorCode,
    client::Client,
    files::{FileClient, FileError, FileRemote},
    items::{ApplyItems, ItemContentKind, ItemFile, ItemMutation, ItemRef, ItemSpaceKey},
    lan::{self, AccessConfig},
    rpc::{self, Handler},
};
use weft_file_host::{Config, FileHost};
use weft_storage::sea_orm::{ConnectionTrait, Statement, TransactionTrait, Value};

const TOKEN: &str = "file-host-lan-auth-token-00000000000000000000001";
const WAIT: Duration = Duration::from_secs(5);

async fn http_request(addr: SocketAddr, method: &str, path: &str) -> (u16, Vec<u8>) {
    let mut stream = TcpStream::connect(addr).await.expect("connect loopback");
    let raw = format!("{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
    stream.write_all(raw.as_bytes()).await.expect("write req");
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.expect("read resp");
    let header_end = response
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .expect("http header separator");
    let headers = std::str::from_utf8(&response[..header_end]).expect("utf8 headers");
    let status = headers
        .lines()
        .next()
        .expect("status line")
        .split_whitespace()
        .nth(1)
        .expect("status code")
        .parse::<u16>()
        .expect("numeric status");
    let body = response[header_end + 4..].to_vec();
    (status, body)
}

#[tokio::test]
async fn file_host_workspace_files_enforce_derived_lineage_and_cross_pool_managed_hide_non_revival()
{
    let tmp = tempfile::tempdir().expect("tempdir");
    let data_root = tmp.path().join("host");
    let host = FileHost::initialize(Config {
        data_root,
        ingest: weft_ingest::Config {
            lease_ms: 3000,
            call_timeout: Duration::from_secs(30),
            provider_capacity: Default::default(),
            max_staging_bytes: 8 * 1024 * 1024,
        },
        log_filter: "warn".into(),
    })
    .await
    .expect("init FileHost");

    let orig_bytes = b"file-host-original-image-bytes".to_vec();
    let prev_bytes = b"file-host-derived-thumbnail-bytes".to_vec();
    let orig_path = tmp.path().join("orig.png");
    let prev_path = tmp.path().join("prev.png");
    fs::write(&orig_path, &orig_bytes).unwrap();
    fs::write(&prev_path, &prev_bytes).unwrap();

    let orig_manifest = host.files().import_file(&orig_path).await.unwrap();
    let prev_manifest = host.files().import_file(&prev_path).await.unwrap();

    let space = ItemSpaceKey {
        app_id: "app-fh".into(),
        workspace_id: "ws-a".into(),
    };
    let owner = host.owner();
    let created = owner
        .item_apply(ApplyItems {
            space: space.clone(),
            command_id: "seed-fh-orig-and-prev".into(),
            expected_version: None,
            mutations: vec![
                ItemMutation::Create {
                    temp_id: "orig".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: "orig.png".into(),
                    properties: Default::default(),
                    file: Some(ItemFile {
                        hash: orig_manifest.hash.clone(),
                        size: orig_manifest.size,
                        media_type: "image/png".into(),
                    }),
                },
                ItemMutation::Create {
                    temp_id: "prev".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: "prev.png".into(),
                    properties: Default::default(),
                    file: Some(ItemFile {
                        hash: prev_manifest.hash.clone(),
                        size: prev_manifest.size,
                        media_type: "image/png".into(),
                    }),
                },
            ],
        })
        .await
        .expect("create items")
        .created_items;
    let orig_id = created["orig"].clone();
    let prev_id = created["prev"].clone();
    owner
        .item_mark_local_ready(space.clone(), orig_id.clone())
        .await
        .unwrap();
    owner
        .item_mark_local_ready(space.clone(), prev_id.clone())
        .await
        .unwrap();

    // Record real `weft.media-derive` publication lineage in `FileHost`'s real `weft-ingest` tables.
    let canonical_id = serde_json::json!({
        "recipe_version": 1,
        "source": {
            "hash": orig_manifest.hash,
            "size": orig_manifest.size,
            "version": orig_manifest.hash,
        },
        "operation": { "kind": "thumbnail", "max_edge": 512 },
    })
    .to_string();
    let platform = host.platform();
    let conn = platform.connection();
    let backend = conn.get_database_backend();
    conn.execute_raw(Statement::from_sql_and_values(
        backend,
        "INSERT INTO weft_publication_scope
         (namespace, publication_scope, plugin_id, target_node, app_id, workspace_id)
         VALUES (?, ?, ?, ?, ?, ?)",
        [
            Value::from("weft.media-derive"),
            Value::from("scope-fh-a"),
            Value::from("weft.media-derive"),
            Value::from(owner.identity().to_owned()),
            Value::from(space.app_id.clone()),
            Value::from(space.workspace_id.clone()),
        ],
    ))
    .await
    .expect("insert publication scope");
    conn.execute_raw(Statement::from_sql_and_values(
        backend,
        "INSERT INTO weft_publication_object
         (namespace, publication_scope, target_key, canonical_id, item_id, revision, source_version, kind, file, file_hash, baseline)
         VALUES (?, ?, ?, ?, ?, 1, 'v1', 'file', NULL, ?, X'00')",
        [
            Value::from("weft.media-derive"),
            Value::from("scope-fh-a"),
            Value::from("target-prev"),
            Value::from(canonical_id),
            Value::from(prev_id),
            Value::from(prev_manifest.hash.clone()),
        ],
    ))
    .await
    .expect("insert publication object");

    let access = AccessConfig::new(TOKEN).unwrap().with_workspace_files(
        host.files().store(),
        owner.clone(),
        "app-fh",
        "ws-a",
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let origin = format!("http://{addr}");
    let stop = CancellationToken::new();
    let server = tokio::spawn(lan::serve_ssh_loopback_service(
        listener,
        rpc::service(Handler::for_workspace(
            owner.clone(),
            false,
            "app-fh",
            "ws-a",
        )),
        stop.clone(),
        access,
    ));

    let client = Client::authenticated_loopback(&origin, TOKEN).unwrap();
    let (transport, cfg) = client.connection().unwrap();
    let files = FileClient::new(transport, cfg);

    // Positive read on derived preview.
    let ticket_prev = files.open_read(&prev_manifest.hash, 120).await.unwrap();
    let (status, body) = http_request(addr, "GET", &ticket_prev.path).await;
    assert_eq!(status, 200);
    assert_eq!(body, prev_bytes);

    // Managed-hide `orig_id` through `host.platform()` (a SEPARATE Store pool from `host.owner()`)
    // -> DO NOT access `ticket_prev` -> unhide `orig_id`!
    let hide_tag = uuid::Uuid::now_v7().to_string();
    {
        let tx = platform.connection().begin().await.unwrap();
        platform
            .item_mutate_in_transaction(
                &tx,
                &space,
                "cross-pool-hide-orig",
                None,
                &[ItemMutation::SetManagedItemHidden {
                    item: ItemRef::Id(orig_id.clone()),
                    tag: hide_tag.clone(),
                    hidden: true,
                }],
            )
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }
    // While hidden, FileService must immediately deny derived preview.
    let denied = files.manifest(&prev_manifest.hash).await.unwrap_err();
    assert!(matches!(denied, FileError::Remote(ref e) if e.code == ErrorCode::PermissionDenied));

    // Unhide via separate pool WITHOUT having touched `ticket_prev` during hide!
    {
        let tx = platform.connection().begin().await.unwrap();
        platform
            .item_mutate_in_transaction(
                &tx,
                &space,
                "cross-pool-unhide-orig",
                None,
                &[ItemMutation::SetManagedItemHidden {
                    item: ItemRef::Id(orig_id),
                    tag: hide_tag,
                    hidden: false,
                }],
            )
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }

    // Old unused `ticket_prev` MUST NOT revive even though hide+unhide happened on a separate Store pool!
    let (status, _) = http_request(addr, "GET", &ticket_prev.path).await;
    assert_eq!(status, 403);
    let (status, _) = http_request(addr, "HEAD", &ticket_prev.path).await;
    assert_eq!(status, 403);

    // Fresh ticket succeeds now that source is live again.
    let ticket_prev_2 = files.open_read(&prev_manifest.hash, 120).await.unwrap();
    let (status, body) = http_request(addr, "GET", &ticket_prev_2.path).await;
    assert_eq!(status, 200);
    assert_eq!(body, prev_bytes);

    client.close().await;
    stop.cancel();
    tokio::time::timeout(WAIT, server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    host.close().await.unwrap();
}
