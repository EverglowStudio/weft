#![cfg(unix)]
use std::{path::Path, time::Duration};
use weft_file_host::{Config, FileHost, MAX_READ_BYTES};
use weft_ingest::jobs::SourceTarget;
use weft_ingest::{JobKey, JobRecord, JobState, SubmitJob};
use weft_local_import::{ARTIFACT, LocalMetadata, SidecarStatus};
use weft_plugin_host::{Attempt, PluginHandle, Registration};
use weft_storage::items::{ItemSpaceKey, LocalFileStatus};

const WAIT: Duration = Duration::from_secs(30);
fn config(root: &Path) -> Config {
    Config {
        data_root: root.to_owned(),
        log_filter: "info".into(),
        ingest: weft_ingest::Config {
            lease_ms: 3_000,
            call_timeout: WAIT,
            provider_capacity: Default::default(),
            max_staging_bytes: 32 * 1024 * 1024,
        },
    }
}
async fn plugin(host: &FileHost) -> PluginHandle {
    let executable = std::env::var_os("WEFT_LOCAL_IMPORT_EXECUTABLE").expect(
        "central runner supplies the real local-import binary; tests never build a provider",
    );
    host.register_local_import(Registration::executable(
        weft_file_host::LOCAL_IMPORT_PLUGIN,
        ARTIFACT,
        executable,
    ))
    .await
    .unwrap()
}
fn submit(host: &FileHost, target: &weft_plugin_sdk::Target) -> SubmitJob {
    let namespace = "file-host-contract";
    let target_node = host.owner().identity().to_owned();
    let space = ItemSpaceKey {
        app_id: "file-host-contract".into(),
        workspace_id: "local".into(),
    };
    let publication_scope = blake3::hash(
        &serde_json::to_vec(&(
            namespace,
            weft_file_host::LOCAL_IMPORT_PLUGIN,
            &target_node,
            &space,
        ))
        .unwrap(),
    )
    .to_hex()
    .to_string();
    SubmitJob {
        key: JobKey {
            namespace: namespace.into(),
            command_id: uuid::Uuid::now_v7().to_string(),
        },
        publication_scope,
        target_node,
        plugin_id: weft_file_host::LOCAL_IMPORT_PLUGIN.into(),
        artifact: ARTIFACT.into(),
        space,
        parent_item_id: None,
        source: target.id.clone(),
        incremental: None,
        expected_root: Some(SourceTarget {
            id: target.id.clone(),
            name: target.display_name.clone(),
            version: target.version.clone(),
            size: target.size,
            public_metadata: target.public_metadata.clone(),
            directory: target.directory,
        }),
        name: target.display_name.clone(),
        max_file_bytes: 16 * 1024 * 1024,
    }
}

#[tokio::test]
async fn explicit_initialization_strict_reopen_and_exclusive_root() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().join("new library");
    assert!(FileHost::open(config(&root)).await.is_err());
    assert!(!root.exists());
    let host = FileHost::initialize(config(&root)).await.unwrap();
    let identity = host.owner().identity().to_owned();
    assert!(FileHost::initialize(config(&root)).await.is_err());
    assert!(FileHost::open(config(&root)).await.is_err());
    let listener = host.bind_local("contract.sock").unwrap();
    assert!(host.bind_local("contract.sock").is_err());
    drop(listener);
    host.close().await.unwrap();
    host.close().await.unwrap();
    assert!(host.bind_local("late.sock").is_err());
    let reopened = FileHost::open(config(&root)).await.unwrap();
    assert_eq!(reopened.owner().identity(), identity);
    reopened.close().await.unwrap();
    std::fs::remove_file(root.join("library.sqlite")).unwrap();
    assert!(FileHost::open(config(&root)).await.is_err());
    assert!(!root.join("library.sqlite").exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_provider_nested_sidecars_ready_bounded_reads_refresh_and_reopen() {
    let temporary = tempfile::tempdir().unwrap();
    let source = temporary.path().join("source");
    std::fs::create_dir(&source).unwrap();
    std::fs::create_dir(source.join("nested")).unwrap();
    std::fs::write(source.join("nested/note.txt"), b"nested content").unwrap();
    let media = b"immutable local video bytes";
    std::fs::write(source.join("clip.bin"), media).unwrap();
    let sidecar = br#"{"extractor":"Generic","title":"Observed title","webpage_url":"https://example.test/media"}"#;
    std::fs::write(source.join("clip.info.json"), sidecar).unwrap();
    let root = temporary.path().join("library");
    let host = FileHost::initialize(config(&root)).await.unwrap();
    let identity = host.owner().identity().to_owned();
    let plugin = plugin(&host).await;
    let (target, context) = host.resolve_local_source(&plugin, &source).await.unwrap();
    let mut stream = plugin
        .discover_stream(
            &Attempt::new("sidecar-observation", 1).unwrap(),
            weft_plugin_sdk::DiscoverRequest {
                target: target.id.clone(),
                context: context.clone(),
                page_size: 128,
                ..Default::default()
            },
            WAIT,
        )
        .unwrap();
    let page = stream.message().await.unwrap().unwrap();
    assert!(stream.message().await.unwrap().is_none());
    let observed = page
        .targets
        .iter()
        .find(|target| target.display_name == "clip.bin")
        .unwrap();
    let metadata: LocalMetadata = serde_json::from_slice(&observed.metadata).unwrap();
    let observed_sidecar = metadata.sidecar.unwrap();
    assert_eq!(observed_sidecar.status, SidecarStatus::Parsed);
    assert_eq!(
        observed_sidecar.fields.unwrap().title.as_deref(),
        Some("Observed title")
    );
    let request = submit(&host, &target);
    let runtime = host.ingest();
    runtime.submit(request.clone()).await.unwrap();
    let mut changes = host.owner().changes();
    changes.borrow_and_update().as_ref().unwrap();
    let done = runtime.start(&request.key, plugin, context).await.unwrap();
    let completed = tokio::time::timeout(WAIT, done.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(completed.state, JobState::Completed);
    assert_eq!(
        completed.published_files, 3,
        "the sidecar remains an ordinary imported file"
    );
    tokio::time::timeout(WAIT, changes.changed())
        .await
        .unwrap()
        .unwrap();
    changes.borrow_and_update().as_ref().unwrap();
    let targets = runtime.jobs().targets(&request.key, "", 128).await.unwrap();
    let file = targets
        .iter()
        .find(|target| target.name == "clip.bin")
        .unwrap();
    let id = file.item_id.clone().unwrap();
    assert_eq!(uuid::Uuid::parse_str(&id).unwrap().to_string(), id);
    for target in &targets {
        if let Some(edge) = &target.edge_id {
            assert_eq!(uuid::Uuid::parse_str(edge).unwrap().to_string(), *edge);
        }
    }
    let fact = host
        .platform()
        .item_local_file(&request.space, &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fact.status, LocalFileStatus::Ready);
    assert_eq!(fact.hash, blake3::hash(media).to_hex().to_string());
    assert!(!fact.selected);
    let bytes = host
        .read_item(request.space.clone(), id.clone(), 0, media.len() as u32)
        .await
        .unwrap();
    assert_eq!(bytes.bytes, media);
    assert!(bytes.eof);
    assert!(
        host.read_item(request.space.clone(), id.clone(), 0, MAX_READ_BYTES + 1)
            .await
            .is_err()
    );
    assert!(
        host.read_item(request.space.clone(), id.clone(), u64::MAX, 1)
            .await
            .is_err()
    );
    let other = ItemSpaceKey {
        app_id: "trove".into(),
        ..request.space.clone()
    };
    assert!(host.read_item(other, id.clone(), 0, 1).await.is_err());
    std::fs::write(source.join("clip.bin"), b"changed source after publication").unwrap();
    assert_eq!(
        host.read_item(request.space.clone(), id.clone(), 0, media.len() as u32)
            .await
            .unwrap(),
        bytes
    );
    host.close().await.unwrap();
    let reopened = FileHost::open(config(&root)).await.unwrap();
    assert_eq!(reopened.owner().identity(), identity);
    assert_eq!(
        reopened.ingest().jobs().query(&request.key).await.unwrap(),
        JobRecord::Full(Box::new(completed))
    );
    assert_eq!(
        reopened
            .read_item(request.space, id, 0, media.len() as u32)
            .await
            .unwrap(),
        bytes
    );
    reopened.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_provider_pending_reopens_without_implicit_start_and_withdraw_is_terminal() {
    let temporary = tempfile::tempdir().unwrap();
    let source = temporary.path().join("note.txt");
    std::fs::write(&source, b"resume explicitly").unwrap();
    let root = temporary.path().join("library");
    let host = FileHost::initialize(config(&root)).await.unwrap();
    let plugin = plugin(&host).await;
    let (target, context) = host.resolve_local_source(&plugin, &source).await.unwrap();
    let request = submit(&host, &target);
    let pending = host.ingest().submit(request.clone()).await.unwrap();
    host.close().await.unwrap();
    let host = FileHost::open(config(&root)).await.unwrap();
    assert_eq!(
        host.ingest().jobs().query(&request.key).await.unwrap(),
        pending
    );
    assert!(
        host.ingest()
            .jobs()
            .targets(&request.key, "", 128)
            .await
            .unwrap()
            .is_empty()
    );
    let plugin = self::plugin(&host).await;
    let done = host
        .ingest()
        .start(&request.key, plugin.clone(), context.clone())
        .await
        .unwrap();
    drop(done.clone());
    let completed = tokio::time::timeout(WAIT, done.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(completed.state, JobState::Completed);
    let mut cancelled_request = request;
    cancelled_request.key.command_id = uuid::Uuid::now_v7().to_string();
    host.ingest()
        .submit(cancelled_request.clone())
        .await
        .unwrap();
    let JobRecord::Full(cancelled) = host
        .ingest()
        .cancel_and_wait(&cancelled_request.key)
        .await
        .unwrap()
    else {
        panic!("cancelled job must retain its full details");
    };
    assert_eq!(cancelled.state, JobState::Cancelled);
    assert!(
        host.ingest()
            .start(&cancelled_request.key, plugin, context)
            .await
            .is_err()
    );
    host.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_provider_failure_is_queryable_and_close_keeps_the_failure() {
    let temporary = tempfile::tempdir().unwrap();
    let source = temporary.path().join("too-large.txt");
    std::fs::write(&source, b"over the requested limit").unwrap();
    let host = FileHost::initialize(config(&temporary.path().join("library")))
        .await
        .unwrap();
    let plugin = plugin(&host).await;
    let (target, context) = host.resolve_local_source(&plugin, &source).await.unwrap();
    let mut request = submit(&host, &target);
    request.max_file_bytes = 1;
    host.ingest().submit(request.clone()).await.unwrap();
    assert!(
        tokio::time::timeout(
            WAIT,
            host.ingest()
                .start(&request.key, plugin, context)
                .await
                .unwrap()
                .wait()
        )
        .await
        .unwrap()
        .is_err()
    );
    assert_eq!(
        host.ingest()
            .jobs()
            .query(&request.key)
            .await
            .unwrap()
            .into_full()
            .unwrap()
            .state,
        JobState::Failed
    );
    assert!(
        host.ingest()
            .jobs()
            .targets(&request.key, "", 128)
            .await
            .unwrap()
            .iter()
            .all(|target| target.item_id.is_none())
    );
    let failure = format!("{:?}", host.close().await.unwrap_err());
    assert_eq!(format!("{:?}", host.close().await.unwrap_err()), failure);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn abandoned_host_close_drains_real_ingest_notification_before_owner() {
    let temporary = tempfile::tempdir().unwrap();
    let source = temporary.path().join("file.txt");
    std::fs::write(&source, b"owned close").unwrap();
    let root = temporary.path().join("library");
    let host = FileHost::initialize(config(&root)).await.unwrap();
    let plugin = plugin(&host).await;
    let (target, context) = host.resolve_local_source(&plugin, &source).await.unwrap();
    let request = submit(&host, &target);
    host.ingest().submit(request.clone()).await.unwrap();
    // The provider and ingest SQL pool remain live. Only the Owner wakeup is
    // deterministically held, so close must join that callback before Owner.stop.
    let (entered, ready) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel();
    let owner = host.owner();
    let blocked = tokio::spawn(async move {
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
    ready.await.unwrap();
    let running = host
        .ingest()
        .start(&request.key, plugin, context)
        .await
        .unwrap();
    tokio::time::timeout(WAIT, async {
        loop {
            if host
                .ingest()
                .jobs()
                .query(&request.key)
                .await
                .unwrap()
                .into_full()
                .unwrap()
                .state
                == JobState::Completed
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let mut waiting = Box::pin(running.wait());
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    drop(waiting);
    drop(running);
    let mut close = Box::pin(host.close());
    assert!(futures::poll!(close.as_mut()).is_pending());
    drop(close);
    assert!(!host.owner().lifetime().is_cancelled());
    release.send(()).unwrap();
    blocked.await.unwrap().unwrap();
    tokio::time::timeout(WAIT, host.close())
        .await
        .unwrap()
        .unwrap();
    assert!(host.owner().lifetime().is_cancelled());
    let reopened = FileHost::open(config(&root)).await.unwrap();
    let target = reopened
        .ingest()
        .jobs()
        .targets(&request.key, "", 128)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(
        reopened
            .read_item(request.space, target.item_id.unwrap(), 0, 11)
            .await
            .unwrap()
            .bytes,
        b"owned close"
    );
    reopened.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn discarded_read_observer_cannot_hide_cas_integrity_failure() {
    let temporary = tempfile::tempdir().unwrap();
    let source = temporary.path().join("file.txt");
    std::fs::write(&source, b"right bytes").unwrap();
    let host = FileHost::initialize(config(&temporary.path().join("library")))
        .await
        .unwrap();
    let plugin = plugin(&host).await;
    let (target, context) = host.resolve_local_source(&plugin, &source).await.unwrap();
    let request = submit(&host, &target);
    host.ingest().submit(request.clone()).await.unwrap();
    tokio::time::timeout(
        WAIT,
        host.ingest()
            .start(&request.key, plugin, context)
            .await
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap();
    let target = host
        .ingest()
        .jobs()
        .targets(&request.key, "", 128)
        .await
        .unwrap()
        .remove(0);
    let file = target.intent.unwrap().file.unwrap();
    let path = host.files().ready_path(&file.hash).await.unwrap();
    std::fs::write(path, b"wrong bytes").unwrap();
    let (entered, ready) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel();
    let owner = host.owner();
    let blocked = tokio::spawn(async move {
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
    ready.await.unwrap();
    let mut read = Box::pin(host.read_item(request.space, target.item_id.unwrap(), 0, 11));
    assert!(futures::poll!(read.as_mut()).is_pending());
    drop(read);
    release.send(()).unwrap();
    blocked.await.unwrap().unwrap();
    let failure = tokio::time::timeout(WAIT, host.wait_failure())
        .await
        .unwrap();
    assert!(matches!(failure, weft_file_host::Error::Files(_)));
    let first = format!("{:?}", host.close().await.unwrap_err());
    assert_eq!(first, format!("{failure:?}"));
    assert_eq!(format!("{:?}", host.close().await.unwrap_err()), first);
}
