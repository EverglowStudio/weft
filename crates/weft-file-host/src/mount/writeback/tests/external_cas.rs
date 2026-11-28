//! Real external CAS composition. This uses the mount's original `weft-writeback` runtime.
use super::*;
use std::fs;
use weft_core::items::GetItem;
use weft_ingest::jobs::SourceTarget;
use weft_ingest::{JobKey, JobRecord, JobState, SubmitJob};
use weft_plugin_host::Registration;
use weft_storage::items::LocalFileStatus;

fn cas(f: &Fixture) -> PathBuf {
    fs::canonicalize(f.directory.path().join("external-cas")).unwrap()
}

async fn assert_ready(
    host: &FileHost,
    space: &ItemSpaceKey,
    item: &str,
    hash: &str,
    bytes: &[u8],
    cas: &std::path::Path,
) {
    let state = host
        .owner()
        .item_file_state(space.clone(), item.to_owned())
        .await
        .unwrap();
    assert_eq!(state.status, LocalFileStatus::Ready);
    assert_eq!(state.hash, hash);
    assert_eq!(state.verified_bytes, bytes.len() as u64);
    let path = host.files().ready_path(hash).await.unwrap();
    assert!(path.starts_with(cas));
    assert_eq!(fs::read(path).unwrap(), bytes);
    let read = host
        .read_item(space.clone(), item.to_owned(), 0, bytes.len() as u32)
        .await
        .unwrap();
    assert_eq!(read.hash, hash);
    assert_eq!(read.bytes, bytes);
    assert!(read.eof);
    assert!(!host.root().join("cas").exists());
}

#[tokio::test]
async fn external_cas_owner_and_writeback_share_pins_and_real_publication_after_reopen() {
    let f = Fixture::with_external_cas(true).await;
    let external = cas(&f);
    let retained = f.host.services.file_store.as_ref().unwrap();
    assert_eq!(retained.pin_count(&f.initial.hash).unwrap(), 0);
    let mut owner_reader = f
        .host
        .owner()
        .files()
        .unwrap()
        .open_reader(&f.initial.hash)
        .await
        .unwrap();
    // Independently reopened FileStores have separate pin registries. Seeing
    // this reader in both retained stores proves these are the original clones.
    assert_eq!(retained.pin_count(&f.initial.hash).unwrap(), 1);
    assert_eq!(f.mount.inner.files.pin_count(&f.initial.hash).unwrap(), 1);
    let mount_reader = f.mount.inner.files.open_reader(&f.initial.hash).unwrap();
    assert_eq!(retained.pin_count(&f.initial.hash).unwrap(), 2);
    drop(mount_reader);
    assert_eq!(retained.pin_count(&f.initial.hash).unwrap(), 1);
    let session = id();
    let handle = f.open(session.clone(), f.initial.clone()).await;
    let bytes = b"P15 writes the selected external CAS";
    let receipt = f.publish(&handle, bytes).await;
    assert_ne!(receipt.file.hash, f.initial.hash);
    assert_ready(
        &f.host,
        &f.options.catalog.space,
        &f.item,
        &receipt.file.hash,
        bytes,
        &external,
    )
    .await;
    assert_eq!(
        f.mount
            .inner
            .files
            .manifest(&receipt.file.hash)
            .unwrap()
            .size,
        bytes.len() as u64
    );
    assert_eq!(
        owner_reader.read_at(0, f.initial.size).unwrap().as_ref(),
        b"original"
    );
    assert_eq!(retained.pin_count(&f.initial.hash).unwrap(), 1);
    drop(owner_reader);
    assert_eq!(retained.pin_count(&f.initial.hash).unwrap(), 0);
    drop(handle);
    f.host.close().await.unwrap();
    let reopened = FileHost::open_with_cas(config(f.host.root().to_owned()), external.clone())
        .await
        .unwrap();
    reopened.open_mount(f.options.clone()).await.unwrap();
    let page = reopened.writeback_page(String::new(), 128).await.unwrap();
    assert_eq!(page.entries.len(), 1);
    assert_eq!(page.entries[0].request.session_id, session);
    assert_eq!(
        page.entries[0].published_receipt().unwrap(),
        Some(receipt.clone())
    );
    assert_ready(
        &reopened,
        &f.options.catalog.space,
        &f.item,
        &receipt.file.hash,
        bytes,
        &external,
    )
    .await;
    reopened.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn external_cas_real_ingest_then_writeback_remain_owner_ready_after_reopen() {
    let f = Fixture::with_external_cas(true).await;
    let external = cas(&f);
    let bytes = b"real provider content before P15";
    let source = f.directory.path().join("provider.txt");
    fs::write(&source, bytes).unwrap();
    let executable = std::env::var_os("WEFT_LOCAL_IMPORT_EXECUTABLE").expect(
        "central runner supplies the real local-import binary; tests never build a provider",
    );
    let plugin = f
        .host
        .register_local_import(Registration::executable(
            crate::LOCAL_IMPORT_PLUGIN,
            weft_local_import::ARTIFACT,
            executable,
        ))
        .await
        .unwrap();
    let (target, context) = f.host.resolve_local_source(&plugin, &source).await.unwrap();
    let namespace = "external-cas-ingest";
    let target_node = f.host.owner().identity().to_owned();
    let space = f.options.catalog.space.clone();
    let publication_scope = blake3::hash(
        &serde_json::to_vec(&(namespace, crate::LOCAL_IMPORT_PLUGIN, &target_node, &space))
            .unwrap(),
    )
    .to_hex()
    .to_string();
    let request = SubmitJob {
        key: JobKey {
            namespace: namespace.into(),
            command_id: id(),
        },
        publication_scope,
        target_node,
        plugin_id: crate::LOCAL_IMPORT_PLUGIN.into(),
        artifact: weft_local_import::ARTIFACT.into(),
        space,
        parent_item_id: Some(f.options.catalog.root_item_id.clone()),
        incremental: None,
        expected_root: Some(SourceTarget {
            id: target.id.clone(),
            name: target.display_name.clone(),
            version: target.version.clone(),
            size: target.size,
            public_metadata: target.public_metadata.clone(),
            directory: target.directory,
        }),
        source: target.id,
        name: target.display_name,
        max_file_bytes: 1024 * 1024,
    };
    let ingest = f.host.ingest();
    ingest.submit(request.clone()).await.unwrap();
    let attempt = ingest.start(&request.key, plugin, context).await.unwrap();
    let completed = tokio::time::timeout(Duration::from_secs(30), attempt.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(completed.state, JobState::Completed);
    assert_eq!(completed.published_files, 1);
    let targets = ingest.jobs().targets(&request.key, "", 128).await.unwrap();
    let item = targets
        .iter()
        .find(|target| target.name == "provider.txt")
        .unwrap()
        .item_id
        .clone()
        .unwrap();
    let initial = f
        .host
        .owner()
        .item_get_file_meta(GetItem {
            space: request.space.clone(),
            item_id: item.clone(),
        })
        .await
        .unwrap();
    assert_eq!(initial.hash, blake3::hash(bytes).to_hex().to_string());
    assert_eq!(initial.size, bytes.len() as u64);
    assert_ready(
        &f.host,
        &request.space,
        &item,
        &initial.hash,
        bytes,
        &external,
    )
    .await;
    assert_eq!(f.mount.inner.files.pin_count(&initial.hash).unwrap(), 0);
    let source = f.host.files().open_reader(&initial.hash).await.unwrap();
    assert_eq!(f.mount.inner.files.pin_count(&initial.hash).unwrap(), 1);
    let handle = f
        .mount
        .inner
        .writeback
        .open_write(
            OpenWrite {
                session_id: id(),
                space: request.space.clone(),
                canonical_item_id: item.clone(),
                initial_file: initial.clone(),
            },
            Source::local(source),
            weft_core::CancellationToken::new(),
            Arc::new(f.host.files().acquire_use().await.unwrap()),
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    let edited = b"P15 edits the ingested external object";
    let receipt = f.publish(&handle, edited).await;
    assert_ready(
        &f.host,
        &request.space,
        &item,
        &receipt.file.hash,
        edited,
        &external,
    )
    .await;
    // Both immutable revisions remain in the one selected CAS.
    assert_eq!(
        fs::read(f.host.files().ready_path(&initial.hash).await.unwrap()).unwrap(),
        bytes
    );
    drop(handle);
    f.host.close().await.unwrap();
    let reopened = FileHost::open_with_cas(config(f.host.root().to_owned()), external.clone())
        .await
        .unwrap();
    reopened.open_mount(f.options).await.unwrap();
    assert_eq!(
        reopened.ingest().jobs().query(&request.key).await.unwrap(),
        JobRecord::Full(Box::new(completed))
    );
    assert_ready(
        &reopened,
        &request.space,
        &item,
        &receipt.file.hash,
        edited,
        &external,
    )
    .await;
    let page = reopened.writeback_page(String::new(), 128).await.unwrap();
    assert_eq!(page.entries.len(), 1);
    assert_eq!(page.entries[0].published_receipt().unwrap(), Some(receipt));
    reopened.close().await.unwrap();
}
