#![cfg(unix)]
use serde_json::json;
use std::{
    collections::HashSet,
    fs::{self, File},
    path::Path,
    time::Duration,
};
use weft_local_import::{
    ARTIFACT, LOCAL_OBSERVATION_SCHEMA_VERSION, LocalMetadata, LocalObservation, PLUGIN_ID,
    SidecarStatus,
};
use weft_plugin_host::{Attempt, Error, Host, PluginHandle, Registration};
use weft_plugin_sdk::*;

const TIMEOUT: Duration = Duration::from_secs(10);

fn context(root: &Path) -> Vec<u8> {
    serde_json::to_vec(&json!({"root": root})).unwrap()
}

async fn start(host: &Host) -> PluginHandle {
    host.register(Registration::executable(
        PLUGIN_ID,
        ARTIFACT,
        env!("CARGO_BIN_EXE_weft-local-import"),
    ))
    .await
    .unwrap()
}

async fn resolved(plugin: &PluginHandle, root: &Path, id: &str, request: &str) -> Target {
    plugin
        .describe(
            &Attempt::new(request, 1).unwrap(),
            DiscoverRequest {
                context: context(root),
                target: id.into(),
                ..Default::default()
            },
            TIMEOUT,
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn public_host_process_discovers_sidecars_and_reads_an_exact_large_range() {
    let dir = tempfile::tempdir().unwrap();
    for index in 0..257 {
        fs::write(dir.path().join(format!("file-{index:03}.bin")), b"local").unwrap();
    }
    fs::create_dir(dir.path().join("empty")).unwrap();
    let file = dir.path().join("large.bin");
    let size = 12 * 1024 * 1024 + 19;
    File::create(&file).unwrap().set_len(size).unwrap();
    fs::write(dir.path().join("large.info.json"), br#"{"extractor":"Generic","title":"Real local media","webpage_url":"https://example.test/media"}"#).unwrap();
    let host = Host::new();
    let plugin = start(&host).await;
    assert_eq!(plugin.manifest().plugin_id, PLUGIN_ID);
    assert_eq!(plugin.manifest().artifact, ARTIFACT);
    assert!(!plugin.manifest().instance_id.is_empty());
    let root = resolved(&plugin, dir.path(), "", "root").await;
    assert!(root.directory);
    let attempt = Attempt::new("walk", 1).unwrap();
    let mut ids = HashSet::new();
    let mut sizes = Vec::new();
    let mut media = None;
    let mut empty = None;
    let mut listing = plugin
        .discover_stream(
            &attempt,
            DiscoverRequest {
                target: root.id.clone(),
                page_size: 128,
                context: context(dir.path()),
                ..Default::default()
            },
            TIMEOUT,
        )
        .unwrap();
    while let Some(response) = listing.message().await.unwrap() {
        assert_eq!(response.entry.as_option(), Some(&root));
        assert_eq!(response.invocation.as_option().unwrap().request_id, "walk");
        sizes.push(response.targets.len());
        for target in response.targets {
            assert!(ids.insert(target.id.clone()));
            if target.display_name == "large.bin" {
                media = Some(target.clone());
            }
            if target.display_name == "empty" {
                empty = Some(target);
            }
        }
    }
    assert_eq!(sizes, [128, 128, 4]);
    assert_eq!(ids.len(), 260);
    let empty = empty.unwrap();
    assert!(empty.directory);
    let mut listing = plugin
        .discover_stream(
            &attempt,
            DiscoverRequest {
                target: empty.id,
                page_size: 128,
                context: context(dir.path()),
                ..Default::default()
            },
            TIMEOUT,
        )
        .unwrap();
    let children = listing.message().await.unwrap().unwrap();
    assert!(children.targets.is_empty() && children.r#final);
    assert!(listing.message().await.unwrap().is_none());
    let media = media.unwrap();
    let details: LocalMetadata = serde_json::from_slice(&media.metadata).unwrap();
    let sidecar = details.sidecar.unwrap();
    assert_eq!(sidecar.status, SidecarStatus::Parsed);
    assert_eq!(
        sidecar.fields.unwrap().title.as_deref(),
        Some("Real local media")
    );
    let media_public: serde_json::Value =
        serde_json::from_slice(&media.public_metadata).unwrap();
    let media_obs: LocalObservation =
        serde_json::from_value(media_public["local_observation"].clone()).unwrap();
    assert_eq!(media_obs.schema_version, LOCAL_OBSERVATION_SCHEMA_VERSION);
    assert_eq!(media_obs.sidecar_format.as_deref(), Some("info_json"));
    assert_eq!(
        media_obs.sidecar_blake3.as_deref(),
        Some(
            blake3::hash(
                br#"{"extractor":"Generic","title":"Real local media","webpage_url":"https://example.test/media"}"#
            )
            .to_hex()
            .as_str()
        )
    );
    assert_eq!(
        media_obs.media_revision.as_deref(),
        Some(media.version.as_str())
    );
    assert_eq!(media_obs.source_urls, ["https://example.test/media"]);
    assert_eq!(media_obs.title.as_deref(), Some("Real local media"));
    let target = resolved(&plugin, dir.path(), &media.id, "resolve-media").await;
    assert_eq!(target.version, media.version);
    assert_eq!(target.public_metadata, media.public_metadata);
    let offset = 193;
    let length = size - offset - 7;
    let mut stream = plugin
        .read(
            &Attempt::new("range", 1).unwrap(),
            ReadRequest {
                target: Some(target.clone()).into(),
                offset,
                length: Some(length),
                context: context(dir.path()),
                ..Default::default()
            },
            TIMEOUT,
        )
        .unwrap();
    let mut position = offset;
    let mut sequence = 0;
    let mut completed = false;
    while let Some(frame) = stream.message().await.unwrap() {
        assert!(!completed);
        sequence += 1;
        assert_eq!(frame.sequence, sequence);
        assert_eq!(frame.offset, position);
        let invocation = frame.invocation.as_option().unwrap();
        assert_eq!(invocation.request_id, "range");
        assert_eq!(invocation.instance_id, plugin.manifest().instance_id);
        assert_ne!(invocation.lease_id, 0);
        if frame.complete {
            assert!(frame.data.is_empty());
            completed = true;
        } else {
            assert!(!frame.data.is_empty() && frame.data.len() <= MAX_CHUNK_BYTES);
            assert!(frame.data.iter().all(|byte| *byte == 0));
            position += frame.data.len() as u64;
        }
    }
    assert!(completed && sequence > MAX_IN_FLIGHT as u64);
    assert_eq!(position, offset + length);
    // The host performs the independent cumulative ACK RPCs; this provider test never does.
    let mut empty_read = plugin
        .read(
            &Attempt::new("zero", 1).unwrap(),
            ReadRequest {
                target: Some(target).into(),
                offset: size,
                length: Some(0),
                context: context(dir.path()),
                ..Default::default()
            },
            TIMEOUT,
        )
        .unwrap();
    let complete = empty_read.message().await.unwrap().unwrap();
    assert!(complete.complete && complete.data.is_empty());
    assert_eq!(complete.offset, size);
    assert!(empty_read.message().await.unwrap().is_none());
    let report = plugin.close().await.unwrap();
    assert!(!report.forced);
    assert!(report.status.unwrap().success());
    host.close().await.unwrap();
}

#[tokio::test]
async fn process_rejects_changed_sources_and_cancelled_reads_release_admission() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("file.bin");
    File::create(&file)
        .unwrap()
        .set_len(16 * MAX_CHUNK_BYTES as u64)
        .unwrap();
    let host = Host::new();
    let plugin = start(&host).await;
    let old = resolved(&plugin, &file, "", "old-version").await;
    File::options()
        .write(true)
        .open(&file)
        .unwrap()
        .set_len(old.size.unwrap() + 1)
        .unwrap();
    let mut stale = plugin
        .read(
            &Attempt::new("stale", 1).unwrap(),
            ReadRequest {
                target: Some(old).into(),
                context: context(&file),
                ..Default::default()
            },
            TIMEOUT,
        )
        .unwrap();
    assert!(
        matches!(stale.message().await, Err(Error::Rpc(error)) if error.code == ErrorCode::FailedPrecondition)
    );
    let target = resolved(&plugin, &file, "", "current-version").await;
    let mut cancelled = plugin
        .read(
            &Attempt::new("cancel", 1).unwrap(),
            ReadRequest {
                target: Some(target.clone()).into(),
                context: context(&file),
                ..Default::default()
            },
            TIMEOUT,
        )
        .unwrap();
    assert!(!cancelled.message().await.unwrap().unwrap().data.is_empty());
    cancelled.cancel_and_wait().await.unwrap();
    let mut dropped = plugin
        .read(
            &Attempt::new("drop", 1).unwrap(),
            ReadRequest {
                target: Some(target.clone()).into(),
                context: context(&file),
                ..Default::default()
            },
            TIMEOUT,
        )
        .unwrap();
    dropped.message().await.unwrap().unwrap();
    drop(dropped);
    let after = resolved(&plugin, &file, "", "after-drop").await;
    assert_eq!(after.version, target.version);
    let report = plugin.close().await.unwrap();
    assert!(!report.forced);
    assert!(report.status.unwrap().success());
    host.close().await.unwrap();
}
