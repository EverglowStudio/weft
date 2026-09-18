//! Reproducible storage size fixture, independent of receipt layout.
#![cfg(not(target_arch = "wasm32"))]
use sea_orm::{
    ConnectionTrait, Database,
    sea_query::{Alias, Query},
};
use serde_json::json;
use std::{error::Error, fs, sync::atomic::Ordering};
use weft_core::{client::Client, proto::weft::documents::v1::*, service::Owner};

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("footprint.db");
    let url = format!("sqlite:{}", path.display());
    let owner = Owner::open(&url).await?;
    let client = Client::direct(owner.clone());
    let key = DocumentKey {
        app_id: "aster".into(),
        workspace_id: "footprint".into(),
        document_id: "large".into(),
        ..Default::default()
    };
    let mut current = client.doc_query(key.clone()).await?;
    let mut body = String::new();
    for (i, size) in [24 * 1024, 48 * 1024, 64 * 1024].into_iter().enumerate() {
        body = "a".repeat(size);
        current = client
            .doc_edit(EditRequest {
                key: Some(key.clone()).into(),
                command_id: format!("seed-{i}"),
                expected_version: current.version,
                text: body.clone(),
                title: "Footprint".into(),
                ..Default::default()
            })
            .await?
            .snapshot
            .into_option()
            .ok_or("missing snapshot")?;
    }
    for i in 0..12 {
        // Keep identical body bytes, history length and command ids in both revisions.
        body.replace_range((64 * 1024 - i - 1)..(64 * 1024 - i), "b");
        current = client
            .doc_edit(EditRequest {
                key: Some(key.clone()).into(),
                command_id: format!("edit-{i:02}"),
                expected_version: current.version,
                text: body.clone(),
                title: "Footprint".into(),
                ..Default::default()
            })
            .await?
            .snapshot
            .into_option()
            .ok_or("missing snapshot")?;
    }
    assert_eq!(current.text, body);
    assert_eq!(current.head, 15);
    assert_eq!(current.pending, 0);
    client.close().await;
    owner.close().await?;
    assert_eq!(owner.stats.calls.load(Ordering::Relaxed), 0);
    assert_eq!(owner.stats.watches.load(Ordering::Relaxed), 0);
    drop(client);
    drop(owner);

    let connection = Database::connect(&url).await?;
    let row = connection
        .query_one(
            Query::select()
                .columns([
                    Alias::new("receipt_bytes"),
                    Alias::new("receipt_count"),
                    Alias::new("raw_bytes"),
                ])
                .from(Alias::new("weft_document")),
        )
        .await?
        .ok_or("missing document row")?;
    let receipt_bytes: i64 = row.try_get("", "receipt_bytes")?;
    let receipt_count: i32 = row.try_get("", "receipt_count")?;
    let raw_bytes: i64 = row.try_get("", "raw_bytes")?;
    assert_eq!(receipt_count, 15);
    connection.close().await?;

    let reopened = Owner::open(&url).await?;
    assert_eq!(reopened.doc_query(key.clone()).await?, current);
    assert_eq!(reopened.doc_rebuild(key).await?, current);
    reopened.close().await?;
    drop(reopened);
    let files: Vec<_> = fs::read_dir(directory.path())?.map(|entry| {
        let entry = entry?;
        Ok::<_, std::io::Error>(json!({"name": entry.file_name().to_string_lossy(), "bytes": entry.metadata()?.len()}))
    }).collect::<Result<_, _>>()?;
    let total_bytes: u64 = files.iter().map(|f| f["bytes"].as_u64().unwrap()).sum();
    println!(
        "{}",
        json!({
            "schema_version": 1, "body_bytes": 65536, "seed_edits": 3, "history_edits": 12,
            "receipt_count": receipt_count, "receipt_accounted_bytes": receipt_bytes, "raw_update_bytes": raw_bytes,
            "database_files_total_bytes_after_close": total_bytes, "files": files,
            "verification": "exact reopen and raw-journal rebuild; no remaining Owner calls or watches",
            "limitations": "accounted receipt payload excludes SQL row/index overhead; file bytes include all database tables and free pages"
        })
    );
    Ok(())
}
