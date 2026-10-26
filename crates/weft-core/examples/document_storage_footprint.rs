//! Reproducible independent Item body storage size fixture.
#![cfg(not(target_arch = "wasm32"))]
use sea_orm::{
    ConnectionTrait, Database,
    sea_query::{Alias, Expr, ExprTrait, Func, Query},
};
use serde_json::json;
use std::{error::Error, fs, sync::atomic::Ordering};
use weft_core::{client::Client, items::*, service::Owner};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

async fn edit(
    client: &Client,
    before: ItemBodySnapshot,
    command_id: String,
    text: &str,
) -> Result<ItemBodySnapshot> {
    let next = client
        .item_body_edit(EditItemBody {
            key: before.state.key.clone(),
            command_id,
            expected_version: Some(before.state.applied_version),
            text: text.into(),
        })
        .await?;
    assert!(next.receipt.durable && next.receipt.applied && !next.receipt.duplicate);
    assert_eq!(next.snapshot.text.as_deref(), Some(text));
    assert_eq!(next.snapshot.state.key, before.state.key);
    assert_eq!(next.snapshot.state.head, before.state.head + 1);
    assert_eq!(next.receipt.sequence, next.snapshot.state.head);
    assert_eq!(next.snapshot.state.pending, 0);
    assert_eq!(
        next.snapshot.state.availability,
        ItemBodyAvailability::Ready
    );
    Ok(next.snapshot)
}

async fn title(owner: &Owner, key: &ItemBodyKey) -> Result<()> {
    let item = owner
        .item_get(GetItem {
            space: key.space.clone(),
            item_id: key.item_id.clone(),
        })
        .await?;
    assert_eq!(item.summary.id, key.item_id);
    assert_eq!(item.summary.kind, ItemContentKind::Text);
    assert!(item.summary.alive);
    assert_eq!(item.summary.title, "Footprint");
    assert_eq!(item.body_ref.as_deref(), Some(key.item_id.as_str()));
    Ok(())
}

fn closed(owner: &Owner) {
    assert_eq!(owner.stats.calls.load(Ordering::Relaxed), 0);
    assert_eq!(owner.stats.watches.load(Ordering::Relaxed), 0);
    assert_eq!(owner.stats.buffered.load(Ordering::Relaxed), 0);
    assert!(owner.lifetime().is_cancelled());
}

#[tokio::main]
async fn main() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("footprint.db");
    let url = format!("sqlite:{}", path.display());
    let owner = Owner::open(&url).await?;
    let client = Client::direct(owner.clone());
    let space = ItemSpaceKey {
        app_id: "aster".into(),
        workspace_id: "footprint".into(),
    };
    let created = client
        .item_apply(ApplyItems {
            space: space.clone(),
            command_id: "create-large".into(),
            expected_version: None,
            mutations: vec![ItemMutation::Create {
                temp_id: "large".into(),
                kind: ItemContentKind::Text,
                types: vec!["weft:document".into()],
                title: "Footprint".into(),
                properties: Default::default(),
                file: None,
            }],
        })
        .await?;
    assert!(created.receipt.durable && created.receipt.applied && !created.receipt.duplicate);
    let key = ItemBodyKey {
        space,
        item_id: created
            .created_items
            .get("large")
            .ok_or("missing Item ID")?
            .clone(),
    };
    let mut current = client.item_body_get(key.clone()).await?;
    assert_eq!(current.state.head, 1);
    assert_eq!(current.state.availability, ItemBodyAvailability::Ready);
    assert_eq!(current.text.as_deref(), Some(""));
    let mut body = String::new();
    for (i, size) in [24 * 1024, 48 * 1024, 64 * 1024].into_iter().enumerate() {
        body = "a".repeat(size);
        current = edit(&client, current, format!("seed-{i}"), &body).await?;
    }
    for i in 0..12 {
        // Preserve the original byte sizes, edit positions and command IDs.
        body.replace_range((64 * 1024 - i - 1)..(64 * 1024 - i), "b");
        current = edit(&client, current, format!("edit-{i:02}"), &body).await?;
    }
    assert_eq!(current.text.as_deref(), Some(body.as_str()));
    assert_eq!(current.state.head, 16); // One empty initialization batch plus 15 edits.
    assert_eq!(current.state.pending, 0);
    title(&owner, &key).await?;
    client.close().await;
    owner.close().await?;
    closed(&owner);
    assert_eq!(client.stats.calls.load(Ordering::Relaxed), 0);
    assert_eq!(client.stats.watches.load(Ordering::Relaxed), 0);
    assert_eq!(client.stats.buffered.load(Ordering::Relaxed), 0);
    assert!(client.lifetime().is_cancelled());
    drop(client);
    drop(owner);

    let connection = Database::connect(&url).await?;
    let row = connection
        .query_one(
            Query::select()
                .columns(["receipt_count", "raw_bytes"].map(Alias::new))
                .from(Alias::new("weft_item_body_state"))
                .and_where(Expr::col(Alias::new("app_id")).eq(&key.space.app_id))
                .and_where(Expr::col(Alias::new("workspace_id")).eq(&key.space.workspace_id))
                .and_where(Expr::col(Alias::new("item_id")).eq(&key.item_id)),
        )
        .await?
        .ok_or("missing body row")?;
    let receipt_count: i64 = row.try_get("", "receipt_count")?;
    let raw_bytes: i64 = row.try_get("", "raw_bytes")?;
    assert_eq!(receipt_count, 15);
    // Read actual stored lengths. No receipt struct size or encoding estimates.
    let mut query = Query::select();
    for column in ["raw", "command_digest", "command_id"] {
        query.expr_as(
            Func::cust(Alias::new("length")).arg(Expr::col(Alias::new(column))),
            Alias::new(column),
        );
    }
    query
        .from(Alias::new("weft_item_body_update"))
        .and_where(Expr::col(Alias::new("app_id")).eq(&key.space.app_id))
        .and_where(Expr::col(Alias::new("workspace_id")).eq(&key.space.workspace_id))
        .and_where(Expr::col(Alias::new("item_id")).eq(&key.item_id));
    let rows = connection.query_all(&query).await?;
    let mut raw_blob_bytes = 0u64;
    let mut command_digest_bytes = 0u64;
    let mut command_id_ascii_bytes = 0u64;
    let mut receipts = 0;
    for row in &rows {
        raw_blob_bytes += u64::try_from(row.try_get::<i64>("", "raw")?)?;
        let digest = row.try_get::<Option<i64>>("", "command_digest")?;
        let command = row.try_get::<Option<i64>>("", "command_id")?;
        assert_eq!(digest.is_some(), command.is_some());
        receipts += i64::from(digest.is_some());
        command_digest_bytes += u64::try_from(digest.unwrap_or(0))?;
        command_id_ascii_bytes += u64::try_from(command.unwrap_or(0))?;
    }
    assert_eq!(receipts, receipt_count);
    assert_eq!(rows.len() as u64, current.state.head);
    assert_eq!(raw_blob_bytes, u64::try_from(raw_bytes)?);
    connection.close().await?;

    let reopened = Owner::open(&url).await?;
    assert_eq!(reopened.item_body_get(key.clone()).await?, current);
    title(&reopened, &key).await?;
    assert_eq!(reopened.item_body_rebuild(key.clone()).await?, current);
    title(&reopened, &key).await?;
    reopened.close().await?;
    closed(&reopened);
    drop(reopened);
    let files: Vec<_> = fs::read_dir(directory.path())?.map(|entry| {
        let entry = entry?;
        Ok::<_, std::io::Error>(json!({"name": entry.file_name().to_string_lossy(), "bytes": entry.metadata()?.len()}))
    }).collect::<std::result::Result<_, _>>()?;
    let total_bytes: u64 = files.iter().map(|f| f["bytes"].as_u64().unwrap()).sum();
    println!(
        "{}",
        json!({
            "schema_version": 2, "measurement_contract": "independent-item-body-footprint-v2",
            "body_bytes": 65536, "seed_edits": 3, "history_edits": 12, "initialization_batches": 1,
            "receipt_count": receipt_count, "receipt_command_digest_bytes": command_digest_bytes,
            "receipt_command_id_ascii_bytes": command_id_ascii_bytes, "raw_update_bytes": raw_blob_bytes,
            "database_files_total_bytes_after_close": total_bytes, "files": files,
            "verification": "exact body and title on reopen and raw-journal rebuild; no remaining Owner/client calls, watches or buffered bytes",
            "historical_comparability": "body sizes and 15 edits preserved; explicit organization creation, separate title authority and an extra empty body batch change the storage contract; do not directly compare old DocumentService percentages",
            "limitations": "receipt fields count actual SQL payload lengths, excluding row/index overhead; file bytes include organization, body and all other tables and free pages"
        })
    );
    Ok(())
}
