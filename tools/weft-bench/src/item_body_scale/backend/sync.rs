use super::{Client, Space};
use crate::native::{Result, protocol, require};
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use weft_core::items::*;

#[derive(Default, Serialize)]
pub struct Cursor {
    organization: u64,
    organization_epoch: Option<String>,
    bodies: BTreeMap<String, u64>,
}

pub async fn sync_organization(
    source: &Client,
    target: &Client,
    space: &Space,
    cursor: &mut Cursor,
) -> Result<Value> {
    let state = source.item_state(space.clone()).await?;
    if cursor.organization_epoch.as_ref() != Some(&state.epoch) {
        cursor.organization = 0;
        cursor.organization_epoch = Some(state.epoch.clone());
    }
    let from = cursor.organization;
    require(from <= state.head, "source cursor exceeds head")?;
    let mut pages = 0;
    let mut raw_bytes = 0usize;
    let mut ids = BTreeSet::new();
    while cursor.organization < state.head {
        let page = source
            .item_page(PageItems {
                space: space.clone(),
                epoch: cursor.organization_epoch.clone(),
                after: cursor.organization,
                limit: protocol::RAW_PAGE,
            })
            .await?;
        require(
            page.state == state
                && !page.entries.is_empty()
                && page.entries.len() <= protocol::RAW_PAGE as usize,
            "unstable source or invalid raw page",
        )?;
        let before = cursor.organization;
        let count = page.entries.len();
        for (index, batch) in page.entries.into_iter().enumerate() {
            require(
                batch.sequence == before + index as u64 + 1 && ids.insert(batch.batch_id.clone()),
                "raw page omitted or repeated a batch",
            )?;
            raw_bytes += transfer_manifest(source, target, batch.manifest).await?;
        }
        require(
            page.through == before + count as u64 && page.through <= state.head,
            "invalid source cursor",
        )?;
        cursor.organization = page.through;
        pages += 1;
    }
    require(ids.len() as u64 == state.head - from, "incomplete catchup")?;
    Ok(
        json!({"from": from, "through": cursor.organization, "pages": pages, "batches": ids.len(),
        "source_page_raw_bytes": raw_bytes, "target_import_raw_bytes": raw_bytes,
        "raw_bytes": raw_bytes, "includes_all_bodies": false,
        "scope": "actual Loro update blob lengths on each leg; raw_bytes counts each update once, excludes HTTP/Connect encoding"}),
    )
}

// Only the requested active keys are paged/imported. Organization import must not
// manufacture empty bodies or force inactive body downloads for verification.
pub async fn sync_active(
    source: &Client,
    target: &Client,
    space: &Space,
    cursor: &mut Cursor,
    active: &[String],
) -> Result<Value> {
    let mut source_bytes = 0;
    let mut target_bytes = 0;
    let mut total_raw = 0usize;
    let mut total_pages = 0usize;
    let mut total_imports = 0usize;
    let mut streams = Vec::new();
    for id in active {
        let key = ItemBodyKey {
            space: space.clone(),
            item_id: id.clone(),
        };
        let from = cursor.bodies.get(id).copied().unwrap_or(0);
        let mut through = from;
        let mut expected_state = None;
        let mut ids = BTreeSet::new();
        let mut raw_bytes = 0usize;
        let mut pages = 0;
        loop {
            let page = source
                .item_body_page(PageItemBody {
                    key: key.clone(),
                    after: through,
                    limit: protocol::RAW_PAGE,
                })
                .await?;
            pages += 1;
            require(
                page.state.key == key
                    && page.state.pending == 0
                    && page.state.availability == ItemBodyAvailability::Ready
                    && page.state.head >= through
                    && page.entries.len() <= protocol::RAW_PAGE as usize,
                "invalid body page state",
            )?;
            if let Some(state) = &expected_state {
                require(*state == page.state, "body source changed during sync")?;
            } else {
                expected_state = Some(page.state.clone());
            }
            if through == page.state.head {
                require(
                    page.entries.is_empty() && page.through == through,
                    "body page advanced past head",
                )?;
                break;
            }
            require(!page.entries.is_empty(), "body page stalled")?;
            let mut imports = Vec::with_capacity(page.entries.len());
            let mut expected_ids = Vec::with_capacity(page.entries.len());
            for (index, batch) in page.entries.into_iter().enumerate() {
                require(
                    batch.key == key
                        && batch.schema_version == ITEM_BODY_SCHEMA_VERSION
                        && batch.sequence == through + index as u64 + 1
                        && ids.insert(batch.batch_id.clone()),
                    "body page context, sequence or batch identity differs",
                )?;
                raw_bytes += batch.bytes.len();
                expected_ids.push(batch.batch_id.clone());
                imports.push(ItemBodyImport {
                    key: batch.key,
                    schema_version: batch.schema_version,
                    batch_id: batch.batch_id,
                    bytes: batch.bytes,
                });
            }
            require(
                page.through == through + imports.len() as u64 && page.through <= page.state.head,
                "invalid body source cursor",
            )?;
            let imported = target
                .item_body_import_many(ImportItemBody {
                    key: key.clone(),
                    entries: imports,
                })
                .await?;
            require(
                imported.state.key == key
                    && imported.state.pending == 0
                    && imported.receipts.len() == expected_ids.len(),
                "body import state or receipt count differs",
            )?;
            for (receipt, id) in imported.receipts.iter().zip(expected_ids) {
                require(
                    receipt.batch_id == id
                        && receipt.durable
                        && receipt.applied
                        && !receipt.duplicate,
                    "body batch was not durably applied",
                )?;
            }
            through = page.through;
            cursor.bodies.insert(id.clone(), through);
            total_imports += 1;
            if through == page.state.head {
                break;
            }
        }
        let expected = expected_state.ok_or("missing body source state")?;
        require(
            ids.len() as u64 == expected.head - from,
            "body history omitted batches",
        )?;
        let left = source.item_body_get(key.clone()).await?;
        let right = target.item_body_get(key.clone()).await?;
        require(
            left.state.key == key
                && right.state.key == key
                && left.state.applied_version == expected.applied_version
                && right.state.applied_version == expected.applied_version
                && left.state.pending == 0
                && right.state.pending == 0
                && left.state.availability == ItemBodyAvailability::Ready
                && right.state.availability == ItemBodyAvailability::Ready
                && left.text == right.text,
            "active body did not converge after body sync",
        )?;
        source_bytes += left
            .text
            .as_ref()
            .ok_or("ready source body missing text")?
            .len();
        target_bytes += right
            .text
            .as_ref()
            .ok_or("ready target body missing text")?
            .len();
        total_raw += raw_bytes;
        total_pages += pages;
        streams.push(
            json!({"key": key, "from": from, "through": through, "pages": pages,
            "batches": ids.len(), "raw_bytes": raw_bytes}),
        );
    }
    Ok(
        json!({"mode": "independent_active_bodies", "independent_body_sync": true,
        "body_pages": total_pages, "body_imports": total_imports, "raw_bytes": total_raw,
        "source_page_raw_bytes": total_raw, "target_import_raw_bytes": total_raw, "streams": streams,
        "source_get_body_bytes": source_bytes, "target_get_body_bytes": target_bytes,
        "scope": "actual HTTP BodyPage/BodyImport for only the two active bodies, followed by HTTP SQL-projection readback; raw payload bytes exclude wire encoding"}),
    )
}

async fn transfer_manifest(
    source: &Client,
    target: &Client,
    manifest: ItemManifest,
) -> Result<usize> {
    let accepted = target
        .item_receive_manifest(ReceiveItemManifest {
            space: manifest.space.clone(),
            manifest: manifest.clone(),
        })
        .await?;
    require(
        accepted.receipts.len() == 1 && accepted.receipts[0].batch_id == manifest.batch_id,
        "manifest acceptance did not match the operation",
    )?;
    let mut receipt = accepted.receipts[0].clone();
    let mut bytes = 0;
    for part in &manifest.parts {
        for offset in (0..part.bytes).step_by(MAX_ITEM_FRAGMENT_CHUNK_BYTES) {
            let chunk = source
                .item_fragment(GetItemFragment {
                    space: manifest.space.clone(),
                    batch_id: manifest.batch_id.clone(),
                    doc_id: part.doc_id.clone(),
                    offset,
                })
                .await?
                .ok_or("source fragment is missing")?;
            require(
                chunk.hash == part.hash
                    && chunk.total_bytes == part.bytes
                    && chunk.offset == offset,
                "source fragment differs from its manifest",
            )?;
            bytes += chunk.bytes.len();
            let ack = target
                .item_receive_fragment(ReceiveItemFragment {
                    space: manifest.space.clone(),
                    chunk,
                })
                .await?;
            require(
                ack.durable
                    && ack.batch_id == manifest.batch_id
                    && ack.doc_id == part.doc_id
                    && ack.offset == offset,
                "fragment was not durably acknowledged",
            )?;
            receipt = ack.operation.ok_or("manifest receipt is missing")?;
        }
    }
    require(
        receipt.durable && receipt.applied,
        "organization operation remained pending",
    )?;
    Ok(bytes)
}
