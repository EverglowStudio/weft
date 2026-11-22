use super::{
    Progress, Result,
    files::{self, Binding, Output},
    options::Options,
    require,
    resources::Resources,
};
use serde_json::json;
use std::sync::Arc;
use weft_core::{client::Client, items::*, service::Owner};

pub(super) async fn receive(
    options: &Options,
    token: &str,
    resources: &mut Resources,
    output: &mut Output,
    progress: &mut Progress,
) -> Result<()> {
    let source =
        Client::authenticated_loopback(options.source.as_deref().ok_or("missing_source")?, token)
            .map_err(|_| "source_client_failed")?;
    resources.client = Some(source.clone());
    let before = source
        .item_page(PageItems {
            space: options.space.clone(),
            epoch: None,
            after: 0,
            limit: 1,
        })
        .await
        .map_err(|_| "source_state_failed")?
        .state;
    progress.source_before = Some(before.clone());
    output.event("source_initial", json!(before))?;
    require(
        before.key == options.space && before.pending == 0,
        "source_not_quiescent",
    )?;
    files::check_stop(&options.stop_file)?;
    let (target, target_epoch) = open_target(options, &before, resources, progress).await?;
    output.event("target_initial", json!(progress.target_before))?;
    output.flush()?;

    // Replaying from zero repairs partial chunks and lost ACKs through existing
    // Store deduplication. A local evidence cursor is never a durable resume ACK.
    while progress.through < before.head {
        files::check_stop(&options.stop_file)?;
        let after = progress.through;
        let page = source
            .item_page(PageItems {
                space: options.space.clone(),
                epoch: Some(before.epoch.clone()),
                after,
                limit: options.page_size,
            })
            .await
            .map_err(|_| "source_page_failed")?;
        let count = page.entries.len();
        require(
            page.state == before && count > 0 && count <= options.page_size as usize,
            "source_page_changed_or_empty",
        )?;
        require(
            page.through == after + count as u64
                && page.through <= before.head
                && page.has_more == (page.through < before.head),
            "invalid_source_continuation",
        )?;
        output.event(
            "page",
            json!({"epoch": before.epoch, "after": after,
            "through": page.through, "has_more": page.has_more, "entries": count}),
        )?;
        for (index, batch) in page.entries.into_iter().enumerate() {
            require(
                batch.sequence == after + index as u64 + 1
                    && batch.batch_id == batch.manifest.batch_id
                    && batch.manifest.space == options.space,
                "source_sequence_or_manifest_mismatch",
            )?;
            transfer_batch(options, &source, &target, batch, output, progress).await?;
        }
        progress.through = page.through;
        progress.pages += 1;
        output.event(
            "page_complete",
            json!({"epoch": before.epoch, "through": progress.through}),
        )?;
        output.flush()?;
    }

    // Admission order can differ from causal order. Each pass is limited to the
    // production 128 attempts; even a reverse dependency chain has a finite cap.
    let mut final_state = target
        .item_state(options.space.clone())
        .await
        .map_err(|_| "target_state_failed")?;
    for _ in 0..before.head {
        if final_state.pending == 0 {
            break;
        }
        files::check_stop(&options.stop_file)?;
        final_state = target
            .item_recover(RecoverItems {
                space: options.space.clone(),
                limit: MAX_ITEM_RECOVERY_OPERATIONS,
            })
            .await
            .map_err(|_| "target_recovery_failed")?;
        progress.recovery_rounds += 1;
        progress.target_after = Some(final_state.clone());
        output.event(
            "recovery",
            json!({"round": progress.recovery_rounds,
            "head": final_state.head, "pending": final_state.pending}),
        )?;
    }
    progress.target_after = Some(final_state.clone());
    let pending = target
        .item_pending(PendingItems {
            space: options.space.clone(),
            after: String::new(),
            limit: options.page_size,
        })
        .await
        .map_err(|_| "target_pending_failed")?;
    let empty_pending = pending.entries.is_empty() && !pending.has_more;
    progress.terminal_pending_page = Some(pending);
    output.event(
        "target_final",
        json!({"state": final_state,
        "pending_page": progress.terminal_pending_page}),
    )?;
    files::check_stop(&options.stop_file)?;
    let after = source
        .item_page(PageItems {
            space: options.space.clone(),
            epoch: Some(before.epoch.clone()),
            after: 0,
            limit: 1,
        })
        .await
        .map_err(|_| "source_final_state_failed")?
        .state;
    progress.source_after = Some(after.clone());
    output.event("source_final", json!(after))?;
    require(after == before, "source_changed")?;
    require(
        final_state.key == options.space
            && final_state.epoch == target_epoch
            && final_state.head == before.head
            && final_state.pending == 0
            && empty_pending
            && final_state.applied_version == before.applied_version
            && final_state.item_count == before.item_count
            && final_state.edge_count == before.edge_count,
        "target_did_not_converge",
    )
}

pub(super) async fn observe_target(
    options: &Options,
    resources: &Resources,
    progress: &mut Progress,
) -> Result<()> {
    let target = resources.owner.as_ref().ok_or("target_owner_missing")?;
    // A failed/cancelled transfer still records committed state. Do not run a
    // recovery pass here or mistake the last ACK for the final pending count.
    progress.target_after = None;
    progress.terminal_pending_page = None;
    progress.target_after = Some(
        target
            .item_page(PageItems {
                space: options.space.clone(),
                epoch: None,
                after: 0,
                limit: 1,
            })
            .await
            .map_err(|_| "terminal_target_state_failed")?
            .state,
    );
    progress.terminal_pending_page = Some(
        target
            .item_pending(PendingItems {
                space: options.space.clone(),
                after: String::new(),
                limit: options.page_size,
            })
            .await
            .map_err(|_| "terminal_target_pending_failed")?,
    );
    Ok(())
}

async fn open_target(
    options: &Options,
    source: &ItemSpaceState,
    resources: &mut Resources,
    progress: &mut Progress,
) -> Result<(Arc<Owner>, String)> {
    let binding_path = files::sibling(&options.database, ".metadata-transfer.json");
    let binding_file = if options.resume {
        files::existing(&binding_path, true, true)?
    } else {
        files::create_private(&binding_path)?
    };
    binding_file
        .try_lock()
        .map_err(|_| "target_binding_in_use")?;
    resources.binding_lock = Some(binding_file);
    let binding = if options.resume {
        let value = files::read_binding(
            resources
                .binding_lock
                .as_ref()
                .ok_or("missing_binding_lock")?,
        )?;
        require(
            value.schema_version == 1 && value.source == *source,
            "source_binding_mismatch",
        )?;
        drop(files::existing(&options.database, true, true)?);
        Some(value)
    } else {
        for suffix in ["-wal", "-shm", "-journal"] {
            require(
                !files::stop_requested(&files::sibling(&options.database, suffix))?,
                "target_sidecar_exists",
            )?;
        }
        // create_new reserves an independent file; never initialize an existing DB.
        drop(files::create_private(&options.database)?);
        None
    };
    let target = if options.resume {
        Owner::open_existing(&options.database_url()).await
    } else {
        Owner::open(&options.database_url()).await
    }
    .map_err(|_| "target_open_failed")?;
    resources.owner = Some(target.clone());
    if let Some(binding) = &binding {
        // Check persistent identity before any space request could create a space.
        require(
            target.identity() == binding.target_node,
            "target_identity_mismatch",
        )?;
    }
    let state = target
        .item_state(options.space.clone())
        .await
        .map_err(|_| "target_state_failed")?;
    progress.target_before = Some(state.clone());
    require(
        state.key == options.space && state.epoch != source.epoch,
        "target_is_not_independent",
    )?;
    if let Some(binding) = binding {
        require(
            binding.target_epoch == state.epoch && state.head <= source.head,
            "target_binding_mismatch",
        )?;
    } else {
        require(
            state.head == 0
                && state.pending == 0
                && state.item_count == 0
                && state.edge_count == 0
                && state.applied_version.is_empty(),
            "target_not_empty",
        )?;
        files::write_json(
            resources
                .binding_lock
                .as_mut()
                .ok_or("missing_binding_lock")?,
            &Binding {
                schema_version: 1,
                source: source.clone(),
                target_node: target.identity().to_owned(),
                target_epoch: state.epoch.clone(),
            },
        )?;
    }
    Ok((target, state.epoch))
}

fn check_receipt(
    receipt: &ItemBatchReceipt,
    state: &ItemSpaceState,
    batch: &ItemBatch,
    epoch: &str,
    source_head: u64,
) -> Result<()> {
    require(
        state.key == batch.manifest.space
            && state.epoch == epoch
            && state.head <= source_head
            && state.head >= receipt.sequence
            && receipt.sequence == batch.sequence
            && receipt.batch_id == batch.batch_id
            && (!receipt.applied || receipt.durable),
        "target_receipt_mismatch",
    )
}

async fn transfer_batch(
    options: &Options,
    source: &Client,
    target: &Owner,
    batch: ItemBatch,
    output: &mut Output,
    progress: &mut Progress,
) -> Result<()> {
    files::check_stop(&options.stop_file)?;
    let source_head = progress
        .source_before
        .as_ref()
        .ok_or("missing_source_state")?
        .head;
    let target_epoch = progress
        .target_before
        .as_ref()
        .ok_or("missing_target_state")?
        .epoch
        .clone();
    require(
        !batch.manifest.parts.is_empty() && batch.manifest.parts.len() <= MAX_ITEM_MANIFEST_PARTS,
        "invalid_manifest_part_count",
    )?;
    let accepted = target
        .item_receive_manifest(ReceiveItemManifest {
            space: options.space.clone(),
            manifest: batch.manifest.clone(),
        })
        .await
        .map_err(|_| "receive_manifest_failed")?;
    require(accepted.receipts.len() == 1, "manifest_receipt_count")?;
    let mut receipt = accepted.receipts[0].clone();
    check_receipt(
        &receipt,
        &accepted.state,
        &batch,
        &target_epoch,
        source_head,
    )?;
    progress.target_after = Some(accepted.state.clone());
    output.event(
        "manifest_receive",
        json!({"source_sequence": batch.sequence,
        "batch_id": batch.batch_id, "parts": batch.manifest.parts.len(),
        "receipt": receipt, "target_head": accepted.state.head, "pending": accepted.state.pending}),
    )?;
    for part in &batch.manifest.parts {
        require(
            part.bytes > 0 && part.bytes as usize <= MAX_ITEM_SHARD_BYTES,
            "invalid_part_size",
        )?;
        let mut part_hash = blake3::Hasher::new();
        for offset in (0..part.bytes).step_by(MAX_ITEM_FRAGMENT_CHUNK_BYTES) {
            files::check_stop(&options.stop_file)?;
            let chunk = source
                .item_fragment(GetItemFragment {
                    space: options.space.clone(),
                    batch_id: batch.batch_id.clone(),
                    doc_id: part.doc_id.clone(),
                    offset,
                })
                .await
                .map_err(|_| "source_chunk_failed")?
                .ok_or("source_chunk_missing")?;
            let bytes = (part.bytes - offset).min(MAX_ITEM_FRAGMENT_CHUNK_BYTES as u32) as usize;
            require(
                chunk.batch_id == batch.batch_id
                    && chunk.doc_id == part.doc_id
                    && chunk.offset == offset
                    && chunk.total_bytes == part.bytes
                    && chunk.hash == part.hash
                    && chunk.bytes.len() == bytes,
                "chunk_metadata_mismatch",
            )?;
            part_hash.update(&chunk.bytes);
            let chunk_hash = blake3::hash(&chunk.bytes).to_hex().to_string();
            if offset as usize + bytes == part.bytes as usize {
                require(
                    part_hash.finalize().to_hex().as_str() == part.hash,
                    "part_hash_mismatch",
                )?;
            }
            files::check_stop(&options.stop_file)?;
            let ack = target
                .item_receive_fragment(ReceiveItemFragment {
                    space: options.space.clone(),
                    chunk,
                })
                .await
                .map_err(|_| "receive_chunk_failed")?;
            output.event(
                "chunk_receive",
                json!({"source_sequence": batch.sequence,
                "batch_id": batch.batch_id, "doc_id": part.doc_id, "offset": offset,
                "bytes": bytes, "part_hash": part.hash, "chunk_blake3": chunk_hash,
                "durable": ack.durable, "duplicate": ack.duplicate, "operation": ack.operation,
                "target_head": ack.state.head, "pending": ack.state.pending}),
            )?;
            require(
                ack.durable
                    && ack.batch_id == batch.batch_id
                    && ack.doc_id == part.doc_id
                    && ack.offset == offset,
                "chunk_receipt_mismatch",
            )?;
            receipt = ack.operation.ok_or("missing_operation_receipt")?;
            check_receipt(&receipt, &ack.state, &batch, &target_epoch, source_head)?;
            progress.target_after = Some(ack.state);
            progress.chunks += 1;
            progress.durable_chunks += 1;
            progress.raw_bytes += bytes as u64;
        }
    }
    require(receipt.durable, "batch_not_durable")?;
    progress.batches += 1;
    progress.durable_batches_at_receive += 1;
    progress.applied_batches_at_receive += u64::from(receipt.applied);
    output.event(
        "batch_complete",
        json!({"source_sequence": batch.sequence, "receipt": receipt}),
    )
}
