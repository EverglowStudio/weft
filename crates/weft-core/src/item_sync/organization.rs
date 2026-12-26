//! Durable manifest replay and a separate bounded sweep of the persistent inbox.
use crate::{ConnectError, client::Client, items::*, proto::weft::items::v1::PeerStatus};
use futures::{StreamExt, stream::BoxStream};
use rust_runtime::CancellationToken;
use std::{collections::BTreeSet, time::Duration};
use tokio::sync::watch;
use weft_storage::pairings::PairingRecord;

mod replay;
pub(crate) use replay::Replay;

const ROUND_MANIFESTS: u32 = 16;
const TAIL_PROBE_PAGES: u64 = 32;
const ROUND_PENDING: u32 = 16;
const ROUND_CHUNKS: usize = 64;
const ROUND_DEPENDENCIES: usize = 16;

enum SyncClient {
    Local(ItemAccess),
    Remote(Client),
    #[cfg(all(test, not(target_arch = "wasm32")))]
    Observed(causal_contracts::Observed),
}
macro_rules! dispatch {
    ($name:ident, $request:ty, $response:ty) => {
        async fn $name(&self, request: $request) -> Result<$response, ConnectError> {
            match self {
                Self::Local(v) => v.$name(request).await,
                Self::Remote(v) => v.$name(request).await,
                #[cfg(all(test, not(target_arch = "wasm32")))]
                Self::Observed(v) => v.$name(request).await,
            }
        }
    };
}
impl SyncClient {
    dispatch!(item_state, ItemSpaceKey, ItemSpaceState);
    dispatch!(item_page, PageItems, ItemRawPage);
    dispatch!(item_manifest, GetItemManifest, Option<ItemManifest>);
    dispatch!(item_fragment, GetItemFragment, Option<ItemFragmentChunk>);
    dispatch!(item_receive_manifest, ReceiveItemManifest, ItemImportResult);
    dispatch!(
        item_receive_fragment,
        ReceiveItemFragment,
        ItemFragmentReceipt
    );
    dispatch!(item_pending, PendingItems, ItemPendingPage);
    dispatch!(item_recover, RecoverItems, ItemSpaceState);
}

#[derive(Default)]
struct Cursor {
    binding: Option<(String, u64, String, u64)>,
    through: u64,
    pending_after: String,
    acknowledged: Option<replay::Acknowledged>,
}
impl Cursor {
    fn bind(
        &mut self,
        source: &ItemSpaceState,
        destination: &ItemSpaceState,
    ) -> Result<(), ConnectError> {
        let binding = (
            source.epoch.clone(),
            source.peer_id,
            destination.epoch.clone(),
            destination.peer_id,
        );
        if let Some(old) = &self.binding
            && ((old.0 == binding.0 && old.1 != binding.1)
                || (old.2 == binding.2 && old.3 != binding.3))
        {
            *self = Self::default();
            return Err(invalid(
                "organization replica changed inside a database epoch",
            ));
        }
        if self.binding.as_ref() != Some(&binding) {
            *self = Self::default();
            self.binding = Some(binding);
        }
        if self.through > source.head {
            *self = Self::default();
            return Err(invalid("organization journal moved backwards"));
        }
        Ok(())
    }
}

fn invalid(message: &'static str) -> ConnectError {
    ConnectError::data_loss(message)
}

fn validate_state(key: &ItemSpaceKey, value: &ItemSpaceState) -> Result<(), ConnectError> {
    if &value.key != key
        || uuid::Uuid::parse_str(&value.epoch).is_err()
        || value.change_head > value.head
        || !valid_space_version(&value.applied_version)
    {
        return Err(invalid("organization state context mismatch"));
    }
    Ok(())
}

fn same_database(expected: &ItemSpaceState, actual: &ItemSpaceState) -> Result<(), ConnectError> {
    validate_state(&expected.key, actual)?;
    if actual.epoch != expected.epoch
        || actual.peer_id != expected.peer_id
        || actual.head < expected.head
        || actual.change_head < expected.change_head
    {
        return Err(invalid("organization database changed during transfer"));
    }
    Ok(())
}

fn manifest_context(
    key: &ItemSpaceKey,
    batch: &str,
    manifest: &ItemManifest,
) -> Result<(), ConnectError> {
    if &manifest.space != key
        || manifest.batch_id != batch
        || manifest.schema_version != ITEM_ORGANIZATION_SCHEMA_VERSION
    {
        return Err(invalid("organization manifest context mismatch"));
    }
    Ok(())
}

// This checks a published manifest's receipt, not an arbitrary command receipt.
// Local no-op commands have sequence zero and never enter journal transport.
fn verify_manifest_receipt(
    state: &ItemSpaceState,
    batch: &str,
    receipt: &ItemBatchReceipt,
) -> Result<(), ConnectError> {
    if receipt.batch_id != batch
        || receipt.sequence == 0
        || receipt.sequence > state.head
        || (receipt.applied && !receipt.durable)
    {
        return Err(invalid(
            "organization receipt does not match the persisted manifest",
        ));
    }
    Ok(())
}

fn manifest_ack(
    destination: &ItemSpaceState,
    batch: &str,
    response: &ItemImportResult,
) -> Result<(), ConnectError> {
    same_database(destination, &response.state)?;
    if response.receipts.len() != 1 {
        return Err(invalid(
            "organization manifest acknowledgment is incomplete",
        ));
    }
    // A successful ReceiveManifest transaction persists the manifest even when
    // receipt.durable is false because some blocks have not arrived yet.
    verify_manifest_receipt(&response.state, batch, &response.receipts[0])
}

fn fragment_ack(
    destination: &ItemSpaceState,
    chunk: &ItemFragmentChunk,
    response: &ItemFragmentReceipt,
) -> Result<(), ConnectError> {
    same_database(destination, &response.state)?;
    if !response.durable
        || response.batch_id != chunk.batch_id
        || response.doc_id != chunk.doc_id
        || response.offset != chunk.offset
    {
        return Err(invalid("organization block acknowledgment is incomplete"));
    }
    let operation = response
        .operation
        .as_ref()
        .ok_or_else(|| invalid("organization manifest receipt is missing"))?;
    verify_manifest_receipt(&response.state, &chunk.batch_id, operation)
}

fn record_receipt(receipt: &ItemBatchReceipt, publish: &watch::Sender<PeerStatus>) {
    if receipt.durable && !receipt.duplicate {
        publish.send_modify(|v| v.durable_batches = v.durable_batches.saturating_add(1));
    }
}

fn validate_page(
    source: &ItemSpaceState,
    after: u64,
    page: &ItemRawPage,
) -> Result<(), ConnectError> {
    same_database(source, &page.state)?;
    if page.entries.is_empty()
        || page.entries.len() > ROUND_MANIFESTS as usize
        || page.through > page.state.head
        || page.has_more != (page.through < page.state.head)
    {
        return Err(invalid("organization manifest page did not advance"));
    }
    let mut previous = after;
    for entry in &page.entries {
        if previous.checked_add(1) != Some(entry.sequence) {
            return Err(invalid("organization journal sequence is discontinuous"));
        }
        manifest_context(&source.key, &entry.batch_id, &entry.manifest)?;
        previous = entry.sequence;
    }
    if previous != page.through {
        return Err(invalid("organization page cursor skips entries"));
    }
    Ok(())
}

fn prefix(version: &[ItemPeerVersion], peer_id: u64) -> u32 {
    version
        .iter()
        .find(|v| v.peer_id == peer_id)
        .map_or(0, |v| v.counter)
}

fn fully_applied(state: &ItemSpaceState) -> bool {
    state.pending == 0
        && state.head == state.change_head
        && state
            .applied_version
            .iter()
            .map(|writer| u64::from(writer.counter))
            .sum::<u64>()
            == state.head
}

struct AppliedTail {
    after: u64,
    first_page: Option<ItemRawPage>,
}

// Raw sequence reflects receipt order, which can differ from application order.
// Probe a bounded suffix of the observed source head. The skipped history is
// covered only when this suffix accounts for every missing writer counter and
// the receiver has the exact manifest of the last shared operation in it.
async fn applied_prefix_tail(
    source: &SyncClient,
    destination: &SyncClient,
    state: &ItemSpaceState,
    target: &ItemSpaceState,
) -> Result<Option<AppliedTail>, ConnectError> {
    if state.peer_id == target.peer_id || !fully_applied(state) || !fully_applied(target) {
        return Ok(None);
    }
    let missing: u64 = state
        .applied_version
        .iter()
        .map(|writer| {
            u64::from(
                writer
                    .counter
                    .saturating_sub(prefix(&target.applied_version, writer.peer_id)),
            )
        })
        .sum();
    let page_size = u64::from(ROUND_MANIFESTS);
    let tail_len = if missing == 0 {
        1
    } else {
        // Leave room for a shared witness as well as the missing operations.
        (missing + 1).div_ceil(page_size) * page_size
    };
    if tail_len > page_size * TAIL_PROBE_PAGES || tail_len >= state.head {
        return Ok(None);
    }
    let after = state.head - tail_len;
    let mut uncovered = BTreeSet::new();
    let mut first_missing = None;
    let mut shared = None;
    let mut first_page = None;
    let mut through = after;
    for _ in 0..TAIL_PROBE_PAGES {
        let limit = (state.head - through).min(page_size) as u32;
        let mut page = source
            .item_page(PageItems {
                space: state.key.clone(),
                epoch: Some(state.epoch.clone()),
                after: through,
                limit,
            })
            .await?;
        validate_page(state, through, &page)?;
        if page.entries.len() > limit as usize || page.through > state.head {
            return Err(invalid("organization tail page exceeds the sampled head"));
        }
        let mut last_shared = None;
        for (index, entry) in page.entries.iter().enumerate() {
            let writer = &entry.manifest.writer;
            if writer.counter == 0
                || writer.counter > prefix(&state.applied_version, writer.peer_id)
            {
                return Err(invalid(
                    "applied organization journal disagrees with its version",
                ));
            }
            if writer.counter > prefix(&target.applied_version, writer.peer_id) {
                first_missing.get_or_insert(entry.sequence);
                uncovered.insert((writer.peer_id, writer.counter));
            } else {
                last_shared = Some(index);
            }
        }
        let single_page = through == after && page.through == state.head;
        through = page.through;
        if single_page {
            let Some(index) = last_shared else {
                return Ok(None);
            };
            first_page = Some((page, index));
            break;
        }
        if let Some(index) = last_shared {
            // Only this witness crosses a page boundary. Fetch the first page
            // again after proof instead of keeping the suffix manifests.
            shared = Some(page.entries.swap_remove(index).manifest);
        }
        if through == state.head {
            break;
        }
    }
    if through != state.head || uncovered.len() as u64 != missing {
        return Ok(None);
    }
    let Some(common) = first_page
        .as_ref()
        .map(|(page, index)| &page.entries[*index].manifest)
        .or(shared.as_ref())
    else {
        return Ok(None);
    };
    let retained = destination
        .item_manifest(GetItemManifest {
            space: target.key.clone(),
            batch_id: common.batch_id.clone(),
        })
        .await?;
    Ok((retained.as_ref() == Some(common)).then(|| AppliedTail {
        // A multi-page proof has already checked the known rows before the
        // first gap. Start the bounded transfer at that gap.
        after: if first_page.is_some() {
            after
        } else {
            first_missing.map_or(through, |sequence| sequence - 1)
        },
        first_page: first_page.map(|(page, _)| page),
    }))
}

async fn copy_manifests(
    source: &SyncClient,
    destination: &SyncClient,
    state: &ItemSpaceState,
    target: &ItemSpaceState,
    cursor: &mut Cursor,
    publish: &watch::Sender<PeerStatus>,
    chunks: &mut usize,
) -> Result<bool, ConnectError> {
    let reconnecting = cursor.through == 0 && cursor.acknowledged.is_some();
    cursor.bind(state, target)?;
    if reconnecting {
        cursor.resume(source, destination, state, target).await?;
    }
    if cursor.through == state.head {
        return Ok(false);
    }
    let tail = if !reconnecting && cursor.through == 0 && state.head > u64::from(ROUND_MANIFESTS) {
        applied_prefix_tail(source, destination, state, target).await?
    } else {
        None
    };
    let after = tail.as_ref().map_or(cursor.through, |tail| tail.after);
    let certified = tail.is_some();
    let page = if let Some(page) = tail.and_then(|tail| tail.first_page) {
        page
    } else {
        let page = source
            .item_page(PageItems {
                space: state.key.clone(),
                epoch: Some(state.epoch.clone()),
                after,
                limit: ROUND_MANIFESTS,
            })
            .await?;
        validate_page(state, after, &page)?;
        page
    };
    // A suffix proof can skip rows without individual ACKs. Never promote
    // such a cursor into a connection-independent prefix.
    let continuous = !certified && (after == 0 || cursor.acknowledged.is_some());
    cursor.through = after;
    let mut early = true;
    let mut copied = false;
    for entry in page.entries {
        // Retain only bounded metadata across the manifest call, never raw parts.
        let writer = entry.manifest.writer.clone();
        if certified
            && entry.sequence <= state.head
            && prefix(&target.applied_version, writer.peer_id) >= writer.counter
        {
            cursor.through = entry.sequence;
            continue;
        }
        copied = true;
        let parts = entry.manifest.parts.clone();
        let base = entry.manifest.base_version.clone();
        let source_applied = prefix(&page.state.applied_version, writer.peer_id) >= writer.counter;
        let ack = destination
            .item_receive_manifest(ReceiveItemManifest {
                space: state.key.clone(),
                manifest: entry.manifest,
            })
            .await?;
        manifest_ack(target, &entry.batch_id, &ack)?;
        record_receipt(&ack.receipts[0], publish);
        // Only a verified successful SQL acceptance moves this optimization cursor.
        // An absent ACK replays the manifest; block progress lives in the inbox.
        cursor.through = entry.sequence;
        if continuous {
            cursor.acknowledged = Some(replay::Acknowledged {
                sequence: entry.sequence,
                batch_id: entry.batch_id.clone(),
                source: page.state.clone(),
                target: ack.state.clone(),
            });
        }
        let receipt = &ack.receipts[0];
        early &= ack.state.pending <= u32::from(!receipt.applied);
        if early
            && !receipt.duplicate
            && !receipt.durable
            && !receipt.applied
            && source_applied
            && ack.state.pending == 1
            && prefix(&ack.state.applied_version, writer.peer_id).checked_add(1)
                == Some(writer.counter)
            && base
                .iter()
                .all(|v| prefix(&ack.state.applied_version, v.peer_id) >= v.counter)
            && parts
                .iter()
                .map(|v| (v.bytes as usize).div_ceil(MAX_ITEM_FRAGMENT_CHUNK_BYTES))
                .sum::<usize>()
                <= chunks.saturating_sub(1)
        {
            early = copy_manifest_chunks(
                source,
                destination,
                &ack.state,
                &entry.batch_id,
                &parts,
                chunks,
                publish,
            )
            .await?;
        }
    }
    Ok(copied)
}

fn validate_pending(after: &str, page: &ItemPendingPage) -> Result<(), ConnectError> {
    if page.entries.len() > ROUND_PENDING as usize || (page.has_more && page.entries.is_empty()) {
        return Err(invalid("organization pending page is invalid"));
    }
    let mut previous = after;
    for entry in &page.entries {
        if entry.batch_id.as_str() <= previous || uuid::Uuid::parse_str(&entry.batch_id).is_err() {
            return Err(invalid("organization pending page did not advance"));
        }
        previous = &entry.batch_id;
    }
    if previous != page.through {
        return Err(invalid("organization pending cursor skips entries"));
    }
    Ok(())
}

async fn request_manifest(
    source: &SyncClient,
    destination: &SyncClient,
    target: &ItemSpaceState,
    batch_id: &str,
    publish: &watch::Sender<PeerStatus>,
) -> Result<bool, ConnectError> {
    let Some(manifest) = source
        .item_manifest(GetItemManifest {
            space: target.key.clone(),
            batch_id: batch_id.into(),
        })
        .await?
    else {
        return Ok(false);
    };
    manifest_context(&target.key, batch_id, &manifest)?;
    let ack = destination
        .item_receive_manifest(ReceiveItemManifest {
            space: target.key.clone(),
            manifest,
        })
        .await?;
    manifest_ack(target, batch_id, &ack)?;
    record_receipt(&ack.receipts[0], publish);
    Ok(!ack.receipts[0].duplicate)
}

fn verify_chunk(
    manifest: &ItemManifest,
    part: &ItemFragmentMeta,
    offset: u32,
    chunk: &ItemFragmentChunk,
) -> Result<(), ConnectError> {
    verify_part_chunk(&manifest.batch_id, part, offset, chunk)
}

fn verify_part_chunk(
    batch_id: &str,
    part: &ItemFragmentMeta,
    offset: u32,
    chunk: &ItemFragmentChunk,
) -> Result<(), ConnectError> {
    let remaining =
        part.bytes
            .checked_sub(offset)
            .ok_or_else(|| invalid("organization block offset exceeds its part"))? as usize;
    if chunk.batch_id != batch_id
        || chunk.doc_id != part.doc_id
        || chunk.offset != offset
        || chunk.total_bytes != part.bytes
        || chunk.hash != part.hash
        || remaining == 0
        || !(offset as usize).is_multiple_of(MAX_ITEM_FRAGMENT_CHUNK_BYTES)
        || chunk.bytes.len() != MAX_ITEM_FRAGMENT_CHUNK_BYTES.min(remaining)
    {
        return Err(invalid("organization fragment does not match its manifest"));
    }
    // Storage verifies the full BLAKE3 digest and native update format before
    // accepting a complete part; the core never assembles an 8 MiB fragment.
    Ok(())
}

// False disables early sending for the rest of this direction. The original
// sweep owns all remaining attempts and is always left at least one.
async fn copy_manifest_chunks(
    source: &SyncClient,
    destination: &SyncClient,
    target: &ItemSpaceState,
    batch_id: &str,
    parts: &[ItemFragmentMeta],
    chunks: &mut usize,
    publish: &watch::Sender<PeerStatus>,
) -> Result<bool, ConnectError> {
    let mut target = target.clone();
    for part in parts {
        for offset in (0..part.bytes).step_by(MAX_ITEM_FRAGMENT_CHUNK_BYTES) {
            *chunks -= 1;
            let Some(chunk) = source
                .item_fragment(GetItemFragment {
                    space: target.key.clone(),
                    batch_id: batch_id.into(),
                    doc_id: part.doc_id.clone(),
                    offset,
                })
                .await?
            else {
                return Ok(false);
            };
            verify_part_chunk(batch_id, part, offset, &chunk)?;
            let ack = destination
                .item_receive_fragment(ReceiveItemFragment {
                    space: target.key.clone(),
                    chunk: chunk.clone(),
                })
                .await?;
            fragment_ack(&target, &chunk, &ack)?;
            let operation = ack
                .operation
                .as_ref()
                .ok_or_else(|| invalid("organization manifest receipt is missing"))?;
            record_receipt(operation, publish);
            // An applied operation no longer occupies a pending slot.
            if ack.state.pending > u32::from(!operation.applied) {
                return Ok(false);
            }
            if operation.durable {
                return Ok(true);
            }
            target = ack.state;
        }
    }
    Ok(true)
}

async fn repair_pending(
    source: &SyncClient,
    destination: &SyncClient,
    target: &ItemSpaceState,
    cursor: &mut Cursor,
    publish: &watch::Sender<PeerStatus>,
    chunks: &mut usize,
) -> Result<bool, ConnectError> {
    let page = destination
        .item_pending(PendingItems {
            space: target.key.clone(),
            after: cursor.pending_after.clone(),
            limit: ROUND_PENDING,
        })
        .await?;
    validate_pending(&cursor.pending_after, &page)?;
    let mut dependencies = ROUND_DEPENDENCIES;
    let mut progress = false;
    let count = page.entries.len();
    let mut visited = 0;
    for pending in page.entries {
        // A partial or unavailable operation still yields its place to the next
        // key. Restarting the sweep eventually revisits every missing block.
        cursor.pending_after = pending.batch_id.clone();
        visited += 1;
        if pending.missing_manifest {
            progress |=
                request_manifest(source, destination, target, &pending.batch_id, publish).await?;
            continue;
        }
        for id in pending.missing_dependencies.iter().take(dependencies) {
            progress |= request_manifest(source, destination, target, id, publish).await?;
        }
        dependencies = dependencies.saturating_sub(pending.missing_dependencies.len());
        if pending.missing_fragments.is_empty() {
            continue;
        }
        let manifest = destination
            .item_manifest(GetItemManifest {
                space: target.key.clone(),
                batch_id: pending.batch_id.clone(),
            })
            .await?
            .ok_or_else(|| invalid("persisted organization manifest disappeared"))?;
        manifest_context(&target.key, &pending.batch_id, &manifest)?;
        for missing in pending.missing_fragments {
            let part = manifest
                .parts
                .iter()
                .find(|v| v.doc_id == missing.doc_id)
                .ok_or_else(|| invalid("missing block is not in the organization manifest"))?;
            for offset in missing.offsets {
                if *chunks == 0 {
                    break;
                }
                *chunks -= 1;
                let Some(chunk) = source
                    .item_fragment(GetItemFragment {
                        space: target.key.clone(),
                        batch_id: pending.batch_id.clone(),
                        doc_id: missing.doc_id.clone(),
                        offset,
                    })
                    .await?
                else {
                    continue;
                };
                verify_chunk(&manifest, part, offset, &chunk)?;
                let ack = destination
                    .item_receive_fragment(ReceiveItemFragment {
                        space: target.key.clone(),
                        chunk: chunk.clone(),
                    })
                    .await?;
                fragment_ack(target, &chunk, &ack)?;
                if let Some(operation) = &ack.operation {
                    record_receipt(operation, publish);
                }
                progress |= !ack.duplicate;
            }
        }
        if *chunks == 0 {
            break;
        }
    }
    if visited == count && !page.has_more {
        cursor.pending_after.clear();
    }
    Ok(progress)
}

async fn direction(
    source: &SyncClient,
    destination: &SyncClient,
    state: &ItemSpaceState,
    target: &ItemSpaceState,
    cursor: &mut Cursor,
    publish: &watch::Sender<PeerStatus>,
) -> Result<(bool, ItemSpaceState), ConnectError> {
    let mut chunks = ROUND_CHUNKS;
    let mut progress = copy_manifests(
        source,
        destination,
        state,
        target,
        cursor,
        publish,
        &mut chunks,
    )
    .await?;
    progress |= repair_pending(source, destination, target, cursor, publish, &mut chunks).await?;
    let current = destination
        .item_recover(RecoverItems {
            space: target.key.clone(),
            limit: MAX_ITEM_RECOVERY_OPERATIONS,
        })
        .await?;
    same_database(target, &current)?;
    Ok((
        progress || current.change_head != target.change_head,
        current,
    ))
}

async fn finish_round(
    local: &SyncClient,
    source: &SyncClient,
    key: &ItemSpaceKey,
    after_pull: &ItemSpaceState,
    (pull, push): (&Cursor, &Cursor),
    (mut progress, pull_paused): (bool, bool),
    publish: &watch::Sender<PeerStatus>,
) -> Result<(ItemSpaceState, ItemSpaceState, Duration, bool), ConnectError> {
    let right = source.item_state(key.clone()).await?;
    let (left, round_pull_paused) = match local {
        SyncClient::Local(access) if pull_paused => {
            (access.item_state_without_recovery(key.clone()).await?, true)
        }
        SyncClient::Local(access) => access.item_state_respecting_pull_pause(key.clone()).await?,
        _ => (local.item_state(key.clone()).await?, pull_paused),
    };
    validate_state(key, &left)?;
    validate_state(key, &right)?;
    // The final State can apply work after the pull checkpoint without adding
    // a manifest head. Keep that committed progress on the short-delay path.
    progress |= left.epoch == after_pull.epoch
        && left.peer_id == after_pull.peer_id
        && left.change_head > after_pull.change_head;
    // A third writer may commit after the last page. Newly observed
    // heads remain work, even when subsequent watch heartbeats equal them.
    let pull_behind = pull.through < right.head
        || pull
            .binding
            .as_ref()
            .is_none_or(|v| v.0 != right.epoch || v.2 != left.epoch);
    let push_behind = push.through < left.head
        || push
            .binding
            .as_ref()
            .is_none_or(|v| v.0 != left.epoch || v.2 != right.epoch);
    let behind = pull_behind || push_behind;
    publish.send_modify(|v| {
        v.phase = if behind {
            "Connecting"
        } else if left.pending != 0 || right.pending != 0 {
            "PendingDependencies"
        } else {
            "Ready"
        }
        .into();
        v.error.clear();
    });
    let delay = if (!round_pull_paused && pull_behind) || push_behind || progress {
        Duration::from_millis(10)
    } else {
        Duration::from_secs(2)
    };
    Ok((left, right, delay, round_pull_paused))
}

async fn next(
    stream: &mut BoxStream<'static, Result<ItemSpaceState, ConnectError>>,
) -> Result<ItemSpaceState, ConnectError> {
    stream
        .next()
        .await
        .ok_or_else(|| ConnectError::unavailable("item stream ended"))?
}

pub(super) async fn cycle(
    access: ItemAccess,
    record: &PairingRecord,
    publish: &watch::Sender<PeerStatus>,
    stop: &CancellationToken,
) -> Result<(), ConnectError> {
    let key = ItemSpaceKey {
        app_id: record.app_id.clone(),
        workspace_id: record.workspace_id.clone(),
    };
    let remote = crate::pairing::client(record)?;
    let result = cycle_client(
        access,
        &remote,
        &key,
        publish,
        stop,
        (&record.id, None, super::SyncPeerOrigin::StoredPairing),
        &mut Replay::default(),
    )
    .await;
    remote.close().await;
    result
}

/// Borrow a caller-verified connection without creating a separate lifetime.
pub(crate) async fn cycle_client(
    access: ItemAccess,
    remote: &Client,
    key: &ItemSpaceKey,
    publish: &watch::Sender<PeerStatus>,
    stop: &CancellationToken,
    peer: (
        &str,
        Option<&crate::proto::weft::peers::v1::PeerIdentity>,
        super::SyncPeerOrigin,
    ),
    replay: &mut Replay,
) -> Result<(), ConnectError> {
    let mut incoming = remote.item_watch(key.clone());
    let mut outgoing = access.item_watch(key.clone());
    let source = SyncClient::Remote(remote.clone());
    let local = SyncClient::Local(access.clone());
    let mut extensions = access.sync_extensions.clone();
    let mut participants: Vec<Box<dyn super::SyncRoundParticipant>> = Vec::new();
    let mut changed = access.changed.clone();
    let mut pull_paused = access.item_pull_pause.watch_paused(key);
    let (pull, push) = replay.connect(peer);
    let work = async {
        validate_state(
            key,
            &crate::timeout(Duration::from_secs(6), next(&mut incoming)).await??,
        )?;
        validate_state(
            key,
            &crate::timeout(Duration::from_secs(6), next(&mut outgoing)).await??,
        )?;
        loop {
            let right = source.item_state(key.clone()).await?;
            validate_state(key, &right)?;
            pull_paused.borrow_and_update();
            let (mut progress, left, mut pull_was_paused) =
                if let Some(pulling) = access.try_begin_pull(key) {
                    let local = SyncClient::Local(pulling);
                    let left = local.item_state(key.clone()).await?;
                    validate_state(key, &left)?;
                    let (pulled, left) =
                        direction(&source, &local, &right, &left, pull, publish).await?;
                    (pulled, left, false)
                } else {
                    let left = access.item_state_without_recovery(key.clone()).await?;
                    validate_state(key, &left)?;
                    (false, left, true)
                };
            validate_state(key, &left)?;
            let (pushed, _) = direction(&local, &source, &left, &right, push, publish).await?;
            progress |= pushed;
            {
                let registered = extensions.borrow_and_update();
                for extension in &registered[participants.len()..] {
                    participants.push(extension.start(
                        key,
                        peer.0,
                        peer.1.map(|id| id.node_id.as_str()),
                        peer.2,
                    ));
                }
            }
            for participant in &mut participants {
                progress |= participant.step(remote).await?;
            }
            changed.borrow_and_update();
            let (left, right, delay, round_pull_paused) = finish_round(
                &local,
                &source,
                key,
                &left,
                (&*pull, &*push),
                (progress, pull_was_paused),
                publish,
            )
            .await?;
            pull_was_paused |= round_pull_paused;
            if pull_was_paused && !*pull_paused.borrow_and_update() {
                continue;
            }
            let started = web_time::Instant::now();
            loop {
                tokio::select! { biased;
                    _ = stop.cancelled() => return Ok(()),
                    _ = access.stop.cancelled() => return Ok(()),
                    _ = crate::sleep(delay.saturating_sub(started.elapsed())) => break,
                    resumed = pull_paused.changed(), if pull_was_paused => {
                        if resumed.is_err() { return Ok(()); }
                        if !*pull_paused.borrow_and_update() { break; }
                    },
                    registered = extensions.changed() => {
                        if registered.is_err() { return Ok(()); }
                        break;
                    },
                    changed = changed.changed(), if !participants.is_empty() => {
                        if changed.is_err() { return Ok(()); }
                        break;
                    },
                    result = next(&mut incoming) => {
                        let state = result?;
                        validate_state(key, &state)?;
                        if !pull_was_paused && state != right { break; }
                    },
                    result = next(&mut outgoing) => {
                        let state = result?;
                        validate_state(key, &state)?;
                        if state != left { break; }
                    },
                }
            }
        }
    };
    let result = tokio::select! { biased;
        _ = stop.cancelled() => Ok(()),
        _ = access.stop.cancelled() => Ok(()),
        _ = remote.stop.cancelled() => Ok(()),
        result = work => result,
    };
    drop(incoming);
    drop(outgoing);
    result
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod round_contracts;

#[cfg(all(test, not(target_arch = "wasm32")))]
mod causal_contracts;

#[cfg(test)]
mod tests {
    use super::*;

    fn state() -> ItemSpaceState {
        ItemSpaceState {
            key: ItemSpaceKey {
                app_id: "platform".into(),
                workspace_id: "organization".into(),
            },
            epoch: uuid::Uuid::now_v7().to_string(),
            peer_id: 7,
            head: 1,
            change_head: 0,
            applied_version: vec![],
            pending: 1,
            item_count: 0,
            edge_count: 0,
        }
    }

    #[test]
    fn organization_state_preserves_both_writer_budgets_over_the_wire() {
        let mut value = state();
        value.applied_version = [0, 1u64 << 63]
            .into_iter()
            .flat_map(|base| {
                (0..1024).map(move |n| ItemPeerVersion {
                    peer_id: base + n,
                    counter: 1,
                })
            })
            .collect();
        value.head = 2048;
        value.change_head = 2048;
        value.pending = 0;
        assert!(validate_state(&value.key, &value).is_ok());
        let wire = crate::proto::weft::items::v1::SpaceState::try_from(value.clone()).unwrap();
        let json = serde_json::to_vec(&wire).unwrap();
        let decoded: crate::proto::weft::items::v1::SpaceState =
            serde_json::from_slice(&json).unwrap();
        assert_eq!(ItemSpaceState::try_from(decoded).unwrap(), value);
        value.applied_version[1024].peer_id = 1024;
        assert!(validate_state(&value.key, &value).is_err());
        let wire = crate::proto::weft::items::v1::SpaceState::try_from(value).unwrap();
        assert!(ItemSpaceState::try_from(wire).is_err());
    }

    #[test]
    fn acknowledgments_distinguish_manifest_block_durability_and_application() {
        let target = state();
        let batch_id = uuid::Uuid::now_v7().to_string();
        let receipt = ItemBatchReceipt {
            durable: false,
            applied: false,
            duplicate: false,
            batch_id: batch_id.clone(),
            sequence: 1,
        };
        let ack = ItemImportResult {
            state: target.clone(),
            receipts: vec![receipt.clone()],
        };
        assert!(manifest_ack(&target, &batch_id, &ack).is_ok());
        let mut wrong = ack.clone();
        wrong.receipts.clear();
        assert!(manifest_ack(&target, &batch_id, &wrong).is_err());
        let mut wrong = ack.clone();
        wrong.receipts[0].applied = true;
        assert!(manifest_ack(&target, &batch_id, &wrong).is_err());
        let mut wrong = ack.clone();
        wrong.receipts[0].sequence = 0;
        assert!(manifest_ack(&target, &batch_id, &wrong).is_err());
        let mut wrong = ack;
        wrong.state.epoch = uuid::Uuid::now_v7().to_string();
        assert!(manifest_ack(&target, &batch_id, &wrong).is_err());
        let chunk = ItemFragmentChunk {
            batch_id: batch_id.clone(),
            doc_id: uuid::Uuid::now_v7().to_string(),
            offset: 0,
            total_bytes: 1,
            hash: "a".repeat(64),
            bytes: vec![1],
        };
        let mut ack = ItemFragmentReceipt {
            state: target.clone(),
            batch_id,
            doc_id: chunk.doc_id.clone(),
            offset: 0,
            durable: true,
            duplicate: false,
            operation: Some(receipt),
        };
        assert!(fragment_ack(&target, &chunk, &ack).is_ok());
        ack.durable = false;
        assert!(fragment_ack(&target, &chunk, &ack).is_err());
        ack.durable = true;
        ack.offset = 256 * 1024;
        assert!(fragment_ack(&target, &chunk, &ack).is_err());
    }

    #[test]
    fn source_or_destination_replacement_replays_instead_of_skipping_history() {
        let source = state();
        let mut target = state();
        let mut cursor = Cursor::default();
        cursor.bind(&source, &target).unwrap();
        cursor.through = source.head;
        cursor.pending_after = uuid::Uuid::now_v7().to_string();
        target.epoch = uuid::Uuid::now_v7().to_string();
        target.head = 0;
        cursor.bind(&source, &target).unwrap();
        assert_eq!(cursor.through, 0);
        assert!(cursor.pending_after.is_empty());
        cursor.through = 1;
        let mut new_source = source.clone();
        new_source.epoch = uuid::Uuid::now_v7().to_string();
        new_source.head = 0;
        cursor.bind(&new_source, &target).unwrap();
        assert_eq!(cursor.through, 0);
        new_source.peer_id += 1;
        target.epoch = uuid::Uuid::now_v7().to_string();
        assert!(cursor.bind(&new_source, &target).is_err());
    }

    #[test]
    fn page_identity_continuity_and_chunk_metadata_are_checked() {
        let source = state();
        let batch_id = uuid::Uuid::now_v7().to_string();
        let part = ItemFragmentMeta {
            doc_id: uuid::Uuid::now_v7().to_string(),
            kind: ItemShardKind::Items,
            allocation_owner: source.peer_id,
            bytes: 1,
            hash: "a".repeat(64),
        };
        let manifest = ItemManifest {
            schema_version: ITEM_ORGANIZATION_SCHEMA_VERSION,
            space: source.key.clone(),
            batch_id: batch_id.clone(),
            writer: ItemPeerVersion {
                peer_id: source.peer_id,
                counter: 1,
            },
            base_version: vec![],
            dependencies: vec![],
            parts: vec![part.clone()],
            command_id: "one".into(),
            command_digest: vec![0; 32],
            command_outcome: vec![],
            created_items: Default::default(),
            created_edges: Default::default(),
        };
        let mut page = ItemRawPage {
            state: source.clone(),
            through: 1,
            has_more: false,
            entries: vec![ItemBatch {
                sequence: 1,
                batch_id: batch_id.clone(),
                manifest: manifest.clone(),
            }],
        };
        validate_page(&source, 0, &page).unwrap();
        page.entries[0].sequence = 2;
        assert!(validate_page(&source, 0, &page).is_err());
        page.entries[0].sequence = 1;
        page.state.peer_id += 1;
        assert!(validate_page(&source, 0, &page).is_err());
        let mut chunk = ItemFragmentChunk {
            batch_id,
            doc_id: part.doc_id.clone(),
            offset: 0,
            total_bytes: 1,
            hash: part.hash.clone(),
            bytes: vec![1],
        };
        verify_chunk(&manifest, &part, 0, &chunk).unwrap();
        chunk.hash = "b".repeat(64);
        assert!(verify_chunk(&manifest, &part, 0, &chunk).is_err());
        chunk.hash = part.hash;
        chunk.total_bytes = 2;
        assert!(verify_chunk(&manifest, &manifest.parts[0], 0, &chunk).is_err());
    }
}
