//! Coalesced header discovery and bounded fair raw transfer, one loop per pairing.
use crate::{ConnectError, client::Client, items::*, proto::weft::items::v1::PeerStatus};
use std::{
    collections::{BTreeSet, VecDeque},
    sync::Arc,
    time::Duration,
};
use tokio::sync::watch;
use uniffi_core::async_runtime::CancellationToken;
use weft_storage::pairings::PairingRecord;

pub(crate) mod observation;
use observation::BodySyncQueues;

const MAX_DIRTY: usize = 256;
const POLL: Duration = Duration::from_secs(2);
#[derive(Clone, Default)]
struct Progress {
    pull: Option<(u64, u64)>,
    push: Option<(u64, u64)>,
}
impl Progress {
    fn through(&self, state: &ItemBodyState, pull: bool) -> u64 {
        (if pull { self.pull } else { self.push })
            .filter(|(peer, _)| Some(*peer) == state.peer_id)
            .map_or(0, |(_, n)| n)
    }
    fn caught_up(&self, local: &ItemBodyState, remote: &ItemBodyState) -> bool {
        self.through(local, false) == local.head && self.through(remote, true) == remote.head
    }
}
struct Dirty {
    local: ItemBodyState,
    remote: Option<ItemBodyState>,
    progress: Progress,
}
struct Scheduler {
    queues: Arc<BodySyncQueues>,
    dirty: VecDeque<Dirty>,
    // Eviction only costs replay: raw receipt deduplication is durable.
    completed: VecDeque<(ItemBodyState, Progress)>,
    local_after: Option<ItemBodyChangeCursor>,
    remote_after: Option<ItemBodyChangeCursor>,
    seeded: BTreeSet<ItemBodyKey>,
}
impl Scheduler {
    fn new(queues: Arc<BodySyncQueues>) -> Option<Self> {
        if !queues.register() {
            return None;
        }
        Some(Self {
            queues,
            dirty: VecDeque::new(),
            completed: VecDeque::new(),
            local_after: None,
            remote_after: None,
            seeded: BTreeSet::new(),
        })
    }
    // Real queue mutations and all Owner totals share this short, synchronous lock.
    fn transition<T>(&mut self, change: impl FnOnce(&mut Self, &mut observation::State) -> T) -> T {
        let queues = self.queues.clone();
        let mut state = queues.lock();
        let before = (self.dirty.len(), self.completed.len());
        let result = change(self, &mut state);
        let resident = &mut state.snapshot.resident;
        resident.dirty = resident.dirty - before.0 + self.dirty.len();
        resident.completed = resident.completed - before.1 + self.completed.len();
        state.changed();
        result
    }
    fn room(&self) -> u32 {
        (MAX_DIRTY - self.dirty.len()).min(MAX_ITEM_BODY_HEADS as usize) as u32
    }
    fn admit(&mut self, local: ItemBodyState, remote: Option<ItemBodyState>) {
        self.transition(|scheduler, _| {
            let existing = scheduler
                .dirty
                .iter()
                .position(|d| d.local.key == local.key);
            if !local.selected {
                // A remote head can be observed and skipped while deselected. Do not
                // reuse that old baseline when this body is selected again.
                scheduler
                    .completed
                    .retain(|(state, _)| state.key != local.key);
                if let Some(i) = existing {
                    scheduler.dirty.remove(i);
                }
                return;
            }
            if let Some(i) = existing {
                let entry = &mut scheduler.dirty[i];
                entry.local = local;
                if remote.is_some() {
                    entry.remote = remote;
                }
                return;
            }
            assert!(scheduler.dirty.len() < MAX_DIRTY);
            let cached = scheduler
                .completed
                .iter()
                .position(|(state, _)| state.key == local.key)
                .and_then(|i| scheduler.completed.remove(i));
            let (remote, progress) = match cached {
                Some((state, progress)) => (remote.or(Some(state)), progress),
                None => (remote, Progress::default()),
            };
            scheduler.dirty.push_back(Dirty {
                local,
                remote,
                progress,
            });
        });
    }
    fn reset(&mut self) {
        self.transition(|scheduler, _| {
            scheduler.completed.clear();
            for entry in &mut scheduler.dirty {
                entry.progress = Progress::default();
                entry.remote = None;
            }
        });
    }
    fn take(&mut self, active: &BTreeSet<ItemBodyKey>, foreground: bool) -> Option<TakenEntry> {
        self.transition(|scheduler, state| {
            let index = scheduler
                .dirty
                .iter()
                .position(|d| active.contains(&d.local.key) == foreground)
                .unwrap_or(0);
            scheduler.dirty.remove(index).map(|entry| {
                state.snapshot.resident.owned_active += 1;
                TakenEntry {
                    entry: Some(entry),
                    queues: scheduler.queues.clone(),
                }
            })
        })
    }
    fn finish(&mut self, mut taken: TakenEntry, active: &BTreeSet<ItemBodyKey>) {
        assert!(Arc::ptr_eq(&self.queues, &taken.queues));
        self.transition(|scheduler, state| {
            // Taking the payload disarms Drop while the ownership transfer is locked.
            let entry = taken.entry.take().expect("taken entry");
            state.snapshot.resident.owned_active -= 1;
            if !entry.local.selected {
                return;
            }
            if entry
                .remote
                .as_ref()
                .is_some_and(|remote| entry.progress.caught_up(&entry.local, remote))
            {
                scheduler
                    .completed
                    .retain(|(state, _)| state.key != entry.local.key);
                if scheduler.completed.len() == MAX_DIRTY {
                    let index = scheduler
                        .completed
                        .iter()
                        .position(|(state, _)| !active.contains(&state.key))
                        .unwrap_or(0);
                    scheduler.completed.remove(index);
                }
                scheduler
                    .completed
                    .push_back((entry.remote.unwrap(), entry.progress));
            } else {
                scheduler.dirty.push_back(entry);
            }
        });
    }
    async fn discover(
        &mut self,
        access: &ItemAccess,
        remote: &Client,
        space: &ItemSpaceKey,
        pull: bool,
    ) -> Result<bool, ConnectError> {
        let limit = self.room();
        if limit == 0 {
            return Ok(true);
        }
        let after = if pull {
            &self.remote_after
        } else {
            &self.local_after
        };
        let request = PageItemBodyChanges {
            space: space.clone(),
            after: after.clone(),
            limit,
        };
        let page = if pull {
            remote.item_body_changes(request).await?
        } else {
            access.item_body_changes(request).await?
        };
        validate_changes(space, after.as_ref(), limit, &page)?;
        if page.reset {
            self.reset();
            // A replaced empty source still needs all selected local bodies pushed.
            if pull {
                self.local_after = None;
            } else {
                self.remote_after = None;
            }
            self.seeded.clear();
        }
        let local = if pull {
            access
                .item_body_states(ReadItemBodyStates {
                    space: space.clone(),
                    item_ids: page.entries.iter().map(|s| s.key.item_id.clone()).collect(),
                })
                .await?
                .entries
        } else {
            page.entries.clone()
        };
        for (local, observed) in local.into_iter().zip(page.entries) {
            self.admit(local, pull.then_some(observed));
        }
        // Advance only after every selected head has a resident dirty entry.
        if pull {
            self.remote_after = Some(page.through);
        } else {
            self.local_after = Some(page.through);
        }
        Ok(page.has_more)
    }
    async fn foreground(
        &mut self,
        access: &ItemAccess,
        space: &ItemSpaceKey,
        active: &BTreeSet<ItemBodyKey>,
    ) -> Result<(), ConnectError> {
        self.seeded.retain(|key| active.contains(key));
        let keys: Vec<_> = active
            .difference(&self.seeded)
            .take(self.room() as usize)
            .cloned()
            .collect();
        if keys.is_empty() {
            return Ok(());
        }
        let states = access
            .item_body_states(ReadItemBodyStates {
                space: space.clone(),
                item_ids: keys.iter().map(|k| k.item_id.clone()).collect(),
            })
            .await?;
        for state in states.entries {
            self.admit(state, None);
        }
        self.seeded.extend(keys);
        Ok(())
    }
    async fn resolve(&mut self, remote: &Client, space: &ItemSpaceKey) -> Result<(), ConnectError> {
        let keys: Vec<_> = self
            .dirty
            .iter()
            .filter(|d| d.remote.is_none())
            .take(MAX_ITEM_BODY_HEADS as usize)
            .map(|d| d.local.key.clone())
            .collect();
        if keys.is_empty() {
            return Ok(());
        }
        let result = remote
            .item_body_states(ReadItemBodyStates {
                space: space.clone(),
                item_ids: keys.iter().map(|k| k.item_id.clone()).collect(),
            })
            .await?;
        if result.entries.len() != keys.len() {
            return Err(ConnectError::data_loss("body heads cardinality mismatch"));
        }
        for (key, state) in keys.iter().zip(result.entries) {
            validate_state(key, &state)?;
            self.dirty
                .iter_mut()
                .find(|d| &d.local.key == key)
                .unwrap()
                .remote = Some(state);
        }
        Ok(())
    }
}

impl Drop for Scheduler {
    fn drop(&mut self) {
        self.transition(|scheduler, state| {
            scheduler.dirty.clear();
            scheduler.completed.clear();
            state.schedulers -= 1;
        });
    }
}

// The payload and its active lease are one owned value, including inside a join
// result. None means finish already transferred/released it under the same lock.
struct TakenEntry {
    entry: Option<Dirty>,
    queues: Arc<BodySyncQueues>,
}
impl Drop for TakenEntry {
    fn drop(&mut self) {
        if self.entry.is_some() {
            let mut state = self.queues.lock();
            drop(self.entry.take());
            state.snapshot.resident.owned_active -= 1;
            state.changed();
        }
    }
}

pub(crate) async fn cycle(
    access: ItemAccess,
    record: &PairingRecord,
    publish: &watch::Sender<PeerStatus>,
    stop: &CancellationToken,
) -> Result<(), ConnectError> {
    let remote = crate::pairing::client(record)?;
    let space = ItemSpaceKey {
        app_id: record.app_id.clone(),
        workspace_id: record.workspace_id.clone(),
    };
    let result = cycle_client(access, &remote, &space, publish, stop).await;
    // Client close drains admitted RPCs. Owner's actor finishes any started SQL
    // transaction even when the response future was cancelled.
    remote.close().await;
    result
}

/// Borrow a caller-verified connection; cancellation drops the entire scheduler.
pub(crate) async fn cycle_client(
    access: ItemAccess,
    remote: &Client,
    space: &ItemSpaceKey,
    publish: &watch::Sender<PeerStatus>,
    stop: &CancellationToken,
) -> Result<(), ConnectError> {
    let work = run(&access, remote, space, publish);
    tokio::select! { biased;
        _ = stop.cancelled() => Ok(()),
        _ = access.stop.cancelled() => Ok(()),
        _ = remote.stop.cancelled() => Ok(()),
        result = work => result,
    }
}

async fn run(
    access: &ItemAccess,
    remote: &Client,
    space: &ItemSpaceKey,
    publish: &watch::Sender<PeerStatus>,
) -> Result<(), ConnectError> {
    let Some(mut scheduler) = Scheduler::new(access.body_sync_queues.clone()) else {
        return Ok(());
    };
    let mut changes = access.changed.clone();
    let mut auto_select = access.auto_select_bodies.clone();
    let mut reconciled: Option<(String, u64, BodySelectionPolicy)> = None;
    let mut local_more = true;
    let mut remote_more = true;
    let mut remote_first = false;
    let mut polled = web_time::Instant::now();
    loop {
        let wake = changes.has_changed().unwrap_or(false);
        changes.borrow_and_update();
        let policy = auto_select.borrow_and_update().clone();
        if let Some(policy) = policy {
            let (graph_epoch, graph_change_head) =
                access.item_space_watermark(space.clone()).await?;
            let stamp = (graph_epoch, graph_change_head, policy.clone());
            if reconciled.as_ref() != Some(&stamp) {
                let report = access
                    .select_missing_item_bodies(space.clone(), policy)
                    .await?;
                reconciled = Some(stamp);
                if report.selected_count > 0 || report.unselected_deleted_count > 0 {
                    local_more = true;
                }
            }
        } else {
            reconciled = None;
        }
        let active = access.activities.keys(space).into_iter().collect();
        scheduler.foreground(access, space, &active).await?;
        local_more |= wake || scheduler.local_after.is_none();
        remote_more |= polled.elapsed() >= POLL || scheduler.remote_after.is_none();
        // Alternate admission so continuous local writes cannot starve remote
        // discovery. A full queue leaves the durable cursor in place.
        for pull in [remote_first, !remote_first] {
            if pull && remote_more {
                remote_more = scheduler.discover(access, remote, space, true).await?;
                polled = web_time::Instant::now();
            } else if !pull && local_more {
                local_more = scheduler.discover(access, remote, space, false).await?;
            }
        }
        remote_first = !remote_first;
        scheduler.resolve(remote, space).await?;
        // Resolve another bounded chunk before admission if 256 heads arrived.
        // No payload is retained; only the two chosen bodies can transfer pages.
        if scheduler.dirty.iter().any(|d| d.remote.is_none()) {
            scheduler.resolve(remote, space).await?;
        }
        let first = scheduler.take(&active, true);
        let second = scheduler.take(&active, false);
        let step = async |entry| -> Result<Option<TakenEntry>, ConnectError> {
            match entry {
                Some(entry) => Ok(Some(
                    crate::diagnostics::observe(
                        crate::diagnostics::Operation::ItemBodySync,
                        exchange_page(access, remote, entry, publish),
                    )
                    .await?,
                )),
                None => Ok(None),
            }
        };
        let (left, right) = futures::join!(step(first), step(second));
        for result in [left, right] {
            if let Some(entry) = result? {
                scheduler.finish(entry, &active);
            }
        }
        publish.send_modify(|state| {
            state.error.clear();
        });
        if scheduler.dirty.is_empty() && !local_more && !remote_more {
            let pending = access.item_body_sync_pending(space.clone()).await?;
            publish.send_modify(|state| {
                state.phase = if pending {
                    "PendingDependencies"
                } else {
                    "Ready"
                }
                .into()
            });
            tokio::select! {
                _ = crate::sleep(POLL.saturating_sub(polled.elapsed())) => { remote_more = true; local_more = true; },
                changed = changes.changed() => { if changed.is_err() { return Ok(()); } local_more = true; },
                changed = auto_select.changed() => { if changed.is_err() { return Ok(()); } local_more = true; },
            }
        } else {
            publish.send_modify(|state| state.phase = "Connecting".into());
            // Yield between bounded rounds, including a permanently hot body.
            crate::sleep(Duration::from_millis(1)).await;
        }
    }
}

async fn exchange_page(
    access: &ItemAccess,
    remote: &Client,
    mut taken: TakenEntry,
    publish: &watch::Sender<PeerStatus>,
) -> Result<TakenEntry, ConnectError> {
    let entry = taken.entry.as_mut().expect("taken entry");
    entry.local = access.item_body_state(entry.local.key.clone()).await?;
    if !entry.local.selected {
        return Ok(taken);
    }
    let mut target = entry
        .remote
        .take()
        .ok_or_else(|| ConnectError::data_loss("missing remote header"))?;
    copy_page(
        access,
        remote,
        &mut target,
        &mut entry.local,
        true,
        &mut entry.progress,
        publish,
    )
    .await?;
    entry.local = access.item_body_state(entry.local.key.clone()).await?;
    if !entry.local.selected {
        entry.remote = Some(target);
        return Ok(taken);
    }
    copy_page(
        access,
        remote,
        &mut entry.local,
        &mut target,
        false,
        &mut entry.progress,
        publish,
    )
    .await?;
    entry.remote = Some(target);
    Ok(taken)
}

async fn copy_page(
    access: &ItemAccess,
    remote: &Client,
    source: &mut ItemBodyState,
    destination: &mut ItemBodyState,
    pull: bool,
    progress: &mut Progress,
    publish: &watch::Sender<PeerStatus>,
) -> Result<(), ConnectError> {
    // Borrow the headers so the taken entry keeps ownership across every await.
    let Some(peer) = source.peer_id else {
        return Ok(());
    };
    let after = progress.through(source, pull);
    if after > source.head {
        return Err(ConnectError::data_loss("body journal moved backwards"));
    }
    if after < source.head {
        let request = PageItemBody {
            key: source.key.clone(),
            after,
            limit: MAX_ITEM_IMPORT_BATCHES as u32,
        };
        let page = if pull {
            remote.item_body_page(request).await?
        } else {
            access.item_body_page(request).await?
        };
        validate_page(source, after, &page)?;
        let request = ImportItemBody {
            key: source.key.clone(),
            entries: page
                .entries
                .iter()
                .map(|entry| ItemBodyImport {
                    key: entry.key.clone(),
                    schema_version: entry.schema_version,
                    batch_id: entry.batch_id.clone(),
                    bytes: entry.bytes.clone(),
                })
                .collect(),
        };
        let response = if pull {
            access.item_body_import_many(request).await?
        } else {
            remote.item_body_import_many(request).await?
        };
        verify_receipts(destination, &page.entries, &response)?;
        *source = page.state;
        *destination = response.state;
        let cursor = Some((peer, page.through));
        if pull {
            progress.pull = cursor;
        } else {
            progress.push = cursor;
        }
        publish.send_modify(|status| {
            status.durable_batches = status
                .durable_batches
                .saturating_add(response.receipts.len() as u64)
        });
    }
    Ok(())
}

fn validate_changes(
    space: &ItemSpaceKey,
    after: Option<&ItemBodyChangeCursor>,
    limit: u32,
    page: &ItemBodyChanges,
) -> Result<(), ConnectError> {
    if page.entries.len() > limit as usize
        || (page.has_more && page.entries.is_empty())
        || (!page.reset
            && after.is_some_and(|a| {
                a.epoch != page.through.epoch || page.through.position < a.position
            }))
        || (!page.entries.is_empty() && !page.reset && after == Some(&page.through))
    {
        return Err(ConnectError::data_loss(
            "body change cursor did not advance",
        ));
    }
    let mut keys = BTreeSet::new();
    for state in &page.entries {
        validate_state(&state.key, state)?;
        if state.key.space != *space || !keys.insert(&state.key) {
            return Err(ConnectError::data_loss("body change scope mismatch"));
        }
    }
    Ok(())
}

fn validate_state(key: &ItemBodyKey, state: &ItemBodyState) -> Result<(), ConnectError> {
    if &state.key != key
        || state.pending as u64 > state.head
        || state.applied_version.len() > MAX_ITEM_BODY_PEERS
        || (state.availability == ItemBodyAvailability::NotLoaded) != state.peer_id.is_none()
        || (state.peer_id.is_none()
            && (state.head != 0 || !state.applied_version.is_empty() || state.selected))
    {
        return Err(ConnectError::data_loss("body state context mismatch"));
    }
    Ok(())
}

fn validate_page(
    state: &ItemBodyState,
    after: u64,
    page: &ItemBodyRawPage,
) -> Result<(), ConnectError> {
    validate_state(&state.key, &page.state)?;
    if page.state.peer_id != state.peer_id
        || page.state.head < state.head
        || page.through <= after
        || page.through > page.state.head
        || page.entries.is_empty()
        || page.entries.len() > MAX_ITEM_IMPORT_BATCHES
    {
        return Err(ConnectError::data_loss("invalid body journal page"));
    }
    let mut through = after;
    let mut batch_ids = std::collections::BTreeSet::new();
    for entry in &page.entries {
        if entry.key != state.key
            || entry.schema_version != ITEM_BODY_SCHEMA_VERSION
            || entry.batch_id.is_empty()
            || !batch_ids.insert(&entry.batch_id)
            || Some(entry.sequence) != through.checked_add(1)
            || entry.bytes.len() > MAX_ITEM_BODY_BATCH_BYTES
        {
            return Err(ConnectError::data_loss(
                "body batch context or sequence mismatch",
            ));
        }
        through = entry.sequence;
    }
    if through != page.through
        || page.entries.iter().map(|v| v.bytes.len()).sum::<usize>() > MAX_ITEM_BODY_PAGE_BYTES
    {
        return Err(ConnectError::data_loss(
            "body journal cursor or size mismatch",
        ));
    }
    Ok(())
}

fn verify_receipts(
    destination: &ItemBodyState,
    entries: &[ItemBodyBatch],
    response: &ItemBodyImportResult,
) -> Result<(), ConnectError> {
    validate_state(&destination.key, &response.state)?;
    if response.state.peer_id.is_none()
        || (destination.peer_id.is_some() && response.state.peer_id != destination.peer_id)
        || response.state.head < destination.head
        || response.receipts.len() != entries.len()
        || response.receipts.iter().zip(entries).any(|(ack, entry)| {
            !ack.durable
                || ack.batch_id != entry.batch_id
                || ack.sequence == 0
                || ack.sequence > response.state.head
        })
    {
        return Err(ConnectError::data_loss(
            "body durable acknowledgment mismatch",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn state() -> ItemBodyState {
        ItemBodyState {
            key: ItemBodyKey {
                space: ItemSpaceKey {
                    app_id: "platform".into(),
                    workspace_id: "body-sync".into(),
                },
                item_id: "0@1".into(),
            },
            peer_id: Some(7),
            head: 2,
            applied_version: vec![],
            pending: 2,
            availability: ItemBodyAvailability::AwaitingInitialization,
            selected: true,
        }
    }

    fn page() -> ItemBodyRawPage {
        let state = state();
        ItemBodyRawPage {
            entries: (1..=2)
                .map(|sequence| ItemBodyBatch {
                    key: state.key.clone(),
                    schema_version: ITEM_BODY_SCHEMA_VERSION,
                    batch_id: format!("batch-{sequence}"),
                    bytes: vec![1],
                    sequence,
                })
                .collect(),
            state,
            through: 2,
        }
    }

    #[test]
    fn body_page_requires_bound_context_replica_and_contiguous_progress() {
        let page = page();
        assert!(validate_page(&page.state, 0, &page).is_ok());
        let invalid: Vec<fn(&mut ItemBodyRawPage)> = vec![
            |page| page.state.key.space.workspace_id = "other".into(),
            |page| page.state.peer_id = Some(8),
            |page| page.state.head = 1,
            |page| page.through = 0,
            |page| page.through = 3,
            |page| page.entries.clear(),
            |page| page.entries[0].key.item_id = "other".into(),
            |page| page.entries[0].schema_version = ITEM_BODY_SCHEMA_VERSION + 1,
            |page| page.entries[0].sequence = 2,
            |page| page.entries[1].sequence = 3,
            |page| page.entries[1].batch_id = page.entries[0].batch_id.clone(),
            |page| page.entries[0].bytes = vec![0; MAX_ITEM_BODY_BATCH_BYTES + 1],
        ];
        for change in invalid {
            let mut malformed = page.clone();
            change(&mut malformed);
            assert_eq!(
                validate_page(&page.state, 0, &malformed).unwrap_err().code,
                crate::ErrorCode::DataLoss
            );
        }
    }

    #[test]
    fn durable_pending_ack_is_valid_but_wrong_identity_or_receipt_never_advances() {
        let page = page();
        let destination = ItemBodyState {
            peer_id: Some(9),
            ..page.state.clone()
        };
        let response = ItemBodyImportResult {
            state: destination.clone(),
            receipts: page
                .entries
                .iter()
                .map(|batch| ItemBatchReceipt {
                    durable: true,
                    applied: false,
                    duplicate: false,
                    batch_id: batch.batch_id.clone(),
                    sequence: batch.sequence,
                })
                .collect(),
        };
        assert!(verify_receipts(&destination, &page.entries, &response).is_ok());
        let invalid: Vec<fn(&mut ItemBodyImportResult)> = vec![
            |ack| ack.state.key.item_id = "other".into(),
            |ack| ack.state.peer_id = Some(10),
            |ack| {
                ack.receipts.pop();
            },
            |ack| ack.receipts[0].durable = false,
            |ack| ack.receipts[0].batch_id = "wrong".into(),
            |ack| ack.receipts[0].sequence = 0,
            |ack| ack.receipts[0].sequence = 3,
        ];
        for change in invalid {
            let mut malformed = response.clone();
            change(&mut malformed);
            assert_eq!(
                verify_receipts(&destination, &page.entries, &malformed)
                    .unwrap_err()
                    .code,
                crate::ErrorCode::DataLoss
            );
        }
    }

    #[test]
    fn body_replay_progress_is_bounded_and_scoped_by_key_direction_and_replica() {
        let state = state();
        let progress = Progress {
            pull: Some((7, 2)),
            push: None,
        };
        assert_eq!(progress.through(&state, true), 2);
        assert_eq!(progress.through(&state, false), 0);
        assert_eq!(
            progress.through(
                &ItemBodyState {
                    peer_id: Some(8),
                    ..state.clone()
                },
                true
            ),
            0
        );
        let mut scheduler = Scheduler::new(Arc::default()).unwrap();
        for n in 0..=MAX_DIRTY {
            let local = ItemBodyState {
                key: ItemBodyKey {
                    item_id: format!("{n}@1"),
                    ..state.key.clone()
                },
                ..state.clone()
            };
            scheduler.admit(local.clone(), Some(local));
            let mut taken = scheduler.take(&BTreeSet::new(), false).unwrap();
            taken.entry.as_mut().unwrap().progress = Progress {
                pull: Some((7, 2)),
                push: Some((7, 2)),
            };
            scheduler.finish(taken, &BTreeSet::new());
        }
        assert_eq!(scheduler.completed.len(), MAX_DIRTY);
        assert!(
            !scheduler
                .completed
                .iter()
                .any(|(state, _)| state.key.item_id == "0@1")
        );
        scheduler.admit(state.clone(), None);
        assert_eq!(scheduler.dirty[0].progress.through(&state, true), 0);
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod http_tests;

#[cfg(test)]
mod observation_tests;
