//! A single bounded selected-body sweep per pairing; no remote catalog or per-body task.
use crate::{ConnectError, client::Client, items::*, proto::weft::items::v1::PeerStatus};
use std::{collections::VecDeque, time::Duration};
use tokio::sync::watch;
use uniffi_core::async_runtime::CancellationToken;
use weft_storage::pairings::PairingRecord;

// Cursors are only a bounded replay optimization. Eviction/reconnect replays raw
// batches and relies on durable batch receipts; it cannot lose an update.
const MAX_CURSORS: usize = 256;
struct Cursor {
    key: ItemBodyKey,
    pull: bool,
    peer: u64,
    through: u64,
}
#[derive(Default)]
struct Cursors(VecDeque<Cursor>);
impl Cursors {
    fn get(&self, key: &ItemBodyKey, pull: bool, peer: u64) -> u64 {
        self.0
            .iter()
            .find(|v| &v.key == key && v.pull == pull && v.peer == peer)
            .map_or(0, |v| v.through)
    }
    fn put(&mut self, key: &ItemBodyKey, pull: bool, peer: u64, through: u64) {
        if let Some(index) = self
            .0
            .iter()
            .position(|v| &v.key == key && v.pull == pull && v.peer == peer)
        {
            self.0.remove(index);
        }
        if self.0.len() == MAX_CURSORS {
            self.0.pop_front();
        }
        self.0.push_back(Cursor {
            key: key.clone(),
            pull,
            peer,
            through,
        });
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
    let mut changes = access.changed.clone();
    let work = async {
        let mut cursors = Cursors::default();
        loop {
            let pending = crate::diagnostics::observe(
                crate::diagnostics::Operation::ItemBodySync,
                sweep(&access, &remote, &space, &mut cursors, publish),
            )
            .await?;
            publish.send_modify(|state| {
                state.phase = if pending {
                    "PendingDependencies"
                } else {
                    "Ready"
                }
                .into();
                state.error.clear();
            });
            // Ignore writes caused by this sweep, including duplicate imports after
            // cursor eviction. A periodic bounded sweep also finds remote-only edits.
            changes.borrow_and_update();
            tokio::select! { biased;
                _ = stop.cancelled() => return Ok(()),
                _ = access.stop.cancelled() => return Ok(()),
                _ = crate::sleep(Duration::from_secs(2)) => {},
                changed = changes.changed() => {
                    if changed.is_err() { return Ok(()); }
                    crate::sleep(Duration::from_millis(50)).await;
                },
            }
        }
    };
    let result = tokio::select! { biased;
        _ = stop.cancelled() => Ok(()),
        _ = access.stop.cancelled() => Ok(()),
        result = work => result,
    };
    remote.close().await;
    result
}

async fn sweep(
    access: &ItemAccess,
    remote: &Client,
    space: &ItemSpaceKey,
    cursors: &mut Cursors,
    publish: &watch::Sender<PeerStatus>,
) -> Result<bool, ConnectError> {
    let mut after = String::new();
    let mut pending = false;
    loop {
        let page = access
            .item_body_selected(ListItemBodies {
                space: space.clone(),
                after: after.clone(),
                limit: MAX_ITEM_PAGE,
            })
            .await?;
        if page.entries.len() > MAX_ITEM_PAGE as usize
            || (page.has_more && (page.entries.is_empty() || page.through == after))
        {
            return Err(ConnectError::data_loss(
                "selected body page did not advance",
            ));
        }
        for state in page.entries {
            if state.key.space != *space || !state.selected {
                return Err(ConnectError::data_loss("selected body scope mismatch"));
            }
            let key = state.key;
            let local = access.item_body_state(key.clone()).await?;
            if !local.selected {
                continue;
            }
            let remote_state = remote.item_body_get(key.clone()).await?.state;
            validate_state(&key, &remote_state)?;
            copy_updates(access, remote, &remote_state, local, true, cursors, publish).await?;
            let local = access.item_body_state(key.clone()).await?;
            if !local.selected {
                continue;
            }
            let remote_state = copy_updates(
                access,
                remote,
                &local,
                remote_state,
                false,
                cursors,
                publish,
            )
            .await?;
            pending |= local.pending != 0
                || remote_state.pending != 0
                || local.availability != ItemBodyAvailability::Ready
                || remote_state.availability != ItemBodyAvailability::Ready;
        }
        if !page.has_more {
            return Ok(pending);
        }
        after = page.through;
    }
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

async fn copy_updates(
    access: &ItemAccess,
    remote: &Client,
    state: &ItemBodyState,
    mut destination: ItemBodyState,
    pull: bool,
    cursors: &mut Cursors,
    publish: &watch::Sender<PeerStatus>,
) -> Result<ItemBodyState, ConnectError> {
    let Some(peer) = state.peer_id else {
        return Ok(destination);
    };
    let mut after = cursors.get(&state.key, pull, peer);
    if after > state.head {
        return Err(ConnectError::data_loss("body journal moved backwards"));
    }
    while after < state.head {
        // Selection may change between pages. Already-started imports finish their
        // transaction; no next page is admitted after observing deselection.
        if !access.item_body_state(state.key.clone()).await?.selected {
            return Ok(destination);
        }
        let request = PageItemBody {
            key: state.key.clone(),
            after,
            limit: MAX_ITEM_IMPORT_BATCHES as u32,
        };
        let page = if pull {
            remote.item_body_page(request).await?
        } else {
            access.item_body_page(request).await?
        };
        validate_page(state, after, &page)?;
        let request = ImportItemBody {
            key: state.key.clone(),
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
        verify_receipts(&destination, &page.entries, &response)?;
        destination = response.state;
        after = page.through;
        cursors.put(&state.key, pull, peer, after);
        publish.send_modify(|status| {
            status.durable_batches = status
                .durable_batches
                .saturating_add(response.receipts.len() as u64)
        });
    }
    Ok(destination)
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
            |page| page.entries[0].schema_version = 2,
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
    fn body_replay_cursors_are_bounded_and_scoped_by_key_direction_and_replica() {
        let key = state().key;
        let mut cursors = Cursors::default();
        cursors.put(&key, true, 7, 4);
        assert_eq!(cursors.get(&key, true, 7), 4);
        assert_eq!(cursors.get(&key, false, 7), 0);
        assert_eq!(cursors.get(&key, true, 8), 0);
        let mut other = key.clone();
        other.space.app_id = "other".into();
        assert_eq!(cursors.get(&other, true, 7), 0);
        for n in 0..MAX_CURSORS {
            other.item_id = n.to_string();
            cursors.put(&other, true, 7, 1);
        }
        assert_eq!(cursors.0.len(), MAX_CURSORS);
        assert_eq!(cursors.get(&key, true, 7), 0);
    }
}
