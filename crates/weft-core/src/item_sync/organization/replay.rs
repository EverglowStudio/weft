//! A verified route owns one slot per pairing, with independent pull and push
//! checkpoints. No client, pull permit or pending sweep survives a reconnect.
use super::*;
use crate::{item_sync::SyncPeerOrigin, proto::weft::peers::v1::PeerIdentity};

#[derive(Default)]
pub(crate) struct Replay {
    peer: Option<(String, PeerIdentity, SyncPeerOrigin)>,
    pull: Cursor,
    push: Cursor,
}

impl Replay {
    pub(super) fn connect(
        &mut self,
        (pairing, identity, origin): (&str, Option<&PeerIdentity>, SyncPeerOrigin),
    ) -> (&mut Cursor, &mut Cursor) {
        let peer = identity.map(|identity| (pairing.to_owned(), identity.clone(), origin));
        let reuse = peer.is_some() && self.peer == peer;
        self.peer = peer;
        for cursor in [&mut self.pull, &mut self.push] {
            if !reuse || cursor.acknowledged.is_none() {
                *cursor = Cursor::default();
            } else {
                // An unverified checkpoint must not report Ready while pulls are paused.
                cursor.through = 0;
                cursor.pending_after.clear();
            }
        }
        (&mut self.pull, &mut self.push)
    }
}

pub(super) struct Acknowledged {
    pub(super) sequence: u64,
    pub(super) batch_id: String,
    pub(super) source: ItemSpaceState,
    pub(super) target: ItemSpaceState,
}

fn extends(old: &ItemSpaceState, current: &ItemSpaceState) -> bool {
    same_database(old, current).is_ok()
        && old
            .applied_version
            .iter()
            .all(|writer| prefix(&current.applied_version, writer.peer_id) >= writer.counter)
}

impl Cursor {
    // Use one proof page and one lookup INSTEAD of a tail proof. Heads and
    // writer counters can reject a stale checkpoint, never establish one.
    pub(super) async fn resume(
        &mut self,
        source: &SyncClient,
        destination: &SyncClient,
        state: &ItemSpaceState,
        target: &ItemSpaceState,
    ) -> Result<(), ConnectError> {
        let Some(last) = &self.acknowledged else {
            return Ok(());
        };
        if extends(&last.source, state) && extends(&last.target, target) {
            let after = last.sequence - 1;
            let page = source
                .item_page(PageItems {
                    space: state.key.clone(),
                    epoch: Some(state.epoch.clone()),
                    after,
                    limit: 1,
                })
                .await?;
            validate_page(state, after, &page)?;
            if page.through != last.sequence {
                return Err(invalid("organization checkpoint page exceeded its limit"));
            }
            let entry = &page.entries[0];
            if entry.batch_id == last.batch_id {
                let retained = destination
                    .item_manifest(GetItemManifest {
                        space: target.key.clone(),
                        batch_id: last.batch_id.clone(),
                    })
                    .await?;
                if retained.as_ref() == Some(&entry.manifest) {
                    self.through = last.sequence;
                    return Ok(());
                }
            }
        }
        self.acknowledged = None;
        Ok(())
    }
}
