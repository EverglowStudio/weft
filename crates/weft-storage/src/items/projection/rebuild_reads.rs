//! Narrow, transaction-local read sets for one rebuild Entry chunk.
use super::*;
use std::collections::BTreeMap;

// Match graph_index::INSERT_ROWS without changing that module's private API.
// An owner SELECT binds at most 81 values; an endpoint SELECT at most 161.
pub(super) const READ_ROWS: usize = 80;

/// Only fields read by Entry projection. Do not retain property/type/name/position payloads.
#[derive(sea_orm::FromQueryResult)]
#[cfg_attr(test, derive(Debug, PartialEq))]
pub(super) struct EdgeOwner {
    pub(super) local_id: i64,
    pub(super) edge_id: Vec<u8>,
    pub(super) doc_id: String,
    pub(super) created_by: String,
    pub(super) container_counter: i64,
    pub(super) relation_id: i64,
    pub(super) child_id: Vec<u8>,
    pub(super) parent_id: Vec<u8>,
    pub(super) alive: bool,
    pub(super) projected_bytes: i64,
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "rebuild_reads_tests.rs"]
mod tests;

impl From<edge::Model> for EdgeOwner {
    fn from(row: edge::Model) -> Self {
        Self {
            local_id: row.local_id,
            container_counter: row.container_counter,
            edge_id: row.edge_id,
            doc_id: row.doc_id,
            created_by: row.created_by,
            relation_id: row.relation_id,
            child_id: row.child_id,
            parent_id: row.parent_id,
            alive: row.alive,
            projected_bytes: row.projected_bytes,
        }
    }
}

#[cfg(test)]
impl EdgeOwner {
    pub(super) fn from_model(row: &edge::Model) -> Self {
        Self {
            local_id: row.local_id,
            container_counter: row.container_counter,
            edge_id: row.edge_id.clone(),
            doc_id: row.doc_id.clone(),
            created_by: row.created_by.clone(),
            relation_id: row.relation_id,
            child_id: row.child_id.clone(),
            parent_id: row.parent_id.clone(),
            alive: row.alive,
            projected_bytes: row.projected_bytes,
        }
    }
}

/// At most 80 owner keys/snapshots and 160 endpoint UUIDs, never a whole shard.
/// The caller holds the same space lock/transaction through each actual write.
pub(super) struct RebuildReadChunk {
    owners: BTreeMap<Vec<u8>, Option<EdgeOwner>>,
    endpoints: BTreeMap<uuid::Uuid, bool>,
    owners_loaded: bool,
    endpoints_loaded: bool,
}

impl RebuildReadChunk {
    pub(super) fn new(root: &loro::LoroMap, ids: impl Iterator<Item = uuid::Uuid>) -> Self {
        let mut owners = BTreeMap::new();
        let mut endpoints = BTreeMap::new();
        for id in ids.take(READ_ROWS) {
            owners.insert(id.as_bytes().to_vec(), None);
            // Collect bounded lookup hints. Validation stays in projection order.
            if let Ok(meta) = crdt::entity(root, id)
                && let Ok(header) = crdt::edge_header(&meta)
            {
                endpoints.insert(header.child, false);
                if let Ok(parent) = crdt::placement(&meta, header.initial_placement)
                    && let Ok(parent) = crdt::node_id(&parent.parent_id)
                {
                    endpoints.insert(parent, false);
                }
            }
        }
        Self {
            owners,
            endpoints,
            owners_loaded: false,
            endpoints_loaded: false,
        }
    }

    pub(super) async fn owner(
        &mut self,
        tx: &DatabaseTransaction,
        space_id: i64,
        id: &[u8],
    ) -> ItemResult<Option<EdgeOwner>> {
        if !self.owners_loaded {
            if !self.owners.is_empty() {
                use edge::Column::*;
                let rows = timed!(
                    OwnerRead,
                    db!(edge::Entity::find()
                        .select_only()
                        .columns([
                            LocalId,
                            EdgeId,
                            DocId,
                            CreatedBy,
                            ContainerCounter,
                            RelationId,
                            ChildId,
                            ParentId,
                            Alive,
                            ProjectedBytes,
                        ])
                        .filter(SpaceId.eq(space_id))
                        .filter(EdgeId.is_in(self.owners.keys().cloned()))
                        .into_model::<EdgeOwner>()
                        .all(tx))
                )?;
                for row in rows {
                    let slot = self.owners.get_mut(&row.edge_id).ok_or(ItemError::Schema)?;
                    *slot = Some(row);
                }
            }
            self.owners_loaded = true;
        }
        // Move out only the current owner. A successful write must put its new
        // identity back before another edge can reuse this public UUID.
        Ok(self.owners.get_mut(id).ok_or(ItemError::Schema)?.take())
    }

    pub(super) fn written(&mut self, row: EdgeOwner) -> ItemResult<()> {
        let slot = self.owners.get_mut(&row.edge_id).ok_or(ItemError::Schema)?;
        *slot = Some(row);
        Ok(())
    }

    pub(super) async fn endpoint(
        &mut self,
        tx: &DatabaseTransaction,
        space_id: i64,
        id: &uuid::Uuid,
    ) -> ItemResult<bool> {
        if !self.endpoints_loaded {
            if !self.endpoints.is_empty() {
                let rows = timed!(
                    EndpointRead,
                    db!(item::Entity::find()
                        .select_only()
                        .column(item::Column::ItemId)
                        .filter(item::Column::SpaceId.eq(space_id))
                        .filter(
                            item::Column::ItemId
                                .is_in(self.endpoints.keys().map(|id| id.as_bytes().to_vec()))
                        )
                        .into_tuple::<Vec<u8>>()
                        .all(tx))
                )?;
                for bytes in rows {
                    let id = uuid::Uuid::from_slice(&bytes).map_err(|_| ItemError::Schema)?;
                    *self.endpoints.get_mut(&id).ok_or(ItemError::Schema)? = true;
                }
            }
            self.endpoints_loaded = true;
        }
        self.endpoints.get(id).copied().ok_or(ItemError::Schema)
    }
}
