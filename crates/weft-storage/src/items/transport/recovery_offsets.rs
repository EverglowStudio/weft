//! Transaction-local offset facts for one existing four-operation recovery batch.
use super::*;
use sea_orm::{
    ConnectionTrait, QueryTrait,
    sea_query::{Expr, Query, SelectStatement, UnionType},
};

struct Part {
    batch: String,
    doc: String,
    rows: Vec<ItemResult<i32>>,
}

pub(super) struct RecoveryOffsets {
    parts: Vec<Part>,
    loaded: bool,
}

impl RecoveryOffsets {
    pub(super) fn new(ids: &[String], operations: &[operation::Model]) -> Self {
        let mut parts: Vec<Part> = Vec::new();
        for id in ids.iter().take(4) {
            // Only selected IDs participate in planning. The attempt loop still
            // owns row selection and any missing or malformed row error.
            let Some(op) = operations.iter().find(|op| &op.batch_id == id) else {
                continue;
            };
            // Durable operations still run every original attempt and, when
            // ready, use the original offsets path after its causal checks.
            if op.applied || op.durable || op.manifest.is_none() {
                continue;
            }
            // This is only a bounded read plan. The attempt still parses and
            // returns its own manifest error at the original evaluation point.
            let Ok(manifest) = persistence::manifest(op) else {
                continue;
            };
            if manifest.parts.len() > MAX_ITEM_MANIFEST_PARTS
                || crdt::node_id(&manifest.batch_id).is_err()
            {
                continue;
            }
            for part in manifest.parts {
                if crdt::node_id(&part.doc_id).is_err()
                    || parts
                        .iter()
                        .any(|p| p.batch == manifest.batch_id && p.doc == part.doc_id)
                {
                    continue;
                }
                parts.push(Part {
                    batch: manifest.batch_id.clone(),
                    doc: part.doc_id,
                    rows: Vec::new(),
                });
            }
        }
        Self {
            parts,
            loaded: false,
        }
    }

    fn query(parts: &[Part], key: &ItemSpaceKey) -> SelectStatement {
        let mut query = Query::select();
        for (index, part) in parts.iter().enumerate() {
            // Keep the original per-part ORDER/LIMIT, including its extra row.
            // A global LIMIT would let one damaged part starve another part.
            let rows = chunks(key, &part.batch)
                .select_only()
                .column(chunk::Column::Offset)
                .filter(chunk::Column::DocId.eq(&part.doc))
                .order_by_asc(chunk::Column::Offset)
                .limit((MAX_ITEM_SHARD_BYTES / MAX_ITEM_FRAGMENT_CHUNK_BYTES + 1) as u64)
                .into_query();
            let next = Query::select()
                .expr_as(Expr::value(index as i32), "part")
                .column(chunk::Column::Offset)
                .from_subquery(rows, "bounded_offsets")
                .to_owned();
            if index == 0 {
                query = next;
            } else {
                query.union(UnionType::All, next);
            }
        }
        query
    }

    pub(super) async fn missing(
        &mut self,
        tx: &DatabaseTransaction,
        key: &ItemSpaceKey,
        batch: &str,
        part: &ItemFragmentMeta,
    ) -> ItemResult<Vec<u32>> {
        let Some(index) = self
            .parts
            .iter()
            .position(|p| p.batch == batch && p.doc == part.doc_id)
        else {
            // Unplannable stored manifests retain the original path and errors;
            // planning is not a new validation or capacity policy.
            return offsets(tx, key, batch, part).await;
        };
        if !self.loaded {
            // No SQL until an attempt actually reaches its first offsets read.
            // Bound compound SELECT terms and bind parameters on both SQL backends.
            for group in self.parts.chunks_mut(32) {
                let rows = db!(tx.query_all(&Self::query(group, key)))?;
                for row in rows {
                    let slot: i32 = row.try_get("", "part")?;
                    let slot = usize::try_from(slot).map_err(|_| ItemError::Schema)?;
                    let destination = group.get_mut(slot).ok_or(ItemError::Schema)?;
                    // A later part's decode error must not mask an earlier attempt's
                    // typed error or the first missing part's normal short circuit.
                    destination
                        .rows
                        .push(row.try_get("", "offset").map_err(ItemError::from));
                }
            }
            self.loaded = true;
        }
        let known = self.parts[index]
            .rows
            .iter()
            .cloned()
            .collect::<ItemResult<BTreeSet<_>>>()?;
        Ok((0..part.bytes)
            .step_by(MAX_ITEM_FRAGMENT_CHUNK_BYTES)
            .filter(|v| !known.contains(&(*v as i32)))
            .collect())
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests;
