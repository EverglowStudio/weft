use super::{cache::Candidates, crdt, entities::space, *};
use crate::{Store, repository::db};
use fractional_index::FractionalIndex;
use sea_orm::{
    ConnectionTrait, DatabaseTransaction, FromQueryResult,
    sea_query::{Alias, Cond, Expr, ExprTrait, JoinType, Order, Query, SelectStatement},
};

use std::collections::{BTreeMap, VecDeque};

#[cfg(test)]
#[path = "ordering_tests.rs"]
mod tests;

const POSITION_BLOCK_BYTES: usize = 16;
const POSITION_GAP_BYTES: usize = 2;

#[derive(FromQueryResult)]
struct Entry {
    edge_id: Vec<u8>,
    parent_id: Vec<u8>,
    doc_id: String,
    position: Vec<u8>,
}
fn col(t: &str, c: &str) -> Expr {
    Expr::col((Alias::new(t), Alias::new(c)))
}
fn visible_edges(key: &ItemSpaceKey) -> SelectStatement {
    let mut q = Query::select();
    for c in ["edge_id", "parent_id", "doc_id", "position"] {
        q.column((Alias::new("e"), Alias::new(c)));
    }
    q.from_as(Alias::new("weft_item_edge"), Alias::new("e"))
        .cond_where(physical_keys::scope(key, "e"))
        .and_where(col("e", "alive").eq(true));
    for (alias, endpoint) in [("p", "parent_key"), ("c", "child_key")] {
        q.join_as(
            JoinType::InnerJoin,
            Alias::new("weft_item"),
            Alias::new(alias),
            Cond::all()
                .add(physical_keys::same_space(alias, "e"))
                .add(col(alias, "local_id").eq(col("e", endpoint))),
        )
        .and_where(col(alias, "alive").eq(true));
    }
    q
}
fn visible(
    key: &ItemSpaceKey,
    parent: Option<&str>,
    relation: &str,
    exclude: &str,
) -> ItemResult<SelectStatement> {
    let mut q = visible_edges(key);
    q.and_where(col("e", "relation_id").eq(physical_keys::name_expr(
        physical_keys::space_expr(key),
        relation,
    )));
    if !exclude.is_empty() {
        q.and_where(col("e", "edge_id").ne(physical_keys::uuid_bytes(exclude)?));
    }
    if let Some(parent) = parent {
        q.and_where(col("e", "parent_key").eq(physical_keys::item_key(
            physical_keys::space_expr(key),
            physical_keys::uuid_bytes(parent)?,
        )));
    }
    Ok(q)
}
fn ordered(q: &mut SelectStatement, asc: bool) {
    let o = if asc { Order::Asc } else { Order::Desc };
    q.order_by((Alias::new("e"), Alias::new("position")), o.clone())
        .order_by((Alias::new("e"), Alias::new("edge_id")), o);
}
async fn neighbor(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    parent: &str,
    relation: &str,
    exclude: &str,
    bound: Option<&Entry>,
    asc: bool,
) -> ItemResult<Option<Entry>> {
    let mut q = visible(key, Some(parent), relation, exclude)?;
    if let Some(b) = bound {
        let id = b.edge_id.clone();
        let (p, i) = if asc {
            (
                col("e", "position").gt(b.position.clone()),
                col("e", "edge_id").gt(id),
            )
        } else {
            (
                col("e", "position").lt(b.position.clone()),
                col("e", "edge_id").lt(id),
            )
        };
        q.cond_where(
            Cond::any().add(p).add(
                Cond::all()
                    .add(col("e", "position").eq(b.position.clone()))
                    .add(i),
            ),
        );
    }
    ordered(&mut q, asc);
    q.limit(1);
    db!(tx.query_one(&q))?
        .map(|r| Entry::from_query_result(&r, "").map_err(ItemError::from))
        .transpose()
}
fn checked(bytes: Vec<u8>) -> ItemResult<Vec<u8>> {
    if bytes.len() > MAX_ITEM_POSITION_BYTES {
        Err(ItemError::Capacity)
    } else {
        Ok(bytes)
    }
}

fn open_position(bound: Option<&[u8]>, after: bool) -> ItemResult<Vec<u8>> {
    let Some(bound) = bound else {
        let mut position = vec![0; POSITION_BLOCK_BYTES];
        position[0] = 0x80;
        position[POSITION_BLOCK_BYTES - 1] = 0x80;
        return Ok(position);
    };
    if bound.len() > MAX_ITEM_POSITION_BYTES {
        return Err(ItemError::Capacity);
    }
    if bound.last() != Some(&0x80) {
        return Err(ItemError::InvalidMutation);
    }

    // Endpoints advance a big-endian integer, reserving two zero bytes before
    // the terminator. The 65,536 spacing leaves room for between-insertion even
    // at the 256-byte limit. FractionalIndex's open-end allocation instead grows
    // prefixes too quickly for large append runs.
    let mut width = bound.len().div_ceil(POSITION_BLOCK_BYTES) * POSITION_BLOCK_BYTES;
    loop {
        if width > MAX_ITEM_POSITION_BYTES {
            return Err(ItemError::Capacity);
        }
        let mut position = bound.to_vec();
        position.resize(width, 0);
        position[width - 1] = 0x80;
        // When extending, the old terminator becomes an integer digit. Carry
        // or borrow therefore stays strictly beyond the complete original key.
        let data = &mut position[..width - 1];
        let (integer, gap) = data.split_at_mut(width - 1 - POSITION_GAP_BYTES);
        let limit = if after { u8::MAX } else { u8::MIN };
        if let Some(index) = integer.iter().rposition(|&byte| byte != limit) {
            if after {
                integer[index] += 1;
                integer[index + 1..].fill(0);
            } else {
                integer[index] -= 1;
                integer[index + 1..].fill(u8::MAX);
            }
            gap.fill(0);
            return Ok(position);
        }
        if width == MAX_ITEM_POSITION_BYTES {
            // Use the remaining boundary slot if less than one full gap fits.
            // Only the absolute minimum/maximum canonical key is exhausted.
            data.fill(limit);
            if (after && position.as_slice() > bound) || (!after && position.as_slice() < bound) {
                return Ok(position);
            }
            return Err(ItemError::Capacity);
        }
        // A full block can still extend until the storage limit is reached.
        // Never wrap an exhausted integer to the opposite end of the ordering.
        width += POSITION_BLOCK_BYTES;
    }
}

fn positions(lower: Option<&[u8]>, upper: Option<&[u8]>, count: usize) -> ItemResult<Vec<Vec<u8>>> {
    if let (Some(lower), Some(upper)) = (lower, upper) {
        let lower = FractionalIndex::from_bytes(lower.to_vec());
        let upper = FractionalIndex::from_bytes(upper.to_vec());
        return FractionalIndex::generate_n_evenly(Some(&lower), Some(&upper), count)
            .ok_or(ItemError::InvalidMutation)?
            .into_iter()
            .map(|p| checked(p.as_bytes().to_vec()))
            .collect();
    }
    let after = upper.is_none();
    let mut positions = Vec::with_capacity(count);
    for _ in 0..count {
        let bound = positions.last().map(Vec::as_slice).or(lower.or(upper));
        let position = open_position(bound, after)?;
        positions.push(position);
    }
    if !after {
        positions.reverse();
    }
    Ok(positions)
}

pub(super) type AppendPositions = BTreeMap<(String, String), ItemResult<VecDeque<Vec<u8>>>>;

/// Read the last visible sibling once per requested view in a single round trip.
/// The correlated LIMIT uses the same ordered index seek even for very large sibling sets.
pub(super) async fn append_positions(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    counts: &BTreeMap<(String, String), usize>,
) -> ItemResult<AppendPositions> {
    let _timer = apply_timing::Timer::start(apply_timing::Phase::OrderAppend);
    let views = counts
        .keys()
        .map(|(parent, relation)| Ok((physical_keys::uuid_bytes(parent)?, relation.as_str())))
        .collect::<ItemResult<Vec<_>>>()?;
    let mut tail = visible_edges(key);
    tail.clear_selects()
        .column((Alias::new("e"), Alias::new("position")))
        .and_where(col("e", "parent_key").eq(physical_keys::item_key(
            physical_keys::space_expr(key),
            col("views", "column1"),
        )))
        .and_where(col("e", "relation_id").eq(physical_keys::name_expr(
            physical_keys::space_expr(key),
            col("views", "column2"),
        )));
    ordered(&mut tail, false);
    tail.limit(1);
    let query = Query::select()
        .expr_as(col("views", "column1"), Alias::new("parent_id"))
        .expr_as(col("views", "column2"), Alias::new("relation"))
        .expr_as(
            Expr::SubQuery(None, Box::new(tail.into())),
            Alias::new("tail"),
        )
        .from_values(views, Alias::new("views"))
        .to_owned();
    let mut result = AppendPositions::new();
    for row in db!(tx.query_all(&query))? {
        let parent = physical_keys::uuid_string(&row.try_get::<Vec<u8>>("", "parent_id")?)?;
        let relation: String = row.try_get("", "relation")?;
        let bound: Option<Vec<u8>> = row.try_get("", "tail")?;
        let view = (parent, relation);
        let count = *counts.get(&view).ok_or(ItemError::Schema)?;
        // A later view's capacity error is reported when that mutation is reached.
        result.insert(
            view,
            positions(bound.as_deref(), None, count).map(Into::into),
        );
    }
    Ok(result)
}

impl Store {
    #[expect(
        clippy::too_many_arguments,
        reason = "The ordering inputs bind one transaction and one concrete edge position."
    )]
    pub(super) async fn order_position(
        &self,
        tx: &DatabaseTransaction,
        row: &space::Model,
        candidates: &mut Candidates,
        parent: &str,
        relation: &str,
        moved: &str,
        order: &ItemOrderTarget,
    ) -> ItemResult<Vec<u8>> {
        let key = &ItemSpaceKey {
            app_id: row.app_id.clone(),
            workspace_id: row.workspace_id.clone(),
        };
        let peer = row.peer_id.parse().map_err(|_| ItemError::Schema)?;
        let (lower, upper) = match order {
            ItemOrderTarget::Start => (
                None,
                neighbor(tx, key, parent, relation, moved, None, true).await?,
            ),
            ItemOrderTarget::End => (
                neighbor(tx, key, parent, relation, moved, None, false).await?,
                None,
            ),
            ItemOrderTarget::Before { edge_id } | ItemOrderTarget::After { edge_id } => {
                crdt::edge_id(edge_id)?;
                if edge_id == moved {
                    return Err(ItemError::InvalidMutation);
                }
                let mut q = visible(key, None, relation, moved)?;
                q.and_where(col("e", "edge_id").eq(physical_keys::uuid_bytes(edge_id)?));
                let anchor = Entry::from_query_result(
                    &db!(tx.query_one(&q))?.ok_or(ItemError::NotFound)?,
                    "",
                )?;
                if anchor.parent_id != physical_keys::uuid_bytes(parent)? {
                    return Err(ItemError::InvalidMutation);
                }
                let before = matches!(order, ItemOrderTarget::Before { .. });
                let other =
                    neighbor(tx, key, parent, relation, moved, Some(&anchor), !before).await?;
                if before {
                    (other, Some(anchor))
                } else {
                    (Some(anchor), other)
                }
            }
        };
        if lower.is_none() || upper.is_none() {
            return open_position(
                lower
                    .as_ref()
                    .or(upper.as_ref())
                    .map(|e| e.position.as_slice()),
                upper.is_none(),
            );
        }
        let lo = lower
            .as_ref()
            .map(|e| FractionalIndex::from_bytes(e.position.clone()));
        let hi = upper
            .as_ref()
            .map(|e| FractionalIndex::from_bytes(e.position.clone()));
        if let Some(p) = FractionalIndex::new(lo.as_ref(), hi.as_ref()) {
            return checked(p.as_bytes().to_vec());
        }
        let lower = lower.ok_or(ItemError::InvalidMutation)?;
        let upper = upper.ok_or(ItemError::InvalidMutation)?;
        if lower.position != upper.position {
            return Err(ItemError::InvalidMutation);
        }
        let mut q = visible(key, Some(parent), relation, moved)?;
        q.and_where(col("e", "position").eq(lower.position.clone()));
        ordered(&mut q, true);
        q.limit(MAX_ITEM_TIE_REPAIR as u64 + 1);
        let rows = db!(tx.query_all(&q))?;
        if rows.len() > MAX_ITEM_TIE_REPAIR {
            return Err(ItemError::Capacity);
        }
        let group = rows
            .iter()
            .map(|r| Entry::from_query_result(r, ""))
            .collect::<Result<Vec<_>, _>>()?;
        let mut next = visible(key, Some(parent), relation, moved)?;
        next.and_where(col("e", "position").gt(lower.position.clone()));
        ordered(&mut next, true);
        next.limit(1);
        let next = db!(tx.query_one(&next))?
            .map(|r| Entry::from_query_result(&r, ""))
            .transpose()?
            .map(|e| e.position);
        let positions = positions(Some(&lower.position), next.as_deref(), group.len() + 1)?;
        let mut positions = positions.into_iter();
        let mut result = None;
        for entry in group {
            if entry.edge_id == upper.edge_id {
                result = positions.next();
            }
            let position = positions.next().ok_or(ItemError::Schema)?;
            self.load_shard(tx, key, peer, candidates, &entry.doc_id)
                .await?;
            crdt::set_placement(
                &crdt::entity(
                    &candidates
                        .get_mut(&entry.doc_id)
                        .ok_or(ItemError::Schema)?
                        .watched_root(),
                    uuid::Uuid::from_slice(&entry.edge_id).map_err(|_| ItemError::Schema)?,
                )?,
                &crdt::Placement {
                    parent_id: parent.into(),
                    position,
                },
            )?;
        }
        checked(result.ok_or(ItemError::Schema)?)
    }
}
