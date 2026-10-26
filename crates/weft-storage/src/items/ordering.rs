use super::{cache::Candidates, crdt, entities::space, *};
use crate::{Store, repository::db};
use fractional_index::FractionalIndex;
use sea_orm::{
    ConnectionTrait, DatabaseTransaction, FromQueryResult,
    sea_query::{Alias, Cond, Expr, ExprTrait, JoinType, Order, Query, SelectStatement},
};

#[derive(FromQueryResult)]
struct Entry {
    edge_id: String,
    parent_id: String,
    doc_id: String,
    native_id: String,
    position: Vec<u8>,
}
fn col(t: &str, c: &str) -> Expr {
    Expr::col((Alias::new(t), Alias::new(c)))
}
fn visible(
    key: &ItemSpaceKey,
    parent: Option<&str>,
    relation: &str,
    exclude: &str,
) -> SelectStatement {
    let mut q = Query::select();
    for c in ["edge_id", "parent_id", "doc_id", "native_id", "position"] {
        q.column((Alias::new("e"), Alias::new(c)));
    }
    q.from_as(Alias::new("weft_item_edge"), Alias::new("e"))
        .and_where(col("e", "app_id").eq(&key.app_id))
        .and_where(col("e", "workspace_id").eq(&key.workspace_id))
        .and_where(col("e", "edge_id").ne(exclude))
        .and_where(col("e", "alive").eq(true))
        .and_where(col("e", "relation").eq(relation));
    if let Some(parent) = parent {
        q.and_where(col("e", "parent_id").eq(parent));
    }
    for (alias, endpoint) in [("p", "parent_id"), ("c", "child_id")] {
        q.join_as(
            JoinType::InnerJoin,
            Alias::new("weft_item"),
            Alias::new(alias),
            Cond::all()
                .add(col(alias, "app_id").eq(col("e", "app_id")))
                .add(col(alias, "workspace_id").eq(col("e", "workspace_id")))
                .add(col(alias, "item_id").eq(col("e", endpoint))),
        )
        .and_where(col(alias, "alive").eq(true));
    }
    q
}
fn ordered(q: &mut SelectStatement, asc: bool) {
    let o = if asc { Order::Asc } else { Order::Desc };
    q.order_by((Alias::new("e"), Alias::new("position")), o.clone())
        .order_by((Alias::new("e"), Alias::new("edge_sort")), o);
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
    let mut q = visible(key, Some(parent), relation, exclude);
    if let Some(b) = bound {
        let id = crdt::edge_sort(crdt::edge_id(&b.edge_id)?);
        let (p, i) = if asc {
            (
                col("e", "position").gt(b.position.clone()),
                col("e", "edge_sort").gt(id),
            )
        } else {
            (
                col("e", "position").lt(b.position.clone()),
                col("e", "edge_sort").lt(id),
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
pub(super) async fn append_positions(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    parent: &str,
    relation: &str,
    count: usize,
) -> ItemResult<Vec<Vec<u8>>> {
    let tail = neighbor(tx, key, parent, relation, "", None, false)
        .await?
        .map(|e| FractionalIndex::from_bytes(e.position));
    FractionalIndex::generate_n_evenly(tail.as_ref(), None, count)
        .ok_or(ItemError::InvalidMutation)?
        .into_iter()
        .map(|v| checked(v.as_bytes().to_vec()))
        .collect()
}
impl Store {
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
                let mut q = visible(key, None, relation, moved);
                q.and_where(col("e", "edge_id").eq(edge_id));
                let anchor = Entry::from_query_result(
                    &db!(tx.query_one(&q))?.ok_or(ItemError::NotFound)?,
                    "",
                )?;
                if anchor.parent_id != parent {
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
        let mut q = visible(key, Some(parent), relation, moved);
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
        let mut next = visible(key, Some(parent), relation, moved);
        next.and_where(col("e", "position").gt(lower.position.clone()));
        ordered(&mut next, true);
        next.limit(1);
        let next = db!(tx.query_one(&next))?
            .map(|r| Entry::from_query_result(&r, ""))
            .transpose()?
            .map(|e| FractionalIndex::from_bytes(e.position));
        let lower = FractionalIndex::from_bytes(lower.position);
        let positions =
            FractionalIndex::generate_n_evenly(Some(&lower), next.as_ref(), group.len() + 1)
                .ok_or(ItemError::Capacity)?;
        let mut positions = positions.into_iter();
        let mut result = None;
        for entry in group {
            if entry.edge_id == upper.edge_id {
                result = positions.next().map(|p| p.as_bytes().to_vec());
            }
            let position = checked(
                positions
                    .next()
                    .ok_or(ItemError::Schema)?
                    .as_bytes()
                    .to_vec(),
            )?;
            self.load_shard(tx, key, peer, candidates, &entry.doc_id)
                .await?;
            crdt::set_placement(
                &candidates[&entry.doc_id].graph(),
                crdt::native_edge(&entry.native_id)?,
                &crdt::Placement {
                    parent_id: parent.into(),
                    position,
                },
            )?;
        }
        checked(result.ok_or(ItemError::Schema)?)
    }
}
