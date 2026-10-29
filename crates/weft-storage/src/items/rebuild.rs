//! Explicit raw-history audit/rebuild; normal reads and writes never walk every shard.
use super::{
    cache, crdt,
    entities::{edge, item, shard},
    persistence, projection, transport, *,
};
use crate::{Store, repository::db};
use sea_orm::{
    ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter, QueryOrder, QuerySelect,
    sea_query::{Alias, Cond, Expr, ExprTrait, JoinType, Order, Query},
};
fn col(t: &str, c: &str) -> Expr {
    Expr::col((Alias::new(t), Alias::new(c)))
}
impl Store {
    /// Rebuild SQL from applied raw fragments with one shard in memory at a time.
    /// This explicit maintenance operation takes the space write lock for its duration.
    /// Bodies and local selection/source facts are retained independently.
    pub async fn item_rebuild(&self, key: &ItemSpaceKey) -> ItemResult<ItemSpaceState> {
        crdt::validate_key(key)?;
        let tx = persistence::begin(self).await?;
        let result = async {
            let mut row = persistence::lock_space(&tx, key).await?;
            retained_inputs::require_unretained(&tx, key).await?;
            // Maintenance reconstructs the committed input without applying an
            // operation or advancing its head. No retained reader can observe it.
            let next = row.change_head;
            let peer = row.peer_id.parse().map_err(|_| ItemError::Schema)?;
            db!(edge::Entity::delete_many()
                .filter(edge::Column::AppId.eq(&key.app_id))
                .filter(edge::Column::WorkspaceId.eq(&key.workspace_id))
                .exec(&tx))?;
            db!(item::Entity::delete_many()
                .filter(item::Column::AppId.eq(&key.app_id))
                .filter(item::Column::WorkspaceId.eq(&key.workspace_id))
                .exec(&tx))?;
            graph_index::clear(&tx, key).await?;
            graph_schema::clear(&tx, key).await?;
            row.item_records = 0;
            row.edge_records = 0;
            row.item_count = 0;
            row.edge_count = 0;
            row.projection_bytes = 0;
            for kind in [ItemShardKind::Items, ItemShardKind::Entries] {
                let mut after = String::new();
                loop {
                    let ids = db!(persistence::shards(key)
                        .select_only()
                        .column(shard::Column::DocId)
                        .filter(shard::Column::Kind.eq(kind.name()))
                        .filter(shard::Column::DocId.gt(&after))
                        .order_by_asc(shard::Column::DocId)
                        .limit(MAX_ITEM_PAGE as u64)
                        .into_tuple::<String>()
                        .all(&tx))?;
                    if ids.is_empty() {
                        break;
                    }
                    for id in ids {
                        let mut loaded = cache::Candidates::new();
                        self.load_shard(&tx, key, peer, &mut loaded, &id).await?;
                        let checkpoint = loaded.remove(&id).ok_or(ItemError::Schema)?;
                        let mut candidate =
                            cache::fresh(key, id.clone(), kind, checkpoint.owner, peer, false)?;
                        let mut sequence = 0i64;
                        loop {
                            let mut query = Query::select();
                            query
                                .column((Alias::new("o"), Alias::new("sequence")))
                                .column((Alias::new("o"), Alias::new("batch_id")))
                                .from_as(Alias::new("weft_item_operation"), Alias::new("o"))
                                .join_as(
                                    JoinType::InnerJoin,
                                    Alias::new("weft_item_fragment_chunk"),
                                    Alias::new("c"),
                                    Cond::all()
                                        .add(col("o", "app_id").eq(col("c", "app_id")))
                                        .add(col("o", "workspace_id").eq(col("c", "workspace_id")))
                                        .add(col("o", "batch_id").eq(col("c", "batch_id"))),
                                )
                                .and_where(col("o", "app_id").eq(&key.app_id))
                                .and_where(col("o", "workspace_id").eq(&key.workspace_id))
                                .and_where(col("c", "doc_id").eq(&id))
                                .and_where(col("o", "applied").eq(true))
                                .and_where(col("o", "sequence").gt(sequence))
                                .distinct()
                                .order_by((Alias::new("o"), Alias::new("sequence")), Order::Asc)
                                .limit(MAX_ITEM_PAGE as u64);
                            let batches = db!(tx.query_all(&query))?;
                            if batches.is_empty() {
                                break;
                            }
                            for batch in batches {
                                sequence = batch.try_get("", "sequence")?;
                                let batch_id: String = batch.try_get("", "batch_id")?;
                                let op = db!(persistence::operations(key)
                                    .filter(
                                        super::entities::operation::Column::BatchId.eq(&batch_id)
                                    )
                                    .one(&tx))?
                                .ok_or(ItemError::Schema)?;
                                let mut manifest = persistence::manifest(&op)?;
                                manifest.parts.retain(|p| p.doc_id == id);
                                let parts = transport::assemble(&tx, key, &manifest)
                                    .await?
                                    .ok_or(ItemError::Schema)?;
                                for bytes in parts {
                                    candidate
                                        .doc
                                        .import(&bytes)
                                        .map_err(|_| ItemError::Schema)?;
                                }
                            }
                        }
                        if candidate.doc.state_vv() != checkpoint.doc.state_vv()
                            || candidate.doc.oplog_vv() != candidate.doc.state_vv()
                        {
                            return Err(ItemError::Schema);
                        }
                        projection::project(&tx, key, &mut row, &mut candidate, next).await?;
                        if candidate.records != checkpoint.records {
                            return Err(ItemError::Schema);
                        }
                        after = id;
                    }
                }
            }
            graph_schema::rebuild(&tx, key, next).await?;
            persistence::save(&tx, &row).await?;
            crate::notify_changed(&tx).await.map_err(ItemError::from)?;
            Ok((persistence::state(&row)?, vec![]))
        }
        .await;
        self.finish_items(key, tx, result).await
    }
}
