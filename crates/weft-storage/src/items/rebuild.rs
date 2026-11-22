//! Explicit raw-history audit/rebuild; normal reads and writes never walk every shard.
use super::{
    apply_timing::{RebuildDetail, RebuildDetails, RebuildPhase, RebuildTimer},
    cache, crdt,
    entities::{edge, item, shard},
    persistence, projection, transport, *,
};
use crate::{Store, repository::db};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait, QueryFilter,
    QueryOrder, QuerySelect,
    sea_query::{Alias, Cond, Expr, ExprTrait, JoinType, Order, Query},
};
fn col(t: &str, c: &str) -> Expr {
    Expr::col((Alias::new(t), Alias::new(c)))
}
// The caller holds the existing SQLite IMMEDIATE transaction and space lock.
// Store writes allocate a physical space before any of these projections; a
// second allocated key blocks this path even when its projections are empty.
async fn can_clear_all(tx: &DatabaseTransaction, key: &ItemSpaceKey) -> ItemResult<bool> {
    if tx.get_database_backend() != DbBackend::Sqlite {
        return Ok(false);
    }
    let query = Query::select()
        .columns(["space_id", "app_id", "workspace_id"].map(Alias::new))
        .from(Alias::new("weft_item_space_key"))
        .limit(2)
        .to_owned();
    let rows = db!(tx.query_all(&query))?;
    let [row] = rows.as_slice() else {
        return Ok(false);
    };
    Ok(row.try_get::<i64>("", "space_id")? > 0
        && row.try_get::<String>("", "app_id")? == key.app_id
        && row.try_get::<String>("", "workspace_id")? == key.workspace_id)
}

// Only rebuild's admission decides `all`; retain the original clear order and
// per-table timing boundaries, including the ORM builders for edges and Items.
async fn clear(tx: &DatabaseTransaction, key: &ItemSpaceKey, all: bool) -> ItemResult<()> {
    RebuildTimer::start(RebuildPhase::ClearEdges).finish({
        let mut query = edge::Entity::delete_many();
        if !all {
            query = query.filter(
                edge::Column::SpaceId
                    .into_expr()
                    .eq(physical_keys::space_expr(key)),
            );
        }
        db!(query.exec(tx))
    })?;
    RebuildTimer::start(RebuildPhase::ClearItems).finish({
        let mut query = item::Entity::delete_many();
        if !all {
            query = query.filter(
                item::Column::SpaceId
                    .into_expr()
                    .eq(physical_keys::space_expr(key)),
            );
        }
        db!(query.exec(tx))
    })?;
    graph_index::clear(tx, key, all).await?;
    graph_schema::clear(tx, key, all).await?;
    Ok(())
}

impl Store {
    /// Rebuild SQL from applied raw fragments with one shard in memory at a time.
    /// This explicit maintenance operation takes the space write lock for its duration.
    /// Bodies and local selection/source facts are retained independently.
    pub async fn item_rebuild(&self, key: &ItemSpaceKey) -> ItemResult<ItemSpaceState> {
        let mut details = RebuildDetails::new();
        let mut admission = RebuildTimer::start(RebuildPhase::Admission);
        admission.check(crdt::validate_key(key))?;
        let tx = admission.check(persistence::begin(self).await)?;
        let result = async {
            let mut row = admission.check(persistence::lock_space(&tx, key).await)?;
            admission.check(retained_inputs::require_unretained(&tx, key).await)?;
            let all = admission.check(can_clear_all(&tx, key).await)?;
            // Maintenance reconstructs the committed input without applying an
            // operation or advancing its head. No retained reader can observe it.
            let next = row.change_head;
            let peer = admission.check(row.peer_id.parse().map_err(|_| ItemError::Schema))?;
            admission.finish(Ok::<_, ItemError>(()))?;
            clear(&tx, key, all).await?;
            row.item_records = 0;
            row.edge_records = 0;
            row.item_count = 0;
            row.edge_count = 0;
            row.projection_bytes = 0;
            // Only Entries populate this cache, after every Items shard is final.
            // It is private to this transaction/space and shared across Entry shards.
            let mut endpoints = projection::RebuildEndpoints::default();
            for kind in [ItemShardKind::Items, ItemShardKind::Entries] {
                use RebuildDetail::*;
                let (phase, shard_page, checkpoint_load, raw_read, import, project) =
                    if matches!(kind, ItemShardKind::Items) {
                        (
                            RebuildPhase::ReplayItems,
                            ItemsShardPage,
                            ItemsCheckpointLoad,
                            ItemsRawReadAssemble,
                            ItemsLoroImport,
                            ItemsProject,
                        )
                    } else {
                        (
                            RebuildPhase::ReplayEntries,
                            EntriesShardPage,
                            EntriesCheckpointLoad,
                            EntriesRawReadAssemble,
                            EntriesLoroImport,
                            EntriesProject,
                        )
                    };
                let mut replay = RebuildTimer::start(phase);
                let mut after = String::new();
                loop {
                    let ids = replay.check(details.start(shard_page).finish(
                        db!(persistence::shards(key)
                        .select_only()
                        .column(shard::Column::DocId)
                        .filter(shard::Column::Kind.eq(kind.name()))
                        .filter(shard::Column::DocId.gt(&after))
                        .order_by_asc(shard::Column::DocId)
                        .limit(MAX_ITEM_PAGE as u64)
                        .into_tuple::<String>()
                        .all(&tx)),
                    ))?;
                    if ids.is_empty() {
                        break;
                    }
                    for id in ids {
                        let mut loaded = cache::Candidates::new();
                        replay.check(
                            details
                                .start(checkpoint_load)
                                .finish(self.load_shard(&tx, key, peer, &mut loaded, &id).await),
                        )?;
                        let checkpoint =
                            replay.check(loaded.remove(&id).ok_or(ItemError::Schema))?;
                        let mut candidate = replay.check(cache::fresh(
                            key,
                            id.clone(),
                            kind,
                            checkpoint.owner,
                            peer,
                            false,
                        ))?;
                        let mut sequence = 0i64;
                        loop {
                            let mut query = Query::select();
                            query
                                .column((Alias::new("o"), Alias::new("change_sequence")))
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
                                .and_where(col("o", "change_sequence").gt(sequence))
                                .distinct()
                                .order_by(
                                    (Alias::new("o"), Alias::new("change_sequence")),
                                    Order::Asc,
                                )
                                .limit(MAX_ITEM_PAGE as u64);
                            let batches = replay
                                .check(details.start(raw_read).finish(db!(tx.query_all(&query))))?;
                            if batches.is_empty() {
                                break;
                            }
                            let mut blobs = Vec::new();
                            let mut blob_bytes = 0;
                            for batch in batches {
                                let mut raw = details.start(raw_read);
                                sequence = replay
                                    .check(raw.check(batch.try_get("", "change_sequence")))?;
                                let batch_id: String =
                                    replay.check(raw.check(batch.try_get("", "batch_id")))?;
                                let op =
                                    replay.check(raw.check(db!(persistence::operations(key)
                                    .filter(
                                        super::entities::operation::Column::BatchId.eq(&batch_id)
                                    )
                                    .one(&tx))))?;
                                let op = replay.check(raw.check(op.ok_or(ItemError::Schema)))?;
                                let mut manifest =
                                    replay.check(raw.check(persistence::manifest(&op)))?;
                                candidate.advance_heads(&manifest);
                                manifest.parts.retain(|p| p.doc_id == id);
                                let parts = replay.check(
                                    raw.check(transport::assemble(&tx, key, &manifest).await),
                                )?;
                                let parts =
                                    replay.check(raw.finish(parts.ok_or(ItemError::Schema)))?;
                                for bytes in parts {
                                    if blob_bytes + bytes.len() > MAX_ITEM_ASSEMBLY_BYTES {
                                        replay.check(
                                            details.start(import).finish(
                                                candidate.import(&blobs, ItemError::Schema),
                                            ),
                                        )?;
                                        blobs.clear();
                                        blob_bytes = 0;
                                    }
                                    blob_bytes += bytes.len();
                                    blobs.push(bytes);
                                }
                            }
                            replay.check(
                                details
                                    .start(import)
                                    .finish(candidate.import(&blobs, ItemError::Schema)),
                            )?;
                        }
                        if candidate.doc.state_vv() != checkpoint.doc.state_vv()
                            || candidate.doc.oplog_vv() != candidate.doc.state_vv()
                            || candidate.heads != checkpoint.heads
                        {
                            return replay.check(Err(ItemError::Schema));
                        }
                        replay.check(
                            details.start(project).finish(
                                projection::project_for_rebuild(
                                    &tx,
                                    key,
                                    &mut row,
                                    &mut candidate,
                                    next,
                                    &mut endpoints,
                                )
                                .await,
                            ),
                        )?;
                        if candidate.records != checkpoint.records {
                            return replay.check(Err(ItemError::Schema));
                        }
                        after = id;
                    }
                }
                replay.finish(Ok::<_, ItemError>(()))?;
            }
            RebuildTimer::start(RebuildPhase::Registry)
                .finish(graph_schema::rebuild_cleared(&tx, key, next, &mut details).await)?;
            let mut save = RebuildTimer::start(RebuildPhase::Save);
            save.check(persistence::save(&tx, &row).await)?;
            save.check(crate::notify_changed(&tx).await.map_err(ItemError::from))?;
            let state = save.finish(persistence::state(&row))?;
            Ok((state, vec![]))
        }
        .await;
        self.finish_items(key, tx, result, true).await
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod single_space_tests {
    use super::*;

    #[tokio::test]
    async fn sqlite_clear_all_requires_current_single_physical_key() {
        let store = Store::open("sqlite::memory:").await.unwrap();
        let key = ItemSpaceKey {
            app_id: "rebuild-clear".into(),
            workspace_id: "current".into(),
        };
        let other_workspace = ItemSpaceKey {
            workspace_id: "other".into(),
            ..key.clone()
        };
        let other_app = ItemSpaceKey {
            app_id: "other".into(),
            ..key.clone()
        };
        let tx = persistence::begin(&store).await.unwrap();
        persistence::lock_space(&tx, &key).await.unwrap();
        retained_inputs::require_unretained(&tx, &key)
            .await
            .unwrap();
        assert!(!can_clear_all(&tx, &key).await.unwrap());
        assert_eq!(physical_keys::find_space(&tx, &key).await.unwrap(), None);

        let id = physical_keys::ensure_space(&tx, &key).await.unwrap();
        assert!(id > 0);
        assert!(can_clear_all(&tx, &key).await.unwrap());
        assert!(!can_clear_all(&tx, &other_workspace).await.unwrap());
        assert!(!can_clear_all(&tx, &other_app).await.unwrap());

        // Natural-only spaces do not allocate any current projection rows.
        persistence::lock_space(&tx, &other_workspace)
            .await
            .unwrap();
        assert!(can_clear_all(&tx, &key).await.unwrap());
        // An allocated physical key must block full clear even with no rows.
        physical_keys::ensure_space(&tx, &other_workspace)
            .await
            .unwrap();
        assert!(!can_clear_all(&tx, &key).await.unwrap());
        assert!(!can_clear_all(&tx, &other_workspace).await.unwrap());
        tx.rollback().await.unwrap();
        store.close().await.unwrap();
    }
}
