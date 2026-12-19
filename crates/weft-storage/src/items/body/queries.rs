use super::super::{
    entities::space as space_entity,
    physical_keys::{self, OwnerKind},
    queries::finish_read,
    query_dsl::col,
};
use super::*;
use sea_orm::sea_query::{Alias, Cond, Expr, ExprTrait, JoinType, Order, Query, SelectStatement};

/// Only small prefix columns needed by body discovery. In particular, deriving
/// this DTO never asks SQLite to locate a value after a large TEXT/BLOB field.
#[derive(sea_orm::FromQueryResult)]
pub(super) struct BodyHeader {
    pub app_id: String,
    pub workspace_id: String,
    pub item_id: String,
    pub schema_version: i32,
    pub peer_id: String,
    pub head: i64,
    pub applied_version: Vec<u8>,
    pub pending: i32,
    pub selected: bool,
    pub initialized: bool,
    pub change_position: i64,
}
impl BodyHeader {
    pub(super) fn state(&self) -> ItemResult<ItemBodyState> {
        let key = ItemBodyKey {
            space: ItemSpaceKey {
                app_id: self.app_id.clone(),
                workspace_id: self.workspace_id.clone(),
            },
            item_id: self.item_id.clone(),
        };
        validate_key(&key).map_err(|_| ItemError::Schema)?;
        let applied_version = crdt::decode_version(&self.applied_version)?;
        if self.schema_version != ITEM_BODY_SCHEMA_VERSION as i32
            || self.head < 0
            || self.head as usize > MAX_ITEM_BODY_BATCHES
            || self.pending < 0
            || i64::from(self.pending) > self.head
            || self.change_position < 0
            || applied_version.len() > MAX_ITEM_BODY_PEERS
        {
            return Err(ItemError::Schema);
        }
        Ok(ItemBodyState {
            key,
            peer_id: Some(self.peer_id.parse().map_err(|_| ItemError::Schema)?),
            head: self.head as u64,
            applied_version,
            pending: self.pending as u32,
            selected: self.selected,
            availability: if self.initialized {
                ItemBodyAvailability::Ready
            } else {
                ItemBodyAvailability::AwaitingInitialization
            },
        })
    }
}
pub(super) fn body_headers() -> sea_orm::Select<body_state::Entity> {
    use body_state::Column::*;
    body_state::Entity::find().select_only().columns([
        AppId,
        WorkspaceId,
        ItemId,
        SchemaVersion,
        PeerId,
        Head,
        AppliedVersion,
        Pending,
        Selected,
        Initialized,
        ChangePosition,
    ])
}

impl Store {
    /// Reads the watch header and initialization bit without fetching text or a
    /// checkpoint. Missing bodies remain absent from persistent storage.
    pub async fn item_body_state(&self, key: &ItemBodyKey) -> ItemResult<ItemBodyState> {
        validate_key(key)?;
        match db!(body_headers()
            .filter(body_state::Column::AppId.eq(&key.space.app_id))
            .filter(body_state::Column::WorkspaceId.eq(&key.space.workspace_id))
            .filter(body_state::Column::ItemId.eq(&key.item_id))
            .into_model::<BodyHeader>()
            .one(&self.connection))?
        {
            Some(row) => row.state(),
            None => Ok(missing(key).state),
        }
    }

    pub async fn item_body_page(
        &self,
        key: &ItemBodyKey,
        after: u64,
        limit: u32,
    ) -> ItemResult<ItemBodyRawPage> {
        validate_key(key)?;
        if after > i64::MAX as u64 || !(1..=MAX_ITEM_IMPORT_BATCHES as u32).contains(&limit) {
            return Err(ItemError::InvalidPage);
        }
        let tx = persistence::begin_raw_transaction(self).await?;
        let result = async {
            let Some(row) = lock_body(&tx, key, false).await? else {
                if after != 0 {
                    return Err(ItemError::InvalidPage);
                }
                return Ok((
                    ItemBodyRawPage {
                        state: missing(key).state,
                        through: 0,
                        entries: vec![],
                    },
                    None,
                ));
            };
            if after > row.head as u64 {
                return Err(ItemError::InvalidPage);
            }
            let batches = db!(updates(key)
                .filter(body_update::Column::Sequence.gt(after as i64))
                .filter(body_update::Column::Sequence.lte(row.head))
                .order_by_asc(body_update::Column::Sequence)
                .limit(u64::from(limit))
                .all(&tx))?;
            let mut through = after;
            let mut bytes = 0usize;
            let mut entries = Vec::new();
            for batch in batches {
                validate_batch(key, &batch, row.head)?;
                if crdt::encode_version(&metadata(&batch.raw)?.0)? != batch.end_version
                    || batch.sequence as u64 != through + 1
                {
                    return Err(ItemError::Schema);
                }
                if bytes + batch.raw.len() > MAX_ITEM_BODY_PAGE_BYTES {
                    break;
                }
                bytes += batch.raw.len();
                through = batch.sequence as u64;
                entries.push(ItemBodyBatch {
                    key: key.clone(),
                    schema_version: ITEM_BODY_SCHEMA_VERSION,
                    sequence: through,
                    batch_id: batch.batch_id,
                    bytes: batch.raw,
                });
            }
            if through == after && through < row.head as u64 {
                return Err(ItemError::Schema);
            }
            Ok((
                ItemBodyRawPage {
                    state: state(&row)?,
                    through,
                    entries,
                },
                None,
            ))
        }
        .await;
        self.finish_body(key, tx, result).await
    }

    /// A header-only keyset query. Deleted/missing graph projections do not erase
    /// a persisted selection; this never enumerates graph roots or loads bodies.
    pub async fn item_body_selected(
        &self,
        space: &ItemSpaceKey,
        after: &str,
        limit: u32,
    ) -> ItemResult<ItemBodyList> {
        crdt::validate_key(space)?;
        if !(1..=MAX_ITEM_PAGE).contains(&limit) || after.len() > 2048 {
            return Err(ItemError::InvalidPage);
        }
        let after_id = if after.is_empty() {
            String::new()
        } else {
            let (saved, direction, id): (ItemSpaceKey, String, String) =
                serde_json::from_str(after).map_err(|_| ItemError::InvalidPage)?;
            if &saved != space || direction != "body_selected" {
                return Err(ItemError::InvalidPage);
            }
            crdt::node_id(&id).map_err(|_| ItemError::InvalidPage)?;
            id
        };
        use body_state::Column::*;
        let mut rows = db!(body_headers()
            .filter(AppId.eq(&space.app_id))
            .filter(WorkspaceId.eq(&space.workspace_id))
            .filter(Selected.eq(true))
            .filter(ItemId.gt(after_id))
            .order_by_asc(ItemId)
            .limit(u64::from(limit) + 1)
            .into_model::<BodyHeader>()
            .all(&self.connection))?;
        let has_more = rows.len() > limit as usize;
        rows.truncate(limit as usize);
        let mut through = after.to_owned();
        let mut entries = Vec::with_capacity(rows.len());
        for row in rows {
            through = serde_json::to_string(&(space, "body_selected", &row.item_id))
                .map_err(|_| ItemError::Schema)?;
            entries.push(row.state()?);
        }
        Ok(ItemBodyList {
            entries,
            through,
            has_more,
        })
    }

    /// Lightweight read-only graph watermark `(epoch, change_head)` for a space.
    /// Never initializes or mutates the space when it does not exist yet.
    pub async fn item_space_watermark(&self, space: &ItemSpaceKey) -> ItemResult<(String, u64)> {
        crdt::validate_key(space)?;
        let pk = (space.app_id.clone(), space.workspace_id.clone());
        match db!(space_entity::Entity::find_by_id(pk).one(&self.connection))? {
            Some(row) => {
                let state = persistence::state(&row)?;
                Ok((state.epoch, state.change_head))
            }
            None => Ok((String::new(), 0)),
        }
    }

    /// Keyset-paginated listing of alive graph items carrying a replicated body
    /// (`body_ref IS NOT NULL`), joined with their local body selection/availability state.
    pub async fn item_body_candidates(
        &self,
        space: &ItemSpaceKey,
        semantic_types: Option<&[String]>,
        after_item_id: Option<&str>,
        limit: u32,
    ) -> ItemResult<ItemBodyCandidatePage> {
        crdt::validate_key(space)?;
        if !(1..=MAX_ITEM_PAGE).contains(&limit) {
            return Err(ItemError::InvalidPage);
        }
        let normalized_types = validate_semantic_types(semantic_types)?;
        let after_bytes = after_item_id
            .map(physical_keys::uuid_bytes)
            .transpose()
            .map_err(|_| ItemError::InvalidPage)?;
        let tx = self.item_query_snapshot().await?;
        let result = async {
            let Some(space_id) = physical_keys::find_space(&tx, space).await? else {
                return Ok(ItemBodyCandidatePage {
                    entries: Vec::new(),
                    through: after_item_id.map(str::to_owned),
                    has_more: false,
                });
            };
            let type_ids = match normalized_types.as_deref() {
                Some(types) => {
                    let ids = resolve_type_ids(&tx, space_id, types).await?;
                    if ids.is_empty() {
                        return Ok(ItemBodyCandidatePage {
                            entries: Vec::new(),
                            through: after_item_id.map(str::to_owned),
                            has_more: false,
                        });
                    }
                    Some(ids)
                }
                None => None,
            };
            let query = build_candidates_query(
                space,
                space_id,
                type_ids.as_deref(),
                after_bytes,
                false,
                limit,
            );
            let mut rows = db!(tx.query_all(&query))?;
            let has_more = rows.len() > limit as usize;
            rows.truncate(limit as usize);
            let mut entries = Vec::with_capacity(rows.len());
            for row in &rows {
                entries.push(decode_candidate_row(row)?);
            }
            let through = entries
                .last()
                .map(|entry| entry.item_id.clone())
                .or_else(|| after_item_id.map(str::to_owned));
            Ok(ItemBodyCandidatePage {
                entries,
                through,
                has_more,
            })
        }
        .await;
        finish_read(tx, result).await
    }

    /// Keyset-paginated scan of selected `weft_item_body_state` rows, returning
    /// those whose owning graph item is deleted or no longer carries a body.
    pub async fn item_body_stale_selected(
        &self,
        space: &ItemSpaceKey,
        after_item_id: Option<&str>,
        limit: u32,
    ) -> ItemResult<ItemBodyStalePage> {
        crdt::validate_key(space)?;
        if !(1..=MAX_ITEM_PAGE).contains(&limit) {
            return Err(ItemError::InvalidPage);
        }
        if let Some(after) = after_item_id {
            crdt::node_id(after).map_err(|_| ItemError::InvalidPage)?;
        }
        let tx = self.item_query_snapshot().await?;
        let result = async {
            let space_id = physical_keys::find_space(&tx, space).await?;
            scan_stale_selected_page(&tx, space, space_id, after_item_id, limit).await
        }
        .await;
        finish_read(tx, result).await
    }

    /// Consistent graph + body sync readiness snapshot for one Item space.
    /// Tracks graph head, body applied-version digest, and pending counts distinctly.
    pub async fn item_body_sync_readiness(
        &self,
        space: &ItemSpaceKey,
        semantic_types: Option<&[String]>,
    ) -> ItemResult<ItemBodySyncReadiness> {
        crdt::validate_key(space)?;
        let normalized_types = validate_semantic_types(semantic_types)?;
        let empty_version = crdt::encode_version(&[])?;
        let tx = self.item_query_snapshot().await?;
        let result = async {
            let pk = (space.app_id.clone(), space.workspace_id.clone());
            let graph = match db!(space_entity::Entity::find_by_id(pk).one(&tx))? {
                Some(row) => Some(persistence::state(&row)?),
                None => None,
            };
            let body_change_cursor = discovery::current_cursor(&tx, space).await?;
            let space_id = physical_keys::find_space(&tx, space).await?;

            let mut hasher =
                blake3::Hasher::new_derive_key("weft.item.body.applied-version-digest.v1");
            let mut total_alive_bodies = 0u64;
            let mut selected_bodies = 0u64;
            let mut ready_bodies = 0u64;
            let mut unselected_bodies = 0u64;
            let mut pending_bodies = 0u64;

            if let Some(space_id) = space_id {
                let type_ids = match normalized_types.as_deref() {
                    Some(types) => Some(resolve_type_ids(&tx, space_id, types).await?),
                    None => None,
                };
                if type_ids.as_ref().is_none_or(|ids| !ids.is_empty()) {
                    let mut after_bytes: Option<Vec<u8>> = None;
                    loop {
                        let query = build_candidates_query(
                            space,
                            space_id,
                            type_ids.as_deref(),
                            after_bytes.clone(),
                            true,
                            MAX_ITEM_PAGE,
                        );
                        let mut rows = db!(tx.query_all(&query))?;
                        let has_more = rows.len() > MAX_ITEM_PAGE as usize;
                        rows.truncate(MAX_ITEM_PAGE as usize);
                        let mut last_item_id: Option<String> = None;
                        for row in &rows {
                            let candidate = decode_candidate_row(row)?;
                            let body_present: Option<String> = row.try_get("", "body_present")?;
                            let applied_bytes = if body_present.is_some() {
                                let bytes: Vec<u8> = row
                                    .try_get::<Option<Vec<u8>>>("", "body_applied_version")?
                                    .ok_or(ItemError::Schema)?;
                                crdt::decode_version(&bytes)?;
                                bytes
                            } else {
                                empty_version.clone()
                            };
                            hasher.update(&(candidate.item_id.len() as u64).to_be_bytes());
                            hasher.update(candidate.item_id.as_bytes());
                            hasher.update(&(applied_bytes.len() as u64).to_be_bytes());
                            hasher.update(&applied_bytes);

                            total_alive_bodies += 1;
                            if candidate.selected {
                                selected_bodies += 1;
                                if candidate.availability != ItemBodyAvailability::Ready
                                    || candidate.pending > 0
                                {
                                    pending_bodies += 1;
                                }
                            } else {
                                unselected_bodies += 1;
                            }
                            if candidate.availability == ItemBodyAvailability::Ready
                                && candidate.pending == 0
                            {
                                ready_bodies += 1;
                            }
                            last_item_id = Some(candidate.item_id);
                        }
                        if !has_more {
                            break;
                        }
                        let Some(last) = last_item_id else {
                            break;
                        };
                        after_bytes = Some(physical_keys::uuid_bytes(&last)?);
                    }
                }
            }

            let mut deleted_selected_bodies = 0u64;
            let mut after_stale: Option<String> = None;
            loop {
                let page = scan_stale_selected_page(
                    &tx,
                    space,
                    space_id,
                    after_stale.as_deref(),
                    MAX_ITEM_PAGE,
                )
                .await?;
                deleted_selected_bodies += page.item_ids.len() as u64;
                if !page.has_more {
                    break;
                }
                after_stale = page.through;
            }

            let (graph_epoch, graph_head, graph_change_head, graph_pending, graph_applied_version) =
                match graph {
                    Some(state) => (
                        state.epoch,
                        state.head,
                        state.change_head,
                        state.pending,
                        state.applied_version,
                    ),
                    None => (String::new(), 0, 0, 0, Vec::new()),
                };

            Ok(ItemBodySyncReadiness {
                space: space.clone(),
                graph_epoch,
                graph_head,
                graph_change_head,
                graph_pending,
                graph_applied_version,
                body_change_cursor,
                body_applied_version_digest: hasher.finalize().to_hex().to_string(),
                total_alive_bodies,
                selected_bodies,
                ready_bodies,
                unselected_bodies,
                pending_bodies,
                deleted_selected_bodies,
            })
        }
        .await;
        finish_read(tx, result).await
    }
}

pub(super) fn validate_semantic_types(
    semantic_types: Option<&[String]>,
) -> ItemResult<Option<Vec<String>>> {
    let Some(types) = semantic_types else {
        return Ok(None);
    };
    if types.is_empty() {
        return Err(ItemError::InvalidPage);
    }
    Ok(Some(crdt::normalize_types(types)?))
}

async fn resolve_type_ids(
    tx: &DatabaseTransaction,
    space_id: i64,
    types: &[String],
) -> ItemResult<Vec<i64>> {
    let mut ids = Vec::with_capacity(types.len());
    for name in types {
        if let Some(id) = physical_keys::find_name(tx, space_id, name).await? {
            ids.push(id);
        }
    }
    Ok(ids)
}

pub(super) fn build_candidates_query(
    space: &ItemSpaceKey,
    space_id: i64,
    type_ids: Option<&[i64]>,
    after_bytes: Option<Vec<u8>>,
    include_applied_version: bool,
    limit: u32,
) -> SelectStatement {
    let mut query = Query::select();
    query
        .column((Alias::new("i"), Alias::new("item_id")))
        .column((Alias::new("i"), Alias::new("kind")))
        .column((Alias::new("i"), Alias::new("body_ref")))
        .expr_as(col("bs", "item_id"), Alias::new("body_present"))
        .expr_as(col("bs", "selected"), Alias::new("body_selected"))
        .expr_as(col("bs", "initialized"), Alias::new("body_initialized"))
        .expr_as(col("bs", "pending"), Alias::new("body_pending"));
    if include_applied_version {
        query.expr_as(
            col("bs", "applied_version"),
            Alias::new("body_applied_version"),
        );
    }
    if let Some(ids) = type_ids {
        if ids.is_empty() {
            query
                .from_as(Alias::new("weft_item"), Alias::new("i"))
                .and_where(Expr::val(false));
        } else {
            let matched = Query::select()
                .distinct()
                .expr_as(col("t", "owner_key"), Alias::new("local_id"))
                .from_as(Alias::new("weft_item_type"), Alias::new("t"))
                .and_where(col("t", "space_id").eq(space_id))
                .and_where(col("t", "owner_kind").eq(OwnerKind::Item.as_i64()))
                .and_where(col("t", "type_id").is_in(ids.iter().copied()))
                .to_owned();
            query.from_subquery(matched, Alias::new("matched")).join_as(
                JoinType::InnerJoin,
                Alias::new("weft_item"),
                Alias::new("i"),
                Cond::all()
                    .add(col("i", "space_id").eq(space_id))
                    .add(col("i", "local_id").eq(col("matched", "local_id"))),
            );
        }
    } else {
        query
            .from_as(Alias::new("weft_item"), Alias::new("i"))
            .and_where(col("i", "space_id").eq(space_id));
    }
    query
        .join_as(
            JoinType::LeftJoin,
            Alias::new("weft_item_body_state"),
            Alias::new("bs"),
            Cond::all()
                .add(col("bs", "app_id").eq(&space.app_id))
                .add(col("bs", "workspace_id").eq(&space.workspace_id))
                .add(col("bs", "item_id").eq(col("i", "body_ref"))),
        )
        .and_where(col("i", "alive").eq(true))
        .and_where(col("i", "body_ref").is_not_null())
        .and_where(col("i", "kind").is_in(["text", "structured"]));
    if let Some(after) = after_bytes {
        query.and_where(col("i", "item_id").gt(after));
    }
    query
        .order_by((Alias::new("i"), Alias::new("item_id")), Order::Asc)
        .limit(u64::from(limit) + 1);
    query
}

fn decode_candidate_row(row: &sea_orm::QueryResult) -> ItemResult<ItemBodyCandidate> {
    let item_id = physical_keys::uuid_result(row, "", "item_id")?;
    let kind = crdt::parse_kind(&row.try_get::<String>("", "kind")?)?;
    let body_ref: Option<String> = row.try_get("", "body_ref")?;
    if !kind.has_body() || body_ref.as_deref() != Some(item_id.as_str()) {
        return Err(ItemError::Schema);
    }
    let body_present: Option<String> = row.try_get("", "body_present")?;
    let (selected, availability, pending) = if body_present.is_some() {
        let selected = row
            .try_get::<Option<bool>>("", "body_selected")?
            .ok_or(ItemError::Schema)?;
        let initialized = row
            .try_get::<Option<bool>>("", "body_initialized")?
            .ok_or(ItemError::Schema)?;
        let pending = row
            .try_get::<Option<i32>>("", "body_pending")?
            .ok_or(ItemError::Schema)?;
        if pending < 0 {
            return Err(ItemError::Schema);
        }
        let availability = if initialized {
            ItemBodyAvailability::Ready
        } else {
            ItemBodyAvailability::AwaitingInitialization
        };
        (selected, availability, pending as u32)
    } else {
        (false, ItemBodyAvailability::NotLoaded, 0)
    };
    Ok(ItemBodyCandidate {
        item_id,
        kind,
        selected,
        availability,
        pending,
    })
}

async fn scan_stale_selected_page(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    space_id: Option<i64>,
    after_item_id: Option<&str>,
    limit: u32,
) -> ItemResult<ItemBodyStalePage> {
    let mut select = body_state::Entity::find()
        .select_only()
        .column(body_state::Column::ItemId)
        .filter(body_state::Column::AppId.eq(&space.app_id))
        .filter(body_state::Column::WorkspaceId.eq(&space.workspace_id))
        .filter(body_state::Column::Selected.eq(true));
    if let Some(after) = after_item_id {
        select = select.filter(body_state::Column::ItemId.gt(after));
    }
    let mut selected_ids = db!(select
        .order_by_asc(body_state::Column::ItemId)
        .limit(u64::from(limit) + 1)
        .into_tuple::<String>()
        .all(tx))?;
    let has_more = selected_ids.len() > limit as usize;
    selected_ids.truncate(limit as usize);
    for id in &selected_ids {
        crdt::node_id(id).map_err(|_| ItemError::Schema)?;
    }
    let through = selected_ids
        .last()
        .cloned()
        .or_else(|| after_item_id.map(str::to_owned));
    if selected_ids.is_empty() {
        return Ok(ItemBodyStalePage {
            item_ids: Vec::new(),
            through,
            has_more,
        });
    }
    let Some(space_id) = space_id else {
        return Ok(ItemBodyStalePage {
            item_ids: selected_ids,
            through,
            has_more,
        });
    };
    let uuids: Vec<Vec<u8>> = selected_ids
        .iter()
        .map(|id| physical_keys::uuid_bytes(id))
        .collect::<ItemResult<_>>()?;
    let mut item_query = Query::select();
    item_query
        .column(Alias::new("item_id"))
        .column(Alias::new("alive"))
        .column(Alias::new("kind"))
        .column(Alias::new("body_ref"))
        .from(Alias::new("weft_item"))
        .and_where(Expr::col(Alias::new("space_id")).eq(space_id))
        .and_where(Expr::col(Alias::new("item_id")).is_in(uuids));
    let rows = db!(tx.query_all(&item_query))?;
    let mut alive_eligible = std::collections::BTreeSet::new();
    for row in rows {
        let item_id = physical_keys::uuid_result(&row, "", "item_id")?;
        let alive: bool = row.try_get("", "alive")?;
        let kind = crdt::parse_kind(&row.try_get::<String>("", "kind")?)?;
        let body_ref: Option<String> = row.try_get("", "body_ref")?;
        if alive && kind.has_body() && body_ref.as_deref() == Some(item_id.as_str()) {
            alive_eligible.insert(item_id);
        }
    }
    let stale = selected_ids
        .into_iter()
        .filter(|id| !alive_eligible.contains(id))
        .collect();
    Ok(ItemBodyStalePage {
        item_ids: stale,
        through,
        has_more,
    })
}
