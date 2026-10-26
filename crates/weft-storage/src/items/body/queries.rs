use super::*;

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
        let tx = persistence::begin_transaction(self).await?;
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
}
