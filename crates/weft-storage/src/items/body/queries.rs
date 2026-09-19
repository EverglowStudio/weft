use super::*;

impl Store {
    /// Reads the watch header and initialization bit without fetching text or a
    /// checkpoint. Missing bodies remain absent from persistent storage.
    pub async fn item_body_state(&self, key: &ItemBodyKey) -> ItemResult<ItemBodyState> {
        validate_key(key)?;
        match db!(header(key, false).one(&self.connection))? {
            Some(row) => state(&row),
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
        let tx = persistence::begin(self).await?;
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
        let mut rows = db!(body_state::Entity::find()
            .select_only()
            .columns([ItemId, PeerId, Head, AppliedVersion, Pending])
            .expr(
                Expr::col(Text)
                    .is_not_null()
                    .or(Expr::col(Structured).is_not_null())
            )
            .filter(AppId.eq(&space.app_id))
            .filter(WorkspaceId.eq(&space.workspace_id))
            .filter(Selected.eq(true))
            .filter(ItemId.gt(after_id))
            .order_by_asc(ItemId)
            .limit(u64::from(limit) + 1)
            .into_tuple::<(String, String, i64, Vec<u8>, i32, bool)>()
            .all(&self.connection))?;
        let has_more = rows.len() > limit as usize;
        rows.truncate(limit as usize);
        let mut through = after.to_owned();
        let mut entries = Vec::with_capacity(rows.len());
        for (item_id, peer, head, applied, pending, ready) in rows {
            crdt::node_id(&item_id).map_err(|_| ItemError::Schema)?;
            if head < 0
                || head as usize > MAX_ITEM_BODY_BATCHES
                || pending < 0
                || i64::from(pending) > head
            {
                return Err(ItemError::Schema);
            }
            through = serde_json::to_string(&(space, "body_selected", &item_id))
                .map_err(|_| ItemError::Schema)?;
            entries.push(ItemBodyState {
                key: ItemBodyKey {
                    space: space.clone(),
                    item_id,
                },
                peer_id: Some(peer.parse().map_err(|_| ItemError::Schema)?),
                head: head as u64,
                applied_version: crdt::decode_version(&applied)?,
                pending: pending as u32,
                selected: true,
                availability: if ready {
                    ItemBodyAvailability::Ready
                } else {
                    ItemBodyAvailability::AwaitingInitialization
                },
            });
        }
        Ok(ItemBodyList {
            entries,
            through,
            has_more,
        })
    }
}
