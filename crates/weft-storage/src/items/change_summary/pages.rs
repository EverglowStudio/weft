//! A large operation still owns one SQL row and one change sequence. Keep
//! complete owner differences together and seal the entire ordered page set
//! before it can be used as evidence.
use super::*;

const MAGIC: &[u8] = b"WCS1";
const MAX_PAGES: usize = MAX_ITEM_PAGE_BYTES / MAX_CHANGE_SUMMARY_BYTES;

/// Only the current group of owner differences is retained for splitting.
/// A single unrepresentable owner invalidates the whole operation.
#[derive(Default)]
pub(in crate::items) struct CommitSummary {
    pending: Vec<ItemChangeSummary>,
    pages: Vec<Vec<u8>>,
    unavailable: bool,
}

impl CommitSummary {
    pub(in crate::items) fn record(
        &mut self,
        record: impl FnOnce(&mut ItemChangeSummary) -> ItemResult<()>,
    ) -> ItemResult<()> {
        let mut owner = ItemChangeSummary::default();
        record(&mut owner)?;
        if self.unavailable
            || owner.exceeds_page()
            || owner
                .property_paths
                .iter()
                .flatten()
                .map(String::len)
                .sum::<usize>()
                > MAX_CHANGE_SUMMARY_BYTES
        {
            self.unavailable = true;
            return Ok(());
        }
        self.pending.push(owner);
        if self.pending.len() == MAX_CHANGE_SUMMARY_IDS {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> ItemResult<()> {
        if !self.pending.is_empty() && !self.unavailable {
            self.unavailable = !encode_pages(&self.pending, &mut self.pages)?;
            self.pending.clear();
        }
        Ok(())
    }

    pub(in crate::items) fn encoded(mut self) -> ItemResult<Option<Vec<u8>>> {
        self.flush()?;
        if self.unavailable {
            return Ok(None);
        }
        match self.pages.len() {
            0 => ItemChangeSummary::default().encoded(),
            1 => Ok(self.pages.pop()),
            _ => {
                // Compact JSON never contains a literal newline. A digest over
                // every frame detects truncation even at a page boundary.
                let payload = self.pages.join(&b'\n');
                let mut bytes = Vec::with_capacity(MAGIC.len() + blake3::OUT_LEN + payload.len());
                bytes.extend_from_slice(MAGIC);
                bytes.extend_from_slice(blake3::hash(&payload).as_bytes());
                bytes.extend_from_slice(&payload);
                Ok((bytes.len() <= MAX_ITEM_PAGE_BYTES).then_some(bytes))
            }
        }
    }
}

fn encode_pages(owners: &[ItemChangeSummary], pages: &mut Vec<Vec<u8>>) -> ItemResult<bool> {
    if pages.len() == MAX_PAGES {
        return Ok(false);
    }
    if let Some(summary) = summarize(owners.iter().cloned())
        && let Some(page) = summary.encoded()?
    {
        pages.push(page);
        return Ok(true);
    }
    if owners.len() == 1 {
        return Ok(false);
    }
    let (left, right) = owners.split_at(owners.len() / 2);
    Ok(encode_pages(left, pages)? && encode_pages(right, pages)?)
}

pub(super) fn multiple(bytes: &[u8]) -> bool {
    bytes.starts_with(MAGIC)
}

fn decode_page(bytes: &[u8]) -> ItemResult<ItemChangeSummary> {
    if bytes.is_empty() || bytes.len() > MAX_CHANGE_SUMMARY_BYTES {
        return Err(ItemError::Schema);
    }
    serde_json::from_slice(bytes).map_err(|_| ItemError::Schema)
}

pub(super) fn decode(bytes: &[u8]) -> ItemResult<Option<ItemChangeSummary>> {
    let Some(framed) = bytes.strip_prefix(MAGIC) else {
        let page = decode_page(bytes)?;
        return Ok((!page.exceeds_page()).then_some(page));
    };
    let (digest, payload) = framed
        .split_at_checked(blake3::OUT_LEN)
        .ok_or(ItemError::Schema)?;
    if bytes.len() > MAX_ITEM_PAGE_BYTES || digest != blake3::hash(payload).as_bytes() {
        return Err(ItemError::Schema);
    }
    let mut complete = ItemChangeSummary::default();
    let mut count = 0;
    for frame in payload.split(|byte| *byte == b'\n') {
        count += 1;
        if count > MAX_PAGES {
            return Err(ItemError::Schema);
        }
        let page = decode_page(frame)?;
        if page.exceeds_page() {
            return Ok(None);
        }
        complete.merge(page);
    }
    if count < 2 {
        return Err(ItemError::Schema);
    }
    Ok(Some(complete))
}

/// The offline caller has excluded writers and checked the row byte limit.
/// Keep the original length-only check for ordinary records. Read one framed
/// commit at a time, including small envelopes split by the set limits.
pub(crate) async fn check_paged_summaries(
    connection: &impl ConnectionTrait,
) -> Result<(), crate::StoreError> {
    use operation::Column::{AppId, BatchId, ChangeSummary, WorkspaceId};
    let length: Expr = Func::cust("length").arg(Expr::col(ChangeSummary)).into();
    // A JSON page cannot start with 'W'. Match even a truncated envelope.
    let prefix: Expr = Func::cust("substr")
        .args([Expr::col(ChangeSummary), Expr::val(1_i32), Expr::val(1_i32)])
        .into();
    let paged = length
        .gt(MAX_CHANGE_SUMMARY_BYTES as i32)
        .or(prefix.eq(MAGIC[..1].to_vec()));
    let mut after: Option<Expr> = None;
    loop {
        let mut row = operation::Entity::find()
            .select_only()
            .columns([AppId, WorkspaceId, BatchId, ChangeSummary])
            .filter(paged.clone())
            .order_by_asc(AppId)
            .order_by_asc(WorkspaceId)
            .order_by_asc(BatchId);
        if let Some(cursor) = after {
            row = row.filter(Expr::tuple([AppId, WorkspaceId, BatchId].map(Expr::col)).gt(cursor));
        }
        let Some((app, workspace, batch, bytes)) = db!(row
            .into_tuple::<(String, String, String, Vec<u8>)>()
            .one(connection))?
        else {
            return Ok(());
        };
        if !matches!(decode(&bytes), Ok(Some(_))) {
            return Err(crate::StoreError::Schema);
        }
        after = Some(Expr::tuple([app, workspace, batch].map(Expr::val)));
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;

    #[test]
    fn exceeding_the_commit_budget_discards_all_preceding_pages() {
        let mut summary = CommitSummary::default();
        for i in 0..=MAX_PAGES {
            summary
                .record(|page| {
                    page.touched_item_ids.insert(i.to_string());
                    // Distinct paths that fit individually but never in pairs.
                    page.property_paths.insert(vec![
                        i.to_string(),
                        "x".repeat(MAX_CHANGE_SUMMARY_BYTES / 2),
                    ]);
                    Ok(())
                })
                .unwrap();
        }
        assert_eq!(summary.encoded(), Ok(None));
    }

    #[tokio::test]
    async fn rollback_or_truncation_cannot_publish_a_partial_page_set() {
        let store = Store::open("sqlite::memory:").await.unwrap();
        let key = ItemSpaceKey {
            app_id: "summary".into(),
            workspace_id: "atomic".into(),
        };
        let before = ItemReadVersion::from(&store.item_state(&key).await.unwrap());
        let creates = (0..=MAX_CHANGE_SUMMARY_IDS)
            .map(|i| ItemMutation::Create {
                temp_id: format!("id-{i}"),
                kind: ItemContentKind::Metadata,
                types: vec![],
                title: format!("Item {i}"),
                properties: ItemProperties::new(),
                file: None,
            })
            .collect::<Vec<_>>();
        let tx = persistence::begin(&store).await.unwrap();
        let staged = store
            .item_mutate_in_transaction(&tx, &key, "create", None, &creates)
            .await
            .unwrap();
        let after = ItemReadVersion::from(&staged.state);
        assert!(
            Store::item_can_publish_pinned(&tx, &key, &before, &after)
                .await
                .unwrap()
        );
        tx.rollback().await.unwrap();
        assert_eq!(
            ItemReadVersion::from(&store.item_state(&key).await.unwrap()),
            before
        );

        let committed = store
            .item_mutate(&key, "create", None, &creates)
            .await
            .unwrap();
        assert!(!committed.receipt.duplicate);
        assert_eq!(ItemReadVersion::from(&committed.state), after);
        assert_eq!(
            store.item_rebuild_from_genesis(&key).await.unwrap(),
            committed.state
        );
        let mut row = persistence::operations(&key)
            .one(store.connection())
            .await
            .unwrap()
            .unwrap();
        let mut bytes = row.change_summary.take().unwrap();
        let payload = &bytes[MAGIC.len() + blake3::OUT_LEN..];
        let mut ids = BTreeSet::new();
        for frame in payload.split(|byte| *byte == b'\n') {
            assert!(frame.len() <= MAX_CHANGE_SUMMARY_BYTES);
            let page = decode_page(frame).unwrap();
            assert!(page.touched_item_ids.len() <= MAX_CHANGE_SUMMARY_IDS);
            ids.extend(page.touched_item_ids);
        }
        assert_eq!(ids, committed.created_items.into_values().collect());
        // Lose the entire last frame. The surviving JSON pages still decode.
        bytes.truncate(bytes.iter().rposition(|byte| *byte == b'\n').unwrap());
        operation::Entity::update_many()
            .col_expr(operation::Column::ChangeSummary, Expr::val(bytes))
            .filter(operation::Column::BatchId.eq(row.batch_id))
            .exec(store.connection())
            .await
            .unwrap();
        assert_eq!(
            store
                .item_change_summary_window_through_filtered(
                    &key,
                    &before,
                    &after,
                    after.change_head,
                    |_| false,
                )
                .await,
            Err(ItemError::Schema)
        );
        assert!(matches!(
            Store::check_offline(store.connection()).await,
            Err(crate::StoreError::Schema)
        ));
        let tx = store.item_query_snapshot().await.unwrap();
        assert_eq!(
            Store::item_can_publish_pinned(&tx, &key, &before, &after).await,
            Err(ItemError::Schema)
        );
        tx.rollback().await.unwrap();
        store.close().await.unwrap();
    }
}
