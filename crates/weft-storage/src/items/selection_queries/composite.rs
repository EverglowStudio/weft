//! Thin public reads over the same admitted terminal-assertion relation.
use super::*;

pub(super) fn binding(
    key: &ItemSpaceKey,
    plan: &plan::Plan,
    context: &impl Serialize,
) -> ItemResult<String> {
    let bytes = serde_json::to_vec(&(
        CURSOR_VERSION,
        key,
        plan.assertion_identity
            .as_ref()
            .ok_or(ItemError::InvalidPage)?,
        context,
    ))
    .map_err(|_| ItemError::InvalidPage)?;
    Ok(blake3::hash(&bytes).to_hex().to_string())
}

fn raw(selection: &ItemAssertionSelection) -> ItemResult<validate::Budget> {
    let mut budget = validate::Budget::default();
    budget.assertions(selection)?;
    Ok(budget)
}
fn page(after: &str, limit: u32) -> ItemResult<()> {
    if after.len() > MAX_CURSOR || !(1..=MAX_ITEM_PAGE).contains(&limit) {
        return Err(ItemError::InvalidPage);
    }
    Ok(())
}
impl ItemAssertionCountRequest {
    pub fn validate(&self) -> ItemResult<()> {
        raw(&self.selection)?;
        transport::bounded_json(self, MAX_ITEM_COMMAND_BYTES)?;
        Ok(())
    }
}
impl ItemAssertionGroupRequest {
    pub fn validate(&self) -> ItemResult<()> {
        raw(&self.selection)?.selector(&self.selector)?;
        page(&self.after, self.limit)?;
        transport::bounded_json(self, MAX_ITEM_COMMAND_BYTES)?;
        Ok(())
    }
}
impl ItemAssertionGroupLookupRequest {
    pub fn validate(&self) -> ItemResult<()> {
        raw(&self.selection)?.selector(&self.selector)?;
        if !matches!(self.selector, ItemGroupSelector::Property { .. })
            || !matches!(
                self.value_kind.as_str(),
                "null" | "bool" | "integer" | "float" | "string"
            )
            || self.value_hash.len() != 64
            || unhex(&self.value_hash)?.len() != 32
        {
            return Err(ItemError::InvalidPage);
        }
        transport::bounded_json(self, MAX_ITEM_COMMAND_BYTES)?;
        Ok(())
    }
}
impl ItemAssertionDateGroupRequest {
    pub fn validate(&self) -> ItemResult<()> {
        raw(&self.selection)?;
        if self.selection.dates.is_none() {
            return Err(ItemError::InvalidPage);
        }
        page(&self.after, self.limit)?;
        transport::bounded_json(self, MAX_ITEM_COMMAND_BYTES)?;
        Ok(())
    }
}

async fn plan(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    point: &ItemReadPoint,
    selection: &ItemAssertionSelection,
    selector: Option<&ItemGroupSelector>,
) -> ItemResult<(QuerySource, plan::Plan, Option<ItemGroupSelector>)> {
    let input = QuerySource::resolve(tx, key, point).await?;
    if input.version() != &selection.expected {
        return Err(ItemError::StaleVersion);
    }
    let plan = plan::Plan::assertions(&input, key, selection, selector)?;
    let selector = selector
        .map(|s| validate::selector(&plan.unit_key.selector(s)?))
        .transpose()?;
    plan.admit(tx, key, &input).await?;
    Ok((input, plan, selector))
}

impl Store {
    pub async fn item_selection_assertion_count(
        &self,
        key: &ItemSpaceKey,
        request: &ItemAssertionCountRequest,
    ) -> ItemResult<DateCount> {
        self.item_selection_assertion_count_at(key, &ItemReadPoint::Current, request)
            .await
    }
    pub async fn item_selection_assertion_count_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        request: &ItemAssertionCountRequest,
    ) -> ItemResult<DateCount> {
        request.validate()?;
        let tx = self.item_query_snapshot().await?;
        let result = async {
            let (_, plan, _) = plan(&tx, key, point, &request.selection, None).await?;
            let select = assertions::count(&plan, request.mode);
            graph_queries::require_bindings(tx.get_database_backend(), &select)?;
            let row = db!(tx.query_one(&select))?.ok_or(ItemError::Schema)?;
            let value =
                u64::try_from(row.try_get::<i64>("", "n")?).map_err(|_| ItemError::Schema)?;
            let exact = match request.mode {
                DateCountMode::Exact => true,
                DateCountMode::Threshold { threshold } => value <= u64::from(threshold),
            };
            Ok(DateCount { value, exact })
        }
        .await;
        queries::finish_read(tx, result).await
    }

    pub async fn item_assertion_groups(
        &self,
        key: &ItemSpaceKey,
        request: &ItemAssertionGroupRequest,
    ) -> ItemResult<ItemGroupPage> {
        self.item_assertion_groups_at(key, &ItemReadPoint::Current, request)
            .await
    }
    pub async fn item_assertion_groups_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        request: &ItemAssertionGroupRequest,
    ) -> ItemResult<ItemGroupPage> {
        request.validate()?;
        let tx = self.item_query_snapshot().await?;
        let result = async {
            let (input, plan, selector) =
                plan(&tx, key, point, &request.selection, Some(&request.selector)).await?;
            let selector = selector.ok_or(ItemError::InvalidPage)?;
            let binding = queries::read_point_binding(
                point,
                &binding(
                    key,
                    &plan,
                    &("assertion_groups", &selector, request.direction),
                )?,
            )?;
            let mut cursor = Cursor::new(&request.after, binding, input.version().clone())?;
            let after = match &cursor.position {
                Position::Start => None,
                Position::Group { key } => Some(key),
                _ => return Err(ItemError::InvalidPage),
            };
            let mut select = groups::select(
                &input,
                key,
                &plan,
                &selector,
                request.direction,
                after,
                tx.get_database_backend(),
                request.limit,
            )?;
            if cursor.done {
                select.and_where(Expr::val(false));
            }
            graph_queries::require_bindings(tx.get_database_backend(), &select)?;
            let rows = db!(tx.query_all(&select))?;
            let mut has_more = rows.len() > request.limit as usize;
            let (mut entries, mut bytes) = (Vec::new(), 0);
            for row in rows.into_iter().take(request.limit as usize) {
                let value = groups::Key::row(&row)?.value()?;
                if !fits(&value, &mut bytes, entries.is_empty())? {
                    has_more = true;
                    break;
                }
                cursor.position = Position::Group {
                    key: groups::Position::row(&row)?,
                };
                entries.push(value);
            }
            cursor.done = !has_more;
            bounded(ItemGroupPage {
                entries,
                through: cursor.encode()?,
                has_more,
                version: cursor.stamp,
            })
        }
        .await;
        queries::finish_read(tx, result).await
    }

    pub async fn item_assertion_group_lookup(
        &self,
        key: &ItemSpaceKey,
        request: &ItemAssertionGroupLookupRequest,
    ) -> ItemResult<ItemGroupLookupResult> {
        self.item_assertion_group_lookup_at(key, &ItemReadPoint::Current, request)
            .await
    }
    pub async fn item_assertion_group_lookup_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        request: &ItemAssertionGroupLookupRequest,
    ) -> ItemResult<ItemGroupLookupResult> {
        request.validate()?;
        let tx = self.item_query_snapshot().await?;
        let result = async {
            let (input, plan, selector) =
                plan(&tx, key, point, &request.selection, Some(&request.selector)).await?;
            let select = groups::lookup(
                &input,
                key,
                &plan,
                &selector.ok_or(ItemError::InvalidPage)?,
                &request.value_kind,
                unhex(&request.value_hash)?,
                tx.get_database_backend(),
            )?;
            graph_queries::require_bindings(tx.get_database_backend(), &select)?;
            let rows = db!(tx.query_all(&select))?;
            if rows.len() > MAX_ITEM_PAGE as usize {
                return Err(ItemError::Capacity);
            }
            let entries = rows
                .iter()
                .map(|row| groups::Key::row(row)?.value())
                .collect::<ItemResult<Vec<_>>>()?;
            bounded(ItemGroupLookupResult {
                entries,
                version: input.version().clone(),
            })
        }
        .await;
        queries::finish_read(tx, result).await
    }

    pub async fn item_assertion_date_groups(
        &self,
        key: &ItemSpaceKey,
        request: &ItemAssertionDateGroupRequest,
    ) -> ItemResult<ItemSelectionDateGroupPage> {
        self.item_assertion_date_groups_at(key, &ItemReadPoint::Current, request)
            .await
    }
    pub async fn item_assertion_date_groups_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        request: &ItemAssertionDateGroupRequest,
    ) -> ItemResult<ItemSelectionDateGroupPage> {
        request.validate()?;
        let tx = self.item_query_snapshot().await?;
        let result = async {
            let (input, plan, _) = plan(&tx, key, point, &request.selection, None).await?;
            let binding =
                queries::read_point_binding(point, &binding(key, &plan, &"assertion_calendar")?)?;
            let mut units = Query::select();
            plan.unit_key.project(&mut units, "u", true);
            units.from_as(Alias::new("selection_units"), Alias::new("u"));
            let page = ItemSelectionDateGroupRequest {
                scope: request.selection.scope.clone(),
                granularity: request.granularity,
                parent: request.parent,
                direction: request.direction,
                after: request.after.clone(),
                limit: request.limit,
                expected: request.selection.expected.clone(),
            };
            bounded(
                plan.date
                    .as_ref()
                    .ok_or(ItemError::InvalidPage)?
                    .calendar_groups(
                        &tx,
                        plan.finish(units),
                        &binding,
                        &page,
                        input.version().clone(),
                    )
                    .await?,
            )
        }
        .await;
        queries::finish_read(tx, result).await
    }
}
