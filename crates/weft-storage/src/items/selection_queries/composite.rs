//! Thin public reads over the same admitted terminal-assertion relation.
use super::*;

pub(super) fn binding(
    key: &ItemSpaceKey,
    plan: &plan::Plan,
    context: &impl Serialize,
) -> ItemResult<String> {
    query_dsl::fingerprint(&(
        CURSOR_VERSION,
        key,
        plan.assertion_identity
            .as_ref()
            .ok_or(ItemError::InvalidPage)?,
        context,
    ))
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
    input: &QuerySource,
    selection: &ItemAssertionSelection,
    selector: Option<&ItemGroupSelector>,
) -> ItemResult<(plan::Plan, Option<ItemGroupSelector>)> {
    let plan = plan::Plan::assertions(input, key, selection, selector)?;
    let selector = selector
        .map(|s| validate::selector(&plan.unit_key.selector(s)?))
        .transpose()?;
    plan.admit(tx, key, input).await?;
    Ok((plan, selector))
}

impl Store {
    query_dsl::current_item_reads! {
    item_selection_assertion_count => item_selection_assertion_count_at(ItemAssertionCountRequest) -> DateCount;
    item_assertion_groups => item_assertion_groups_at(ItemAssertionGroupRequest) -> ItemGroupPage;
    item_assertion_group_lookup => item_assertion_group_lookup_at(ItemAssertionGroupLookupRequest) -> ItemGroupLookupResult;
    item_assertion_date_groups => item_assertion_date_groups_at(ItemAssertionDateGroupRequest) -> ItemSelectionDateGroupPage;
    }

    pub async fn item_selection_assertion_count_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        request: &ItemAssertionCountRequest,
    ) -> ItemResult<DateCount> {
        request.validate()?;
        self.read_item_query(
            key,
            point,
            Some(&request.selection.expected),
            async |tx, input| {
                let (plan, _) = plan(tx, key, input, &request.selection, None).await?;
                let select = assertions::count(&plan, request.mode);
                query_dsl::count(tx, &select, request.mode).await
            },
        )
        .await
    }

    pub async fn item_assertion_groups_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        request: &ItemAssertionGroupRequest,
    ) -> ItemResult<ItemGroupPage> {
        request.validate()?;
        self.read_item_query(
            key,
            point,
            Some(&request.selection.expected),
            async |tx, input| {
                let (plan, selector) =
                    plan(tx, key, input, &request.selection, Some(&request.selector)).await?;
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
                    input,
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
                cursor.groups(rows, request.limit)
            },
        )
        .await
    }

    pub async fn item_assertion_group_lookup_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        request: &ItemAssertionGroupLookupRequest,
    ) -> ItemResult<ItemGroupLookupResult> {
        request.validate()?;
        self.read_item_query(
            key,
            point,
            Some(&request.selection.expected),
            async |tx, input| {
                let (plan, selector) =
                    plan(tx, key, input, &request.selection, Some(&request.selector)).await?;
                groups::lookup(
                    tx,
                    input,
                    key,
                    &plan,
                    &selector.ok_or(ItemError::InvalidPage)?,
                    &request.value_kind,
                    &request.value_hash,
                )
                .await
            },
        )
        .await
    }

    pub async fn item_assertion_date_groups_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        request: &ItemAssertionDateGroupRequest,
    ) -> ItemResult<ItemSelectionDateGroupPage> {
        request.validate()?;
        self.read_item_query(
            key,
            point,
            Some(&request.selection.expected),
            async |tx, input| {
                let (plan, _) = plan(tx, key, input, &request.selection, None).await?;
                let binding = queries::read_point_binding(
                    point,
                    &binding(key, &plan, &"assertion_calendar")?,
                )?;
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
                            tx,
                            None, // The date plan was built from the constrained assertion witnesses.
                            &binding,
                            &page,
                            input.version().clone(),
                        )
                        .await?,
                )
            },
        )
        .await
    }
}
