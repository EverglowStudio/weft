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

fn page(after: &str, limit: u32) -> ItemResult<()> {
    if after.len() > MAX_CURSOR || !(1..=MAX_ITEM_PAGE).contains(&limit) {
        return Err(ItemError::InvalidPage);
    }
    Ok(())
}
impl ItemAssertionCountRequest {
    pub fn validate(&self) -> ItemResult<()> {
        Scope::Assertions(&self.selection).budget()?;
        transport::bounded_json(self, MAX_ITEM_COMMAND_BYTES)?;
        Ok(())
    }
}
impl ItemAssertionGroupRequest {
    pub fn validate(&self) -> ItemResult<()> {
        Scope::Assertions(&self.selection)
            .budget()?
            .selector(&self.selector)?;
        page(&self.after, self.limit)?;
        transport::bounded_json(self, MAX_ITEM_COMMAND_BYTES)?;
        Ok(())
    }
}
impl ItemAssertionGroupLookupRequest {
    pub fn validate(&self) -> ItemResult<()> {
        Scope::Assertions(&self.selection)
            .budget()?
            .selector(&self.selector)?;
        lookup_key(&self.selector, &self.value_kind, &self.value_hash)?;
        transport::bounded_json(self, MAX_ITEM_COMMAND_BYTES)?;
        Ok(())
    }
}
impl ItemAssertionDateGroupRequest {
    pub fn validate(&self) -> ItemResult<()> {
        Scope::Assertions(&self.selection).budget()?;
        if self.selection.dates.is_none() {
            return Err(ItemError::InvalidPage);
        }
        page(&self.after, self.limit)?;
        transport::bounded_json(self, MAX_ITEM_COMMAND_BYTES)?;
        Ok(())
    }
}

fn lookup_key(selector: &ItemGroupSelector, kind: &str, hash: &str) -> ItemResult<()> {
    if !matches!(selector, ItemGroupSelector::Property { .. })
        || !matches!(kind, "null" | "bool" | "integer" | "float" | "string")
        || hash.len() != 64
    {
        return Err(ItemError::InvalidPage);
    }
    unhex(hash).map(drop)
}

impl ItemGroupLookupRequest {
    pub fn validate(&self) -> ItemResult<()> {
        let mut budget = validate::Budget::default();
        budget.scope(&self.scope)?;
        budget.selector(&self.selector)?;
        lookup_key(&self.selector, &self.value_kind, &self.value_hash)?;
        self.expected.validate()?;
        transport::bounded_json(self, MAX_ITEM_COMMAND_BYTES)?;
        Ok(())
    }
}

impl ItemSelectionDateGroupRequest {
    pub fn validate(&self) -> ItemResult<()> {
        let mut budget = validate::Budget::default();
        budget.scope(&self.scope)?;
        if !matches!(self.scope.selection, ItemSelection::Dated { .. })
            || !(1..=MAX_ITEM_PAGE).contains(&self.limit)
            || self.after.len() > MAX_CURSOR
        {
            return Err(ItemError::InvalidPage);
        }
        self.expected.validate()?;
        transport::bounded_json(self, MAX_ITEM_COMMAND_BYTES)?;
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(super) enum Scope<'a> {
    Units(&'a ItemSelectionScope),
    Assertions(&'a ItemAssertionSelection),
}

impl Scope<'_> {
    pub(super) fn budget(self) -> ItemResult<validate::Budget> {
        let mut budget = validate::Budget::default();
        match self {
            Self::Units(scope) => budget.scope(scope)?,
            Self::Assertions(selection) => budget.assertions(selection)?,
        };
        Ok(budget)
    }

    pub(super) fn plan(
        self,
        read: Snapshot<'_>,
        selector: Option<&ItemGroupSelector>,
    ) -> ItemResult<(plan::Plan, Option<ItemGroupSelector>)> {
        let Snapshot { input, key, .. } = read;
        let (plan, selector) = match self {
            Self::Units(scope) => {
                let selector = selector.map(validate::selector).transpose()?;
                let plan = if let Some(selector) = &selector {
                    let mut plan = plan::Plan::for_groups(input, key, scope, selector)?;
                    plan.add_selector(selector)?;
                    plan
                } else {
                    plan::Plan::new(input, key, scope)?
                };
                (plan, selector)
            }
            Self::Assertions(selection) => {
                let plan = plan::Plan::assertions(input, key, selection, selector)?;
                let selector = selector
                    .map(|s| validate::selector(&plan.unit_key.selector(s)?))
                    .transpose()?;
                (plan, selector)
            }
        };
        Ok((plan, selector))
    }

    async fn lookup(
        self,
        read: Snapshot<'_>,
        selector: &ItemGroupSelector,
        kind: &str,
        hash: &str,
    ) -> ItemResult<ItemGroupLookupResult> {
        let (plan, selector) = self.plan(read, Some(selector))?;
        plan.admit(read.tx).await?;
        groups::lookup(
            read.tx,
            &plan,
            &selector.ok_or(ItemError::InvalidPage)?,
            kind,
            hash,
        )
        .await
    }

    async fn calendar(
        self,
        read: Snapshot<'_>,
        request: &ItemSelectionDateGroupRequest,
    ) -> ItemResult<ItemSelectionDateGroupPage> {
        let (plan, _) = self.plan(read, None)?;
        plan.admit(read.tx).await?;
        let (binding, units) = match self {
            Self::Units(_) => (
                plan.binding(read.key, &"selection_calendar")?,
                plan.calendar_units(request)?,
            ),
            Self::Assertions(_) => (binding(read.key, &plan, &"assertion_calendar")?, None),
        };
        bounded(
            plan.date
                .as_ref()
                .ok_or(ItemError::InvalidPage)?
                .calendar_groups(
                    read.tx,
                    units,
                    &read.binding(&binding)?,
                    request,
                    read.input.version().clone(),
                )
                .await?,
        )
    }
}

impl Store {
    query_dsl::snapshot_reads! {
        item_selection_assertion_count => item_selection_assertion_count_at(ItemAssertionCountRequest) -> DateCount: read, selection.expected;
        item_assertion_groups => item_assertion_groups_at(ItemAssertionGroupRequest) -> ItemGroupPage: read, selection.expected;
        item_assertion_group_lookup => item_assertion_group_lookup_at(ItemAssertionGroupLookupRequest) -> ItemGroupLookupResult: read, selection.expected;
        item_assertion_date_groups => item_assertion_date_groups_at(ItemAssertionDateGroupRequest) -> ItemSelectionDateGroupPage: read, selection.expected;
        item_selection_date_groups => item_selection_date_groups_at(ItemSelectionDateGroupRequest) -> ItemSelectionDateGroupPage: read, expected;
        item_selection_group_lookup => item_selection_group_lookup_at(ItemGroupLookupRequest) -> ItemGroupLookupResult: read, expected;
    }
}

impl ItemAssertionCountRequest {
    async fn read(&self, read: Snapshot<'_>) -> ItemResult<DateCount> {
        let (plan, _) = Scope::Assertions(&self.selection).plan(read, None)?;
        plan.admit(read.tx).await?;
        query_dsl::count(read.tx, &assertions::count(&plan, self.mode), self.mode).await
    }
}
impl ItemAssertionGroupRequest {
    async fn read(&self, read: Snapshot<'_>) -> ItemResult<ItemGroupPage> {
        let (plan, selector) =
            Scope::Assertions(&self.selection).plan(read, Some(&self.selector))?;
        plan.admit(read.tx).await?;
        let selector = selector.ok_or(ItemError::InvalidPage)?;
        let binding = read.binding(&binding(
            read.key,
            &plan,
            &("assertion_groups", &selector, self.direction),
        )?)?;
        let mut cursor = Cursor::new(&self.after, binding, read.input.version().clone())?;
        let select = cursor.group_select(&plan, &selector, self.direction, self.limit)?;
        cursor.groups(read.all(&select).await?, self.limit)
    }
}
impl ItemGroupLookupRequest {
    async fn read(&self, read: Snapshot<'_>) -> ItemResult<ItemGroupLookupResult> {
        Scope::Units(&self.scope)
            .lookup(read, &self.selector, &self.value_kind, &self.value_hash)
            .await
    }
}
impl ItemAssertionGroupLookupRequest {
    async fn read(&self, read: Snapshot<'_>) -> ItemResult<ItemGroupLookupResult> {
        Scope::Assertions(&self.selection)
            .lookup(read, &self.selector, &self.value_kind, &self.value_hash)
            .await
    }
}
impl ItemSelectionDateGroupRequest {
    async fn read(&self, read: Snapshot<'_>) -> ItemResult<ItemSelectionDateGroupPage> {
        Scope::Units(&self.scope).calendar(read, self).await
    }
}
impl ItemAssertionDateGroupRequest {
    async fn read(&self, read: Snapshot<'_>) -> ItemResult<ItemSelectionDateGroupPage> {
        let groups = ItemSelectionDateGroupRequest {
            scope: self.selection.scope.clone(),
            granularity: self.granularity,
            parent: self.parent,
            direction: self.direction,
            after: self.after.clone(),
            limit: self.limit,
            expected: self.selection.expected.clone(),
        };
        Scope::Assertions(&self.selection)
            .calendar(read, &groups)
            .await
    }
}
