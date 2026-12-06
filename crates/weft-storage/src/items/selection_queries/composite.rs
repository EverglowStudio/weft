//! Thin public reads over the same admitted terminal-assertion relation.
use super::*;

impl ItemAssertionGroupLookupRequest {
    pub fn validate(&self) -> ItemResult<()> {
        Scope::Assertions(&self.selection)
            .budget()?
            .selector(&self.selector)?;
        lookup_key(&self.selector, &self.value_kind, &self.value_hash)?;
        command(self)
    }
}
impl ItemAssertionDateGroupRequest {
    pub fn validate(&self) -> ItemResult<()> {
        Scope::Assertions(&self.selection).budget()?;
        if self.selection.dates.is_none() {
            return Err(ItemError::InvalidPage);
        }
        query_dsl::validate_page(&self.after, self.limit)?;
        command(self)
    }
}

fn lookup_key(selector: &ItemGroupSelector, kind: &str, hash: &str) -> ItemResult<()> {
    if !matches!(selector, ItemGroupSelector::Property { .. })
        || !matches!(kind, "null" | "bool" | "integer" | "float" | "string")
    {
        return Err(ItemError::InvalidPage);
    }
    query_dsl::hash_bytes(hash).map(drop)
}

impl ItemGroupLookupRequest {
    pub fn validate(&self) -> ItemResult<()> {
        Scope::Units(&self.scope)
            .budget()?
            .selector(&self.selector)?;
        lookup_key(&self.selector, &self.value_kind, &self.value_hash)?;
        self.expected.validate()?;
        command(self)
    }
}

impl ItemSelectionDateGroupRequest {
    pub fn validate(&self) -> ItemResult<()> {
        Scope::Units(&self.scope).budget()?;
        if !matches!(self.scope.selection, ItemSelection::Dated { .. }) {
            return Err(ItemError::InvalidPage);
        }
        query_dsl::validate_page(&self.after, self.limit)?;
        self.expected.validate()?;
        command(self)
    }
}

#[derive(Clone, Copy)]
pub(super) enum Scope<'a> {
    Units(&'a ItemSelectionScope),
    Assertions(&'a ItemAssertionSelection),
}

impl<'a> Scope<'a> {
    pub(super) fn expected(self) -> Option<&'a ItemReadVersion> {
        match self {
            Self::Units(_) => None,
            Self::Assertions(selection) => Some(&selection.expected),
        }
    }
    pub(super) fn tag<T>(self, units: T, assertions: T) -> T {
        match self {
            Self::Units(_) => units,
            Self::Assertions(_) => assertions,
        }
    }

    pub(super) fn budget(self) -> ItemResult<validate::Budget> {
        let mut budget = validate::Budget::default();
        match self {
            Self::Units(scope) => budget.scope(scope)?,
            Self::Assertions(selection) => budget.assertions(selection)?,
        };
        Ok(budget)
    }

    pub(super) async fn plan(
        self,
        read: Snapshot<'_>,
        selector: Option<&ItemGroupSelector>,
    ) -> ItemResult<(plan::Plan, Option<ItemGroupSelector>)> {
        self.plan_with(read, selector, true).await
    }

    async fn plan_with(
        self,
        read: Snapshot<'_>,
        selector: Option<&ItemGroupSelector>,
        materialize_group_units: bool,
    ) -> ItemResult<(plan::Plan, Option<ItemGroupSelector>)> {
        let Snapshot { tx, input, key, .. } = read;
        let (plan, selector) = match self {
            Self::Units(scope) => {
                let selector = selector.map(validate::selector).transpose()?;
                let plan = if let Some(selector) = &selector {
                    let reverse_driver = if materialize_group_units
                        && scope.groups.is_empty()
                        && matches!(
                            &scope.selection,
                            ItemSelection::Query { query }
                                if matches!(query.scope, ItemQueryScope::All)
                                    && !graph_queries::predicates::has_ids(&query.predicate)
                        )
                        && let ItemGroupSelector::Property {
                            source:
                                DateSourceSelector::Related {
                                    steps,
                                    owner: DateSourceOwner::Target,
                                },
                            ..
                        } = selector
                    {
                        plan::resolve_step_driver(tx, input, key, steps).await?
                    } else {
                        None
                    };
                    let mut plan = if let Some(driver) = reverse_driver {
                        plan::Plan::for_groups_with_driver(input, key, scope, selector, driver)?
                    } else if materialize_group_units {
                        plan::Plan::for_groups_materialized(input, key, scope, selector)?
                    } else {
                        plan::Plan::for_groups(input, key, scope, selector)?
                    };
                    plan.add_selector(selector)?;
                    plan
                } else {
                    plan::Plan::new(input, key, scope)?
                };
                (plan, selector)
            }
            Self::Assertions(selection) => {
                let plan = plan::Plan::assertions(tx, input, key, selection, selector).await?;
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
        let (plan, selector) = self.plan_with(read, Some(selector), false).await?;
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
        let (plan, _) = self.plan(read, None).await?;
        plan.admit(read.tx).await?;
        let (binding, units) = match self {
            Self::Units(_) => (
                plan.binding(read.key, &"selection_calendar")?,
                plan.calendar_units(request)?,
            ),
            Self::Assertions(_) => (plan.binding(read.key, &"assertion_calendar")?, None),
        };
        bounded(
            plan.date
                .as_ref()
                .ok_or(ItemError::InvalidPage)?
                .calendar_groups(
                    read.tx,
                    units,
                    &query_dsl::fingerprint(&binding)?,
                    request,
                    read.input.version().clone(),
                )
                .await?,
        )
    }
}

impl Store {
    query_dsl::snapshot_reads! {
        item_selection_assertion_count(ItemAssertionCountRequest) -> DateCount: read, selection.expected;
        item_assertion_groups(ItemAssertionGroupRequest) -> ItemGroupPage: read, selection.expected;
        item_assertion_group_lookup(ItemAssertionGroupLookupRequest) -> ItemGroupLookupResult: read, selection.expected;
        item_assertion_date_groups(ItemAssertionDateGroupRequest) -> ItemSelectionDateGroupPage: read, selection.expected;
        item_selection_date_groups(ItemSelectionDateGroupRequest) -> ItemSelectionDateGroupPage: read, expected;
        item_selection_group_lookup(ItemGroupLookupRequest) -> ItemGroupLookupResult: read, expected;
    }
}

impl ItemAssertionCountRequest {
    async fn read(&self, read: Snapshot<'_>) -> ItemResult<DateCount> {
        self.query().count(read, self.mode).await
    }
}
impl ItemAssertionGroupRequest {
    async fn read(&self, read: Snapshot<'_>) -> ItemResult<ItemGroupPage> {
        self.query().groups(read).await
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
