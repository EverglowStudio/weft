//! Version-bound product reads composed with the ordinary selected-unit plan.
use super::*;

impl ItemGroupLookupRequest {
    pub fn validate(&self) -> ItemResult<()> {
        let mut budget = validate::Budget::default();
        budget.scope(&self.scope)?;
        budget.selector(&self.selector)?;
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

impl Store {
    query_dsl::current_item_reads! {
    /// Calendar buckets over the identical final units used by members/count.
    item_selection_date_groups => item_selection_date_groups_at(ItemSelectionDateGroupRequest) -> ItemSelectionDateGroupPage;
    /// Return every distinct full value with this indexed kind/digest in scope.
    /// Overflow is Capacity, never an arbitrary first colliding value or page.
    item_selection_group_lookup => item_selection_group_lookup_at(ItemGroupLookupRequest) -> ItemGroupLookupResult;
    }

    pub async fn item_selection_date_groups_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        request: &ItemSelectionDateGroupRequest,
    ) -> ItemResult<ItemSelectionDateGroupPage> {
        request.validate()?;
        self.read_item_query(key, point, Some(&request.expected), async |tx, input| {
            let version = input.version().clone();
            let plan = plan::Plan::new(input, key, &request.scope)?;
            let binding =
                queries::read_point_binding(point, &plan.binding(key, &"selection_calendar")?)?;
            plan.admit(tx, key, input).await?;
            let units = plan.calendar_units(input, key, request)?;
            bounded(
                plan.date
                    .as_ref()
                    .ok_or(ItemError::InvalidPage)?
                    .calendar_groups(tx, units, &binding, request, version)
                    .await?,
            )
        })
        .await
    }

    pub async fn item_selection_group_lookup_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        request: &ItemGroupLookupRequest,
    ) -> ItemResult<ItemGroupLookupResult> {
        request.validate()?;
        let selector = validate::selector(&request.selector)?;
        self.read_item_query(key, point, Some(&request.expected), async |tx, input| {
            let mut plan = plan::Plan::for_groups(input, key, &request.scope, &selector)?;
            plan.add_selector(&selector)?;
            plan.admit(tx, key, input).await?;
            groups::lookup(
                tx,
                input,
                key,
                &plan,
                &selector,
                &request.value_kind,
                &request.value_hash,
            )
            .await
        })
        .await
    }
}
