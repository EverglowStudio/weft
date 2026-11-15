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
    /// Calendar buckets over the identical final units used by members/count.
    pub async fn item_selection_date_groups(
        &self,
        key: &ItemSpaceKey,
        request: &ItemSelectionDateGroupRequest,
    ) -> ItemResult<ItemSelectionDateGroupPage> {
        self.item_selection_date_groups_at(key, &ItemReadPoint::Current, request)
            .await
    }

    pub async fn item_selection_date_groups_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        request: &ItemSelectionDateGroupRequest,
    ) -> ItemResult<ItemSelectionDateGroupPage> {
        request.validate()?;
        let tx = self.item_query_snapshot().await?;
        let result = async {
            let input = QuerySource::resolve(&tx, key, point).await?;
            let version = input.version().clone();
            if version != request.expected {
                return Err(ItemError::StaleVersion);
            }
            let plan = plan::Plan::new(&input, key, &request.scope)?;
            let binding =
                queries::read_point_binding(point, &plan.binding(key, &"selection_calendar")?)?;
            plan.admit(&tx, key, &input).await?;
            let units = plan.calendar_units(&input, key, request)?;
            bounded(
                plan.date
                    .as_ref()
                    .ok_or(ItemError::InvalidPage)?
                    .calendar_groups(&tx, units, &binding, request, version)
                    .await?,
            )
        }
        .await;
        queries::finish_read(tx, result).await
    }

    /// Return every distinct full value with this indexed kind/digest in scope.
    /// Overflow is Capacity, never an arbitrary first colliding value or page.
    pub async fn item_selection_group_lookup(
        &self,
        key: &ItemSpaceKey,
        request: &ItemGroupLookupRequest,
    ) -> ItemResult<ItemGroupLookupResult> {
        self.item_selection_group_lookup_at(key, &ItemReadPoint::Current, request)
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
        let tx = self.item_query_snapshot().await?;
        let result = async {
            let input = QuerySource::resolve(&tx, key, point).await?;
            let version = input.version().clone();
            if version != request.expected {
                return Err(ItemError::StaleVersion);
            }
            let mut plan = plan::Plan::for_groups(&input, key, &request.scope, &selector)?;
            plan.add_selector(&selector)?;
            plan.admit(&tx, key, &input).await?;
            let select = groups::lookup(
                &input,
                key,
                &plan,
                &selector,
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
            bounded(ItemGroupLookupResult { entries, version })
        }
        .await;
        queries::finish_read(tx, result).await
    }
}
