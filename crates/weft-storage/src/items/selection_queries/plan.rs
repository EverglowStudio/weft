//! A unique unit relation, admitted in the caller's read snapshot.
use super::*;
pub(in crate::items) use query_dsl::cte;

enum Driver<'a> {
    UnitGroup,
    Step(&'a [DateRelationStep], SelectStatement),
    #[cfg(not(target_arch = "wasm32"))]
    Day(SelectStatement),
}

pub(in crate::items) enum GroupDriver {
    Targets(SelectStatement),
    StringRange(SelectStatement),
}

pub(in crate::items) struct Plan {
    pub input: QuerySource,
    pub key: ItemSpaceKey,
    pub scope: ItemSelectionScope,
    pub with: WithClause,
    pub date: Option<date_queries::DateUnitPlan>,
    pub dynamic_groups: bool,
    pub unit_key: date_queries::UnitKey,
    pub assertion_identity: Option<String>,
    pub reverse_group_driver: Option<GroupDriver>,
    pub used_step_driver: bool,
    pub undriven_item_stream: bool,
    date_binding: Option<String>,
    anchor_date: Option<date_queries::DateUnitPlan>,
    admission: Vec<ItemQuery>,
    indexed: std::collections::BTreeSet<String>,
}

impl Plan {
    /// The caller must check every raw request tree before constructing a plan.
    pub fn new(
        input: &QuerySource,
        key: &ItemSpaceKey,
        scope: &ItemSelectionScope,
    ) -> ItemResult<Self> {
        Self::build(input, key, scope, None, false, None)
    }

    pub(super) fn for_group_members(
        input: &QuerySource,
        key: &ItemSpaceKey,
        scope: &ItemSelectionScope,
    ) -> ItemResult<Self> {
        Self::build(input, key, scope, None, false, Some(Driver::UnitGroup))
    }

    pub fn for_groups(
        input: &QuerySource,
        key: &ItemSpaceKey,
        scope: &ItemSelectionScope,
        selector: &ItemGroupSelector,
    ) -> ItemResult<Self> {
        Self::build(input, key, scope, Some(selector), false, None)
    }

    pub fn for_groups_materialized(
        input: &QuerySource,
        key: &ItemSpaceKey,
        scope: &ItemSelectionScope,
        selector: &ItemGroupSelector,
    ) -> ItemResult<Self> {
        Self::build(input, key, scope, Some(selector), true, None)
    }

    pub fn for_groups_with_driver(
        input: &QuerySource,
        key: &ItemSpaceKey,
        scope: &ItemSelectionScope,
        selector: &ItemGroupSelector,
        reverse_group_driver: GroupDriver,
    ) -> ItemResult<Self> {
        // Leave `selection_units` unmaterialized when reverse-driving groups so
        // the `missing` EXISTS (... LIMIT 1) probe exits on the first unit row.
        let mut plan = Self::build(input, key, scope, Some(selector), false, None)?;
        plan.reverse_group_driver = Some(reverse_group_driver);
        Ok(plan)
    }

    fn build(
        input: &QuerySource,
        key: &ItemSpaceKey,
        scope: &ItemSelectionScope,
        selector: Option<&ItemGroupSelector>,
        materialize_units: bool,
        driver: Option<Driver<'_>>,
    ) -> ItemResult<Self> {
        crdt::validate_key(key)?;
        let mut dynamic_groups = false;
        let (date, date_binding, matching) = match &scope.selection {
            ItemSelection::Query { query } => {
                let mut matching = query.normalized()?;
                matching.order.clear();
                (None, None, Some(matching))
            }
            ItemSelection::Dated { selection, filter } => {
                let date = date_queries::DateUnitPlan::prepare(input, key, selection, filter)?;
                dynamic_groups = selector.is_some_and(|selector| date.correlates(selector));
                let binding = date.normalized_fingerprint().to_owned();
                (Some(date), Some(binding), None)
            }
        };
        // DateUnitPlan has now checked its raw recursive inputs too.
        transport::bounded_json(scope, MAX_ITEM_COMMAND_BYTES)
            .map_err(|_| ItemError::InvalidPage)?;
        let mut scope = scope.clone();
        scope.unit_predicate = validate::predicate(&scope.unit_predicate)?;
        if let Some(matching) = &matching {
            scope.selection = ItemSelection::Query {
                query: matching.clone(),
            };
        }
        scope.groups = normalize_groups(&scope.groups)?;
        let mut used_step_driver = false;
        let mut undriven_item_stream = false;
        let base = match (&date, &matching, driver) {
            (Some(date), _, _) if dynamic_groups => date.candidate_units()?,
            #[cfg(not(target_arch = "wasm32"))]
            (Some(date), _, Some(Driver::Day(source))) => date.members_on_candidates(source)?,
            (Some(date), _, _) => date.select_with_groups(&scope.groups)?,
            (None, Some(matching), driver) => {
                let unit_group = matches!(driver, Some(Driver::UnitGroup));
                if let Some(driven) =
                    group_driven_units(input, key, matching, &scope.groups, unit_group)?
                {
                    // Share the step driver's complete-statement budget retry. The
                    // retry disables UnitGroup but keeps any existing target driver.
                    used_step_driver = unit_group;
                    driven
                } else if let Some(Driver::Step(steps, target_driver)) = driver
                    && let Some(driven) = step_driven_units(
                        input,
                        key,
                        matching,
                        &scope.unit_predicate,
                        steps,
                        target_driver,
                    )?
                {
                    used_step_driver = true;
                    driven
                } else {
                    undriven_item_stream = scope.groups.is_empty()
                        && is_trivial_predicate(&scope.unit_predicate)
                        && graph_queries::is_undriven_item_scan(matching);
                    let ids = graph_queries::eligible_item_select(input, key, matching)?;
                    Query::select()
                        .expr_as(col("eligible", "item_id"), "unit_id")
                        .from_subquery(ids, "eligible")
                        .to_owned()
                }
            }
            (None, None, _) => return Err(ItemError::Schema),
        };
        let mut plan = Self {
            input: input.clone(),
            key: key.clone(),
            scope,
            with: WithClause::new(),
            date,
            dynamic_groups,
            unit_key: date_queries::UnitKey::Item,
            assertion_identity: None,
            reverse_group_driver: None,
            used_step_driver,
            undriven_item_stream,
            date_binding,
            anchor_date: None,
            admission: matching.into_iter().collect(),
            indexed: Default::default(),
        };
        plan.admission
            .push(ItemQuery::matching(plan.scope.unit_predicate.clone()));
        plan.add_groups()?;
        let mut units = Query::select();
        units
            .from_as("selection_base", "u")
            .column(("u", "unit_id"));
        plan.constrain_units(&mut units)?;
        let mut selected = cte("selection_units", units);
        if materialize_units {
            // Keep an anchor's multi-ID driver out of the assertion traversal.
            // Flattening it can make SQLite scan edges for their UUID order
            // instead of seeking each selected endpoint's adjacency index.
            selected.materialized(true);
        }
        plan.with.define("selection_base", base).cte(selected);
        Ok(plan)
    }

    fn constrain_units(&self, units: &mut SelectStatement) -> ItemResult<()> {
        let (input, key) = (&self.input, &self.key);
        // Public DateUnitPlan outputs remain one UUID column. Resolve the
        // private key once here for selection and calendar consumers.
        self.graph(false)
            .item(units, "i", "item_id", col("u", "unit_id"));
        units.expr_as(col("i", "local_id"), "unit_key");
        if !is_trivial_predicate(&self.scope.unit_predicate) {
            units.cond_where(
                self.graph(false)
                    .predicate("i", &self.scope.unit_predicate)?,
            );
        }
        units.cond_where(groups::constraints(input, key, &self.scope.groups, "u")?);
        Ok(())
    }

    /// Apply the final Item constraints to projected units before calendar
    /// dates. Nesting selected members here would repeat the date pipeline.
    pub(in crate::items) fn calendar_units(
        &self,
        request: &ItemSelectionDateGroupRequest,
    ) -> ItemResult<Option<SelectStatement>> {
        if !matches!(self.unit_key, date_queries::UnitKey::Item) {
            return Err(ItemError::InvalidPage);
        }
        let date = self.date.as_ref().ok_or(ItemError::InvalidPage)?;
        // Only the final-unit producer knows that no outer constraint was
        // added. In this case rejoining the very same live Identity items
        // contributes no membership evidence to the year root.
        if matches!(
            (request.granularity, request.parent),
            (DateGranularity::Year, None)
        ) && self.scope.groups.is_empty()
            && self.scope.unit_predicate == ItemPredicate::default()
            && date.can_probe_year_unit()
        {
            return Ok(None);
        }
        self.date_units(date, false)
    }

    pub(super) fn date_units(
        &self,
        date: &date_queries::DateUnitPlan,
        require_target: bool,
    ) -> ItemResult<Option<SelectStatement>> {
        let (matching, unit) = date.candidate_selection();
        let candidates = if matches!(unit, DateUnitSelector::Identity)
            && let Some(driven) =
                group_driven_units(&self.input, &self.key, matching, &self.scope.groups, false)?
        {
            driven
        } else if require_target {
            return Ok(None);
        } else {
            date.candidate_units()?
        };
        let mut units = Query::select();
        units
            .from_subquery(candidates, "u")
            .column(("u", "unit_id"));
        self.constrain_units(&mut units)?;
        Ok(Some(units))
    }

    pub async fn assertions(
        tx: &DatabaseTransaction,
        input: &QuerySource,
        key: &ItemSpaceKey,
        selection: &ItemAssertionSelection,
        selector: Option<&ItemGroupSelector>,
        allow_step_driver: bool,
    ) -> ItemResult<Self> {
        let steps = validate::steps(&selection.steps)?;
        let unit_predicate = validate::predicate(&selection.scope.unit_predicate)?;
        let step_driver = if allow_step_driver
            && matches!(selection.scope.selection, ItemSelection::Query { .. })
            && !graph_queries::predicates::has_ids(&unit_predicate)
        {
            resolve_step_driver(tx, input, key, &steps)
                .await?
                .map(|driver| Driver::Step(&steps, driver))
        } else {
            None
        };
        let result = Self::build_assertions(input, key, selection, &steps, selector, step_driver)?;
        if result.used_step_driver
            && graph_queries::require_bindings(input.backend(), &result.finish(units())).is_err()
        {
            return Self::build_assertions(input, key, selection, &steps, selector, None);
        }
        Ok(result)
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(super) fn day_assertions(
        read: Snapshot<'_>,
        selection: &ItemAssertionSelection,
        source: SelectStatement,
    ) -> ItemResult<Self> {
        Self::build_assertions(
            read.input,
            read.key,
            selection,
            &validate::steps(&selection.steps)?,
            None,
            Some(Driver::Day(source)),
        )
    }

    fn build_assertions(
        input: &QuerySource,
        key: &ItemSpaceKey,
        selection: &ItemAssertionSelection,
        steps: &[DateRelationStep],
        selector: Option<&ItemGroupSelector>,
        driver: Option<Driver<'_>>,
    ) -> ItemResult<Self> {
        let mut anchor = Self::build(input, key, &selection.scope, None, true, driver)?;
        anchor.add_steps(steps)?;
        let unit_key = date_queries::UnitKey::Assertion {
            steps: steps.to_vec(),
        };
        let mut scope = anchor.scope.clone();
        scope.groups = selection
            .groups
            .iter()
            .map(|g| {
                Ok(ItemGroupConstraint {
                    selector: validate::selector(&unit_key.selector(&g.selector)?)?,
                    key: g.key.clone(),
                })
            })
            .collect::<ItemResult<Vec<_>>>()?;
        scope.groups = normalize_groups(&scope.groups)?;
        scope.unit_predicate = ItemPredicate::default();
        let candidate = assertions::candidates(&anchor, steps)?;
        // The input anchor plan is nested once. Composite constraints see the
        // proven path columns, before either dates or final pair DISTINCT.
        let mut filtered = Query::select();
        unit_key.project(&mut filtered, "u", true);
        filtered
            .from_subquery(anchor.finish(candidate), "u")
            .cond_where(groups::constraints_in(
                input,
                key,
                &scope.groups,
                "u",
                &unit_key,
            )?);
        let candidates = filtered.to_owned();
        let date = selection
            .dates
            .as_ref()
            .map(|d| {
                date_queries::DateUnitPlan::assertions(
                    input,
                    key,
                    d,
                    candidates.clone(),
                    unit_key.clone(),
                    scope.groups.clone(),
                )
            })
            .transpose()?;
        let assertion_identity = Some(query_dsl::fingerprint(&(
            anchor.binding(key, &"assertion_anchor")?,
            &steps,
            &scope.groups,
            date.as_ref().map(|d| d.normalized_fingerprint()),
        ))?);
        let selector = selector
            .map(|s| validate::selector(&unit_key.selector(s)?))
            .transpose()?;
        let dynamic_groups = date
            .as_ref()
            .zip(selector.as_ref())
            .is_some_and(|(d, s)| d.correlates(s));
        let base = if dynamic_groups {
            candidates
        } else {
            date.as_ref().map(|d| d.select()).unwrap_or(candidates)
        };
        let mut with = WithClause::new();
        with.define("selection_units", base);
        let mut result = Self {
            scope,
            with,
            anchor_date: anchor.date.take(),
            date,
            dynamic_groups,
            unit_key,
            assertion_identity,
            undriven_item_stream: false,
            ..anchor
        };
        result.add_groups()?;
        if let Some(selector) = selector {
            result.add_selector(&selector)?;
        }
        Ok(result)
    }

    fn add_groups(&mut self) -> ItemResult<()> {
        for constraint in self.scope.groups.clone() {
            self.add_selector(&constraint.selector)?;
        }
        Ok(())
    }

    pub fn graph(&self, ordered: bool) -> Graph<'_> {
        Graph::new(&self.input, &self.key, ordered)
    }

    pub fn add_selector(&mut self, selector: &ItemGroupSelector) -> ItemResult<()> {
        match selector {
            ItemGroupSelector::Property { source, path } => {
                self.unit_key.validate_source(source)?;
                self.indexed.insert(path[0].clone());
                if let DateSourceSelector::Related { steps, .. }
                | DateSourceSelector::AssertionRelated { steps, .. } = source
                {
                    self.add_steps(steps)?;
                }
            }
            ItemGroupSelector::Target { steps } => self.add_steps(steps)?,
        }
        Ok(())
    }

    pub fn add_steps(&mut self, steps: &[DateRelationStep]) -> ItemResult<()> {
        for step in steps {
            let predicate = step.exists(step.target_predicate.clone());
            self.admission
                .push(ItemQuery::matching(predicate).normalized()?);
        }
        Ok(())
    }

    pub fn add_order(&mut self, query: ItemQuery) {
        self.admission.push(query);
    }
    pub fn add_index(&mut self, path: &[String]) {
        self.indexed.insert(path[0].clone());
    }

    pub async fn admit(&self, tx: &DatabaseTransaction) -> ItemResult<()> {
        for date in [&self.anchor_date, &self.date].into_iter().flatten() {
            date.admit(tx).await?;
        }
        validate::indexed(tx, &self.input, &self.key, &self.admission, &self.indexed).await
    }

    pub fn binding(&self, key: &ItemSpaceKey, context: &impl Serialize) -> ItemResult<String> {
        if let Some(identity) = &self.assertion_identity {
            return query_dsl::fingerprint(&(CURSOR_VERSION, key, identity, context));
        }
        #[derive(Serialize)]
        enum SelectionIdentity<'a> {
            Query(&'a ItemQuery),
            Dated(&'a str),
        }
        let selection = match &self.scope.selection {
            ItemSelection::Query { query } => SelectionIdentity::Query(query),
            ItemSelection::Dated { .. } => SelectionIdentity::Dated(
                self.date_binding.as_deref().ok_or(ItemError::InvalidPage)?,
            ),
        };
        query_dsl::fingerprint(&(
            CURSOR_VERSION,
            key,
            selection,
            &self.scope.groups,
            &self.scope.unit_predicate,
            &self.scope.generation,
            context,
        ))
    }

    pub fn finish(&self, mut query: SelectStatement) -> SelectStatement {
        query.with_cte(self.with.clone()).to_owned()
    }
}

pub(super) fn units() -> SelectStatement {
    rows("selection_units", "u")
        .column(("u", "unit_id"))
        .to_owned()
}

pub(super) fn is_trivial_predicate(predicate: &ItemPredicate) -> bool {
    match predicate {
        ItemPredicate::And { predicates } => predicates.is_empty(),
        ItemPredicate::Filter { filter } => filter.types.is_empty() && filter.properties.is_empty(),
        _ => false,
    }
}

enum TargetDriver<'a> {
    Ids(&'a [String]),
    Eq(&'a ItemPropertyFilter),
    Range {
        path: &'a [String],
        bounds: Vec<&'a ItemPropertyFilter>,
    },
}

fn collect_conjunctive_predicates<'a>(
    predicate: &'a ItemPredicate,
    ids: &mut Option<&'a [String]>,
    filters: &mut Vec<&'a ItemPropertyFilter>,
) {
    match predicate {
        ItemPredicate::And { predicates } => {
            for child in predicates {
                collect_conjunctive_predicates(child, ids, filters);
            }
        }
        ItemPredicate::Ids { ids: list } if !list.is_empty() && ids.is_none() => {
            *ids = Some(list.as_slice());
        }
        ItemPredicate::Filter { filter } => {
            filters.extend(filter.properties.iter());
        }
        _ => {}
    }
}

fn detect_target_driver(predicate: &ItemPredicate) -> Option<TargetDriver<'_>> {
    let mut ids = None;
    let mut filters = Vec::new();
    collect_conjunctive_predicates(predicate, &mut ids, &mut filters);
    if let Some(ids) = ids {
        return Some(TargetDriver::Ids(ids));
    }
    if let Some(eq) = filters
        .iter()
        .copied()
        .find(|p| p.operator == ItemPropertyOperator::Eq && !p.path.is_empty())
    {
        return Some(TargetDriver::Eq(eq));
    }
    // Look for a 1-segment property path with both a lower (Gt/Gte) and upper
    // (Lt/Lte) bound on the same native EAV table.
    let mut by_path: std::collections::BTreeMap<&[String], Vec<&ItemPropertyFilter>> =
        std::collections::BTreeMap::new();
    for prop in filters {
        if prop.path.len() == 1
            && matches!(
                prop.operator,
                ItemPropertyOperator::Gt
                    | ItemPropertyOperator::Gte
                    | ItemPropertyOperator::Lt
                    | ItemPropertyOperator::Lte
            )
        {
            by_path.entry(prop.path.as_slice()).or_default().push(prop);
        }
    }
    for (path, bounds) in by_path {
        let has_lower = bounds.iter().any(|p| {
            matches!(
                p.operator,
                ItemPropertyOperator::Gt | ItemPropertyOperator::Gte
            )
        });
        let has_upper = bounds.iter().any(|p| {
            matches!(
                p.operator,
                ItemPropertyOperator::Lt | ItemPropertyOperator::Lte
            )
        });
        if !has_lower || !has_upper {
            continue;
        }
        let mut table = None;
        let mut valid = true;
        for prop in &bounds {
            let Ok(val) = eav::Value::from_scalar(&prop.value) else {
                valid = false;
                break;
            };
            let t = val.table();
            if table.is_some_and(|prev| prev != t) {
                valid = false;
                break;
            }
            table = Some(t);
        }
        if valid && table.is_some() {
            return Some(TargetDriver::Range { path, bounds });
        }
    }
    None
}

fn target_driver_select(
    input: &QuerySource,
    key: &ItemSpaceKey,
    driver: &TargetDriver<'_>,
) -> ItemResult<SelectStatement> {
    let space = input.dictionary_space(key);
    match driver {
        TargetDriver::Ids(ids) => {
            let bytes = ids
                .iter()
                .map(|id| physical_keys::uuid_bytes(id))
                .collect::<ItemResult<Vec<_>>>()?;
            Ok(Query::select()
                .expr_as(col("dt", "local_id"), "local_id")
                .from(input.table_as(QueryTable::Item, "dt"))
                .and_where(col("dt", "space_id").eq(space))
                .and_where(col("dt", "alive").eq(Expr::Constant(true.into())))
                .and_where(col("dt", "item_id").is_in(bytes))
                .to_owned())
        }
        TargetDriver::Eq(prop) => {
            let value = eav::Value::from_scalar(&prop.value)?;
            Ok(Query::select()
                .expr_as(col("dt", "owner_key"), "local_id")
                .from(input.table_as(value.table(), "dt"))
                .and_where(col("dt", "space_id").eq(space.clone()))
                .and_where(col("dt", "owner_kind").eq(Expr::Constant(
                    physical_keys::OwnerKind::Item.as_i64().into(),
                )))
                .and_where(col("dt", "path_id").eq(physical_keys::path_expr(space, &prop.path)?))
                .cond_where(value.condition("dt", ItemPropertyOperator::Eq)?)
                .distinct()
                .to_owned())
        }
        TargetDriver::Range { path, bounds } => {
            let mut q = range_targets(input, space, path, bounds)?;
            Ok(q.distinct().to_owned())
        }
    }
}

fn range_targets(
    input: &QuerySource,
    space: Expr,
    path: &[String],
    bounds: &[&ItemPropertyFilter],
) -> ItemResult<SelectStatement> {
    let first = eav::Value::from_scalar(&bounds[0].value)?;
    let mut q = Query::select();
    q.expr_as(col("dt", "owner_key"), "local_id")
        .from(input.table_as(first.table(), "dt"))
        .and_where(col("dt", "space_id").eq(space.clone()))
        .and_where(col("dt", "owner_kind").eq(Expr::Constant(
            physical_keys::OwnerKind::Item.as_i64().into(),
        )))
        .and_where(col("dt", "path_id").eq(physical_keys::path_expr(space, path)?));
    for prop in bounds {
        let value = eav::Value::from_scalar(&prop.value)?;
        q.cond_where(value.condition("dt", prop.operator)?);
    }
    Ok(q)
}

pub(super) async fn resolve_group_driver(
    tx: &DatabaseTransaction,
    input: &QuerySource,
    key: &ItemSpaceKey,
    steps: &[DateRelationStep],
    path: &[String],
) -> ItemResult<Option<GroupDriver>> {
    // A scalar range on the grouped target itself gives SQLite an ordered
    // stream of candidate values, including ranges with just one bound.
    if input.backend() == DbBackend::Sqlite
        && path.len() == 1
        && let Some(last) = steps.last()
    {
        let mut ids = None;
        let mut filters = Vec::new();
        collect_conjunctive_predicates(&last.target_predicate, &mut ids, &mut filters);
        // Prefer a point lookup if one is available.
        let has_point = ids.is_some()
            || filters
                .iter()
                .any(|p| p.operator == ItemPropertyOperator::Eq);
        filters.retain(|p| p.path == path && matches!(p.value, ItemScalar::String(_)));
        if !has_point
            && !filters.is_empty()
            && graph_schema::is_clean_single_scalar_property(tx, key, input, &path[0]).await?
        {
            let mut targets = range_targets(input, input.dictionary_space(key), path, &filters)?;
            targets.columns([("dt", "value_key"), ("dt", "value_rest"), ("dt", "slot")]);
            return Ok(Some(GroupDriver::StringRange(targets)));
        }
    }
    Ok(resolve_step_driver(tx, input, key, steps)
        .await?
        .map(GroupDriver::Targets))
}

pub(super) async fn resolve_step_driver(
    tx: &DatabaseTransaction,
    input: &QuerySource,
    key: &ItemSpaceKey,
    steps: &[DateRelationStep],
) -> ItemResult<Option<SelectStatement>> {
    let Some(last) = steps.last() else {
        return Ok(None);
    };
    let Some(driver) = detect_target_driver(&last.target_predicate) else {
        return Ok(None);
    };
    if let TargetDriver::Range { path, .. } = &driver
        && !graph_schema::is_clean_single_scalar_property(tx, key, input, &path[0]).await?
    {
        return Ok(None);
    }
    Ok(Some(target_driver_select(input, key, &driver)?))
}

fn step_driven_units(
    input: &QuerySource,
    key: &ItemSpaceKey,
    matching: &ItemQuery,
    unit_predicate: &ItemPredicate,
    steps: &[DateRelationStep],
    target_driver: SelectStatement,
) -> ItemResult<Option<SelectStatement>> {
    if !matches!(matching.scope, ItemQueryScope::All)
        || graph_queries::predicates::has_ids(&matching.predicate)
        || graph_queries::predicates::has_ids(unit_predicate)
        || steps.is_empty()
    {
        return Ok(None);
    }
    let mut driven = Query::select();
    driven.from_subquery(target_driver, "step_target");
    let graph = Graph::new(input, key, input.backend() == DbBackend::Sqlite);
    let unit_key = graph.reverse_key(
        &mut driven,
        steps,
        "step_rev",
        query_dsl::ReverseFrom::Owner(DateSourceOwner::Target, col("step_target", "local_id")),
    )?;
    graph.item(&mut driven, "i", "local_id", unit_key);
    driven
        .cond_where(query_dsl::item_matches(input, key, matching, "i")?)
        .expr_as(col("i", "item_id"), "unit_id")
        .distinct();
    if [DbBackend::Sqlite, DbBackend::Postgres]
        .into_iter()
        .all(|backend| graph_queries::require_bindings(backend, &driven).is_ok())
    {
        Ok(Some(driven))
    } else {
        Ok(None)
    }
}

fn group_driven_units(
    input: &QuerySource,
    key: &ItemSpaceKey,
    matching: &ItemQuery,
    groups: &[ItemGroupConstraint],
    allow_unit_property: bool,
) -> ItemResult<Option<SelectStatement>> {
    if !matches!(matching.scope, ItemQueryScope::All)
        || graph_queries::predicates::has_ids(&matching.predicate)
    {
        return Ok(None);
    }
    let owners = if allow_unit_property {
        date_queries::group_owners(input, key, groups)?
    } else {
        date_queries::target_group_owners(input, key, groups)?
    };
    let Some(owners) = owners else {
        return Ok(None);
    };
    let mut driven = Query::select();
    driven
        .expr_as(col("i", "item_id"), "unit_id")
        .from_subquery(owners, "candidate")
        .cross_join(input.table_as(QueryTable::Item, "i"))
        .and_where(col("i", "space_id").eq(input.dictionary_space(key)))
        .and_where(col("i", "local_id").eq(col("candidate", "unit_key")))
        .and_where(col("i", "alive").eq(Expr::Constant(true.into())))
        .cond_where(query_dsl::item_matches(input, key, matching, "i")?)
        .distinct();
    if [DbBackend::Sqlite, DbBackend::Postgres]
        .into_iter()
        .all(|backend| graph_queries::require_bindings(backend, &driven).is_ok())
    {
        Ok(Some(driven))
    } else {
        Ok(None)
    }
}

fn normalize_groups(groups: &[ItemGroupConstraint]) -> ItemResult<Vec<ItemGroupConstraint>> {
    let mut normalized = groups.to_vec();
    for group in &mut normalized {
        group.selector = validate::selector(&group.selector)?;
        match (&group.selector, &mut group.key) {
            (ItemGroupSelector::Property { .. }, ItemGroupKey::Scalar { value }) => {
                value.normalize()?;
            }
            (ItemGroupSelector::Target { .. }, ItemGroupKey::Target { id }) => {
                crdt::node_id(id).map_err(|_| ItemError::InvalidPage)?;
            }
            (_, ItemGroupKey::Missing) => {}
            _ => return Err(ItemError::InvalidPage),
        }
    }
    query_dsl::canonical_set(&mut normalized)?;
    Ok(normalized)
}
