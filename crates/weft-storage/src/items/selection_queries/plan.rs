//! A unique unit relation, admitted in the caller's read snapshot.
use super::*;
pub(in crate::items) use query_dsl::cte;

pub(in crate::items) struct Plan {
    pub input: QuerySource,
    pub key: ItemSpaceKey,
    pub scope: ItemSelectionScope,
    pub with: WithClause,
    pub date: Option<date_queries::DateUnitPlan>,
    pub dynamic_groups: bool,
    pub unit_key: date_queries::UnitKey,
    pub assertion_identity: Option<String>,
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
        Self::build(input, key, scope, None, false)
    }

    pub fn for_groups(
        input: &QuerySource,
        key: &ItemSpaceKey,
        scope: &ItemSelectionScope,
        selector: &ItemGroupSelector,
    ) -> ItemResult<Self> {
        Self::build(input, key, scope, Some(selector), false)
    }

    fn build(
        input: &QuerySource,
        key: &ItemSpaceKey,
        scope: &ItemSelectionScope,
        selector: Option<&ItemGroupSelector>,
        materialize_units: bool,
    ) -> ItemResult<Self> {
        crdt::validate_key(key)?;
        let mut dynamic_groups = false;
        let (base, date, date_binding, matching) = match &scope.selection {
            ItemSelection::Query { query } => {
                let mut matching = query.normalized()?;
                matching.order.clear();
                let ids = graph_queries::eligible_item_select(input, key, &matching)?;
                let base = Query::select()
                    .expr_as(col("eligible", "item_id"), "unit_id")
                    .from_subquery(ids, "eligible")
                    .to_owned();
                (base, None, None, Some(matching))
            }
            ItemSelection::Dated { selection, filter } => {
                let date = date_queries::DateUnitPlan::new(input, key, selection, filter)?;
                dynamic_groups = selector.is_some_and(|selector| date.correlates(selector));
                let base = if dynamic_groups {
                    date.candidate_units()?
                } else {
                    date.select()
                };
                let binding = date.normalized_fingerprint().to_owned();
                (base, Some(date), Some(binding), None)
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
        let mut plan = Self {
            input: input.clone(),
            key: key.clone(),
            scope,
            with: WithClause::new(),
            date,
            dynamic_groups,
            unit_key: date_queries::UnitKey::Item,
            assertion_identity: None,
            date_binding,
            anchor_date: None,
            admission: matching.into_iter().collect(),
            indexed: Default::default(),
        };
        plan.admission.push(ItemQuery {
            scope: ItemQueryScope::All,
            predicate: plan.scope.unit_predicate.clone(),
            order: vec![],
        });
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
        let trivial = match &self.scope.unit_predicate {
            ItemPredicate::And { predicates } => predicates.is_empty(),
            ItemPredicate::Filter { filter } => {
                filter.types.is_empty() && filter.properties.is_empty()
            }
            _ => false,
        };
        if !trivial {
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
        let candidates = date.candidate_units()?;
        let mut units = Query::select();
        units
            .from_subquery(candidates, "u")
            .column(("u", "unit_id"));
        self.constrain_units(&mut units)?;
        Ok(Some(units))
    }

    pub fn assertions(
        input: &QuerySource,
        key: &ItemSpaceKey,
        selection: &ItemAssertionSelection,
        selector: Option<&ItemGroupSelector>,
    ) -> ItemResult<Self> {
        let mut anchor = Self::build(input, key, &selection.scope, None, true)?;
        let steps = validate::steps(&selection.steps)?;
        anchor.add_steps(&steps)?;
        let unit_key = date_queries::UnitKey::Assertion {
            steps: steps.clone(),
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
        let candidate = assertions::candidates(&anchor, &steps)?;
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
            self.admission.push(
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemPredicate::Exists {
                        relation: step.relation.clone(),
                        direction: step.direction,
                        edge_predicate: step.edge_predicate.clone(),
                        target_predicate: Box::new(step.target_predicate.clone()),
                    },
                    order: vec![],
                }
                .normalized()?,
            );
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

pub(in crate::items) fn summaries(query: &mut SelectStatement, alias: &str) {
    for column in [
        "item_id",
        "kind",
        "types",
        "title",
        "file_hash",
        "file_size",
        "media_type",
        "alive",
    ] {
        query.expr_as(col(alias, column), Alias::new(column));
    }
}

fn normalize_groups(groups: &[ItemGroupConstraint]) -> ItemResult<Vec<ItemGroupConstraint>> {
    let mut normalized = groups.to_vec();
    for group in &mut normalized {
        group.selector = validate::selector(&group.selector)?;
        match (&group.selector, &mut group.key) {
            (ItemGroupSelector::Property { .. }, ItemGroupKey::Scalar { value }) => {
                let (kind, data) = graph_index::scalar_key(value)?;
                *value = groups::scalar(&kind, data.as_bytes())?;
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
