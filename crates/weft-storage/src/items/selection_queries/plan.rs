//! A unique unit relation, admitted in the caller's read snapshot.
use super::*;
use sea_orm::sea_query::TableRef;

pub(in crate::items) struct Plan {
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
                    .expr_as(col("eligible", "item_id"), Alias::new("unit_id"))
                    .from_subquery(ids, Alias::new("eligible"))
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
        for constraint in plan.scope.groups.clone() {
            plan.add_selector(&constraint.selector)?;
        }
        let mut units = Query::select();
        units
            .from_as(Alias::new("selection_base"), Alias::new("u"))
            .expr_as(col("u", "unit_id"), Alias::new("unit_id"));
        plan.constrain_units(input, key, &mut units)?;
        let mut selected = cte("selection_units", units);
        if materialize_units {
            // Keep an anchor's multi-ID driver out of the assertion traversal.
            // Flattening it can make SQLite scan edges for their UUID order
            // instead of seeking each selected endpoint's adjacency index.
            selected.materialized(true);
        }
        plan.with.cte(cte("selection_base", base)).cte(selected);
        Ok(plan)
    }

    fn constrain_units(
        &self,
        input: &QuerySource,
        key: &ItemSpaceKey,
        units: &mut SelectStatement,
    ) -> ItemResult<()> {
        // Public DateUnitPlan outputs remain one UUID column. Resolve the
        // private key once here for selection and calendar consumers.
        join_item(input, units, key, "i", col("u", "unit_id"));
        units.expr_as(col("i", "local_id"), Alias::new("unit_key"));
        let trivial = match &self.scope.unit_predicate {
            ItemPredicate::And { predicates } => predicates.is_empty(),
            ItemPredicate::Filter { filter } => {
                filter.types.is_empty() && filter.properties.is_empty()
            }
            _ => false,
        };
        if !trivial {
            units.cond_where(graph_queries::date_item_predicate(
                input,
                &self.scope.unit_predicate,
                key,
                "i",
            )?);
        }
        units.cond_where(groups::constraints(input, key, &self.scope.groups, "u")?);
        Ok(())
    }

    /// Apply the final Item constraints to projected units before calendar
    /// dates. Nesting selected members here would repeat the date pipeline.
    pub(in crate::items) fn calendar_units(
        &self,
        input: &QuerySource,
        key: &ItemSpaceKey,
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
            .from_subquery(candidates, Alias::new("u"))
            .expr_as(col("u", "unit_id"), Alias::new("unit_id"));
        self.constrain_units(input, key, &mut units)?;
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
        let candidate = assertions::candidates(input, key, &anchor, &steps)?;
        // The input anchor plan is nested once. Composite constraints see the
        // proven path columns, before either dates or final pair DISTINCT.
        let mut filtered = Query::select();
        unit_key.project(&mut filtered, "u", true);
        filtered
            .from_subquery(anchor.finish(candidate), Alias::new("u"))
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
        let identity = serde_json::to_vec(&(
            anchor.binding(key, &"assertion_anchor")?,
            &steps,
            &scope.groups,
            date.as_ref().map(|d| d.normalized_fingerprint()),
        ))
        .map_err(|_| ItemError::InvalidPage)?;
        let assertion_identity = Some(blake3::hash(&identity).to_hex().to_string());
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
        with.cte(cte("selection_units", base));
        let mut result = Self {
            scope,
            with,
            date_binding: anchor.date_binding,
            anchor_date: anchor.date,
            date,
            dynamic_groups,
            unit_key,
            assertion_identity,
            admission: anchor.admission,
            indexed: anchor.indexed,
        };
        for group in result.scope.groups.clone() {
            result.add_selector(&group.selector)?;
        }
        if let Some(selector) = selector {
            result.add_selector(&selector)?;
        }
        Ok(result)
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

    pub async fn admit(
        &self,
        tx: &DatabaseTransaction,
        key: &ItemSpaceKey,
        input: &QuerySource,
    ) -> ItemResult<()> {
        if let Some(date) = &self.anchor_date {
            date.admit(tx, input).await?;
        }
        if let Some(date) = &self.date {
            date.admit(tx, input).await?;
        }
        for query in &self.admission {
            graph_schema::require_value_indexes_at(tx, key, query, input).await?;
        }
        if !self.indexed.is_empty() {
            let active = graph_schema::value_indexes_at(tx, key, input).await?;
            for name in &self.indexed {
                if !active.contains(name) {
                    return Err(ItemError::PropertyNotIndexed {
                        property: name.clone(),
                    });
                }
            }
        }
        Ok(())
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
        let bytes = serde_json::to_vec(&(
            CURSOR_VERSION,
            key,
            selection,
            &self.scope.groups,
            &self.scope.unit_predicate,
            &self.scope.generation,
            context,
        ))
        .map_err(|_| ItemError::InvalidPage)?;
        Ok(blake3::hash(&bytes).to_hex().to_string())
    }

    pub fn finish(&self, mut query: SelectStatement) -> SelectStatement {
        query.with_cte(self.with.clone()).to_owned()
    }
}

pub(in crate::items) fn cte(name: &str, query: SelectStatement) -> CommonTableExpression {
    CommonTableExpression::new()
        .table_name(Alias::new(name))
        .query(query)
        .to_owned()
}

pub(super) fn units() -> SelectStatement {
    Query::select()
        .from_as(Alias::new("selection_units"), Alias::new("u"))
        .expr_as(col("u", "unit_id"), Alias::new("unit_id"))
        .to_owned()
}

pub(in crate::items) fn join_item(
    input: &QuerySource,
    query: &mut SelectStatement,
    key: &ItemSpaceKey,
    alias: &str,
    id: Expr,
) {
    join_item_ordered(input, query, key, alias, "item_id", id, false);
}

pub(in crate::items) fn join(
    query: &mut SelectStatement,
    table: TableRef,
    condition: Cond,
    ordered: bool,
) -> &mut SelectStatement {
    if ordered {
        // SQLite preserves CROSS JOIN loop order; SeaQuery drops its ON clause.
        query.cross_join(table).cond_where(condition)
    } else {
        query.join(JoinType::InnerJoin, table, condition)
    }
}

pub(in crate::items) fn join_item_ordered(
    input: &QuerySource,
    query: &mut SelectStatement,
    key: &ItemSpaceKey,
    alias: &str,
    column: &str,
    id: Expr,
    ordered: bool,
) {
    join(
        query,
        input.table_as(QueryTable::Item, alias),
        Cond::all()
            .add(input.scope(key, alias))
            .add(col(alias, column).eq(id))
            .add(col(alias, "alive").eq(true)),
        ordered,
    );
}

pub(in crate::items) fn follow(
    input: &QuerySource,
    query: &mut SelectStatement,
    key: &ItemSpaceKey,
    start: &str,
    steps: &[DateRelationStep],
    prefix: &str,
) -> ItemResult<(String, String)> {
    follow_ordered(input, query, key, start, steps, prefix, false)
}

pub(in crate::items) fn follow_ordered(
    input: &QuerySource,
    query: &mut SelectStatement,
    key: &ItemSpaceKey,
    start: &str,
    steps: &[DateRelationStep],
    prefix: &str,
    ordered: bool,
) -> ItemResult<(String, String)> {
    let mut previous = start.to_string();
    let mut final_edge = String::new();
    for (index, step) in steps.iter().enumerate() {
        let edge = format!("{prefix}_e{index}");
        let target = format!("{prefix}_t{index}");
        let (from, to) = match step.direction {
            ItemRelationDirection::Outgoing => ("parent_key", "child_key"),
            ItemRelationDirection::Incoming => ("child_key", "parent_key"),
        };
        join(
            query,
            input.table_as(QueryTable::Edge, &edge),
            Cond::all()
                .add(input.scope(key, &edge))
                .add(col(&edge, from).eq(col(&previous, "local_id")))
                .add(
                    col(&edge, "relation_id")
                        .eq(physical_keys::name_expr(input.space(key), &step.relation)),
                )
                .add(col(&edge, "alive").eq(true)),
            ordered,
        );
        join_item_ordered(
            input,
            query,
            key,
            &target,
            "local_id",
            col(&edge, to),
            ordered,
        );
        query
            .cond_where(graph_queries::date_edge_predicate(
                input,
                &step.edge_predicate,
                key,
                &edge,
            )?)
            .cond_where(graph_queries::date_item_predicate(
                input,
                &step.target_predicate,
                key,
                &target,
            )?);
        previous = target;
        final_edge = edge;
    }
    Ok((previous, final_edge))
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
    let mut groups = normalized
        .drain(..)
        .map(|group| {
            serde_json::to_vec(&group)
                .map(|key| (key, group))
                .map_err(|_| ItemError::InvalidPage)
        })
        .collect::<ItemResult<Vec<_>>>()?;
    groups.sort_by(|a, b| a.0.cmp(&b.0));
    groups.dedup_by(|a, b| a.0 == b.0);
    normalized.extend(groups.into_iter().map(|(_, group)| group));
    Ok(normalized)
}
