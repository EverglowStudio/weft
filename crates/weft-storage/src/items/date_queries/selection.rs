//! Admission and SQL relations: eligible -> units -> constraints -> browse dates.
use super::*;
use sea_orm::sea_query::{Func, OrderedStatement, OverStatement, WindowStatement};
use std::collections::BTreeSet;

// Only this relation has completed membership, ordering and the page limit.
const MEMBER_PAGE: &str = "date_member_page";

#[derive(Clone)]
pub(super) struct Selection {
    pub value: DateQuery,
    pub calendar: calendar::Calendar,
    pub admission: ItemQuery,
    pub indexed: BTreeSet<String>,
    pub with: WithClause,
    pub unit_key: UnitKey,
    pub source_groups: Vec<ItemGroupConstraint>,
    /// Calendar membership over the completed date relation, using its `u` key.
    pub calendar_filter: Option<Expr>,
}

fn path(value: &[String]) -> ItemResult<()> {
    if value.is_empty() || value.len() > 32 {
        return Err(ItemError::InvalidPage);
    }
    Ok(())
}

fn path_predicate(steps: &[DateRelationStep]) -> ItemResult<ItemPredicate> {
    if steps.is_empty() || steps.len() > 4 {
        return Err(ItemError::InvalidPage);
    }
    let mut tail = ItemPredicate::default();
    for step in steps.iter().rev() {
        let empty = |value: &ItemPredicate| matches!(value, ItemPredicate::And { predicates } if predicates.is_empty());
        let target = if empty(&tail) {
            step.target_predicate.clone()
        } else if empty(&step.target_predicate) {
            tail
        } else {
            ItemPredicate::And {
                predicates: vec![step.target_predicate.clone(), tail],
            }
        };
        tail = ItemPredicate::Exists {
            relation: step.relation.clone(),
            direction: step.direction,
            edge_predicate: step.edge_predicate.clone(),
            target_predicate: Box::new(target),
        };
    }
    Ok(tail)
}

fn normalize_steps(steps: &mut [DateRelationStep]) -> ItemResult<()> {
    for step in steps {
        let query = ItemQuery {
            scope: ItemQueryScope::All,
            predicate: ItemPredicate::Exists {
                relation: step.relation.clone(),
                direction: step.direction,
                edge_predicate: step.edge_predicate.clone(),
                target_predicate: Box::new(step.target_predicate.clone()),
            },
            order: vec![],
        }
        .normalized()?;
        let ItemPredicate::Exists {
            relation,
            edge_predicate,
            target_predicate,
            ..
        } = query.predicate
        else {
            return Err(ItemError::InvalidPage);
        };
        step.relation = relation;
        step.edge_predicate = edge_predicate;
        step.target_predicate = *target_predicate;
    }
    Ok(())
}

fn admit_field(
    field: &DateField,
    indexed: &mut BTreeSet<String>,
    predicates: &mut Vec<ItemPredicate>,
) -> ItemResult<()> {
    if field.name.is_empty()
        || field.name.len() > 256
        || (field.instant_path.is_none() && field.civil_path.is_none())
        || (field.instant_path.is_some() && field.instant_path == field.civil_path)
    {
        return Err(ItemError::InvalidPage);
    }
    for p in [&field.instant_path, &field.civil_path]
        .into_iter()
        .flatten()
    {
        path(p)?;
        indexed.insert(p[0].clone());
    }
    if let DateSourceSelector::Related { steps, .. }
    | DateSourceSelector::AssertionRelated { steps, .. } = &field.source
    {
        predicates.push(path_predicate(steps)?);
    }
    Ok(())
}

impl Selection {
    pub fn new(input: &QuerySource, key: &ItemSpaceKey, request: &DateQuery) -> ItemResult<Self> {
        Self::build(input, key, request, UnitKey::Item, None, vec![])
    }
    pub fn assertions(
        input: &QuerySource,
        key: &ItemSpaceKey,
        request: &ItemAssertionDates,
        units: SelectStatement,
        unit_key: UnitKey,
        groups: Vec<ItemGroupConstraint>,
    ) -> ItemResult<Self> {
        let query = DateQuery {
            query: ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemPredicate::default(),
                order: vec![],
            },
            unit: DateUnitSelector::Identity,
            fields: request.fields.clone(),
            reduce: request.reduce,
            constraints: request.constraints.clone(),
            group_tz: request.group_tz.clone(),
            generation: "assertion-dates".into(),
        };
        Self::build(input, key, &query, unit_key, Some(units), groups)
    }
    fn build(
        input: &QuerySource,
        key: &ItemSpaceKey,
        request: &DateQuery,
        unit_key: UnitKey,
        units: Option<SelectStatement>,
        source_groups: Vec<ItemGroupConstraint>,
    ) -> ItemResult<Self> {
        crdt::validate_key(key)?;
        if request.fields.is_empty()
            || request.fields.len() > 8
            || request.constraints.len() > 4
            || request.generation.is_empty()
            || request.generation.len() > 256
        {
            return Err(ItemError::InvalidPage);
        }
        // Validate the canonical input before recursively serializing/cloning it.
        let matching = request.query.normalized()?;
        transport::bounded_json(request, MAX_ITEM_COMMAND_BYTES)?;
        let mut indexed = BTreeSet::new();
        let mut names = BTreeSet::new();
        for field in &request.fields {
            if !names.insert(&field.name) {
                return Err(ItemError::InvalidPage);
            }
        }
        // Check aggregate raw and expanded budgets through the canonical AST,
        // including all path predicates together rather than one-at-a-time.
        let mut predicates = vec![request.query.predicate.clone()];
        for field in request.fields.iter().chain(
            request
                .constraints
                .iter()
                .map(|constraint| &constraint.field),
        ) {
            unit_key.validate_source(&field.source)?;
            admit_field(field, &mut indexed, &mut predicates)?;
        }
        match &request.unit {
            DateUnitSelector::Identity => {}
            DateUnitSelector::RelationPath { steps } => predicates.push(path_predicate(steps)?),
            DateUnitSelector::Ref {
                path: p,
                target_predicate,
            } => {
                path(p)?;
                // The shared Ref dependency projection represents declared
                // top-level Ref One/Many properties, not arbitrary JSON strings.
                if p.len() != 1 {
                    return Err(ItemError::InvalidPage);
                }
                indexed.insert(p[0].clone());
                predicates.push(target_predicate.clone());
            }
        }
        let admission = ItemQuery {
            scope: request.query.scope.clone(),
            predicate: ItemPredicate::And { predicates },
            order: vec![],
        }
        .normalized()?;
        let mut value = request.clone();
        value.query = matching;
        value.query.order.clear();
        match &mut value.unit {
            DateUnitSelector::RelationPath { steps } => normalize_steps(steps)?,
            DateUnitSelector::Ref {
                target_predicate, ..
            } => {
                *target_predicate = ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: target_predicate.clone(),
                    order: vec![],
                }
                .normalized()?
                .predicate;
            }
            DateUnitSelector::Identity => {}
        }
        for field in value.fields.iter_mut().chain(
            value
                .constraints
                .iter_mut()
                .map(|constraint| &mut constraint.field),
        ) {
            field.source = unit_key.source(&field.source)?;
            if let DateSourceSelector::Related { steps, .. } = &mut field.source {
                normalize_steps(steps)?;
            }
        }
        let calendar = calendar::Calendar::new(&value.group_tz)?;
        let with = build_relations(
            input,
            key,
            &value,
            &calendar,
            units,
            None,
            &unit_key,
            &source_groups,
        )?;
        Ok(Self {
            value,
            calendar,
            admission,
            indexed,
            with,
            unit_key,
            source_groups,
            calendar_filter: None,
        })
    }

    pub async fn admit(
        &self,
        tx: &DatabaseTransaction,
        key: &ItemSpaceKey,
        input: &QuerySource,
    ) -> ItemResult<()> {
        graph_schema::require_value_indexes_at(tx, key, &self.admission, input).await?;
        let indexed = graph_schema::value_indexes_at(tx, key, input).await?;
        for p in &self.indexed {
            if !indexed.contains(p) {
                return Err(ItemError::PropertyNotIndexed {
                    property: p.clone(),
                });
            }
        }
        if let DateUnitSelector::Ref { path, .. } = &self.value.unit {
            graph_schema::require_ref_value_index_at(tx, key, &path[0], input).await?;
        }
        Ok(())
    }

    pub fn finish(&self, mut select: SelectStatement) -> SelectStatement {
        select.with_cte(self.with.clone()).to_owned()
    }

    pub fn with_member_page(
        &self,
        input: &QuerySource,
        key: &ItemSpaceKey,
        filter: &DateMemberFilter,
        page: SelectStatement,
    ) -> ItemResult<WithClause> {
        let mut with = if matches!(filter, DateMemberFilter::All) {
            // All still admits strict constraints before paging, but does not
            // need global browse dates. Build those only for the completed page.
            admitted_relations(
                input,
                key,
                &self.value,
                &self.calendar,
                None,
                None,
                &self.unit_key,
                &self.source_groups,
            )?
        } else {
            self.with.clone()
        };
        // The completed membership/order/limit must bound annotation owners.
        with.cte(cte(MEMBER_PAGE, page).materialized(true).to_owned());
        append_dates(
            input,
            &mut with,
            key,
            MEMBER_PAGE,
            &self.value.fields,
            self.value.reduce,
            "date_member",
            None,
            &self.unit_key,
            &self.source_groups,
        )?;
        Ok(with)
    }

    pub fn use_units(
        &mut self,
        input: &QuerySource,
        key: &ItemSpaceKey,
        units: SelectStatement,
        correlation: Option<&GroupCorrelation>,
    ) -> ItemResult<()> {
        self.with = build_relations(
            input,
            key,
            &self.value,
            &self.calendar,
            Some(units),
            correlation,
            &self.unit_key,
            &self.source_groups,
        )?;
        Ok(())
    }

    pub fn projected_units(
        &self,
        input: &QuerySource,
        key: &ItemSpaceKey,
    ) -> ItemResult<SelectStatement> {
        Ok(Query::select()
            .column(Alias::new("unit_id"))
            .from(Alias::new("date_candidate_units"))
            .with_cte(unit_relations(input, key, &self.value, None)?)
            .to_owned())
    }
}

pub(super) fn cte(name: &str, query: SelectStatement) -> CommonTableExpression {
    CommonTableExpression::new()
        .table_name(Alias::new(name))
        .query(query)
        .to_owned()
}

fn join_item(
    input: &QuerySource,
    select: &mut SelectStatement,
    key: &ItemSpaceKey,
    alias: &str,
    id: Expr,
) {
    select.join(
        JoinType::InnerJoin,
        input.table_as(QueryTable::Item, alias),
        Cond::all()
            .add(col(alias, "item_id").eq(id))
            .add(col(alias, "app_id").eq(&key.app_id))
            .add(col(alias, "workspace_id").eq(&key.workspace_id))
            .add(col(alias, "alive").eq(true)),
    );
}

pub(super) fn follow(
    input: &QuerySource,
    select: &mut SelectStatement,
    key: &ItemSpaceKey,
    start: &str,
    steps: &[DateRelationStep],
    prefix: &str,
) -> ItemResult<(String, String)> {
    let mut previous = start.to_string();
    let mut final_edge = String::new();
    for (index, step) in steps.iter().enumerate() {
        let edge = format!("{prefix}_e{index}");
        let target = format!("{prefix}_t{index}");
        let (from, to) = match step.direction {
            ItemRelationDirection::Outgoing => ("parent_id", "child_id"),
            ItemRelationDirection::Incoming => ("child_id", "parent_id"),
        };
        select.join(
            JoinType::InnerJoin,
            input.table_as(QueryTable::Edge, &edge),
            Cond::all()
                .add(col(&edge, from).eq(col(&previous, "item_id")))
                .add(col(&edge, "app_id").eq(&key.app_id))
                .add(col(&edge, "workspace_id").eq(&key.workspace_id))
                .add(col(&edge, "relation").eq(&step.relation))
                .add(col(&edge, "alive").eq(true)),
        );
        join_item(input, select, key, &target, col(&edge, to));
        select
            .cond_where(graph_queries::date_edge_predicate(
                input,
                &step.edge_predicate,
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

fn unit_relations(
    input: &QuerySource,
    key: &ItemSpaceKey,
    value: &DateQuery,
    selected_units: Option<SelectStatement>,
) -> ItemResult<WithClause> {
    if let Some(selected) = selected_units {
        let mut with = WithClause::new();
        with.cte(cte("date_candidate_units", selected));
        return Ok(with);
    }
    let eligible = graph_queries::eligible_item_select(input, key, &value.query)?;
    let mut units = Query::select();
    units.from_as(Alias::new("date_eligible"), Alias::new("de"));
    // Eligible IDs are already unique live Items in this query's snapshot.
    if !matches!(&value.unit, DateUnitSelector::Identity) {
        units.distinct();
        join_item(input, &mut units, key, "date_start", col("de", "item_id"));
    }
    let unit = match &value.unit {
        DateUnitSelector::Identity => "de".to_string(),
        DateUnitSelector::RelationPath { steps } => {
            follow(input, &mut units, key, "date_start", steps, "unit")?.0
        }
        DateUnitSelector::Ref {
            path,
            target_predicate,
        } => {
            units.join(
                JoinType::InnerJoin,
                input.table_as(QueryTable::Reference, "ur"),
                Cond::all()
                    .add(col("ur", "app_id").eq(&key.app_id))
                    .add(col("ur", "workspace_id").eq(&key.workspace_id))
                    .add(col("ur", "owner_kind").eq("item"))
                    .add(col("ur", "owner_id").eq(col("date_start", "item_id")))
                    .add(col("ur", "property_name").eq(&path[0])),
            );
            join_item(input, &mut units, key, "unit_ref", col("ur", "target_id"));
            units.cond_where(graph_queries::date_item_predicate(
                input,
                target_predicate,
                key,
                "unit_ref",
            )?);
            "unit_ref".into()
        }
    };
    units.expr_as(col(&unit, "item_id"), Alias::new("unit_id"));

    let mut with = WithClause::new();
    with.cte(cte("date_eligible", eligible))
        .cte(cte("date_candidate_units", units));
    Ok(with)
}

fn build_relations(
    input: &QuerySource,
    key: &ItemSpaceKey,
    value: &DateQuery,
    calendar: &calendar::Calendar,
    selected_units: Option<SelectStatement>,
    correlation: Option<&GroupCorrelation>,
    unit_key: &UnitKey,
    groups: &[ItemGroupConstraint],
) -> ItemResult<WithClause> {
    let mut with = admitted_relations(
        input,
        key,
        value,
        calendar,
        selected_units,
        correlation,
        unit_key,
        groups,
    )?;
    append_dates(
        input,
        &mut with,
        key,
        "date_units",
        &value.fields,
        value.reduce,
        "date",
        correlation,
        unit_key,
        groups,
    )?;
    Ok(with)
}

fn admitted_relations(
    input: &QuerySource,
    key: &ItemSpaceKey,
    value: &DateQuery,
    calendar: &calendar::Calendar,
    selected_units: Option<SelectStatement>,
    correlation: Option<&GroupCorrelation>,
    unit_key: &UnitKey,
    groups: &[ItemGroupConstraint],
) -> ItemResult<WithClause> {
    let mut with = unit_relations(input, key, value, selected_units)?;
    let mut admitted = Query::select();
    unit_key.project(&mut admitted, "u", true);
    admitted.from_as(Alias::new("date_candidate_units"), Alias::new("u"));
    for (index, constraint) in value.constraints.iter().enumerate() {
        let prefix = format!("date_constraint_{index}");
        append_dates(
            input,
            &mut with,
            key,
            "date_candidate_units",
            std::slice::from_ref(&constraint.field),
            constraint.reduce,
            &prefix,
            correlation,
            unit_key,
            groups,
        )?;
        admitted.and_where(sql::date_filter(
            calendar,
            unit_key,
            &constraint.filter,
            &format!("{prefix}_selected"),
        )?);
    }
    with.cte(cte("date_units", admitted));
    Ok(with)
}

fn field_owners(
    input: &QuerySource,
    key: &ItemSpaceKey,
    units: &str,
    source: &DateSourceSelector,
    correlation: Option<&GroupCorrelation>,
    unit_key: &UnitKey,
    groups: &[ItemGroupConstraint],
) -> ItemResult<SelectStatement> {
    unit_key.validate_source(source)?;
    let mut owners = Query::select();
    owners
        .from_as(Alias::new(units), Alias::new("du"))
        .distinct();
    unit_key.project(&mut owners, "du", false);
    if units == MEMBER_PAGE {
        // SQLite must look up each admitted page unit, not scan live Items and
        // probe the small page. UUIDs remain text on both supported backends.
        owners
            .cross_join(input.table_as(QueryTable::Item, "source_start"))
            .cond_where(
                Cond::all()
                    .add(col("source_start", "app_id").eq(&key.app_id))
                    .add(col("source_start", "workspace_id").eq(&key.workspace_id))
                    .add(
                        col("source_start", "item_id")
                            .eq(col("du", "unit_id").cast_as(Alias::new("text"))),
                    )
                    .add(col("source_start", "alive").eq(true)),
            );
    } else {
        join_item(
            input,
            &mut owners,
            key,
            "source_start",
            col("du", "unit_id"),
        );
    }
    let (kind, owner) = match source {
        DateSourceSelector::Unit => ("item", col("source_start", "item_id")),
        DateSourceSelector::Related { steps, owner } => {
            let (target, edge) = follow(input, &mut owners, key, "source_start", steps, "source")?;
            unit_key.pin(&mut owners, steps, "du", "source");
            match owner {
                DateSourceOwner::Edge => ("edge", col(&edge, "edge_id")),
                DateSourceOwner::Target => ("item", col(&target, "item_id")),
            }
        }
        _ => return Err(ItemError::InvalidPage),
    };
    for group in groups {
        GroupCorrelation::constraint(group)?.apply(input, &mut owners, key, source)?;
    }
    if let Some(correlation) = correlation {
        correlation.apply(input, &mut owners, key, source)?;
    }
    owners
        .expr_as(Expr::val(kind), Alias::new("owner_kind"))
        .expr_as(owner, Alias::new("owner_id"));
    Ok(owners)
}

/// Each field selects its own owners and reduces within its preferred family.
/// Fallback only considers the resulting field dates, never another owner.
fn append_dates(
    input: &QuerySource,
    with: &mut WithClause,
    key: &ItemSpaceKey,
    units: &str,
    fields: &[DateField],
    reduce: DateSourceReduce,
    prefix: &str,
    correlation: Option<&GroupCorrelation>,
    unit_key: &UnitKey,
    groups: &[ItemGroupConstraint],
) -> ItemResult<()> {
    let mut raw: Option<SelectStatement> = None;
    // Equal normalized selectors over the same unit relation have exactly the
    // same owners. Share that CTE while keeping each field's date paths separate.
    let mut owners_by_source: Vec<(&DateSourceSelector, String)> = Vec::new();
    for (field_index, field) in fields.iter().enumerate() {
        let owners = if let Some((_, name)) = owners_by_source
            .iter()
            .find(|(source, _)| *source == &field.source)
        {
            name.clone()
        } else {
            let name = format!("{prefix}_owners_{field_index}");
            with.cte(cte(
                &name,
                field_owners(
                    input,
                    key,
                    units,
                    &field.source,
                    correlation,
                    unit_key,
                    groups,
                )?,
            ));
            owners_by_source.push((&field.source, name.clone()));
            name
        };
        for (family, path) in [&field.instant_path, &field.civil_path]
            .into_iter()
            .enumerate()
        {
            let Some(path) = path else {
                continue;
            };
            let mut dates = Query::select();
            unit_key.project(&mut dates, "do", false);
            dates
                .from_as(Alias::new(&owners), Alias::new("do"))
                .expr_as(
                    Expr::val((2 * field_index + family) as i32),
                    Alias::new("priority"),
                )
                .expr_as(Expr::val(family as i32), Alias::new("family"))
                .expr_as(col("dt", "time_key"), Alias::new("time_key"));
            let owner_key = |name: &str| {
                let value = col("do", name);
                if units == MEMBER_PAGE {
                    value.cast_as(Alias::new("text"))
                } else {
                    value
                }
            };
            let matching = Cond::all()
                .add(col("dt", "app_id").eq(&key.app_id))
                .add(col("dt", "workspace_id").eq(&key.workspace_id))
                .add(col("dt", "owner_kind").eq(owner_key("owner_kind")))
                .add(col("dt", "owner_id").eq(owner_key("owner_id")))
                .add(col("dt", "path_key").eq(graph_index::path_key(path)?))
                .add(
                    col("dt", "path")
                        .eq(serde_json::to_string(path).map_err(|_| ItemError::InvalidPage)?),
                );
            if units == MEMBER_PAGE {
                // Drive the existing owner/path primary key from bounded owners.
                // Keep global calendar and correlated selection plans unchanged.
                dates
                    .cross_join(input.table_as(QueryTable::Time, "dt"))
                    .cond_where(matching);
            } else {
                dates.join(
                    JoinType::InnerJoin,
                    input.table_as(QueryTable::Time, "dt"),
                    matching,
                );
            }
            if let Some(raw) = &mut raw {
                raw.union(UnionType::All, dates);
            } else {
                raw = Some(dates);
            }
        }
    }
    let raw_name = format!("{prefix}_raw");
    // Correlated callers select a complete unit witness. Preserve their
    // per-unit comparison plan; bulk selection uses the window plan below.
    if correlation.is_some() {
        let reduced_name = format!("{prefix}_reduced");
        let mut reduced = Query::select();
        unit_key.project(&mut reduced, "d", false);
        reduced
            .columns(["priority", "family", "time_key"].map(|c| (Alias::new("d"), Alias::new(c))))
            .from_as(Alias::new(&raw_name), Alias::new("d"))
            .distinct()
            .and_where(
                Expr::exists(
                    Query::select()
                        .expr(Expr::val(1))
                        .from_as(Alias::new(&raw_name), Alias::new("better"))
                        .cond_where(unit_key.equal("better", "d"))
                        // priority = 2 * field + family; subtracting the family
                        // identifies this field's instant without an extra bind.
                        .and_where(
                            col("better", "priority")
                                .eq(col("d", "priority").sub(col("d", "family"))),
                        )
                        .and_where(col("better", "family").lt(col("d", "family")))
                        .to_owned(),
                )
                .not(),
            );
        if reduce != DateSourceReduce::AnyInRange {
            let earlier = match reduce {
                DateSourceReduce::Earliest => col("other", "time_key").lt(col("d", "time_key")),
                DateSourceReduce::Latest => col("other", "time_key").gt(col("d", "time_key")),
                DateSourceReduce::AnyInRange => unreachable!(),
            };
            reduced.and_where(
                Expr::exists(
                    Query::select()
                        .expr(Expr::val(1))
                        .from_as(Alias::new(&raw_name), Alias::new("other"))
                        .cond_where(unit_key.equal("other", "d"))
                        .and_where(col("other", "priority").eq(col("d", "priority")))
                        .and_where(earlier)
                        .to_owned(),
                )
                .not(),
            );
        }
        let mut selected = Query::select();
        unit_key.project(&mut selected, "d", false);
        let selected = selected
            .columns(["priority", "family", "time_key"].map(|c| (Alias::new("d"), Alias::new(c))))
            .from_as(Alias::new(&reduced_name), Alias::new("d"))
            .and_where(
                Expr::exists(
                    Query::select()
                        .expr(Expr::val(1))
                        .from_as(Alias::new(&reduced_name), Alias::new("better"))
                        .cond_where(unit_key.equal("better", "d"))
                        .and_where(col("better", "priority").lt(col("d", "priority")))
                        .to_owned(),
                )
                .not(),
            )
            .to_owned();
        with.cte(cte(&raw_name, raw.ok_or(ItemError::InvalidPage)?))
            .cte(cte(&reduced_name, reduced))
            .cte(cte(&format!("{prefix}_selected"), selected));
        return Ok(());
    }
    let ranked_name = format!("{prefix}_ranked");
    let mut window = WindowStatement::new();
    window
        .partition_by_columns(
            unit_key
                .keys()
                .into_iter()
                .map(|name| (Alias::new("d"), Alias::new(name))),
        )
        .order_by((Alias::new("d"), Alias::new("priority")), Order::Asc);
    match reduce {
        DateSourceReduce::Earliest => {
            window.order_by((Alias::new("d"), Alias::new("time_key")), Order::Asc);
        }
        DateSourceReduce::Latest => {
            window.order_by((Alias::new("d"), Alias::new("time_key")), Order::Desc);
        }
        DateSourceReduce::AnyInRange => {}
    }
    // Priority already orders fields and their preferred instant/civil family.
    // Rank once per complete unit witness instead of repeatedly searching raw
    // rows for a better family, value, and fallback field. AnyInRange omits the
    // time order, so every value of the first available priority remains tied.
    let mut ranked = Query::select();
    unit_key.project(&mut ranked, "d", false);
    ranked
        .columns(["priority", "family", "time_key"].map(|c| (Alias::new("d"), Alias::new(c))))
        .from_as(Alias::new(&raw_name), Alias::new("d"))
        .expr_window_as(
            Func::cust(Alias::new("DENSE_RANK")),
            window,
            Alias::new("date_rank"),
        );
    let mut selected = Query::select();
    unit_key.project(&mut selected, "d", false);
    selected
        .columns(["priority", "family", "time_key"].map(|c| (Alias::new("d"), Alias::new(c))))
        .from_as(Alias::new(&ranked_name), Alias::new("d"))
        .and_where(col("d", "date_rank").eq(1))
        .distinct();
    with.cte(cte(&raw_name, raw.ok_or(ItemError::InvalidPage)?))
        .cte(cte(&ranked_name, ranked))
        .cte(cte(&format!("{prefix}_selected"), selected));
    Ok(())
}
