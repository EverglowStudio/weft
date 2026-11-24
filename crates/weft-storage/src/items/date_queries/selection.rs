//! Admission and SQL relations: eligible -> units -> constraints -> browse dates.
use super::*;
use sea_orm::sea_query::{Func, OverStatement, WindowStatement};
use std::collections::BTreeSet;

// Only this relation has completed membership, ordering and the page limit.
const MEMBER_PAGE: &str = "date_member_page";
// A single already-admitted outer Item, used only for local date membership.
const LOCAL_UNIT: &str = "date_local_unit";

#[derive(Clone)]
pub(super) struct Selection {
    pub value: DateQuery,
    pub calendar: calendar::Calendar,
    pub admission: ItemQuery,
    pub indexed: BTreeSet<String>,
    with: WithClause,
    selected: CommonTableExpression,
    pub unit_key: UnitKey,
    pub source_groups: Vec<ItemGroupConstraint>,
    /// Calendar membership over the completed date relation, using its `u` key.
    pub calendar_filter: Option<Expr>,
    pub calendar_member_filter: Option<DateMemberFilter>,
    pub input: QuerySource,
    pub key: ItemSpaceKey,
    pub admitted: WithClause,
    pub correlated: bool,
    supplied_units: bool,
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
        let supplied_units = units.is_some();
        let (with, selected, admitted) = build_relations(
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
            selected,
            unit_key,
            source_groups,
            calendar_filter: None,
            calendar_member_filter: None,
            input: input.clone(),
            key: key.clone(),
            admitted,
            correlated: false,
            supplied_units,
        })
    }

    pub fn set_calendar_filter(&mut self, filter: &DateMemberFilter) -> ItemResult<()> {
        self.calendar_filter = Some(sql::date_filter(
            &self.calendar,
            &self.unit_key,
            filter,
            "date_selected",
        )?);
        self.calendar_member_filter = Some(filter.clone());
        Ok(())
    }

    /// On this input the reverse seek already has the live Item in its space.
    /// Its original matching query is the entire admission proof.
    pub(super) fn can_probe_year_unit(&self) -> bool {
        !self.input.uses_history()
            && !self.supplied_units
            && !self.correlated
            && matches!(self.unit_key, UnitKey::Item)
            && matches!(self.value.unit, DateUnitSelector::Identity)
            && matches!(self.value.query.scope, ItemQueryScope::All)
            && self.value.constraints.is_empty()
            && self.source_groups.is_empty()
            && matches!(
                (&self.calendar_filter, &self.calendar_member_filter),
                (None, None) | (Some(_), Some(DateMemberFilter::All))
            )
    }

    /// A complete date proof for one admitted Item. In particular, Related
    /// fields must traverse their own owners, not use LOCAL_UNIT's Unit shortcut.
    pub fn local_dates(&self, unit: SelectStatement) -> ItemResult<(WithClause, &'static str)> {
        let mut with = WithClause::new();
        with.cte(cte("date_seek_local_unit", unit));
        let selected = append_dates(
            &self.input,
            &mut with,
            &self.key,
            "date_seek_local_unit",
            &self.value.fields,
            self.value.reduce,
            "date_seek_local",
            None,
            &self.unit_key,
            &self.source_groups,
            true,
        )?;
        with.cte(selected);
        let raw = if matches!(self.value.fields.as_slice(), [field]
            if matches!(field.source, DateSourceSelector::Unit)
                && field.instant_path.is_some() != field.civil_path.is_some())
        {
            "date_seek_local_selected"
        } else {
            "date_seek_local_raw"
        };
        Ok((with, raw))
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
        select.with_cte(self.with()).to_owned()
    }

    pub fn with(&self) -> WithClause {
        let mut with = self.with.clone();
        with.cte(self.selected.clone());
        with
    }

    pub fn finish_extent(&self, mut select: SelectStatement) -> SelectStatement {
        // Only extent shares the completed dates between bounds and Unknown.
        // Other reads retain their existing CTE planning and correlation.
        let mut with = self.with.clone();
        with.cte(self.selected.clone().materialized(true).to_owned());
        select.with_cte(with).to_owned()
    }

    fn unit_field(&self) -> Option<&DateField> {
        if !matches!(self.unit_key, UnitKey::Item)
            || !matches!(self.value.unit, DateUnitSelector::Identity)
            || !self.value.constraints.is_empty()
            || !self.source_groups.is_empty()
            || self.calendar_filter.is_some()
        {
            return None;
        }
        match self.value.fields.as_slice() {
            [field]
                if matches!(field.source, DateSourceSelector::Unit)
                    && field.instant_path.is_some() != field.civil_path.is_some() =>
            {
                Some(field)
            }
            _ => None,
        }
    }

    /// Limit only driver admission. Overflow restores the complete eligible
    /// relation, and both arms still need the original local date predicate.
    pub fn bounded_unit_candidates(
        &self,
        input: &QuerySource,
        key: &ItemSpaceKey,
        filter: &DateMemberFilter,
    ) -> ItemResult<Option<SelectStatement>> {
        let Some(field) = self.unit_field() else {
            return Ok(None);
        };
        if !matches!(
            filter,
            DateMemberFilter::Group {
                key: DateGroupKey::Day { .. }
            } | DateMemberFilter::CalendarRange { .. }
        ) {
            return Ok(None);
        }
        let bounds = sql::calendar_bounds(&self.calendar, filter)?;
        let (path, intervals) = if let Some(path) = &field.instant_path {
            (path, bounds.instants)
        } else {
            (
                field.civil_path.as_ref().ok_or(ItemError::InvalidPage)?,
                vec![(bounds.start_day, bounds.end_day)],
            )
        };
        let mut range = Cond::any();
        if intervals.is_empty() {
            range = range.add(Expr::Constant(false.into()));
        }
        for (lo, hi) in intervals {
            range = range.add(
                Cond::all()
                    .add(col("date_time", "time_key").gte(lo))
                    .add(col("date_time", "time_key").lt(hi)),
            );
        }
        // The native Time key is unique per owner at this one path, including
        // Retained inputs. Repeated JSON values cannot consume extra slots.
        let limited = Query::select()
            .expr_as(col("date_time", "owner_key"), Alias::new("unit_key"))
            .from(input.table_as(QueryTable::Time, "date_time"))
            .cond_where(input.scope(key, "date_time"))
            .and_where(col("date_time", "owner_kind").eq(OwnerKind::Item.as_i64()))
            .and_where(
                col("date_time", "path_id").eq(physical_keys::path_expr(input.space(key), path)?),
            )
            .cond_where(range)
            .limit(4097)
            .to_owned();
        let name = "date_time_candidates";
        let overflow = Query::select()
            .expr(Expr::Constant(1.into()))
            .from(Alias::new(name))
            .offset(4096)
            .limit(1)
            .to_owned();
        let mut chosen = Query::select();
        chosen
            .expr_as(col("i", "item_id"), Alias::new("unit_id"))
            .expr_as(col("i", "local_id"), Alias::new("unit_key"))
            .from_as(Alias::new(name), Alias::new("dc"))
            .cross_join(input.table_as(QueryTable::Item, "i"))
            .cond_where(input.scope(key, "i"))
            .and_where(col("i", "alive").eq(true))
            .and_where(col("i", "local_id").eq(col("dc", "unit_key")))
            .and_where(Expr::exists(overflow.clone()).eq(Expr::Constant(false.into())))
            .cond_where(graph_queries::date_item_predicate(
                input,
                &ItemPredicate::Scope {
                    scope: self.value.query.scope.clone(),
                },
                key,
                "i",
            )?)
            .cond_where(graph_queries::date_item_predicate(
                input,
                &self.value.query.predicate,
                key,
                "i",
            )?);
        // A broad date range must not replace a sparse Type/equality driver
        // with a scan of every Time owner. Reuse its full original builder.
        let mut eligible = graph_queries::eligible_item_select(input, key, &self.value.query)?;
        eligible
            .clear_selects()
            .expr_as(col("i", "item_id"), Alias::new("unit_id"))
            .expr_as(col("i", "local_id"), Alias::new("unit_key"))
            .and_where(Expr::exists(overflow).eq(Expr::Constant(true.into())));
        Ok(Some(
            chosen
                .union(UnionType::All, eligible)
                .with_cte(
                    WithClause::new()
                        .cte(cte(name, limited).materialized(true).to_owned())
                        .to_owned(),
                )
                .to_owned(),
        ))
    }

    pub fn unit_membership(
        &self,
        input: &QuerySource,
        key: &ItemSpaceKey,
        filter: &DateMemberFilter,
    ) -> ItemResult<Option<Expr>> {
        if !matches!(
            filter,
            DateMemberFilter::Group {
                key: DateGroupKey::Unknown | DateGroupKey::Day { .. }
            } | DateMemberFilter::CalendarRange { .. }
        ) || self.unit_field().is_none()
        {
            return Ok(None);
        }
        let mut with = WithClause::new();
        with.cte(cte(
            LOCAL_UNIT,
            Query::select()
                .expr_as(col("u", "unit_id"), Alias::new("unit_id"))
                .expr_as(col("u", "unit_key"), Alias::new("unit_key"))
                .to_owned(),
        ));
        // Reuse date selection semantics, including the native Time projection,
        // instead of introducing a second definition of a known date. Only the
        // owners change: the outer relation already admitted this live Item.
        let selected = append_dates(
            input,
            &mut with,
            key,
            LOCAL_UNIT,
            &self.value.fields,
            self.value.reduce,
            "date_local",
            None,
            &self.unit_key,
            &self.source_groups,
            false,
        )?;
        with.cte(selected);
        let mut dates = sql::selected_dates_for_unit(&self.unit_key, "date_local_selected");
        Ok(Some(sql::filter_dates(
            &self.calendar,
            filter,
            dates.with_cte(with).to_owned(),
        )?))
    }

    /// Membership is proved before paging; annotation still uses the completed
    /// page. Only the simple Unit shape may use LOCAL_UNIT's owner shortcut.
    pub fn member_membership(
        &self,
        input: &QuerySource,
        key: &ItemSpaceKey,
        filter: &DateMemberFilter,
    ) -> ItemResult<Option<Expr>> {
        if !matches!(self.unit_key, UnitKey::Item)
            || self.correlated
            || self.calendar_filter.is_some()
            || !self.source_groups.is_empty()
            || matches!(filter, DateMemberFilter::All)
        {
            return Ok(None);
        }
        if let Some(predicate) = self.unit_membership(input, key, filter)? {
            return Ok(Some(predicate));
        }
        if matches!(
            filter,
            DateMemberFilter::Group {
                key: DateGroupKey::Unknown
            }
        ) && !input.uses_history()
        {
            return Ok(Some(self.no_raw_dates(col("u", "unit_key"))?));
        }
        let unit = Query::select()
            .expr_as(col("u", "unit_id"), Alias::new("unit_id"))
            .expr_as(col("u", "unit_key"), Alias::new("unit_key"))
            .to_owned();
        let (with, raw) = self.local_dates(unit)?;
        let unknown = matches!(
            filter,
            DateMemberFilter::Group {
                key: DateGroupKey::Unknown
            }
        );
        let dates = Query::select()
            .expr(Expr::Constant(1.into()))
            .from_as(
                Alias::new(if unknown {
                    raw
                } else {
                    "date_seek_local_selected"
                }),
                Alias::new("d"),
            )
            .with_cte(with)
            .to_owned();
        Ok(Some(sql::filter_dates(&self.calendar, filter, dates)?))
    }

    /// Unknown means no native date on any admitted owner. Priority, family
    /// preference and reduction cannot turn a nonempty raw relation into an
    /// empty one. Walk each distinct selector just once for all of its paths.
    pub(super) fn no_raw_dates(&self, unit_key: Expr) -> ItemResult<Expr> {
        let mut sources: Vec<(&DateSourceSelector, Vec<Expr>)> = Vec::new();
        for field in &self.value.fields {
            let i = sources
                .iter()
                .position(|(source, _)| *source == &field.source)
                .unwrap_or_else(|| {
                    sources.push((&field.source, Vec::new()));
                    sources.len() - 1
                });
            for path in [&field.instant_path, &field.civil_path]
                .into_iter()
                .flatten()
            {
                sources[i].1.push(physical_keys::path_expr(
                    self.input.dictionary_space(&self.key),
                    path,
                )?);
            }
        }
        let mut absent = Cond::all();
        for (source, paths) in sources {
            let mut any = Query::select();
            any.expr(Expr::Constant(1.into()));
            let (kind, owner) = match source {
                DateSourceSelector::Unit => {
                    any.from(self.input.table_as(QueryTable::Time, "unknown_time"));
                    (OwnerKind::Item, unit_key.clone())
                }
                DateSourceSelector::Related { steps, owner } => {
                    // Isolate the correlated unit; the established ordered path
                    // traversal checks every live edge/target and both predicates.
                    let start = Query::select()
                        .expr_as(unit_key.clone(), Alias::new("local_id"))
                        .to_owned();
                    any.from_subquery(start, Alias::new("unknown_unit"));
                    let (target, edge) = follow_from_units(
                        &self.input,
                        &mut any,
                        &self.key,
                        "unknown_unit",
                        steps,
                        "unknown_source",
                        true,
                    )?;
                    any.cross_join(self.input.table_as(QueryTable::Time, "unknown_time"));
                    match owner {
                        DateSourceOwner::Target => (OwnerKind::Item, col(&target, "local_id")),
                        DateSourceOwner::Edge => (OwnerKind::Edge, col(&edge, "local_id")),
                    }
                }
                _ => return Err(ItemError::InvalidPage),
            };
            any.and_where(
                col("unknown_time", "space_id").eq(self.input.dictionary_space(&self.key)),
            )
            .and_where(col("unknown_time", "owner_kind").eq(Expr::Constant(kind.as_i64().into())))
            .and_where(col("unknown_time", "owner_key").eq(owner))
            .and_where(col("unknown_time", "path_id").is_in(paths));
            absent = absent.add(Expr::exists(any).not());
        }
        Ok(absent.into())
    }

    pub fn member_candidates(
        &self,
        input: &QuerySource,
        key: &ItemSpaceKey,
        filter: &DateMemberFilter,
    ) -> ItemResult<Option<SelectStatement>> {
        if self.correlated || self.supplied_units {
            return Ok(None);
        }
        if let Some(units) = self.bounded_unit_candidates(input, key, filter)? {
            return Ok(Some(units));
        }
        seek::member_candidates(self, filter)
    }

    pub fn with_member_page(
        &self,
        input: &QuerySource,
        key: &ItemSpaceKey,
        filter: &DateMemberFilter,
        page: SelectStatement,
        selected_units: Option<SelectStatement>,
    ) -> ItemResult<WithClause> {
        let mut with = if matches!(filter, DateMemberFilter::All) {
            // All still admits strict constraints before paging, but does not
            // need global browse dates. Build those only for the completed page.
            if selected_units.is_none() {
                self.admitted.clone()
            } else {
                admitted_relations(
                    input,
                    key,
                    &self.value,
                    &self.calendar,
                    selected_units,
                    None,
                    &self.unit_key,
                    &self.source_groups,
                )?
            }
        } else {
            self.with()
        };
        // The completed membership/order/limit must bound annotation owners.
        with.cte(cte(MEMBER_PAGE, page).materialized(true).to_owned());
        let selected = append_dates(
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
            false,
        )?;
        with.cte(selected);
        Ok(with)
    }

    pub fn use_units(
        &mut self,
        input: &QuerySource,
        key: &ItemSpaceKey,
        units: SelectStatement,
        correlation: Option<&GroupCorrelation>,
    ) -> ItemResult<()> {
        let units = if matches!(self.unit_key, UnitKey::Item) && correlation.is_some() {
            // The public correlated helper accepts only a UUID expression.
            // Resolve its private key at this shared entrance, not per field.
            // A missing Item must still retain the helper's All/Unknown unit.
            Query::select()
                .expr_as(col("unit_context", "unit_id"), Alias::new("unit_id"))
                .expr_as(col("unit_context_item", "local_id"), Alias::new("unit_key"))
                .from_subquery(units, Alias::new("unit_context"))
                .join(
                    JoinType::LeftJoin,
                    input.table_as(QueryTable::Item, "unit_context_item"),
                    Cond::all().add(input.scope(key, "unit_context_item")).add(
                        col("unit_context_item", "item_id").eq(col("unit_context", "unit_id")),
                    ),
                )
                .to_owned()
        } else {
            units
        };
        (self.with, self.selected, self.admitted) = build_relations(
            input,
            key,
            &self.value,
            &self.calendar,
            Some(units),
            correlation,
            &self.unit_key,
            &self.source_groups,
        )?;
        self.input = input.clone();
        self.key = key.clone();
        self.correlated = correlation.is_some();
        self.supplied_units = true;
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
    column: &str,
    id: Expr,
) {
    select.join(
        JoinType::InnerJoin,
        input.table_as(QueryTable::Item, alias),
        Cond::all()
            .add(col(alias, column).eq(id))
            .add(input.scope(key, alias))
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
    follow_from_units(input, select, key, start, steps, prefix, false)
}

fn follow_from_units(
    input: &QuerySource,
    select: &mut SelectStatement,
    key: &ItemSpaceKey,
    start: &str,
    steps: &[DateRelationStep],
    prefix: &str,
    units_first: bool,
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
        let matching = Cond::all()
            .add(col(&edge, from).eq(col(&previous, "local_id")))
            .add(input.scope(key, &edge))
            .add(
                col(&edge, "relation_id")
                    .eq(physical_keys::name_expr(input.space(key), &step.relation)),
            )
            .add(col(&edge, "alive").eq(true));
        if units_first {
            select
                .cross_join(input.table_as(QueryTable::Edge, &edge))
                .cond_where(matching)
                .cross_join(input.table_as(QueryTable::Item, &target))
                .cond_where(
                    Cond::all()
                        .add(col(&target, "local_id").eq(col(&edge, to)))
                        .add(input.scope(key, &target))
                        .add(col(&target, "alive").eq(true)),
                );
        } else {
            select.join(
                JoinType::InnerJoin,
                input.table_as(QueryTable::Edge, &edge),
                matching,
            );
            join_item(input, select, key, &target, "local_id", col(&edge, to));
        }
        select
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
    let mut eligible = graph_queries::eligible_item_select(input, key, &value.query)?;
    eligible.expr_as(col("i", "local_id"), Alias::new("unit_key"));
    let mut units = Query::select();
    units.from_as(Alias::new("date_eligible"), Alias::new("de"));
    // Eligible IDs are already unique live Items in this query's snapshot.
    if !matches!(&value.unit, DateUnitSelector::Identity) {
        units.distinct();
        join_item(
            input,
            &mut units,
            key,
            "date_start",
            "item_id",
            col("de", "item_id"),
        );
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
                input.owner_match("ur", &OwnerRef::item("date_start")).add(
                    col("ur", "property_id")
                        .eq(physical_keys::name_expr(input.space(key), &path[0])),
                ),
            );
            join_item(
                input,
                &mut units,
                key,
                "unit_ref",
                "item_id",
                col("ur", "target_id"),
            );
            units.cond_where(graph_queries::date_item_predicate(
                input,
                target_predicate,
                key,
                "unit_ref",
            )?);
            "unit_ref".into()
        }
    };
    units
        .expr_as(col(&unit, "item_id"), Alias::new("unit_id"))
        .expr_as(
            col(&unit, if unit == "de" { "unit_key" } else { "local_id" }),
            Alias::new("unit_key"),
        );

    let mut with = WithClause::new();
    with.cte(cte("date_eligible", eligible))
        .cte(cte("date_candidate_units", units));
    Ok(with)
}

#[expect(
    clippy::too_many_arguments,
    reason = "Keep the independent query inputs explicit at this private SQL builder."
)]
fn build_relations(
    input: &QuerySource,
    key: &ItemSpaceKey,
    value: &DateQuery,
    calendar: &calendar::Calendar,
    selected_units: Option<SelectStatement>,
    correlation: Option<&GroupCorrelation>,
    unit_key: &UnitKey,
    groups: &[ItemGroupConstraint],
) -> ItemResult<(WithClause, CommonTableExpression, WithClause)> {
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
    let admitted = with.clone();
    let selected = append_dates(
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
        false,
    )?;
    Ok((with, selected, admitted))
}

#[expect(
    clippy::too_many_arguments,
    reason = "Keep the independent query inputs explicit at this private SQL builder."
)]
pub(super) fn admitted_relations(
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
    // This private payload is separate from UnitKey's public UUID/pair identity.
    if matches!(unit_key, UnitKey::Item) {
        admitted.expr_as(col("u", "unit_key"), Alias::new("unit_key"));
    }
    admitted.from_as(Alias::new("date_candidate_units"), Alias::new("u"));
    for (index, constraint) in value.constraints.iter().enumerate() {
        let prefix = format!("date_constraint_{index}");
        let selected = append_dates(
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
            false,
        )?;
        with.cte(selected);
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
    owners.from_as(Alias::new(units), Alias::new("du"));
    unit_key.project(&mut owners, "du", false);
    if matches!(unit_key, UnitKey::Item) {
        owners.expr_as(col("du", "unit_key"), Alias::new("unit_key"));
    }
    if units == LOCAL_UNIT {
        // unit_membership admits only an outer live Item with a Unit
        // field and no source groups. Re-reading eligible or Item is redundant.
        owners
            .expr_as(
                Expr::val(OwnerKind::Item.as_i64()),
                Alias::new("owner_kind"),
            )
            .expr_as(col("du", "unit_key"), Alias::new("owner_key"));
        return Ok(owners);
    }
    // All owner relations already have admitted candidate units, including
    // global calendar scans. Keep those units ahead of Item and relation
    // lookups so unrelated owners cannot drive a whole-space traversal.
    owners
        .cross_join(input.table_as(QueryTable::Item, "source_start"))
        .cond_where(
            Cond::all()
                .add(input.scope(key, "source_start"))
                .add(col("source_start", "item_id").eq(col("du", "unit_id")))
                .add(col("source_start", "alive").eq(true)),
        );
    if matches!(unit_key, UnitKey::Item) {
        owners.and_where(col("source_start", "local_id").eq(col("du", "unit_key")));
    }
    let (kind, owner) = match source {
        DateSourceSelector::Unit => (OwnerKind::Item, col("source_start", "local_id")),
        DateSourceSelector::Related { steps, owner } => {
            let (target, edge) = follow_from_units(
                input,
                &mut owners,
                key,
                "source_start",
                steps,
                "source",
                true,
            )?;
            unit_key.pin(&mut owners, steps, "du", "source");
            match owner {
                DateSourceOwner::Edge => (OwnerKind::Edge, col(&edge, "local_id")),
                DateSourceOwner::Target => (OwnerKind::Item, col(&target, "local_id")),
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
        .expr_as(Expr::val(kind.as_i64()), Alias::new("owner_kind"))
        .expr_as(owner, Alias::new("owner_key"));
    Ok(owners)
}

/// Each field selects its own owners and reduces within its preferred family.
/// Fallback only considers the resulting field dates, never another owner.
#[expect(
    clippy::too_many_arguments,
    reason = "Keep the independent query inputs explicit at this private SQL builder."
)]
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
    local: bool,
) -> ItemResult<CommonTableExpression> {
    let single_unit_path = matches!(unit_key, UnitKey::Item)
        && matches!(fields, [field]
            if matches!(&field.source, DateSourceSelector::Unit)
                && field.instant_path.is_some() != field.civil_path.is_some());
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
            let mut owners = field_owners(
                input,
                key,
                units,
                &field.source,
                correlation,
                unit_key,
                groups,
            )?;
            if !single_unit_path {
                owners.distinct();
            }
            with.cte(cte(&name, owners));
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
            if matches!(unit_key, UnitKey::Item) {
                dates.expr_as(col("do", "unit_key"), Alias::new("unit_key"));
            }
            dates
                .from_as(Alias::new(&owners), Alias::new("do"))
                .expr_as(
                    if local {
                        Expr::Constant(((2 * field_index + family) as i32).into())
                    } else {
                        Expr::val((2 * field_index + family) as i32)
                    },
                    Alias::new("priority"),
                )
                .expr_as(
                    if local {
                        Expr::Constant((family as i32).into())
                    } else {
                        Expr::val(family as i32)
                    },
                    Alias::new("family"),
                )
                .expr_as(col("dt", "time_key"), Alias::new("time_key"));
            // Local proofs repeat inside a containing statement. Snapshot-local
            // space IDs and generated ordinals are constants, not user values.
            let space = if local {
                input.dictionary_space(key)
            } else {
                input.space(key)
            };
            let matching = Cond::all()
                .add(col("dt", "space_id").eq(space.clone()))
                .add(col("dt", "owner_kind").eq(col("do", "owner_kind")))
                .add(col("dt", "owner_key").eq(col("do", "owner_key")))
                .add(col("dt", "path_id").eq(physical_keys::path_expr(space, path)?));
            // Drive the existing owner/path primary key from each field's owners.
            // Time ahead of owners can scan the space once per field/family.
            dates
                .cross_join(input.table_as(QueryTable::Time, "dt"))
                .cond_where(matching);
            if let Some(raw) = &mut raw {
                raw.union(UnionType::All, dates);
            } else {
                raw = Some(dates);
            }
        }
    }
    let raw = raw.ok_or(ItemError::InvalidPage)?;
    if single_unit_path {
        // Item candidates (including selected units and completed pages) are
        // unique. Unit owners and their group predicates cannot multiply them.
        // Time has one native i64 per space/kind/owner/path at either read point,
        // so every reduce mode selects this same row, or no row for a missing date.
        return Ok(cte(&format!("{prefix}_selected"), raw));
    }
    let raw_name = format!("{prefix}_raw");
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
    if matches!(unit_key, UnitKey::Item) {
        ranked.expr_as(col("d", "unit_key"), Alias::new("unit_key"));
    }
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
    if matches!(unit_key, UnitKey::Item) {
        selected.expr_as(col("d", "unit_key"), Alias::new("unit_key"));
    }
    selected
        .columns(["priority", "family", "time_key"].map(|c| (Alias::new("d"), Alias::new(c))))
        .from_as(Alias::new(&ranked_name), Alias::new("d"))
        .and_where(col("d", "date_rank").eq(1))
        .distinct();
    with.cte(cte(&raw_name, raw)).cte(cte(&ranked_name, ranked));
    Ok(cte(&format!("{prefix}_selected"), selected))
}
