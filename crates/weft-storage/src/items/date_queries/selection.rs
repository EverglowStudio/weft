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
    probe_admitted: Option<WithClause>,
    pub correlated: bool,
    supplied_units: bool,
}

use selection_queries::validate::{path, steps as normalized_steps};

impl DateSourceSelector {
    /// Only unit-relative sources reach the SQL compiler. Assertion owners
    /// have already been resolved against their concrete terminal witness.
    pub(in crate::items) fn traversal(&self) -> Option<(&[DateRelationStep], DateSourceOwner)> {
        match self {
            Self::Unit => Some((&[], DateSourceOwner::Target)),
            Self::Related { steps, owner } => Some((steps, *owner)),
            _ => None,
        }
    }

    fn owner(
        &self,
        graph: Graph<'_>,
        q: &mut SelectStatement,
        start: &str,
        prefix: &str,
    ) -> ItemResult<(OwnerKind, Expr)> {
        let (steps, kind) = self.traversal().ok_or(ItemError::InvalidPage)?;
        let (target, edge) = graph.follow(q, start, steps, prefix)?;
        Ok(match kind {
            DateSourceOwner::Target => (OwnerKind::Item, col(&target, "local_id")),
            DateSourceOwner::Edge => (OwnerKind::Edge, col(&edge, "local_id")),
        })
    }
}

impl DateField {
    pub(in crate::items) fn paths(&self) -> impl Iterator<Item = (i32, &[String])> {
        [self.instant_path.as_deref(), self.civil_path.as_deref()]
            .into_iter()
            .enumerate()
            .filter_map(|(family, path)| Some((family as i32, path?)))
    }
}
impl DateQuery {
    pub(in crate::items) fn all_fields(&self) -> impl Iterator<Item = &DateField> {
        self.fields
            .iter()
            .chain(self.constraints.iter().map(|c| &c.field))
    }
    pub(in crate::items) fn all_fields_mut(&mut self) -> impl Iterator<Item = &mut DateField> {
        self.fields
            .iter_mut()
            .chain(self.constraints.iter_mut().map(|c| &mut c.field))
    }
}
impl DateMemberFilter {
    pub(super) fn unknown(&self) -> bool {
        matches!(
            self,
            Self::Group {
                key: DateGroupKey::Unknown
            }
        )
    }
    pub(super) fn bounded_range(&self) -> bool {
        matches!(
            self,
            Self::Group {
                key: DateGroupKey::Day { .. }
            } | Self::CalendarRange { .. }
        )
    }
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
        tail = step.exists(target);
    }
    Ok(tail)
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
    for (_, p) in field.paths() {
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

/// One field/family fact. Both forward owner probes and reverse Time seeks use
/// this dictionary expression and the same fallback priority.
pub(super) struct DatePath {
    pub priority: i32,
    pub family: i32,
    pub id: Expr,
}
pub(super) struct SourcePaths<'a> {
    pub source: &'a DateSourceSelector,
    pub first_field: usize,
    pub paths: Vec<DatePath>,
}
pub(super) fn source_paths(fields: &[DateField], space: Expr) -> ItemResult<Vec<SourcePaths<'_>>> {
    let mut groups = Vec::<SourcePaths>::new();
    for (ordinal, field) in fields.iter().enumerate() {
        let group = match groups.iter().position(|g| g.source == &field.source) {
            Some(index) => &mut groups[index],
            None => groups.push_mut(SourcePaths {
                source: &field.source,
                first_field: ordinal,
                paths: Vec::new(),
            }),
        };
        for (family, path) in field.paths() {
            group.paths.push(DatePath {
                priority: 2 * ordinal as i32 + family,
                family,
                id: physical_keys::path_expr(space.clone(), path)?,
            });
        }
    }
    Ok(groups)
}

fn one_unit_field(fields: &[DateField]) -> Option<&DateField> {
    match fields {
        [field]
            if matches!(field.source, DateSourceSelector::Unit)
                && field.instant_path.is_some() != field.civil_path.is_some() =>
        {
            Some(field)
        }
        _ => None,
    }
}

fn conjunctive_ids(predicate: &ItemPredicate) -> bool {
    match predicate {
        ItemPredicate::Ids { .. } => true,
        ItemPredicate::And { predicates } => predicates.iter().any(conjunctive_ids),
        _ => false,
    }
}

struct Relations<'a> {
    input: &'a QuerySource,
    key: &'a ItemSpaceKey,
    unit_key: &'a UnitKey,
    groups: &'a [ItemGroupConstraint],
    correlation: Option<&'a GroupCorrelation>,
    constrained: bool,
}

impl Selection {
    pub fn graph(&self) -> Graph<'_> {
        Graph::new(&self.input, &self.key, true)
    }

    fn relations<'a>(&'a self, correlation: Option<&'a GroupCorrelation>) -> Relations<'a> {
        Relations {
            input: &self.input,
            key: &self.key,
            unit_key: &self.unit_key,
            groups: &self.source_groups,
            constrained: !self.value.constraints.is_empty(),
            correlation,
        }
    }

    pub(super) fn admitted_units(&self, units: Option<SelectStatement>) -> ItemResult<WithClause> {
        self.relations(None)
            .admit(&self.value, &self.calendar, units, false)
    }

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
            query: ItemQuery::matching(ItemPredicate::default()),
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
        for field in request.all_fields() {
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
            DateUnitSelector::RelationPath { steps } => *steps = normalized_steps(steps)?,
            DateUnitSelector::Ref {
                target_predicate, ..
            } => {
                *target_predicate = selection_queries::validate::predicate(target_predicate)?;
            }
            DateUnitSelector::Identity => {}
        }
        for field in value.all_fields_mut() {
            field.source = unit_key.source(&field.source)?;
            if let DateSourceSelector::Related { steps, .. } = &mut field.source {
                *steps = normalized_steps(steps)?;
            }
        }
        let calendar = calendar::Calendar::new(&value.group_tz)?;
        let supplied_units = units.is_some();
        let relations = Relations {
            input,
            key,
            unit_key: &unit_key,
            groups: &source_groups,
            constrained: !value.constraints.is_empty(),
            correlation: None,
        };
        let probe_admitted = units
            .as_ref()
            .map(|selected| relations.admit_probe(&value, &calendar, selected.clone()))
            .transpose()?;
        let (with, selected, admitted) =
            relations.build(&value, &calendar, units, supplied_units)?;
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
            probe_admitted,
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
        !self.supplied_units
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
    pub fn local_dates(&self, unit: SelectStatement) -> ItemResult<WithClause> {
        self.compile_local("date_seek_local_unit", "date_seek_local", unit, true)
    }

    fn compile_local(
        &self,
        unit: &str,
        prefix: &str,
        row: SelectStatement,
        constants: bool,
    ) -> ItemResult<WithClause> {
        let mut with = WithClause::new();
        with.define(unit, row);
        let selected = self.relations(None).dates(
            &mut with,
            unit,
            &self.value.fields,
            self.value.reduce,
            prefix,
            constants,
        )?;
        with.cte(selected);
        Ok(with)
    }

    pub async fn admit(&self, tx: &DatabaseTransaction) -> ItemResult<()> {
        selection_queries::validate::indexed(
            tx,
            &self.input,
            &self.key,
            std::slice::from_ref(&self.admission),
            &self.indexed,
        )
        .await?;
        if let DateUnitSelector::Ref { path, .. } = &self.value.unit {
            graph_schema::require_ref_value_index(tx, &self.key, &path[0], &self.input).await?;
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

    pub fn is_supplied_units(&self) -> bool {
        self.supplied_units && !self.correlated
    }

    pub fn with_materialized_selected(&self) -> WithClause {
        let mut with = self.with.clone();
        with.cte(self.selected.clone().materialized(true).to_owned());
        with
    }

    pub fn finish_extent(&self, mut select: SelectStatement) -> SelectStatement {
        // Only extent shares the completed dates between bounds and Unknown.
        // Other reads retain their existing CTE planning and correlation.
        select
            .with_cte(self.with_materialized_selected())
            .to_owned()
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
        one_unit_field(&self.value.fields)
    }

    /// Limit only driver admission. Overflow restores the complete eligible
    /// relation, and both arms still need the original local date predicate.
    pub fn bounded_unit_candidates(
        &self,
        filter: &DateMemberFilter,
    ) -> ItemResult<Option<SelectStatement>> {
        let (input, key) = (&self.input, &self.key);
        let Some(field) = self.unit_field() else {
            return Ok(None);
        };
        if !filter.bounded_range() {
            return Ok(None);
        }
        let bounds = sql::calendar_bounds(&self.calendar, filter)?;
        let (family, path) = field.paths().next().ok_or(ItemError::InvalidPage)?;
        let range = bounds.intervals().filter(|(f, _, _)| *f == family).fold(
            Cond::any(),
            |condition, (_, lo, hi)| {
                let time = col("date_time", "time_key");
                condition.add(time.clone().gte(lo).and(time.lt(hi)))
            },
        );
        // A skipped local date can have no instant range.
        let range = if range.is_empty() {
            Cond::any().add(Expr::Constant(false.into()))
        } else {
            range
        };
        // The native Time key is unique per owner at this one path, including
        // Retained inputs. Repeated JSON values cannot consume extra slots.
        let limited = Query::select()
            .expr_as(col("date_time", "owner_key"), "unit_key")
            .from(input.table_as(QueryTable::Time, "date_time"))
            .cond_where(input.scope(key, "date_time"))
            .and_where(col("date_time", "owner_kind").eq(OwnerKind::Item.as_i64()))
            .and_where(
                col("date_time", "path_id").eq(physical_keys::path_expr(input.space(key), path)?),
            )
            .cond_where(range)
            .to_owned();
        let name = "date_time_candidates";
        let mut chosen = Query::select();
        chosen
            .expr_as(col("i", "item_id"), "unit_id")
            .expr_as(col("i", "local_id"), "unit_key")
            .from_as(Alias::new(name), "dc")
            .cross_join(input.table_as(QueryTable::Item, "i"))
            .cond_where(input.scope(key, "i"))
            .and_where(col("i", "alive").eq(true))
            .and_where(col("i", "local_id").eq(col("dc", "unit_key")))
            .cond_where(query_dsl::item_matches(input, key, &self.value.query, "i")?);
        // A broad date range must not replace a sparse Type/equality driver
        // with a scan of every Time owner. Reuse its full original builder.
        let mut eligible = graph_queries::eligible_item_select(input, key, &self.value.query)?;
        eligible
            .clear_selects()
            .expr_as(col("i", "item_id"), "unit_id")
            .expr_as(col("i", "local_id"), "unit_key");
        Ok(Some(query_dsl::bounded_driver(
            name, limited, chosen, eligible,
        )))
    }

    pub fn unit_membership(&self, filter: &DateMemberFilter) -> ItemResult<Option<Expr>> {
        if !(filter.unknown() || filter.bounded_range()) || self.unit_field().is_none() {
            return Ok(None);
        }
        let with = self.compile_local(LOCAL_UNIT, "date_local", outer_unit(), false)?;
        let mut dates = sql::selected_dates_for_unit(&self.unit_key, "date_local_selected");
        Ok(Some(sql::filter_dates(
            &self.calendar,
            filter,
            dates.with_cte(with).take(),
        )?))
    }

    /// Membership is proved before paging; annotation still uses the completed
    /// page. Only the simple Unit shape may use LOCAL_UNIT's owner shortcut.
    pub fn member_membership(&self, filter: &DateMemberFilter) -> ItemResult<Option<Expr>> {
        if !matches!(self.unit_key, UnitKey::Item)
            || self.correlated
            || self.calendar_filter.is_some()
            || !self.source_groups.is_empty()
            || matches!(filter, DateMemberFilter::All)
        {
            return Ok(None);
        }
        if let Some(predicate) = self.unit_membership(filter)? {
            return Ok(Some(predicate));
        }
        if filter.unknown() {
            return Ok(Some(self.no_raw_dates(col("u", "unit_key"))?));
        }
        let with = self.local_dates(outer_unit())?;
        let dates = rows("date_seek_local_selected", "d")
            .expr(Expr::Constant(1.into()))
            .with_cte(with)
            .take();
        Ok(Some(sql::filter_dates(&self.calendar, filter, dates)?))
    }

    /// Unknown means no native date on any admitted owner. Priority, family
    /// preference and reduction cannot turn a nonempty raw relation into an
    /// empty one. Walk each distinct selector just once for all of its paths.
    pub(super) fn no_raw_dates(&self, unit_key: Expr) -> ItemResult<Expr> {
        let mut absent = Cond::all();
        let space = self.input.dictionary_space(&self.key);
        for source in source_paths(&self.value.fields, space.clone())? {
            let mut any = Query::select();
            any.expr(Expr::Constant(1.into()));
            let (kind, owner) = if matches!(source.source, DateSourceSelector::Unit) {
                any.from(self.input.table_as(QueryTable::Time, "unknown_time"));
                (OwnerKind::Item, unit_key.clone())
            } else {
                let start = Query::select().expr_as(unit_key.clone(), "local_id").take();
                any.from_subquery(start, "unknown_unit");
                let owner = source.source.owner(
                    self.graph(),
                    &mut any,
                    "unknown_unit",
                    "unknown_source",
                )?;
                any.cross_join(self.input.table_as(QueryTable::Time, "unknown_time"));
                owner
            };
            any.and_where(col("unknown_time", "space_id").eq(space.clone()))
                .and_where(
                    col("unknown_time", "owner_kind").eq(Expr::Constant(kind.as_i64().into())),
                )
                .and_where(col("unknown_time", "owner_key").eq(owner))
                .and_where(
                    col("unknown_time", "path_id").is_in(source.paths.into_iter().map(|p| p.id)),
                );
            absent = absent.add(Expr::exists(any).not());
        }
        Ok(absent.into())
    }

    pub fn member_candidates(
        &self,
        filter: &DateMemberFilter,
        groups: &[ItemGroupConstraint],
    ) -> ItemResult<Option<SelectStatement>> {
        // Mandatory IDs already bound admission through the Item UUID index.
        // Drive that lookup first, then prove dates on the admitted owners.
        if self.correlated || self.supplied_units || self.has_required_ids() {
            return Ok(None);
        }
        if groups.is_empty()
            && let Some(units) = self.bounded_unit_candidates(filter)?
        {
            return Ok(Some(units));
        }
        seek::member_candidates(self, filter, groups)
    }

    pub fn has_required_ids(&self) -> bool {
        conjunctive_ids(&self.value.query.predicate)
    }

    pub fn annotate_page(
        &self,
        mut with: WithClause,
        page: SelectStatement,
    ) -> ItemResult<WithClause> {
        // The completed membership/order/limit must bound annotation owners.
        with.materialize(MEMBER_PAGE, page);
        let selected = self.relations(None).dates(
            &mut with,
            MEMBER_PAGE,
            &self.value.fields,
            self.value.reduce,
            "date_member",
            false,
        )?;
        with.cte(selected);
        Ok(with)
    }

    pub fn use_units(
        &mut self,
        units: SelectStatement,
        correlation: Option<&GroupCorrelation>,
    ) -> ItemResult<()> {
        let (input, key) = (&self.input, &self.key);
        let units = if matches!(self.unit_key, UnitKey::Item) && correlation.is_some() {
            // The public correlated helper accepts only a UUID expression.
            // Resolve its private key at this shared entrance, not per field.
            // A missing Item must still retain the helper's All/Unknown unit.
            Query::select()
                .column(("unit_context", "unit_id"))
                .expr_as(col("unit_context_item", "local_id"), "unit_key")
                .from_subquery(units, "unit_context")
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
        let probe_admitted =
            self.relations(correlation)
                .admit_probe(&self.value, &self.calendar, units.clone())?;
        (self.with, self.selected, self.admitted) = self.relations(correlation).build(
            &self.value,
            &self.calendar,
            Some(units),
            correlation.is_none(),
        )?;
        self.probe_admitted = Some(probe_admitted);
        self.correlated = correlation.is_some();
        self.supplied_units = true;
        Ok(())
    }

    /// A small set of units can still have a large fan-out. Count traversal
    /// witnesses before DISTINCT or date ranking, once per related selector.
    #[cfg(not(target_arch = "wasm32"))]
    pub(super) fn source_overflow(
        &self,
        units: &SelectStatement,
        limit: u64,
    ) -> ItemResult<Option<SelectStatement>> {
        let mut sources = Vec::new();
        let mut probe = None;
        for field in self.value.all_fields() {
            if matches!(field.source, DateSourceSelector::Unit) || sources.contains(&&field.source)
            {
                continue;
            }
            sources.push(&field.source);
            let mut owners = self
                .relations(None)
                .owners("pin_units", &field.source, false)?;
            owners.clear_selects().expr(Expr::Constant(1.into()));
            sql::union(&mut probe, owners);
        }
        Ok(probe.map(|mut query| {
            let mut with = WithClause::new();
            with.materialize("pin_units", units.clone());
            query.with_cte(with).offset(limit).limit(1).take()
        }))
    }

    pub(super) fn probe_admitted(&self) -> &WithClause {
        self.probe_admitted.as_ref().unwrap_or(&self.admitted)
    }

    pub fn projected_units(&self) -> ItemResult<SelectStatement> {
        let (input, key) = (&self.input, &self.key);
        Ok(Query::select()
            .column("unit_id")
            .from("date_candidate_units")
            .with_cte(unit_relations(input, key, &self.value, None, false)?)
            .to_owned())
    }
}

pub(super) use query_dsl::cte;

pub(super) fn outer_unit() -> SelectStatement {
    Query::select()
        .expr_as(col("u", "unit_id"), "unit_id")
        .expr_as(col("u", "unit_key"), "unit_key")
        .take()
}

fn unit_relations(
    input: &QuerySource,
    key: &ItemSpaceKey,
    value: &DateQuery,
    selected_units: Option<SelectStatement>,
    materialize_selected: bool,
) -> ItemResult<WithClause> {
    if let Some(selected) = selected_units {
        let mut with = WithClause::new();
        if materialize_selected {
            with.materialize("date_candidate_units", selected);
        } else {
            with.define("date_candidate_units", selected);
        }
        return Ok(with);
    }
    let graph = Graph::new(input, key, false);
    let mut eligible = graph_queries::eligible_item_select(input, key, &value.query)?;
    eligible.expr_as(col("i", "local_id"), "unit_key");
    let mut units = Query::select();
    units.from_as("date_eligible", "de");
    // Eligible IDs are already unique live Items in this query's snapshot.
    if !matches!(&value.unit, DateUnitSelector::Identity) {
        units.distinct();
        graph.item(&mut units, "date_start", "item_id", col("de", "item_id"));
    }
    let unit = match &value.unit {
        DateUnitSelector::Identity => "de".to_string(),
        DateUnitSelector::RelationPath { steps } => {
            graph.follow(&mut units, "date_start", steps, "unit")?.0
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
            graph.item(&mut units, "unit_ref", "item_id", col("ur", "target_id"));
            units.cond_where(graph.predicate("unit_ref", target_predicate)?);
            "unit_ref".into()
        }
    };
    units.expr_as(col(&unit, "item_id"), "unit_id").expr_as(
        col(&unit, if unit == "de" { "unit_key" } else { "local_id" }),
        "unit_key",
    );

    let mut with = WithClause::new();
    with.define("date_eligible", eligible)
        .define("date_candidate_units", units);
    Ok(with)
}

impl Relations<'_> {
    fn build(
        &self,
        value: &DateQuery,
        calendar: &calendar::Calendar,
        selected_units: Option<SelectStatement>,
        materialize_selected: bool,
    ) -> ItemResult<(WithClause, CommonTableExpression, WithClause)> {
        let mut with = self.admit(value, calendar, selected_units, materialize_selected)?;
        let admitted = with.clone();
        let selected = self.dates(
            &mut with,
            "date_units",
            &value.fields,
            value.reduce,
            "date",
            false,
        )?;
        Ok((with, selected, admitted))
    }

    fn admit(
        &self,
        value: &DateQuery,
        calendar: &calendar::Calendar,
        selected_units: Option<SelectStatement>,
        materialize_selected: bool,
    ) -> ItemResult<WithClause> {
        let (input, key, unit_key) = (self.input, self.key, self.unit_key);
        let mut with = unit_relations(input, key, value, selected_units, materialize_selected)?;
        let mut admitted = Query::select();
        unit_key.project_date(&mut admitted, "u", true);
        admitted.from_as("date_candidate_units", "u");
        for (index, constraint) in value.constraints.iter().enumerate() {
            let prefix = format!("date_constraint_{index}");
            let selected = self.dates(
                &mut with,
                "date_candidate_units",
                std::slice::from_ref(&constraint.field),
                constraint.reduce,
                &prefix,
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
        with.define("date_units", admitted);
        Ok(with)
    }

    /// Build a non-materialized admission pipeline for `sql::has_more_units` so
    /// SQLite streams `date_candidate_units` and stops immediately at row
    /// `FORWARD_UNIT_LIMIT + 1` instead of materializing every supplied unit.
    fn admit_probe(
        &self,
        value: &DateQuery,
        calendar: &calendar::Calendar,
        selected_units: SelectStatement,
    ) -> ItemResult<WithClause> {
        let mut with = WithClause::new();
        with.inline("date_candidate_units", selected_units);
        let mut admitted = Query::select();
        self.unit_key.project_date(&mut admitted, "u", true);
        admitted.from_as("date_candidate_units", "u");
        if !value.constraints.is_empty() && matches!(self.unit_key, UnitKey::Item) {
            for (index, constraint) in value.constraints.iter().enumerate() {
                let prefix = format!("date_probe_constraint_{index}");
                let unit_name = format!("{prefix}_unit");
                let mut local = WithClause::new();
                local.inline(&unit_name, outer_unit());
                let selected = self.dates(
                    &mut local,
                    &unit_name,
                    std::slice::from_ref(&constraint.field),
                    constraint.reduce,
                    &prefix,
                    true,
                )?;
                local.cte(selected);
                let dates =
                    sql::selected_dates_for_unit(self.unit_key, &format!("{prefix}_selected"))
                        .with_cte(local)
                        .take();
                admitted.and_where(sql::filter_dates(calendar, &constraint.filter, dates)?);
            }
        } else {
            for (index, constraint) in value.constraints.iter().enumerate() {
                let prefix = format!("date_constraint_{index}");
                let selected = self.dates(
                    &mut with,
                    "date_candidate_units",
                    std::slice::from_ref(&constraint.field),
                    constraint.reduce,
                    &prefix,
                    false,
                )?;
                with.cte(selected);
                admitted.and_where(sql::date_filter(
                    calendar,
                    self.unit_key,
                    &constraint.filter,
                    &format!("{prefix}_selected"),
                )?);
            }
        }
        with.inline("date_units", admitted);
        Ok(with)
    }

    fn owners(
        &self,
        units: &str,
        source: &DateSourceSelector,
        local: bool,
    ) -> ItemResult<SelectStatement> {
        let (input, key, unit_key) = (self.input, self.key, self.unit_key);
        let (correlation, groups) = (self.correlation, self.groups);
        unit_key.validate_source(source)?;
        let graph = Graph::new(input, key, true);
        let mut owners = Query::select();
        owners.from_as(Alias::new(units), "du");
        unit_key.project_date(&mut owners, "du", false);
        if units == LOCAL_UNIT
            || (local
                && matches!(source, DateSourceSelector::Unit)
                && matches!(unit_key, UnitKey::Item)
                && groups.is_empty()
                && correlation.is_none())
        {
            // Local date probes already start from one proven live outer Item.
            // Unit fields with no source groups need not re-read `weft_item`.
            let owner_kind = if local {
                Expr::Constant(OwnerKind::Item.as_i64().into())
            } else {
                Expr::val(OwnerKind::Item.as_i64())
            };
            owners
                .expr_as(owner_kind, "owner_kind")
                .expr_as(col("du", "unit_key"), "owner_key");
            return Ok(owners);
        }
        // All owner relations already have admitted candidate units, including
        // global calendar scans. Keep those units ahead of Item and relation
        // lookups so unrelated owners cannot drive a whole-space traversal.
        graph.item(&mut owners, "source_start", "item_id", col("du", "unit_id"));
        if matches!(unit_key, UnitKey::Item) {
            owners.and_where(col("source_start", "local_id").eq(col("du", "unit_key")));
        }
        let (steps, _) = source.traversal().ok_or(ItemError::InvalidPage)?;
        let (kind, owner) = source.owner(graph, &mut owners, "source_start", "source")?;
        unit_key.pin(&mut owners, steps, "du", "source");
        for group in groups {
            GroupCorrelation::constraint(group)?.apply(input, &mut owners, key, source)?;
        }
        if let Some(correlation) = correlation {
            correlation.apply(input, &mut owners, key, source)?;
        }
        owners
            .expr_as(Expr::val(kind.as_i64()), "owner_kind")
            .expr_as(owner, "owner_key");
        Ok(owners)
    }

    /// Each field selects its own owners and reduces within its preferred family.
    /// Fallback only considers the resulting field dates, never another owner.
    fn dates(
        &self,
        with: &mut WithClause,
        units: &str,
        fields: &[DateField],
        reduce: DateSourceReduce,
        prefix: &str,
        local: bool,
    ) -> ItemResult<CommonTableExpression> {
        let (input, key, unit_key) = (self.input, self.key, self.unit_key);
        let single_unit_path =
            matches!(unit_key, UnitKey::Item) && one_unit_field(fields).is_some();
        let mut raw: Option<SelectStatement> = None;
        let space = if local {
            input.dictionary_space(key)
        } else {
            input.space(key)
        };
        let ordinal = |n: i32| {
            if local {
                Expr::Constant(n.into())
            } else {
                Expr::val(n)
            }
        };
        for source in source_paths(fields, space.clone())? {
            let name = format!("{prefix}_owners_{}", source.first_field);
            let mut owners = self.owners(units, source.source, local)?;
            if !single_unit_path && !(local && matches!(source.source, DateSourceSelector::Unit)) {
                owners.distinct();
            }
            with.define(&name, owners);
            // SQLite expands each CTE reference before materialization. For
            // constrained sources share the owner traversal across paths, keeping
            // the complete owner/path primary-key lookup for each fact.
            let shared = !local
                && (self.correlation.is_some() || self.constrained)
                && source.paths.len() > 1;
            let mut paths = None;
            let mut facts = Vec::new();
            for fact in source.paths {
                if shared {
                    let row = Query::select()
                        .expr_as(ordinal(fact.priority), "priority")
                        .expr_as(ordinal(fact.family), "family")
                        .expr_as(fact.id, "path_id")
                        .take();
                    sql::union(&mut paths, row);
                } else {
                    facts.push((ordinal(fact.priority), ordinal(fact.family), fact.id));
                }
            }
            let path_name = format!("{name}_paths");
            if let Some(paths) = paths {
                with.define(&path_name, paths);
                facts.push((
                    col(&path_name, "priority"),
                    col(&path_name, "family"),
                    col(&path_name, "path_id"),
                ));
            }
            for (priority, family, path) in facts {
                let mut dates = Query::select();
                unit_key.project_date(&mut dates, "do", false);
                dates
                    .from_as(Alias::new(&name), "do")
                    .expr_as(priority, "priority")
                    .expr_as(family, "family")
                    .expr_as(col("dt", "time_key"), "time_key");
                if shared {
                    dates.cross_join(Alias::new(&path_name));
                }
                let matching = Cond::all()
                    .add(col("dt", "space_id").eq(space.clone()))
                    .add(col("dt", "owner_kind").eq(col("do", "owner_kind")))
                    .add(col("dt", "owner_key").eq(col("do", "owner_key")))
                    .add(col("dt", "path_id").eq(path));
                // Drive the existing owner/path primary key from each field's owners.
                // Time ahead of owners can scan the space once per field/family.
                dates
                    .cross_join(input.table_as(QueryTable::Time, "dt"))
                    .cond_where(matching);
                sql::union(&mut raw, dates);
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
            .partition_by_columns(unit_key.keys().into_iter().map(|column| ("d", column)))
            .order_by(("d", "priority"), Order::Asc);
        match reduce {
            DateSourceReduce::Earliest => {
                window.order_by(("d", "time_key"), Order::Asc);
            }
            DateSourceReduce::Latest => {
                window.order_by(("d", "time_key"), Order::Desc);
            }
            DateSourceReduce::AnyInRange => {}
        }
        // Priority already orders fields and their preferred instant/civil family.
        // Rank once per complete unit witness instead of repeatedly searching raw
        // rows for a better family, value, and fallback field. AnyInRange omits the
        // time order, so every value of the first available priority remains tied.
        let facts = |name: &str| {
            let mut select = rows(name, "d");
            unit_key.project_date(&mut select, "d", false);
            select.columns(["priority", "family", "time_key"].map(|name| ("d", name)));
            select
        };
        let mut ranked = facts(&raw_name);
        ranked.expr_window_as(Func::cust("DENSE_RANK"), window, "date_rank");
        let mut selected = facts(&ranked_name);
        selected.and_where(col("d", "date_rank").eq(1)).distinct();
        with.define(&raw_name, raw).define(&ranked_name, ranked);
        Ok(cte(&format!("{prefix}_selected"), selected))
    }
}
