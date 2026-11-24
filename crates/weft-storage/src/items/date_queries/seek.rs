//! Native Time seeks with a complete, single-unit date-selection proof.
//!
//! The small path relation shares a proof across fields with identical source
//! selectors. Known candidates either prove admission on their own live Item
//! or use the shared, fully constrained unit relation.
use super::*;
use sea_orm::sea_query::IntoTableRef;

const PATHS: &str = "date_seek_paths";
const UNITS: &str = "date_seek_units";
const SELECTED: &str = "date_seek_local_selected";

struct Seek<'a> {
    plan: &'a selection::Selection,
    sources: Vec<&'a DateSourceSelector>,
    with: WithClause,
    paths: SelectStatement,
    unit_predicate: Option<Cond>,
}

fn constant(value: i32) -> Expr {
    Expr::Constant(value.into())
}

fn union(select: &mut Option<SelectStatement>, row: SelectStatement) {
    if let Some(select) = select {
        select.union(UnionType::All, row);
    } else {
        *select = Some(row);
    }
}

impl<'a> Seek<'a> {
    fn calendar_select(
        plan: &'a selection::Selection,
        year_root: bool,
        build: impl Fn(&Self) -> ItemResult<SelectStatement>,
    ) -> ItemResult<Option<SelectStatement>> {
        let Some(mut seek) = Self::paths(plan)? else {
            return Ok(None);
        };
        if year_root && plan.can_probe_year_unit() {
            seek.unit_predicate = Some(seek.item_matching("seek_unit")?);
            if let Some(select) = bounded(build(&seek)?) {
                return Ok(Some(select));
            }
            // Repeating a large matching predicate per source may exceed the
            // bind budget even when the shared admission below fits.
            seek.unit_predicate = None;
        }
        let mut with = plan.admitted.clone();
        with.cte(
            selection::cte(
                UNITS,
                Query::select()
                    .columns([Alias::new("unit_id"), Alias::new("unit_key")])
                    .from(Alias::new("date_units"))
                    .to_owned(),
            )
            .materialized(true)
            .to_owned(),
        );
        with.cte(
            selection::cte(PATHS, seek.paths.clone())
                .materialized(true)
                .to_owned(),
        );
        seek.with = with;
        Ok(bounded(build(&seek)?))
    }

    fn paths(plan: &'a selection::Selection) -> ItemResult<Option<Self>> {
        if !matches!(plan.unit_key, UnitKey::Item)
            || plan.correlated
            || (plan.calendar_filter.is_some() && plan.calendar_member_filter.is_none())
            || plan.value.fields.iter().any(|field| {
                !matches!(
                    field.source,
                    DateSourceSelector::Unit | DateSourceSelector::Related { .. }
                )
            })
        {
            return Ok(None);
        }
        let mut sources = Vec::new();
        let mut paths = None;
        for (field_index, field) in plan.value.fields.iter().enumerate() {
            let source =
                if let Some(index) = sources.iter().position(|source| *source == &field.source) {
                    index
                } else {
                    sources.push(&field.source);
                    sources.len() - 1
                };
            for (family, path) in [&field.instant_path, &field.civil_path]
                .into_iter()
                .enumerate()
            {
                let Some(path) = path else { continue };
                union(
                    &mut paths,
                    Query::select()
                        .expr_as(constant(source as i32), Alias::new("source"))
                        .expr_as(
                            constant((2 * field_index + family) as i32),
                            Alias::new("priority"),
                        )
                        .expr_as(constant(family as i32), Alias::new("family"))
                        .expr_as(
                            physical_keys::path_expr(plan.input.dictionary_space(&plan.key), path)?,
                            Alias::new("path_id"),
                        )
                        .to_owned(),
                );
            }
        }
        let paths = paths.ok_or(ItemError::InvalidPage)?;
        let mut with = WithClause::new();
        with.cte(
            selection::cte(PATHS, paths.clone())
                .materialized(true)
                .to_owned(),
        );
        Ok(Some(Self {
            plan,
            sources,
            with,
            paths,
            unit_predicate: None,
        }))
    }

    fn item_matching(&self, unit: &str) -> ItemResult<Cond> {
        let plan = self.plan;
        Ok(Cond::all()
            .add(graph_queries::date_item_predicate(
                &plan.input,
                &ItemPredicate::Scope {
                    scope: plan.value.query.scope.clone(),
                },
                &plan.key,
                unit,
            )?)
            .add(graph_queries::date_item_predicate(
                &plan.input,
                &plan.value.query.predicate,
                &plan.key,
                unit,
            )?))
    }

    fn join_item(&self, query: &mut SelectStatement, alias: &str, column: &str, id: Expr) {
        query
            .cross_join(self.plan.input.table_as(QueryTable::Item, alias))
            .cond_where(self.plan.input.scope(&self.plan.key, alias))
            .and_where(col(alias, column).eq(id))
            .and_where(col(alias, "alive").eq(Expr::Constant(true.into())));
    }

    /// Walk the exact normalized source backwards. Every edge/target predicate
    /// is still proved, including incoming paths, terminal Edge owners and
    /// intermediate live Items. CROSS JOIN keeps the native Time seek first.
    fn reverse(
        &self,
        query: &mut SelectStatement,
        source: &DateSourceSelector,
    ) -> ItemResult<String> {
        let (steps, owner) = match source {
            DateSourceSelector::Unit => {
                self.join_item(
                    query,
                    "seek_unit",
                    "local_id",
                    col("seek_time", "owner_key"),
                );
                return Ok("seek_unit".into());
            }
            DateSourceSelector::Related { steps, owner } => (steps, owner),
            _ => return Err(ItemError::InvalidPage),
        };
        for (index, step) in steps.iter().enumerate().rev() {
            let edge = format!("seek_e{index}");
            let target = format!("seek_t{index}");
            let terminal = index + 1 == steps.len();
            let (from, to) = match step.direction {
                ItemRelationDirection::Outgoing => ("parent_key", "child_key"),
                ItemRelationDirection::Incoming => ("child_key", "parent_key"),
            };
            if terminal && *owner == DateSourceOwner::Target {
                self.join_item(query, &target, "local_id", col("seek_time", "owner_key"));
            }
            query
                .cross_join(self.plan.input.table_as(QueryTable::Edge, &edge))
                .cond_where(self.plan.input.scope(&self.plan.key, &edge))
                .and_where(col(&edge, "alive").eq(Expr::Constant(true.into())))
                .and_where(col(&edge, "relation_id").eq(physical_keys::name_expr(
                    self.plan.input.space(&self.plan.key),
                    &step.relation,
                )));
            if terminal && *owner == DateSourceOwner::Edge {
                query.and_where(col(&edge, "local_id").eq(col("seek_time", "owner_key")));
                self.join_item(query, &target, "local_id", col(&edge, to));
            } else {
                query.and_where(col(&edge, to).eq(col(&target, "local_id")));
            }
            query
                .cond_where(graph_queries::date_edge_predicate(
                    &self.plan.input,
                    &step.edge_predicate,
                    &self.plan.key,
                    &edge,
                )?)
                .cond_where(graph_queries::date_item_predicate(
                    &self.plan.input,
                    &step.target_predicate,
                    &self.plan.key,
                    &target,
                )?);
            let previous = if index == 0 {
                "seek_unit".into()
            } else {
                format!("seek_t{}", index - 1)
            };
            self.join_item(query, &previous, "local_id", col(&edge, from));
        }
        Ok("seek_unit".into())
    }

    fn raw_candidate(
        &self,
        source: &DateSourceSelector,
        range: bool,
        mut query: SelectStatement,
    ) -> ItemResult<SelectStatement> {
        let owner_kind = if matches!(
            source,
            DateSourceSelector::Related {
                owner: DateSourceOwner::Edge,
                ..
            }
        ) {
            OwnerKind::Edge
        } else {
            OwnerKind::Item
        };
        query
            .and_where(
                col("seek_time", "space_id").eq(self.plan.input.dictionary_space(&self.plan.key)),
            )
            .and_where(
                col("seek_time", "owner_kind").eq(Expr::Constant(owner_kind.as_i64().into())),
            )
            .and_where(col("seek_time", "path_id").eq(col("p", "path_id")));
        if range {
            query
                .and_where(col("seek_time", "time_key").gte(col("r", "lo")))
                .and_where(col("seek_time", "time_key").lt(col("r", "hi")));
        }
        // A higher-priority path on this SAME raw owner and exact selector is
        // a necessary exclusion. Other owners/selectors cannot justify pruning.
        // This is intentionally followed by the full unit proof below.
        let earlier = Query::select()
            .expr(constant(1))
            .from_as(Alias::new(PATHS), Alias::new("pp"))
            .cross_join(self.plan.input.table_as(QueryTable::Time, "seek_prior"))
            .and_where(col("pp", "source").eq(col("p", "source")))
            .and_where(col("pp", "priority").lt(col("p", "priority")))
            .cond_where(self.plan.input.scope(&self.plan.key, "seek_prior"))
            .and_where(col("seek_prior", "owner_kind").eq(col("seek_time", "owner_kind")))
            .and_where(col("seek_prior", "owner_key").eq(col("seek_time", "owner_key")))
            .and_where(col("seek_prior", "path_id").eq(col("pp", "path_id")))
            .to_owned();
        query.and_where(Expr::exists(earlier).not());
        self.reverse(&mut query, source)?;
        Ok(query)
    }

    fn candidate(
        &self,
        source: &DateSourceSelector,
        range: bool,
        order: Option<Order>,
    ) -> ItemResult<SelectStatement> {
        let query = Query::select()
            .expr(col("seek_time", "time_key"))
            .from(self.plan.input.table_as(QueryTable::Time, "seek_time"))
            .to_owned();
        let mut query = self.raw_candidate(source, range, query)?;
        let unit = "seek_unit";
        if let Some(predicate) = &self.unit_predicate {
            query.cond_where(predicate.clone());
        } else {
            let admitted = Query::select()
                .expr(constant(1))
                .from_as(Alias::new(UNITS), Alias::new("admitted"))
                .and_where(col("admitted", "unit_key").eq(col(unit, "local_id")))
                .and_where(col("admitted", "unit_id").eq(col(unit, "item_id")))
                .to_owned();
            query.and_where(Expr::exists(admitted));
        }
        let local_unit = Query::select()
            .expr_as(col(unit, "item_id"), Alias::new("unit_id"))
            .expr_as(col(unit, "local_id"), Alias::new("unit_key"))
            .to_owned();
        let (with, _) = self.plan.local_dates(local_unit)?;
        let mut proof = Query::select();
        proof
            .expr(constant(1))
            .from_as(Alias::new(SELECTED), Alias::new("d"))
            .and_where(col("d", "priority").eq(col("p", "priority")))
            .and_where(col("d", "time_key").eq(col("seek_time", "time_key")));
        if let Some(filter) = &self.plan.calendar_member_filter {
            proof.and_where(sql::filter_dates(
                &self.plan.calendar,
                filter,
                Query::select()
                    .expr(constant(1))
                    .from_as(Alias::new(SELECTED), Alias::new("d"))
                    .to_owned(),
            )?);
        }
        query.and_where(Expr::exists(proof.with_cte(with).to_owned()));
        if let Some(order) = order {
            query.order_by((Alias::new("seek_time"), Alias::new("time_key")), order);
        }
        Ok(query.limit(1).to_owned())
    }

    fn unknown(&self) -> ItemResult<SelectStatement> {
        let unit = Query::select()
            .expr_as(col("u", "unit_id"), Alias::new("unit_id"))
            .expr_as(col("u", "unit_key"), Alias::new("unit_key"))
            .to_owned();
        let (with, raw) = self.plan.local_dates(unit)?;
        let dates = Query::select()
            .expr(constant(1))
            .from(Alias::new(raw))
            .with_cte(with)
            .to_owned();
        let mut unknown = Query::select();
        if self.unit_predicate.is_some() {
            // Time cannot witness an undated Item. Stream the original admitted
            // units for this one EXISTS; the known-date probes never reference it.
            unknown
                .from_as(Alias::new("date_units"), Alias::new("u"))
                .with_cte(self.plan.admitted.clone());
        } else {
            unknown.from_as(Alias::new(UNITS), Alias::new("u"));
        }
        unknown
            .expr(constant(1))
            .and_where(Expr::exists(dates).not())
            .limit(1);
        // No known-date filter admits an unknown unit. All and Unknown do.
        if matches!(&self.plan.calendar_member_filter, Some(filter)
            if !matches!(filter, DateMemberFilter::All | DateMemberFilter::Group { key: DateGroupKey::Unknown }))
        {
            unknown.and_where(Expr::Constant(false.into()));
        }
        Ok(unknown)
    }
}

/// Budget failure chooses the established general strategy; it is not a query
/// validation failure. Group callers may then shrink their normal bucket batch.
fn bounded(select: SelectStatement) -> Option<SelectStatement> {
    [DbBackend::Sqlite, DbBackend::Postgres]
        .into_iter()
        .all(|backend| graph_queries::require_bindings(backend, &select).is_ok())
        .then_some(select)
}

/// A range-bounded candidate relation, not completed date membership. No
/// admitted-unit materialization or global ranking is needed: strict fields and
/// the complete local date proof still run before the consumer's page limit.
pub(super) fn member_candidates(
    plan: &selection::Selection,
    filter: &DateMemberFilter,
) -> ItemResult<Option<SelectStatement>> {
    if !matches!(plan.value.unit, DateUnitSelector::Identity)
        || plan.calendar_filter.is_some()
        || !plan.source_groups.is_empty()
        || !matches!(
            filter,
            DateMemberFilter::Group {
                key: DateGroupKey::Day { .. }
            } | DateMemberFilter::CalendarRange { .. }
        )
    {
        return Ok(None);
    }
    let Some(mut seek) = Seek::paths(plan)? else {
        return Ok(None);
    };
    let bounds = sql::calendar_bounds(&plan.calendar, filter)?;
    let mut ranges = None;
    for (family, lo, hi) in std::iter::once((1, bounds.start_day, bounds.end_day))
        .chain(bounds.instants.into_iter().map(|(lo, hi)| (0, lo, hi)))
    {
        union(
            &mut ranges,
            Query::select()
                .expr_as(constant(family), Alias::new("family"))
                .expr_as(Expr::val(lo), Alias::new("lo"))
                .expr_as(Expr::val(hi), Alias::new("hi"))
                .to_owned(),
        );
    }
    let mut candidates = None;
    for (index, source) in seek.sources.iter().enumerate() {
        let query = Query::select()
            .expr_as(col("seek_unit", "item_id"), Alias::new("unit_id"))
            .expr_as(col("seek_unit", "local_id"), Alias::new("unit_key"))
            .from_as(Alias::new(PATHS), Alias::new("p"))
            .cross_join(
                Alias::new("date_member_ranges")
                    .into_table_ref()
                    .alias(Alias::new("r")),
            )
            .cross_join(plan.input.table_as(QueryTable::Time, "seek_time"))
            .and_where(col("p", "source").eq(constant(index as i32)))
            .and_where(col("p", "family").eq(col("r", "family")))
            .to_owned();
        union(&mut candidates, seek.raw_candidate(source, true, query)?);
    }
    seek.with.cte(selection::cte(
        "date_member_ranges",
        ranges.ok_or(ItemError::InvalidPage)?,
    ));
    let mut units = Query::select();
    units
        .expr_as(col("candidate", "unit_id"), Alias::new("unit_id"))
        .expr_as(col("candidate", "unit_key"), Alias::new("unit_key"))
        .from_subquery(
            candidates.ok_or(ItemError::InvalidPage)?,
            Alias::new("candidate"),
        )
        .cross_join(plan.input.table_as(QueryTable::Item, "i"))
        .cond_where(plan.input.scope(&plan.key, "i"))
        .and_where(col("i", "local_id").eq(col("candidate", "unit_key")))
        .and_where(col("i", "item_id").eq(col("candidate", "unit_id")))
        .and_where(col("i", "alive").eq(Expr::Constant(true.into())))
        .cond_where(seek.item_matching("i")?)
        .distinct();
    Ok(bounded(units.with_cte(seek.with).to_owned()))
}

pub(super) fn extent(plan: &selection::Selection) -> ItemResult<Option<SelectStatement>> {
    // Only the unparented Year root reads extent; children use parent bounds.
    Seek::calendar_select(plan, true, extent_select)
}

fn extent_select(seek: &Seek<'_>) -> ItemResult<SelectStatement> {
    let mut endpoints = None;
    for (index, source) in seek.sources.iter().enumerate() {
        union(
            &mut endpoints,
            Query::select()
                .expr(col("p", "family"))
                .expr_as(
                    Expr::from(seek.candidate(source, false, Some(Order::Asc))?),
                    Alias::new("lo"),
                )
                .expr_as(
                    Expr::from(seek.candidate(source, false, Some(Order::Desc))?),
                    Alias::new("hi"),
                )
                .from_as(Alias::new(PATHS), Alias::new("p"))
                .and_where(col("p", "source").eq(constant(index as i32)))
                .to_owned(),
        );
    }
    // At most sixteen paths, each with two LIMIT 1 endpoints. There is no
    // ordering/ranking/materialization of the complete selected-date relation.
    let unknown = seek.unknown()?;
    let mut with = seek.with.clone();
    with.cte(
        selection::cte(
            "date_seek_extrema",
            endpoints.ok_or(ItemError::InvalidPage)?,
        )
        .materialized(true)
        .to_owned(),
    );
    let mut query = Query::select();
    query.from_as(Alias::new("date_seek_extrema"), Alias::new("e"));
    for (family, label) in [(0, "instant"), (1, "civil")] {
        let lo: Expr = Expr::case(col("e", "family").eq(constant(family)), col("e", "lo")).into();
        let hi: Expr = Expr::case(col("e", "family").eq(constant(family)), col("e", "hi")).into();
        query
            .expr_as(lo.min(), Alias::new(format!("lo_{label}")))
            .expr_as(hi.max(), Alias::new(format!("hi_{label}")));
    }
    query.expr_as(Expr::exists(unknown), Alias::new("has_unknown"));
    Ok(query.with_cte(with).to_owned())
}

pub(super) fn groups(
    plan: &selection::Selection,
    buckets: &[calendar::Bucket],
    direction: ItemSortDirection,
    limit: usize,
) -> ItemResult<Option<SelectStatement>> {
    let year_root = matches!(
        buckets.first().map(|bucket| bucket.key),
        Some(DateGroupKey::Year { .. })
    );
    Seek::calendar_select(plan, year_root, |seek| {
        group_select(seek, buckets, direction, limit)
    })
}

fn group_select(
    seek: &Seek<'_>,
    buckets: &[calendar::Bucket],
    direction: ItemSortDirection,
    limit: usize,
) -> ItemResult<SelectStatement> {
    let mut condition = Cond::any();
    for (index, source) in seek.sources.iter().enumerate() {
        condition = condition.add(
            Cond::all()
                .add(col("p", "source").eq(constant(index as i32)))
                .add(Expr::exists(seek.candidate(source, true, None)?)),
        );
    }
    let dates = Query::select()
        .expr(constant(1))
        .from_as(Alias::new(PATHS), Alias::new("p"))
        .and_where(col("p", "family").eq(col("r", "family")))
        .cond_where(condition)
        .to_owned();
    let mut with = seek.with.clone();
    with.cte(selection::cte("date_ranges", sql::ranges(buckets)?));
    Ok(Query::select()
        .column((Alias::new("r"), Alias::new("bucket_day")))
        .from_as(Alias::new("date_ranges"), Alias::new("r"))
        .and_where(Expr::exists(dates))
        .group_by_col((Alias::new("r"), Alias::new("bucket_day")))
        .order_by(
            (Alias::new("r"), Alias::new("bucket_day")),
            if direction == ItemSortDirection::Asc {
                Order::Asc
            } else {
                Order::Desc
            },
        )
        .limit(limit as u64 + 1)
        .with_cte(with)
        .to_owned())
}
