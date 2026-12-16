//! A pin can propose narrower day candidates. Membership still runs in SQL.
use super::*;

impl PinnedDays {
    pub(in crate::items) const LIMIT: usize = 2048;
    const MAX_RELATED_WITNESSES: u64 = 8192;

    pub(in crate::items) async fn collect(
        read: Snapshot<'_>,
        mut date: DateUnitPlan,
        units: SelectStatement,
    ) -> ItemResult<Self> {
        if let Some(probe) = date
            .plan
            .source_overflow(&units, Self::MAX_RELATED_WITNESSES)?
            && (graph_queries::require_bindings(read.input.backend(), &probe).is_err()
                || !read.all(&probe).await?.is_empty())
        {
            return Ok(Self::Skipped);
        }
        // The calendar producer already constrains these units to the group.
        // Priority, reduction and strict constraints are independent per unit.
        date.plan.use_units(units, None)?;
        let select = date.plan.finish(
            Query::select()
                .columns(["family", "time_key", "unit_key"])
                .from("date_selected")
                .limit(Self::LIMIT as u64 + 1)
                .take(),
        );
        if graph_queries::require_bindings(read.input.backend(), &select).is_err() {
            return Ok(Self::Skipped);
        }
        let rows = read.all(&select).await?;
        // AnyInRange can contribute several facts even for just one unit.
        if rows.len() > Self::LIMIT {
            return Ok(Self::Skipped);
        }
        let mut dates = Vec::with_capacity(rows.len());
        for row in rows {
            let (Ok(family @ (0 | 1)), Ok(time), Ok(unit)) = (
                row.try_get("", "family"),
                row.try_get("", "time_key"),
                row.try_get("", "unit_key"),
            ) else {
                // An undecodable fact cannot justify excluding a unit.
                return Ok(Self::Skipped);
            };
            dates.push(UnitDate { family, time, unit });
        }
        dates.sort_unstable_by_key(|date| (date.family, date.time));
        Ok(Self::Complete(dates.into_boxed_slice()))
    }

    pub(in crate::items) fn candidates(
        &self,
        read: Snapshot<'_>,
        zone: &DateTimeZone,
        day: DateGroupKey,
    ) -> ItemResult<Option<SelectStatement>> {
        let Self::Complete(dates) = self else {
            return Ok(None);
        };
        let range = calendar::Calendar::new(zone)?.bucket_range(day)?;
        let mut keys = Vec::new();
        for (family, lo, hi) in range.intervals() {
            let bound = |t| dates.partition_point(|d| (d.family, d.time) < (family, t));
            keys.extend(dates[bound(lo)..bound(hi)].iter().map(|d| d.unit));
        }
        keys.sort_unstable();
        keys.dedup();
        if keys.len() > graph_queries::MAX_BINDINGS {
            return Ok(None);
        }
        let mut source = Graph::new(read.input, read.key, true).rows(QueryTable::Item, "i");
        source
            .expr_as(col("i", "item_id"), "unit_id")
            .expr_as(col("i", "local_id"), "unit_key")
            .and_where(col("i", "local_id").is_in(keys));
        Ok(Some(source))
    }
}

impl DateUnitPlan {
    pub(in crate::items) fn members_on_candidates(
        &self,
        mut source: SelectStatement,
    ) -> ItemResult<SelectStatement> {
        let plan = &self.plan;
        source.cond_where(query_dsl::item_matches(
            &plan.input,
            &plan.key,
            &plan.value.query,
            "i",
        )?);
        let mut members = sql::member_ids(plan, &DateMemberFilter::All)?;
        let proof = plan
            .member_membership(&self.filter)?
            .ok_or(ItemError::Schema)?;
        Ok(members
            .and_where(proof)
            .with_cte(plan.admitted_units(Some(source))?)
            .take())
    }
}
