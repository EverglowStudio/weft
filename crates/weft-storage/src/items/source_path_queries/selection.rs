//! Bind existing Item selection/date builders to the actual Source witness.
use super::*;

use query_dsl::common_prefix as common;

pub(super) fn plan(
    input: &QuerySource,
    key: &ItemSpaceKey,
    request: &ItemSourceChildrenRequest,
) -> ItemResult<plan::Plan> {
    let mut scope = request.scope.clone();
    let mut masked_steps = Vec::new();
    if let ItemSelection::Dated { selection, .. } = &mut scope.selection {
        for field in selection.all_fields_mut() {
            if let DateSourceSelector::Related { steps, .. } = &mut field.source
                && common(&request.source_steps, steps) < request.source_steps.len()
            {
                // An ancestor or sibling is not a date owned by this Source.
                // Preserve the selector/index admission, but give it no facts.
                // The existing date fallback/Unknown machinery then applies.
                masked_steps.push(steps.clone());
                let last = steps.last_mut().ok_or(ItemError::InvalidPage)?;
                last.target_predicate = ItemPredicate::Ids { ids: vec![] };
            }
        }
    }
    let selector = ItemGroupSelector::Target {
        steps: request.source_steps.clone(),
    };
    // Keep the canonical normalization, admission and cursor binding. Execution
    // qualifies a known unit below, not the plan's global selection_units CTE.
    // In particular, shared-path Missing is checked on this Source witness.
    let mut plan = plan::Plan::for_groups(input, key, &scope, &selector)?;
    // Replacing a predicate with false must retain its index admission without
    // increasing the public predicate depth/node budget with a synthetic AND.
    for steps in masked_steps {
        plan.add_steps(&steps)?;
    }
    Ok(plan)
}

impl witnesses::Witnesses<'_> {
    fn origins(
        &self,
        steps: &[DateRelationStep],
        target: &str,
        origin: &str,
        prefix: &str,
    ) -> ItemResult<SelectStatement> {
        let mut q = Query::select();
        q.expr(Expr::val(1_i32));
        self.graph().reverse(
            &mut q,
            steps,
            prefix,
            origin,
            query_dsl::ReverseFrom::Outer(target),
        )?;
        Ok(q)
    }

    fn unit_condition(&self) -> ItemResult<Cond> {
        let plan = self.plan;
        let (input, key) = (&plan.input, &plan.key);
        let graph = self.graph();
        let unit = "path_unit";
        let origin = "source_unit_origin";
        let (query, projection) = match &plan.scope.selection {
            ItemSelection::Query { query } => (query, &DateUnitSelector::Identity),
            ItemSelection::Dated { .. } => plan
                .date
                .as_ref()
                .ok_or(ItemError::InvalidPage)?
                .candidate_selection(),
        };
        let condition = match projection {
            DateUnitSelector::Identity => graph.matches(unit, query)?,
            DateUnitSelector::RelationPath { steps } => {
                let mut q = self.origins(steps, unit, origin, "source_unit")?;
                q.cond_where(graph.matches(origin, query)?);
                Cond::all().add(Expr::exists(q))
            }
            DateUnitSelector::Ref {
                path,
                target_predicate,
            } => {
                let reference = "source_unit_ref";
                let mut q = Query::select();
                q.expr(Expr::val(1_i32))
                    .from(input.table_as(QueryTable::Reference, reference))
                    .cond_where(input.scope(key, reference))
                    .and_where(col(reference, "owner_kind").eq(Expr::Constant(
                        physical_keys::OwnerKind::Item.as_i64().into(),
                    )))
                    .and_where(
                        col(reference, "property_id")
                            .eq(physical_keys::name_expr(input.space(key), &path[0])),
                    )
                    .and_where(col(reference, "target_id").eq(col(unit, "item_id")));
                graph.item(&mut q, origin, "local_id", col(reference, "owner_key"));
                q.cond_where(graph.matches(origin, query)?);
                Cond::all()
                    .add(Expr::exists(q))
                    .add(graph.predicate(unit, target_predicate)?)
            }
        };
        Ok(condition.add(graph.predicate(unit, &plan.scope.unit_predicate)?))
    }

    pub(super) fn qualifies(&self, source: &str) -> ItemResult<Expr> {
        let plan = self.plan;
        let steps = &self.request.source_steps;
        let mut q = self.origins(steps, source, "path_unit", "source_path")?;
        q.cond_where(self.unit_condition()?);
        constrain(&plan.input, &plan.key, &mut q, &plan.scope.groups, steps)?;
        if let Some(date) = &plan.date {
            let selected = date_queries::GroupCorrelation {
                selector: ItemGroupSelector::Target {
                    steps: steps.clone(),
                },
                value: date_queries::GroupValue::Target {
                    id: col(source, "item_id"),
                },
            };
            q.and_where(Expr::exists(
                date.correlated(col("path_unit", "item_id"), &selected)?,
            ));
        }
        Ok(Expr::exists(q))
    }
}

/// Attach every shared traversal prefix to the actual Source path. Positive
/// suffix witnesses also own all group prefixes; Missing is absence among
/// those same selected witnesses, never absence across sibling Sources.
pub(super) fn constrain(
    input: &QuerySource,
    key: &ItemSpaceKey,
    query: &mut SelectStatement,
    groups: &[ItemGroupConstraint],
    steps: &[DateRelationStep],
) -> ItemResult<()> {
    let graph = Graph::new(input, key, false);
    let path = query_dsl::BoundPath::new("path_unit", "source_path", steps.len());
    let admitted =
        selection_queries::groups::group_conditions(input, groups, |index, (group_steps, _)| {
            let common = common(steps, group_steps);
            let start = format!("sp_group_start_{index}");
            let tail = format!("sp_group_tail_{index}");
            let (mut q, bound) = path.branch(graph, common, group_steps, &start, &tail)?;
            bound.qualify(graph, &mut q, &group_steps[..common])?;
            Ok((q, bound, (common > 0).then_some(graph)))
        })?;
    query.cond_where(admitted);
    Ok(())
}
