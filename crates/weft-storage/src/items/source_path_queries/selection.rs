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
        for field in selection
            .fields
            .iter_mut()
            .chain(selection.constraints.iter_mut().map(|c| &mut c.field))
        {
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

/// Reverse the original path, keeping predicates on their original target and
/// edge. The final target is an already-live outer Item, never a unit scan.
fn origins(
    input: &QuerySource,
    key: &ItemSpaceKey,
    steps: &[DateRelationStep],
    target: &str,
    origin: &str,
    prefix: &str,
    ordered: bool,
) -> ItemResult<SelectStatement> {
    let mut query = Query::select();
    query.expr(Expr::val(1_i32));
    query_dsl::Graph::new(input, key, ordered).reverse(
        &mut query,
        steps,
        prefix,
        origin,
        query_dsl::ReverseFrom::Outer(target),
    )?;
    Ok(query)
}

use query_dsl::item_matches as query_condition;

fn unit_condition(
    input: &QuerySource,
    key: &ItemSpaceKey,
    plan: &plan::Plan,
    ordered: bool,
) -> ItemResult<Cond> {
    let (query, projection) = match &plan.scope.selection {
        ItemSelection::Query { query } => (query, &DateUnitSelector::Identity),
        ItemSelection::Dated { .. } => plan
            .date
            .as_ref()
            .ok_or(ItemError::InvalidPage)?
            .candidate_selection(),
    };
    let selected = match projection {
        DateUnitSelector::Identity => query_condition(input, key, query, "path_unit")?,
        DateUnitSelector::RelationPath { steps } => {
            let mut origin = origins(
                input,
                key,
                steps,
                "path_unit",
                "source_unit_origin",
                "source_unit",
                ordered,
            )?;
            origin.cond_where(query_condition(input, key, query, "source_unit_origin")?);
            Cond::all().add(Expr::exists(origin))
        }
        DateUnitSelector::Ref {
            path,
            target_predicate,
        } => {
            let mut origin = Query::select();
            origin
                .expr(Expr::val(1_i32))
                .from(input.table_as(QueryTable::Reference, "source_unit_ref"))
                .cond_where(input.scope(key, "source_unit_ref"))
                .and_where(col("source_unit_ref", "owner_kind").eq(Expr::Constant(
                    physical_keys::OwnerKind::Item.as_i64().into(),
                )))
                .and_where(
                    col("source_unit_ref", "property_id")
                        .eq(physical_keys::name_expr(input.space(key), &path[0])),
                )
                .and_where(col("source_unit_ref", "target_id").eq(col("path_unit", "item_id")));
            plan::join(
                &mut origin,
                input.table_as(QueryTable::Item, "source_unit_origin"),
                input
                    .scope(key, "source_unit_origin")
                    .add(
                        col("source_unit_origin", "local_id")
                            .eq(col("source_unit_ref", "owner_key")),
                    )
                    .add(col("source_unit_origin", "alive").eq(true)),
                ordered,
            );
            origin.cond_where(query_condition(input, key, query, "source_unit_origin")?);
            Cond::all()
                .add(Expr::exists(origin))
                .add(graph_queries::date_item_predicate(
                    input,
                    target_predicate,
                    key,
                    "path_unit",
                )?)
        }
    };
    Ok(selected.add(graph_queries::date_item_predicate(
        input,
        &plan.scope.unit_predicate,
        key,
        "path_unit",
    )?))
}

pub(super) fn qualifies(
    input: &QuerySource,
    key: &ItemSpaceKey,
    plan: &plan::Plan,
    request: &ItemSourceChildrenRequest,
    source: &str,
    ordered: bool,
) -> ItemResult<SelectStatement> {
    let mut query = origins(
        input,
        key,
        &request.source_steps,
        source,
        "path_unit",
        "source_path",
        ordered,
    )?;
    query.cond_where(unit_condition(input, key, plan, ordered)?);
    constrain(
        input,
        key,
        &mut query,
        &plan.scope.groups,
        &request.source_steps,
    )?;
    if let Some(date) = &plan.date {
        query.and_where(Expr::exists(date.correlated(
            col("path_unit", "item_id"),
            &date_queries::GroupCorrelation {
                selector: ItemGroupSelector::Target {
                    steps: request.source_steps.clone(),
                },
                value: date_queries::GroupValue::Target {
                    id: col(source, "item_id"),
                },
            },
        )?));
    }
    Ok(query)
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
    let graph = query_dsl::Graph::new(input, key, false);
    let path = query_dsl::BoundPath::new("path_unit", "source_path", steps.len());
    for (index, group) in groups.iter().enumerate() {
        let Some((group_steps, group_owner)) = group.selector.traversal() else {
            continue;
        };
        let missing = matches!(group.key, ItemGroupKey::Missing);
        let count = common(steps, group_steps);
        let shared = count > 0;
        let (mut q, bound) = path.branch(
            graph,
            count,
            group_steps,
            &format!("sp_group_start_{index}"),
            &format!("sp_group_tail_{index}"),
        )?;
        bound.qualify(graph, &mut q, &group_steps[..count])?;
        for selected in groups {
            let Some((selected_steps, owner)) = selected.selector.traversal() else {
                continue;
            };
            let prefix = if shared {
                common(group_steps, selected_steps) == selected_steps.len()
            } else {
                // Independent groups keep the canonical full-selector prefix
                // semantics. Different predicates may select different paths.
                group_steps.starts_with(selected_steps)
            };
            if group_steps.is_empty() != selected_steps.is_empty()
                || !prefix
                || (missing && matches!(selected.key, ItemGroupKey::Missing))
            {
                continue;
            }
            if shared {
                bound.qualify(graph, &mut q, selected_steps)?;
            }
            q.and_where(
                bound
                    .owner(selected_steps.len(), owner)?
                    .group(input, selected)?,
            );
        }
        if missing {
            q.and_where(
                bound
                    .owner(group_steps.len(), group_owner)?
                    .group(input, group)?
                    .not(),
            );
        }
        let exists = Expr::exists(q);
        query.and_where(if missing { exists.not() } else { exists });
    }
    Ok(())
}
