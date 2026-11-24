//! Bind existing Item selection/date builders to the actual Source witness.
use super::*;

fn common(a: &[DateRelationStep], b: &[DateRelationStep]) -> usize {
    a.iter()
        .zip(b)
        .take_while(|(a, b)| a.relation == b.relation && a.direction == b.direction)
        .count()
}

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

fn traversal(selector: &ItemGroupSelector) -> Option<(&[DateRelationStep], DateSourceOwner)> {
    match selector {
        ItemGroupSelector::Property {
            source: DateSourceSelector::Unit,
            ..
        } => Some((&[], DateSourceOwner::Target)),
        ItemGroupSelector::Target { steps } => Some((steps, DateSourceOwner::Target)),
        ItemGroupSelector::Property {
            source: DateSourceSelector::Related { steps, owner },
            ..
        } => Some((steps, *owner)),
        _ => None, // Item-only request validation has rejected assertion owners.
    }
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
    let mut next = target.to_owned();
    for (index, step) in steps.iter().enumerate().rev() {
        let edge = format!("{prefix}_e{index}");
        let previous = if index == 0 {
            origin.to_owned()
        } else {
            format!("{prefix}_t{}", index - 1)
        };
        let (from, to) = match step.direction {
            ItemRelationDirection::Outgoing => ("parent_key", "child_key"),
            ItemRelationDirection::Incoming => ("child_key", "parent_key"),
        };
        let condition = Cond::all()
            .add(input.scope(key, &edge))
            .add(col(&edge, to).eq(col(&next, "local_id")))
            .add(
                col(&edge, "relation_id")
                    .eq(physical_keys::name_expr(input.space(key), &step.relation)),
            )
            .add(col(&edge, "alive").eq(true));
        if index == steps.len() - 1 {
            query
                .from(input.table_as(QueryTable::Edge, &edge))
                .cond_where(condition);
        } else {
            plan::join(
                &mut query,
                input.table_as(QueryTable::Edge, &edge),
                condition,
                ordered,
            );
        }
        plan::join_item_ordered(
            input,
            &mut query,
            key,
            &previous,
            "local_id",
            col(&edge, from),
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
                &next,
            )?);
        next = previous;
    }
    Ok(query)
}

fn query_condition(
    input: &QuerySource,
    key: &ItemSpaceKey,
    query: &ItemQuery,
    unit: &str,
) -> ItemResult<Cond> {
    Ok(Cond::all()
        .add(graph_queries::date_item_predicate(
            input,
            &ItemPredicate::Scope {
                scope: query.scope.clone(),
            },
            key,
            unit,
        )?)
        .add(graph_queries::date_item_predicate(
            input,
            &query.predicate,
            key,
            unit,
        )?))
}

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

struct GroupWitness {
    query: SelectStatement,
    start: String,
    targets: Vec<String>,
    edges: Vec<String>,
}

impl GroupWitness {
    fn new(
        input: &QuerySource,
        key: &ItemSpaceKey,
        source_steps: &[DateRelationStep],
        steps: &[DateRelationStep],
        index: usize,
    ) -> ItemResult<Self> {
        let count = common(source_steps, steps);
        let start = format!("sp_group_start_{index}");
        let prefix = format!("sp_group_tail_{index}");
        let mut query = Query::select();
        let id = if count == 0 {
            col("path_unit", "item_id")
        } else {
            col(&format!("source_path_t{}", count - 1), "item_id")
        };
        query
            .expr(Expr::val(1_i32))
            .from(input.table_as(QueryTable::Item, &start))
            .cond_where(input.scope(key, &start))
            .and_where(col(&start, "alive").eq(true))
            .and_where(col(&start, "item_id").eq(id));
        plan::follow(input, &mut query, key, &start, &steps[count..], &prefix)?;
        let mut result = Self {
            query,
            start,
            targets: (0..steps.len())
                .map(|n| {
                    if n < count {
                        format!("source_path_t{n}")
                    } else {
                        format!("{prefix}_t{}", n - count)
                    }
                })
                .collect(),
            edges: (0..steps.len())
                .map(|n| {
                    if n < count {
                        format!("source_path_e{n}")
                    } else {
                        format!("{prefix}_e{}", n - count)
                    }
                })
                .collect(),
        };
        result.predicates(input, key, &steps[..count])?;
        Ok(result)
    }

    fn predicates(
        &mut self,
        input: &QuerySource,
        key: &ItemSpaceKey,
        steps: &[DateRelationStep],
    ) -> ItemResult<()> {
        for (index, step) in steps.iter().enumerate() {
            self.query
                .cond_where(graph_queries::date_edge_predicate(
                    input,
                    &step.edge_predicate,
                    key,
                    &self.edges[index],
                )?)
                .cond_where(graph_queries::date_item_predicate(
                    input,
                    &step.target_predicate,
                    key,
                    &self.targets[index],
                )?);
        }
        Ok(())
    }

    fn condition(
        &self,
        input: &QuerySource,
        key: &ItemSpaceKey,
        group: &ItemGroupConstraint,
    ) -> ItemResult<Expr> {
        let (steps, owner) = traversal(&group.selector).ok_or(ItemError::InvalidPage)?;
        let (alias, owner_ref) = match (steps.len().checked_sub(1), owner) {
            (None, DateSourceOwner::Target) => (&self.start, OwnerRef::item(&self.start)),
            (Some(index), DateSourceOwner::Target) => {
                (&self.targets[index], OwnerRef::item(&self.targets[index]))
            }
            (Some(index), DateSourceOwner::Edge) => {
                (&self.edges[index], OwnerRef::edge(&self.edges[index]))
            }
            _ => return Err(ItemError::InvalidPage),
        };
        match (&group.selector, &group.key) {
            (ItemGroupSelector::Target { .. }, ItemGroupKey::Target { id }) => {
                Ok(col(alias, "item_id").eq(physical_keys::uuid_bytes(id)?))
            }
            (ItemGroupSelector::Target { .. }, ItemGroupKey::Missing) => Ok(Expr::val(false)),
            (ItemGroupSelector::Property { path, .. }, value) => {
                let mut property = Query::select();
                property
                    .expr(Expr::val(1_i32))
                    .from(input.table_as(QueryTable::Property, "sp_group_value"))
                    .cond_where(input.owner_match("sp_group_value", &owner_ref))
                    .and_where(
                        col("sp_group_value", "path_id")
                            .eq(physical_keys::path_expr(input.space(key), path)?),
                    );
                match value {
                    ItemGroupKey::Scalar { value } => {
                        let (kind, data) = graph_index::scalar_key(value)?;
                        property
                            .and_where(col("sp_group_value", "value_kind").eq(kind))
                            .and_where(
                                col("sp_group_value", "value_hash")
                                    .eq(graph_index::value_hash(&data)),
                            )
                            .and_where(col("sp_group_value", "value_data").eq(data.into_bytes()));
                        Ok(Expr::exists(property))
                    }
                    ItemGroupKey::Missing => Ok(Expr::exists(property).not()),
                    _ => Err(ItemError::InvalidPage),
                }
            }
            _ => Err(ItemError::InvalidPage),
        }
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
    for (index, group) in groups.iter().enumerate() {
        let Some((group_steps, _)) = traversal(&group.selector) else {
            continue;
        };
        let missing = matches!(group.key, ItemGroupKey::Missing);
        let shared = common(steps, group_steps) > 0;
        let mut witness = GroupWitness::new(input, key, steps, group_steps, index)?;
        for selected in groups {
            let Some((selected_steps, _)) = traversal(&selected.selector) else {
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
                witness.predicates(input, key, selected_steps)?;
            }
            let condition = witness.condition(input, key, selected)?;
            witness.query.and_where(condition);
        }
        if missing {
            let known = witness.condition(input, key, group)?.not();
            witness.query.and_where(known);
        }
        let exists = Expr::exists(witness.query);
        query.and_where(if missing { exists.not() } else { exists });
    }
    Ok(())
}
