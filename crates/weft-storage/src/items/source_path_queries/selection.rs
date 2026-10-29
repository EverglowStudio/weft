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
            if let DateSourceSelector::Related { steps, .. } = &mut field.source {
                if common(&request.source_steps, steps) < request.source_steps.len() {
                    // An ancestor or sibling is not a date owned by this Source.
                    // Preserve the selector/index admission, but give it no facts.
                    // The existing date fallback/Unknown machinery then applies.
                    masked_steps.push(steps.clone());
                    let last = steps.last_mut().ok_or(ItemError::InvalidPage)?;
                    last.target_predicate = ItemPredicate::Ids { ids: vec![] };
                }
            }
        }
    }
    let selector = ItemGroupSelector::Target {
        steps: request.source_steps.clone(),
    };
    // First normalize the complete public scope. Unit-level Missing must
    // not eliminate a candidate because a sibling Source has a known value.
    let mut plan = plan::Plan::for_groups(input, key, &scope, &selector)?;
    let groups = plan.scope.groups.clone();
    let mut independent = plan.scope.clone();
    independent.groups.retain(|group| {
        traversal(&group.selector)
            .is_none_or(|(steps, _)| common(&request.source_steps, steps) == 0)
    });
    if independent.groups.len() != groups.len() {
        plan = plan::Plan::for_groups(input, key, &independent, &selector)?;
        for group in &groups {
            if traversal(&group.selector)
                .is_some_and(|(steps, _)| common(&request.source_steps, steps) > 0)
            {
                plan.add_selector(&group.selector)?;
            }
        }
        // Binding and source witness constraints retain the normalized full scope.
        plan.scope.groups = groups;
    }
    // Replacing a predicate with false must retain its index admission without
    // increasing the public predicate depth/node budget with a synthetic AND.
    for steps in masked_steps {
        plan.add_steps(&steps)?;
    }
    Ok(plan)
}

fn traversal(selector: &ItemGroupSelector) -> Option<(&[DateRelationStep], DateSourceOwner)> {
    match selector {
        ItemGroupSelector::Target { steps } => Some((steps, DateSourceOwner::Target)),
        ItemGroupSelector::Property {
            source: DateSourceSelector::Related { steps, owner },
            ..
        } => Some((steps, *owner)),
        _ => None, // Item-only request validation has rejected assertion owners.
    }
}

struct GroupWitness {
    query: SelectStatement,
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
        query
            .expr(Expr::val(1_i32))
            .from(input.table_as(QueryTable::Item, &start))
            .and_where(col(&start, "app_id").eq(&key.app_id))
            .and_where(col(&start, "workspace_id").eq(&key.workspace_id))
            .and_where(col(&start, "alive").eq(true))
            .and_where(
                col(&start, "item_id").eq(col(&format!("source_path_t{}", count - 1), "item_id")),
            );
        plan::follow(input, &mut query, key, &start, &steps[count..], &prefix)?;
        let mut result = Self {
            query,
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
        let index = steps.len() - 1;
        let (kind, alias, id) = match owner {
            DateSourceOwner::Target => ("item", &self.targets[index], "item_id"),
            DateSourceOwner::Edge => ("edge", &self.edges[index], "edge_id"),
        };
        match (&group.selector, &group.key) {
            (ItemGroupSelector::Target { .. }, ItemGroupKey::Target { id }) => {
                Ok(col(alias, "item_id").eq(id))
            }
            (ItemGroupSelector::Target { .. }, ItemGroupKey::Missing) => Ok(Expr::val(false)),
            (ItemGroupSelector::Property { path, .. }, value) => {
                let mut property = Query::select();
                property
                    .expr(Expr::val(1_i32))
                    .from(input.table_as(QueryTable::Property, "sp_group_value"))
                    .and_where(col("sp_group_value", "app_id").eq(&key.app_id))
                    .and_where(col("sp_group_value", "workspace_id").eq(&key.workspace_id))
                    .and_where(col("sp_group_value", "owner_kind").eq(kind))
                    .and_where(col("sp_group_value", "owner_id").eq(col(alias, id)))
                    .and_where(col("sp_group_value", "path_key").eq(graph_index::path_key(path)?))
                    .and_where(
                        col("sp_group_value", "path")
                            .eq(serde_json::to_string(path).map_err(|_| ItemError::InvalidPage)?),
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
        if common(steps, group_steps) == 0 {
            continue;
        }
        let missing = matches!(group.key, ItemGroupKey::Missing);
        let mut witness = GroupWitness::new(input, key, steps, group_steps, index)?;
        for selected in groups {
            let Some((selected_steps, _)) = traversal(&selected.selector) else {
                continue;
            };
            if common(group_steps, selected_steps) != selected_steps.len()
                || (missing && matches!(selected.key, ItemGroupKey::Missing))
            {
                continue;
            }
            witness.predicates(input, key, selected_steps)?;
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
