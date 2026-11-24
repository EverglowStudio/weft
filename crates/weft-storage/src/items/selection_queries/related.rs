//! One bounded batch with a SQL first witness for every requested unit.
use super::*;
use std::collections::BTreeMap;

#[cfg(test)]
mod tests;

impl ItemFirstRelatedRequest {
    pub fn validate(&self) -> ItemResult<()> {
        if self.unit_ids.len() > MAX_ITEM_PAGE as usize {
            return Err(ItemError::InvalidPage);
        }
        self.expected.validate()?;
        let mut budget = validate::Budget::default();
        budget.steps(&self.steps)?;
        for id in &self.unit_ids {
            crdt::node_id(id).map_err(|_| ItemError::InvalidPage)?;
        }
        transport::bounded_json(self, MAX_ITEM_COMMAND_BYTES)?;
        Ok(())
    }
}

fn select(
    input: &QuerySource,
    key: &ItemSpaceKey,
    plan: &plan::Plan,
    steps: &[DateRelationStep],
) -> ItemResult<SelectStatement> {
    if input.uses_history() {
        let select = retained_select(input, key, plan, steps)?;
        if [DbBackend::Sqlite, DbBackend::Postgres]
            .into_iter()
            .all(|backend| graph_queries::require_bindings(backend, &select).is_ok())
        {
            return Ok(select);
        }
        // A wider retained request may still fit the single correlated witness.
    }
    let mut first = Query::select();
    first
        .from(input.table_as(QueryTable::Item, "related_start"))
        .cond_where(input.scope(key, "related_start"))
        .and_where(col("related_start", "item_id").eq(col("u", "unit_id")))
        .and_where(col("related_start", "alive").eq(true));
    // Pick the first witness among this unit's neighbors. Without ordered
    // joins SQLite can walk every target UUID in sort order for each unit,
    // even when a unit has no qualifying edge.
    let (target, edge) = plan::follow_ordered(
        input,
        &mut first,
        key,
        "related_start",
        steps,
        "related",
        true,
    )?;
    first
        .expr(col(&edge, "edge_id"))
        .order_by((Alias::new(&target), Alias::new("item_id")), Order::Asc)
        .order_by((Alias::new(&edge), Alias::new("edge_id")), Order::Asc)
        .limit(1);
    let mut query = plan::units();
    query
        .join(
            JoinType::LeftJoin,
            input.table_as(QueryTable::Edge, "chosen"),
            Cond::all()
                .add(input.scope(key, "chosen"))
                .add(col("chosen", "edge_id").eq(Expr::from(first))),
        )
        .expr_as(col("chosen", "edge_id"), Alias::new("related_edge_id"));
    let endpoint = match steps.last().ok_or(ItemError::InvalidPage)?.direction {
        ItemRelationDirection::Outgoing => "child_key",
        ItemRelationDirection::Incoming => "parent_key",
    };
    query.join(
        JoinType::LeftJoin,
        input.table_as(QueryTable::Item, "target"),
        Cond::all()
            .add(input.scope(key, "target"))
            .add(col("target", "local_id").eq(col("chosen", endpoint)))
            .add(col("target", "alive").eq(true)),
    );
    plan::summaries(&mut query, "target");
    Ok(plan.finish(query))
}

/// A LEFT JOIN to a retained Edge UNION can materialize the entire relation.
/// Put the reachable endpoints inside both native arms before joining targets.
/// Each step keeps only the unit/target pairs needed to drive the next one.
fn retained_select(
    input: &QuerySource,
    key: &ItemSpaceKey,
    plan: &plan::Plan,
    steps: &[DateRelationStep],
) -> ItemResult<SelectStatement> {
    let mut with = plan.with.clone();
    let mut previous = "selection_units".to_owned();
    let mut previous_key = "unit_key";
    for (index, step) in steps.iter().enumerate() {
        let (from, to) = match step.direction {
            ItemRelationDirection::Outgoing => ("parent_key", "child_key"),
            ItemRelationDirection::Incoming => ("child_key", "parent_key"),
        };
        let reachable = Query::select()
            .column(Alias::new(previous_key))
            .from(Alias::new(&previous))
            .to_owned();
        let edge = format!("related_e{index}");
        let mut edges = Query::select();
        edges
            .expr_as(col(&edge, from), Alias::new("from_key"))
            .expr_as(col(&edge, to), Alias::new("to_key"))
            .expr_as(col(&edge, "edge_id"), Alias::new("edge_id"))
            .expr_as(col(&edge, "space_id"), Alias::new("space_id"))
            .expr_as(col(&edge, "local_id"), Alias::new("local_id"))
            .and_where(col(&edge, "space_id").eq(input.dictionary_space(key)))
            .and_where(col(&edge, from).in_subquery(reachable))
            .and_where(col(&edge, "relation_id").eq(physical_keys::name_expr(
                input.dictionary_space(key),
                &step.relation,
            )))
            .and_where(col(&edge, "alive").eq(Expr::Constant(true.into())));
        let edges = input.indexed_select(QueryTable::Edge, &edge, edges);
        let mut next = Query::select();
        next.expr_as(col("prev", "unit_id"), Alias::new("unit_id"))
            .expr_as(col(&edge, "to_key"), Alias::new("target_key"))
            .from_subquery(edges, Alias::new(&edge))
            .join_as(
                JoinType::InnerJoin,
                Alias::new(&previous),
                Alias::new("prev"),
                col("prev", previous_key).eq(col(&edge, "from_key")),
            )
            // Keep the complete residual outside the union, with its original
            // public and private Edge keys. It need not consume binds per arm.
            .cond_where(graph_queries::date_edge_predicate(
                input,
                &step.edge_predicate,
                key,
                &edge,
            )?);
        let target = format!("related_t{index}");
        plan::join_item_ordered(
            input,
            &mut next,
            key,
            &target,
            "local_id",
            col(&edge, "to_key"),
            true,
        );
        next.cond_where(graph_queries::date_item_predicate(
            input,
            &step.target_predicate,
            key,
            &target,
        )?);
        if index + 1 == steps.len() {
            // Preserve the terminal edge UUID for the second ordering key.
            next.expr_as(col(&edge, "edge_id"), Alias::new("edge_id"))
                .expr_as(col(&target, "item_id"), Alias::new("target_id"));
        }
        next.distinct();
        previous = format!("related_step_{index}");
        with.cte(plan::cte(&previous, next).materialized(true).to_owned());
        previous_key = "target_key";
    }
    let first = Query::select()
        .column((Alias::new("w"), Alias::new("edge_id")))
        .from_as(Alias::new(&previous), Alias::new("w"))
        .and_where(col("w", "unit_id").eq(col("u", "unit_id")))
        .order_by((Alias::new("w"), Alias::new("target_id")), Order::Asc)
        .order_by((Alias::new("w"), Alias::new("edge_id")), Order::Asc)
        .limit(1)
        .to_owned();
    let mut winners = plan::units();
    winners
        .join_as(
            JoinType::LeftJoin,
            Alias::new(&previous),
            Alias::new("chosen"),
            Cond::all()
                .add(col("chosen", "unit_id").eq(col("u", "unit_id")))
                .add(col("chosen", "edge_id").eq(Expr::from(first))),
        )
        .expr_as(col("chosen", "edge_id"), Alias::new("related_edge_id"))
        .expr_as(col("chosen", "target_id"), Alias::new("target_id"));
    with.cte(
        plan::cte("related_winners", winners)
            .materialized(true)
            .to_owned(),
    );
    // An outer LEFT JOIN cannot push these winner IDs into the retained Item
    // view. Hydrate only the (at most one per requested unit) winning targets.
    let target_ids = Query::select()
        .column(Alias::new("target_id"))
        .from(Alias::new("related_winners"))
        .to_owned();
    let mut targets = Query::select();
    plan::summaries(&mut targets, "target");
    targets
        .and_where(col("target", "space_id").eq(input.dictionary_space(key)))
        .and_where(col("target", "item_id").in_subquery(target_ids))
        .and_where(col("target", "alive").eq(Expr::Constant(true.into())));
    with.cte(
        plan::cte(
            "related_targets",
            input.indexed_select(QueryTable::Item, "target", targets),
        )
        .materialized(true)
        .to_owned(),
    );
    let mut query = Query::select();
    query
        .columns(["unit_id", "related_edge_id"].map(|column| (Alias::new("w"), Alias::new(column))))
        .from_as(Alias::new("related_winners"), Alias::new("w"))
        .join_as(
            JoinType::LeftJoin,
            Alias::new("related_targets"),
            Alias::new("target"),
            col("target", "item_id").eq(col("w", "target_id")),
        );
    plan::summaries(&mut query, "target");
    Ok(query.with_cte(with).to_owned())
}

impl Store {
    /// Stable first target UUID, then terminal edge UUID, independently per unit.
    /// Missing/dead requested units fail the batch; no related witness is None.
    pub async fn item_first_related(
        &self,
        key: &ItemSpaceKey,
        request: &ItemFirstRelatedRequest,
    ) -> ItemResult<ItemFirstRelatedPage> {
        self.item_first_related_at(key, &ItemReadPoint::Current, request)
            .await
    }

    pub async fn item_first_related_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        request: &ItemFirstRelatedRequest,
    ) -> ItemResult<ItemFirstRelatedPage> {
        request.validate()?;
        let scope = ItemSelectionScope {
            selection: ItemSelection::Query {
                query: ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemPredicate::Ids {
                        ids: request.unit_ids.clone(),
                    },
                    order: vec![],
                },
            },
            groups: vec![],
            unit_predicate: ItemPredicate::default(),
            generation: "first-related".into(),
        };
        let steps = validate::steps(&request.steps)?;
        let tx = self.item_query_snapshot().await?;
        let result = async {
            let input = QuerySource::resolve(&tx, key, point).await?;
            let version = input.version().clone();
            if version != request.expected {
                return Err(ItemError::StaleVersion);
            }
            let mut plan = plan::Plan::new(&input, key, &scope)?;
            plan.add_steps(&steps)?;
            plan.admit(&tx, key, &input).await?;
            let select = select(&input, key, &plan, &steps)?;
            graph_queries::require_bindings(tx.get_database_backend(), &select)?;
            let rows = db!(tx.query_all(&select))?;
            let mut by_unit = BTreeMap::new();
            for row in rows {
                let edge_id = row
                    .try_get::<Option<Vec<u8>>>("", "related_edge_id")?
                    .map(|bytes| physical_keys::uuid_string(&bytes))
                    .transpose()?;
                let target = if edge_id.is_some() {
                    Some(queries::summary(&row)?)
                } else {
                    None
                };
                let unit_id = physical_keys::uuid_result(&row, "", "unit_id")?;
                by_unit.insert(
                    unit_id.clone(),
                    ItemFirstRelated {
                        unit_id,
                        target,
                        edge_id,
                    },
                );
            }
            let entries = request
                .unit_ids
                .iter()
                .map(|id| by_unit.get(id).cloned().ok_or(ItemError::NotFound))
                .collect::<ItemResult<Vec<_>>>()?;
            bounded(ItemFirstRelatedPage { entries, version })
        }
        .await;
        queries::finish_read(tx, result).await
    }
}
