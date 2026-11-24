//! One bounded batch with a SQL first witness for every requested unit.
use super::*;
use sea_orm::sea_query::{IntoIden, TableRef};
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
    let graph = Graph::new(input, key, true);
    let query = batch(graph, input, key, plan, steps)?;
    if !input.uses_history() || graph_queries::require_bindings(input.backend(), &query).is_ok() {
        return Ok(query);
    }
    // At the bind limit, a single correlated traversal still admits requests
    // whose repeated native current/history arm parameters would exceed it.
    let mut first = graph.rows(QueryTable::Item, "related_start");
    first.and_where(col("related_start", "item_id").eq(col("u", "unit_id")));
    let (target, edge) = graph.follow(&mut first, "related_start", steps, "related")?;
    first
        .expr(col(&edge, "edge_id"))
        .order_by_expr(col(&target, "item_id"), Order::Asc)
        .order_by_expr(col(&edge, "edge_id"), Order::Asc)
        .limit(1);
    let mut winners = plan::units();
    let (_, endpoint) = steps.last().ok_or(ItemError::InvalidPage)?.endpoints();
    winners
        .join(
            JoinType::LeftJoin,
            input.table_as(QueryTable::Edge, "chosen"),
            input
                .scope(key, "chosen")
                .add(col("chosen", "edge_id").eq(Expr::from(first))),
        )
        .expr_as(col("chosen", "edge_id"), "related_edge_id")
        .join(
            JoinType::LeftJoin,
            input.table_as(QueryTable::Item, "target"),
            graph
                .live("target")
                .add(col("target", "local_id").eq(col("chosen", endpoint))),
        );
    plan::summaries(&mut winners, "target");
    Ok(plan.finish(winners))
}

/// Both read points expand the bounded unit frontier and hydrate its winners.
/// Historical UNION arms receive the same native edge restriction as live.
fn batch(
    graph: Graph<'_>,
    input: &QuerySource,
    key: &ItemSpaceKey,
    plan: &plan::Plan,
    steps: &[DateRelationStep],
) -> ItemResult<SelectStatement> {
    let mut with = plan.with.clone();
    let mut previous = "selection_units".to_owned();
    let mut previous_key = "unit_key";
    for (index, step) in steps.iter().enumerate() {
        let (from, to) = step.endpoints();
        let edge = format!("related_e{index}");
        let target = format!("related_t{index}");
        let mut edges = Query::select();
        edges
            .columns(["space_id", "local_id", "edge_id"].map(|column| (Alias::new(&edge), column)))
            .expr_as(col(&edge, from), "from_key")
            .expr_as(col(&edge, to), "to_key")
            .cond_where(graph.relation(&edge, &step.relation))
            .and_where(col(&edge, from).in_subquery(field(&previous, previous_key)));
        let mut next = rows(&previous, "prev");
        next.column(("prev", "unit_id"))
            .expr_as(col(&edge, "to_key"), "target_key")
            .cross_join(TableRef::SubQuery(
                Box::new(input.indexed_select(QueryTable::Edge, &edge, edges)),
                Alias::new(&edge).into_iden(),
            ))
            .and_where(col("prev", previous_key).eq(col(&edge, "from_key")));
        graph.item(&mut next, &target, "local_id", col(&edge, "to_key"));
        next.cond_where(step.predicates(input, key, &edge, &target)?);
        if index + 1 == steps.len() {
            // Preserve the terminal edge UUID for the second ordering key.
            next.expr_as(col(&edge, "edge_id"), "edge_id")
                .expr_as(col(&target, "item_id"), "target_id");
        }
        next.distinct();
        previous = format!("related_step_{index}");
        with.materialize(&previous, next);
        previous_key = "target_key";
    }
    let first = Query::select()
        .column(("w", "edge_id"))
        .from_as(Alias::new(&previous), "w")
        .and_where(col("w", "unit_id").eq(col("u", "unit_id")))
        .order_by(("w", "target_id"), Order::Asc)
        .order_by(("w", "edge_id"), Order::Asc)
        .limit(1)
        .to_owned();
    let mut winners = plan::units();
    winners
        .join_as(
            JoinType::LeftJoin,
            Alias::new(&previous),
            "chosen",
            Cond::all()
                .add(col("chosen", "unit_id").eq(col("u", "unit_id")))
                .add(col("chosen", "edge_id").eq(Expr::from(first))),
        )
        .expr_as(col("chosen", "edge_id"), "related_edge_id")
        .column(("chosen", "target_id"));
    with.materialize("related_winners", winners);
    // An outer LEFT JOIN cannot push these winner IDs into the retained Item
    // view. Hydrate only the (at most one per requested unit) winning targets.
    let target_ids = field("related_winners", "target_id");
    let mut targets = Query::select();
    plan::summaries(&mut targets, "target");
    targets
        .and_where(col("target", "space_id").eq(input.dictionary_space(key)))
        .and_where(col("target", "item_id").in_subquery(target_ids))
        .and_where(col("target", "alive").eq(Expr::Constant(true.into())));
    with.materialize(
        "related_targets",
        input.indexed_select(QueryTable::Item, "target", targets),
    );
    let mut query = Query::select();
    query
        .columns(["unit_id", "related_edge_id"].map(|column| ("w", column)))
        .from_as("related_winners", "w")
        .join_as(
            JoinType::LeftJoin,
            "related_targets",
            "target",
            col("target", "item_id").eq(col("w", "target_id")),
        );
    plan::summaries(&mut query, "target");
    Ok(query.with_cte(with).to_owned())
}

impl Store {
    query_dsl::current_item_reads! {
    /// Stable first target UUID, then terminal edge UUID, independently per unit.
    /// Missing/dead requested units fail the batch; no related witness is None.
    item_first_related => item_first_related_at(ItemFirstRelatedRequest) -> ItemFirstRelatedPage;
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
        self.read_item_query(key, point, Some(&request.expected), async |tx, input| {
            let version = input.version().clone();
            let mut plan = plan::Plan::new(input, key, &scope)?;
            plan.add_steps(&steps)?;
            plan.admit(tx).await?;
            let select = select(input, key, &plan, &steps)?;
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
        })
        .await
    }
}
