//! Assertion identity survives shared targets and converging relation paths.
use super::*;

#[cfg(not(target_arch = "wasm32"))]
mod pinned;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Position {
    unit_id: String,
    edge_id: String,
    keys: Vec<SortKey>,
}

use graph_queries::ordering::{self, SortKey};
pub(super) use ordering::validate_order;

impl Position {
    pub fn row(row: &QueryResult, order: &[ItemAssertionOrder]) -> ItemResult<Self> {
        Ok(Self {
            unit_id: physical_keys::uuid_result(row, "", "unit_id")?,
            edge_id: physical_keys::uuid_result(row, "", "edge_edge_id")?,
            keys: ordering::row_keys(row, order)?,
        })
    }
    fn boundary(&self, order: &[ItemAssertionOrder]) -> ItemResult<(&[SortKey], Expr)> {
        for id in [&self.unit_id, &self.edge_id] {
            crdt::node_id(id).map_err(|_| ItemError::InvalidPage)?;
        }
        ordering::validate_keys(order, &self.keys)?;
        let tie = Expr::tuple([col("a", "unit_id"), col("a", "edge_id")]).gt(Expr::tuple([
            Expr::val(physical_keys::uuid_bytes(&self.unit_id)?),
            Expr::val(physical_keys::uuid_bytes(&self.edge_id)?),
        ]));
        Ok((&self.keys, tie))
    }
}

pub(super) fn select(
    plan: &plan::Plan,
    request: &ItemAssertionRequest,
    after: Option<&Position>,
) -> ItemResult<SelectStatement> {
    let boundary = after.map(|p| p.boundary(&request.order)).transpose()?;
    let mut ids = pairs(plan);
    if let Some(identity) = &request.identity {
        crdt::node_id(&identity.unit_id).map_err(|_| ItemError::InvalidPage)?;
        crdt::node_id(&identity.edge_id).map_err(|_| ItemError::InvalidPage)?;
        ids.and_where(col("u", "unit_id").eq(physical_keys::uuid_bytes(&identity.unit_id)?))
            .and_where(
                col("u", "assertion_edge_id").eq(physical_keys::uuid_bytes(&identity.edge_id)?),
            );
    }
    let mut with = plan.with.clone();
    with.define("selection_assertions", ids);
    ordered(&plan.input, &plan.key, with, request, boundary)
}

fn ordered(
    input: &QuerySource,
    key: &ItemSpaceKey,
    with: WithClause,
    request: &ItemAssertionRequest,
    boundary: Option<(&[SortKey], Expr)>,
) -> ItemResult<SelectStatement> {
    let backend = input.backend();
    let mut select = Query::select();
    select
        .from_as("selection_assertions", "a")
        .column(("a", "unit_id"))
        .column(("a", "date_priority"));
    // Hydrate the admitted assertion identities before touching the large Item
    // and Edge tables. SQLite may otherwise put both broad tables before `a`.
    let ordered = backend == DbBackend::Sqlite;
    let graph = Graph::new(input, key, ordered);
    graph.item(&mut select, "i", "item_id", col("a", "item_id"));
    graph.join(
        &mut select,
        QueryTable::Edge,
        "e",
        graph
            .live("e")
            .add(col("e", "edge_id").eq(col("a", "edge_id"))),
    );
    query_dsl::item_summary(&mut select, "i");
    query_dsl::edge_summary(&mut select, "e");
    ordering::ordered_terms(input, &mut select, key, backend, &request.order, boundary)?;
    select
        .order_by(("a", "unit_id"), Order::Asc)
        .order_by(("a", "edge_id"), Order::Asc)
        .limit(u64::from(request.limit) + 1);
    Ok(select.with_cte(with).to_owned())
}

/// Carry each actual traversal until constraints and dates have been resolved.
pub(super) fn candidates(
    plan: &plan::Plan,
    steps: &[DateRelationStep],
) -> ItemResult<SelectStatement> {
    let mut ids = plan::units();
    // Keep the selected units ahead of every traversal endpoint. In particular,
    // an exact anchor ID must not become a residual after scanning all edges.
    let graph = plan.graph(true);
    graph.item(&mut ids, "assertion_start", "item_id", col("u", "unit_id"));
    let (target, terminal) = graph.follow(&mut ids, "assertion_start", steps, "assertion")?;
    groups::path_constraints(
        &plan.input,
        &mut ids,
        &plan.scope.groups,
        steps,
        "assertion",
    )?;
    ids.expr_as(col(&terminal, "edge_id"), "assertion_edge_id")
        .expr_as(col(&target, "item_id"), "assertion_target_id");
    for index in 0..steps.len() {
        if index + 1 < steps.len() {
            ids.expr_as(
                col(&format!("assertion_e{index}"), "edge_id"),
                Alias::new(format!("assertion_edge_{index}")),
            );
        }
    }
    Ok(ids.distinct().to_owned())
}

#[cfg(test)]
mod ordered_tests;

/// Public identity is the pair, not its target or the number of path witnesses.
pub(super) fn pairs(plan: &plan::Plan) -> SelectStatement {
    let mut query = plan::units();
    query
        .expr_as(col("u", "assertion_edge_id"), "edge_id")
        .expr_as(col("u", "assertion_target_id"), "item_id");
    let priority = if plan.date.is_some() {
        col("u", "date_priority").min()
    } else {
        Expr::val(Option::<i32>::None)
    };
    query.expr_as(priority, "date_priority");
    for c in ["unit_id", "assertion_edge_id", "assertion_target_id"] {
        query.group_by_col(("u", Alias::new(c)));
    }
    query
}

pub(super) fn count(plan: &plan::Plan, mode: DateCountMode) -> SelectStatement {
    let mut pairs = plan::units();
    pairs
        .expr_as(col("u", "assertion_edge_id"), "edge_id")
        .distinct();
    plan.finish(count_rows(pairs, mode, "pairs"))
}
