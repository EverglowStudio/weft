//! Assertion identity survives shared targets and converging relation paths.
use super::*;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Position {
    unit_id: String,
    edge_id: String,
    keys: Vec<Option<String>>,
}
impl Position {
    pub fn row(row: &QueryResult, order: &[ItemAssertionOrder]) -> ItemResult<Self> {
        let keys = (0..order.len())
            .map(|index| {
                Ok(row
                    .try_get::<Option<Vec<u8>>>("", &format!("assertion_sort_{index}"))?
                    .map(|b| hex(&b)))
            })
            .collect::<ItemResult<Vec<_>>>()?;
        Ok(Self {
            unit_id: row.try_get("", "unit_id")?,
            edge_id: row.try_get("", "edge_edge_id")?,
            keys,
        })
    }

    fn validate(&self, order: &[ItemAssertionOrder]) -> ItemResult<()> {
        crdt::node_id(&self.unit_id).map_err(|_| ItemError::InvalidPage)?;
        crdt::node_id(&self.edge_id).map_err(|_| ItemError::InvalidPage)?;
        if self.keys.len() != order.len() {
            return Err(ItemError::InvalidPage);
        }
        for (key, order) in self.keys.iter().zip(order) {
            match (key, order) {
                (Some(value), ItemAssertionOrder::EdgeInteger { .. }) => {
                    let value = unhex(value)?;
                    if value.len() != 17
                        || value[0] != b'0'
                        || !matches!(groups::scalar("integer", &value)?, ItemScalar::Integer(_))
                    {
                        return Err(ItemError::InvalidPage);
                    }
                }
                (Some(value), ItemAssertionOrder::Title { .. }) => {
                    let bytes = unhex(value)?;
                    let text = std::str::from_utf8(&bytes).map_err(|_| ItemError::InvalidPage)?;
                    crdt::validate_text(text, MAX_ITEM_TITLE_BYTES)
                        .map_err(|_| ItemError::InvalidPage)?;
                }
                (None, ItemAssertionOrder::EdgeInteger { .. }) => {}
                _ => return Err(ItemError::InvalidPage),
            }
        }
        Ok(())
    }
}

pub(super) fn validate_order(order: &[ItemAssertionOrder]) -> ItemResult<()> {
    if order.len() > 4 {
        return Err(ItemError::InvalidPage);
    }
    for (index, key) in order.iter().enumerate() {
        if let ItemAssertionOrder::EdgeInteger { path, .. } = key {
            validate::path(path)?;
        }
        if order[..index].iter().any(|other| match (key, other) {
            (ItemAssertionOrder::Title { .. }, ItemAssertionOrder::Title { .. }) => true,
            (
                ItemAssertionOrder::EdgeInteger { path: a, .. },
                ItemAssertionOrder::EdgeInteger { path: b, .. },
            ) => a == b,
            _ => false,
        }) {
            return Err(ItemError::InvalidPage);
        }
    }
    Ok(())
}

pub(super) fn select(
    input: &QuerySource,
    key: &ItemSpaceKey,
    plan: &plan::Plan,
    request: &ItemAssertionRequest,
    after: Option<&Position>,
) -> ItemResult<SelectStatement> {
    if let Some(after) = after {
        after.validate(&request.order)?;
    }
    let mut ids = pairs(plan);
    if let Some(identity) = &request.identity {
        crdt::node_id(&identity.unit_id).map_err(|_| ItemError::InvalidPage)?;
        crdt::node_id(&identity.edge_id).map_err(|_| ItemError::InvalidPage)?;
        ids.and_where(col("u", "unit_id").eq(&identity.unit_id))
            .and_where(col("u", "assertion_edge_id").eq(&identity.edge_id));
    }
    let mut with = plan.with.clone();
    with.cte(plan::cte("selection_assertions", ids));
    let mut select = Query::select();
    select
        .from_as(Alias::new("selection_assertions"), Alias::new("a"))
        .expr_as(col("a", "unit_id"), Alias::new("unit_id"))
        .expr_as(col("a", "date_priority"), Alias::new("date_priority"));
    plan::join_item(input, &mut select, key, "i", col("a", "item_id"));
    select.join(
        JoinType::InnerJoin,
        input.table_as(QueryTable::Edge, "e"),
        Cond::all()
            .add(col("e", "app_id").eq(&key.app_id))
            .add(col("e", "workspace_id").eq(&key.workspace_id))
            .add(col("e", "edge_id").eq(col("a", "edge_id")))
            .add(col("e", "alive").eq(true)),
    );
    plan::summaries(&mut select, "i");
    for column in [
        "edge_id",
        "parent_id",
        "child_id",
        "relation",
        "types",
        "name",
        "position",
        "properties",
    ] {
        select.expr_as(col("e", column), Alias::new(format!("edge_{column}")));
    }
    let mut prefix = Cond::all();
    let mut resume = Cond::any();
    for (index, order) in request.order.iter().enumerate() {
        let (sort, direction, nullable) = match order {
            ItemAssertionOrder::Title { direction } => (col("i", "title_sort"), *direction, false),
            ItemAssertionOrder::EdgeInteger { path, direction } => {
                let alias = format!("assertion_order_{index}");
                // The shared integer projection stores the earliest exact signed
                // i64 at each owner/path; its bytes preserve 1 < 2 < 10.
                select.join(
                    JoinType::LeftJoin,
                    input.table_as(QueryTable::Time, &alias),
                    Cond::all()
                        .add(col(&alias, "app_id").eq(&key.app_id))
                        .add(col(&alias, "workspace_id").eq(&key.workspace_id))
                        .add(col(&alias, "owner_kind").eq("edge"))
                        .add(col(&alias, "owner_id").eq(col("e", "edge_id")))
                        .add(col(&alias, "path_key").eq(graph_index::path_key(path)?))
                        .add(
                            col(&alias, "path")
                                .eq(serde_json::to_string(path)
                                    .map_err(|_| ItemError::InvalidPage)?),
                        ),
                );
                (col(&alias, "time_key"), *direction, true)
            }
        };
        if nullable {
            select.order_by_expr(
                Expr::case(sort.clone().is_null(), 1_i32)
                    .finally(0_i32)
                    .into(),
                Order::Asc,
            );
        }
        select
            .expr_as(sort.clone(), Alias::new(format!("assertion_sort_{index}")))
            .order_by_expr(sort.clone(), direction_sql(direction));
        if let Some(after) = after {
            match &after.keys[index] {
                Some(bytes) => {
                    let bytes = unhex(bytes)?;
                    let mut later =
                        Cond::any().add(compare(sort.clone(), Expr::val(bytes.clone()), direction));
                    if nullable {
                        later = later.add(sort.clone().is_null());
                    }
                    resume = resume.add(prefix.clone().add(later));
                    prefix = prefix.add(sort.eq(bytes));
                }
                None => {
                    prefix = prefix.add(sort.is_null());
                }
            }
        }
    }
    select
        .order_by((Alias::new("a"), Alias::new("unit_id")), Order::Asc)
        .order_by((Alias::new("a"), Alias::new("edge_id")), Order::Asc)
        .limit(u64::from(request.limit) + 1);
    if let Some(after) = after {
        select.cond_where(
            resume.add(
                prefix.add(
                    Cond::any().add(col("a", "unit_id").gt(&after.unit_id)).add(
                        Cond::all()
                            .add(col("a", "unit_id").eq(&after.unit_id))
                            .add(col("a", "edge_id").gt(&after.edge_id)),
                    ),
                ),
            ),
        );
    }
    Ok(select.with_cte(with).to_owned())
}

/// Carry each actual traversal until constraints and dates have been resolved.
pub(super) fn candidates(
    input: &QuerySource,
    key: &ItemSpaceKey,
    plan: &plan::Plan,
    steps: &[DateRelationStep],
) -> ItemResult<SelectStatement> {
    let mut ids = plan::units();
    plan::join_item(input, &mut ids, key, "assertion_start", col("u", "unit_id"));
    let (target, terminal) =
        plan::follow(input, &mut ids, key, "assertion_start", steps, "assertion")?;
    groups::path_constraints(input, &mut ids, &plan.scope.groups, steps, "assertion")?;
    ids.expr_as(col(&terminal, "edge_id"), Alias::new("assertion_edge_id"))
        .expr_as(col(&target, "item_id"), Alias::new("assertion_target_id"));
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

/// Public identity is the pair, not its target or the number of path witnesses.
pub(super) fn pairs(plan: &plan::Plan) -> SelectStatement {
    let mut query = plan::units();
    query
        .expr_as(col("u", "assertion_edge_id"), Alias::new("edge_id"))
        .expr_as(col("u", "assertion_target_id"), Alias::new("item_id"));
    let priority = if plan.date.is_some() {
        col("u", "date_priority").min()
    } else {
        Expr::val(Option::<i32>::None)
    };
    query.expr_as(priority, Alias::new("date_priority"));
    for c in ["unit_id", "assertion_edge_id", "assertion_target_id"] {
        query.group_by_col((Alias::new("u"), Alias::new(c)));
    }
    query
}

pub(super) fn count(plan: &plan::Plan, mode: DateCountMode) -> SelectStatement {
    let mut pairs = plan::units();
    pairs
        .expr_as(col("u", "assertion_edge_id"), Alias::new("edge_id"))
        .distinct();
    if let DateCountMode::Threshold { threshold } = mode {
        pairs.limit(u64::from(threshold) + 1);
    }
    plan.finish(
        Query::select()
            .expr_as(Expr::val(1).count(), Alias::new("n"))
            .from_subquery(pairs, Alias::new("pairs"))
            .to_owned(),
    )
}
