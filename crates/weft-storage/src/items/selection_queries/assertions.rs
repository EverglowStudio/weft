//! Assertion identity survives shared targets and converging relation paths.
use super::*;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Position {
    unit_id: String,
    edge_id: String,
    keys: Vec<SortKey>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum SortKey {
    Title { bytes: String },
    Integer { value: Option<i64> },
}

impl Position {
    pub fn row(row: &QueryResult, order: &[ItemAssertionOrder]) -> ItemResult<Self> {
        let keys = order
            .iter()
            .enumerate()
            .map(|(index, order)| {
                let column = format!("assertion_sort_{index}");
                Ok(match order {
                    ItemAssertionOrder::Title { .. } => SortKey::Title {
                        bytes: hex(&row.try_get::<Vec<u8>>("", &column)?),
                    },
                    ItemAssertionOrder::EdgeInteger { .. } => SortKey::Integer {
                        value: row.try_get::<Option<i64>>("", &column)?,
                    },
                })
            })
            .collect::<ItemResult<Vec<_>>>()?;
        Ok(Self {
            unit_id: physical_keys::uuid_result(row, "", "unit_id")?,
            edge_id: physical_keys::uuid_result(row, "", "edge_edge_id")?,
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
                (SortKey::Integer { .. }, ItemAssertionOrder::EdgeInteger { .. }) => {}
                (SortKey::Title { bytes }, ItemAssertionOrder::Title { .. }) => {
                    let bytes = unhex(bytes)?;
                    let text = std::str::from_utf8(&bytes).map_err(|_| ItemError::InvalidPage)?;
                    crdt::validate_text(text, MAX_ITEM_TITLE_BYTES)
                        .map_err(|_| ItemError::InvalidPage)?;
                }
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
    backend: DbBackend,
) -> ItemResult<SelectStatement> {
    if let Some(after) = after {
        after.validate(&request.order)?;
    }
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
    with.cte(plan::cte("selection_assertions", ids));
    let mut select = Query::select();
    select
        .from_as(Alias::new("selection_assertions"), Alias::new("a"))
        .expr_as(col("a", "unit_id"), Alias::new("unit_id"))
        .expr_as(col("a", "date_priority"), Alias::new("date_priority"));
    // Hydrate the admitted assertion identities before touching the large Item
    // and Edge tables. SQLite may otherwise put both broad tables before `a`.
    let ordered = backend == DbBackend::Sqlite;
    plan::join_item_ordered(
        input,
        &mut select,
        key,
        "i",
        "item_id",
        col("a", "item_id"),
        ordered,
    );
    plan::join(
        &mut select,
        input.table_as(QueryTable::Edge, "e"),
        Cond::all()
            .add(input.scope(key, "e"))
            .add(col("e", "edge_id").eq(col("a", "edge_id")))
            .add(col("e", "alive").eq(true)),
        ordered,
    );
    plan::summaries(&mut select, "i");
    for column in [
        "edge_id",
        "parent_id",
        "child_id",
        "types",
        "name",
        "position",
        "properties",
    ] {
        select.expr_as(col("e", column), Alias::new(format!("edge_{column}")));
    }
    select.expr_as(
        physical_keys::name_value(col("e", "relation_id")),
        Alias::new("edge_relation"),
    );
    let mut prefix = Cond::all();
    let mut resume = Cond::any();
    for (index, order) in request.order.iter().enumerate() {
        let (sort, direction, nullable) = match order {
            ItemAssertionOrder::Title { direction } => (col("i", "title_sort"), *direction, false),
            ItemAssertionOrder::EdgeInteger { path, direction } => {
                let alias = format!("assertion_order_{index}");
                // The shared integer projection stores the earliest exact signed
                // i64 at each owner/path, bound and compared as a native integer.
                select.join(
                    JoinType::LeftJoin,
                    input.table_as(QueryTable::Time, &alias),
                    input.owner_match(&alias, &OwnerRef::edge("e")).add(
                        col(&alias, "path_id")
                            .eq(physical_keys::path_expr(input.space(key), path)?),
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
            let saved = match &after.keys[index] {
                SortKey::Title { bytes } => Some(Expr::val(unhex(bytes)?)),
                SortKey::Integer { value } => value.map(Expr::val),
            };
            match saved {
                Some(value) => {
                    let mut later =
                        Cond::any().add(compare(sort.clone(), value.clone(), direction));
                    if nullable {
                        later = later.add(sort.clone().is_null());
                    }
                    resume = resume.add(prefix.clone().add(later));
                    prefix = prefix.add(sort.eq(value));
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
                    Cond::any()
                        .add(col("a", "unit_id").gt(physical_keys::uuid_bytes(&after.unit_id)?))
                        .add(
                            Cond::all()
                                .add(
                                    col("a", "unit_id")
                                        .eq(physical_keys::uuid_bytes(&after.unit_id)?),
                                )
                                .add(
                                    col("a", "edge_id")
                                        .gt(physical_keys::uuid_bytes(&after.edge_id)?),
                                ),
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
    // Keep the selected units ahead of every traversal endpoint. In particular,
    // an exact anchor ID must not become a residual after scanning all edges.
    plan::join_item_ordered(
        input,
        &mut ids,
        key,
        "assertion_start",
        "item_id",
        col("u", "unit_id"),
        true,
    );
    let (target, terminal) = plan::follow_ordered(
        input,
        &mut ids,
        key,
        "assertion_start",
        steps,
        "assertion",
        true,
    )?;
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

#[cfg(test)]
mod ordered_tests;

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
