//! Typed ordering keys and versioned, query-bound live keyset cursors.
use super::*;
use sea_orm::{
    QueryResult,
    sea_query::{CommonTableExpression, Func, JoinType, WithClause},
};

const CURSOR_VERSION: u8 = 6;
const MAX_CURSOR_BYTES: usize = 4096;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Cursor {
    version: u8,
    fingerprint: String,
    id: String,
    keys: Vec<SortKey>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(in crate::items) enum SortKey {
    Id,
    Position { position: String },
    Title { bytes: String },
    Time { value: Option<i64> },
    Integer { value: Option<i64> },
    Shuffle { value: i64 },
}

use query_dsl::{hex, unhex};

/// One keyset implementation for both Item and terminal-assertion pages.
/// The two integer variants retain the cursor discriminant of their public API.
#[derive(Clone, Copy, PartialEq)]
pub(in crate::items) enum SortField<'a> {
    Title,
    Time(&'a [String]),
    EdgeInteger(&'a [String]),
    Shuffle(u64),
}

pub(in crate::items) trait PageOrder {
    const OUTPUT: &'static str;
    fn term(&self) -> (SortField<'_>, ItemSortDirection);
}

impl PageOrder for ItemQueryOrder {
    const OUTPUT: &'static str = "query_sort_key";
    fn term(&self) -> (SortField<'_>, ItemSortDirection) {
        match self {
            Self::Title { direction } => (SortField::Title, *direction),
            Self::Time { path, direction } => (SortField::Time(path), *direction),
            Self::Shuffle { seed } => (SortField::Shuffle(*seed), ItemSortDirection::Asc),
        }
    }
}
impl PageOrder for ItemAssertionOrder {
    const OUTPUT: &'static str = "assertion_sort";
    fn term(&self) -> (SortField<'_>, ItemSortDirection) {
        match self {
            Self::Title { direction } => (SortField::Title, *direction),
            Self::EdgeInteger { path, direction } => (SortField::EdgeInteger(path), *direction),
        }
    }
}

pub(in crate::items) fn validate_order<T: PageOrder>(orders: &[T]) -> ItemResult<()> {
    if orders.len() > 4 {
        return Err(ItemError::InvalidPage);
    }
    for (index, order) in orders.iter().enumerate() {
        let field = order.term().0;
        if let SortField::Time(path) | SortField::EdgeInteger(path) = field {
            selection_queries::validate::path(path)?;
        }
        if orders[..index].iter().any(|o| {
            let prior = o.term().0;
            prior == field
                || matches!(
                    (prior, field),
                    (SortField::Shuffle(_), SortField::Shuffle(_))
                )
        }) {
            return Err(ItemError::InvalidPage);
        }
    }
    Ok(())
}

pub(in crate::items) fn row_keys<T: PageOrder>(
    row: &QueryResult,
    orders: &[T],
) -> ItemResult<Vec<SortKey>> {
    orders
        .iter()
        .enumerate()
        .map(|(index, order)| {
            let column = format!("{}_{index}", T::OUTPUT);
            Ok(match order.term().0 {
                SortField::Title => SortKey::Title {
                    bytes: hex(&row.try_get::<Vec<u8>>("", &column)?),
                },
                SortField::Time(_) => SortKey::Time {
                    value: row.try_get("", &column)?,
                },
                SortField::EdgeInteger(_) => SortKey::Integer {
                    value: row.try_get("", &column)?,
                },
                SortField::Shuffle(_) => SortKey::Shuffle {
                    value: row.try_get("", &column)?,
                },
            })
        })
        .collect()
}

pub(in crate::items) fn validate_keys<T: PageOrder>(
    orders: &[T],
    keys: &[SortKey],
) -> ItemResult<()> {
    if keys.len() != orders.len() {
        return Err(ItemError::InvalidPage);
    }
    for (order, key) in orders.iter().zip(keys) {
        match (order.term().0, key) {
            (SortField::Title, SortKey::Title { bytes }) => {
                let bytes = unhex(bytes)?;
                let title = std::str::from_utf8(&bytes).map_err(|_| ItemError::InvalidPage)?;
                crdt::validate_text(title, MAX_ITEM_TITLE_BYTES)
                    .map_err(|_| ItemError::InvalidPage)?;
            }
            (SortField::Time(_), SortKey::Time { .. })
            | (SortField::EdgeInteger(_), SortKey::Integer { .. })
            | (SortField::Shuffle(_), SortKey::Shuffle { .. }) => {}
            _ => return Err(ItemError::InvalidPage),
        }
    }
    Ok(())
}

pub(super) fn decode(after: &str, binding: &str, query: &ItemQuery) -> ItemResult<Option<Cursor>> {
    if after.is_empty() {
        return Ok(None);
    }
    if after.len() > MAX_CURSOR_BYTES {
        return Err(ItemError::InvalidPage);
    }
    let cursor: Cursor = serde_json::from_str(after).map_err(|_| ItemError::InvalidPage)?;
    if cursor.version != CURSOR_VERSION || cursor.fingerprint != binding {
        return Err(ItemError::InvalidPage);
    }
    crdt::node_id(&cursor.id).map_err(|_| ItemError::InvalidPage)?;
    if query.order.is_empty() {
        match (cursor.keys.as_slice(), &query.scope) {
            ([SortKey::Position { position }], ItemQueryScope::Children { .. }) => {
                crdt::position(position)?;
            }
            ([SortKey::Id], scope) if !matches!(scope, ItemQueryScope::Children { .. }) => {}
            _ => return Err(ItemError::InvalidPage),
        }
    } else {
        validate_keys(&query.order, &cursor.keys)?;
    }
    Ok(Some(cursor))
}

pub(super) fn shuffle_key(backend: DbBackend, seed: u64) -> ItemResult<Expr> {
    Ok(crate::repository::shuffle::order(
        backend,
        col("i", "shuffle_key"),
        seed,
    ))
}

fn sql_direction(direction: ItemSortDirection) -> Order {
    match direction {
        ItemSortDirection::Asc => Order::Asc,
        ItemSortDirection::Desc => Order::Desc,
    }
}

// Each branch compares the next key only after every preceding key ties.
// Time's explicit NULL rank is ascending independently of value direction.
fn boundary(key: &Expr, saved: &SortKey, direction: ItemSortDirection) -> ItemResult<(Cond, Cond)> {
    let value = match saved {
        SortKey::Title { bytes } => Some(Expr::val(unhex(bytes)?)),
        SortKey::Shuffle { value } => Some(Expr::val(*value)),
        SortKey::Time { value } | SortKey::Integer { value } => value.map(Expr::val),
        _ => return Err(ItemError::InvalidPage),
    };
    let Some(value) = value else {
        return Ok((
            Cond::all().add(key.clone().is_null()),
            Cond::all().add(Expr::val(false)),
        ));
    };
    let equal = Cond::all().add(key.clone().eq(value.clone()));
    let mut later = Cond::any().add(match direction {
        ItemSortDirection::Asc => key.clone().gt(value),
        ItemSortDirection::Desc => key.clone().lt(value),
    });
    if matches!(saved, SortKey::Time { .. } | SortKey::Integer { .. }) {
        later = later.add(key.clone().is_null());
    }
    Ok((equal, later))
}

pub(super) fn shuffle_boundary(key: Expr, id: Expr, cursor: &Cursor) -> ItemResult<Cond> {
    let [saved @ SortKey::Shuffle { .. }] = cursor.keys.as_slice() else {
        return Err(ItemError::InvalidPage);
    };
    let (equal, later) = boundary(&key, saved, ItemSortDirection::Asc)?;
    Ok(Cond::any()
        .add(later)
        .add(equal.add(id.gt(physical_keys::uuid_bytes(&cursor.id)?))))
}

/// An exact ordered prefix of a superset of eligible Items. Its 4096-row cap
/// bounds candidates, not index reads, tie sorting or recursive edge visits.
/// The caller must prove that this prefix contains limit+1 complete matches in
/// the same snapshot before using it as the final page's input.
pub(super) fn prefix_select(
    input: &QuerySource,
    key: &ItemSpaceKey,
    query: &ItemQuery,
    cursor: Option<&Cursor>,
    limit: u32,
) -> ItemResult<Option<SelectStatement>> {
    // Carry the listing row through the cap so graph matching can read only
    // this CTE. Rejoining Item outside it would let PostgreSQL reorder that
    // join and evaluate correlated graph evidence on the unbounded base table.
    let mut prefix = queries::select_query(input, key, &ItemQueryScope::All, limit)?;
    prefix
        .clear_order_by()
        .expr_as(col("i", "space_id"), Alias::new("space_id"));
    let (sort_key, identity, direction) = match query.order.as_slice() {
        [ItemQueryOrder::Title { direction }] => {
            (col("i", "title_sort"), col("i", "item_id"), *direction)
        }
        [ItemQueryOrder::Time { path, direction }] => {
            if cursor.is_some_and(|cursor| matches!(cursor.keys[0], SortKey::Time { value: None }))
            {
                return Ok(None);
            }
            // Present times precede every missing time in either direction.
            // Dictionary resolution checks the complete path after its hash.
            prefix
                .from_clear()
                .from(input.table_as(QueryTable::Time, "time_prefix"))
                .cross_join(input.table_as(QueryTable::Item, "i"))
                .cond_where(input.scope(key, "time_prefix"))
                .cond_where(input.owner_match("time_prefix", &OwnerRef::item("i")))
                .and_where(
                    col("time_prefix", "path_id")
                        .eq(physical_keys::path_expr(input.space(key), path)?),
                );
            (
                col("time_prefix", "time_key"),
                col("i", "item_id"),
                *direction,
            )
        }
        _ => return Ok(None),
    };
    if let Some(cursor) = cursor {
        let value = match &cursor.keys[0] {
            SortKey::Title { bytes } => Expr::val(unhex(bytes)?),
            SortKey::Time { value: Some(value) } => Expr::val(*value),
            _ => return Err(ItemError::InvalidPage),
        };
        let (inclusive, later) = match direction {
            ItemSortDirection::Asc => (
                sort_key.clone().gte(value.clone()),
                sort_key.clone().gt(value.clone()),
            ),
            ItemSortDirection::Desc => (
                sort_key.clone().lte(value.clone()),
                sort_key.clone().lt(value.clone()),
            ),
        };
        // The leading range enables a seek; equal keys still resume by ID ASC,
        // including DESC values. Never truncate or reverse the final ID key.
        prefix.and_where(inclusive).cond_where(
            Cond::any().add(later).add(
                Cond::all()
                    .add(sort_key.clone().eq(value))
                    .add(identity.clone().gt(physical_keys::uuid_bytes(&cursor.id)?)),
            ),
        );
    }
    prefix
        .cond_where(predicates::required_local(
            input,
            &query.predicate,
            key,
            "i",
        )?)
        .expr_as(sort_key.clone(), Alias::new("query_sort_key_0"))
        .order_by_expr(sort_key, sql_direction(direction))
        .order_by_expr(identity, Order::Asc)
        .limit(4096);

    // The outer owner is the bounded CTE itself, not another Item scan.
    // Materialize listing columns only, never properties or CRDT state.
    let mut candidates = CommonTableExpression::new();
    candidates
        .table_name(Alias::new("ordered_prefix"))
        .materialized(true)
        .query(prefix);
    let mut select = queries::select_query(input, key, &query.scope, limit)?;
    let sort_key = col("i", "query_sort_key_0");
    select
        .from_clear()
        .from_as(Alias::new("ordered_prefix"), Alias::new("i"))
        .with_cte(WithClause::new().cte(candidates).to_owned())
        .clear_order_by()
        .expr_as(sort_key.clone(), Alias::new("query_sort_key_0"))
        .order_by_expr(sort_key, sql_direction(direction))
        .order_by_expr(col("i", "item_id"), Order::Asc);
    Ok(Some(select))
}

/// A complete present-time stream after the bounded prefix proved insufficient.
/// The caller must still prove limit+1 matches before replacing the canonical
/// query, which alone covers an insufficient present page and its missing tail.
pub(super) fn forward_time_select(
    input: &QuerySource,
    key: &ItemSpaceKey,
    query: &ItemQuery,
    cursor: Option<&Cursor>,
    limit: u32,
) -> ItemResult<Option<SelectStatement>> {
    let [
        ItemQueryOrder::Time {
            path,
            direction: ItemSortDirection::Desc,
        },
    ] = query.order.as_slice()
    else {
        return Ok(None);
    };
    if !matches!(query.scope, ItemQueryScope::Reachable { .. })
        || cursor.is_some_and(|cursor| matches!(cursor.keys[0], SortKey::Time { value: None }))
    {
        return Ok(None);
    }
    let mut select = queries::select_query(input, key, &query.scope, limit)?;
    let sort_key = col("time_forward", "time_key");
    let identity = col("i", "item_id");
    select
        .from_clear()
        .from(input.table_as(QueryTable::Time, "time_forward"))
        .cross_join(input.table_as(QueryTable::Item, "i"))
        .cond_where(input.scope(key, "time_forward"))
        .cond_where(input.owner_match("time_forward", &OwnerRef::item("i")))
        .and_where(
            col("time_forward", "path_id")
                .eq(physical_keys::path_expr(input.dictionary_space(key), path)?),
        );
    if let Some(cursor) = cursor {
        let SortKey::Time { value: Some(value) } = &cursor.keys[0] else {
            return Err(ItemError::InvalidPage);
        };
        let value = Expr::val(*value);
        // Native i64 comparisons preserve both extremes. Equal times always
        // resume by UUID ASC, including descending values.
        select
            .and_where(sort_key.clone().lte(value.clone()))
            .cond_where(
                Cond::any().add(sort_key.clone().lt(value.clone())).add(
                    Cond::all()
                        .add(sort_key.clone().eq(value))
                        .add(identity.clone().gt(physical_keys::uuid_bytes(&cursor.id)?)),
                ),
            );
    }
    // Root-anchored membership stays a forward IN subquery, not a reverse
    // recursive search for every present-time candidate. Full matching remains
    // before the sole limit+1 cap; no missing-time rows are synthesized here.
    apply_matching(
        input,
        &mut select,
        key,
        query,
        false,
        &CandidatePlan::default(),
    )?;
    select
        .clear_order_by()
        .expr_as(sort_key.clone(), Alias::new("query_sort_key_0"))
        .order_by_expr(sort_key, Order::Desc)
        .order_by_expr(identity, Order::Asc);
    Ok(Some(select))
}

pub(super) fn apply(
    input: &QuerySource,
    select: &mut SelectStatement,
    key: &ItemSpaceKey,
    query: &ItemQuery,
    backend: DbBackend,
    cursor: Option<&Cursor>,
    _has_candidate: bool,
) -> ItemResult<()> {
    if query.order.is_empty() {
        if let Some(cursor) = cursor {
            if let SortKey::Position { position } = &cursor.keys[0] {
                let position = crdt::position(position)?.as_bytes().to_vec();
                let id =
                    physical_keys::uuid_bytes(&cursor.id).map_err(|_| ItemError::InvalidPage)?;
                select
                    .and_where(col("e", "position").gte(position.clone()))
                    .cond_where(
                        Cond::any()
                            .add(col("e", "position").gt(position.clone()))
                            .add(
                                Cond::all()
                                    .add(col("e", "position").eq(position))
                                    .add(col("e", "edge_id").gt(id)),
                            ),
                    );
            } else {
                let (alias, column) = if matches!(query.scope, ItemQueryScope::Parents { .. }) {
                    ("e", "edge_id")
                } else {
                    ("i", "item_id")
                };
                select.and_where(col(alias, column).gt(physical_keys::uuid_bytes(&cursor.id)?));
            }
        }
        return Ok(());
    }
    let boundary = cursor
        .map(|c| -> ItemResult<_> {
            Ok((
                c.keys.as_slice(),
                col("i", "item_id").gt(physical_keys::uuid_bytes(&c.id)?),
            ))
        })
        .transpose()?;
    select.clear_order_by();
    ordered_terms(input, select, key, backend, &query.order, boundary)?;
    select.order_by(("i", "item_id"), Order::Asc);
    Ok(())
}

pub(in crate::items) fn ordered_terms<T: PageOrder>(
    input: &QuerySource,
    select: &mut SelectStatement,
    key: &ItemSpaceKey,
    backend: DbBackend,
    orders: &[T],
    saved: Option<(&[SortKey], Expr)>,
) -> ItemResult<()> {
    let mut prefix = Cond::all();
    let mut resume = Cond::any();
    for (index, order) in orders.iter().enumerate() {
        let (field, direction) = order.term();
        let key = match field {
            SortField::Title => col("i", "title_sort"),
            SortField::Time(path) | SortField::EdgeInteger(path) => {
                let (alias, owner) = match field {
                    SortField::EdgeInteger(_) => {
                        (format!("assertion_order_{index}"), OwnerRef::edge("e"))
                    }
                    _ => (format!("time_order_{index}"), OwnerRef::item("i")),
                };
                // Existing projection: at most one earliest valid i64 per owner/path.
                let matching = input.owner_match(&alias, &owner).add(
                    col(&alias, "path_id")
                        .eq(physical_keys::path_expr(input.dictionary_space(key), path)?),
                );
                let key = if input.uses_history() {
                    let head = input.version().change_head as i64;
                    let arm = |table: &str| {
                        Query::select()
                            .expr(col(&alias, "time_key"))
                            .from_as(Alias::new(table), Alias::new(&alias))
                            .cond_where(matching.clone())
                            .and_where(col(&alias, "valid_from").lte(head))
                            .to_owned()
                    };
                    let current = arm(QueryTable::Time.name());
                    let mut history = arm(&QueryTable::Time.history());
                    history
                        .and_where(col(&alias, "valid_to").gt(head))
                        .and_where(col(&alias, "input_epoch").eq(&input.version().epoch));
                    // Validity intervals are disjoint and stored time keys are
                    // non-null. Two missing scalar rows still produce NULL.
                    Func::coalesce([
                        Expr::SubQuery(None, Box::new(current.into())),
                        Expr::SubQuery(None, Box::new(history.into())),
                    ])
                    .into()
                } else {
                    select.join(
                        JoinType::LeftJoin,
                        input.table_as(QueryTable::Time, &alias),
                        matching,
                    );
                    col(&alias, "time_key")
                };
                select.order_by_expr(
                    Expr::case(key.clone().is_null(), 1_i32)
                        .finally(0_i32)
                        .into(),
                    Order::Asc,
                );
                key
            }
            SortField::Shuffle(seed) => shuffle_key(backend, seed)?,
        };
        select
            .expr_as(key.clone(), Alias::new(format!("{}_{index}", T::OUTPUT)))
            .order_by_expr(key.clone(), sql_direction(direction));
        if let Some((keys, _)) = &saved {
            let (equal, later) = boundary(&key, &keys[index], direction)?;
            resume = resume.add(prefix.clone().add(later));
            prefix = prefix.add(equal);
        }
    }
    if let Some((_, tie)) = saved {
        select.cond_where(resume.add(prefix.add(tie)));
    }
    Ok(())
}

pub(super) fn encode(
    binding: &str,
    query: &ItemQuery,
    row: &QueryResult,
    entry: &ItemEntry,
) -> ItemResult<String> {
    let mut keys = Vec::with_capacity(query.order.len().max(1));
    if query.order.is_empty() {
        keys.push(if matches!(query.scope, ItemQueryScope::Children { .. }) {
            SortKey::Position {
                position: entry
                    .edge
                    .as_ref()
                    .ok_or(ItemError::Schema)?
                    .position
                    .clone(),
            }
        } else {
            SortKey::Id
        });
    }
    keys.extend(row_keys(row, &query.order)?);
    let cursor = Cursor {
        version: CURSOR_VERSION,
        fingerprint: binding.to_owned(),
        id: entry
            .edge
            .as_ref()
            .map_or(&entry.item.id, |edge| &edge.id)
            .clone(),
        keys,
    };
    let encoded = serde_json::to_string(&cursor).map_err(|_| ItemError::InvalidPage)?;
    if encoded.len() > MAX_CURSOR_BYTES {
        return Err(ItemError::InvalidPage);
    }
    Ok(encoded)
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn retained_time_order_survives_changed_removed_and_added_values() {
        let store = Store::open("sqlite::memory:").await.unwrap();
        let space = ItemSpaceKey {
            app_id: "retained-time-order".into(),
            workspace_id: "lookup".into(),
        };
        let create = |title: &str, kind: &str, properties| ItemMutation::Create {
            temp_id: title.into(),
            kind: ItemContentKind::Metadata,
            types: vec![kind.into()],
            title: title.into(),
            properties: serde_json::from_value(properties).unwrap(),
            file: None,
        };
        let seed = store
            .item_mutate(
                &space,
                "seed",
                None,
                &[
                    create(
                        "rank-index",
                        PROPERTY_SCHEMA_TYPE,
                        json!({"definition": ItemPropertyDefinition {
                            name: "rank".into(),
                            value_index: true,
                            value_type: ItemSchemaValueType::Any,
                            cardinality: ItemSchemaCardinality::One,
                            ref_types: vec![],
                        }}),
                    ),
                    create("changed", "work", json!({"rank": 1})),
                    create("removed", "work", json!({"rank": 2})),
                    create("missing", "work", json!({})),
                ],
            )
            .await
            .unwrap();
        let retained = store.item_retain_current(&space, "reader").await.unwrap();
        let changes = [
            ("changed", Some(json!(10))),
            ("removed", None),
            ("missing", Some(json!(3))),
        ]
        .into_iter()
        .map(|(name, value)| ItemMutation::SetProperty {
            item: ItemRef::Id(seed.created_items[name].clone()),
            key: "rank".into(),
            value,
        })
        .collect::<Vec<_>>();
        store
            .item_mutate(&space, "change", None, &changes)
            .await
            .unwrap();
        for (direction, expected) in [
            (ItemSortDirection::Asc, ["changed", "removed", "missing"]),
            (ItemSortDirection::Desc, ["removed", "changed", "missing"]),
        ] {
            let query = ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemFilter {
                    types: vec!["work".into()],
                    properties: vec![],
                }
                .into(),
                // A secondary key exercises the canonical scalar lookup path.
                order: vec![
                    ItemQueryOrder::Time {
                        path: vec!["rank".into()],
                        direction,
                    },
                    ItemQueryOrder::Title {
                        direction: ItemSortDirection::Asc,
                    },
                ],
            };
            let mut after = String::new();
            for (index, title) in expected.into_iter().enumerate() {
                let page = store
                    .item_query_at(
                        &space,
                        &ItemReadPoint::Retained(retained.clone()),
                        &query,
                        &after,
                        1,
                    )
                    .await
                    .unwrap();
                assert_eq!(page.entries.len(), 1);
                assert_eq!(page.entries[0].item.title, title);
                assert_eq!(page.entries[0].item.file, None);
                assert_eq!(page.has_more, index < 2);
                after = page.through;
            }
            let end = store
                .item_query_at(
                    &space,
                    &ItemReadPoint::Retained(retained.clone()),
                    &query,
                    &after,
                    1,
                )
                .await
                .unwrap();
            assert!(end.entries.is_empty());
            assert!(!end.has_more);
        }
        store.item_release_retained(&retained).await.unwrap();
        store.close().await.unwrap();
    }
}
