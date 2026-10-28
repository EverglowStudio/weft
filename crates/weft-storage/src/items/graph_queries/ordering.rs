//! Byte-ordered keys and versioned, query-bound live keyset cursors.
use super::*;
use sea_orm::{
    QueryResult,
    sea_query::{Func, JoinType, extension::postgres::PgExpr},
};

const CURSOR_VERSION: u8 = 2;
const MAX_CURSOR_BYTES: usize = 4096;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Cursor {
    version: u8,
    fingerprint: String,
    id: String,
    key: SortKey,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum SortKey {
    Id,
    Position { position: String },
    Title { bytes: String },
    Time { bytes: Option<String> },
    Shuffle { bytes: String },
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    bytes
        .iter()
        .flat_map(|byte| {
            [
                DIGITS[(byte >> 4) as usize] as char,
                DIGITS[(byte & 15) as usize] as char,
            ]
        })
        .collect()
}

fn unhex(value: &str) -> ItemResult<Vec<u8>> {
    if value.len() % 2 != 0
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(ItemError::InvalidPage);
    }
    value
        .as_bytes()
        .chunks_exact(2)
        .map(|pair| {
            let digit = |byte: u8| {
                if byte <= b'9' {
                    byte - b'0'
                } else {
                    byte - b'a' + 10
                }
            };
            Ok((digit(pair[0]) << 4) | digit(pair[1]))
        })
        .collect()
}

fn time_key(value: &str) -> ItemResult<Vec<u8>> {
    let bytes = unhex(value)?;
    if bytes.len() != 17
        || bytes[0] != b'0'
        || !bytes
            .iter()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(byte))
    {
        return Err(ItemError::InvalidPage);
    }
    Ok(bytes)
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
    match (&query.order, &query.scope, &cursor.key) {
        (
            ItemQueryOrder::ScopeDefault,
            ItemQueryScope::Children { .. },
            SortKey::Position { position },
        ) => {
            crdt::position(position)?;
        }
        (ItemQueryOrder::ScopeDefault, scope, SortKey::Id)
            if !matches!(scope, ItemQueryScope::Children { .. }) => {}
        (ItemQueryOrder::Title { .. }, _, SortKey::Title { bytes }) => {
            let bytes = unhex(bytes)?;
            let title = std::str::from_utf8(&bytes).map_err(|_| ItemError::InvalidPage)?;
            crdt::validate_text(title, MAX_ITEM_TITLE_BYTES).map_err(|_| ItemError::InvalidPage)?;
        }
        (ItemQueryOrder::Time { .. }, _, SortKey::Time { bytes }) => {
            if let Some(bytes) = bytes {
                time_key(bytes)?;
            }
        }
        (ItemQueryOrder::Shuffle { .. }, _, SortKey::Shuffle { bytes })
            if unhex(bytes)?.len() == 16 => {}
        _ => return Err(ItemError::InvalidPage),
    }
    Ok(Some(cursor))
}

fn shuffle_key(backend: DbBackend, seed: u64) -> ItemResult<Expr> {
    let seed = format!("{seed:016x}");
    Ok(match backend {
        DbBackend::Sqlite => Func::cust(Alias::new("weft_item_shuffle"))
            .args([Expr::val(seed), col("i", "item_id")])
            .into(),
        DbBackend::Postgres => {
            let input =
                Expr::val(format!("weft-item-shuffle-v1:{seed}:")).concatenate(col("i", "item_id"));
            let digest = Func::cust(Alias::new("md5")).arg(input);
            Func::cust(Alias::new("decode"))
                .args([Expr::from(digest), Expr::val("hex")])
                .into()
        }
        _ => return Err(ItemError::Schema),
    })
}

fn sql_direction(direction: ItemSortDirection) -> Order {
    match direction {
        ItemSortDirection::Asc => Order::Asc,
        ItemSortDirection::Desc => Order::Desc,
    }
}

fn seek(key: Expr, bytes: Vec<u8>, direction: ItemSortDirection, id: &str) -> Cond {
    Cond::any()
        .add(match direction {
            ItemSortDirection::Asc => key.clone().gt(bytes.clone()),
            ItemSortDirection::Desc => key.clone().lt(bytes.clone()),
        })
        .add(
            Cond::all()
                .add(key.eq(bytes))
                .add(col("i", "item_id").gt(id)),
        )
}

pub(super) fn apply(
    select: &mut SelectStatement,
    query: &ItemQuery,
    backend: DbBackend,
    cursor: Option<&Cursor>,
    has_candidate: bool,
) -> ItemResult<()> {
    if query.order == ItemQueryOrder::ScopeDefault {
        if let Some(cursor) = cursor {
            if let SortKey::Position { position } = &cursor.key {
                let position = crdt::position(position)?.as_bytes().to_vec();
                let id = crdt::node_id(&cursor.id).map_err(|_| ItemError::InvalidPage)?;
                select
                    .and_where(col("e", "position").gte(position.clone()))
                    .cond_where(
                        Cond::any()
                            .add(col("e", "position").gt(position.clone()))
                            .add(
                                Cond::all()
                                    .add(col("e", "position").eq(position))
                                    .add(col("e", "edge_sort").gt(crdt::edge_sort(id))),
                            ),
                    );
            } else {
                let (alias, column) = if matches!(query.scope, ItemQueryScope::Parents { .. }) {
                    ("e", "edge_id")
                } else if has_candidate {
                    ("candidate", "owner_id")
                } else {
                    ("i", "item_id")
                };
                select.and_where(col(alias, column).gt(&cursor.id));
            }
        }
        return Ok(());
    }
    select.clear_order_by();
    let (key, direction) = match &query.order {
        ItemQueryOrder::Title { direction } => (col("i", "title_sort"), *direction),
        ItemQueryOrder::Time { path, direction } => {
            let path_json = serde_json::to_string(path).map_err(|_| ItemError::InvalidPage)?;
            // This projection has at most one row per owner/path and already
            // retains the earliest valid i64 value. Missing keys stay last.
            select.join_as(
                JoinType::LeftJoin,
                Alias::new("weft_item_time"),
                Alias::new("time_order"),
                Cond::all()
                    .add(col("time_order", "app_id").eq(col("i", "app_id")))
                    .add(col("time_order", "workspace_id").eq(col("i", "workspace_id")))
                    .add(col("time_order", "owner_kind").eq("item"))
                    .add(col("time_order", "owner_id").eq(col("i", "item_id")))
                    .add(col("time_order", "path_key").eq(graph_index::path_key(path)?))
                    .add(col("time_order", "path").eq(path_json)),
            );
            let key = col("time_order", "time_key");
            select.order_by_expr(
                Expr::case(key.clone().is_null(), 1_i32)
                    .finally(0_i32)
                    .into(),
                Order::Asc,
            );
            (key, *direction)
        }
        ItemQueryOrder::Shuffle { seed } => (shuffle_key(backend, *seed)?, ItemSortDirection::Asc),
        ItemQueryOrder::ScopeDefault => return Err(ItemError::InvalidPage),
    };
    select
        .expr_as(key.clone(), Alias::new("query_sort_key"))
        .order_by_expr(key.clone(), sql_direction(direction))
        .order_by((Alias::new("i"), Alias::new("item_id")), Order::Asc);
    if let Some(cursor) = cursor {
        match &cursor.key {
            SortKey::Title { bytes } | SortKey::Shuffle { bytes } => {
                select.cond_where(seek(key, unhex(bytes)?, direction, &cursor.id));
            }
            SortKey::Time { bytes: Some(bytes) } => {
                select.cond_where(
                    seek(key.clone(), time_key(bytes)?, direction, &cursor.id).add(key.is_null()),
                );
            }
            SortKey::Time { bytes: None } => {
                select
                    .and_where(key.is_null())
                    .and_where(col("i", "item_id").gt(&cursor.id));
            }
            _ => return Err(ItemError::InvalidPage),
        }
    }
    Ok(())
}

pub(super) fn encode(
    binding: &str,
    query: &ItemQuery,
    row: &QueryResult,
    entry: &ItemEntry,
) -> ItemResult<String> {
    let key = match &query.order {
        ItemQueryOrder::ScopeDefault if matches!(query.scope, ItemQueryScope::Children { .. }) => {
            SortKey::Position {
                position: entry
                    .edge
                    .as_ref()
                    .ok_or(ItemError::Schema)?
                    .position
                    .clone(),
            }
        }
        ItemQueryOrder::ScopeDefault => SortKey::Id,
        ItemQueryOrder::Title { .. } => SortKey::Title {
            bytes: hex(&row.try_get::<Vec<u8>>("", "query_sort_key")?),
        },
        ItemQueryOrder::Time { .. } => SortKey::Time {
            bytes: row
                .try_get::<Option<Vec<u8>>>("", "query_sort_key")?
                .map(|bytes| hex(&bytes)),
        },
        ItemQueryOrder::Shuffle { .. } => SortKey::Shuffle {
            bytes: hex(&row.try_get::<Vec<u8>>("", "query_sort_key")?),
        },
    };
    let cursor = Cursor {
        version: CURSOR_VERSION,
        fingerprint: binding.to_owned(),
        id: entry
            .edge
            .as_ref()
            .map_or(&entry.item.id, |edge| &edge.id)
            .clone(),
        key,
    };
    let encoded = serde_json::to_string(&cursor).map_err(|_| ItemError::InvalidPage)?;
    if encoded.len() > MAX_CURSOR_BYTES {
        return Err(ItemError::InvalidPage);
    }
    Ok(encoded)
}
