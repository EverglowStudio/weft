//! Byte-exact last-component predicates over existing Property EAV rows.
use super::{ItemError, ItemResult, physical_keys, query_source::QuerySource};
use sea_orm::{
    DbBackend,
    sea_query::{Alias, Cond, Expr, ExprTrait, Func},
};

const KEY_BYTES: usize = 64;

fn call(name: &str, args: impl IntoIterator<Item = Expr>) -> Expr {
    Func::cust(Alias::new(name)).args(args).into()
}

/// SQLite counts UTF-8 characters before casting the result back to bytes.
/// PostgreSQL's immutable escape encoding preserves slash boundaries while
/// safely representing Unicode, backslashes and NUL without convert_from.
pub(super) fn leaf(backend: DbBackend, value_data: Expr) -> Expr {
    let raw = match backend {
        DbBackend::Postgres => call(
            "encode",
            [value_data.clone(), Expr::Constant("escape".into())],
        ),
        DbBackend::Sqlite => value_data.clone().cast_as("TEXT"),
        _ => unreachable!("path-leaf expressions require SQLite or PostgreSQL"),
    };
    // Removing every non-slash character from the end leaves the last slash.
    // No slash means an empty prefix; a trailing slash means an empty leaf.
    let non_slash = call(
        "replace",
        [
            raw.clone(),
            Expr::Constant("/".into()),
            Expr::Constant("".into()),
        ],
    );
    let start =
        call("length", [call("rtrim", [raw.clone(), non_slash])]).add(Expr::Constant(1_i32.into()));
    let has_no_slash = match backend {
        DbBackend::Postgres => call(
            "pg_catalog.position",
            [value_data.clone(), Expr::Constant(vec![b'/'].into())],
        ),
        DbBackend::Sqlite => call(
            "instr",
            [
                value_data.clone(),
                Expr::Constant("/".into()).cast_as("BLOB"),
            ],
        ),
        _ => unreachable!("path-leaf expressions require SQLite or PostgreSQL"),
    }
    .eq(Expr::Constant(0_i32.into()));
    let slow = match backend {
        // The ordinary substring(text, start) call is the same immutable
        // operation as SQL's substring(text FROM start) spelling.
        DbBackend::Postgres => call(
            "decode",
            [
                call("substring", [raw, start]),
                Expr::Constant("escape".into()),
            ],
        ),
        DbBackend::Sqlite => call("substr", [raw, start]).cast_as("BLOB"),
        _ => unreachable!("path-leaf expressions require SQLite or PostgreSQL"),
    };
    Expr::case(has_no_slash, value_data).finally(slow).into()
}

/// DDL and prepared queries must use the same expression, including literals.
/// Slice the native BLOB/bytea, so 64 means bytes even inside a UTF-8 sequence.
pub(super) fn index_key(backend: DbBackend, value_data: Expr) -> Expr {
    let key = call(
        if backend == DbBackend::Postgres {
            "substring"
        } else {
            "substr"
        },
        [
            leaf(backend, value_data),
            Expr::Constant(1_i32.into()),
            Expr::Constant((KEY_BYTES as i32).into()),
        ],
    );
    if backend == DbBackend::Sqlite {
        // SQLite's BLOB substr returns NULL for an empty BLOB. Empty leaves
        // still have a byte-exact key; keep this identical in DDL and queries.
        call("coalesce", [key, Expr::Constant("".into()).cast_as("BLOB")])
    } else {
        key
    }
}

fn successor(bytes: &[u8]) -> Option<Vec<u8>> {
    let mut next = bytes.to_vec();
    while let Some(last) = next.pop() {
        if last != u8::MAX {
            next.push(last + 1);
            return Some(next);
        }
    }
    None
}

/// Match a Property alias. The caller supplies its space/owner constraints and
/// uses this complete condition before applying any candidate or page limit.
/// NUL-containing stored paths are excluded on both backends: SQLite's TEXT
/// length/substr truncate at NUL. Backslash is an ordinary filename character.
pub(super) fn condition(
    input: &QuerySource,
    alias: &str,
    path: &[String],
    value: &str,
    prefix: bool,
    space: Expr,
) -> ItemResult<Cond> {
    if path.is_empty() || (prefix && value.is_empty()) || value.contains(['/', '\0']) {
        return Err(ItemError::InvalidPage);
    }
    let backend = input.backend();
    if !matches!(backend, DbBackend::Sqlite | DbBackend::Postgres) {
        return Err(ItemError::Schema);
    }
    let column = |name: &str| Expr::col((Alias::new(alias), Alias::new(name)));
    let data = super::eav::text_bytes(backend, alias);
    let key = column("leaf_key");
    let full = leaf(backend, data.clone());
    let bytes = value.as_bytes();
    let key_bytes = bytes[..bytes.len().min(KEY_BYTES)].to_vec();
    let no_nul = call(
        if backend == DbBackend::Postgres {
            // pg_proc's bytea overload calls byteapos(haystack, needle).
            // Func::Custom writes this name verbatim; qualifying it avoids the
            // special POSITION(needle IN haystack) parser production.
            "pg_catalog.position"
        } else {
            "instr"
        },
        [data, Expr::Constant(vec![0_u8].into())],
    )
    .eq(Expr::Constant(0_i32.into()));
    let mut result = Cond::all()
        .add(column("path_id").eq(physical_keys::path_expr(space, path)?))
        .add(no_nul);
    let seek = |condition: Expr| {
        if backend == DbBackend::Sqlite {
            call("unlikely", [condition])
        } else {
            condition
        }
    };
    if !prefix {
        return Ok(result
            .add(seek(key.eq(key_bytes)))
            .add(full.eq(bytes.to_vec())));
    }
    // A nonempty UTF-8 value always has a finite byte successor.
    let upper = successor(bytes).ok_or(ItemError::InvalidPage)?;
    if bytes.len() < KEY_BYTES {
        result = result
            .add(seek(key.clone().gte(key_bytes)))
            .add(seek(key.lt(upper.clone())));
    } else {
        result = result.add(seek(key.eq(key_bytes)));
    }
    Ok(result
        .add(full.clone().gte(bytes.to_vec()))
        .add(full.lt(upper)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use sea_orm::sea_query::{PostgresQueryBuilder, Query, SqliteQueryBuilder, Value};

    #[test]
    fn immutable_byte_expressions_keep_constants_out_of_bindings() {
        for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
            let expression = index_key(backend, Expr::col(Alias::new("value_data")));
            let select = Query::select().expr(expression).to_owned();
            let (sql, values) = match backend {
                DbBackend::Sqlite => select.build(SqliteQueryBuilder),
                DbBackend::Postgres => select.build(PostgresQueryBuilder),
                _ => unreachable!(),
            };
            assert!(values.0.is_empty(), "{sql}");
            assert!(sql.contains(" + 1"), "{sql}");
            assert!(sql.contains(", 1, 64)"), "{sql}");
            assert!(sql.contains(", '/', '')"), "{sql}");
            match backend {
                DbBackend::Sqlite => {
                    assert!(sql.starts_with("SELECT coalesce(substr("), "{sql}");
                    assert!(sql.ends_with(", CAST('' AS BLOB))"), "{sql}");
                    assert!(sql.contains("CAST(\"value_data\" AS TEXT)"), "{sql}");
                    assert!(sql.contains("AS BLOB)"), "{sql}");
                }
                DbBackend::Postgres => {
                    assert!(sql.ends_with(", 1, 64)"), "{sql}");
                    assert!(sql.contains("encode(\"value_data\", 'escape')"), "{sql}");
                    assert!(sql.contains("decode(substring("), "{sql}");
                    assert!(!sql.contains("convert_"), "{sql}");
                }
                _ => unreachable!(),
            }
        }
    }

    #[test]
    fn key_ranges_keep_complete_values_and_byte_boundaries() {
        for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
            for value in ["".into(), "a\\z".into(), "界".repeat(21), "界".repeat(22)] {
                for prefix in [false, true] {
                    if prefix && value.is_empty() {
                        continue;
                    }
                    let cond = condition(
                        &QuerySource::current_for_backend(backend),
                        "p",
                        &["path".into()],
                        &value,
                        prefix,
                        Expr::Constant(1_i64.into()),
                    )
                    .unwrap();
                    let select = Query::select()
                        .expr(Expr::Constant(1_i32.into()))
                        .from_as(Alias::new("weft_item_eav_str"), Alias::new("p"))
                        .cond_where(cond)
                        .limit(1)
                        .to_owned();
                    let (sql, values) = match backend {
                        DbBackend::Sqlite => select.build(SqliteQueryBuilder),
                        DbBackend::Postgres => select.build(PostgresQueryBuilder),
                        _ => unreachable!(),
                    };
                    let bytes: Vec<_> = values
                        .0
                        .iter()
                        .filter_map(|value| match value {
                            Value::Bytes(Some(value)) => Some(value.as_slice()),
                            _ => None,
                        })
                        .collect();
                    assert!(bytes.contains(&value.as_bytes()), "{sql}");
                    assert!(
                        bytes.contains(&&value.as_bytes()[..value.len().min(KEY_BYTES)]),
                        "{sql}"
                    );
                    assert_eq!(
                        sql.matches(" >= ").count(),
                        usize::from(prefix) * if value.len() < KEY_BYTES { 2 } else { 1 },
                        "{sql}"
                    );
                    assert_eq!(
                        sql.matches(" < ").count(),
                        usize::from(prefix) * if value.len() < KEY_BYTES { 2 } else { 1 },
                        "{sql}"
                    );
                    assert!(sql.find("WHERE").unwrap() < sql.find("LIMIT").unwrap());
                    if backend == DbBackend::Postgres {
                        assert!(
                            sql.contains(
                                "pg_catalog.position(\"p\".\"value_key\" || \"p\".\"value_rest\", "
                            ),
                            "{sql}"
                        );
                        assert!(!sql.contains("\"pg_catalog.position\""), "{sql}");
                    }
                }
            }
        }
        assert_eq!(successor(&[0x12, 0xff, 0xff]), Some(vec![0x13]));
        assert_eq!(successor(&[0xff]), None);
        assert!(
            condition(
                &QuerySource::current(),
                "p",
                &["path".into()],
                "a\0b",
                false,
                1_i64.into()
            )
            .is_err()
        );
        assert!(
            condition(
                &QuerySource::current(),
                "p",
                &["path".into()],
                "",
                true,
                1_i64.into()
            )
            .is_err()
        );
    }
}
