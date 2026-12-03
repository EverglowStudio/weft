//! All path comparisons/slices are BLOB or bytea, independent of collation.
use super::*;

pub(super) fn length(value: Expr) -> Expr {
    Func::cust("length").arg(value).into()
}

pub(super) fn slice(value: Expr, start: Expr, length: Option<Expr>) -> Expr {
    let mut args = vec![value, start];
    args.extend(length);
    Func::cust("substr").args(args).into()
}

pub(super) fn find(value: Expr, needle: &[u8], backend: DbBackend) -> ItemResult<Expr> {
    // The ordinary Postgres bytea function takes (haystack, needle).
    let name = match backend {
        DbBackend::Sqlite => "instr",
        DbBackend::Postgres => "pg_catalog.position",
        _ => return Err(ItemError::Schema),
    };
    Ok(Func::cust(Alias::new(name))
        .args([value, Expr::val(needle.to_vec())])
        .into())
}

pub(super) fn text(value: Expr, backend: DbBackend) -> ItemResult<Expr> {
    Ok(match backend {
        DbBackend::Sqlite => value.cast_as("blob"),
        DbBackend::Postgres => Func::cust("convert_to")
            .args([value, Expr::val("UTF8")])
            .into(),
        _ => return Err(ItemError::Schema),
    })
}

pub(super) fn component(tail: Expr, backend: DbBackend) -> ItemResult<(Expr, Expr)> {
    let separator = find(tail.clone(), b"/", backend)?;
    let component = Expr::case(
        separator.clone().gt(0_i32),
        slice(
            tail.clone(),
            Expr::val(1_i32),
            Some(separator.clone().sub(1_i32)),
        ),
    )
    .finally(tail)
    .into();
    Ok((component, separator))
}

pub(super) fn minimum_uuid(value: Expr, backend: DbBackend) -> ItemResult<Expr> {
    Ok(match backend {
        DbBackend::Sqlite => value.min(),
        // PostgreSQL has no MIN(bytea). Fixed-width hexadecimal in C collation
        // has the same order as the complete UUID bytes, without truncation.
        DbBackend::Postgres => {
            let hex: Expr = Func::cust("encode").args([value, Expr::val("hex")]).into();
            let minimum = Expr::cust_with_expr("$1 COLLATE \"C\"", hex).min();
            Func::cust("decode")
                .args([minimum, Expr::val("hex")])
                .into()
        }
        _ => return Err(ItemError::Schema),
    })
}

pub(super) fn valid(value: Expr, backend: DbBackend) -> ItemResult<Cond> {
    // Whole path components, including both boundaries, can be checked with
    // the same three byte sequences. SQLite concatenation needs its BLOB cast.
    let slash = Expr::val(b"/".to_vec());
    let concat = sea_orm::sea_query::BinOper::Custom("||");
    let padded = slash
        .clone()
        .binary(concat, value.clone())
        .binary(concat, slash);
    let padded = if backend == DbBackend::Sqlite {
        padded.cast_as("blob")
    } else {
        padded
    };
    let no_nul = find(value.clone(), b"\0", backend)?.eq(0_i32);
    let mut result = Cond::all().add(no_nul.clone());
    for forbidden in [b"//".as_slice(), b"/./", b"/../"] {
        result = result.add(find(padded.clone(), forbidden, backend)?.eq(0_i32));
    }
    // String projections contain UTF-8. Guard PostgreSQL's NUL rejection inside
    // CASE, since WHERE expression evaluation order is deliberately unspecified.
    let safe: Expr = Expr::case(no_nul, value.clone())
        .finally(Expr::val(Vec::<u8>::new()))
        .into();
    let utf8: Expr = match backend {
        DbBackend::Sqlite => safe.cast_as("text"),
        DbBackend::Postgres => Func::cust("convert_from")
            .args([safe, Expr::val("UTF8")])
            .into(),
        _ => return Err(ItemError::Schema),
    };
    let removed: Expr = Func::cust("replace")
        .args([utf8, Expr::val("/"), Expr::val("")])
        .into();
    result = result.add(
        length(value)
            .sub(length(text(removed, backend)?))
            .lt(MAX_ITEM_SOURCE_PATH_DEPTH as i32),
    );
    Ok(result)
}

pub(super) fn prefix_key(query: &mut SelectStatement, prefix: &str) -> ItemResult<()> {
    if prefix.is_empty() {
        return Ok(());
    }
    // This is a candidate range only. The complete byte prefix is always
    // checked below, including bytes beyond the existing 64-byte value_key.
    let key = prefix.as_bytes()[..prefix.len().min(64)].to_vec();
    if key.len() == 64 {
        query.and_where(col("path_value", "value_key").eq(key));
    } else {
        let mut upper = key.clone();
        let tail = upper.last_mut().ok_or(ItemError::InvalidPage)?;
        *tail = tail.checked_add(1).ok_or(ItemError::InvalidPage)?;
        query
            .and_where(col("path_value", "value_key").gte(key))
            .and_where(col("path_value", "value_key").lt(upper));
    }
    Ok(())
}

pub(super) fn prefix(
    query: &mut SelectStatement,
    prefix: &str,
    backend: DbBackend,
) -> ItemResult<()> {
    if prefix.is_empty() {
        return Ok(());
    }
    prefix_key(query, prefix)?;
    let n = i32::try_from(prefix.len()).map_err(|_| ItemError::Capacity)?;
    let path = eav::text_bytes(backend, "path_value");
    query
        .and_where(length(path.clone()).gt(n))
        .and_where(slice(path, Expr::val(1), Some(Expr::val(n))).eq(prefix.as_bytes().to_vec()));
    Ok(())
}
