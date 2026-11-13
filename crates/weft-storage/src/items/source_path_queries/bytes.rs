//! All path comparisons/slices are BLOB or bytea, independent of collation.
use super::*;

pub(super) fn length(value: Expr) -> Expr {
    Func::cust(Alias::new("length")).arg(value).into()
}

pub(super) fn slice(value: Expr, start: Expr, length: Option<Expr>) -> Expr {
    let mut args = vec![value, start];
    args.extend(length);
    Func::cust(Alias::new("substr")).args(args).into()
}

pub(super) fn find(value: Expr, needle: &[u8], backend: DbBackend) -> ItemResult<Expr> {
    Ok(match backend {
        DbBackend::Sqlite => Func::cust(Alias::new("instr"))
            .args([value, Expr::val(needle.to_vec())])
            .into(),
        // The ordinary bytea function takes (haystack, needle). PostgreSQL's
        // POSITION(needle IN haystack) syntax reverses these in its parser.
        // Qualifying the function avoids that SQL keyword production.
        DbBackend::Postgres => Func::cust(Alias::new("pg_catalog.position"))
            .args([value, Expr::val(needle.to_vec())])
            .into(),
        _ => return Err(ItemError::Schema),
    })
}

pub(super) fn text(value: Expr, backend: DbBackend) -> ItemResult<Expr> {
    Ok(match backend {
        DbBackend::Sqlite => value.cast_as(Alias::new("blob")),
        DbBackend::Postgres => Func::cust(Alias::new("convert_to"))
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
            let hex: Expr = Func::cust(Alias::new("encode"))
                .args([value, Expr::val("hex")])
                .into();
            let minimum = Expr::cust_with_expr("$1 COLLATE \"C\"", hex).min();
            Func::cust(Alias::new("decode"))
                .args([minimum, Expr::val("hex")])
                .into()
        }
        _ => return Err(ItemError::Schema),
    })
}

pub(super) fn valid(value: Expr, backend: DbBackend) -> ItemResult<Cond> {
    let first = slice(value.clone(), Expr::val(1_i32), Some(Expr::val(1_i32)));
    let last = slice(value.clone(), length(value.clone()), Some(Expr::val(1_i32)));
    let no_nul = find(value.clone(), b"\0", backend)?.eq(0_i32);
    let mut result = Cond::all()
        .add(length(value.clone()).gt(0_i32))
        .add(first.ne(b"/".to_vec()))
        .add(last.ne(b"/".to_vec()))
        .add(no_nul.clone())
        .add(value.clone().ne(b".".to_vec()))
        .add(value.clone().ne(b"..".to_vec()));
    for needle in [b"//".as_slice(), b"/./", b"/../"] {
        result = result.add(find(value.clone(), needle, backend)?.eq(0_i32));
    }
    for component in [b".".as_slice(), b".."] {
        let mut start = component.to_vec();
        start.push(b'/');
        let mut end = vec![b'/'];
        end.extend(component);
        let count = i32::try_from(start.len()).map_err(|_| ItemError::InvalidPage)?;
        result = result
            .add(slice(value.clone(), Expr::val(1_i32), Some(Expr::val(count))).ne(start))
            .add(slice(value.clone(), length(value.clone()).sub(count - 1), None).ne(end));
    }
    // String projections contain UTF-8. Guard PostgreSQL's NUL rejection inside
    // CASE, since WHERE expression evaluation order is deliberately unspecified.
    let safe: Expr = Expr::case(no_nul, value.clone())
        .finally(Expr::val(Vec::<u8>::new()))
        .into();
    let utf8: Expr = match backend {
        DbBackend::Sqlite => safe.cast_as(Alias::new("text")),
        DbBackend::Postgres => Func::cust(Alias::new("convert_from"))
            .args([safe, Expr::val("UTF8")])
            .into(),
        _ => return Err(ItemError::Schema),
    };
    let removed: Expr = Func::cust(Alias::new("replace"))
        .args([utf8, Expr::val("/"), Expr::val("")])
        .into();
    result = result.add(
        length(value)
            .sub(length(text(removed, backend)?))
            .lt(MAX_ITEM_SOURCE_PATH_DEPTH as i32),
    );
    Ok(result)
}

pub(super) fn prefix(query: &mut SelectStatement, prefix: &str) -> ItemResult<()> {
    if prefix.is_empty() {
        return Ok(());
    }
    // This is a candidate range only. The complete byte prefix is always
    // checked below, including bytes beyond the existing 64-byte value_key.
    let key = graph_index::key_prefix(prefix).to_vec();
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
    let n = i32::try_from(prefix.len()).map_err(|_| ItemError::Capacity)?;
    query
        .and_where(length(col("path_value", "value_data")).gt(n))
        .and_where(
            slice(
                col("path_value", "value_data"),
                Expr::val(1_i32),
                Some(Expr::val(n)),
            )
            .eq(prefix.as_bytes().to_vec()),
        );
    Ok(())
}
