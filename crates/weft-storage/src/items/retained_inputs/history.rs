//! Before-images are inserted in the organization apply transaction, never after commit.
use super::*;
use sea_orm::sea_query::Order;

fn epoch(key: &ItemSpaceKey) -> Expr {
    let select = Query::select()
        .column(Alias::new("epoch"))
        .from(Alias::new("weft_item_space"))
        .cond_where(scope(key))
        .to_owned();
    Expr::SubQuery(None, Box::new(select.into()))
}

/// Indexed retainer coverage. Multiple owners at one head share one before-image.
fn coverage(key: &ItemSpaceKey, table: &str, end: Expr, epoch: Expr) -> SelectStatement {
    Query::select()
        .expr(Expr::val(1))
        .from_as(Alias::new(OWNERS), Alias::new("pin"))
        .and_where(field("pin", "app_id").eq(&key.app_id))
        .and_where(field("pin", "workspace_id").eq(&key.workspace_id))
        .and_where(field("pin", "epoch").eq(epoch))
        .and_where(field("pin", "change_head").gte(field(table, "valid_from")))
        .and_where(field("pin", "change_head").lt(end))
        .to_owned()
}

/// Text is charged at four bytes per character; binary lengths are exact.
/// Fixed fields and per-row overhead are charged independently of SQL page layout.
/// Local keys do not reduce the logical charge of the original UUID projection.
fn charge(table: QueryTable) -> Expr {
    table
        .columns()
        .iter()
        .filter(|name| **name != "local_id")
        .fold(Expr::val(128_i64), |total, name| {
            let bytes = if matches!(*name, "owner_key" | "owner_kind") {
                // UUID owners and the four-character item/edge discriminator
                // each retain their original sixteen-byte logical charge.
                Expr::val(16_i64)
            } else if schema::integer(name) || schema::boolean(name) || *name == "value_real" {
                Expr::val(8_i64)
            } else if schema::binary(name) {
                Expr::from(Func::cust(Alias::new("length")).arg(col(name))).if_null(0_i64)
            } else {
                Expr::from(Func::char_length(col(name)))
                    .if_null(0_i64)
                    .mul(4_i64)
            };
            total.add(bytes)
        })
}

fn eligible(key: &ItemSpaceKey, table: QueryTable, owner: Cond, next: i64) -> SelectStatement {
    let mut present = Query::select();
    present
        .expr(Expr::val(1))
        .from_as(Alias::new(table.history()), Alias::new("saved"));
    for name in table.primary().iter().copied().chain(["valid_from"]) {
        present.and_where(field("saved", name).eq(field(table.name(), name)));
    }
    present.and_where(field("saved", "input_epoch").eq(epoch(key)));
    Query::select()
        .from(Alias::new(table.name()))
        .cond_where(physical_keys::scope(key, table.name()))
        .cond_where(owner)
        .and_where(col("valid_from").lt(next))
        .and_where(Expr::exists(coverage(
            key,
            table.name(),
            next.into(),
            epoch(key),
        )))
        .and_where(Expr::not_exists(present))
        .to_owned()
}

async fn ensure_budget(tx: &DatabaseTransaction, key: &ItemSpaceKey) -> ItemResult<()> {
    let insert = Query::insert()
        .into_table(Alias::new(BUDGET))
        .columns(["app_id", "workspace_id", "history_rows", "history_bytes"].map(Alias::new))
        .values_panic([
            key.app_id.clone().into(),
            key.workspace_id.clone().into(),
            0_i64.into(),
            0_i64.into(),
        ])
        .on_conflict(
            OnConflict::columns([Alias::new("app_id"), Alias::new("workspace_id")])
                .do_nothing()
                .to_owned(),
        )
        .to_owned();
    db!(tx.execute(&insert))?;
    Ok(())
}

/// Capture only intervals currently owned by a retained input. An already-stamped
/// row at `next` cannot expose an intermediate flush as committed history.
pub(in crate::items) async fn capture(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    table: QueryTable,
    owner: Cond,
    next: i64,
) -> ItemResult<()> {
    if next < 0 {
        return Err(ItemError::Schema);
    }
    let selected = eligible(key, table, owner, next);
    let bytes = charge(table);
    let mut totals = selected.clone();
    totals
        .expr_as(Expr::val(1_i64).count(), Alias::new("n"))
        .expr_as(
            bytes
                .clone()
                .sum()
                .if_null(0_i64)
                .cast_as(Alias::new("bigint")),
            Alias::new("bytes"),
        );
    let totals = db!(tx.query_one(&totals))?.ok_or(ItemError::Schema)?;
    let n: i64 = totals.try_get("", "n")?;
    let charged: i64 = totals.try_get("", "bytes")?;
    if n == 0 {
        return Ok(());
    }
    if n < 0 || charged < 0 {
        return Err(ItemError::Schema);
    }
    if n > MAX_RETAINED_ITEM_ROWS as i64 || charged > MAX_RETAINED_ITEM_BYTES as i64 {
        return Err(capacity("history"));
    }
    ensure_budget(tx, key).await?;
    // This update is checked before copying or changing current rows. The outer
    // apply rolls back this reservation and all preceding captures on any error.
    let reserve = Query::update()
        .table(Alias::new(BUDGET))
        .value(Alias::new("history_rows"), col("history_rows").add(n))
        .value(
            Alias::new("history_bytes"),
            col("history_bytes").add(charged),
        )
        .cond_where(scope(key))
        .and_where(col("history_rows").lte(MAX_RETAINED_ITEM_ROWS as i64 - n))
        .and_where(col("history_bytes").lte(MAX_RETAINED_ITEM_BYTES as i64 - charged))
        .to_owned();
    if db!(tx.execute(&reserve))?.rows_affected() != 1 {
        return Err(capacity("history"));
    }
    let mut selected = selected;
    selected
        .columns(table.columns().iter().map(|name| Alias::new(*name)))
        .expr(epoch(key))
        .expr(Expr::val(next))
        .expr(bytes);
    let mut insert = Query::insert();
    insert
        .into_table(Alias::new(table.history()))
        .columns(
            table
                .columns()
                .iter()
                .copied()
                .chain(["input_epoch", "valid_to", "history_bytes"])
                .map(Alias::new),
        )
        .select_from(selected)
        .map_err(|_| ItemError::Schema)?;
    if db!(tx.execute(&insert))?.rows_affected() != n as u64 {
        return Err(ItemError::Schema);
    }
    Ok(())
}

fn retired(key: &ItemSpaceKey, table: QueryTable) -> SelectStatement {
    let name = table.history();
    Query::select()
        .from(Alias::new(&name))
        .cond_where(physical_keys::scope(key, &name))
        .and_where(Expr::not_exists(coverage(
            key,
            &name,
            field(&name, "valid_to"),
            field(&name, "input_epoch"),
        )))
        .to_owned()
}

pub(super) async fn prune(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    limit: u32,
) -> ItemResult<RetainedInputPrunePage> {
    let mut result = RetainedInputPrunePage {
        removed_rows: 0,
        removed_bytes: 0,
        has_more: false,
    };
    for table in QueryTable::ALL {
        if result.removed_rows == limit {
            break;
        }
        let mut query = retired(key, table);
        query
            .columns(
                table
                    .primary()
                    .iter()
                    .copied()
                    .chain(["input_epoch", "valid_from", "history_bytes"])
                    .map(Alias::new),
            )
            .order_by(Alias::new("valid_to"), Order::Asc);
        for name in table
            .primary()
            .iter()
            .copied()
            .chain(["input_epoch", "valid_from"])
        {
            query.order_by(Alias::new(name), Order::Asc);
        }
        query.limit(u64::from(limit - result.removed_rows));
        for row in db!(tx.query_all(&query))? {
            let mut identity = Cond::all();
            for name in table.primary().iter().copied().chain(["input_epoch"]) {
                identity = identity.add(if schema::binary(name) {
                    col(name).eq(row.try_get::<Vec<u8>>("", name)?)
                } else if name == "value_real" {
                    col(name).eq(row.try_get::<f64>("", name)?)
                } else if schema::integer(name) {
                    col(name).eq(row.try_get::<i64>("", name)?)
                } else {
                    col(name).eq(row.try_get::<String>("", name)?)
                });
            }
            identity = identity.add(col("valid_from").eq(row.try_get::<i64>("", "valid_from")?));
            let bytes = u64::try_from(row.try_get::<i64>("", "history_bytes")?)
                .map_err(|_| ItemError::Schema)?;
            let delete = Query::delete()
                .from_table(Alias::new(table.history()))
                .cond_where(identity)
                .to_owned();
            if db!(tx.execute(&delete))?.rows_affected() != 1 {
                return Err(ItemError::Schema);
            }
            result.removed_rows += 1;
            result.removed_bytes = result
                .removed_bytes
                .checked_add(bytes)
                .ok_or(ItemError::Schema)?;
        }
    }
    if result.removed_rows != 0 {
        let bytes = i64::try_from(result.removed_bytes).map_err(|_| ItemError::Schema)?;
        let rows = i64::from(result.removed_rows);
        let debit = Query::update()
            .table(Alias::new(BUDGET))
            .value(Alias::new("history_rows"), col("history_rows").sub(rows))
            .value(Alias::new("history_bytes"), col("history_bytes").sub(bytes))
            .cond_where(scope(key))
            .and_where(col("history_rows").gte(rows))
            .and_where(col("history_bytes").gte(bytes))
            .to_owned();
        if db!(tx.execute(&debit))?.rows_affected() != 1 {
            return Err(ItemError::Schema);
        }
    }
    for table in QueryTable::ALL {
        let mut query = retired(key, table);
        query.expr(Expr::val(1)).limit(1);
        if db!(tx.query_one(&query))?.is_some() {
            result.has_more = true;
            break;
        }
    }
    Ok(result)
}
