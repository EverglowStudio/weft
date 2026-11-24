//! New-format history tables. No migration or implicit repair of an existing layout.
use super::*;
use sea_orm::sea_query::{ColumnDef, Index, Table};

pub(super) fn binary(name: &str) -> bool {
    matches!(
        name,
        "item_id"
            | "edge_id"
            | "parent_id"
            | "child_id"
            | "target_id"
            | "title_sort"
            | "position"
            | "entry_id"
            | "value_key"
            | "value_hash"
            | "value_data"
    )
}

pub(super) fn integer(name: &str) -> bool {
    matches!(
        name,
        "space_id"
            | "local_id"
            | "parent_key"
            | "child_key"
            | "owner_key"
            | "owner_kind"
            | "type_id"
            | "relation_id"
            | "property_id"
            | "path_id"
            | "name_id"
            | "file_size"
            | "projected_bytes"
            | "valid_from"
            | "valid_to"
            | "history_bytes"
            | "history_rows"
            | "change_head"
            | "time_key"
    )
}

pub(super) fn boolean(name: &str) -> bool {
    matches!(name, "alive" | "active")
}

pub(super) fn nullable(name: &str) -> bool {
    matches!(name, "file_hash" | "file_size" | "media_type" | "body_ref")
}

pub(in crate::items) async fn create_schema(tx: &DatabaseTransaction) -> ItemResult<()> {
    let collation = if tx.get_database_backend() == DbBackend::Postgres {
        "COLLATE \"C\""
    } else {
        "COLLATE BINARY"
    };
    let make_column = |name: &str| {
        let mut column = ColumnDef::new(Alias::new(name));
        if binary(name) {
            column.blob();
        } else if integer(name) {
            column.big_integer();
        } else if boolean(name) {
            column.boolean();
        } else {
            column.text().extra(collation);
        }
        if matches!(
            name,
            "item_id" | "edge_id" | "parent_id" | "child_id" | "target_id"
        ) {
            column.check(physical_keys::uuid_check(
                tx.get_database_backend(),
                col(name),
            ));
        }
        if matches!(name, "local_id" | "owner_key" | "parent_key" | "child_key") {
            column.check(col(name).gt(0_i64));
        }
        if name == "owner_kind" {
            column.check(col(name).is_in([
                physical_keys::OwnerKind::Item.as_i64(),
                physical_keys::OwnerKind::Edge.as_i64(),
            ]));
        }
        if !nullable(name) {
            column.not_null();
        }
        column
    };
    for (table, columns, primary) in [
        (
            OWNERS,
            &[
                "app_id",
                "workspace_id",
                "retention_id",
                "consumer_id",
                "database_id",
                "epoch",
                "change_head",
            ][..],
            &["app_id", "workspace_id", "retention_id"][..],
        ),
        (
            BUDGET,
            &["app_id", "workspace_id", "history_rows", "history_bytes"][..],
            &["app_id", "workspace_id"][..],
        ),
    ] {
        let mut create = Table::create();
        create.table(Alias::new(table));
        for column in columns {
            create.col(make_column(column));
        }
        let mut pk = Index::create();
        for column in primary {
            pk.col(Alias::new(*column));
        }
        create.primary_key(&mut pk);
        db!(tx.execute(&create))?;
    }
    for (name, columns, unique) in [
        (
            "weft_item_retainer_head",
            &["app_id", "workspace_id", "epoch", "change_head"][..],
            false,
        ),
        (
            "weft_item_retainer_consumer",
            &["app_id", "workspace_id", "consumer_id"][..],
            true,
        ),
    ] {
        let mut index = Index::create();
        index.name(name).table(Alias::new(OWNERS));
        for column in columns {
            index.col(Alias::new(*column));
        }
        if unique {
            index.unique();
        }
        db!(tx.execute(&index))?;
    }
    for table in QueryTable::ALL {
        let history = table.history();
        let mut create = Table::create();
        create.table(Alias::new(&history));
        for column in
            table
                .columns()
                .iter()
                .copied()
                .chain(["input_epoch", "valid_to", "history_bytes"])
        {
            create.col(make_column(column));
        }
        let mut primary = Index::create();
        for column in table
            .primary()
            .iter()
            .copied()
            .chain(["input_epoch", "valid_from"])
        {
            primary.col(Alias::new(column));
        }
        create.primary_key(&mut primary);
        db!(tx.execute(&create))?;
        for (offset, columns) in table.indexes().iter().enumerate() {
            let mut index = Index::create();
            index
                .name(format!("{history}_query_{offset}"))
                .table(Alias::new(&history));
            for column in columns
                .iter()
                .copied()
                .chain(crate::items::schema::HISTORY_VALIDITY_KEYS)
            {
                index.col(Alias::new(column));
            }
            db!(tx.execute(&index))?;
        }
        let retirement = Index::create()
            .name(format!("{history}_retirement"))
            .table(Alias::new(&history))
            .col(Alias::new("space_id"))
            .col(Alias::new("valid_to"))
            .col(Alias::new("input_epoch"))
            .col(Alias::new("valid_from"))
            .to_owned();
        db!(tx.execute(&retirement))?;
    }
    Ok(())
}

pub(in crate::items) async fn validate_schema(conn: &impl ConnectionTrait) -> ItemResult<()> {
    for table in QueryTable::ALL {
        for (name, history) in [(table.name().to_owned(), false), (table.history(), true)] {
            let mut select = Query::select();
            // SQLite may interpret an unqualified unknown quoted column as a
            // string literal. Qualify every column, including empty-table probes.
            select
                .from(Alias::new(&name))
                .columns(
                    table
                        .columns()
                        .iter()
                        .map(|column| (Alias::new(&name), Alias::new(*column))),
                )
                .limit(0);
            if history {
                select.columns(
                    ["input_epoch", "valid_to", "history_bytes"]
                        .map(|column| (Alias::new(&name), Alias::new(column))),
                );
            }
            db!(conn.query_all(&select)).map_err(|_| ItemError::Schema)?;
            validate_owner_columns(conn, table, &name).await?;
        }
    }
    for (table, columns) in [
        (
            OWNERS,
            &[
                "app_id",
                "workspace_id",
                "retention_id",
                "consumer_id",
                "database_id",
                "epoch",
                "change_head",
            ][..],
        ),
        (
            BUDGET,
            &["app_id", "workspace_id", "history_rows", "history_bytes"][..],
        ),
    ] {
        let query = Query::select()
            .from(Alias::new(table))
            .columns(
                columns
                    .iter()
                    .map(|column| (Alias::new(table), Alias::new(*column))),
            )
            .limit(0)
            .to_owned();
        db!(conn.query_all(&query)).map_err(|_| ItemError::Schema)?;
    }
    Ok(())
}

/// Column existence alone cannot reject an empty table with old owner types.
/// Inspect only the owner-layout columns, for both current and historical rows.
async fn validate_owner_columns(
    conn: &impl ConnectionTrait,
    table: QueryTable,
    name: &str,
) -> ItemResult<()> {
    let columns: &[&str] = match table {
        QueryTable::Item => &["local_id"],
        QueryTable::Edge => &["local_id", "parent_key", "child_key"],
        QueryTable::Type
        | QueryTable::Property
        | QueryTable::Presence
        | QueryTable::Reference
        | QueryTable::Time => &["owner_kind", "owner_key"],
        QueryTable::Definition => return Ok(()),
    };
    let mut query = Query::select();
    let expected = match conn.get_database_backend() {
        DbBackend::Sqlite => {
            query
                .expr_as(field("layout_columns", "type"), Alias::new("data_type"))
                .from_function(
                    Func::cust(Alias::new("pragma_table_info")).arg(name),
                    Alias::new("layout_columns"),
                )
                .and_where(field("layout_columns", "name").is_in(columns.iter().copied()));
            "integer"
        }
        DbBackend::Postgres => {
            query
                .column((Alias::new("layout_columns"), Alias::new("data_type")))
                .from_as(
                    (Alias::new("information_schema"), Alias::new("columns")),
                    Alias::new("layout_columns"),
                )
                .and_where(
                    field("layout_columns", "table_schema")
                        .eq(Func::cust(Alias::new("current_schema"))),
                )
                .and_where(field("layout_columns", "table_name").eq(name))
                .and_where(field("layout_columns", "column_name").is_in(columns.iter().copied()));
            "bigint"
        }
        _ => return Err(ItemError::Schema),
    };
    let rows = db!(conn.query_all(&query)).map_err(|_| ItemError::Schema)?;
    if rows.len() != columns.len() {
        return Err(ItemError::Schema);
    }
    for row in rows {
        if !row
            .try_get::<String>("", "data_type")
            .map_err(|_| ItemError::Schema)?
            .eq_ignore_ascii_case(expected)
        {
            return Err(ItemError::Schema);
        }
    }
    Ok(())
}
