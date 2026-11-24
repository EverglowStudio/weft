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
            | "value_key"
            | "value_rest"
            | "hint"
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
            | "slot"
            | "address"
            | "occurrences"
            | "value_hi"
            | "value_int"
            | "shuffle_key"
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
        } else if name == "value_real" {
            column.double();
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
        if table == QueryTable::String {
            create.col(crate::items::eav::leaf_column(tx.get_database_backend()));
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
        if table == QueryTable::String {
            crate::items::graph_index::leaf_index(tx, &history).await?;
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
            validate_column_layout(conn, table, &name).await?;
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

/// Check native key types in an empty store as well as a populated one. The
/// live and retained copies of each queryable key have the same SQL domain.
async fn validate_column_layout(
    conn: &impl ConnectionTrait,
    table: QueryTable,
    name: &str,
) -> ItemResult<()> {
    use QueryTable::*;
    let columns: &[&str] = match table {
        Item => &["local_id", "shuffle_key"],
        Edge => &["local_id", "parent_key", "child_key"],
        Type | Presence => &["owner_kind", "owner_key"],
        ValueRoute | Integer | Real | Time | Reference | String => table.columns(),
        Definition => return Ok(()),
    };
    let backend = conn.get_database_backend();
    let sql = match backend {
        DbBackend::Sqlite => {
            "SELECT name, lower(type) AS kind, [notnull] AS required FROM pragma_table_xinfo(?)"
        }
        DbBackend::Postgres => {
            "SELECT column_name::text AS name, data_type::text AS kind, is_nullable='NO' AS required
            FROM information_schema.columns WHERE table_schema=current_schema() AND table_name=$1"
        }
        _ => return Err(ItemError::Schema),
    };
    let statement = sea_orm::Statement::from_sql_and_values(backend, sql, [name.into()]);
    let rows = db!(conn.query_all_raw(statement)).map_err(|_| ItemError::Schema)?;
    let mut verified = 0;
    for row in rows {
        let column: std::string::String = row.try_get("", "name")?;
        if !columns.contains(&column.as_str()) {
            continue;
        }
        let expected = match (column.as_str(), backend) {
            ("value_key" | "value_rest" | "target_id" | "hint", DbBackend::Postgres) => "bytea",
            ("value_key" | "value_rest" | "target_id" | "hint", _) => "blob",
            ("value_real", DbBackend::Postgres) => "double precision",
            ("value_real", _) => "double",
            (_, DbBackend::Postgres) => "bigint",
            _ => "integer",
        };
        let actual: std::string::String = row.try_get("", "kind")?;
        if actual != expected || !row.try_get::<bool>("", "required")? {
            return Err(ItemError::Schema);
        }
        verified += 1;
    }
    if verified != columns.len() {
        return Err(ItemError::Schema);
    }
    Ok(())
}
