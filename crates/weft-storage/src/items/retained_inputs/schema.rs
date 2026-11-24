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

pub(in crate::items) const TABLES: &[(&str, &[&str], &[&str])] = &[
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
        ],
        &["app_id", "workspace_id", "retention_id"],
    ),
    (
        BUDGET,
        &["app_id", "workspace_id", "history_rows", "history_bytes"],
        &["app_id", "workspace_id"],
    ),
];

pub(in crate::items) const INDEXES: &[(&str, &[&str], bool)] = &[
    (
        "weft_item_retainer_head",
        &["app_id", "workspace_id", "epoch", "change_head"],
        false,
    ),
    (
        "weft_item_retainer_consumer",
        &["app_id", "workspace_id", "consumer_id"],
        true,
    ),
];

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
    for &(table, columns, primary) in TABLES {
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
    for &(name, columns, unique) in INDEXES {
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
