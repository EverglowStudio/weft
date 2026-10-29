//! New-format history tables. No migration or implicit repair of an existing layout.
use super::*;
use sea_orm::sea_query::{ColumnDef, Index, Table};

pub(super) fn binary(name: &str) -> bool {
    matches!(
        name,
        "title_sort"
            | "position"
            | "edge_sort"
            | "entry_id"
            | "path_key"
            | "value_key"
            | "value_hash"
            | "value_data"
            | "time_key"
    )
}

pub(super) fn integer(name: &str) -> bool {
    matches!(
        name,
        "file_size"
            | "projected_bytes"
            | "valid_from"
            | "valid_to"
            | "history_bytes"
            | "history_rows"
            | "change_head"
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
            create.col(&mut make_column(column));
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
            create.col(&mut make_column(column));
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
                .chain(["input_epoch", "valid_from", "valid_to"])
            {
                index.col(Alias::new(column));
            }
            db!(tx.execute(&index))?;
        }
        let retirement = Index::create()
            .name(format!("{history}_retirement"))
            .table(Alias::new(&history))
            .col(Alias::new("app_id"))
            .col(Alias::new("workspace_id"))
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
            select
                .from(Alias::new(name))
                .columns(table.columns().iter().map(|column| Alias::new(*column)))
                .limit(0);
            if history {
                select.columns(["input_epoch", "valid_to", "history_bytes"].map(Alias::new));
            }
            db!(conn.query_all(&select)).map_err(|_| ItemError::Schema)?;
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
            .columns(columns.iter().map(|column| Alias::new(*column)))
            .limit(0)
            .to_owned();
        db!(conn.query_all(&query)).map_err(|_| ItemError::Schema)?;
    }
    Ok(())
}
