use crate::{Error, Result, entities::*};
use sea_orm::{
    ConnectionTrait, DatabaseConnection, EntityTrait, Schema, Set, TransactionTrait,
    sea_query::{Alias, Index},
};

pub(crate) async fn initialize(db: &DatabaseConnection) -> Result<String> {
    let tx = db.begin().await?;
    let schema = Schema::new(tx.get_database_backend());
    for mut table in [
        schema.create_table_from_entity(metadata::Entity),
        schema.create_table_from_entity(doc::Entity),
        schema.create_table_from_entity(item::Entity),
        schema.create_table_from_entity(entry::Entity),
        schema.create_table_from_entity(operation::Entity),
        schema.create_table_from_entity(fragment::Entity),
    ] {
        tx.execute(table.if_not_exists()).await?;
    }
    for (name, table, columns, unique) in [
        ("p03_item_input", "p03_item", vec!["input_key"], true),
        ("p03_entry_input", "p03_entry", vec!["input_key"], true),
        (
            "p03_item_owner",
            "p03_item",
            vec!["doc_id", "native_id"],
            true,
        ),
        (
            "p03_entry_owner",
            "p03_entry",
            vec!["doc_id", "native_id"],
            true,
        ),
        (
            "p03_children",
            "p03_entry",
            vec!["parent_id", "alive", "position", "id"],
            false,
        ),
        (
            "p03_parents",
            "p03_entry",
            vec!["child_id", "alive", "id"],
            false,
        ),
        (
            "p03_allocator",
            "p03_doc",
            vec!["allocation_owner", "kind", "records", "id"],
            false,
        ),
        ("p03_pending", "p03_operation", vec!["applied", "id"], false),
    ] {
        let mut index = Index::create();
        index.name(name).table(Alias::new(table)).if_not_exists();
        for column in columns {
            index.col(Alias::new(column));
        }
        if unique {
            index.unique();
        }
        tx.execute(&index).await?;
    }
    let replica = if let Some(meta) = metadata::Entity::find_by_id(1).one(&tx).await? {
        if meta.schema_version != 1 {
            return Err(Error::Invalid("unsupported experiment schema".into()));
        }
        meta.replica_id
    } else {
        let id = uuid::Uuid::new_v4().to_string();
        metadata::Entity::insert(metadata::ActiveModel {
            id: Set(1),
            replica_id: Set(id.clone()),
            generation: Set(0),
            schema_version: Set(1),
        })
        .exec(&tx)
        .await?;
        id
    };
    tx.commit().await?;
    Ok(replica)
}
