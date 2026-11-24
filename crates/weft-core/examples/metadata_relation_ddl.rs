//! Emit one relation-first SeaQuery index experiment without opening a database.
use serde_json::json;
use sha2::{Digest, Sha256};
use std::io::Write;
use weft_storage::sea_orm::sea_query::{Alias, Index, SqliteQueryBuilder};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let name = "weft_item_relation_children";
    let table = "weft_item_edge";
    let columns = [
        "space_id",
        "relation_id",
        "alive",
        "parent_key",
        "child_key",
        "edge_id",
    ];
    let mut create = Index::create();
    create.name(name).table(Alias::new(table));
    for column in columns {
        create.col(Alias::new(column));
    }
    let drop = Index::drop()
        .name(name)
        .to_owned()
        .build(SqliteQueryBuilder);
    let schema = include_bytes!("../../weft-storage/src/items/schema.rs");
    let output = json!({
        "format": "relation-locality-ddl-experiment-v1",
        "database_opened": false,
        "schema_source_sha256": format!("{:x}", Sha256::digest(schema)),
        "index": {
            "name": name,
            "table": table,
            "columns": columns,
            "unique": false,
            "create_sql": create.build(SqliteQueryBuilder),
            "drop_sql": drop,
        },
    });
    let mut stdout = std::io::stdout().lock();
    serde_json::to_writer(&mut stdout, &output)?;
    stdout.write_all(b"\n")?;
    stdout.flush()?;
    Ok(())
}
