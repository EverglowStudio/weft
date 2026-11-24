//! Emit a finite SeaQuery DDL experiment; this program never opens a database.
use serde_json::json;
use sha2::{Digest, Sha256};
use std::io::Write;
use weft_storage::sea_orm::sea_query::{Alias, Index, SqliteQueryBuilder};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut indexes = Vec::new();
    for (name, columns, endpoint) in [
        (
            "weft_item_children",
            vec![
                "space_id",
                "parent_key",
                "relation_id",
                "alive",
                "position",
                "edge_id",
            ],
            "child_key",
        ),
        (
            "weft_item_parents",
            vec![
                "space_id",
                "child_key",
                "alive",
                "relation_id",
                "parent_key",
            ],
            "edge_id",
        ),
    ] {
        let mut after = columns.clone();
        after.push(endpoint);
        let create = |columns: &[&str]| {
            let mut index = Index::create();
            index.name(name).table(Alias::new("weft_item_edge"));
            for column in columns {
                index.col(Alias::new(*column));
            }
            index.to_string(SqliteQueryBuilder)
        };
        let drop = Index::drop()
            .name(name)
            .to_owned()
            .to_string(SqliteQueryBuilder);
        indexes.push(
            json!({"name":name, "table":"weft_item_edge", "unique":false,
            "before_columns":columns, "after_columns":after,
            "before_sql":create(&columns), "after_sql":create(&after), "drop_sql":drop}),
        );
    }
    let schema = include_bytes!("../../weft-storage/src/items/schema.rs");
    let output = json!({"format":"adjacency-covering-ddl-experiment-v1", "database_opened":false,
        "schema_source_sha256":format!("{:x}",Sha256::digest(schema)), "indexes":indexes});
    let mut stdout = std::io::stdout().lock();
    serde_json::to_writer(&mut stdout, &output)?;
    stdout.write_all(b"\n")?;
    stdout.flush()?;
    Ok(())
}
