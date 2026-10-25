//! Limited native lazy-snapshot comparator, intentionally outside the sharded store.
use loro::{ExportMode, LoroDoc};
use organization_shards::{Error, Result};
use serde_json::{Value, json};
use std::{fs::OpenOptions, io::Write, path::Path, time::Instant};

fn error(error: impl std::fmt::Display) -> Error {
    Error::Crdt(error.to_string())
}
fn ms(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1000.0
}

pub fn run(count: usize, output: &Path) -> Result<Value> {
    if !(2..=1_000_000).contains(&count) || output.exists() {
        return Err(Error::Invalid("lazy size or existing snapshot".into()));
    }
    let start = Instant::now();
    let doc = LoroDoc::new();
    let graph = doc.get_graph("monolith");
    let root = graph.create_node().map_err(error)?;
    graph
        .node_meta(root)
        .map_err(error)?
        .insert("title", "root")
        .map_err(error)?;
    for index in 1..count {
        let child = graph.create_node().map_err(error)?;
        let meta = graph.node_meta(child).map_err(error)?;
        meta.insert("title", format!("item-{index:09}"))
            .map_err(error)?;
        meta.insert("public_id", uuid::Uuid::new_v4().to_string())
            .map_err(error)?;
        let edge = graph.create_edge(root, child).map_err(error)?;
        graph
            .edge_meta(edge)
            .map_err(error)?
            .insert("entry_id", uuid::Uuid::new_v4().to_string())
            .map_err(error)?;
        if index % 4096 == 0 {
            doc.commit();
        }
    }
    doc.commit();
    let build_ms = ms(start);
    let start = Instant::now();
    let snapshot = doc.export(ExportMode::Snapshot).map_err(error)?;
    let export_ms = ms(start);
    let snapshot_bytes = snapshot.len();
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(output)?;
    file.write_all(&snapshot)?;
    file.sync_all()?;
    drop(graph);
    drop(doc);
    drop(snapshot);
    drop(file);
    let start = Instant::now();
    let bytes = std::fs::read(output)?;
    let read_ms = ms(start);
    let reopened = LoroDoc::new();
    let start = Instant::now();
    reopened.import(&bytes).map_err(error)?;
    let import_ms = ms(start);
    let start = Instant::now();
    let graph = reopened.get_graph("monolith");
    let first = graph.out_edge_at(root, 0);
    let first_graph_access_ms = ms(start);
    if first.is_none() || graph.node_count() != count || graph.edge_count() != count - 1 {
        return Err(Error::Invalid("lazy comparator graph counts".into()));
    }
    Ok(
        json!({"mode":"lazy","schema":1,"items":count,"entries":count-1,"snapshot_bytes":snapshot_bytes,"build_ms":build_ms,"export_ms":export_ms,"file_read_ms":read_ms,"snapshot_import_ms":import_ms,"first_graph_access_ms":first_graph_access_ms,"boundary":"single synthetic star Graph, fewer properties and no SQL; not equivalent to the rooted-library topology or a product performance comparison; GraphState::decode_records decodes all records and rebuilds indexes on first graph state materialization"}),
    )
}
