use crate::{Error, ItemInput, Placement, Result, ShardKind, crdt_error, types::*};
use loro::{
    ExportMode, GraphEdgeId, GraphNodeId, LoroDoc, LoroGraph, LoroMap, LoroValue, ValueOrContainer,
    VersionVector,
};
use std::collections::BTreeSet;

pub(crate) struct Candidate {
    pub id: String,
    pub kind: ShardKind,
    pub doc: LoroDoc,
    pub base: VersionVector,
    pub heads: BTreeSet<String>,
    pub revision: i64,
    pub records: usize,
}

impl Candidate {
    pub fn graph(&self) -> LoroGraph {
        self.doc.get_graph(self.kind.name())
    }
    pub fn snapshot(&self) -> Result<Vec<u8>> {
        self.doc.export(ExportMode::Snapshot).map_err(crdt_error)
    }
    pub fn updates(&self) -> Result<Vec<u8>> {
        self.doc
            .export(ExportMode::updates(&self.base))
            .map_err(crdt_error)
    }
}

pub(crate) fn writer(replica: &str, doc_id: &str) -> u64 {
    let hash = blake3::hash(format!("{replica}/{doc_id}").as_bytes());
    u64::from_le_bytes(hash.as_bytes()[..8].try_into().expect("fixed hash size"))
}

pub(crate) fn new_doc(replica: &str, doc_id: &str) -> Result<LoroDoc> {
    let doc = LoroDoc::new();
    doc.set_peer_id(writer(replica, doc_id))
        .map_err(crdt_error)?;
    Ok(doc)
}

pub(crate) fn text(map: &LoroMap, key: &str) -> Result<String> {
    match map.get(key) {
        Some(ValueOrContainer::Value(LoroValue::String(value))) => Ok(value.to_string()),
        _ => Err(Error::Invalid(format!("missing scalar {key}"))),
    }
}

pub(crate) fn node(id: &str) -> Result<GraphNodeId> {
    GraphNodeId::try_from(id).map_err(crdt_error)
}
pub(crate) fn edge(id: &str) -> Result<GraphEdgeId> {
    GraphEdgeId::try_from(id).map_err(crdt_error)
}

pub(crate) fn create_item(
    candidate: &mut Candidate,
    id: &str,
    input: &ItemInput,
    operation: &str,
) -> Result<()> {
    key(&input.input_key)?;
    if !matches!(input.kind.as_str(), "folder" | "document" | "file") {
        return Err(Error::Invalid("item kind".into()));
    }
    if input.title.len() > 1024 || input.title.contains('\0') {
        return Err(Error::Budget("item title"));
    }
    let properties = serde_json::to_string(&input.properties)?;
    if properties.len() > 8192 {
        return Err(Error::Budget("item properties"));
    }
    let graph = candidate.graph();
    let node = graph.create_node().map_err(crdt_error)?;
    let meta = graph.node_meta(node).map_err(crdt_error)?;
    for (field, value) in [
        ("id", id),
        ("input_key", input.input_key.as_str()),
        ("created_by", operation),
        ("kind", input.kind.as_str()),
        ("title", input.title.as_str()),
        ("properties", properties.as_str()),
    ] {
        meta.insert(field, value).map_err(crdt_error)?;
    }
    candidate.records += 1;
    Ok(())
}

pub(crate) fn create_entry(
    candidate: &mut Candidate,
    id: &str,
    input: &crate::EntryInput,
    placement: &Placement,
    operation: &str,
) -> Result<String> {
    key(&input.input_key)?;
    let name = name(&input.name)?;
    let graph = candidate.graph();
    let anchor = graph.create_node().map_err(crdt_error)?;
    let reference = graph.create_node().map_err(crdt_error)?;
    let anchor_meta = graph.node_meta(anchor).map_err(crdt_error)?;
    anchor_meta
        .insert("role", "entry_anchor")
        .map_err(crdt_error)?;
    anchor_meta.insert("id", id).map_err(crdt_error)?;
    let reference_meta = graph.node_meta(reference).map_err(crdt_error)?;
    reference_meta
        .insert("role", "item_ref")
        .map_err(crdt_error)?;
    reference_meta
        .insert("id", input.child_id.as_str())
        .map_err(crdt_error)?;
    let edge = graph.create_edge(anchor, reference).map_err(crdt_error)?;
    let meta = graph.edge_meta(edge).map_err(crdt_error)?;
    for (field, value) in [
        ("id", id),
        ("input_key", input.input_key.as_str()),
        ("created_by", operation),
        ("name", name.as_str()),
    ] {
        meta.insert(field, value).map_err(crdt_error)?;
    }
    set_placement(&graph, edge, placement)?;
    candidate.records += 1;
    Ok(edge.to_string())
}

pub(crate) fn set_placement(
    graph: &LoroGraph,
    edge: GraphEdgeId,
    placement: &Placement,
) -> Result<()> {
    public_id(&placement.parent_id)?;
    position(&placement.position)?;
    // A scalar JSON value is one LWW register. Parent and position cannot merge independently.
    graph
        .edge_meta(edge)
        .map_err(crdt_error)?
        .insert("placement", serde_json::to_string(placement)?)
        .map_err(crdt_error)?;
    Ok(())
}
