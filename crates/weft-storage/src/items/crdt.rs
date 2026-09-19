use super::*;
use loro::{
    Container, ContainerTrait, EncodedBlobMode, GraphEdgeId, GraphNodeId, GraphOrderError,
    GraphOrderTarget, GraphPosition, Index, LoroDoc, LoroGraph, LoroMap, LoroText, LoroValue,
    Subscription, ValueOrContainer, VersionVector, event::Diff,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

pub(super) fn valid_id(s: &str) -> bool {
    !s.is_empty() && s.len() <= 128 && !s.contains('\0')
}
pub(super) fn validate_key(key: &ItemSpaceKey) -> ItemResult<()> {
    if valid_id(&key.app_id) && valid_id(&key.workspace_id) {
        Ok(())
    } else {
        Err(ItemError::InvalidKey)
    }
}
pub(super) fn node_id(s: &str) -> ItemResult<GraphNodeId> {
    let id = GraphNodeId::try_from(s).map_err(|_| ItemError::InvalidKey)?;
    if id.to_string() != s {
        return Err(ItemError::InvalidKey);
    }
    Ok(id)
}
pub(super) fn edge_id(s: &str) -> ItemResult<GraphEdgeId> {
    let id = GraphEdgeId::try_from(s).map_err(|_| ItemError::InvalidKey)?;
    if id.to_string() != s {
        return Err(ItemError::InvalidKey);
    }
    Ok(id)
}
pub(super) fn edge_sort(id: GraphEdgeId) -> Vec<u8> {
    let mut bytes = id.peer.to_be_bytes().to_vec();
    bytes.extend_from_slice(&id.counter.to_be_bytes());
    bytes
}
pub(super) const POSITION_PREFIX_BYTES: usize = 256;
pub(super) fn position_prefix(position: &[u8]) -> Vec<u8> {
    position[..position.len().min(POSITION_PREFIX_BYTES)].to_vec()
}
pub(super) fn position(hex: &str) -> ItemResult<GraphPosition> {
    let position = GraphPosition::try_from_hex(hex).map_err(|_| ItemError::InvalidPage)?;
    if position.to_string() != hex {
        return Err(ItemError::InvalidPage);
    }
    Ok(position)
}
fn order_target(order: &ItemOrderTarget) -> ItemResult<GraphOrderTarget> {
    Ok(match order {
        ItemOrderTarget::Start => GraphOrderTarget::Start,
        ItemOrderTarget::End => GraphOrderTarget::End,
        ItemOrderTarget::Before { edge_id: id } => GraphOrderTarget::Before(edge_id(id)?),
        ItemOrderTarget::After { edge_id: id } => GraphOrderTarget::After(edge_id(id)?),
    })
}
fn order_error(error: GraphOrderError) -> ItemError {
    match error {
        GraphOrderError::PositionTooLong => ItemError::Capacity,
        GraphOrderError::MissingNode
        | GraphOrderError::EdgeNotVisible
        | GraphOrderError::AnchorNotVisible => ItemError::NotFound,
        GraphOrderError::CrossSource | GraphOrderError::InvalidPosition => {
            ItemError::InvalidMutation
        }
        GraphOrderError::Engine(_) => ItemError::Crdt,
    }
}
pub(super) fn validate_text(value: &str, max: usize) -> ItemResult<()> {
    if value.len() > max {
        Err(ItemError::Capacity)
    } else if value.contains('\0') {
        Err(ItemError::InvalidMutation)
    } else {
        Ok(())
    }
}
pub(super) fn validate_file(file: &ItemFile) -> ItemResult<()> {
    if file.hash.len() != 64
        || !file
            .hash
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(ItemError::InvalidMutation);
    }
    if file.size > MAX_ITEM_FILE_BYTES {
        return Err(ItemError::Capacity);
    }
    validate_text(&file.media_type, 255)?;
    if file.media_type.is_empty() {
        return Err(ItemError::InvalidMutation);
    }
    Ok(())
}
pub(super) fn properties_json(properties: &ItemProperties) -> ItemResult<String> {
    if properties.keys().any(|key| !valid_id(key)) {
        return Err(ItemError::InvalidMutation);
    }
    let json = serde_json::to_string(properties).map_err(|_| ItemError::InvalidMutation)?;
    if json.len() > MAX_ITEM_PROPERTIES_BYTES {
        return Err(ItemError::Capacity);
    }
    Ok(json)
}
pub(super) fn version(vv: &VersionVector) -> ItemResult<ItemVersion> {
    let mut result: Vec<_> = vv
        .iter()
        .filter(|(_, counter)| **counter > 0)
        .map(|(&peer_id, &counter)| ItemPeerVersion {
            peer_id,
            counter: counter as u32,
        })
        .collect();
    result.sort_unstable_by_key(|v| v.peer_id);
    encode_version(&result)?;
    Ok(result)
}
pub(super) fn encode_version(version: &[ItemPeerVersion]) -> ItemResult<Vec<u8>> {
    if version.len() > MAX_SPACE_PEERS {
        return Err(ItemError::InvalidVersion);
    }
    let mut previous = None;
    for v in version {
        if v.counter == 0 || v.counter > i32::MAX as u32 || previous.is_some_and(|p| p >= v.peer_id)
        {
            return Err(ItemError::InvalidVersion);
        }
        previous = Some(v.peer_id);
    }
    serde_json::to_vec(version).map_err(|_| ItemError::InvalidVersion)
}
pub(super) fn decode_version(bytes: &[u8]) -> ItemResult<ItemVersion> {
    let version: ItemVersion = serde_json::from_slice(bytes).map_err(|_| ItemError::Schema)?;
    encode_version(&version).map_err(|_| ItemError::Schema)?;
    Ok(version)
}
pub(super) fn includes(vv: &VersionVector, end: &[ItemPeerVersion]) -> bool {
    end.iter()
        .all(|v| vv.get(&v.peer_id).copied().unwrap_or(0) >= v.counter as i32)
}
pub(super) fn metadata(bytes: &[u8]) -> ItemResult<(ItemVersion, u64)> {
    if bytes.len() > MAX_ITEM_BATCH_BYTES {
        return Err(ItemError::Capacity);
    }
    let m = LoroDoc::decode_import_blob_meta(bytes, true).map_err(|_| ItemError::InvalidBatch)?;
    if m.mode != EncodedBlobMode::Updates {
        return Err(ItemError::InvalidBatch);
    }
    let mut operations = 0u64;
    for (&peer, &end) in m.partial_end_vv.iter() {
        let start = m.partial_start_vv.get(&peer).copied().unwrap_or(0);
        if start < 0 || end < start {
            return Err(ItemError::InvalidBatch);
        }
        operations += (end - start) as u64;
    }
    if operations > MAX_SPACE_OPERATIONS {
        return Err(ItemError::Capacity);
    }
    Ok((version(&m.partial_end_vv)?, operations))
}

#[derive(Default)]
pub(super) struct Dirty {
    pub nodes: BTreeSet<GraphNodeId>,
    pub edges: BTreeSet<GraphEdgeId>,
    metadata: BTreeSet<(u64, i32)>,
    invalid_root: bool,
}
pub(super) struct Watch {
    dirty: Arc<Mutex<Dirty>>,
    _subscription: Subscription,
}
impl Watch {
    pub fn new(doc: &LoroDoc) -> Self {
        let graph_id = doc.get_graph("items").id();
        let dirty = Arc::new(Mutex::new(Dirty::default()));
        let captured = dirty.clone();
        let subscription = doc.subscribe_root(Arc::new(move |event| {
            let mut dirty = captured.lock().expect("item event collector poisoned");
            for entry in event.events {
                if entry.target == &graph_id {
                    if let Diff::Graph(diff) = entry.diff {
                        dirty.nodes.extend(diff.nodes.keys().copied());
                        dirty.edges.extend(diff.edges.keys().copied());
                        dirty.edges.extend(diff.orders.keys().copied());
                    } else {
                        dirty.invalid_root = true;
                    }
                } else if entry.path.first().is_some_and(|(id, _)| id == &graph_id) {
                    if let Some((_, Index::Node(id))) = entry.path.get(1) {
                        dirty.metadata.insert((id.peer, id.counter));
                    } else {
                        dirty.invalid_root = true;
                    }
                } else {
                    dirty.invalid_root = true;
                }
            }
        }));
        Self {
            dirty,
            _subscription: subscription,
        }
    }
    pub fn take(&self, graph: &LoroGraph) -> ItemResult<Dirty> {
        let mut dirty = std::mem::take(&mut *self.dirty.lock().map_err(|_| ItemError::Crdt)?);
        if dirty.invalid_root {
            return Err(ItemError::Schema);
        }
        for (peer, counter) in std::mem::take(&mut dirty.metadata) {
            let node = GraphNodeId::new(peer, counter);
            let edge = GraphEdgeId::new(peer, counter);
            if graph.node_record(node).is_some() {
                dirty.nodes.insert(node);
            } else if graph.edge_record(edge).is_some() {
                dirty.edges.insert(edge);
            }
            // A removed creation is already represented in the Graph diff.
        }
        Ok(dirty)
    }
}

pub(super) fn kind_name(kind: ItemKind) -> &'static str {
    match kind {
        ItemKind::Folder => "folder",
        ItemKind::Document => "document",
        ItemKind::File => "file",
    }
}
pub(super) fn parse_kind(kind: &str) -> ItemResult<ItemKind> {
    match kind {
        "folder" => Ok(ItemKind::Folder),
        "document" => Ok(ItemKind::Document),
        "file" => Ok(ItemKind::File),
        _ => Err(ItemError::Schema),
    }
}
fn scalar_string(map: &LoroMap, key: &str) -> ItemResult<Option<String>> {
    match map.get(key) {
        None => Ok(None),
        Some(ValueOrContainer::Value(LoroValue::String(s))) => Ok(Some(s.to_string())),
        _ => Err(ItemError::Schema),
    }
}
fn property_map(meta: &LoroMap) -> ItemResult<LoroMap> {
    match meta.get("properties") {
        Some(ValueOrContainer::Container(Container::Map(map))) => Ok(map),
        _ => Err(ItemError::Schema),
    }
}
fn text(meta: &LoroMap) -> ItemResult<LoroText> {
    match meta.get("body") {
        Some(ValueOrContainer::Container(Container::Text(text))) => Ok(text),
        _ => Err(ItemError::Schema),
    }
}
fn write_properties(meta: &LoroMap, values: &ItemProperties) -> ItemResult<()> {
    properties_json(values)?;
    let props = meta
        .ensure_mergeable_map("properties")
        .map_err(|_| ItemError::Crdt)?;
    for (key, value) in values {
        // Each value is an atomic JSON value, encoded losslessly (including large integers).
        props
            .insert(
                key,
                serde_json::to_string(value).map_err(|_| ItemError::InvalidMutation)?,
            )
            .map_err(|_| ItemError::Crdt)?;
    }
    Ok(())
}
pub(super) fn read_properties(meta: &LoroMap) -> ItemResult<ItemProperties> {
    let LoroValue::Map(values) = property_map(meta)?.get_value() else {
        return Err(ItemError::Schema);
    };
    let mut result = ItemProperties::new();
    for (key, value) in values.iter() {
        let LoroValue::String(value) = value else {
            return Err(ItemError::Schema);
        };
        result.insert(
            key.clone(),
            serde_json::from_str(value.as_ref()).map_err(|_| ItemError::Schema)?,
        );
    }
    properties_json(&result)?;
    Ok(result)
}
fn check_keys(meta: &LoroMap, keys: &[&str]) -> ItemResult<()> {
    let LoroValue::Map(values) = meta.get_value() else {
        return Err(ItemError::Schema);
    };
    if values.keys().any(|k| !keys.contains(&k.as_str())) {
        Err(ItemError::Schema)
    } else {
        Ok(())
    }
}
pub(super) fn read_item(graph: &LoroGraph, id: GraphNodeId) -> ItemResult<Option<Item>> {
    let Some(record) = graph.node_record(id) else {
        return Ok(None);
    };
    let meta = graph.node_meta(id).map_err(|_| ItemError::Crdt)?;
    check_keys(&meta, &["kind", "title", "properties", "body", "file"])?;
    let kind = parse_kind(&scalar_string(&meta, "kind")?.ok_or(ItemError::Schema)?)?;
    let title = scalar_string(&meta, "title")?.ok_or(ItemError::Schema)?;
    validate_text(&title, MAX_ITEM_TITLE_BYTES)?;
    let properties = read_properties(&meta)?;
    let body = if kind == ItemKind::Document {
        let body = text(&meta)?.to_string();
        validate_text(&body, MAX_ITEM_BODY_BYTES)?;
        Some(body)
    } else {
        if meta.get("body").is_some() {
            return Err(ItemError::Schema);
        }
        None
    };
    let file = if kind == ItemKind::File {
        let file: ItemFile =
            serde_json::from_str(&scalar_string(&meta, "file")?.ok_or(ItemError::Schema)?)
                .map_err(|_| ItemError::Schema)?;
        validate_file(&file)?;
        Some(file)
    } else {
        if meta.get("file").is_some() {
            return Err(ItemError::Schema);
        }
        None
    };
    Ok(Some(Item {
        summary: ItemSummary {
            id: id.to_string(),
            kind,
            title,
            file,
            alive: record.alive,
        },
        properties,
        body,
    }))
}
pub(super) fn read_edge(graph: &LoroGraph, id: GraphEdgeId) -> ItemResult<Option<ItemEdge>> {
    let Some(record) = graph.edge_record(id) else {
        return Ok(None);
    };
    let meta = graph.edge_meta(id).map_err(|_| ItemError::Crdt)?;
    check_keys(&meta, &["properties"])?;
    Ok(Some(ItemEdge {
        id: id.to_string(),
        parent: record.source.to_string(),
        child: record.target.to_string(),
        position: record.position.to_string(),
        alive: record.alive,
        visible: record.visible,
        properties: read_properties(&meta)?,
    }))
}

pub(super) type Created = (BTreeMap<String, String>, BTreeMap<String, String>);
pub(super) fn mutate(doc: &LoroDoc, mutations: &[ItemMutation]) -> ItemResult<Created> {
    let graph = doc.get_graph("items");
    let mut nodes = BTreeMap::new();
    let mut edges = BTreeMap::new();
    for mutation in mutations {
        match mutation {
            ItemMutation::Create {
                temp_id,
                kind,
                title,
                properties,
                body,
                file,
            } => {
                if !valid_id(temp_id) || nodes.contains_key(temp_id) {
                    return Err(ItemError::InvalidMutation);
                }
                validate_text(title, MAX_ITEM_TITLE_BYTES)?;
                if (*kind != ItemKind::Document && body.is_some())
                    || (*kind == ItemKind::File) != file.is_some()
                {
                    return Err(ItemError::InvalidMutation);
                }
                let id = graph.create_node().map_err(|_| ItemError::Crdt)?;
                let meta = graph.node_meta(id).map_err(|_| ItemError::Crdt)?;
                meta.insert("kind", kind_name(*kind))
                    .map_err(|_| ItemError::Crdt)?;
                meta.insert("title", title.as_str())
                    .map_err(|_| ItemError::Crdt)?;
                write_properties(&meta, properties)?;
                if *kind == ItemKind::Document {
                    let body = body.as_deref().unwrap_or("");
                    validate_text(body, MAX_ITEM_BODY_BYTES)?;
                    meta.insert_container("body", LoroText::new())
                        .map_err(|_| ItemError::Crdt)?
                        .insert(0, body)
                        .map_err(|_| ItemError::Crdt)?;
                }
                if let Some(file) = file {
                    set_file(&meta, file)?;
                }
                nodes.insert(temp_id.clone(), id.to_string());
            }
            ItemMutation::Link {
                temp_id,
                parent,
                child,
                properties,
                order,
            } => {
                if !valid_id(temp_id) || edges.contains_key(temp_id) {
                    return Err(ItemError::InvalidMutation);
                }
                let parent = resolve(&graph, parent, &nodes)?;
                let child = resolve(&graph, child, &nodes)?;
                let id = graph
                    .create_edge_at(parent, child, order_target(order)?)
                    .map_err(order_error)?;
                write_properties(
                    &graph.edge_meta(id).map_err(|_| ItemError::Crdt)?,
                    properties,
                )?;
                edges.insert(temp_id.clone(), id.to_string());
            }
            ItemMutation::ReorderEdge { edge_id: id, order } => {
                graph
                    .reorder_edge(edge_id(id)?, order_target(order)?)
                    .map_err(order_error)?;
            }
            ItemMutation::Unlink { edge_id: id } => {
                let id = edge_id(id)?;
                if graph.edge_record(id).is_none() {
                    return Err(ItemError::NotFound);
                }
                graph.delete_edge(id).map_err(|_| ItemError::Crdt)?;
            }
            ItemMutation::RestoreEdge { edge_id: id } => {
                let id = edge_id(id)?;
                if graph.edge_record(id).is_none() {
                    return Err(ItemError::NotFound);
                }
                graph.restore_edge(id).map_err(|_| ItemError::Crdt)?;
            }
            ItemMutation::Delete { item } => {
                graph
                    .delete_node(resolve(&graph, item, &nodes)?)
                    .map_err(|_| ItemError::Crdt)?;
            }
            ItemMutation::Restore { item } => {
                graph
                    .restore_node(resolve(&graph, item, &nodes)?)
                    .map_err(|_| ItemError::Crdt)?;
            }
            ItemMutation::SetTitle { item, title } => {
                validate_text(title, MAX_ITEM_TITLE_BYTES)?;
                let meta = graph
                    .node_meta(resolve(&graph, item, &nodes)?)
                    .map_err(|_| ItemError::Crdt)?;
                meta.insert("title", title.as_str())
                    .map_err(|_| ItemError::Crdt)?;
            }
            ItemMutation::SetProperty { item, key, value } => {
                if !valid_id(key) {
                    return Err(ItemError::InvalidMutation);
                }
                let meta = graph
                    .node_meta(resolve(&graph, item, &nodes)?)
                    .map_err(|_| ItemError::Crdt)?;
                let properties = property_map(&meta)?;
                if let Some(value) = value {
                    let json =
                        serde_json::to_string(value).map_err(|_| ItemError::InvalidMutation)?;
                    if json.len() > MAX_ITEM_PROPERTIES_BYTES {
                        return Err(ItemError::Capacity);
                    }
                    properties.insert(key, json).map_err(|_| ItemError::Crdt)?;
                } else {
                    properties.delete(key).map_err(|_| ItemError::Crdt)?;
                }
            }
            ItemMutation::SetBody { item, body } => {
                validate_text(body, MAX_ITEM_BODY_BYTES)?;
                let meta = graph
                    .node_meta(resolve(&graph, item, &nodes)?)
                    .map_err(|_| ItemError::Crdt)?;
                if scalar_string(&meta, "kind")?.as_deref() != Some("document") {
                    return Err(ItemError::InvalidMutation);
                }
                text(&meta)?
                    .update(
                        body,
                        loro::UpdateOptions {
                            timeout_ms: Some(200.0),
                            ..Default::default()
                        },
                    )
                    .map_err(|_| ItemError::Crdt)?;
            }
            ItemMutation::SetFile { item, file } => {
                let meta = graph
                    .node_meta(resolve(&graph, item, &nodes)?)
                    .map_err(|_| ItemError::Crdt)?;
                if scalar_string(&meta, "kind")?.as_deref() != Some("file") {
                    return Err(ItemError::InvalidMutation);
                }
                set_file(&meta, file)?;
            }
        }
        if graph.node_count() > MAX_SPACE_ITEMS || graph.edge_count() > MAX_SPACE_EDGES {
            return Err(ItemError::Capacity);
        }
    }
    doc.commit();
    Ok((nodes, edges))
}
fn resolve(
    graph: &LoroGraph,
    item: &ItemRef,
    created: &BTreeMap<String, String>,
) -> ItemResult<GraphNodeId> {
    let s = match item {
        ItemRef::Id(s) => s,
        ItemRef::Temp(s) => created.get(s).ok_or(ItemError::InvalidMutation)?,
    };
    let id = node_id(s)?;
    if graph.node_record(id).is_none() {
        Err(ItemError::NotFound)
    } else {
        Ok(id)
    }
}
fn set_file(meta: &LoroMap, file: &ItemFile) -> ItemResult<()> {
    validate_file(file)?;
    // One map register keeps hash, length, and media type on the same revision.
    meta.insert(
        "file",
        serde_json::to_string(file).map_err(|_| ItemError::InvalidMutation)?,
    )
    .map_err(|_| ItemError::Crdt)
}
