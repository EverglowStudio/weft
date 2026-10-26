use super::*;
use loro::{
    Container, ContainerTrait, EncodedBlobMode, GraphEdgeId, GraphNodeId, GraphPosition, Index,
    LoroDoc, LoroGraph, LoroMap, LoroValue, Subscription, ValueOrContainer, VersionVector,
    event::Diff,
};
use std::{
    collections::BTreeSet,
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
pub(super) fn node_id(s: &str) -> ItemResult<uuid::Uuid> {
    let id = uuid::Uuid::parse_str(s).map_err(|_| ItemError::InvalidKey)?;
    if id.to_string() != s {
        return Err(ItemError::InvalidKey);
    }
    Ok(id)
}
pub(super) fn edge_id(s: &str) -> ItemResult<uuid::Uuid> {
    node_id(s)
}
pub(super) fn edge_sort(id: uuid::Uuid) -> Vec<u8> {
    id.as_bytes().to_vec()
}
pub(super) fn native_node(s: &str) -> ItemResult<GraphNodeId> {
    GraphNodeId::try_from(s).map_err(|_| ItemError::Schema)
}
pub(super) fn native_edge(s: &str) -> ItemResult<GraphEdgeId> {
    GraphEdgeId::try_from(s).map_err(|_| ItemError::Schema)
}
pub(super) fn position(hex: &str) -> ItemResult<GraphPosition> {
    let value = GraphPosition::try_from_hex(hex).map_err(|_| ItemError::InvalidPage)?;
    if value.to_string() != hex || value.as_bytes().len() > MAX_ITEM_POSITION_BYTES {
        return Err(ItemError::InvalidPage);
    }
    Ok(value)
}
pub(super) fn name(value: &str) -> ItemResult<String> {
    use unicode_normalization::UnicodeNormalization;
    let value: String = value.nfc().collect();
    validate_text(&value, MAX_ITEM_TITLE_BYTES)?;
    if value.is_empty() || value == "." || value == ".." || value.contains('/') {
        return Err(ItemError::InvalidMutation);
    }
    Ok(value)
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
pub(super) fn metadata(bytes: &[u8]) -> ItemResult<()> {
    if bytes.is_empty() || bytes.len() > MAX_ITEM_SHARD_BYTES {
        return Err(ItemError::Capacity);
    }
    let m = LoroDoc::decode_import_blob_meta(bytes, true).map_err(|_| ItemError::InvalidBatch)?;
    if m.mode != EncodedBlobMode::Updates {
        return Err(ItemError::InvalidBatch);
    }
    Ok(())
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
    pub fn new(doc: &LoroDoc, kind: ItemShardKind) -> Self {
        let graph_id = doc.get_graph(kind.name()).id();
        let header_id = doc.get_map("shard").id();
        let dirty = Arc::new(Mutex::new(Dirty::default()));
        let captured = dirty.clone();
        let subscription = doc.subscribe_root(Arc::new(move |event| {
            let mut dirty = captured.lock().expect("item event collector poisoned");
            for entry in event.events {
                if entry.target == &header_id {
                    // The immutable header is checked against its SQL mapping at publication.
                } else if entry.target == &graph_id {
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

pub(super) fn kind_name(kind: ItemContentKind) -> &'static str {
    match kind {
        ItemContentKind::Metadata => "metadata",
        ItemContentKind::Text => "text",
        ItemContentKind::Structured => "structured",
        ItemContentKind::File => "file",
    }
}
pub(super) fn parse_kind(kind: &str) -> ItemResult<ItemContentKind> {
    match kind {
        "metadata" => Ok(ItemContentKind::Metadata),
        "text" => Ok(ItemContentKind::Text),
        "structured" => Ok(ItemContentKind::Structured),
        "file" => Ok(ItemContentKind::File),
        _ => Err(ItemError::Schema),
    }
}
pub(super) fn scalar_string(map: &LoroMap, key: &str) -> ItemResult<Option<String>> {
    match map.get(key) {
        None => Ok(None),
        Some(ValueOrContainer::Value(LoroValue::String(s))) => Ok(Some(s.to_string())),
        _ => Err(ItemError::Schema),
    }
}
pub(super) fn write_properties(meta: &LoroMap, values: &ItemProperties) -> ItemResult<()> {
    super::properties::write(meta, values)
}
pub(super) fn read_properties(meta: &LoroMap) -> ItemResult<ItemProperties> {
    super::properties::read(meta)
}

pub(super) fn identifier(value: &str) -> ItemResult<String> {
    use unicode_normalization::UnicodeNormalization;
    let value: String = value.nfc().collect();
    if !valid_id(&value) {
        return Err(ItemError::InvalidMutation);
    }
    Ok(value)
}
pub(super) fn normalize_types(values: &[String]) -> ItemResult<Vec<String>> {
    let types = values
        .iter()
        .map(|v| identifier(v))
        .collect::<ItemResult<BTreeSet<_>>>()?;
    if types.len() > 64 {
        return Err(ItemError::Capacity);
    }
    Ok(types.into_iter().collect())
}
pub(super) fn write_types(meta: &LoroMap, values: &[String]) -> ItemResult<()> {
    let types = meta
        .ensure_mergeable_map("types")
        .map_err(|_| ItemError::Crdt)?;
    for value in normalize_types(values)? {
        types.insert(&value, true).map_err(|_| ItemError::Crdt)?;
    }
    Ok(())
}
pub(super) fn edit_type(meta: &LoroMap, value: &str, add: bool) -> ItemResult<()> {
    let value = identifier(value)?;
    let types = meta
        .ensure_mergeable_map("types")
        .map_err(|_| ItemError::Crdt)?;
    if add {
        types.insert(&value, true).map_err(|_| ItemError::Crdt)?;
    } else {
        types.delete(&value).map_err(|_| ItemError::Crdt)?;
    }
    read_types(meta)?;
    Ok(())
}
pub(super) fn read_types(meta: &LoroMap) -> ItemResult<Vec<String>> {
    let Some(ValueOrContainer::Container(Container::Map(map))) = meta.get("types") else {
        return Err(ItemError::Schema);
    };
    let LoroValue::Map(values) = map.get_value() else {
        return Err(ItemError::Schema);
    };
    let mut types = Vec::with_capacity(values.len());
    for (key, value) in values.iter() {
        if value != &LoroValue::Bool(true) || identifier(key)? != *key {
            return Err(ItemError::Schema);
        }
        types.push(key.clone());
    }
    normalize_types(&types)
}
pub(super) fn edge_name(relation: &str, value: &str) -> ItemResult<String> {
    if relation == DIRECTORY_RELATION {
        name(value)
    } else {
        validate_text(value, MAX_ITEM_TITLE_BYTES)?;
        Ok(value.to_owned())
    }
}
pub(super) fn check_keys(meta: &LoroMap, keys: &[&str]) -> ItemResult<()> {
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
    check_keys(
        &meta,
        &[
            "id",
            "created_by",
            "kind",
            "types",
            "schema_registration",
            "title",
            "properties",
            "body_ref",
            "file",
        ],
    )?;
    let public_id = text(&meta, "id")?;
    node_id(&public_id)?;
    let kind = parse_kind(&scalar_string(&meta, "kind")?.ok_or(ItemError::Schema)?)?;
    let title = scalar_string(&meta, "title")?.ok_or(ItemError::Schema)?;
    validate_text(&title, MAX_ITEM_TITLE_BYTES)?;
    let types = read_types(&meta)?;
    let properties = read_properties(&meta)?;
    let body_ref = scalar_string(&meta, "body_ref")?;
    if (kind.has_body() && body_ref.as_deref() != Some(public_id.as_str()))
        || (!kind.has_body() && body_ref.is_some())
    {
        return Err(ItemError::Schema);
    }
    let file = if kind == ItemContentKind::File {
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
            id: public_id,
            kind,
            types,
            title,
            file,
            alive: record.alive,
        },
        properties,
        body_ref,
    }))
}
pub(super) fn set_file(meta: &LoroMap, file: &ItemFile) -> ItemResult<()> {
    validate_file(file)?;
    // One map register keeps hash, length, and media type on the same revision.
    meta.insert(
        "file",
        serde_json::to_string(file).map_err(|_| ItemError::InvalidMutation)?,
    )
    .map_err(|_| ItemError::Crdt)
}

pub(super) fn text(map: &LoroMap, key: &str) -> ItemResult<String> {
    scalar_string(map, key)?.ok_or(ItemError::Schema)
}
impl ItemShardKind {
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Items => "items",
            Self::Entries => "entries",
        }
    }
    pub(super) fn parse(s: &str) -> ItemResult<Self> {
        match s {
            "items" => Ok(Self::Items),
            "entries" => Ok(Self::Entries),
            _ => Err(ItemError::Schema),
        }
    }
}
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Placement {
    pub parent_id: String,
    pub position: Vec<u8>,
}
pub(super) fn set_placement(graph: &LoroGraph, edge: GraphEdgeId, p: &Placement) -> ItemResult<()> {
    node_id(&p.parent_id)?;
    if p.position.is_empty() || p.position.len() > MAX_ITEM_POSITION_BYTES {
        return Err(ItemError::Capacity);
    }
    GraphPosition::try_from_bytes(p.position.clone()).map_err(|_| ItemError::InvalidMutation)?;
    graph
        .edge_meta(edge)
        .map_err(|_| ItemError::Crdt)?
        .insert(
            "placement",
            serde_json::to_string(p).map_err(|_| ItemError::Crdt)?,
        )
        .map_err(|_| ItemError::Crdt)
}
pub(super) fn prefix(version: &[ItemPeerVersion], peer: u64) -> u32 {
    version
        .iter()
        .find(|v| v.peer_id == peer)
        .map_or(0, |v| v.counter)
}
pub(super) fn dominates(local: &[ItemPeerVersion], required: &[ItemPeerVersion]) -> bool {
    required
        .iter()
        .all(|v| prefix(local, v.peer_id) >= v.counter)
}
