use super::*;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use fractional_index::FractionalIndex;
use loro::{
    Container, ContainerTrait, EncodedBlobMode, ImportBlobOutcome, ImportStatus, Index, LoroDoc,
    LoroError, LoroMap, LoroValue, Subscription, ValueOrContainer, VersionVector, event::Diff,
};
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
};

// Organization v4 entity map keys. The root keys encode the public UUID bytes.
pub(super) const HEADER: &str = "i";
pub(super) const NAME: &str = "n";
pub(super) const PLACEMENT: &str = "l";
pub(super) const TITLE: &str = "h";
pub(super) const FILE: &str = "f";
pub(super) const SCHEMA_REGISTRATION: &str = "s";
pub(super) const TYPE_PREFIX: &str = "t";
pub(super) const PROPERTIES: &str = "p";
pub(super) const DELETES: &str = "d";

pub(super) fn entity_key(id: uuid::Uuid) -> String {
    URL_SAFE_NO_PAD.encode(id.as_bytes())
}

fn decode_entity_key(key: &str) -> ItemResult<uuid::Uuid> {
    let mut bytes = [0; 16];
    if key.len() != 22 || URL_SAFE_NO_PAD.decode_slice(key, &mut bytes) != Ok(16) {
        return Err(ItemError::Schema);
    }
    Ok(uuid::Uuid::from_bytes(bytes))
}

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
pub(super) fn position_bytes(bytes: Vec<u8>) -> ItemResult<FractionalIndex> {
    if bytes.len() > MAX_ITEM_POSITION_BYTES || bytes.last() != Some(&0x80) {
        return Err(ItemError::InvalidPage);
    }
    Ok(FractionalIndex::from_bytes(bytes))
}
pub(super) fn position(hex: &str) -> ItemResult<FractionalIndex> {
    if hex.len() > 2 * MAX_ITEM_POSITION_BYTES
        || !hex.len().is_multiple_of(2)
        || !hex
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'A'..=b'F').contains(&b))
    {
        return Err(ItemError::InvalidPage);
    }
    position_bytes(FractionalIndex::from_hex_string(hex).as_bytes().to_vec())
}
pub(super) fn loro_error(err: LoroError) -> ItemError {
    if err.memory_limit_info().is_some() {
        return ItemError::Capacity;
    }
    match err {
        LoroError::ConcurrentOpsWithSamePeerID { .. } | LoroError::UsedOpID { .. } => {
            ItemError::Conflict
        }
        _ => ItemError::Crdt,
    }
}
pub(super) fn import_error(error: LoroError, invalid: ItemError) -> ItemError {
    match loro_error(error) {
        ItemError::Crdt => invalid,
        other => other,
    }
}

pub(super) fn import(
    doc: &LoroDoc,
    blobs: &[Vec<u8>],
    invalid: ItemError,
) -> ItemResult<ImportStatus> {
    let result = doc
        .import_batch_detailed(blobs)
        .map_err(|error| import_error(error, invalid.clone()))?;
    let failed = result.rollback_error.or_else(|| {
        result.blobs.into_iter().find_map(|outcome| {
            if let ImportBlobOutcome::Failed(error) = outcome {
                Some(error)
            } else {
                None
            }
        })
    });
    if let Some(error) = failed {
        return Err(import_error(error, invalid));
    }
    Ok(result.status)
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
struct Dirty {
    ids: BTreeSet<uuid::Uuid>,
    invalid: bool,
}
impl Dirty {
    fn mark(&mut self, key: &str) {
        match decode_entity_key(key) {
            Ok(id) => {
                self.ids.insert(id);
            }
            Err(_) => self.invalid = true,
        }
    }
}
pub(super) struct Watch {
    dirty: Arc<Mutex<Dirty>>,
    _subscription: Subscription,
}
impl Watch {
    pub fn new(doc: &LoroDoc, kind: ItemShardKind) -> Self {
        let root = doc.get_map(kind.name()).id();
        let header = doc.get_map("shard").id();
        let dirty = Arc::new(Mutex::new(Dirty::default()));
        let captured = dirty.clone();
        let subscription = doc.subscribe_root(Arc::new(move |event| {
            let mut dirty = captured.lock().expect("item event collector poisoned");
            for entry in event.events {
                if entry.target == &header {
                    continue;
                }
                match entry.path {
                    [(id, _)] if id == &root => match entry.diff {
                        Diff::Map(change) => {
                            for key in change.updated.keys() {
                                dirty.mark(key);
                            }
                        }
                        _ => dirty.invalid = true,
                    },
                    [(id, _), (_, Index::Key(key)), ..] if id == &root => dirty.mark(key),
                    _ => dirty.invalid = true,
                }
            }
        }));
        Self {
            dirty,
            _subscription: subscription,
        }
    }
    pub fn take(&self) -> ItemResult<BTreeSet<uuid::Uuid>> {
        let dirty = std::mem::take(&mut *self.dirty.lock().map_err(|_| ItemError::Crdt)?);
        if dirty.invalid {
            return Err(ItemError::Schema);
        }
        Ok(dirty.ids)
    }
}

pub(super) fn optional_map(map: &LoroMap, key: &str) -> ItemResult<Option<LoroMap>> {
    match map.get(key) {
        None => Ok(None),
        Some(ValueOrContainer::Container(Container::Map(child))) => Ok(Some(child)),
        _ => Err(ItemError::Schema),
    }
}
pub(super) fn entity(root: &LoroMap, id: uuid::Uuid) -> ItemResult<LoroMap> {
    optional_map(root, &entity_key(id))?.ok_or(ItemError::InvalidBatch)
}

// Only the allocation owner creates each public UUID. Its initial maps share
// the birth change; replicas creating an absent field later need a shared ID.
pub(super) fn create_entity(root: &LoroMap, id: uuid::Uuid) -> ItemResult<LoroMap> {
    root.insert_container(&entity_key(id), LoroMap::new())
        .map_err(loro_error)
}

pub(super) fn ensure_map(meta: &LoroMap, key: &str) -> ItemResult<LoroMap> {
    match optional_map(meta, key)? {
        Some(map) => Ok(map),
        None => meta.ensure_mergeable_map(key).map_err(loro_error),
    }
}

pub(super) fn alive(meta: &LoroMap) -> ItemResult<bool> {
    let Some(tags) = optional_map(meta, DELETES)? else {
        return Ok(true);
    };
    for key in tags.keys() {
        node_id(&key).map_err(|_| ItemError::Schema)?;
        if !matches!(
            tags.get(&key),
            Some(ValueOrContainer::Value(LoroValue::Bool(true)))
        ) {
            return Err(ItemError::Schema);
        }
    }
    Ok(tags.is_empty())
}
pub(super) fn delete(meta: &LoroMap) -> ItemResult<()> {
    meta.ensure_mergeable_map(DELETES)
        .map_err(loro_error)?
        .insert(&uuid::Uuid::new_v4().to_string(), true)
        .map_err(loro_error)
}
pub(super) fn restore(meta: &LoroMap) -> ItemResult<()> {
    if let Some(tags) = optional_map(meta, DELETES)? {
        // Clear observed keys, retaining the shared map identity for unseen concurrent deletes.
        tags.clear().map_err(loro_error)?;
    }
    Ok(())
}
pub(super) fn set_item_header(
    meta: &LoroMap,
    kind: ItemContentKind,
    batch: uuid::Uuid,
) -> ItemResult<()> {
    let mut bytes = [0; 17];
    bytes[0] = match kind {
        ItemContentKind::Metadata => 0,
        ItemContentKind::Text => 1,
        ItemContentKind::Structured => 2,
        ItemContentKind::File => 3,
    };
    bytes[1..].copy_from_slice(batch.as_bytes());
    meta.insert(HEADER, LoroValue::Binary(bytes.to_vec().into()))
        .map_err(loro_error)
}

pub(super) struct EdgeHeader {
    pub child: uuid::Uuid,
    pub created_by: uuid::Uuid,
    pub relation: String,
}

pub(super) fn set_edge_header(
    meta: &LoroMap,
    child: uuid::Uuid,
    batch: uuid::Uuid,
    relation: &str,
) -> ItemResult<()> {
    let mut bytes = Vec::with_capacity(32 + relation.len());
    bytes.extend_from_slice(child.as_bytes());
    bytes.extend_from_slice(batch.as_bytes());
    bytes.extend_from_slice(relation.as_bytes());
    meta.insert(HEADER, LoroValue::Binary(bytes.into()))
        .map_err(loro_error)
}

pub(super) fn edge_header(meta: &LoroMap) -> ItemResult<EdgeHeader> {
    let Some(ValueOrContainer::Value(LoroValue::Binary(bytes))) = meta.get(HEADER) else {
        return Err(ItemError::InvalidBatch);
    };
    let (child, rest) = bytes.split_at_checked(16).ok_or(ItemError::InvalidBatch)?;
    let (batch, relation) = rest.split_at_checked(16).ok_or(ItemError::InvalidBatch)?;
    let relation = std::str::from_utf8(relation).map_err(|_| ItemError::InvalidBatch)?;
    Ok(EdgeHeader {
        child: uuid::Uuid::from_slice(child).map_err(|_| ItemError::InvalidBatch)?,
        created_by: uuid::Uuid::from_slice(batch).map_err(|_| ItemError::InvalidBatch)?,
        relation: relation.to_owned(),
    })
}

pub(super) fn set_string(meta: &LoroMap, key: &str, value: &str) -> ItemResult<()> {
    if value.is_empty() {
        if meta.get(key).is_none() {
            return Ok(());
        }
        meta.delete(key).map_err(loro_error)
    } else {
        meta.insert(key, value).map_err(loro_error)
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
// A type is a set member with a single boolean value. Each prefixed key is an
// independent LWW register, including when two replicas first add different types.
pub(super) fn write_types(meta: &LoroMap, values: &[String]) -> ItemResult<()> {
    for value in values {
        meta.insert(&format!("{TYPE_PREFIX}{value}"), true)
            .map_err(loro_error)?;
    }
    Ok(())
}
pub(super) fn edit_type(meta: &LoroMap, value: &str, add: bool) -> ItemResult<()> {
    let key = format!("{TYPE_PREFIX}{}", identifier(value)?);
    if add {
        meta.insert(&key, true).map_err(loro_error)?;
    } else if meta.get(&key).is_some() {
        meta.delete(&key).map_err(loro_error)?;
    }
    // Projection validates the type count before this command commits.
    Ok(())
}
pub(super) fn entity_types(meta: &LoroMap, fields: &[&str]) -> ItemResult<Vec<String>> {
    let mut types = Vec::new();
    for key in meta.keys() {
        if let Some(type_id) = key.strip_prefix(TYPE_PREFIX) {
            if identifier(type_id)? != type_id
                || !matches!(
                    meta.get(&key),
                    Some(ValueOrContainer::Value(LoroValue::Bool(true)))
                )
            {
                return Err(ItemError::Schema);
            }
            types.push(type_id.to_owned());
        } else if !fields.contains(&key.as_str()) {
            return Err(ItemError::Schema);
        }
    }
    if types.len() > 64 {
        return Err(ItemError::Capacity);
    }
    types.sort_unstable();
    Ok(types)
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
pub(super) fn read_item(meta: &LoroMap, id: uuid::Uuid) -> ItemResult<(Item, uuid::Uuid)> {
    let types = entity_types(
        meta,
        &[
            HEADER,
            TITLE,
            FILE,
            SCHEMA_REGISTRATION,
            PROPERTIES,
            DELETES,
        ],
    )?;
    let Some(ValueOrContainer::Value(LoroValue::Binary(bytes))) = meta.get(HEADER) else {
        return Err(ItemError::InvalidBatch);
    };
    let (tag, batch) = bytes.split_first().ok_or(ItemError::InvalidBatch)?;
    let kind = match tag {
        0 => ItemContentKind::Metadata,
        1 => ItemContentKind::Text,
        2 => ItemContentKind::Structured,
        3 => ItemContentKind::File,
        _ => return Err(ItemError::Schema),
    };
    let batch = uuid::Uuid::from_slice(batch).map_err(|_| ItemError::InvalidBatch)?;
    let public_id = id.to_string();
    let title = scalar_string(meta, TITLE)?.unwrap_or_default();
    validate_text(&title, MAX_ITEM_TITLE_BYTES)?;
    let properties = read_properties(meta)?;
    let body_ref = kind.has_body().then(|| public_id.clone());
    let file = if kind == ItemContentKind::File {
        let Some(ValueOrContainer::Value(LoroValue::Binary(bytes))) = meta.get(FILE) else {
            return Err(ItemError::Schema);
        };
        let file: ItemFile = serde_json::from_slice(&bytes).map_err(|_| ItemError::Schema)?;
        validate_file(&file)?;
        Some(file)
    } else {
        if meta.get(FILE).is_some() {
            return Err(ItemError::Schema);
        }
        None
    };
    Ok((
        Item {
            summary: ItemSummary {
                id: public_id,
                kind,
                types,
                title,
                file,
                alive: alive(meta)?,
            },
            properties,
            body_ref,
        },
        batch,
    ))
}
pub(super) fn set_file(meta: &LoroMap, file: &ItemFile) -> ItemResult<()> {
    validate_file(file)?;
    // One map register keeps hash, length, and media type on the same revision.
    meta.insert(
        FILE,
        LoroValue::Binary(
            serde_json::to_vec(file)
                .map_err(|_| ItemError::InvalidMutation)?
                .into(),
        ),
    )
    .map_err(|_| ItemError::Crdt)
}

pub(super) fn text(map: &LoroMap, key: &str) -> ItemResult<String> {
    scalar_string(map, key)?.ok_or(ItemError::Schema)
}
impl ItemShardKind {
    pub(super) fn bucket_for_id(self, id: &str) -> ItemResult<Option<i32>> {
        match self {
            Self::Items => Ok(None),
            Self::Entries => Ok(Some(i32::from(node_id(id)?.as_bytes()[0]))),
        }
    }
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
pub(super) struct Placement {
    pub parent_id: String,
    pub position: Vec<u8>,
}
pub(super) fn set_placement(meta: &LoroMap, p: &Placement) -> ItemResult<()> {
    let parent = node_id(&p.parent_id)?;
    if p.position.is_empty() || p.position.len() > MAX_ITEM_POSITION_BYTES {
        return Err(ItemError::Capacity);
    }
    if p.position.last() != Some(&0x80) {
        return Err(ItemError::InvalidMutation);
    }
    let mut bytes = Vec::with_capacity(16 + p.position.len());
    bytes.extend_from_slice(parent.as_bytes());
    bytes.extend_from_slice(&p.position);
    meta.insert(PLACEMENT, LoroValue::Binary(bytes.into()))
        .map_err(loro_error)
}
pub(super) fn placement(meta: &LoroMap) -> ItemResult<Placement> {
    let Some(ValueOrContainer::Value(LoroValue::Binary(bytes))) = meta.get(PLACEMENT) else {
        return Err(ItemError::InvalidBatch);
    };
    let (parent, position) = bytes.split_at_checked(16).ok_or(ItemError::InvalidBatch)?;
    let parent = uuid::Uuid::from_slice(parent).map_err(|_| ItemError::InvalidBatch)?;
    if position.is_empty() || position.len() > MAX_ITEM_POSITION_BYTES {
        return Err(ItemError::Capacity);
    }
    if position.last() != Some(&0x80) {
        return Err(ItemError::InvalidBatch);
    }
    Ok(Placement {
        parent_id: parent.to_string(),
        position: position.to_vec(),
    })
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
