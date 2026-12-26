use super::*;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use fractional_index::FractionalIndex;
use loro::{
    Container, ContainerID, ContainerTrait, ContainerType, EncodedBlobMode, ImportBlobOutcome,
    ImportStatus, Index, LoroDoc, LoroError, LoroMap, LoroValue, Subscription, ValueOrContainer,
    VersionVector, event::Diff,
};
use std::{
    collections::{BTreeMap, BTreeSet},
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
pub(super) const PROPERTY_PREFIX: &str = "p";
pub(super) const DELETES: &str = "d";
const MANAGED_DELETE: &str = "managed:";

pub(super) fn entity_key(id: uuid::Uuid) -> String {
    URL_SAFE_NO_PAD.encode(id.as_bytes())
}

pub(super) fn decode_entity_key(key: &str) -> ItemResult<uuid::Uuid> {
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
pub(super) fn properties_json(properties: &ItemProperties, limit: usize) -> ItemResult<String> {
    if properties.keys().any(|key| !valid_id(key)) {
        return Err(ItemError::InvalidMutation);
    }
    let json = serde_json::to_string(properties).map_err(|_| ItemError::InvalidMutation)?;
    if json.len() > limit {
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
    if version.len() > MAX_SPACE_PEERS || !valid_prefixes(version) {
        return Err(ItemError::InvalidVersion);
    }
    serde_json::to_vec(version).map_err(|_| ItemError::InvalidVersion)
}
pub(super) fn encode_space_version(version: &[ItemPeerVersion]) -> ItemResult<Vec<u8>> {
    if !valid_space_version(version) {
        return Err(ItemError::InvalidVersion);
    }
    serde_json::to_vec(version).map_err(|_| ItemError::InvalidVersion)
}
pub(super) fn decode_space_version(bytes: &[u8]) -> ItemResult<ItemVersion> {
    let version: ItemVersion = serde_json::from_slice(bytes).map_err(|_| ItemError::Schema)?;
    if !valid_space_version(&version) {
        return Err(ItemError::Schema);
    }
    Ok(version)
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

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct EntityDiff {
    pub full: bool,
    pub types_changed: bool,
    pub properties: BTreeSet<String>,
}

#[derive(Default)]
struct Dirty {
    entities: BTreeMap<uuid::Uuid, EntityDiff>,
    invalid: bool,
}
impl Dirty {
    fn entry(&mut self, key: &str) -> Option<&mut EntityDiff> {
        match decode_entity_key(key) {
            Ok(id) => Some(self.entities.entry(id).or_default()),
            Err(_) => {
                self.invalid = true;
                None
            }
        }
    }
    fn mark_full(&mut self, key: &str) {
        if let Some(diff) = self.entry(key) {
            diff.full = true;
            diff.properties.clear();
        }
    }
    fn mark_core(&mut self, key: &str) {
        let _ = self.entry(key);
    }
    fn mark_types(&mut self, key: &str) {
        if let Some(diff) = self.entry(key) {
            diff.types_changed = true;
        }
    }
    fn mark_property(&mut self, key: &str, property: &str) {
        if let Some(diff) = self.entry(key)
            && !diff.full
        {
            diff.properties.insert(property.to_owned());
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
                                dirty.mark_full(key);
                            }
                        }
                        _ => dirty.invalid = true,
                    },
                    [(id, _), (_, Index::Key(key))] if id == &root => match entry.diff {
                        Diff::Map(change) => {
                            for field in change.updated.keys() {
                                if let Some(prop) = field.strip_prefix(PROPERTY_PREFIX) {
                                    dirty.mark_property(key, prop);
                                } else if field.starts_with(TYPE_PREFIX) {
                                    dirty.mark_types(key);
                                } else {
                                    dirty.mark_core(key);
                                }
                            }
                        }
                        _ => dirty.mark_full(key),
                    },
                    [(id, _), (_, Index::Key(key)), (_, Index::Key(field)), ..] if id == &root => {
                        if let Some(prop) = field.strip_prefix(PROPERTY_PREFIX) {
                            dirty.mark_property(key, prop);
                        } else if field.as_str() == DELETES {
                            dirty.mark_core(key);
                        } else {
                            dirty.mark_full(key);
                        }
                    }
                    [(id, _), (_, Index::Key(key)), ..] if id == &root => dirty.mark_full(key),
                    _ => dirty.invalid = true,
                }
            }
        }));
        Self {
            dirty,
            _subscription: subscription,
        }
    }
    pub fn take(&self) -> ItemResult<BTreeMap<uuid::Uuid, EntityDiff>> {
        let dirty = std::mem::take(&mut *self.dirty.lock().map_err(|_| ItemError::Crdt)?);
        if dirty.invalid {
            return Err(ItemError::Schema);
        }
        Ok(dirty.entities)
    }
}

fn optional_map(map: &LoroMap, key: &str) -> ItemResult<Option<LoroMap>> {
    match map.get(key) {
        None => Ok(None),
        Some(ValueOrContainer::Container(Container::Map(child))) => Ok(Some(child)),
        _ => Err(ItemError::Schema),
    }
}
pub(super) fn entity(root: &LoroMap, id: uuid::Uuid) -> ItemResult<LoroMap> {
    let key = entity_key(id);
    match mergeable_map(root, &key)? {
        Some(map) => Ok(map),
        None if root.get_last_editor(&key).is_some() => Err(ItemError::Schema),
        None => Err(ItemError::InvalidBatch),
    }
}

pub(super) fn verify_entity_owner(
    root: &LoroMap,
    id: uuid::Uuid,
    meta: &LoroMap,
    owner: u64,
) -> ItemResult<()> {
    let key = entity_key(id);
    if meta.id() != ContainerID::new_mergeable(&root.id(), &key, ContainerType::Map) {
        return Err(ItemError::Schema);
    }
    if root.get_last_editor(&key) != Some(owner) || meta.get_last_editor(HEADER) != Some(owner) {
        return Err(ItemError::InvalidBatch);
    }
    Ok(())
}

// Every public Item and Edge uses a deterministic mergeable map keyed by its UUID.
pub(super) fn create_entity(root: &LoroMap, id: uuid::Uuid) -> ItemResult<LoroMap> {
    let key = entity_key(id);
    // An attached map retains the last editor for both visible and deleted keys.
    if root.get_last_editor(&key).is_some() {
        return Err(ItemError::Conflict);
    }
    root.ensure_mergeable_map(&key).map_err(loro_error)
}

pub(super) fn mergeable_entity_target(
    id: &ContainerID,
    root_id: &ContainerID,
) -> ItemResult<Option<(String, bool)>> {
    let mut current = id.clone();
    let mut direct_child: Option<(String, ContainerType)> = None;
    while let Some((parent, key, container_type)) = current.parse_mergeable() {
        if &parent == root_id {
            if container_type != ContainerType::Map {
                return Err(ItemError::Schema);
            }
            let is_deletes = match direct_child {
                Some((child_key, child_type)) if child_key == DELETES => {
                    if child_type != ContainerType::Map {
                        return Err(ItemError::Schema);
                    }
                    true
                }
                _ => false,
            };
            return Ok(Some((key, is_deletes)));
        }
        direct_child = Some((key, container_type));
        current = parent;
    }
    Ok(None)
}

pub(super) fn mergeable_map(meta: &LoroMap, key: &str) -> ItemResult<Option<LoroMap>> {
    let child = optional_map(meta, key)?;
    if let Some(child) = &child
        && child.id() != ContainerID::new_mergeable(&meta.id(), key, ContainerType::Map)
    {
        return Err(ItemError::Schema);
    }
    Ok(child)
}

pub(super) fn delete_tags(meta: &LoroMap, has_tag_ops: bool) -> ItemResult<Option<LoroMap>> {
    let tags = mergeable_map(meta, DELETES)?;
    // Restore clears observed tags and keeps the parent register attached.
    if tags.is_none() && (has_tag_ops || meta.get_last_editor(DELETES).is_some()) {
        return Err(ItemError::Schema);
    }
    Ok(tags)
}

pub(super) fn alive(meta: &LoroMap) -> ItemResult<bool> {
    let Some(tags) = delete_tags(meta, false)? else {
        return Ok(true);
    };
    for key in tags.keys() {
        node_id(key.strip_prefix(MANAGED_DELETE).unwrap_or(&key)).map_err(|_| ItemError::Schema)?;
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
        .insert(&uuid::Uuid::now_v7().to_string(), true)
        .map_err(loro_error)
}
pub(super) fn restore(meta: &LoroMap) -> ItemResult<()> {
    if let Some(tags) = delete_tags(meta, false)? {
        // Clear only observed ordinary deletes, retaining authority tags and
        // the shared map identity for unseen concurrent deletes.
        for key in tags.keys() {
            if !key.starts_with(MANAGED_DELETE) {
                tags.delete(&key).map_err(loro_error)?;
            }
        }
    }
    Ok(())
}

pub(super) fn set_managed_hidden(meta: &LoroMap, tag: &str, hidden: bool) -> ItemResult<()> {
    node_id(tag)?;
    let key = format!("{MANAGED_DELETE}{tag}");
    if hidden {
        meta.ensure_mergeable_map(DELETES)
            .map_err(loro_error)?
            .insert(&key, true)
            .map_err(loro_error)?;
    } else if let Some(tags) = delete_tags(meta, false)?
        && tags.get(&key).is_some()
    {
        tags.delete(&key).map_err(loro_error)?;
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
    pub initial_placement: Placement,
    pub initial_name: String,
}

// Values shared by local append projection and validated CRDT readback.
pub(super) struct EdgeProjection {
    pub child: uuid::Uuid,
    pub created_by: uuid::Uuid,
    pub relation: String,
    pub placement: Placement,
    pub name: String,
    pub types: Vec<String>,
    pub properties: ItemProperties,
    pub alive: bool,
}

impl EdgeProjection {
    pub fn read(meta: &LoroMap) -> ItemResult<Self> {
        let types = entity_types(meta, &[HEADER, NAME, PLACEMENT, DELETES])?;
        let header = edge_header(meta)?;
        let placement = placement(meta, header.initial_placement)?;
        let name = current_name(meta, header.initial_name)?;
        if identifier(&header.relation)? != header.relation
            || edge_name(&header.relation, &name)? != name
        {
            return Err(ItemError::InvalidBatch);
        }
        Ok(Self {
            child: header.child,
            created_by: header.created_by,
            relation: header.relation,
            placement,
            name,
            types,
            properties: read_properties(meta)?,
            alive: alive(meta)?,
        })
    }
}

pub(super) fn set_edge_header(
    meta: &LoroMap,
    child: uuid::Uuid,
    batch: uuid::Uuid,
    relation: &str,
    initial: &Placement,
    name: &str,
) -> ItemResult<()> {
    // The built-in directory relation has discriminator zero. A fractional
    // position always ends in 0x80, so only its variable prefix is stored.
    let relation = if relation == DIRECTORY_RELATION {
        ""
    } else {
        relation
    };
    let position = initial.prefix()?;
    let mut bytes = Vec::with_capacity(50 + relation.len() + position.len() + name.len());
    bytes.extend_from_slice(child.as_bytes());
    bytes.extend_from_slice(batch.as_bytes());
    bytes.push(u8::try_from(relation.len()).map_err(|_| ItemError::InvalidMutation)?);
    bytes.extend_from_slice(relation.as_bytes());
    bytes.extend_from_slice(node_id(&initial.parent_id)?.as_bytes());
    bytes.push(u8::try_from(position.len()).map_err(|_| ItemError::Capacity)?);
    bytes.extend_from_slice(position);
    bytes.extend_from_slice(name.as_bytes());
    meta.insert(HEADER, LoroValue::Binary(bytes.into()))
        .map_err(loro_error)
}

pub(super) fn edge_header(meta: &LoroMap) -> ItemResult<EdgeHeader> {
    let Some(ValueOrContainer::Value(LoroValue::Binary(bytes))) = meta.get(HEADER) else {
        return Err(ItemError::InvalidBatch);
    };
    let (child, rest) = bytes.split_at_checked(16).ok_or(ItemError::InvalidBatch)?;
    let (batch, rest) = rest.split_at_checked(16).ok_or(ItemError::InvalidBatch)?;
    let (len, rest) = rest.split_first().ok_or(ItemError::InvalidBatch)?;
    let (relation, rest) = rest
        .split_at_checked(usize::from(*len))
        .ok_or(ItemError::InvalidBatch)?;
    let relation = if relation.is_empty() {
        DIRECTORY_RELATION
    } else {
        std::str::from_utf8(relation).map_err(|_| ItemError::InvalidBatch)?
    };
    let (parent, rest) = rest.split_at_checked(16).ok_or(ItemError::InvalidBatch)?;
    let (len, rest) = rest.split_first().ok_or(ItemError::InvalidBatch)?;
    let (position, name) = rest
        .split_at_checked(usize::from(*len))
        .ok_or(ItemError::InvalidBatch)?;
    let mut position = position.to_vec();
    position.push(0x80);
    let initial_name = std::str::from_utf8(name)
        .map_err(|_| ItemError::InvalidBatch)?
        .to_owned();
    if edge_name(relation, &initial_name)? != initial_name {
        return Err(ItemError::InvalidBatch);
    }
    Ok(EdgeHeader {
        child: uuid::Uuid::from_slice(child).map_err(|_| ItemError::InvalidBatch)?,
        created_by: uuid::Uuid::from_slice(batch).map_err(|_| ItemError::InvalidBatch)?,
        relation: relation.to_owned(),
        initial_placement: Placement {
            parent_id: uuid::Uuid::from_slice(parent)
                .map_err(|_| ItemError::InvalidBatch)?
                .to_string(),
            position,
        },
        initial_name,
    })
}

pub(super) fn current_name(meta: &LoroMap, initial: String) -> ItemResult<String> {
    match scalar_string(meta, NAME)? {
        Some(name) => Ok(name),
        None if meta.get_last_editor(NAME).is_none() => Ok(initial),
        None => Err(ItemError::InvalidBatch),
    }
}

pub(super) fn rename(meta: &LoroMap, name: &str) -> ItemResult<()> {
    if meta.get(NAME).is_none() && edge_header(meta)?.initial_name == name {
        return Ok(());
    }
    meta.insert(NAME, name).map_err(loro_error)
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
#[cfg(test)]
pub(super) fn initialize_properties(meta: &LoroMap, values: &ItemProperties) -> ItemResult<()> {
    super::properties::initialize(meta, values)
}
pub(super) fn validate_properties(values: &ItemProperties) -> ItemResult<()> {
    super::properties::validate_map(values)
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
    let types = canonical_types(values)?;
    if types.len() > MAX_ITEM_TYPES {
        return Err(ItemError::Capacity);
    }
    Ok(types)
}

pub(super) fn canonical_types(values: &[String]) -> ItemResult<Vec<String>> {
    let types = values
        .iter()
        .map(|v| identifier(v))
        .collect::<ItemResult<BTreeSet<_>>>()?;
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
    if add && meta.get(&key).is_none() {
        if meta
            .keys()
            .filter(|key| key.starts_with(TYPE_PREFIX))
            .count()
            >= MAX_ITEM_TYPES
        {
            return Err(ItemError::Capacity);
        }
        meta.insert(&key, true).map_err(loro_error)?;
    } else if !add && meta.get(&key).is_some() {
        meta.delete(&key).map_err(loro_error)?;
    }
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
        } else if let Some(prop_key) = key.strip_prefix(PROPERTY_PREFIX) {
            if !valid_id(prop_key) {
                return Err(ItemError::Schema);
            }
        } else if !fields.contains(&key.as_str()) {
            return Err(ItemError::Schema);
        }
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
    let types = entity_types(meta, &[HEADER, TITLE, FILE, SCHEMA_REGISTRATION, DELETES])?;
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
            Self::Entries => Ok(Some(i32::from(node_id(id)?.as_bytes()[15]))),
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
#[derive(PartialEq, Eq)]
pub(super) struct Placement {
    pub parent_id: String,
    pub position: Vec<u8>,
}

impl Placement {
    fn prefix(&self) -> ItemResult<&[u8]> {
        if self.position.is_empty() || self.position.len() > MAX_ITEM_POSITION_BYTES {
            return Err(ItemError::Capacity);
        }
        self.position
            .strip_suffix(&[0x80])
            .ok_or(ItemError::InvalidMutation)
    }

    fn encode(&self, bytes: &mut Vec<u8>) -> ItemResult<()> {
        let parent = node_id(&self.parent_id)?;
        self.prefix()?;
        bytes.extend_from_slice(parent.as_bytes());
        bytes.extend_from_slice(&self.position);
        Ok(())
    }

    fn decode(bytes: &[u8]) -> ItemResult<Self> {
        let (parent, position) = bytes.split_at_checked(16).ok_or(ItemError::InvalidBatch)?;
        let parent = uuid::Uuid::from_slice(parent).map_err(|_| ItemError::InvalidBatch)?;
        if position.is_empty() || position.len() > MAX_ITEM_POSITION_BYTES {
            return Err(ItemError::Capacity);
        }
        if position.last() != Some(&0x80) {
            return Err(ItemError::InvalidBatch);
        }
        Ok(Self {
            parent_id: parent.to_string(),
            position: position.to_vec(),
        })
    }
}

pub(super) fn set_placement(meta: &LoroMap, value: &Placement) -> ItemResult<()> {
    // An equal first placement is a no-op. Subsequent moves always keep their
    // own LWW register, including a move back to the original parent/position.
    if meta.get(PLACEMENT).is_none() && edge_header(meta)?.initial_placement == *value {
        return Ok(());
    }
    let mut bytes = Vec::with_capacity(16 + value.position.len());
    value.encode(&mut bytes)?;
    meta.insert(PLACEMENT, LoroValue::Binary(bytes.into()))
        .map_err(loro_error)
}

pub(super) fn placement(meta: &LoroMap, initial: Placement) -> ItemResult<Placement> {
    match meta.get(PLACEMENT) {
        None if meta.get_last_editor(PLACEMENT).is_none() => Ok(initial),
        Some(ValueOrContainer::Value(LoroValue::Binary(bytes))) => Placement::decode(&bytes),
        _ => Err(ItemError::InvalidBatch),
    }
}
pub(super) fn prefix(version: &[ItemPeerVersion], peer: u64) -> u32 {
    version
        .binary_search_by_key(&peer, |v| v.peer_id)
        .map_or(0, |i| version[i].counter)
}
pub(super) fn dominates(local: &[ItemPeerVersion], required: &[ItemPeerVersion]) -> bool {
    required
        .iter()
        .all(|v| prefix(local, v.peer_id) >= v.counter)
}
