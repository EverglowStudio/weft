//! Pure-Rust parallel shard decoding and Item registry extraction for fast rebuild.
use super::bulk::ItemDirectory;
use crate::items::{
    ItemError, ItemManifest, ItemPeerVersion, ItemProperties, ItemResult, ItemShardKind,
    ItemSpaceKey, MAX_ITEM_ASSEMBLY_BYTES, MAX_ITEM_FRAGMENT_CHUNK_BYTES, MAX_ITEM_SHARD_BYTES,
    MAX_ITEM_SHARD_RECORDS, cache, crdt,
    entities::shard,
    graph_index::{self, EncodedPropertyRow},
    graph_schema::{self, DecodedDefinition, Registry},
    physical_keys,
};
use loro::{LoroDoc, VersionVector};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::Arc,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RebuildMode {
    Checkpoint,
    FromGenesis,
}

pub(super) struct RawChunk {
    pub change_sequence: i64,
    pub batch_id: String,
    pub offset: i32,
    pub total_bytes: i32,
    pub hash: String,
    pub raw: Vec<u8>,
}

pub(super) struct ShardDecodeInput {
    pub row: shard::Model,
    pub checkpoint: Option<Vec<u8>>,
    pub tail_chunks: Vec<RawChunk>,
    pub genesis_chunks: Vec<RawChunk>,
}

pub(super) struct DecodedItem {
    pub item_id: [u8; 16],
    pub public_id: String,
    pub doc_id: String,
    pub created_by: String,
    pub kind: &'static str,
    pub types: Vec<String>,
    pub types_json: String,
    pub alive: bool,
    pub file_hash: Option<String>,
    pub file_size: Option<i64>,
    pub media_type: Option<String>,
    pub projected_bytes: i64,
    pub title: String,
    pub title_sort: Vec<u8>,
    pub properties_json: String,
    pub body_ref: Option<String>,
    pub presence_names: Vec<String>,
    pub reference_targets: Vec<(String, Vec<[u8; 16]>)>,
    pub definition: Option<DecodedDefinition>,
}

pub(super) struct DecodedEdge {
    pub edge_id: [u8; 16],
    pub doc_id: String,
    pub created_by: String,
    pub parent_id: [u8; 16],
    pub child_id: [u8; 16],
    pub parent_key: i64,
    pub child_key: i64,
    pub relation: String,
    pub types: Vec<String>,
    pub types_json: String,
    pub position: Vec<u8>,
    pub alive: bool,
    pub projected_bytes: i64,
    pub name: String,
    pub properties_json: String,
    pub presence_names: Vec<String>,
    pub reference_targets: Vec<(String, Vec<[u8; 16]>)>,
    pub indexed_properties: Vec<EncodedPropertyRow>,
    pub times: BTreeMap<String, i64>,
    pub issues: Vec<(Vec<u8>, String)>,
}

pub(super) struct DecodedShard {
    pub items: Vec<DecodedItem>,
    pub edges: Vec<DecodedEdge>,
}

pub(super) struct ItemRegistryInput {
    pub local_id: i64,
    pub item_id: Vec<u8>,
    pub alive: bool,
    pub types_json: String,
    pub properties_json: String,
}

pub(super) struct DecodedItemRegistry {
    pub local_id: i64,
    pub item_id: Vec<u8>,
    pub indexed_properties: Vec<EncodedPropertyRow>,
    pub times: BTreeMap<String, i64>,
    pub issues: Vec<(Vec<u8>, String)>,
}

pub(super) fn validate_shard_row(
    row: &shard::Model,
    expected_kind: ItemShardKind,
) -> ItemResult<u64> {
    let valid_checkpoint = if row.checkpoint_sequence == 0 {
        row.snapshot_bytes == 0
            && row.snapshot_hash.is_empty()
            && row.checkpoint_version.is_empty()
            && row.tail_batches > 0
            && row.tail_bytes > 0
    } else {
        row.checkpoint_sequence > 0
            && row.snapshot_bytes > 0
            && row.snapshot_bytes as usize <= MAX_ITEM_SHARD_BYTES
            && row.snapshot_hash.len() == 32
            && !row.checkpoint_version.is_empty()
            && row.tail_batches >= 0
            && row.tail_bytes >= 0
            && (row.tail_batches == 0) == (row.tail_bytes == 0)
    };
    let estimated_bytes = usize::try_from(row.snapshot_bytes)
        .unwrap_or(0)
        .saturating_add(
            usize::try_from(row.tail_bytes)
                .unwrap_or(0)
                .saturating_mul(2),
        );
    if !valid_checkpoint
        || row.snapshot_bytes as usize > MAX_ITEM_SHARD_BYTES
        || row.tail_bytes as usize > MAX_ITEM_SHARD_BYTES
        || estimated_bytes > MAX_ITEM_SHARD_BYTES
        || row.records < 0
        || row.records as usize > MAX_ITEM_SHARD_RECORDS
        || row.revision < 1
    {
        return Err(ItemError::Schema);
    }
    let kind = ItemShardKind::parse(&row.kind)?;
    if kind != expected_kind
        || row.allocation_bucket != kind.bucket_for_id(&row.doc_id)?
        || row.records as usize > kind.record_limit()
    {
        return Err(ItemError::Schema);
    }
    row.allocation_owner.parse().map_err(|_| ItemError::Schema)
}

fn assemble_tail_blobs(
    chunks: &[RawChunk],
    checkpoint_sequence: i64,
    expected_batches: usize,
    expected_bytes: usize,
) -> ItemResult<Vec<Vec<u8>>> {
    let mut blobs = Vec::with_capacity(expected_batches);
    let mut total_tail_bytes = 0usize;
    let mut current: Option<(i64, &str, usize, &str, Vec<u8>)> = None;

    let finish = |entry: (i64, &str, usize, &str, Vec<u8>),
                  blobs: &mut Vec<Vec<u8>>,
                  total_tail_bytes: &mut usize|
     -> ItemResult<()> {
        let (_, _, total_bytes, hash, bytes) = entry;
        if bytes.len() != total_bytes || blake3::hash(&bytes).to_hex().as_str() != hash {
            return Err(ItemError::Schema);
        }
        crdt::metadata(&bytes).map_err(|_| ItemError::Schema)?;
        *total_tail_bytes = total_tail_bytes
            .checked_add(bytes.len())
            .ok_or(ItemError::Schema)?;
        blobs.push(bytes);
        Ok(())
    };

    for chunk in chunks {
        if chunk.change_sequence <= checkpoint_sequence {
            continue;
        }
        if chunk.offset < 0
            || chunk.total_bytes <= 0
            || chunk.total_bytes as usize > MAX_ITEM_SHARD_BYTES
            || chunk.raw.len() > MAX_ITEM_FRAGMENT_CHUNK_BYTES
        {
            return Err(ItemError::Schema);
        }
        let offset = chunk.offset as usize;
        let total_bytes = chunk.total_bytes as usize;
        let same_batch = current.as_ref().is_some_and(|(seq, id, _, _, _)| {
            *seq == chunk.change_sequence && *id == chunk.batch_id
        });
        if !same_batch {
            if let Some(entry) = current.take() {
                finish(entry, &mut blobs, &mut total_tail_bytes)?;
            }
            if offset != 0 {
                return Err(ItemError::Schema);
            }
            let mut bytes = Vec::with_capacity(total_bytes);
            bytes.extend_from_slice(&chunk.raw);
            current = Some((
                chunk.change_sequence,
                chunk.batch_id.as_str(),
                total_bytes,
                chunk.hash.as_str(),
                bytes,
            ));
        } else if let Some((_, _, expected_total, expected_hash, bytes)) = current.as_mut() {
            if offset != bytes.len()
                || total_bytes != *expected_total
                || chunk.hash.as_str() != *expected_hash
            {
                return Err(ItemError::Schema);
            }
            bytes.extend_from_slice(&chunk.raw);
        }
    }
    if let Some(entry) = current.take() {
        finish(entry, &mut blobs, &mut total_tail_bytes)?;
    }
    if blobs.len() != expected_batches || total_tail_bytes != expected_bytes {
        return Err(ItemError::Schema);
    }
    Ok(blobs)
}

fn reconstruct_checkpoint_doc(input: &mut ShardDecodeInput) -> ItemResult<LoroDoc> {
    let row = &input.row;
    let doc = if row.checkpoint_sequence > 0 {
        let bytes = input.checkpoint.take().ok_or(ItemError::Schema)?;
        if bytes.len() != row.snapshot_bytes as usize
            || blake3::hash(&bytes).as_bytes().as_slice() != row.snapshot_hash
        {
            return Err(ItemError::Schema);
        }
        let expected_vv =
            VersionVector::decode(&row.checkpoint_version).map_err(|_| ItemError::Schema)?;
        let doc = LoroDoc::from_snapshot_bytes(bytes.into())
            .map_err(|error| crdt::import_error(error, ItemError::Schema))?;
        if doc.state_vv() != expected_vv {
            return Err(ItemError::Schema);
        }
        doc
    } else {
        LoroDoc::new()
    };
    if row.tail_batches > 0 {
        let blobs = assemble_tail_blobs(
            &input.tail_chunks,
            row.checkpoint_sequence,
            row.tail_batches as usize,
            row.tail_bytes as usize,
        )?;
        for blob in &blobs {
            let status = crdt::import(&doc, std::slice::from_ref(blob), ItemError::Schema)?;
            if status.pending.is_some() {
                return Err(ItemError::Schema);
            }
        }
        if doc.oplog_vv() != doc.state_vv() {
            return Err(ItemError::Schema);
        }
    }
    Ok(doc)
}

fn advance_heads(heads: &mut BTreeMap<String, ItemPeerVersion>, manifest: &ItemManifest) {
    for id in &manifest.dependencies {
        heads.remove(id);
    }
    heads.retain(|_, writer| crdt::prefix(&manifest.base_version, writer.peer_id) < writer.counter);
    heads.insert(manifest.batch_id.clone(), manifest.writer.clone());
}

fn reconstruct_genesis_doc(
    input: &ShardDecodeInput,
    kind: ItemShardKind,
    expected_heads: &BTreeMap<String, ItemPeerVersion>,
    checkpoint_doc: &LoroDoc,
    manifests: &HashMap<String, ItemManifest>,
) -> ItemResult<LoroDoc> {
    let doc = LoroDoc::new();
    let watch = crdt::Watch::new(&doc, kind);
    let mut heads: BTreeMap<String, ItemPeerVersion> = BTreeMap::new();
    let mut blobs: Vec<Vec<u8>> = Vec::new();
    let mut blob_bytes = 0usize;

    let mut index = 0usize;
    while index < input.genesis_chunks.len() {
        let change_seq = input.genesis_chunks[index].change_sequence;
        let batch_id = input.genesis_chunks[index].batch_id.as_str();
        let start = index;
        while index < input.genesis_chunks.len()
            && input.genesis_chunks[index].change_sequence == change_seq
            && input.genesis_chunks[index].batch_id == batch_id
        {
            index += 1;
        }
        let manifest = manifests.get(batch_id).ok_or(ItemError::Schema)?;
        advance_heads(&mut heads, manifest);
        let matching_parts: Vec<_> = manifest
            .parts
            .iter()
            .filter(|part| part.doc_id == input.row.doc_id)
            .collect();
        let [part] = matching_parts.as_slice() else {
            return Err(ItemError::Schema);
        };
        let mut bytes = Vec::with_capacity(part.bytes as usize);
        for chunk in &input.genesis_chunks[start..index] {
            if chunk.offset < 0
                || chunk.offset as usize != bytes.len()
                || chunk.total_bytes <= 0
                || chunk.total_bytes as u32 != part.bytes
                || chunk.hash != part.hash
                || chunk.raw.len() > MAX_ITEM_FRAGMENT_CHUNK_BYTES
            {
                return Err(ItemError::Schema);
            }
            bytes.extend_from_slice(&chunk.raw);
        }
        if bytes.len() != part.bytes as usize || blake3::hash(&bytes).to_hex().as_str() != part.hash
        {
            return Err(ItemError::Schema);
        }
        crdt::metadata(&bytes).map_err(|_| ItemError::Schema)?;
        if !blobs.is_empty() && blob_bytes + bytes.len() > MAX_ITEM_ASSEMBLY_BYTES {
            let status = crdt::import(&doc, &blobs, ItemError::Schema)?;
            if status.pending.is_some() {
                return Err(ItemError::Schema);
            }
            blobs.clear();
            blob_bytes = 0;
        }
        blob_bytes += bytes.len();
        blobs.push(bytes);
    }
    if !blobs.is_empty() {
        let status = crdt::import(&doc, &blobs, ItemError::Schema)?;
        if status.pending.is_some() {
            return Err(ItemError::Schema);
        }
    }
    watch.take()?;
    if doc.state_vv() != checkpoint_doc.state_vv()
        || doc.oplog_vv() != doc.state_vv()
        || &heads != expected_heads
    {
        return Err(ItemError::Schema);
    }
    Ok(doc)
}

fn validate_shard_header(
    doc: &LoroDoc,
    key: &ItemSpaceKey,
    doc_id: &str,
    kind: ItemShardKind,
    owner: u64,
) -> ItemResult<()> {
    let header = doc.get_map("shard");
    crdt::check_keys(&header, &["id", "owner", "kind", "app_id", "workspace_id"])?;
    if crdt::text(&header, "app_id")? != key.app_id
        || crdt::text(&header, "workspace_id")? != key.workspace_id
        || crdt::text(&header, "id")? != doc_id
        || crdt::text(&header, "owner")? != owner.to_string()
        || crdt::text(&header, "kind")? != kind.name()
    {
        return Err(ItemError::InvalidBatch);
    }
    let other = match kind {
        ItemShardKind::Items => ItemShardKind::Entries,
        ItemShardKind::Entries => ItemShardKind::Items,
    };
    if !doc.get_map(other.name()).is_empty() {
        return Err(ItemError::Schema);
    }
    Ok(())
}

type PropertyReferences = Vec<(String, Vec<[u8; 16]>)>;

fn extract_dependencies(
    properties: &ItemProperties,
) -> ItemResult<(Vec<String>, PropertyReferences)> {
    let mut presence_names = Vec::with_capacity(properties.len());
    let mut reference_targets = Vec::new();
    for (name, value) in properties {
        presence_names.push(name.clone());
        let refs = graph_index::auxiliary::references(value);
        if !refs.is_empty() {
            let mut targets = Vec::with_capacity(refs.len());
            for target in refs {
                let id = crdt::node_id(target)?;
                targets.push(*id.as_bytes());
            }
            reference_targets.push((name.clone(), targets));
        }
    }
    Ok((presence_names, reference_targets))
}

#[allow(clippy::too_many_arguments)]
fn decode_one_shard(
    mut input: ShardDecodeInput,
    key: &ItemSpaceKey,
    kind: ItemShardKind,
    mode: RebuildMode,
    manifests: Option<&HashMap<String, ItemManifest>>,
    directory: Option<&ItemDirectory>,
    registry: Option<&Registry>,
    indexed: Option<&BTreeSet<String>>,
) -> ItemResult<DecodedShard> {
    cache::configure_global_budget();
    let allocation_owner = validate_shard_row(&input.row, kind)?;
    let expected_heads: BTreeMap<String, ItemPeerVersion> =
        serde_json::from_slice(&input.row.heads).map_err(|_| ItemError::Schema)?;
    let checkpoint_doc = reconstruct_checkpoint_doc(&mut input)?;
    let doc = match mode {
        RebuildMode::Checkpoint => checkpoint_doc,
        RebuildMode::FromGenesis => {
            let manifests = manifests.ok_or(ItemError::Schema)?;
            let genesis_doc =
                reconstruct_genesis_doc(&input, kind, &expected_heads, &checkpoint_doc, manifests)?;
            drop(checkpoint_doc);
            genesis_doc
        }
    };
    doc.set_memory_budget(
        loro::MemoryBudget::new()
            .with_max_kv_block_cache_bytes(cache::READ_SHARD_BLOCK_CACHE_BYTES),
    );
    doc.try_commit().map_err(crdt::loro_error)?;
    validate_shard_header(&doc, key, &input.row.doc_id, kind, allocation_owner)?;
    let root = doc.get_map(kind.name());
    let writer_owner = cache::writer(allocation_owner, &input.row.doc_id);
    let mut entity_ids = Vec::with_capacity(root.len());
    for raw_key in root.keys() {
        entity_ids.push(crdt::decode_entity_key(&raw_key)?);
    }
    entity_ids.sort_unstable();
    if entity_ids.len() != input.row.records as usize {
        return Err(ItemError::Schema);
    }
    match kind {
        ItemShardKind::Items => {
            let mut items = Vec::with_capacity(entity_ids.len());
            for id in entity_ids {
                let meta = crdt::entity(&root, id)?;
                let (value, batch) = crdt::read_item(&meta, id)?;
                crdt::verify_entity_owner(&root, id, &meta, writer_owner)?;
                let definition = graph_schema::extract_definition(&meta, &value)?;
                let types = crdt::canonical_types(&value.summary.types)?;
                let types_json =
                    serde_json::to_string(&value.summary.types).map_err(|_| ItemError::Schema)?;
                let properties_json =
                    crdt::properties_json(&value.properties, MAX_ITEM_SHARD_BYTES)?;
                let (presence_names, reference_targets) = extract_dependencies(&value.properties)?;
                let file = value.summary.file.as_ref();
                let projected_bytes = (properties_json.len()
                    + types_json.len()
                    + value.summary.title.len()
                    + 256
                    + file.map_or(0, |f| f.media_type.len() + f.hash.len()))
                    as i64;
                let title_sort = value.summary.title.as_bytes().to_vec();
                items.push(DecodedItem {
                    item_id: *id.as_bytes(),
                    public_id: value.summary.id,
                    doc_id: input.row.doc_id.clone(),
                    created_by: batch.to_string(),
                    kind: crdt::kind_name(value.summary.kind),
                    types,
                    types_json,
                    alive: value.summary.alive,
                    file_hash: file.map(|f| f.hash.clone()),
                    file_size: file.map(|f| f.size as i64),
                    media_type: file.map(|f| f.media_type.clone()),
                    projected_bytes,
                    title: value.summary.title,
                    title_sort,
                    properties_json,
                    body_ref: value.body_ref,
                    presence_names,
                    reference_targets,
                    definition,
                });
            }
            drop(doc);
            Ok(DecodedShard {
                items,
                edges: Vec::new(),
            })
        }
        ItemShardKind::Entries => {
            let directory = directory.ok_or(ItemError::Schema)?;
            let registry = registry.ok_or(ItemError::Schema)?;
            let indexed = indexed.ok_or(ItemError::Schema)?;
            let has_registry = !registry.is_empty();
            let mut edges = Vec::with_capacity(entity_ids.len());
            for id in entity_ids {
                let public_id = id.to_string();
                let meta = crdt::entity(&root, id)?;
                let raw_types = crdt::entity_types(
                    &meta,
                    &[crdt::HEADER, crdt::NAME, crdt::PLACEMENT, crdt::DELETES],
                )?;
                let header = crdt::edge_header(&meta)?;
                let created_by = header.created_by.to_string();
                let child_id_str = header.child.to_string();
                let placement = crdt::placement(&meta, header.initial_placement)?;
                let alive = crdt::alive(&meta)?;
                let relation = header.relation;
                if crdt::identifier(&relation)? != relation {
                    return Err(ItemError::InvalidBatch);
                }
                let name = crdt::current_name(&meta, header.initial_name)?;
                if crdt::edge_name(&relation, &name)? != name {
                    return Err(ItemError::InvalidBatch);
                }
                let property_values = crdt::read_properties(&meta)?;
                let properties_json =
                    crdt::properties_json(&property_values, MAX_ITEM_SHARD_BYTES)?;
                crdt::verify_entity_owner(&root, id, &meta, writer_owner)?;
                let parent_uuid = crdt::node_id(&placement.parent_id)?;
                let parent_bytes = *parent_uuid.as_bytes();
                let child_bytes = *header.child.as_bytes();
                let parent_key = directory.local_id(&parent_bytes)?;
                let child_key = directory.local_id(&child_bytes)?;
                let types = crdt::canonical_types(&raw_types)?;
                let types_json =
                    serde_json::to_string(&raw_types).map_err(|_| ItemError::Schema)?;
                let projected_bytes = (properties_json.len()
                    + types_json.len()
                    + relation.len()
                    + name.len()
                    + placement.position.len()
                    + 384) as i64;
                let (presence_names, reference_targets) = extract_dependencies(&property_values)?;
                let (indexed_properties, times) = if has_registry && !indexed.is_empty() {
                    graph_index::encode_indexed_values(&property_values, indexed)?
                } else {
                    (Vec::new(), BTreeMap::new())
                };
                let issues = if has_registry {
                    graph_schema::compute_owner_issues(
                        &public_id,
                        alive,
                        &raw_types,
                        &property_values,
                        Some((&relation, &placement.parent_id, &child_id_str)),
                        directory,
                        registry,
                    )?
                } else {
                    Vec::new()
                };
                edges.push(DecodedEdge {
                    edge_id: *id.as_bytes(),
                    doc_id: input.row.doc_id.clone(),
                    created_by,
                    parent_id: parent_bytes,
                    child_id: child_bytes,
                    parent_key,
                    child_key,
                    relation,
                    types,
                    types_json,
                    position: placement.position,
                    alive,
                    projected_bytes,
                    name,
                    properties_json,
                    presence_names,
                    reference_targets,
                    indexed_properties,
                    times,
                    issues,
                });
            }
            drop(doc);
            Ok(DecodedShard {
                items: Vec::new(),
                edges,
            })
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "The blocking decoder owns these frozen inputs across native and WASM executors."
)]
pub(super) async fn decode_shard_batch(
    inputs: Vec<ShardDecodeInput>,
    key: ItemSpaceKey,
    kind: ItemShardKind,
    mode: RebuildMode,
    manifests: Option<Arc<HashMap<String, ItemManifest>>>,
    directory: Option<Arc<ItemDirectory>>,
    registry: Option<Arc<Registry>>,
    indexed: Option<Arc<BTreeSet<String>>>,
) -> ItemResult<Vec<DecodedShard>> {
    if inputs.is_empty() {
        return Ok(Vec::new());
    }
    #[cfg(not(target_arch = "wasm32"))]
    {
        tokio::task::spawn_blocking(move || {
            let workers = std::thread::available_parallelism()
                .map(|count| count.get())
                .unwrap_or(1)
                .clamp(1, 8)
                .min(inputs.len());
            if workers <= 1 {
                return inputs
                    .into_iter()
                    .map(|input| {
                        decode_one_shard(
                            input,
                            &key,
                            kind,
                            mode,
                            manifests.as_deref(),
                            directory.as_deref(),
                            registry.as_deref(),
                            indexed.as_deref(),
                        )
                    })
                    .collect();
            }
            let total = inputs.len();
            let mut buckets: Vec<Vec<(usize, ShardDecodeInput)>> =
                (0..workers).map(|_| Vec::new()).collect();
            for (idx, input) in inputs.into_iter().enumerate() {
                buckets[idx % workers].push((idx, input));
            }
            let key_ref = &key;
            let manifests_ref = manifests.as_deref();
            let directory_ref = directory.as_deref();
            let registry_ref = registry.as_deref();
            let indexed_ref = indexed.as_deref();
            let mut ordered: Vec<Option<DecodedShard>> = (0..total).map(|_| None).collect();
            let mut first_error: Option<ItemError> = None;
            std::thread::scope(|scope| {
                let handles: Vec<_> = buckets
                    .into_iter()
                    .map(|bucket| {
                        scope.spawn(move || -> ItemResult<Vec<(usize, DecodedShard)>> {
                            let mut out = Vec::with_capacity(bucket.len());
                            for (idx, input) in bucket {
                                let decoded = decode_one_shard(
                                    input,
                                    key_ref,
                                    kind,
                                    mode,
                                    manifests_ref,
                                    directory_ref,
                                    registry_ref,
                                    indexed_ref,
                                )?;
                                out.push((idx, decoded));
                            }
                            Ok(out)
                        })
                    })
                    .collect();
                for handle in handles {
                    match handle.join() {
                        Ok(Ok(entries)) => {
                            for (idx, shard) in entries {
                                ordered[idx] = Some(shard);
                            }
                        }
                        Ok(Err(error)) => {
                            if first_error.is_none() {
                                first_error = Some(error);
                            }
                        }
                        Err(_) => {
                            if first_error.is_none() {
                                first_error = Some(ItemError::Crdt);
                            }
                        }
                    }
                }
            });
            if let Some(error) = first_error {
                return Err(error);
            }
            ordered
                .into_iter()
                .map(|slot| slot.ok_or(ItemError::Schema))
                .collect()
        })
        .await
        .map_err(|_| ItemError::Crdt)?
    }
    #[cfg(target_arch = "wasm32")]
    {
        inputs
            .into_iter()
            .map(|input| {
                decode_one_shard(
                    input,
                    &key,
                    kind,
                    mode,
                    manifests.as_deref(),
                    directory.as_deref(),
                    registry.as_deref(),
                    indexed.as_deref(),
                )
            })
            .collect()
    }
}

fn decode_one_item_registry(
    input: ItemRegistryInput,
    directory: &ItemDirectory,
    registry: &Registry,
    indexed: &BTreeSet<String>,
) -> ItemResult<DecodedItemRegistry> {
    let owner_id = physical_keys::uuid_string(&input.item_id)?;
    let types: Vec<String> =
        serde_json::from_str(&input.types_json).map_err(|_| ItemError::Schema)?;
    let properties: ItemProperties =
        serde_json::from_str(&input.properties_json).map_err(|_| ItemError::Schema)?;
    let (indexed_properties, times) = if !indexed.is_empty() {
        graph_index::encode_indexed_values(&properties, indexed)?
    } else {
        (Vec::new(), BTreeMap::new())
    };
    let issues = graph_schema::compute_owner_issues(
        &owner_id,
        input.alive,
        &types,
        &properties,
        None,
        directory,
        registry,
    )?;
    Ok(DecodedItemRegistry {
        local_id: input.local_id,
        item_id: input.item_id,
        indexed_properties,
        times,
        issues,
    })
}

pub(super) async fn decode_item_registry_batch(
    inputs: Vec<ItemRegistryInput>,
    directory: Arc<ItemDirectory>,
    registry: Arc<Registry>,
    indexed: Arc<BTreeSet<String>>,
) -> ItemResult<Vec<DecodedItemRegistry>> {
    if inputs.is_empty() {
        return Ok(Vec::new());
    }
    #[cfg(not(target_arch = "wasm32"))]
    {
        tokio::task::spawn_blocking(move || {
            let workers = std::thread::available_parallelism()
                .map(|count| count.get())
                .unwrap_or(1)
                .clamp(1, 8)
                .min(inputs.len());
            if workers <= 1 || inputs.len() < 64 {
                return inputs
                    .into_iter()
                    .map(|input| decode_one_item_registry(input, &directory, &registry, &indexed))
                    .collect();
            }
            let chunk_size = inputs.len().div_ceil(workers);
            let mut chunks: Vec<Vec<ItemRegistryInput>> = Vec::with_capacity(workers);
            let mut iter = inputs.into_iter();
            loop {
                let chunk: Vec<_> = iter.by_ref().take(chunk_size).collect();
                if chunk.is_empty() {
                    break;
                }
                chunks.push(chunk);
            }
            let dir_ref = directory.as_ref();
            let reg_ref = registry.as_ref();
            let idx_ref = indexed.as_ref();
            let mut combined = Vec::new();
            let mut first_error: Option<ItemError> = None;
            std::thread::scope(|scope| {
                let handles: Vec<_> = chunks
                    .into_iter()
                    .map(|chunk| {
                        scope.spawn(move || -> ItemResult<Vec<DecodedItemRegistry>> {
                            chunk
                                .into_iter()
                                .map(|input| {
                                    decode_one_item_registry(input, dir_ref, reg_ref, idx_ref)
                                })
                                .collect()
                        })
                    })
                    .collect();
                for handle in handles {
                    match handle.join() {
                        Ok(Ok(entries)) => combined.extend(entries),
                        Ok(Err(error)) => {
                            if first_error.is_none() {
                                first_error = Some(error);
                            }
                        }
                        Err(_) => {
                            if first_error.is_none() {
                                first_error = Some(ItemError::Crdt);
                            }
                        }
                    }
                }
            });
            if let Some(error) = first_error {
                return Err(error);
            }
            Ok(combined)
        })
        .await
        .map_err(|_| ItemError::Crdt)?
    }
    #[cfg(target_arch = "wasm32")]
    {
        inputs
            .into_iter()
            .map(|input| decode_one_item_registry(input, &directory, &registry, &indexed))
            .collect()
    }
}
