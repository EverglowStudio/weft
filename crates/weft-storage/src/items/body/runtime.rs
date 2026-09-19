use super::*;
use loro::{Container, ContainerID, ContainerType, LoroValue, ValueOrContainer};
use std::collections::VecDeque;

const CACHE_ENTRIES: usize = 8;
const CACHE_BYTES: usize = 4 * MAX_ITEM_BODY_HISTORY_BYTES;
const CACHE_OPERATIONS: u64 = 2 * MAX_ITEM_BODY_OPERATIONS;

struct Entry {
    key: ItemBodyKey,
    peer: String,
    head: i64,
    raw_bytes: i64,
    operations: i64,
    peers: Vec<u8>,
    digest: [u8; 32],
    doc: LoroDoc,
}

/// Exclusive candidates with encoded-history and operation budgets, not RSS estimates.
#[derive(Default)]
pub(crate) struct BodyCache {
    entries: VecDeque<Entry>,
    #[cfg(test)]
    hits: usize,
    #[cfg(test)]
    restores: usize,
    #[cfg(test)]
    replayed: usize,
}
impl BodyCache {
    #[cfg(test)]
    pub(super) fn metrics(&self) -> (usize, usize, usize, usize) {
        (self.entries.len(), self.hits, self.restores, self.replayed)
    }
    pub(super) fn invalidate(&mut self, key: &ItemBodyKey) {
        self.entries.retain(|entry| &entry.key != key);
    }
    fn take(&mut self, key: &ItemBodyKey) -> Option<Entry> {
        let index = self.entries.iter().position(|entry| &entry.key == key)?;
        self.entries.remove(index)
    }
    pub(super) fn put(&mut self, retained: Retained) {
        let Retained { row, doc, digest } = retained;
        let key = key_of(&row);
        self.invalidate(&key);
        self.entries.push_back(Entry {
            key,
            peer: row.peer_id,
            head: row.head,
            raw_bytes: row.raw_bytes,
            operations: row.operations,
            peers: row.peers,
            digest,
            doc,
        });
        while self.entries.len() > CACHE_ENTRIES
            || self
                .entries
                .iter()
                .map(|e| e.raw_bytes as usize)
                .sum::<usize>()
                > CACHE_BYTES
            || self
                .entries
                .iter()
                .map(|e| e.operations as u64)
                .sum::<u64>()
                > CACHE_OPERATIONS
        {
            self.entries.pop_front();
        }
    }
}

pub(super) struct Retained {
    pub row: body_state::Model,
    pub doc: LoroDoc,
    pub digest: [u8; 32],
}

pub(super) fn root_name(key: &ItemBodyKey) -> ItemResult<String> {
    serde_json::to_string(&(
        "weft.item.body",
        ITEM_BODY_SCHEMA_VERSION,
        &key.space.app_id,
        &key.space.workspace_id,
        &key.item_id,
    ))
    .map_err(|_| ItemError::InvalidKey)
}

pub(super) fn hash_fields(key: &ItemBodyKey, domain: &str, fields: &[&[u8]]) -> Vec<u8> {
    let mut hash = blake3::Hasher::new_derive_key(domain);
    hash.update(&ITEM_BODY_SCHEMA_VERSION.to_be_bytes());
    for field in [
        key.space.app_id.as_bytes(),
        key.space.workspace_id.as_bytes(),
        key.item_id.as_bytes(),
    ]
    .into_iter()
    .chain(fields.iter().copied())
    {
        hash.update(&(field.len() as u64).to_be_bytes());
        hash.update(field);
    }
    hash.finalize().as_bytes().to_vec()
}

pub(super) fn raw_hash(key: &ItemBodyKey, raw: &[u8]) -> Vec<u8> {
    hash_fields(key, "weft.item.body.raw.v1", &[raw])
}
pub(super) fn checkpoint_hash(key: &ItemBodyKey, head: i64, raw: &[u8]) -> Vec<u8> {
    hash_fields(
        key,
        "weft.item.body.checkpoint.v1",
        &[&head.to_be_bytes(), raw],
    )
}
pub(super) fn command_digest(
    key: &ItemBodyKey,
    command: &str,
    expected: Option<&[u8]>,
    text: &str,
) -> Vec<u8> {
    // The explicit discriminant distinguishes no precondition from an empty VV.
    hash_fields(
        key,
        "weft.item.body.command.v1",
        &[
            command.as_bytes(),
            &[u8::from(expected.is_some())],
            expected.unwrap_or_default(),
            text.as_bytes(),
        ],
    )
}

#[derive(Default, PartialEq, Eq)]
pub(super) struct Projection {
    pub text: Option<String>,
    pub structured: Option<String>,
}

pub(super) fn projection(doc: &LoroDoc, key: &ItemBodyKey) -> ItemResult<Projection> {
    let expected = root_name(key)?;
    // get_value() chooses one container per root name and can conceal a second
    // root of another type. Inspect complete state IDs on this bounded body doc.
    let LoroValue::Map(flat) = doc.with_state(|state| state.get_all_container_value_flat()) else {
        return Err(ItemError::Schema);
    };
    let mut root = None;
    for cid in flat.keys() {
        let id = ContainerID::try_from(cid.as_str()).map_err(|_| ItemError::Schema)?;
        if let ContainerID::Root {
            name,
            container_type,
        } = &id
        {
            if name.as_str() != expected || *container_type != ContainerType::Map || root.is_some()
            {
                return Err(ItemError::Schema);
            }
            root = Some(id);
        }
    }
    let Some(root) = root else {
        return Ok(Projection::default());
    };
    let Some(Container::Map(map)) = doc.get_container(root) else {
        return Err(ItemError::Schema);
    };
    if map.len() != 1 {
        return Err(ItemError::Schema);
    }
    if let Some(ValueOrContainer::Container(Container::Text(text))) = map.get("text") {
        if text.len_utf8() > MAX_ITEM_BODY_BYTES {
            return Err(ItemError::Capacity);
        }
        let text = text.to_string();
        crdt::validate_text(&text, MAX_ITEM_BODY_BYTES)?;
        return Ok(Projection {
            text: Some(text),
            structured: None,
        });
    }
    if let Some(ValueOrContainer::Container(Container::Map(data))) = map.get("data") {
        return Ok(Projection {
            text: None,
            structured: Some(tree::project(data)?),
        });
    }
    Err(ItemError::Schema)
}

pub(super) fn metadata(raw: &[u8]) -> ItemResult<(ItemVersion, u64)> {
    if raw.len() > MAX_ITEM_BODY_BATCH_BYTES {
        return Err(ItemError::Capacity);
    }
    let meta = LoroDoc::decode_import_blob_meta(raw, true).map_err(|_| ItemError::InvalidBatch)?;
    if meta.mode != loro::EncodedBlobMode::Updates {
        return Err(ItemError::InvalidBatch);
    }
    let mut operations = 0u64;
    for (&peer, &end) in meta.partial_end_vv.iter() {
        let start = meta.partial_start_vv.get(&peer).copied().unwrap_or(0);
        if start < 0 || end < start {
            return Err(ItemError::InvalidBatch);
        }
        operations += (end - start) as u64;
    }
    let end = crdt::version(&meta.partial_end_vv)?;
    if end.len() > MAX_ITEM_BODY_PEERS || operations > MAX_ITEM_BODY_OPERATIONS {
        return Err(ItemError::Capacity);
    }
    Ok((end, operations))
}

pub(super) fn validate_batch(
    key: &ItemBodyKey,
    batch: &body_update::Model,
    head: i64,
) -> ItemResult<()> {
    if batch.app_id != key.space.app_id
        || batch.workspace_id != key.space.workspace_id
        || batch.item_id != key.item_id
        || batch.sequence < 1
        || batch.sequence > head
        || !crdt::valid_id(&batch.batch_id)
        || batch.raw.len() > MAX_ITEM_BODY_BATCH_BYTES
        || raw_hash(key, &batch.raw) != batch.raw_hash
        || batch.command_id.is_some() != batch.command_digest.is_some()
        || batch
            .command_digest
            .as_ref()
            .is_some_and(|digest| digest.len() != 32)
        || batch
            .command_id
            .as_ref()
            .is_some_and(|id| !crdt::valid_id(id))
        || (batch.checkpointed && !batch.applied)
    {
        return Err(ItemError::Schema);
    }
    if crdt::decode_version(&batch.end_version)?.len() > MAX_ITEM_BODY_PEERS {
        return Err(ItemError::Schema);
    }
    Ok(())
}

pub(super) struct Journal {
    pub rows: Vec<body_update::Model>,
    pub digest: [u8; 32],
}
impl Journal {
    pub async fn load(tx: &DatabaseTransaction, row: &body_state::Model) -> ItemResult<Self> {
        let key = key_of(row);
        let rows = db!(updates(&key)
            .order_by_asc(body_update::Column::Sequence)
            .limit(MAX_ITEM_BODY_BATCHES as u64 + 1)
            .all(tx))?;
        if rows.len() != row.head as usize {
            return Err(ItemError::Schema);
        }
        let mut bytes = 0usize;
        let mut receipts = 0i64;
        let mut hash = blake3::Hasher::new_derive_key("weft.item.body.journal.v1");
        for (index, batch) in rows.iter().enumerate() {
            validate_batch(&key, batch, row.head)?;
            if batch.sequence != index as i64 + 1 {
                return Err(ItemError::Schema);
            }
            bytes += batch.raw.len();
            receipts += i64::from(batch.command_id.is_some());
            hash.update(&batch.sequence.to_be_bytes());
            hash.update(&(batch.batch_id.len() as u64).to_be_bytes());
            hash.update(batch.batch_id.as_bytes());
            hash.update(&batch.raw_hash);
        }
        if bytes != row.raw_bytes as usize || receipts != row.receipt_count {
            return Err(ItemError::Schema);
        }
        Ok(Self {
            rows,
            digest: *hash.finalize().as_bytes(),
        })
    }
}

impl Store {
    pub(super) fn body_cache_guard(&self) -> std::sync::MutexGuard<'_, BodyCache> {
        self.body_cache.lock().unwrap_or_else(|poisoned| {
            let mut cache = poisoned.into_inner();
            *cache = BodyCache::default();
            cache
        })
    }
    pub(super) async fn body_candidate(
        &self,
        tx: &DatabaseTransaction,
        row: &body_state::Model,
        journal: &Journal,
        rebuild: bool,
    ) -> ItemResult<LoroDoc> {
        let key = key_of(row);
        let cached = self.body_cache_guard().take(&key);
        let doc = if let Some(entry) = cached.filter(|e| {
            !rebuild
                && e.peer == row.peer_id
                && e.head == row.head
                && e.raw_bytes == row.raw_bytes
                && e.operations == row.operations
                && e.peers == row.peers
                && e.digest == journal.digest
        }) {
            #[cfg(test)]
            {
                self.body_cache_guard().hits += 1;
            }
            entry.doc
        } else {
            // Cold recovery audits accounting, including duplicate raw operations
            // and peers that only occur in pending updates. Snapshot VVs alone
            // cannot reconstruct these lifetime budgets.
            let mut operations = 0u64;
            let mut peers = std::collections::BTreeMap::<u64, u32>::new();
            for batch in &journal.rows {
                let (end, count) = metadata(&batch.raw)?;
                if crdt::encode_version(&end)? != batch.end_version {
                    return Err(ItemError::Schema);
                }
                operations = operations.checked_add(count).ok_or(ItemError::Capacity)?;
                for v in end {
                    peers
                        .entry(v.peer_id)
                        .and_modify(|n| *n = Ord::max(*n, v.counter))
                        .or_insert(v.counter);
                }
            }
            if operations > MAX_ITEM_BODY_OPERATIONS || peers.len() > MAX_ITEM_BODY_PEERS {
                return Err(ItemError::Capacity);
            }
            let peers = crdt::encode_version(
                &peers
                    .into_iter()
                    .map(|(peer_id, counter)| ItemPeerVersion { peer_id, counter })
                    .collect::<Vec<_>>(),
            )?;
            if !rebuild && (operations as i64 != row.operations || peers != row.peers) {
                return Err(ItemError::Schema);
            }
            let doc = LoroDoc::new();
            if !rebuild && !row.checkpoint_hash.is_empty() {
                let saved = db!(body_state::Entity::find_by_id(pk(&key))
                    .select_only()
                    .column(body_state::Column::Checkpoint)
                    .into_tuple::<Vec<u8>>()
                    .one(tx))?
                .ok_or(ItemError::Schema)?;
                if checkpoint_hash(&key, row.checkpoint_head, &saved) != row.checkpoint_hash {
                    return Err(ItemError::Schema);
                }
                doc.import(&saved).map_err(|_| ItemError::Schema)?;
                projection(&doc, &key)?;
                for batch in journal.rows.iter().filter(|b| b.checkpointed) {
                    if batch.sequence > row.checkpoint_head
                        || !crdt::includes(
                            &doc.state_vv(),
                            &crdt::decode_version(&batch.end_version)?,
                        )
                    {
                        return Err(ItemError::Schema);
                    }
                }
            }
            let tail: Vec<_> = journal
                .rows
                .iter()
                .filter(|b| rebuild || !b.checkpointed)
                .map(|b| b.raw.as_slice())
                .collect();
            for raw in &tail {
                metadata(raw)?;
            }
            doc.import_updates_batch(&tail)
                .map_err(|_| ItemError::InvalidBatch)?;
            #[cfg(test)]
            {
                let mut cache = self.body_cache_guard();
                cache.restores += 1;
                cache.replayed += tail.len();
            }
            doc
        };
        if !rebuild {
            let pending = journal.rows.iter().try_fold(0i32, |pending, batch| {
                Ok::<_, ItemError>(
                    pending
                        + i32::from(!crdt::includes(
                            &doc.state_vv(),
                            &crdt::decode_version(&batch.end_version)?,
                        )),
                )
            })?;
            if projection(&doc, &key)?
                != (Projection {
                    text: row.text.clone(),
                    structured: row.structured.clone(),
                })
                || crdt::encode_version(&crdt::version(&doc.state_vv())?)? != row.applied_version
                || pending != row.pending
            {
                return Err(ItemError::Schema);
            }
        }
        Ok(doc)
    }
}
