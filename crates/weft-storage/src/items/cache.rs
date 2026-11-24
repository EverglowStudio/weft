//! Only committed shard documents enter this bounded cache. Every hit checks SQL revision, checkpoint, and tail state.
use super::{
    apply_timing::{Phase, Timer, timed},
    crdt,
    entities::{shard, shard_checkpoint},
    *,
};
use crate::{Store, repository::db};
use loro::{
    ContainerTrait, ExportMode, GlobalMemoryBudget, LoroDoc, LoroMap, MemoryBudget,
    MemoryLimitKind, VersionVector,
};
use sea_orm::{
    ConnectionTrait, DatabaseTransaction, EntityTrait, QuerySelect,
    sea_query::{Alias, Cond, Expr, ExprTrait, JoinType, Order, Query},
};
use std::collections::{BTreeMap, VecDeque};

pub(super) struct Candidate {
    pub key: ItemSpaceKey,
    pub id: String,
    pub kind: ItemShardKind,
    pub owner: u64,
    pub doc: LoroDoc,
    pub base: VersionVector,
    pub uncommitted_ops: bool,
    watch: Option<crdt::Watch>,
    // Only the admitted prefix of a local create/link trial has projection data.
    pub new_items: BTreeMap<uuid::Uuid, (Item, uuid::Uuid, Option<String>)>,
    pub new_edges: BTreeMap<uuid::Uuid, crdt::EdgeProjection>,
    pub heads: BTreeMap<String, ItemPeerVersion>,
    pub revision: i64,
    pub initial_records: usize,
    pub allocation_record_limit: usize,
    pub records: usize,
    pub checkpoint_sequence: i64,
    pub checkpoint_version: Vec<u8>,
    pub snapshot_bytes: usize,
    pub snapshot_hash: Vec<u8>,
    pub tail_batches: u32,
    pub tail_bytes: usize,
    pub had_tail_rows: bool,
    pub encoded_bytes: usize,
    pub allocation_full: bool,
    pub doc_budget_full: bool,
    pub created_items: BTreeMap<String, String>,
    pub created_edges: BTreeMap<String, String>,
    pub changes: super::graph_schema::Changes,
    pub projected_items: u64,
    pub projected_edges: u64,
}
pub(super) type Candidates = BTreeMap<String, Candidate>;
impl Candidate {
    #[cfg(test)]
    pub fn append(
        &mut self,
        count: usize,
        write: &impl Fn(&LoroMap, usize) -> ItemResult<()>,
    ) -> ItemResult<usize> {
        let estimates = vec![0usize; count];
        self.append_with_estimates(&estimates, write)
    }

    /// Admit a prefix using record count, estimated byte bounds, and Loro's
    /// atomic in-place `try_commit` rollback without forking or exporting snapshots.
    pub fn append_with_estimates(
        &mut self,
        estimates: &[usize],
        write: &impl Fn(&LoroMap, usize) -> ItemResult<()>,
    ) -> ItemResult<usize> {
        if self.allocation_full || self.doc_budget_full {
            return Ok(0);
        }
        let max_records = estimates
            .len()
            .min(self.kind.record_limit().saturating_sub(self.records));
        let remaining_bytes = MAX_ITEM_SHARD_ALLOCATION_BYTES.saturating_sub(self.encoded_bytes);
        let mut count = 0usize;
        let mut used_bytes = 0usize;
        let mut stopped_by_bytes = false;
        for &size in &estimates[..max_records] {
            if used_bytes.saturating_add(size) > remaining_bytes {
                if count == 0 && self.records == 0 && self.encoded_bytes == 0 {
                    count = 1;
                }
                stopped_by_bytes = true;
                break;
            }
            used_bytes = used_bytes.saturating_add(size);
            count += 1;
        }
        if count == 0 {
            self.allocation_full = true;
            return Ok(0);
        }
        let planned = count;
        self.ensure_committed()?;
        while count > 0 {
            let _timer = Timer::start(Phase::ShardAppendTrial);
            timed!(ShardAppendWrite, write(&self.root(), count))?;
            if let Err(error) = timed!(ShardAppendCommit, self.doc.try_commit()) {
                if error
                    .memory_limit_info()
                    .is_some_and(|limit| limit.kind == MemoryLimitKind::DocBudget)
                {
                    count /= 2;
                    continue;
                }
                return Err(crdt::loro_error(error));
            }
            self.uncommitted_ops = false;
            let added = estimates[..count]
                .iter()
                .copied()
                .fold(0usize, usize::saturating_add);
            self.encoded_bytes = self.encoded_bytes.saturating_add(added);
            if stopped_by_bytes && count == planned {
                self.allocation_full = true;
            }
            return Ok(count);
        }
        self.doc_budget_full = true;
        Ok(0)
    }

    pub fn ensure_committed(&mut self) -> ItemResult<()> {
        if self.uncommitted_ops {
            self.doc.try_commit().map_err(crdt::loro_error)?;
            self.uncommitted_ops = false;
        }
        Ok(())
    }

    pub fn has_pending_projection(&self) -> bool {
        self.watch.is_some() || !self.new_items.is_empty() || !self.new_edges.is_empty()
    }

    pub fn has_watch(&self) -> bool {
        self.watch.is_some()
    }

    pub fn advance_heads(&mut self, manifest: &ItemManifest) {
        for id in &manifest.dependencies {
            self.heads.remove(id);
        }
        self.heads.retain(|_, writer| {
            crdt::prefix(&manifest.base_version, writer.peer_id) < writer.counter
        });
        self.heads
            .insert(manifest.batch_id.clone(), manifest.writer.clone());
    }

    fn watch_changes(&mut self) {
        self.watch
            .get_or_insert_with(|| crdt::Watch::new(&self.doc, self.kind));
    }

    pub fn watched_root(&mut self) -> LoroMap {
        self.watch_changes();
        self.uncommitted_ops = true;
        self.root()
    }

    pub fn take_dirty(&mut self) -> ItemResult<BTreeMap<uuid::Uuid, crdt::EntityDiff>> {
        let mut dirty = match self.watch.take() {
            Some(watch) => watch.take()?,
            None => BTreeMap::new(),
        };
        for id in self.new_items.keys().chain(self.new_edges.keys()) {
            dirty.entry(*id).or_default();
        }
        Ok(dirty)
    }

    pub fn import(
        &mut self,
        blobs: &[Vec<u8>],
        invalid: ItemError,
    ) -> ItemResult<loro::ImportStatus> {
        self.watch_changes();
        let status = crdt::import(&self.doc, blobs, invalid)?;
        // Hidden child edits may not emit a visible map event. Inspect only the
        // imported op ranges and never resolve a missing entity or delete-set container.
        let root = self.root();
        let root_id = root.id();
        for (&peer, &(start, end)) in status.success.iter() {
            let ids = self
                .doc
                .try_get_changed_containers_in(loro::ID::new(peer, start), (end - start) as usize)
                .map_err(crdt::loro_error)?;
            for id in ids {
                if let Some((entity, is_deletes)) = crdt::mergeable_entity_target(&id, &root_id)? {
                    let meta = crdt::entity(&root, crdt::decode_entity_key(&entity)?)?;
                    if is_deletes {
                        crdt::delete_tags(&meta, true)?;
                    }
                }
            }
        }
        Ok(status)
    }

    pub fn root(&self) -> LoroMap {
        self.doc.get_map(self.kind.name())
    }
    pub fn snapshot(&self) -> ItemResult<Vec<u8>> {
        let _timer = Timer::start(Phase::ShardSnapshotEncode);
        let bytes = self
            .doc
            .export(ExportMode::Snapshot)
            .map_err(|_| ItemError::Crdt)?;
        if bytes.len() > MAX_ITEM_SHARD_BYTES {
            return Err(ItemError::Capacity);
        }
        Ok(bytes)
    }
    pub fn updates(&self) -> ItemResult<Vec<u8>> {
        let bytes = self
            .doc
            .export(ExportMode::updates(&self.base))
            .map_err(|_| ItemError::Crdt)?;
        if bytes.is_empty() || bytes.len() > MAX_ITEM_SHARD_BYTES {
            return Err(ItemError::Capacity);
        }
        Ok(bytes)
    }
    pub fn validate_header(&self) -> ItemResult<()> {
        let header = self.doc.get_map("shard");
        crdt::check_keys(&header, &["id", "owner", "kind", "app_id", "workspace_id"])?;
        if crdt::text(&header, "app_id")? != self.key.app_id
            || crdt::text(&header, "workspace_id")? != self.key.workspace_id
            || crdt::text(&header, "id")? != self.id
            || crdt::text(&header, "owner")? != self.owner.to_string()
            || crdt::text(&header, "kind")? != self.kind.name()
        {
            return Err(ItemError::InvalidBatch);
        }
        Ok(())
    }
}
pub(super) struct Resident {
    pub key: ItemSpaceKey,
    pub id: String,
    pub revision: i64,
    pub checkpoint_sequence: i64,
    pub tail_batches: i32,
    pub tail_bytes: i32,
    pub snapshot_hash: Vec<u8>,
    pub bytes: usize,
    pub doc: LoroDoc,
}
#[derive(Default)]
pub(crate) struct ItemCache {
    entries: VecDeque<Resident>,
    pub(super) stats: ItemCacheStats,
    pub(super) checkpoint_policy: ItemCheckpointPolicy,
    pub(super) dirty_shards: BTreeMap<(ItemSpaceKey, String), i64>,
    pub(super) pending_tx_dirty: BTreeMap<(ItemSpaceKey, String), i64>,
}
impl ItemCache {
    fn get(&mut self, key: &ItemSpaceKey, row: &shard::Model, take: bool) -> Option<LoroDoc> {
        let index = self.entries.iter().position(|e| {
            &e.key == key
                && e.id == row.doc_id
                && e.revision == row.revision
                && e.checkpoint_sequence == row.checkpoint_sequence
                && e.tail_batches == row.tail_batches
                && e.tail_bytes == row.tail_bytes
                && e.snapshot_hash == row.snapshot_hash
        })?;
        let value = self.entries.remove(index)?;
        self.stats.hits += 1;
        if take {
            self.update_counts();
            Some(value.doc)
        } else {
            let doc = value.doc.fork();
            self.entries.push_back(value);
            Some(doc)
        }
    }
    pub(super) fn evict(&mut self, key: &ItemSpaceKey, id: &str) {
        self.entries.retain(|e| e.key != *key || e.id != id);
        self.update_counts();
    }
    pub(super) fn note_tail_state(
        &mut self,
        key: &ItemSpaceKey,
        id: &str,
        revision: i64,
        tail_batches: i32,
    ) {
        let dirty_key = (key.clone(), id.to_owned());
        if tail_batches > 0 {
            self.dirty_shards.insert(dirty_key, revision);
        } else {
            self.dirty_shards.remove(&dirty_key);
            self.pending_tx_dirty.remove(&dirty_key);
        }
    }
    pub(super) fn insert(&mut self, value: Resident) {
        self.note_tail_state(&value.key, &value.id, value.revision, value.tail_batches);
        self.entries
            .retain(|e| e.key != value.key || e.id != value.id);
        if value.bytes > MAX_ITEM_SHARD_BYTES {
            self.update_counts();
            return;
        }
        while self.entries.len() >= MAX_ITEM_CACHE_DOCS
            || self.entries.iter().map(|e| e.bytes).sum::<usize>() + value.bytes
                > MAX_ITEM_CACHE_BYTES
        {
            if self.entries.pop_front().is_none() {
                break;
            }
        }
        if value.doc.memory_budget().max_kv_block_cache_bytes == Some(READ_SHARD_BLOCK_CACHE_BYTES)
        {
            configure_shard(&value.doc, true);
        }
        self.entries.push_back(value);
        self.update_counts();
    }
    fn update_counts(&mut self) {
        self.stats.resident_docs = self.entries.len();
        self.stats.resident_encoded_bytes = self.entries.iter().map(|e| e.bytes).sum();
        self.stats.peak_docs = self.stats.peak_docs.max(self.stats.resident_docs);
        self.stats.peak_encoded_bytes = self
            .stats
            .peak_encoded_bytes
            .max(self.stats.resident_encoded_bytes);
    }
    pub(super) fn observe(&mut self, candidates: &Candidates) {
        self.stats.candidate_peak_docs = self.stats.candidate_peak_docs.max(candidates.len());
        self.stats.candidate_peak_encoded_bytes = self
            .stats
            .candidate_peak_encoded_bytes
            .max(candidates.values().map(|c| c.encoded_bytes).sum());
    }
    pub(super) fn candidate_bytes(&mut self, docs: usize, bytes: usize) {
        self.stats.candidate_peak_docs = self.stats.candidate_peak_docs.max(docs);
        self.stats.candidate_peak_encoded_bytes =
            self.stats.candidate_peak_encoded_bytes.max(bytes);
    }
    pub(super) fn projected(&mut self, items: u64, edges: u64) {
        self.stats.projected_items += items;
        self.stats.projected_edges += edges;
    }
}
pub(super) fn writer(peer: u64, doc_id: &str) -> u64 {
    let mut hash = blake3::Hasher::new_derive_key("weft.item.shard.writer.v1");
    hash.update(&peer.to_be_bytes());
    hash.update(doc_id.as_bytes());
    u64::from_be_bytes(
        hash.finalize().as_bytes()[..8]
            .try_into()
            .expect("fixed hash prefix"),
    )
}
pub(super) fn configure_global_budget() {
    static GLOBAL: std::sync::Once = std::sync::Once::new();
    GLOBAL.call_once(|| {
        loro::set_global_memory_budget(
            GlobalMemoryBudget::new()
                .with_max_heap_bytes(512 * 1024 * 1024)
                // Loro blocks borrow whole snapshot buffers. A process-wide
                // cache would keep those buffers alive after their shards drop.
                .with_max_kv_block_cache_bytes(0),
        );
    });
}

const MAX_SHARD_DOC_MEMORY_BYTES: usize = 128 * 1024 * 1024;
// Only the current reader owns decoded blocks; dropping its document frees the cache.
pub(super) const READ_SHARD_BLOCK_CACHE_BYTES: usize = 4 * 1024 * 1024;

/// A document can expand well beyond its compressed snapshot during replay.
fn configure_shard(doc: &LoroDoc, writable: bool) {
    let budget = MemoryBudget::new()
        .with_max_doc_bytes(MAX_SHARD_DOC_MEMORY_BYTES)
        .with_max_import_blob_bytes(MAX_ITEM_SHARD_BYTES);
    // Writers already retain the warm document; avoid pinning superseded SSTables.
    let budget = if writable {
        budget
            .with_max_kv_block_cache_bytes(0)
            .with_watermarks(2 * 1024 * 1024, 1024 * 1024)
    } else {
        budget.with_max_kv_block_cache_bytes(READ_SHARD_BLOCK_CACHE_BYTES)
    };
    doc.set_memory_budget(budget);
}

pub(super) fn fresh(
    key: &ItemSpaceKey,
    id: String,
    kind: ItemShardKind,
    owner: u64,
    peer: u64,
    header: bool,
) -> ItemResult<Candidate> {
    configure_global_budget();
    let doc = LoroDoc::new();
    configure_shard(&doc, header);
    doc.set_peer_id(writer(peer, &id))
        .map_err(|_| ItemError::Crdt)?;
    if header {
        let map = doc.get_map("shard");
        for (k, v) in [
            ("app_id", key.app_id.clone()),
            ("workspace_id", key.workspace_id.clone()),
            ("id", id.clone()),
            ("kind", kind.name().to_owned()),
            ("owner", owner.to_string()),
        ] {
            map.insert(k, v).map_err(|_| ItemError::Crdt)?;
        }
    }
    Ok(Candidate {
        key: key.clone(),
        id,
        kind,
        owner,
        base: VersionVector::default(),
        doc,
        uncommitted_ops: header,
        watch: None,
        new_items: BTreeMap::new(),
        new_edges: BTreeMap::new(),
        heads: BTreeMap::new(),
        revision: 0,
        initial_records: 0,
        allocation_record_limit: kind.record_limit(),
        records: 0,
        checkpoint_sequence: 0,
        checkpoint_version: Vec::new(),
        snapshot_bytes: 0,
        snapshot_hash: Vec::new(),
        tail_batches: 0,
        tail_bytes: 0,
        had_tail_rows: false,
        encoded_bytes: 0,
        allocation_full: false,
        doc_budget_full: false,
        created_items: BTreeMap::new(),
        created_edges: BTreeMap::new(),
        changes: super::graph_schema::Changes::default(),
        projected_items: 0,
        projected_edges: 0,
    })
}

async fn load_tail_fragments(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    doc_id: &str,
    checkpoint_sequence: i64,
    expected_batches: usize,
    expected_bytes: usize,
) -> ItemResult<Vec<Vec<u8>>> {
    let col = |table: &str, column: &str| Expr::col((Alias::new(table), Alias::new(column)));
    let query = Query::select()
        .column((Alias::new("t"), Alias::new("change_sequence")))
        .column((Alias::new("t"), Alias::new("batch_id")))
        .column((Alias::new("c"), Alias::new("offset")))
        .column((Alias::new("c"), Alias::new("total_bytes")))
        .column((Alias::new("c"), Alias::new("hash")))
        .column((Alias::new("c"), Alias::new("raw")))
        .from_as(Alias::new("weft_item_shard_tail"), Alias::new("t"))
        .join_as(
            JoinType::InnerJoin,
            Alias::new("weft_item_fragment_chunk"),
            Alias::new("c"),
            Cond::all()
                .add(col("c", "app_id").eq(col("t", "app_id")))
                .add(col("c", "workspace_id").eq(col("t", "workspace_id")))
                .add(col("c", "batch_id").eq(col("t", "batch_id")))
                .add(col("c", "doc_id").eq(col("t", "doc_id"))),
        )
        .and_where(col("t", "app_id").eq(&key.app_id))
        .and_where(col("t", "workspace_id").eq(&key.workspace_id))
        .and_where(col("t", "doc_id").eq(doc_id))
        .and_where(col("t", "change_sequence").gt(checkpoint_sequence))
        .order_by((Alias::new("t"), Alias::new("change_sequence")), Order::Asc)
        .order_by((Alias::new("c"), Alias::new("offset")), Order::Asc)
        .to_owned();
    let rows = db!(tx.query_all(&query))?;
    let mut blobs = Vec::with_capacity(expected_batches);
    let mut total_tail_bytes = 0usize;
    let mut current: Option<(i64, String, usize, String, Vec<u8>)> = None;

    let finish_batch = |entry: (i64, String, usize, String, Vec<u8>),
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

    for row in rows {
        let change_sequence: i64 = row
            .try_get("", "change_sequence")
            .map_err(|_| ItemError::Schema)?;
        let batch_id: String = row.try_get("", "batch_id").map_err(|_| ItemError::Schema)?;
        let offset: i32 = row.try_get("", "offset").map_err(|_| ItemError::Schema)?;
        let total_bytes: i32 = row
            .try_get("", "total_bytes")
            .map_err(|_| ItemError::Schema)?;
        let hash: String = row.try_get("", "hash").map_err(|_| ItemError::Schema)?;
        let raw: Vec<u8> = row.try_get("", "raw").map_err(|_| ItemError::Schema)?;
        if offset < 0
            || total_bytes <= 0
            || total_bytes as usize > MAX_ITEM_SHARD_BYTES
            || raw.len() > MAX_ITEM_FRAGMENT_CHUNK_BYTES
        {
            return Err(ItemError::Schema);
        }
        let offset = offset as usize;
        let total_bytes = total_bytes as usize;
        let same_batch = current
            .as_ref()
            .is_some_and(|(seq, id, _, _, _)| *seq == change_sequence && id == &batch_id);
        if same_batch {
            let (_, _, cur_total, cur_hash, buf) = current.as_mut().expect("active batch");
            if total_bytes != *cur_total
                || hash != *cur_hash
                || offset != buf.len()
                || buf.len().saturating_add(raw.len()) > *cur_total
            {
                return Err(ItemError::Schema);
            }
            buf.extend_from_slice(&raw);
        } else {
            if let Some(prev) = current.take() {
                finish_batch(prev, &mut blobs, &mut total_tail_bytes)?;
            }
            if offset != 0 || raw.len() > total_bytes {
                return Err(ItemError::Schema);
            }
            let buf = if raw.len() == total_bytes {
                raw
            } else {
                let mut assembled = Vec::with_capacity(total_bytes);
                assembled.extend_from_slice(&raw);
                assembled
            };
            current = Some((change_sequence, batch_id, total_bytes, hash, buf));
        }
    }
    if let Some(last) = current.take() {
        finish_batch(last, &mut blobs, &mut total_tail_bytes)?;
    }
    if blobs.len() != expected_batches || total_tail_bytes != expected_bytes {
        return Err(ItemError::Schema);
    }
    Ok(blobs)
}

impl Store {
    pub fn item_cache_stats(&self) -> ItemCacheStats {
        self.item_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .stats
            .clone()
    }
    pub fn item_checkpoint_policy(&self) -> ItemCheckpointPolicy {
        self.item_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .checkpoint_policy
    }
    pub fn set_item_checkpoint_policy(&self, policy: ItemCheckpointPolicy) {
        let normalized = ItemCheckpointPolicy {
            max_tail_batches: std::cmp::max(policy.max_tail_batches, 1),
            max_tail_bytes: std::cmp::max(policy.max_tail_bytes, 1),
        };
        self.item_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .checkpoint_policy = normalized;
    }
    pub(super) async fn load_shard(
        &self,
        tx: &DatabaseTransaction,
        key: &ItemSpaceKey,
        peer: u64,
        candidates: &mut Candidates,
        id: &str,
    ) -> ItemResult<()> {
        self.load_shard_with(tx, key, peer, candidates, id, false)
            .await
    }

    pub(super) async fn load_shard_with(
        &self,
        tx: &DatabaseTransaction,
        key: &ItemSpaceKey,
        peer: u64,
        candidates: &mut Candidates,
        id: &str,
        take_cached: bool,
    ) -> ItemResult<()> {
        if candidates.contains_key(id) {
            return Ok(());
        }
        let shard_load_started = tracing::event_enabled!(
            target: "weft.items.shard_load",
            tracing::Level::DEBUG,
            doc_id,
            cache_hit,
            elapsed_ns
        )
        .then(web_time::Instant::now);
        let row = db!(shard::Entity::find_by_id((
            key.app_id.clone(),
            key.workspace_id.clone(),
            id.to_owned()
        ))
        .one(tx))?
        .ok_or(ItemError::NotFound)?;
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
        if row.allocation_bucket != kind.bucket_for_id(id)?
            || row.records as usize > kind.record_limit()
        {
            return Err(ItemError::Schema);
        }
        if candidates.values().map(|c| c.encoded_bytes).sum::<usize>() + estimated_bytes
            > MAX_ITEM_CANDIDATE_BYTES
        {
            return Err(ItemError::Capacity);
        }
        let cached = self
            .item_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(key, &row, take_cached);
        let cache_hit = cached.is_some();
        let doc = if let Some(doc) = cached {
            doc
        } else {
            configure_global_budget();
            let doc = if row.checkpoint_sequence > 0 {
                let bytes = db!(shard_checkpoint::Entity::find_by_id((
                    key.app_id.clone(),
                    key.workspace_id.clone(),
                    id.to_owned()
                ))
                .select_only()
                .column(shard_checkpoint::Column::Snapshot)
                .into_tuple::<Vec<u8>>()
                .one(tx))?
                .ok_or(ItemError::Schema)?;
                if bytes.len() != row.snapshot_bytes as usize
                    || blake3::hash(&bytes).as_bytes().as_slice() != row.snapshot_hash
                {
                    return Err(ItemError::Schema);
                }
                let expected_vv = VersionVector::decode(&row.checkpoint_version)
                    .map_err(|_| ItemError::Schema)?;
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
                let blobs = load_tail_fragments(
                    tx,
                    key,
                    id,
                    row.checkpoint_sequence,
                    row.tail_batches as usize,
                    row.tail_bytes as usize,
                )
                .await?;
                // Tails are strictly ordered by causal `change_sequence ASC`; replaying one
                // verified blob at a time before attaching `max_doc_bytes` uses Loro's
                // linear `direct_import` fast path instead of detached full-doc checkout.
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
            configure_shard(&doc, take_cached);
            if take_cached || doc.memory_stats().total_bytes > MAX_SHARD_DOC_MEMORY_BYTES {
                doc.try_reclaim_to_budget().map_err(crdt::loro_error)?;
            }
            // A caller may own an uncommitted outer transaction. Never cache SQL reads here.
            self.item_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .stats
                .imports += 1;
            doc
        };
        doc.set_peer_id(writer(peer, id))
            .map_err(|_| ItemError::Crdt)?;
        let candidate = Candidate {
            key: key.clone(),
            id: id.to_owned(),
            kind,
            owner: row
                .allocation_owner
                .parse()
                .map_err(|_| ItemError::Schema)?,
            base: doc.oplog_vv(),
            uncommitted_ops: false,
            watch: None,
            new_items: BTreeMap::new(),
            new_edges: BTreeMap::new(),
            doc,
            heads: serde_json::from_slice(&row.heads).map_err(|_| ItemError::Schema)?,
            revision: row.revision,
            initial_records: row.records as usize,
            allocation_record_limit: kind.record_limit(),
            records: row.records as usize,
            checkpoint_sequence: row.checkpoint_sequence,
            checkpoint_version: row.checkpoint_version,
            snapshot_bytes: row.snapshot_bytes as usize,
            snapshot_hash: row.snapshot_hash,
            tail_batches: row.tail_batches as u32,
            tail_bytes: row.tail_bytes as usize,
            had_tail_rows: row.tail_batches > 0,
            encoded_bytes: estimated_bytes,
            allocation_full: false,
            doc_budget_full: false,
            created_items: BTreeMap::new(),
            created_edges: BTreeMap::new(),
            changes: super::graph_schema::Changes::default(),
            projected_items: 0,
            projected_edges: 0,
        };
        candidate.validate_header()?;
        candidates.insert(id.to_owned(), candidate);
        self.item_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .observe(candidates);
        if let Some(started) = shard_load_started {
            let elapsed_ns = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
            tracing::debug!(
                target: "weft.items.shard_load",
                doc_id = id,
                cache_hit,
                elapsed_ns
            );
        }
        Ok(())
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "cache_tests.rs"]
mod budget_tests;
