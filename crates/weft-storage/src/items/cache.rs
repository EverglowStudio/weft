//! Only committed shard documents enter this bounded cache. Every hit checks SQL revision and hash.
use super::{
    apply_timing::{Phase, Timer, timed},
    crdt,
    entities::shard,
    *,
};
use crate::{Store, repository::db};
use loro::{
    ContainerTrait, ExportMode, GlobalMemoryBudget, LoroDoc, LoroMap, MemoryBudget,
    MemoryLimitKind, VersionVector,
};
use sea_orm::{DatabaseTransaction, EntityTrait, QuerySelect};
use std::collections::{BTreeMap, VecDeque};

pub(super) struct Candidate {
    pub key: ItemSpaceKey,
    pub id: String,
    pub kind: ItemShardKind,
    pub owner: u64,
    pub doc: LoroDoc,
    pub base: VersionVector,
    pub watch: crdt::Watch,
    pub heads: BTreeMap<String, ItemPeerVersion>,
    pub revision: i64,
    pub records: usize,
    pub encoded_bytes: usize,
    pub allocation_full: bool,
    pub created_items: BTreeMap<String, String>,
    pub created_edges: BTreeMap<String, String>,
    pub changes: super::graph_schema::Changes,
    pub projected_items: u64,
    pub projected_edges: u64,
}
pub(super) type Candidates = BTreeMap<String, Candidate>;
impl Candidate {
    /// Admit a prefix against the actual encoded shard, without exposing a
    /// rejected append to the transaction's projection or mutation receipt.
    pub fn append(
        &mut self,
        count: usize,
        write: &impl Fn(&LoroMap, usize) -> ItemResult<()>,
    ) -> ItemResult<usize> {
        if self.allocation_full {
            return Ok(0);
        }
        let mut count = count.min(self.kind.record_limit() - self.records);
        while count > 0 {
            let _timer = Timer::start(Phase::ShardAppendTrial);
            let doc = self.doc.fork();
            doc.set_peer_id(self.doc.peer_id())
                .map_err(|_| ItemError::Crdt)?;
            let watch = crdt::Watch::new(&doc, self.kind);
            write(&doc.get_map(self.kind.name()), count)?;
            if let Err(error) = doc.try_commit() {
                if error
                    .memory_limit_info()
                    .is_some_and(|limit| limit.kind == MemoryLimitKind::DocBudget)
                {
                    count /= 2;
                    continue;
                }
                return Err(crdt::loro_error(error));
            }
            let bytes = timed!(
                ShardTrialSnapshotEncode,
                doc.export(ExportMode::Snapshot)
                    .map_err(|_| ItemError::Crdt)
            )?;
            if bytes.len() <= MAX_ITEM_SHARD_BYTES {
                self.doc = doc;
                self.watch = watch;
                self.encoded_bytes = bytes.len();
                return Ok(count);
            }
            count /= 2;
        }
        self.allocation_full = true;
        Ok(0)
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

    pub fn import(&self, blobs: &[Vec<u8>], invalid: ItemError) -> ItemResult<loro::ImportStatus> {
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
        crdt::metadata(&bytes)?;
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
struct Resident {
    key: ItemSpaceKey,
    id: String,
    revision: i64,
    hash: Vec<u8>,
    bytes: usize,
    doc: LoroDoc,
}
#[derive(Default)]
pub(crate) struct ItemCache {
    entries: VecDeque<Resident>,
    pub(super) stats: ItemCacheStats,
}
impl ItemCache {
    fn get(&mut self, key: &ItemSpaceKey, row: &shard::Model) -> Option<LoroDoc> {
        let index = self.entries.iter().position(|e| {
            &e.key == key
                && e.id == row.doc_id
                && e.revision == row.revision
                && e.hash == row.snapshot_hash
        })?;
        let value = self.entries.remove(index)?;
        let doc = value.doc.fork();
        self.entries.push_back(value);
        self.stats.hits += 1;
        Some(doc)
    }
    pub(super) fn insert(
        &mut self,
        key: ItemSpaceKey,
        id: String,
        revision: i64,
        bytes: &[u8],
        doc: LoroDoc,
    ) {
        self.entries.retain(|e| e.key != key || e.id != id);
        if bytes.len() > MAX_ITEM_SHARD_BYTES {
            return;
        }
        while self.entries.len() >= MAX_ITEM_CACHE_DOCS
            || self.entries.iter().map(|e| e.bytes).sum::<usize>() + bytes.len()
                > MAX_ITEM_CACHE_BYTES
        {
            if self.entries.pop_front().is_none() {
                break;
            }
        }
        self.entries.push_back(Resident {
            key,
            id,
            revision,
            hash: blake3::hash(bytes).as_bytes().to_vec(),
            bytes: bytes.len(),
            doc,
        });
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
fn configure_global_budget() {
    static GLOBAL: std::sync::Once = std::sync::Once::new();
    GLOBAL.call_once(|| {
        loro::set_global_memory_budget(
            GlobalMemoryBudget::new()
                .with_max_heap_bytes(512 * 1024 * 1024)
                .with_max_kv_block_cache_bytes(16 * 1024 * 1024),
        );
    });
}

/// A document can expand well beyond its compressed snapshot during replay.
fn configure_shard(doc: &LoroDoc) {
    doc.set_memory_budget(
        MemoryBudget::new()
            .with_max_doc_bytes(128 * 1024 * 1024)
            .with_max_import_blob_bytes(MAX_ITEM_SHARD_BYTES),
    );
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
    configure_shard(&doc);
    doc.set_peer_id(writer(peer, &id))
        .map_err(|_| ItemError::Crdt)?;
    let watch = crdt::Watch::new(&doc, kind);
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
        watch,
        heads: BTreeMap::new(),
        revision: 0,
        records: 0,
        encoded_bytes: 0,
        allocation_full: false,
        created_items: BTreeMap::new(),
        created_edges: BTreeMap::new(),
        changes: super::graph_schema::Changes::default(),
        projected_items: 0,
        projected_edges: 0,
    })
}
impl Store {
    pub fn item_cache_stats(&self) -> ItemCacheStats {
        self.item_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .stats
            .clone()
    }
    pub(super) async fn load_shard(
        &self,
        tx: &DatabaseTransaction,
        key: &ItemSpaceKey,
        peer: u64,
        candidates: &mut Candidates,
        id: &str,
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
        use shard::Column::*;
        let row = db!(shard::Entity::find_by_id((
            key.app_id.clone(),
            key.workspace_id.clone(),
            id.to_owned()
        ))
        .select_only()
        .columns([
            AppId,
            WorkspaceId,
            DocId,
            Kind,
            AllocationOwner,
            AllocationBucket,
            Records,
            Revision,
            SnapshotBytes,
            SnapshotHash,
            Heads
        ])
        .expr_as(sea_orm::sea_query::Expr::value(Vec::<u8>::new()), Snapshot)
        .one(tx))?
        .ok_or(ItemError::NotFound)?;
        if row.snapshot_bytes <= 0
            || row.snapshot_bytes as usize > MAX_ITEM_SHARD_BYTES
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
        if candidates.values().map(|c| c.encoded_bytes).sum::<usize>() + row.snapshot_bytes as usize
            > MAX_ITEM_CANDIDATE_BYTES
        {
            return Err(ItemError::Capacity);
        }
        let cached = self
            .item_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(key, &row);
        let cache_hit = cached.is_some();
        let doc = if let Some(doc) = cached {
            doc
        } else {
            let bytes = db!(shard::Entity::find_by_id((
                key.app_id.clone(),
                key.workspace_id.clone(),
                id.to_owned()
            ))
            .select_only()
            .column(Snapshot)
            .into_tuple::<Vec<u8>>()
            .one(tx))?
            .ok_or(ItemError::Schema)?;
            if bytes.len() != row.snapshot_bytes as usize
                || blake3::hash(&bytes).as_bytes().as_slice() != row.snapshot_hash
            {
                return Err(ItemError::Schema);
            }
            configure_global_budget();
            let doc = LoroDoc::from_snapshot_bytes(bytes.into())
                .map_err(|error| crdt::import_error(error, ItemError::Schema))?;
            configure_shard(&doc);
            doc.try_reclaim_to_budget().map_err(crdt::loro_error)?;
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
            watch: crdt::Watch::new(&doc, kind),
            doc,
            heads: serde_json::from_slice(&row.heads).map_err(|_| ItemError::Schema)?,
            revision: row.revision,
            records: row.records as usize,
            encoded_bytes: row.snapshot_bytes as usize,
            allocation_full: false,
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
