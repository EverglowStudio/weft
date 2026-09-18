//! Private recovery state. SQL owns durability; taking a cache entry transfers its
//! only Loro handle to the transaction, which drops it on every failure.
use super::*;
use std::{collections::VecDeque, sync::MutexGuard};

pub(super) const CHECKPOINT_BATCHES: usize = 64;
pub(super) const CHECKPOINT_BYTES: usize = 64 * 1024;
pub(super) const CACHE_DOCUMENTS: usize = 8;
const CACHE_RAW_BYTES: usize = 4 * MAX_DOCUMENT_HISTORY_BYTES;
const CACHE_OPERATIONS: u64 = 2 * MAX_DOCUMENT_OPERATIONS;

/// These are retained-document/encoded-history/operation budgets, not a heap or
/// RSS estimate. In-flight work remains bounded by the existing document limits.
#[derive(Default)]
pub(crate) struct DocumentCache {
    entries: VecDeque<CacheEntry>,
    #[cfg(test)]
    pub(super) hits: usize,
    #[cfg(test)]
    pub(super) restores: usize,
    #[cfg(test)]
    pub(super) replayed_batches: usize,
}

struct CacheEntry {
    key: (String, String, String),
    peer: u64,
    candidate: Candidate,
}

impl DocumentCache {
    fn take(&mut self, key: &(String, String, String)) -> Option<CacheEntry> {
        let index = self.entries.iter().position(|entry| &entry.key == key)?;
        self.entries.remove(index)
    }

    fn put(&mut self, entry: CacheEntry) {
        self.take(&entry.key);
        self.entries.push_back(entry);
        while self.entries.len() > CACHE_DOCUMENTS
            || self
                .entries
                .iter()
                .map(|e| e.candidate.raw_bytes)
                .sum::<usize>()
                > CACHE_RAW_BYTES
            || self
                .entries
                .iter()
                .map(|e| e.candidate.operations)
                .sum::<u64>()
                > CACHE_OPERATIONS
        {
            self.entries.pop_front();
        }
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.entries.len()
    }
}

/// Keep the existing corruption contract: mixed/new writes must detect damaged
/// old raw rows, including rows already covered by a checkpoint. This bounded
/// byte/digest pass does not decode Loro metadata or replay covered updates.
pub(super) struct Journal {
    pub(super) rows: Vec<inbox::Model>,
    pub(super) ids: BTreeMap<String, usize>,
    pub(super) bytes: usize,
    hasher: blake3::Hasher,
}

impl Journal {
    pub(super) async fn load(tx: &DatabaseTransaction, row: &document::Model) -> Result<Self> {
        let rows = db!(inbox_query(&key_of(row))
            .order_by_asc(inbox::Column::Sequence)
            .limit(MAX_DOCUMENT_BATCHES as u64 + 1)
            .all(tx))?;
        if rows.len() != row.head as usize {
            return Err(DocumentError::Schema);
        }
        let mut journal = Self {
            rows,
            ids: BTreeMap::new(),
            bytes: 0,
            hasher: journal_hasher(),
        };
        for (index, batch) in journal.rows.iter().enumerate() {
            if batch.sequence != index as i64 + 1 || batch.raw.len() > MAX_DOCUMENT_BATCH_BYTES {
                return Err(DocumentError::Schema);
            }
            if batch.raw_digest.as_slice() != blake3::hash(&batch.raw).as_bytes() {
                return Err(DocumentError::InvalidBatch);
            }
            journal.bytes += batch.raw.len();
            journal.ids.insert(batch.batch_id.clone(), index);
            hash_batch(&mut journal.hasher, batch);
        }
        if journal.bytes != row.raw_bytes as usize {
            return Err(DocumentError::Schema);
        }
        Ok(journal)
    }

    pub(super) fn push(&mut self, key: &DocumentKey, batch_id: String, raw: Vec<u8>) -> usize {
        let index = self.rows.len();
        let batch = inbox::Model {
            app_id: key.app_id.clone(),
            workspace_id: key.workspace_id.clone(),
            document_id: key.document_id.clone(),
            batch_id,
            sequence: index as i64 + 1,
            raw_digest: blake3::hash(&raw).as_bytes().to_vec(),
            raw,
        };
        self.bytes += batch.raw.len();
        self.ids.insert(batch.batch_id.clone(), index);
        hash_batch(&mut self.hasher, &batch);
        self.rows.push(batch);
        index
    }

    fn digest(&self) -> [u8; 32] {
        *self.hasher.finalize().as_bytes()
    }

    fn prefix_digest(&self, head: usize) -> [u8; 32] {
        let mut hasher = journal_hasher();
        for batch in &self.rows[..head] {
            hash_batch(&mut hasher, batch);
        }
        *hasher.finalize().as_bytes()
    }
}

fn journal_hasher() -> blake3::Hasher {
    blake3::Hasher::new_derive_key("weft.document.journal.v3")
}

fn hash_field(hasher: &mut blake3::Hasher, bytes: &[u8]) {
    hasher.update(&(bytes.len() as u64).to_be_bytes());
    hasher.update(bytes);
}

fn hash_batch(hasher: &mut blake3::Hasher, batch: &inbox::Model) {
    hash_field(hasher, batch.batch_id.as_bytes());
    hasher.update(&batch.sequence.to_be_bytes());
    // Journal::load already checked the bytes against this digest. Bind the
    // validated digests to identities/positions without hashing large blobs twice.
    hash_field(hasher, &batch.raw_digest);
}

pub(super) struct Candidate {
    pub(super) doc: LoroDoc,
    head: usize,
    raw_bytes: usize,
    operations: u64,
    peers: BTreeSet<u64>,
    // Already-applied batches never become pending again. Retain only the end
    // vectors of unresolved batches, including distinct IDs with equal bytes.
    pending: BTreeMap<usize, VersionVector>,
    checkpoint_head: usize,
    checkpoint_bytes: usize,
    digest: [u8; 32],
}

impl Candidate {
    fn empty() -> Self {
        Self {
            doc: LoroDoc::new(),
            head: 0,
            raw_bytes: 0,
            operations: 0,
            peers: BTreeSet::new(),
            pending: BTreeMap::new(),
            checkpoint_head: 0,
            checkpoint_bytes: 0,
            digest: *journal_hasher().finalize().as_bytes(),
        }
    }

    pub(super) fn account(&mut self, meta: &ImportBlobMetadata, bytes: usize) -> Result<()> {
        if self.head >= MAX_DOCUMENT_BATCHES || self.raw_bytes + bytes > MAX_DOCUMENT_HISTORY_BYTES
        {
            return Err(DocumentError::Capacity);
        }
        for (&peer, &end) in meta.partial_end_vv.iter() {
            let start = meta.partial_start_vv.get(&peer).copied().unwrap_or(0);
            self.operations = self
                .operations
                .checked_add((end - start) as u64)
                .ok_or(DocumentError::Capacity)?;
            self.peers.insert(peer);
        }
        if self.operations > MAX_DOCUMENT_OPERATIONS || self.peers.len() > MAX_DOCUMENT_PEERS {
            return Err(DocumentError::Capacity);
        }
        self.head += 1;
        self.raw_bytes += bytes;
        self.pending.insert(self.head, meta.partial_end_vv.clone());
        Ok(())
    }

    pub(super) fn import(&self, rows: &[inbox::Model]) -> Result<()> {
        if !rows.is_empty() {
            // A warm document may already contain pending operations. Use the
            // batch API even for one new blob so pending-unlock semantics match
            // a cold batch recovery. Never shallow-clone or fork the candidate.
            let updates = rows.iter().map(|r| r.raw.as_slice()).collect::<Vec<_>>();
            self.doc
                .import_updates_batch(&updates)
                .map_err(|_| DocumentError::InvalidBatch)?;
        }
        if self.doc.is_detached() {
            return Err(DocumentError::Crdt);
        }
        Ok(())
    }

    fn prune_pending(&mut self) {
        let applied = self.doc.state_vv();
        self.pending.retain(|_, end| {
            end.iter()
                .any(|(peer, counter)| applied.get(peer).copied().unwrap_or(0) < *counter)
        });
    }

    pub(super) fn project(&mut self, row: &mut document::Model) -> Result<()> {
        let (text, title) = projection(&self.doc)?;
        self.prune_pending();
        row.text = text;
        row.title = title;
        row.applied_version = encode_version(&version(&self.doc.state_vv())?)?;
        row.pending = self.pending.len() as i32;
        Ok(())
    }

    pub(super) fn verify_projection(&mut self, row: &document::Model) -> Result<()> {
        let mut projected = row.clone();
        self.project(&mut projected)?;
        if projected.text != row.text
            || projected.title != row.title
            || projected.applied_version != row.applied_version
            || projected.pending != row.pending
        {
            return Err(DocumentError::Schema);
        }
        Ok(())
    }

    /// Explicit rebuild deliberately audits every raw blob and ignores both the
    /// cache and the checkpoint. It can repair derived projection/checkpoint data.
    pub(super) fn rebuild(journal: &Journal) -> Result<Self> {
        let mut candidate = Self::empty();
        candidate.recover_tail(journal)?;
        Ok(candidate)
    }

    fn recover_tail(&mut self, journal: &Journal) -> Result<()> {
        let from = self.head;
        for row in &journal.rows[from..] {
            self.account(&metadata(&row.raw)?, row.raw.len())?;
        }
        self.import(&journal.rows[from..])?;
        self.prune_pending();
        self.digest = journal.digest();
        Ok(())
    }

    fn from_checkpoint(saved: checkpoint::Model, journal: &Journal) -> Result<Self> {
        if saved.head < 0
            || saved.head as usize > journal.rows.len()
            || saved.raw_bytes < 0
            || saved.raw_bytes as usize > journal.bytes
            || saved.operations < 0
            || saved.operations as u64 > MAX_DOCUMENT_OPERATIONS
            || saved.peers.len() % 8 != 0
            || saved.peers.len() / 8 > MAX_DOCUMENT_PEERS
        {
            return Err(DocumentError::Schema);
        }
        let head = saved.head as usize;
        if journal.rows[..head]
            .iter()
            .map(|b| b.raw.len())
            .sum::<usize>()
            != saved.raw_bytes as usize
            || saved.digest.as_slice()
                != checkpoint_digest(&saved, &journal.prefix_digest(head)).as_slice()
        {
            return Err(DocumentError::Schema);
        }
        let mut peers = BTreeSet::new();
        let mut previous = None;
        for bytes in saved.peers.chunks_exact(8) {
            let mut peer = [0; 8];
            peer.copy_from_slice(bytes);
            let peer = u64::from_be_bytes(peer);
            if previous.is_some_and(|old| old >= peer) {
                return Err(DocumentError::Schema);
            }
            previous = Some(peer);
            peers.insert(peer);
        }
        let doc = LoroDoc::from_snapshot(&saved.snapshot).map_err(|_| DocumentError::Schema)?;
        projection(&doc)?;
        let mut candidate = Self {
            doc,
            head,
            raw_bytes: saved.raw_bytes as usize,
            operations: saved.operations as u64,
            peers,
            pending: BTreeMap::new(),
            checkpoint_head: head,
            checkpoint_bytes: saved.raw_bytes as usize,
            digest: journal.digest(),
        };
        candidate.recover_tail(journal)?;
        Ok(candidate)
    }

    pub(super) async fn checkpoint(
        &mut self,
        tx: &DatabaseTransaction,
        row: &document::Model,
        journal: &Journal,
        force: bool,
    ) -> Result<()> {
        self.digest = journal.digest();
        if !self.pending.is_empty() {
            // Loro's full snapshot contains the applied change store, not the
            // missing-dependency queue. Never move its SQL watermark past pending.
            if force {
                db!(checkpoint::Entity::delete_by_id(document_pk(&key_of(row))).exec(tx))?;
                self.checkpoint_head = 0;
                self.checkpoint_bytes = 0;
            }
            return Ok(());
        }
        if !force
            && self.checkpoint_head != 0
            && self.head - self.checkpoint_head < CHECKPOINT_BATCHES
            && self.raw_bytes - self.checkpoint_bytes < CHECKPOINT_BYTES
        {
            return Ok(());
        }
        let mut saved = checkpoint::Model {
            app_id: row.app_id.clone(),
            workspace_id: row.workspace_id.clone(),
            document_id: row.document_id.clone(),
            head: self.head as i64,
            raw_bytes: self.raw_bytes as i64,
            operations: self.operations as i64,
            peers: self
                .peers
                .iter()
                .flat_map(|peer| peer.to_be_bytes())
                .collect(),
            snapshot: self
                .doc
                .export(ExportMode::Snapshot)
                .map_err(|_| DocumentError::Crdt)?,
            digest: Vec::new(),
        };
        saved.digest = checkpoint_digest(&saved, &self.digest).to_vec();
        let active = checkpoint::ActiveModel {
            app_id: Set(saved.app_id),
            workspace_id: Set(saved.workspace_id),
            document_id: Set(saved.document_id),
            head: Set(saved.head),
            raw_bytes: Set(saved.raw_bytes),
            operations: Set(saved.operations),
            peers: Set(saved.peers),
            snapshot: Set(saved.snapshot),
            digest: Set(saved.digest),
        };
        db!(checkpoint::Entity::insert(active)
            .on_conflict(
                OnConflict::columns([
                    checkpoint::Column::AppId,
                    checkpoint::Column::WorkspaceId,
                    checkpoint::Column::DocumentId
                ])
                .update_columns([
                    checkpoint::Column::Head,
                    checkpoint::Column::RawBytes,
                    checkpoint::Column::Operations,
                    checkpoint::Column::Peers,
                    checkpoint::Column::Snapshot,
                    checkpoint::Column::Digest
                ])
                .to_owned()
            )
            .exec_without_returning(tx))?;
        self.checkpoint_head = self.head;
        self.checkpoint_bytes = self.raw_bytes;
        Ok(())
    }
}

fn checkpoint_digest(saved: &checkpoint::Model, journal_digest: &[u8; 32]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new_derive_key("weft.document.checkpoint.v3");
    for field in [&saved.app_id, &saved.workspace_id, &saved.document_id] {
        hash_field(&mut hasher, field.as_bytes());
    }
    hasher.update(&saved.head.to_be_bytes());
    hasher.update(&saved.raw_bytes.to_be_bytes());
    hasher.update(&saved.operations.to_be_bytes());
    hash_field(&mut hasher, &saved.peers);
    hash_field(&mut hasher, &saved.snapshot);
    hasher.update(journal_digest);
    *hasher.finalize().as_bytes()
}

impl Store {
    fn document_cache_guard(&self) -> MutexGuard<'_, DocumentCache> {
        self.document_cache.lock().unwrap_or_else(|poisoned| {
            // This is disposable derived state. Never reuse a candidate left by
            // a panic while modifying cache bookkeeping.
            let mut cache = poisoned.into_inner();
            *cache = DocumentCache::default();
            cache
        })
    }

    pub(super) fn forget_document(&self, key: &DocumentKey) {
        self.document_cache_guard().take(&document_pk(key));
    }

    pub(super) async fn restore_document(
        &self,
        tx: &DatabaseTransaction,
        row: &document::Model,
        journal: &Journal,
    ) -> Result<Candidate> {
        // The caller already holds the PG row lock. Notification delivery is
        // only a wakeup; head, identity and raw digest decide cache validity even
        // after a missed notification or another Owner's commit.
        let cached = self.document_cache_guard().take(&document_pk(&key_of(row)));
        if let Some(entry) = cached {
            if entry.peer == peer_id(row)?
                && entry.candidate.head == row.head as usize
                && entry.candidate.raw_bytes == row.raw_bytes as usize
                && entry.candidate.digest == journal.digest()
            {
                #[cfg(test)]
                {
                    self.document_cache_guard().hits += 1;
                }
                return Ok(entry.candidate);
            }
        }
        let saved = db!(checkpoint::Entity::find_by_id(document_pk(&key_of(row))).one(tx))?;
        let candidate = match saved {
            Some(saved) => Candidate::from_checkpoint(saved, journal)?,
            None => Candidate::rebuild(journal)?,
        };
        #[cfg(test)]
        {
            let mut cache = self.document_cache_guard();
            cache.restores += 1;
            cache.replayed_batches += candidate.head - candidate.checkpoint_head;
        }
        Ok(candidate)
    }

    pub(super) async fn finish_document<T>(
        &self,
        tx: DatabaseTransaction,
        result: Result<T>,
        key: &DocumentKey,
        candidate: Option<(u64, Candidate)>,
    ) -> Result<T> {
        let result = finish(tx, result).await;
        if result.is_ok() {
            if let Some((peer, candidate)) = candidate {
                self.document_cache_guard().put(CacheEntry {
                    key: document_pk(key),
                    peer,
                    candidate,
                });
            }
        } else {
            // Includes commit/rollback errors with an uncertain SQL outcome.
            // The next request must consult durable state and command receipts.
            self.forget_document(key);
        }
        result
    }
}
