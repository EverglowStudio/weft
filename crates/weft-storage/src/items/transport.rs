//! The storage inbox is the only durable reception fact. Chunks can precede manifests.
use super::{
    cache::{self, Candidates},
    crdt,
    entities::{chunk, operation},
    persistence::{self, Committed},
    projection, *,
};
use crate::{Store, repository::db};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, DatabaseTransaction, EntityTrait, IntoActiveModel, QueryFilter,
    QueryOrder, QuerySelect, Set, sea_query::Cond,
};
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    io::Write,
};

mod recovery_offsets;
use recovery_offsets::RecoveryOffsets;

#[derive(Default)]
struct AppliedShards {
    dirty: BTreeMap<String, (i64, u32)>,
    latest: Vec<Committed>,
}
impl AppliedShards {
    fn prepare_attempt(&mut self) {
        self.latest.clear();
    }
    fn record(&mut self, values: Vec<Committed>) {
        if values.is_empty() {
            return;
        }
        for value in &values {
            self.dirty
                .insert(value.id.clone(), (value.revision, value.tail_batches));
        }
        self.latest = values;
    }
}

pub(super) fn bounded_json<T: Serialize + ?Sized>(value: &T, max: usize) -> ItemResult<Vec<u8>> {
    struct Bounded {
        bytes: Vec<u8>,
        max: usize,
    }
    impl Write for Bounded {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            if buf.len() > self.max.saturating_sub(self.bytes.len()) {
                return Err(std::io::Error::other("JSON budget"));
            }
            self.bytes.extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut writer = Bounded { bytes: vec![], max };
    serde_json::to_writer(&mut writer, value).map_err(|_| ItemError::Capacity)?;
    Ok(writer.bytes)
}

pub(super) fn bounded_json_blake3<T: Serialize + ?Sized>(
    value: &T,
    max: usize,
    context: &str,
) -> ItemResult<Vec<u8>> {
    struct BoundedHash {
        hasher: blake3::Hasher,
        written: usize,
        max: usize,
    }
    impl Write for BoundedHash {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            if buf.len() > self.max.saturating_sub(self.written) {
                return Err(std::io::Error::other("JSON budget"));
            }
            self.hasher.update(buf);
            self.written += buf.len();
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut writer = BoundedHash {
        hasher: blake3::Hasher::new_derive_key(context),
        written: 0,
        max,
    };
    // JSON emits many short tokens. Aggregate them before hashing while retaining
    // the byte budget and the canonical serialized command used for replay.
    {
        let mut buffered = std::io::BufWriter::new(&mut writer);
        serde_json::to_writer(&mut buffered, value).map_err(|_| ItemError::Capacity)?;
        buffered.flush().map_err(|_| ItemError::Capacity)?;
    }
    Ok(writer.hasher.finalize().as_bytes().to_vec())
}
fn hash_valid(hash: &str) -> bool {
    hash.len() == 64
        && hash
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
fn validate_manifest(key: &ItemSpaceKey, m: &ItemManifest) -> ItemResult<Vec<u8>> {
    crdt::validate_key(key)?;
    crdt::node_id(&m.batch_id)?;
    if &m.space != key
        || m.schema_version != ITEM_ORGANIZATION_SCHEMA_VERSION
        || !crdt::valid_id(&m.command_id)
        || m.command_digest.len() != 32
    {
        return Err(ItemError::InvalidBatch);
    }
    crdt::encode_version(&m.base_version)?;
    if m.writer.counter == 0
        || m.writer.counter > i32::MAX as u32
        || crdt::prefix(&m.base_version, m.writer.peer_id).checked_add(1) != Some(m.writer.counter)
    {
        return Err(ItemError::InvalidVersion);
    }
    if m.parts.is_empty()
        || m.parts.len() > MAX_ITEM_MANIFEST_PARTS
        || m.command_outcome.len() > MAX_ITEM_INTENT_OUTCOME_BYTES
        || m.dependencies.len() > MAX_ITEM_DEPENDENCIES
        || m.created_items.len() + m.created_edges.len() > MAX_ITEM_MUTATIONS
    {
        return Err(ItemError::Capacity);
    }
    let mut seen = BTreeSet::new();
    for dep in &m.dependencies {
        crdt::node_id(dep)?;
        if dep == &m.batch_id || !seen.insert(dep) {
            return Err(ItemError::InvalidBatch);
        }
    }
    seen.clear();
    let mut total = 0usize;
    for part in &m.parts {
        crdt::node_id(&part.doc_id)?;
        if part.bytes == 0
            || part.bytes as usize > MAX_ITEM_SHARD_BYTES
            || !hash_valid(&part.hash)
            || !seen.insert(&part.doc_id)
        {
            return Err(ItemError::InvalidBatch);
        }
        total += part.bytes as usize;
    }
    if total > MAX_ITEM_ASSEMBLY_BYTES {
        return Err(ItemError::Capacity);
    }
    seen.clear();
    for (temp, id) in m.created_items.iter().chain(m.created_edges.iter()) {
        if !crdt::valid_id(temp) || !seen.insert(id) {
            return Err(ItemError::InvalidBatch);
        }
        crdt::node_id(id)?;
    }
    bounded_json(m, MAX_ITEM_MANIFEST_BYTES)
}
fn validate_chunk(c: &ItemFragmentChunk) -> ItemResult<()> {
    crdt::node_id(&c.batch_id)?;
    crdt::node_id(&c.doc_id)?;
    let total = c.total_bytes as usize;
    let offset = c.offset as usize;
    if total == 0
        || total > MAX_ITEM_SHARD_BYTES
        || offset >= total
        || !offset.is_multiple_of(MAX_ITEM_FRAGMENT_CHUNK_BYTES)
        || c.bytes.len() != MAX_ITEM_FRAGMENT_CHUNK_BYTES.min(total - offset)
        || !hash_valid(&c.hash)
    {
        return Err(ItemError::InvalidBatch);
    }
    Ok(())
}
fn chunks(key: &ItemSpaceKey, batch: &str) -> sea_orm::Select<chunk::Entity> {
    chunk::Entity::find()
        .filter(chunk::Column::AppId.eq(&key.app_id))
        .filter(chunk::Column::WorkspaceId.eq(&key.workspace_id))
        .filter(chunk::Column::BatchId.eq(batch))
}
async fn ensure_operation(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    row: &mut super::entities::space::Model,
    batch: &str,
) -> ItemResult<operation::Model> {
    if let Some(old) = db!(persistence::operations(key)
        .filter(operation::Column::BatchId.eq(batch))
        .one(tx))?
    {
        if old.applied && old.manifest.is_none() {
            // A local no-op receipt cannot be rebound to an incoming manifest or orphan chunk.
            return Err(ItemError::Conflict);
        }
        return Ok(old);
    }
    row.pending = row.pending.checked_add(1).ok_or(ItemError::Capacity)?;
    let model = operation::Model {
        app_id: key.app_id.clone(),
        workspace_id: key.workspace_id.clone(),
        batch_id: batch.into(),
        sequence: None,
        change_sequence: None,
        change_summary: None,
        writer: None,
        counter: None,
        command_id: None,
        command_digest: None,
        noop_outcome: None,
        manifest_bytes: 0,
        doc_ids: b"[]".to_vec(),
        durable: false,
        applied: false,
        manifest: None,
    };
    db!(operation::Entity::insert(model.clone().into_active_model()).exec_without_returning(tx))?;
    Ok(model)
}
pub(super) async fn stage_manifest(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    row: &mut super::entities::space::Model,
    m: &ItemManifest,
) -> ItemResult<(operation::Model, bool)> {
    let bytes = validate_manifest(key, m)?;
    let mut old = ensure_operation(tx, key, row, &m.batch_id).await?;
    if let Some(saved) = &old.manifest {
        if saved != &bytes {
            return Err(ItemError::Conflict);
        }
        return Ok((old, true));
    }
    let conflict = db!(persistence::operations(key)
        .filter(
            Cond::any()
                .add(operation::Column::CommandId.eq(&m.command_id))
                .add(
                    Cond::all()
                        .add(operation::Column::Writer.eq(m.writer.peer_id.to_string()))
                        .add(operation::Column::Counter.eq(m.writer.counter as i32))
                )
        )
        .one(tx))?;
    if conflict.is_some() {
        return Err(ItemError::Conflict);
    }
    let headers = db!(chunks(key, &m.batch_id)
        .select_only()
        .columns([
            chunk::Column::DocId,
            chunk::Column::TotalBytes,
            chunk::Column::Hash
        ])
        .distinct()
        .limit(MAX_ITEM_MANIFEST_PARTS as u64 + 1)
        .into_tuple::<(String, i32, String)>()
        .all(tx))?;
    for (doc, total, hash) in headers {
        if !m
            .parts
            .iter()
            .any(|p| p.doc_id == doc && p.bytes as i32 == total && p.hash == hash)
        {
            return Err(ItemError::Conflict);
        }
    }
    row.head = row.head.checked_add(1).ok_or(ItemError::Capacity)?;
    old.sequence = Some(row.head);
    old.writer = Some(m.writer.peer_id.to_string());
    old.counter = Some(m.writer.counter as i32);
    old.command_id = Some(m.command_id.clone());
    old.command_digest = Some(m.command_digest.clone());
    old.doc_ids = serde_json::to_vec(&m.parts.iter().map(|p| &p.doc_id).collect::<Vec<_>>())
        .map_err(|_| ItemError::Crdt)?;
    old.manifest_bytes = bytes.len() as i32;
    old.manifest = Some(bytes);
    db!(
        operation::Entity::update(old.clone().into_active_model().reset_all())
            .exec_without_returning(tx)
    )?;
    Ok((old, false))
}

pub(super) async fn stage_local_operation_and_chunks(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    row: &mut super::entities::space::Model,
    manifest: &ItemManifest,
    fragments: Vec<Vec<u8>>,
) -> ItemResult<operation::Model> {
    let bytes = validate_manifest(key, manifest)?;
    if manifest.parts.len() != fragments.len() {
        return Err(ItemError::InvalidBatch);
    }
    let conflict = db!(persistence::operations(key)
        .select_only()
        .column(operation::Column::BatchId)
        .filter(
            Cond::any()
                .add(operation::Column::BatchId.eq(&manifest.batch_id))
                .add(operation::Column::CommandId.eq(&manifest.command_id))
                .add(
                    Cond::all()
                        .add(operation::Column::Writer.eq(manifest.writer.peer_id.to_string()))
                        .add(operation::Column::Counter.eq(manifest.writer.counter as i32))
                )
        )
        .into_tuple::<String>()
        .one(tx))?;
    if conflict.is_some() {
        return Err(ItemError::Conflict);
    }
    row.pending = row.pending.checked_add(1).ok_or(ItemError::Capacity)?;
    row.head = row.head.checked_add(1).ok_or(ItemError::Capacity)?;
    let model = operation::Model {
        app_id: key.app_id.clone(),
        workspace_id: key.workspace_id.clone(),
        batch_id: manifest.batch_id.clone(),
        sequence: Some(row.head),
        change_sequence: None,
        change_summary: None,
        writer: Some(manifest.writer.peer_id.to_string()),
        counter: Some(manifest.writer.counter as i32),
        command_id: Some(manifest.command_id.clone()),
        command_digest: Some(manifest.command_digest.clone()),
        noop_outcome: None,
        manifest_bytes: bytes.len() as i32,
        doc_ids: serde_json::to_vec(&manifest.parts.iter().map(|p| &p.doc_id).collect::<Vec<_>>())
            .map_err(|_| ItemError::Crdt)?,
        durable: false,
        applied: false,
        manifest: Some(bytes),
    };
    db!(operation::Entity::insert(model.clone().into_active_model()).exec_without_returning(tx))?;
    const CHUNK_INSERT_BATCH: usize = 16;
    let mut batch = Vec::with_capacity(CHUNK_INSERT_BATCH);
    for (part, raw) in manifest.parts.iter().zip(fragments) {
        if raw.len() != part.bytes as usize {
            return Err(ItemError::InvalidBatch);
        }
        row.raw_bytes = row
            .raw_bytes
            .checked_add(raw.len() as i64)
            .ok_or(ItemError::Capacity)?;
        for (index, chunk_bytes) in raw.chunks(MAX_ITEM_FRAGMENT_CHUNK_BYTES).enumerate() {
            batch.push(chunk::ActiveModel {
                app_id: Set(key.app_id.clone()),
                workspace_id: Set(key.workspace_id.clone()),
                batch_id: Set(manifest.batch_id.clone()),
                doc_id: Set(part.doc_id.clone()),
                offset: Set((index * MAX_ITEM_FRAGMENT_CHUNK_BYTES) as i32),
                total_bytes: Set(part.bytes as i32),
                hash: Set(part.hash.clone()),
                raw: Set(chunk_bytes.to_vec()),
            });
            if batch.len() == CHUNK_INSERT_BATCH {
                db!(chunk::Entity::insert_many(std::mem::take(&mut batch))
                    .exec_without_returning(tx))?;
            }
        }
    }
    if !batch.is_empty() {
        db!(chunk::Entity::insert_many(batch).exec_without_returning(tx))?;
    }
    Ok(model)
}
pub(super) async fn put_chunk(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    row: &mut super::entities::space::Model,
    c: &ItemFragmentChunk,
) -> ItemResult<(operation::Model, bool)> {
    validate_chunk(c)?;
    let op = ensure_operation(tx, key, row, &c.batch_id).await?;
    if op.manifest.is_some() {
        let m = persistence::manifest(&op)?;
        if !m
            .parts
            .iter()
            .any(|p| p.doc_id == c.doc_id && p.bytes == c.total_bytes && p.hash == c.hash)
        {
            return Err(ItemError::Conflict);
        }
    }
    let headers = db!(chunks(key, &c.batch_id)
        .select_only()
        .columns([
            chunk::Column::DocId,
            chunk::Column::TotalBytes,
            chunk::Column::Hash
        ])
        .distinct()
        .limit(MAX_ITEM_MANIFEST_PARTS as u64 + 1)
        .into_tuple::<(String, i32, String)>()
        .all(tx))?;
    let mut found = false;
    let mut total = c.total_bytes as usize;
    for (id, size, hash) in &headers {
        if id == &c.doc_id {
            found = true;
            if *size != c.total_bytes as i32 || hash != &c.hash {
                return Err(ItemError::Conflict);
            }
        } else {
            total += *size as usize;
        }
    }
    if (!found && headers.len() >= MAX_ITEM_MANIFEST_PARTS) || total > MAX_ITEM_ASSEMBLY_BYTES {
        return Err(ItemError::Capacity);
    }
    if let Some(old) = db!(chunks(key, &c.batch_id)
        .filter(chunk::Column::DocId.eq(&c.doc_id))
        .filter(chunk::Column::Offset.eq(c.offset as i32))
        .one(tx))?
    {
        if old.raw != c.bytes {
            return Err(ItemError::Conflict);
        }
        return Ok((op, true));
    }
    row.raw_bytes = row
        .raw_bytes
        .checked_add(c.bytes.len() as i64)
        .ok_or(ItemError::Capacity)?;
    db!(chunk::Entity::insert(chunk::ActiveModel {
        app_id: Set(key.app_id.clone()),
        workspace_id: Set(key.workspace_id.clone()),
        batch_id: Set(c.batch_id.clone()),
        doc_id: Set(c.doc_id.clone()),
        offset: Set(c.offset as i32),
        total_bytes: Set(c.total_bytes as i32),
        hash: Set(c.hash.clone()),
        raw: Set(c.bytes.clone())
    })
    .exec_without_returning(tx))?;
    Ok((op, false))
}
async fn offsets(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    batch: &str,
    part: &ItemFragmentMeta,
) -> ItemResult<Vec<u32>> {
    let rows = db!(chunks(key, batch)
        .select_only()
        .column(chunk::Column::Offset)
        .filter(chunk::Column::DocId.eq(&part.doc_id))
        .order_by_asc(chunk::Column::Offset)
        .limit((MAX_ITEM_SHARD_BYTES / MAX_ITEM_FRAGMENT_CHUNK_BYTES + 1) as u64)
        .into_tuple::<i32>()
        .all(tx))?;
    let known: BTreeSet<_> = rows.into_iter().collect();
    Ok((0..part.bytes)
        .step_by(MAX_ITEM_FRAGMENT_CHUNK_BYTES)
        .filter(|v| !known.contains(&(*v as i32)))
        .collect())
}
#[cfg(test)]
pub(super) async fn assemble(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    m: &ItemManifest,
) -> ItemResult<Option<Vec<Vec<u8>>>> {
    assemble_with_offsets(tx, key, m, None).await
}
async fn assemble_with_offsets(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    m: &ItemManifest,
    mut prefetched: Option<&mut RecoveryOffsets>,
) -> ItemResult<Option<Vec<Vec<u8>>>> {
    for part in &m.parts {
        let missing = match prefetched.as_deref_mut() {
            Some(facts) => facts.missing(tx, key, &m.batch_id, part).await?,
            None => offsets(tx, key, &m.batch_id, part).await?,
        };
        if !missing.is_empty() {
            return Ok(None);
        }
    }
    let mut result = Vec::new();
    for part in &m.parts {
        let rows = db!(chunks(key, &m.batch_id)
            .filter(chunk::Column::DocId.eq(&part.doc_id))
            .order_by_asc(chunk::Column::Offset)
            .limit((MAX_ITEM_SHARD_BYTES / MAX_ITEM_FRAGMENT_CHUNK_BYTES + 1) as u64)
            .all(tx))?;
        let mut bytes = Vec::with_capacity(part.bytes as usize);
        for row in rows {
            let c = ItemFragmentChunk {
                batch_id: row.batch_id,
                doc_id: row.doc_id,
                offset: row.offset as u32,
                total_bytes: row.total_bytes as u32,
                hash: row.hash,
                bytes: row.raw,
            };
            validate_chunk(&c)?;
            if c.offset as usize != bytes.len()
                || c.total_bytes != part.bytes
                || c.hash != part.hash
            {
                return Err(ItemError::InvalidBatch);
            }
            bytes.extend_from_slice(&c.bytes);
        }
        if bytes.len() != part.bytes as usize || blake3::hash(&bytes).to_hex().as_str() != part.hash
        {
            return Err(ItemError::InvalidBatch);
        }
        crdt::metadata(&bytes)?;
        result.push(bytes);
    }
    Ok(Some(result))
}
async fn missing_dependencies(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    m: &ItemManifest,
) -> ItemResult<Vec<String>> {
    if m.dependencies.is_empty() {
        return Ok(vec![]);
    }
    let mut applied = BTreeSet::new();
    for batch in m.dependencies.chunks(128) {
        let ids = db!(persistence::operations(key)
            .select_only()
            .column(operation::Column::BatchId)
            .filter(operation::Column::BatchId.is_in(batch.iter().cloned()))
            .filter(operation::Column::Applied.eq(true))
            .filter(operation::Column::Manifest.is_not_null())
            .into_tuple::<String>()
            .all(tx))?;
        applied.extend(ids);
    }
    Ok(m.dependencies
        .iter()
        .filter(|id| !applied.contains(*id))
        .cloned()
        .collect())
}
impl Store {
    async fn attempt_item_operation(
        &self,
        tx: &DatabaseTransaction,
        key: &ItemSpaceKey,
        row: &mut super::entities::space::Model,
        mut op: operation::Model,
        mut prefetched: Option<&mut RecoveryOffsets>,
    ) -> ItemResult<Vec<Committed>> {
        if op.applied || op.manifest.is_none() {
            return Ok(vec![]);
        }
        let m = persistence::manifest(&op)?;
        // Once verified durable, dependency polling reads only small SQL facts. Do
        // not repeatedly assemble eight MiB parts while an older writer prefix is missing.
        let mut verified = None;
        if !op.durable {
            let Some(parts) = assemble_with_offsets(tx, key, &m, prefetched.as_deref_mut()).await?
            else {
                return Ok(vec![]);
            };
            verified = Some(parts);
            op.durable = true;
            db!(
                operation::Entity::update(op.clone().into_active_model().reset_all())
                    .exec_without_returning(tx)
            )?;
        }
        let version = crdt::decode_version(&row.applied_version)?;
        if crdt::prefix(&version, m.writer.peer_id).checked_add(1) != Some(m.writer.counter)
            || !crdt::dominates(&version, &m.base_version)
            || !missing_dependencies(tx, key, &m).await?.is_empty()
        {
            return Ok(vec![]);
        }
        let parts = match verified {
            Some(parts) => parts,
            None => assemble_with_offsets(tx, key, &m, prefetched)
                .await?
                .ok_or(ItemError::Schema)?,
        };
        let peer = row.peer_id.parse().map_err(|_| ItemError::Schema)?;
        let mut candidates = Candidates::new();
        for (meta, bytes) in m.parts.iter().zip(parts) {
            match self
                .load_shard_with(tx, key, peer, &mut candidates, &meta.doc_id, true)
                .await
            {
                Ok(()) => {}
                Err(ItemError::NotFound) => {
                    candidates.insert(
                        meta.doc_id.clone(),
                        cache::fresh(
                            key,
                            meta.doc_id.clone(),
                            meta.kind,
                            meta.allocation_owner,
                            peer,
                            false,
                        )?,
                    );
                }
                Err(e) => return Err(e),
            }
            let c = candidates.get_mut(&meta.doc_id).ok_or(ItemError::Schema)?;
            if c.kind != meta.kind || c.owner != meta.allocation_owner {
                return Err(ItemError::Conflict);
            }
            let status = c.import(&[bytes], ItemError::InvalidBatch)?;
            if status.pending.is_some() {
                return Ok(vec![]);
            }
        }
        // Recovery may apply multiple operations in one transaction; each uses
        // the head advanced by the preceding successful operation.
        let next = row.change_head.checked_add(1).ok_or(ItemError::Capacity)?;
        let mut proj_ctx = projection::ProjectionContext::new();
        projection::project_candidates(tx, key, row, &mut candidates, next, &mut proj_ctx).await?;
        graph_schema::reconcile_with_context(
            tx,
            key,
            candidates.values().map(|c| &c.changes),
            false,
            next,
            Some(proj_ctx.reconcile_input()),
        )
        .await?;
        self.item_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .observe(&candidates);
        let committed = persistence::save_candidates(
            tx,
            key,
            candidates,
            &m,
            next,
            self.item_checkpoint_policy(),
            true,
        )
        .await?;
        op.change_summary = proj_ctx.summary.encoded()?;
        persistence::applied(tx, row, &mut op, &m).await?;
        Ok(committed)
    }
    async fn recovery_round(
        &self,
        tx: &DatabaseTransaction,
        key: &ItemSpaceKey,
        row: &mut super::entities::space::Model,
        limit: u32,
        applied: &mut AppliedShards,
    ) -> ItemResult<()> {
        let base = persistence::operations(key)
            .select_only()
            .column(operation::Column::BatchId)
            .filter(operation::Column::Applied.eq(false));
        let mut ids = db!(base
            .clone()
            .filter(operation::Column::BatchId.gt(&row.recover_after))
            .order_by_asc(operation::Column::BatchId)
            .limit(limit as u64)
            .into_tuple::<String>()
            .all(tx))?;
        if ids.len() < limit as usize && !row.recover_after.is_empty() {
            let wrap = db!(base
                .filter(operation::Column::BatchId.lte(&row.recover_after))
                .order_by_asc(operation::Column::BatchId)
                .limit(limit as u64 - ids.len() as u64)
                .into_tuple::<String>()
                .all(tx))?;
            ids.extend(wrap);
        }
        // At most four legal manifests (4 MiB) accompany the selected ID headers.
        for batch in ids.chunks(4) {
            let operations = db!(persistence::operations(key)
                .filter(operation::Column::BatchId.is_in(batch.iter().cloned()))
                .all(tx))?;
            self.recovery_batch(tx, key, row, batch, operations, applied)
                .await?;
        }
        Ok(())
    }
    async fn recovery_batch(
        &self,
        tx: &DatabaseTransaction,
        key: &ItemSpaceKey,
        row: &mut super::entities::space::Model,
        batch: &[String],
        mut operations: Vec<operation::Model>,
        applied: &mut AppliedShards,
    ) -> ItemResult<()> {
        let mut prefetched = RecoveryOffsets::new(batch, &operations);
        // Keep the selected order, including wrap. Each attempt reads current
        // version, dependencies and shards after the preceding attempt.
        for id in batch {
            let index = operations
                .iter()
                .position(|op| &op.batch_id == id)
                .ok_or(ItemError::Schema)?;
            // No candidate survives the next attempt. SQL is the recovery checkpoint.
            applied.prepare_attempt();
            let values = self
                .attempt_item_operation(
                    tx,
                    key,
                    row,
                    operations.swap_remove(index),
                    Some(&mut prefetched),
                )
                .await?;
            applied.record(values);
            row.recover_after = id.clone();
        }
        Ok(())
    }
    pub async fn item_recover(&self, key: &ItemSpaceKey, limit: u32) -> ItemResult<ItemSpaceState> {
        crdt::validate_key(key)?;
        if !(1..=MAX_ITEM_RECOVERY_OPERATIONS).contains(&limit) {
            return Err(ItemError::InvalidPage);
        }
        let tx = persistence::begin(self).await?;
        let result = async {
            let mut row = persistence::lock_space(&tx, key).await?;
            let mut applied = AppliedShards::default();
            if row.pending > 0 {
                self.recovery_round(&tx, key, &mut row, limit, &mut applied)
                    .await?;
                persistence::save(&tx, &row).await?;
            }
            Ok((persistence::state(&row)?, applied.latest, applied.dirty))
        }
        .await;
        self.finish_items_with_dirty(key, tx, result).await
    }
    pub async fn item_receive_manifest(
        &self,
        key: &ItemSpaceKey,
        m: &ItemManifest,
    ) -> ItemResult<ItemImportResult> {
        validate_manifest(key, m)?;
        let tx = persistence::begin(self).await?;
        let result = async {
            let mut row = persistence::lock_space(&tx, key).await?;
            let mut applied = AppliedShards::default();
            let (op, duplicate) = stage_manifest(&tx, key, &mut row, m).await?;
            let committed = self
                .attempt_item_operation(&tx, key, &mut row, op, None)
                .await?;
            applied.record(committed);
            // One targeted attempt plus a bounded fair pass, independent of journal order.
            if row.pending > 0 {
                self.recovery_round(
                    &tx,
                    key,
                    &mut row,
                    MAX_ITEM_RECOVERY_OPERATIONS,
                    &mut applied,
                )
                .await?;
            }
            persistence::save(&tx, &row).await?;
            let op = db!(persistence::operations(key)
                .filter(operation::Column::BatchId.eq(&m.batch_id))
                .one(&tx))?
            .ok_or(ItemError::Schema)?;
            Ok((
                ItemImportResult {
                    state: persistence::state(&row)?,
                    receipts: vec![persistence::receipt(&op, duplicate)],
                },
                applied.latest,
                applied.dirty,
            ))
        }
        .await;
        self.finish_items_with_dirty(key, tx, result).await
    }
    pub async fn item_receive_fragment(
        &self,
        key: &ItemSpaceKey,
        c: &ItemFragmentChunk,
    ) -> ItemResult<ItemFragmentReceipt> {
        crdt::validate_key(key)?;
        validate_chunk(c)?;
        let tx = persistence::begin(self).await?;
        let result = async {
            let mut row = persistence::lock_space(&tx, key).await?;
            let mut applied = AppliedShards::default();
            let (op, duplicate) = put_chunk(&tx, key, &mut row, c).await?;
            let committed = self
                .attempt_item_operation(&tx, key, &mut row, op, None)
                .await?;
            applied.record(committed);
            if row.pending > 0 {
                self.recovery_round(
                    &tx,
                    key,
                    &mut row,
                    MAX_ITEM_RECOVERY_OPERATIONS,
                    &mut applied,
                )
                .await?;
            }
            persistence::save(&tx, &row).await?;
            let op = db!(persistence::operations(key)
                .filter(operation::Column::BatchId.eq(&c.batch_id))
                .one(&tx))?
            .ok_or(ItemError::Schema)?;
            let operation = op
                .manifest
                .as_ref()
                .map(|_| persistence::receipt(&op, duplicate));
            Ok((
                ItemFragmentReceipt {
                    state: persistence::state(&row)?,
                    batch_id: c.batch_id.clone(),
                    doc_id: c.doc_id.clone(),
                    offset: c.offset,
                    durable: true,
                    duplicate,
                    operation,
                },
                applied.latest,
                applied.dirty,
            ))
        }
        .await;
        self.finish_items_with_dirty(key, tx, result).await
    }
    pub async fn item_manifest(
        &self,
        key: &ItemSpaceKey,
        batch_id: &str,
    ) -> ItemResult<Option<ItemManifest>> {
        crdt::validate_key(key)?;
        crdt::node_id(batch_id)?;
        db!(persistence::operations(key)
            .filter(operation::Column::BatchId.eq(batch_id))
            .filter(operation::Column::Manifest.is_not_null())
            .one(&self.connection))?
        .as_ref()
        .map(persistence::manifest)
        .transpose()
    }
    pub async fn item_fragment(
        &self,
        key: &ItemSpaceKey,
        batch_id: &str,
        doc_id: &str,
        offset: u32,
    ) -> ItemResult<Option<ItemFragmentChunk>> {
        crdt::validate_key(key)?;
        crdt::node_id(batch_id)?;
        crdt::node_id(doc_id)?;
        if offset as usize >= MAX_ITEM_SHARD_BYTES
            || !(offset as usize).is_multiple_of(MAX_ITEM_FRAGMENT_CHUNK_BYTES)
        {
            return Err(ItemError::InvalidPage);
        }
        // Available even for orphan/incomplete parts; a third node can relay durable chunks.
        let row = db!(chunks(key, batch_id)
            .filter(chunk::Column::DocId.eq(doc_id))
            .filter(chunk::Column::Offset.eq(offset as i32))
            .one(&self.connection))?;
        row.map(|r| {
            let c = ItemFragmentChunk {
                batch_id: r.batch_id,
                doc_id: r.doc_id,
                offset: r.offset as u32,
                total_bytes: r.total_bytes as u32,
                hash: r.hash,
                bytes: r.raw,
            };
            validate_chunk(&c)?;
            Ok(c)
        })
        .transpose()
    }
    pub async fn item_page(
        &self,
        key: &ItemSpaceKey,
        epoch: Option<&str>,
        after: u64,
        limit: u32,
    ) -> ItemResult<ItemRawPage> {
        check_page(key, after, limit)?;
        let tx = persistence::begin(self).await?;
        let result = async {
            let row = persistence::lock_space(&tx, key).await?;
            check_cursor(&row, epoch, after, row.head)?;
            // Header-only lookahead avoids ever materializing 128 one-MiB manifests.
            let headers = db!(persistence::operations(key)
                .select_only()
                .columns([
                    operation::Column::Sequence,
                    operation::Column::BatchId,
                    operation::Column::ManifestBytes
                ])
                .filter(operation::Column::Sequence.gt(after as i64))
                .filter(operation::Column::Sequence.lte(row.head))
                .order_by_asc(operation::Column::Sequence)
                .limit(limit as u64 + 1)
                .into_tuple::<(i64, String, i32)>()
                .all(&tx))?;
            let mut entries = Vec::new();
            let mut through = after;
            let mut bytes = 0usize;
            for (sequence, id, size) in headers.iter().take(limit as usize) {
                if *size <= 0
                    || *size as usize > MAX_ITEM_MANIFEST_BYTES
                    || *sequence as u64 != through + 1
                {
                    return Err(ItemError::Schema);
                }
                if bytes + *size as usize > MAX_ITEM_PAGE_BYTES {
                    break;
                }
                let op = db!(persistence::operations(key)
                    .filter(operation::Column::BatchId.eq(id))
                    .one(&tx))?
                .ok_or(ItemError::Schema)?;
                let manifest = persistence::manifest(&op)?;
                bytes += *size as usize;
                through = *sequence as u64;
                entries.push(ItemBatch {
                    sequence: through,
                    batch_id: id.clone(),
                    manifest,
                });
            }
            let has_more = through < row.head as u64;
            if entries.is_empty() && has_more {
                return Err(ItemError::Schema);
            }
            Ok((
                ItemRawPage {
                    state: persistence::state(&row)?,
                    through,
                    has_more,
                    entries,
                },
                vec![],
            ))
        }
        .await;
        self.finish_items(key, tx, result, false).await
    }
    pub async fn item_pending(
        &self,
        key: &ItemSpaceKey,
        after: &str,
        limit: u32,
    ) -> ItemResult<ItemPendingPage> {
        check_page(key, 0, limit)?;
        if !after.is_empty() {
            crdt::node_id(after).map_err(|_| ItemError::InvalidPage)?;
        }
        let tx = persistence::begin(self).await?;
        let result = async {
            let row = persistence::lock_space(&tx, key).await?;
            let ids = db!(persistence::operations(key)
                .select_only()
                .column(operation::Column::BatchId)
                .filter(operation::Column::Applied.eq(false))
                .filter(operation::Column::BatchId.gt(after))
                .order_by_asc(operation::Column::BatchId)
                .limit(limit as u64 + 1)
                .into_tuple::<String>()
                .all(&tx))?;
            let version = crdt::decode_version(&row.applied_version)?;
            let mut entries = Vec::new();
            let mut through = after.to_owned();
            let mut bytes = bounded_json(
                &ItemPendingPage {
                    entries: vec![],
                    through: "00000000-0000-0000-0000-000000000000".into(),
                    has_more: false,
                },
                MAX_ITEM_PAGE_BYTES,
            )?
            .len();
            for id in ids.iter().take(limit as usize) {
                let op = db!(persistence::operations(key)
                    .filter(operation::Column::BatchId.eq(id))
                    .one(&tx))?
                .ok_or(ItemError::Schema)?;
                let mut entry = ItemPendingOperation {
                    batch_id: id.clone(),
                    missing_manifest: op.manifest.is_none(),
                    durable: op.durable,
                    missing_fragments: vec![],
                    missing_dependencies: vec![],
                    missing_version: vec![],
                };
                if op.manifest.is_some() {
                    let m = persistence::manifest(&op)?;
                    for part in &m.parts {
                        let missing = offsets(&tx, key, id, part).await?;
                        if !missing.is_empty() {
                            entry.missing_fragments.push(ItemMissingFragment {
                                doc_id: part.doc_id.clone(),
                                offsets: missing,
                            });
                        }
                    }
                    entry.missing_dependencies = missing_dependencies(&tx, key, &m).await?;
                    entry.missing_version = m
                        .base_version
                        .into_iter()
                        .filter(|v| crdt::prefix(&version, v.peer_id) < v.counter)
                        .collect();
                }
                let size = bounded_json(&entry, MAX_ITEM_PAGE_BYTES)?.len()
                    + usize::from(!entries.is_empty());
                if bytes + size > MAX_ITEM_PAGE_BYTES {
                    break;
                }
                bytes += size;
                through = id.clone();
                entries.push(entry);
            }
            let has_more = ids.len() > entries.len();
            Ok((
                ItemPendingPage {
                    entries,
                    through,
                    has_more,
                },
                vec![],
            ))
        }
        .await;
        self.finish_items(key, tx, result, false).await
    }
    pub async fn item_changes(
        &self,
        key: &ItemSpaceKey,
        epoch: Option<&str>,
        after: u64,
        limit: u32,
    ) -> ItemResult<ItemChangePage> {
        check_page(key, after, limit)?;
        let tx = persistence::begin(self).await?;
        let result = async {
            let row = persistence::lock_space(&tx, key).await?;
            check_cursor(&row, epoch, after, row.change_head)?;
            let ids = db!(persistence::operations(key)
                .select_only()
                .columns([
                    operation::Column::ChangeSequence,
                    operation::Column::BatchId,
                    operation::Column::DocIds,
                ])
                .filter(operation::Column::ChangeSequence.gt(after as i64))
                .filter(operation::Column::ChangeSequence.lte(row.change_head))
                .order_by_asc(operation::Column::ChangeSequence)
                .limit(limit as u64 + 1)
                .into_tuple::<(i64, String, Vec<u8>)>()
                .all(&tx))?;
            let mut entries = Vec::new();
            let mut through = after;
            for (sequence, id, encoded_ids) in ids.iter().take(limit as usize) {
                through = *sequence as u64;
                let doc_ids: Vec<String> =
                    serde_json::from_slice(encoded_ids).map_err(|_| ItemError::Schema)?;
                if doc_ids.len() > MAX_ITEM_MANIFEST_PARTS {
                    return Err(ItemError::Schema);
                }
                entries.push(ItemAppliedChange {
                    sequence: through,
                    batch_id: id.clone(),
                    doc_ids,
                });
            }
            Ok((
                ItemChangePage {
                    state: persistence::state(&row)?,
                    through,
                    has_more: through < row.change_head as u64,
                    entries,
                },
                vec![],
            ))
        }
        .await;
        self.finish_items(key, tx, result, false).await
    }
}
fn check_page(key: &ItemSpaceKey, after: u64, limit: u32) -> ItemResult<()> {
    crdt::validate_key(key)?;
    if after > i64::MAX as u64 || !(1..=MAX_ITEM_PAGE).contains(&limit) {
        Err(ItemError::InvalidPage)
    } else {
        Ok(())
    }
}
fn check_cursor(
    row: &super::entities::space::Model,
    epoch: Option<&str>,
    after: u64,
    head: i64,
) -> ItemResult<()> {
    if epoch.is_some_and(|e| e != row.epoch)
        || after > head as u64
        || (after > 0 && epoch.is_none())
    {
        Err(ItemError::InvalidPage)
    } else {
        Ok(())
    }
}
