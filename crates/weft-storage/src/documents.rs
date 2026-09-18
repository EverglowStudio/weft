//! Bounded Loro document persistence. Raw updates, projections, and command receipts commit in the same SQL transaction.
//! PG writers restore/edit under the document row lock; they neither cache candidate state nor publish ACKs before commit.
mod entities;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod optimization_tests;

use crate::{Store, repository::db};
use entities::{document, inbox, receipt, workspace};
use loro::{
    ContainerType, EncodedBlobMode, ExportMode, ImportBlobMetadata, LoroDoc, LoroValue,
    VersionVector,
};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DatabaseTransaction, DbBackend, DbErr,
    EntityTrait, QueryFilter, QueryOrder, QuerySelect, Schema, Set, TransactionTrait,
    sea_query::OnConflict,
};
use std::collections::{BTreeMap, BTreeSet};

pub const DOCUMENT_SCHEMA: &str = "weft.document.text.v1";
pub const MAX_DOCUMENT_TEXT_BYTES: usize = 64 * 1024;
pub const MAX_DOCUMENT_TITLE_BYTES: usize = 1024;
pub const MAX_DOCUMENT_BATCH_BYTES: usize = 48 * 1024;
pub const MAX_DOCUMENT_PAGE_BYTES: usize = MAX_DOCUMENT_BATCH_BYTES;
pub const MAX_DOCUMENT_HISTORY_BYTES: usize = 1024 * 1024;
pub const MAX_DOCUMENT_RECEIPT_BYTES: usize = 1024 * 1024;
pub const MAX_DOCUMENT_BATCHES: usize = 4096;
pub const MAX_DOCUMENT_RECEIPTS: usize = 4096;
pub const MAX_DOCUMENT_PEERS: usize = 256;
pub const MAX_DOCUMENT_PAGE: u32 = 64;
pub const MAX_WORKSPACE_DOCUMENTS: i32 = 128;
// Also bound the operation count represented by compressed encodings, including pending operations and duplicate raw updates.
pub const MAX_DOCUMENT_OPERATIONS: u64 = 256 * 1024;
// Internal SQL layout version; the document/RPC schema remains v1.
const SCHEMA_VERSION: i32 = 2;
const COMMAND_DIGEST_BYTES: usize = 32;

type Result<T> = std::result::Result<T, DocumentError>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DocumentKey {
    pub app_id: String,
    pub workspace_id: String,
    pub document_id: String,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DocumentPeerVersion {
    pub peer_id: u64,
    pub counter: u32,
}
pub type DocumentVersion = Vec<DocumentPeerVersion>;
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DocumentSnapshot {
    pub key: DocumentKey,
    pub schema: String,
    pub peer_id: u64,
    pub head: u64,
    pub text: String,
    pub title: String,
    pub applied_version: DocumentVersion,
    /// The number of persisted raw batches that still contain at least one unapplied operation.
    pub pending: u32,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DocumentReceipt {
    pub durable: bool,
    /// All operations in this batch are included in snapshot.applied_version.
    pub applied: bool,
    pub duplicate: bool,
    pub batch_id: String,
    pub sequence: u64,
    pub snapshot: DocumentSnapshot,
}
/// One raw update in an atomic, bounded import request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DocumentImport {
    pub batch_id: String,
    pub bytes: Vec<u8>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DocumentBatchReceipt {
    pub durable: bool,
    pub applied: bool,
    pub duplicate: bool,
    pub batch_id: String,
    pub sequence: u64,
}
/// Every receipt is evaluated against this one final transaction projection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DocumentImportResult {
    pub snapshot: DocumentSnapshot,
    pub receipts: Vec<DocumentBatchReceipt>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DocumentBatch {
    pub sequence: u64,
    pub batch_id: String,
    pub bytes: Vec<u8>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DocumentPage {
    pub key: DocumentKey,
    pub peer_id: u64,
    pub head: u64,
    pub through: u64,
    pub entries: Vec<DocumentBatch>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DocumentSummary {
    pub document_id: String,
    pub head: u64,
    pub replica_id: String,
    pub applied_version: DocumentVersion,
    pub pending: u32,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DocumentList {
    pub entries: Vec<DocumentSummary>,
    pub through: String,
    pub has_more: bool,
}
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DocumentError {
    #[error("document identities must contain 1..128 UTF-8 bytes without NUL")]
    InvalidKey,
    #[error("command id must contain 1..128 UTF-8 bytes without NUL")]
    InvalidCommand,
    #[error("version must contain ordered unique peers and positive signed-32-bit counters")]
    InvalidVersion,
    #[error("batch must be a bounded Loro updates blob with a valid id")]
    InvalidBatch,
    #[error("invalid page cursor or limit")]
    InvalidPage,
    #[error("id was already used with different content")]
    Conflict,
    #[error("document version changed; reload before editing")]
    StaleVersion,
    #[error("document, workspace, batch or history capacity reached")]
    Capacity,
    #[error("document schema is unavailable, unsupported or inconsistent")]
    Schema,
    #[error("CRDT operation failed")]
    Crdt,
    #[error("database operation failed")]
    Database,
}
impl From<DbErr> for DocumentError {
    fn from(_: DbErr) -> Self {
        // Keep database text that may contain SQL parameters or credentials out of the API.
        Self::Database
    }
}

/// Called by SQLite bootstrap or a separate PG migration; the caller owns the transaction commit.
pub async fn create_schema(tx: &DatabaseTransaction) -> Result<()> {
    let schema = Schema::new(tx.get_database_backend());
    db!(tx.execute(
        schema
            .create_table_from_entity(workspace::Entity)
            .if_not_exists()
    ))?;
    db!(tx.execute(
        schema
            .create_table_from_entity(document::Entity)
            .if_not_exists()
    ))?;
    db!(tx.execute(
        schema
            .create_table_from_entity(inbox::Entity)
            .if_not_exists()
    ))?;
    db!(tx.execute(
        schema
            .create_table_from_entity(receipt::Entity)
            .if_not_exists()
    ))?;
    for mut index in schema.create_index_from_entity(inbox::Entity) {
        db!(tx.execute(index.if_not_exists()))?;
    }
    Ok(())
}

/// A normal open validates all columns without writes; each document read also checks schema_version.
pub async fn validate_schema(conn: &impl ConnectionTrait) -> Result<()> {
    db!(workspace::Entity::find().limit(1).all(conn)).map_err(|_| DocumentError::Schema)?;
    db!(document::Entity::find().limit(1).all(conn)).map_err(|_| DocumentError::Schema)?;
    db!(inbox::Entity::find().limit(1).all(conn)).map_err(|_| DocumentError::Schema)?;
    db!(receipt::Entity::find().limit(1).all(conn)).map_err(|_| DocumentError::Schema)?;
    if db!(document::Entity::find()
        .filter(document::Column::SchemaVersion.ne(SCHEMA_VERSION))
        .one(conn))?
    .is_some()
    {
        return Err(DocumentError::Schema);
    }
    Ok(())
}

impl Store {
    pub async fn doc_snapshot(&self, key: &DocumentKey) -> Result<DocumentSnapshot> {
        validate_key(key)?;
        let tx = db!(self.connection.begin())?;
        let result = async { snapshot(&lock_document(&tx, key).await?) }.await;
        finish(tx, result).await
    }

    /// The listing cursor is scoped to (app, workspace) and does not represent the applied causal frontier.
    pub async fn doc_list(
        &self,
        app_id: &str,
        workspace_id: &str,
        after_document_id: &str,
        limit: u32,
    ) -> Result<DocumentList> {
        if !valid_id(app_id) || !valid_id(workspace_id) {
            return Err(DocumentError::InvalidKey);
        }
        if !(1..=MAX_DOCUMENT_PAGE).contains(&limit)
            || (!after_document_id.is_empty() && !valid_id(after_document_id))
        {
            return Err(DocumentError::InvalidPage);
        }
        let mut rows = db!(document::Entity::find()
            .filter(document::Column::AppId.eq(app_id))
            .filter(document::Column::WorkspaceId.eq(workspace_id))
            .filter(document::Column::DocumentId.gt(after_document_id))
            .order_by_asc(document::Column::DocumentId)
            .limit(u64::from(limit) + 1)
            .all(&self.connection))?;
        let has_more = rows.len() > limit as usize;
        rows.truncate(limit as usize);
        let mut entries = Vec::with_capacity(rows.len());
        for row in rows {
            let current = snapshot(&row)?;
            entries.push(DocumentSummary {
                document_id: current.key.document_id,
                head: current.head,
                replica_id: current.peer_id.to_string(),
                applied_version: current.applied_version,
                pending: current.pending,
            });
        }
        let through = entries
            .last()
            .map(|e| e.document_id.clone())
            .unwrap_or_else(|| after_document_id.to_owned());
        Ok(DocumentList {
            entries,
            through,
            has_more,
        })
    }

    pub async fn doc_edit(
        &self,
        key: &DocumentKey,
        command_id: &str,
        expected_version: &[DocumentPeerVersion],
        text: &str,
        title: &str,
    ) -> Result<DocumentReceipt> {
        validate_key(key)?;
        if !valid_id(command_id) {
            return Err(DocumentError::InvalidCommand);
        }
        let expected = encode_version(expected_version)?;
        validate_text(text, title)?;
        let digest = command_digest(key, command_id, &expected, text, title);
        let tx = db!(self.connection.begin())?;
        let result = async {
            let mut row = lock_document(&tx, key).await?;
            if let Some(old) = db!(receipt::Entity::find_by_id((
                key.app_id.clone(),
                key.workspace_id.clone(),
                key.document_id.clone(),
                command_id.to_owned(),
            ))
            .one(&tx))?
            {
                if old.command_digest.len() != COMMAND_DIGEST_BYTES {
                    return Err(DocumentError::Schema);
                }
                if old.command_digest != digest {
                    return Err(DocumentError::Conflict);
                }
                let batch = db!(inbox::Entity::find_by_id((
                    key.app_id.clone(),
                    key.workspace_id.clone(),
                    key.document_id.clone(),
                    old.batch_id.clone(),
                ))
                .one(&tx))?
                .ok_or(DocumentError::Schema)?;
                return make_receipt(
                    &row,
                    old.batch_id,
                    old.sequence,
                    true,
                    &metadata(&batch.raw)?,
                );
            }
            if row.applied_version != expected {
                return Err(DocumentError::StaleVersion);
            }
            let receipt_size = COMMAND_DIGEST_BYTES + command_id.len();
            if row.receipt_count as usize >= MAX_DOCUMENT_RECEIPTS
                || row.receipt_bytes as usize + receipt_size > MAX_DOCUMENT_RECEIPT_BYTES
            {
                return Err(DocumentError::Capacity);
            }
            let mut raw = load_raw(&tx, &row).await?;
            let candidate = replay(&raw)?;
            // Verify that raw updates match the projection before any edit; corruption requires an explicit rebuild.
            verify_projection(&row, &candidate, &raw)?;
            candidate
                .set_peer_id(peer_id(&row)?)
                .map_err(|_| DocumentError::Crdt)?;
            let before = candidate.oplog_vv();
            candidate
                .get_text("body")
                .update(
                    text,
                    loro::UpdateOptions {
                        timeout_ms: Some(200.0),
                        ..Default::default()
                    },
                )
                .map_err(|_| DocumentError::Crdt)?;
            candidate
                .get_map("meta")
                .insert("title", title)
                .map_err(|_| DocumentError::Crdt)?;
            candidate.commit();
            let bytes = candidate
                .export(ExportMode::updates(&before))
                .map_err(|_| DocumentError::Crdt)?;
            let batch_id = uuid::Uuid::new_v4().to_string();
            let index = raw.push(batch_id.clone(), bytes)?;
            check_history(&raw)?;
            // The edited candidate already contains this update. Never replay the history again.
            project(&mut row, &candidate, &raw)?;
            append_rows(&tx, &mut row, &raw, index).await?;
            db!(receipt::ActiveModel {
                app_id: Set(key.app_id.clone()),
                workspace_id: Set(key.workspace_id.clone()),
                document_id: Set(key.document_id.clone()),
                command_id: Set(command_id.to_owned()),
                command_digest: Set(digest.to_vec()),
                batch_id: Set(batch_id.clone()),
                sequence: Set(row.head),
            }
            .insert(&tx))?;
            row.receipt_count += 1;
            row.receipt_bytes += receipt_size as i64;
            save_document(&tx, &row).await?;
            make_receipt(&row, batch_id, row.head, false, &raw.metadata[index])
        }
        .await;
        finish(tx, result).await
    }

    pub async fn doc_import(
        &self,
        key: &DocumentKey,
        batch_id: &str,
        bytes: &[u8],
    ) -> Result<DocumentReceipt> {
        validate_key(key)?;
        if !valid_id(batch_id) {
            return Err(DocumentError::InvalidBatch);
        }
        if bytes.len() > MAX_DOCUMENT_BATCH_BYTES {
            return Err(DocumentError::Capacity);
        }
        let result = self
            .doc_import_many(
                key,
                &[DocumentImport {
                    batch_id: batch_id.to_owned(),
                    bytes: bytes.to_vec(),
                }],
            )
            .await?;
        let ack = result
            .receipts
            .into_iter()
            .next()
            .ok_or(DocumentError::Schema)?;
        Ok(DocumentReceipt {
            durable: ack.durable,
            applied: ack.applied,
            duplicate: ack.duplicate,
            batch_id: ack.batch_id,
            sequence: ack.sequence,
            snapshot: result.snapshot,
        })
    }

    /// Atomically import 1..=64 updates totaling at most 48 KiB, without chunking.
    /// New IDs receive consecutive local sequences in first-appearance order.
    /// ACKs share the final projection and are returned only after SQL commit.
    pub async fn doc_import_many(
        &self,
        key: &DocumentKey,
        entries: &[DocumentImport],
    ) -> Result<DocumentImportResult> {
        validate_key(key)?;
        if entries.is_empty() {
            return Err(DocumentError::InvalidBatch);
        }
        if entries.len() > MAX_DOCUMENT_PAGE as usize {
            return Err(DocumentError::Capacity);
        }
        let mut total = 0usize;
        for entry in entries {
            if !valid_id(&entry.batch_id) {
                return Err(DocumentError::InvalidBatch);
            }
            total = total
                .checked_add(entry.bytes.len())
                .ok_or(DocumentError::Capacity)?;
            if entry.bytes.len() > MAX_DOCUMENT_BATCH_BYTES || total > MAX_DOCUMENT_PAGE_BYTES {
                return Err(DocumentError::Capacity);
            }
        }
        let tx = db!(self.connection.begin())?;
        let result = async {
            let mut row = lock_document(&tx, key).await?;
            if let Some(retried) = retry_imports(&tx, &row, entries).await? {
                return Ok(retried);
            }
            // Mixed/new requests recover the full authoritative history exactly once.
            let mut history = load_raw(&tx, &row).await?;
            let first_new = history.raw.len();
            let mut receipts = Vec::with_capacity(entries.len());
            for entry in entries {
                let (index, duplicate) = match history.ids.get(&entry.batch_id) {
                    Some(&index) => {
                        if history.raw[index] != entry.bytes {
                            return Err(DocumentError::Conflict);
                        }
                        (index, true)
                    }
                    None => (
                        history.push(entry.batch_id.clone(), entry.bytes.clone())?,
                        false,
                    ),
                };
                receipts.push(DocumentBatchReceipt {
                    durable: true,
                    applied: false,
                    duplicate,
                    batch_id: entry.batch_id.clone(),
                    sequence: index as u64 + 1,
                });
            }
            // Always use a fresh candidate. Any import/schema error drops it, even if Loro
            // partially changed its oplog or state before returning the error.
            let candidate = replay(&history)?;
            project(&mut row, &candidate, &history)?;
            append_rows(&tx, &mut row, &history, first_new).await?;
            save_document(&tx, &row).await?;
            let snapshot = snapshot(&row)?;
            for ack in &mut receipts {
                ack.applied = batch_applied(
                    &snapshot.applied_version,
                    &history.metadata[ack.sequence as usize - 1],
                );
            }
            Ok(DocumentImportResult { snapshot, receipts })
        }
        .await;
        finish(tx, result).await
    }

    pub async fn doc_page(
        &self,
        key: &DocumentKey,
        after: u64,
        limit: u32,
    ) -> Result<DocumentPage> {
        validate_key(key)?;
        if !(1..=MAX_DOCUMENT_PAGE).contains(&limit) || after > i64::MAX as u64 {
            return Err(DocumentError::InvalidPage);
        }
        let tx = db!(self.connection.begin())?;
        let result = async {
            let row = lock_document(&tx, key).await?;
            let current = snapshot(&row)?;
            if after > current.head {
                return Err(DocumentError::InvalidPage);
            }
            let rows = db!(inbox_query(key)
                .filter(inbox::Column::Sequence.gt(after as i64))
                .filter(inbox::Column::Sequence.lte(row.head))
                .order_by_asc(inbox::Column::Sequence)
                .limit(u64::from(limit))
                .all(&tx))?;
            let mut entries = Vec::new();
            let mut total_bytes = 0;
            let mut through = after;
            for batch in rows {
                if batch.sequence != through as i64 + 1
                    || batch.raw.len() > MAX_DOCUMENT_BATCH_BYTES
                {
                    return Err(DocumentError::Schema);
                }
                if total_bytes + batch.raw.len() > MAX_DOCUMENT_PAGE_BYTES {
                    break;
                }
                total_bytes += batch.raw.len();
                through = batch.sequence as u64;
                entries.push(DocumentBatch {
                    sequence: through,
                    batch_id: batch.batch_id,
                    bytes: batch.raw,
                });
            }
            if through == after && after < current.head {
                return Err(DocumentError::Schema);
            }
            Ok(DocumentPage {
                key: key.clone(),
                peer_id: current.peer_id,
                head: current.head,
                through,
                entries,
            })
        }
        .await;
        finish(tx, result).await
    }

    pub async fn doc_rebuild(&self, key: &DocumentKey) -> Result<DocumentSnapshot> {
        validate_key(key)?;
        let tx = db!(self.connection.begin())?;
        let result = async {
            let mut row = lock_document(&tx, key).await?;
            let raw = load_raw(&tx, &row).await?;
            let candidate = replay(&raw)?;
            project(&mut row, &candidate, &raw)?;
            save_document(&tx, &row).await?;
            snapshot(&row)
        }
        .await;
        finish(tx, result).await
    }
}

fn valid_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 128 && !id.contains('\0')
}
fn validate_key(key: &DocumentKey) -> Result<()> {
    if valid_id(&key.app_id) && valid_id(&key.workspace_id) && valid_id(&key.document_id) {
        Ok(())
    } else {
        Err(DocumentError::InvalidKey)
    }
}
fn validate_text(text: &str, title: &str) -> Result<()> {
    if text.len() > MAX_DOCUMENT_TEXT_BYTES || title.len() > MAX_DOCUMENT_TITLE_BYTES {
        Err(DocumentError::Capacity)
    } else if text.contains('\0') || title.contains('\0') {
        // PostgreSQL TEXT rejects NUL; SQLite follows the same contract.
        Err(DocumentError::Schema)
    } else {
        Ok(())
    }
}
fn document_pk(key: &DocumentKey) -> (String, String, String) {
    (
        key.app_id.clone(),
        key.workspace_id.clone(),
        key.document_id.clone(),
    )
}
fn key_of(row: &document::Model) -> DocumentKey {
    DocumentKey {
        app_id: row.app_id.clone(),
        workspace_id: row.workspace_id.clone(),
        document_id: row.document_id.clone(),
    }
}
fn inbox_query(key: &DocumentKey) -> sea_orm::Select<inbox::Entity> {
    inbox::Entity::find()
        .filter(inbox::Column::AppId.eq(&key.app_id))
        .filter(inbox::Column::WorkspaceId.eq(&key.workspace_id))
        .filter(inbox::Column::DocumentId.eq(&key.document_id))
}
fn peer_id(row: &document::Model) -> Result<u64> {
    row.peer_id
        .parse::<u64>()
        .map_err(|_| DocumentError::Schema)
}

async fn find_locked(
    tx: &DatabaseTransaction,
    key: &DocumentKey,
) -> Result<Option<document::Model>> {
    let query = document::Entity::find_by_id(document_pk(key));
    let query = if tx.get_database_backend() == DbBackend::Postgres {
        query.lock_exclusive()
    } else {
        query
    };
    Ok(db!(query.one(tx))?)
}
async fn lock_document(tx: &DatabaseTransaction, key: &DocumentKey) -> Result<document::Model> {
    // Leave the workspace untouched for existing documents so different documents do not contend on the listing row.
    if let Some(row) = find_locked(tx, key).await? {
        validate_row(&row)?;
        return Ok(row);
    }
    db!(workspace::Entity::insert(workspace::ActiveModel {
        app_id: Set(key.app_id.clone()),
        workspace_id: Set(key.workspace_id.clone()),
        documents: Set(0),
    })
    .on_conflict(
        OnConflict::columns([workspace::Column::AppId, workspace::Column::WorkspaceId])
            .do_nothing()
            .to_owned()
    )
    .exec_without_returning(tx))?;
    let query = workspace::Entity::find_by_id((key.app_id.clone(), key.workspace_id.clone()));
    let query = if tx.get_database_backend() == DbBackend::Postgres {
        query.lock_exclusive()
    } else {
        query
    };
    let space = db!(query.one(tx))?.ok_or(DocumentError::Schema)?;
    // Another process may have just created this document; reread under the lock to avoid counting it twice.
    if let Some(row) = find_locked(tx, key).await? {
        validate_row(&row)?;
        return Ok(row);
    }
    if !(0..MAX_WORKSPACE_DOCUMENTS).contains(&space.documents) {
        return Err(DocumentError::Capacity);
    }
    let count = space.documents + 1;
    let mut update: workspace::ActiveModel = space.into();
    update.documents = Set(count);
    db!(update.update(tx))?;
    let id = uuid::Uuid::new_v4();
    let mut peer_bytes = [0u8; 8];
    peer_bytes.copy_from_slice(&id.as_bytes()[..8]);
    let row = db!(document::ActiveModel {
        app_id: Set(key.app_id.clone()),
        workspace_id: Set(key.workspace_id.clone()),
        document_id: Set(key.document_id.clone()),
        schema_version: Set(SCHEMA_VERSION),
        peer_id: Set(u64::from_be_bytes(peer_bytes).to_string()),
        head: Set(0),
        text: Set(String::new()),
        title: Set(String::new()),
        applied_version: Set(Vec::new()),
        pending: Set(0),
        raw_bytes: Set(0),
        receipt_count: Set(0),
        receipt_bytes: Set(0),
    }
    .insert(tx))?;
    Ok(row)
}
fn validate_row(row: &document::Model) -> Result<()> {
    if row.schema_version != SCHEMA_VERSION
        || row.head < 0
        || row.head as usize > MAX_DOCUMENT_BATCHES
        || row.raw_bytes < 0
        || row.raw_bytes as usize > MAX_DOCUMENT_HISTORY_BYTES
        || row.receipt_count < 0
        || row.receipt_count as usize > MAX_DOCUMENT_RECEIPTS
        || row.receipt_bytes < 0
        || row.receipt_bytes as usize > MAX_DOCUMENT_RECEIPT_BYTES
    {
        return Err(DocumentError::Schema);
    }
    peer_id(row)?;
    Ok(())
}
fn snapshot(row: &document::Model) -> Result<DocumentSnapshot> {
    validate_row(row)?;
    validate_text(&row.text, &row.title).map_err(|_| DocumentError::Schema)?;
    if row.pending < 0 || i64::from(row.pending) > row.head {
        return Err(DocumentError::Schema);
    }
    Ok(DocumentSnapshot {
        key: key_of(row),
        schema: DOCUMENT_SCHEMA.to_owned(),
        peer_id: peer_id(row)?,
        head: row.head as u64,
        text: row.text.clone(),
        title: row.title.clone(),
        applied_version: decode_version(&row.applied_version)?,
        pending: row.pending as u32,
    })
}
fn make_receipt(
    row: &document::Model,
    batch_id: String,
    sequence: i64,
    duplicate: bool,
    meta: &ImportBlobMetadata,
) -> Result<DocumentReceipt> {
    if sequence <= 0 || sequence > row.head {
        return Err(DocumentError::Schema);
    }
    let snapshot = snapshot(row)?;
    let applied = batch_applied(&snapshot.applied_version, meta);
    Ok(DocumentReceipt {
        durable: true,
        applied,
        duplicate,
        batch_id,
        sequence: sequence as u64,
        snapshot,
    })
}
/// The caller holds the document row lock. Pure retries inspect only requested raw
/// batches and use the committed projection, just like the original single-import path.
async fn retry_imports(
    tx: &DatabaseTransaction,
    row: &document::Model,
    entries: &[DocumentImport],
) -> Result<Option<DocumentImportResult>> {
    let ids = entries
        .iter()
        .map(|entry| entry.batch_id.as_str())
        .collect::<BTreeSet<_>>();
    let existing = db!(inbox_query(&key_of(row))
        .filter(inbox::Column::BatchId.is_in(ids.iter().copied()))
        .limit(u64::from(MAX_DOCUMENT_PAGE))
        .all(tx))?
    .into_iter()
    .map(|batch| (batch.batch_id.clone(), batch))
    .collect::<BTreeMap<_, _>>();
    if existing.len() != ids.len() {
        // Do not parse metadata here: the full-history path will validate each row once.
        return Ok(None);
    }
    for entry in entries {
        let batch = &existing[&entry.batch_id];
        // Check every occurrence, including repeated IDs within the same request.
        if batch.raw != entry.bytes {
            return Err(DocumentError::Conflict);
        }
        if batch.sequence <= 0 || batch.sequence > row.head {
            return Err(DocumentError::Schema);
        }
    }
    let snapshot = snapshot(row)?;
    let mut receipts_by_id = BTreeMap::new();
    for (batch_id, batch) in existing {
        let meta = metadata(&batch.raw)?;
        receipts_by_id.insert(
            batch_id.clone(),
            DocumentBatchReceipt {
                durable: true,
                applied: batch_applied(&snapshot.applied_version, &meta),
                duplicate: true,
                batch_id,
                sequence: batch.sequence as u64,
            },
        );
    }
    let receipts = entries
        .iter()
        .map(|entry| receipts_by_id[&entry.batch_id].clone())
        .collect();
    Ok(Some(DocumentImportResult { snapshot, receipts }))
}

fn batch_applied(applied: &[DocumentPeerVersion], meta: &ImportBlobMetadata) -> bool {
    meta.partial_end_vv.iter().all(|(peer, end)| {
        applied
            .binary_search_by_key(peer, |v| v.peer_id)
            .map(|index| applied[index].counter)
            .unwrap_or(0)
            >= *end as u32
    })
}

/// Length-delimited UTF-8/binary fields avoid delimiter and field-boundary ambiguity.
/// `expected` has already passed canonical, ordered VV validation.
fn command_digest(
    key: &DocumentKey,
    command_id: &str,
    expected: &[u8],
    text: &str,
    title: &str,
) -> [u8; COMMAND_DIGEST_BYTES] {
    let mut hash = blake3::Hasher::new();
    hash.update(b"weft.document.edit.command\0");
    hash.update(&1u32.to_be_bytes());
    for field in [
        key.app_id.as_bytes(),
        key.workspace_id.as_bytes(),
        key.document_id.as_bytes(),
        command_id.as_bytes(),
        expected,
        text.as_bytes(),
        title.as_bytes(),
    ] {
        hash.update(&(field.len() as u64).to_be_bytes());
        hash.update(field);
    }
    *hash.finalize().as_bytes()
}

fn version(vv: &VersionVector) -> Result<DocumentVersion> {
    let mut result = Vec::with_capacity(vv.len());
    for (&peer_id, &counter) in vv.iter() {
        if counter < 0 {
            return Err(DocumentError::Crdt);
        }
        if counter > 0 {
            result.push(DocumentPeerVersion {
                peer_id,
                counter: counter as u32,
            });
        }
    }
    result.sort_unstable_by_key(|v| v.peer_id);
    if result.len() > MAX_DOCUMENT_PEERS {
        return Err(DocumentError::Capacity);
    }
    Ok(result)
}
fn encode_version(value: &[DocumentPeerVersion]) -> Result<Vec<u8>> {
    if value.len() > MAX_DOCUMENT_PEERS {
        return Err(DocumentError::InvalidVersion);
    }
    let mut bytes = Vec::with_capacity(value.len() * 12);
    let mut previous = None;
    for item in value {
        if item.counter == 0
            || item.counter > i32::MAX as u32
            || previous.is_some_and(|p| p >= item.peer_id)
        {
            return Err(DocumentError::InvalidVersion);
        }
        bytes.extend_from_slice(&item.peer_id.to_be_bytes());
        bytes.extend_from_slice(&item.counter.to_be_bytes());
        previous = Some(item.peer_id);
    }
    Ok(bytes)
}
fn decode_version(bytes: &[u8]) -> Result<DocumentVersion> {
    if bytes.len() % 12 != 0 || bytes.len() / 12 > MAX_DOCUMENT_PEERS {
        return Err(DocumentError::Schema);
    }
    let mut result = Vec::with_capacity(bytes.len() / 12);
    for item in bytes.chunks_exact(12) {
        let mut peer = [0; 8];
        peer.copy_from_slice(&item[..8]);
        let mut counter = [0; 4];
        counter.copy_from_slice(&item[8..]);
        result.push(DocumentPeerVersion {
            peer_id: u64::from_be_bytes(peer),
            counter: u32::from_be_bytes(counter),
        });
    }
    encode_version(&result).map_err(|_| DocumentError::Schema)?;
    Ok(result)
}

/// Transaction-local validated metadata. Raw bytes remain the only durable authority.
#[derive(Default)]
struct History {
    raw: Vec<Vec<u8>>,
    metadata: Vec<ImportBlobMetadata>,
    ids: BTreeMap<String, usize>,
    bytes: usize,
}
impl History {
    fn push(&mut self, batch_id: String, bytes: Vec<u8>) -> Result<usize> {
        if self.raw.len() >= MAX_DOCUMENT_BATCHES
            || self.bytes + bytes.len() > MAX_DOCUMENT_HISTORY_BYTES
        {
            return Err(DocumentError::Capacity);
        }
        let meta = metadata(&bytes)?;
        let index = self.raw.len();
        self.bytes += bytes.len();
        self.ids.insert(batch_id, index);
        self.metadata.push(meta);
        self.raw.push(bytes);
        Ok(index)
    }
}

async fn load_raw(tx: &DatabaseTransaction, row: &document::Model) -> Result<History> {
    let rows = db!(inbox_query(&key_of(row))
        .order_by_asc(inbox::Column::Sequence)
        .limit(MAX_DOCUMENT_BATCHES as u64 + 1)
        .all(tx))?;
    if rows.len() != row.head as usize {
        return Err(DocumentError::Schema);
    }
    let mut history = History::default();
    for (index, batch) in rows.into_iter().enumerate() {
        if batch.sequence != index as i64 + 1 || batch.raw.len() > MAX_DOCUMENT_BATCH_BYTES {
            return Err(DocumentError::Schema);
        }
        history.push(batch.batch_id, batch.raw)?;
    }
    if history.bytes != row.raw_bytes as usize {
        return Err(DocumentError::Schema);
    }
    Ok(history)
}

fn metadata(bytes: &[u8]) -> Result<loro::ImportBlobMetadata> {
    if bytes.len() > MAX_DOCUMENT_BATCH_BYTES {
        return Err(DocumentError::Capacity);
    }
    let meta =
        LoroDoc::decode_import_blob_meta(bytes, true).map_err(|_| DocumentError::InvalidBatch)?;
    if !matches!(meta.mode, EncodedBlobMode::Updates) {
        return Err(DocumentError::InvalidBatch);
    }
    for (&peer, &end) in meta.partial_end_vv.iter() {
        let start = meta.partial_start_vv.get(&peer).copied().unwrap_or(0);
        if start < 0 || end < start {
            return Err(DocumentError::InvalidBatch);
        }
    }
    Ok(meta)
}
fn check_history(raw: &History) -> Result<()> {
    let mut peers = BTreeSet::new();
    let mut operations = 0u64;
    for meta in &raw.metadata {
        for (&peer, &end) in meta.partial_end_vv.iter() {
            let start = meta.partial_start_vv.get(&peer).copied().unwrap_or(0);
            operations += (end - start) as u64;
            peers.insert(peer);
        }
        if operations > MAX_DOCUMENT_OPERATIONS || peers.len() > MAX_DOCUMENT_PEERS {
            return Err(DocumentError::Capacity);
        }
    }
    Ok(())
}
fn replay(raw: &History) -> Result<LoroDoc> {
    check_history(raw)?;
    let doc = LoroDoc::new();
    // Batched import preserves pending operations while avoiding per-update state checkout.
    // The candidate is never reused after an error; library rollback is not assumed.
    match raw.raw.as_slice() {
        [] => {}
        // This candidate is new and has no prior pending state. A single import
        // avoids the batch guard/checkout overhead measured for one-update histories.
        [bytes] => {
            doc.import(bytes).map_err(|_| DocumentError::InvalidBatch)?;
        }
        _ => {
            let updates: Vec<_> = raw.raw.iter().map(Vec::as_slice).collect();
            doc.import_updates_batch(&updates)
                .map_err(|_| DocumentError::InvalidBatch)?;
        }
    }
    Ok(doc)
}
fn projection(doc: &LoroDoc) -> Result<(String, String)> {
    // Inspect shallow roots to distinguish same-name containers of different types; deep string values could hide a type mismatch.
    let LoroValue::Map(roots) = doc.get_value() else {
        return Err(DocumentError::Schema);
    };
    for (name, value) in roots.iter() {
        let LoroValue::Container(id) = value else {
            return Err(DocumentError::Schema);
        };
        let expected = match name.as_str() {
            "body" => ContainerType::Text,
            "meta" => ContainerType::Map,
            _ => return Err(DocumentError::Schema),
        };
        if id.container_type() != expected {
            return Err(DocumentError::Schema);
        }
    }
    let text = doc.get_text("body").to_string();
    let LoroValue::Map(meta) = doc.get_map("meta").get_value() else {
        return Err(DocumentError::Schema);
    };
    if meta.keys().any(|key| key != "title") {
        return Err(DocumentError::Schema);
    }
    let title = match meta.get("title") {
        None => String::new(),
        Some(LoroValue::String(value)) => value.to_string(),
        _ => return Err(DocumentError::Schema),
    };
    validate_text(&text, &title)?;
    Ok((text, title))
}
fn project(row: &mut document::Model, doc: &LoroDoc, raw: &History) -> Result<()> {
    let (text, title) = projection(doc)?;
    let applied = doc.state_vv();
    let mut pending = 0;
    for meta in &raw.metadata {
        if meta
            .partial_end_vv
            .iter()
            .any(|(peer, end)| applied.get(peer).copied().unwrap_or(0) < *end)
        {
            pending += 1;
        }
    }
    row.text = text;
    row.title = title;
    row.applied_version = encode_version(&version(&applied)?)?;
    row.pending = pending;
    Ok(())
}
fn verify_projection(row: &document::Model, doc: &LoroDoc, raw: &History) -> Result<()> {
    let mut projected = row.clone();
    project(&mut projected, doc, raw)?;
    if projected.text != row.text
        || projected.title != row.title
        || projected.applied_version != row.applied_version
        || projected.pending != row.pending
    {
        return Err(DocumentError::Schema);
    }
    Ok(())
}
async fn append_rows(
    tx: &DatabaseTransaction,
    row: &mut document::Model,
    history: &History,
    first_new: usize,
) -> Result<()> {
    // At most 64 * 6 bind parameters, including SQLite's conservative parameter limit.
    let mut inserts = history
        .ids
        .iter()
        .filter(|(_, index)| **index >= first_new)
        .map(|(batch_id, &index)| (index, batch_id))
        .collect::<Vec<_>>();
    inserts.sort_unstable_by_key(|(index, _)| *index);
    db!(
        inbox::Entity::insert_many(inserts.into_iter().map(|(index, batch_id)| {
            inbox::ActiveModel {
                app_id: Set(row.app_id.clone()),
                workspace_id: Set(row.workspace_id.clone()),
                document_id: Set(row.document_id.clone()),
                batch_id: Set(batch_id.clone()),
                sequence: Set(index as i64 + 1),
                raw: Set(history.raw[index].clone()),
            }
        }))
        .exec_without_returning(tx)
    )?;
    row.head = history.raw.len() as i64;
    row.raw_bytes = history.bytes as i64;
    Ok(())
}
async fn save_document(tx: &DatabaseTransaction, row: &document::Model) -> Result<()> {
    let mut update: document::ActiveModel = row.clone().into();
    update.head = Set(row.head);
    update.text = Set(row.text.clone());
    update.title = Set(row.title.clone());
    update.applied_version = Set(row.applied_version.clone());
    update.pending = Set(row.pending);
    update.raw_bytes = Set(row.raw_bytes);
    update.receipt_count = Set(row.receipt_count);
    update.receipt_bytes = Set(row.receipt_bytes);
    db!(update.update(tx))?;
    // PG notifications share the document projection transaction and become visible to other service processes only after commit.
    // Query/Page do not trigger notifications, avoiding a loop where subscription rereads produce more notifications.
    #[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
    if tx.get_database_backend() == DbBackend::Postgres {
        crate::notify_changed(tx)
            .await
            .map_err(|_| DocumentError::Database)?;
    }
    Ok(())
}
async fn finish<T>(tx: DatabaseTransaction, result: Result<T>) -> Result<T> {
    match result {
        Ok(value) => {
            db!(tx.commit())?;
            Ok(value)
        }
        Err(error) => {
            db!(tx.rollback())?;
            Err(error)
        }
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;

    fn key() -> DocumentKey {
        DocumentKey {
            app_id: "aster".into(),
            workspace_id: "fault-fixture".into(),
            document_id: "document".into(),
        }
    }
    async fn initialize(store: &Store) {
        let tx = store.connection.begin().await.unwrap();
        create_schema(&tx).await.unwrap();
        tx.commit().await.unwrap();
        validate_schema(&store.connection).await.unwrap();
    }
    fn raw() -> Vec<u8> {
        let doc = LoroDoc::new();
        doc.set_peer_id(42).unwrap();
        doc.get_text("body").insert(0, "candidate 文本").unwrap();
        doc.get_map("meta").insert("title", "candidate").unwrap();
        doc.export(ExportMode::all_updates()).unwrap()
    }
    async fn inject_constraint_failure(store: &Store, stage: u8) -> Result<()> {
        let tx = store.connection.begin().await?;
        let outcome: Result<()> = async {
            let mut row = lock_document(&tx, &key()).await?;
            let bytes = raw();
            let mut history = load_raw(&tx, &row).await?;
            let index = history.push("fault-batch".into(), bytes.clone())?;
            let candidate = replay(&history)?;
            project(&mut row, &candidate, &history)?;
            append_rows(&tx, &mut row, &history, index).await?;
            if stage >= 1 {
                save_document(&tx, &row).await?;
            }
            if stage >= 2 {
                receipt::ActiveModel {
                    app_id: Set(row.app_id.clone()),
                    workspace_id: Set(row.workspace_id.clone()),
                    document_id: Set(row.document_id.clone()),
                    command_id: Set("retry-command".into()),
                    command_digest: Set(command_digest(
                        &key(),
                        "retry-command",
                        &[],
                        "candidate 文本",
                        "candidate",
                    )
                    .to_vec()),
                    batch_id: Set("fault-batch".into()),
                    sequence: Set(row.head),
                }
                .insert(&tx)
                .await?;
                row.receipt_count += 1;
                row.receipt_bytes += (COMMAND_DIGEST_BYTES + "retry-command".len()) as i64;
                save_document(&tx, &row).await?;
            }
            // All candidate writes have occurred; now cause a real primary-key conflict to simulate SQL failure.
            inbox::ActiveModel {
                app_id: Set(row.app_id.clone()),
                workspace_id: Set(row.workspace_id.clone()),
                document_id: Set(row.document_id.clone()),
                batch_id: Set("fault-batch".into()),
                sequence: Set(row.head),
                raw: Set(bytes),
            }
            .insert(&tx)
            .await?;
            panic!("duplicate primary key unexpectedly succeeded");
        }
        .await;
        finish(tx, outcome).await
    }

    #[tokio::test]
    async fn sqlite_real_constraint_failure_rolls_back_raw_projection_and_receipt_at_each_boundary()
    {
        for stage in 0..=2 {
            let dir = tempfile::tempdir().unwrap();
            let url = format!("sqlite:{}", dir.path().join("atomic.db").display());
            let store = Store::open(&url).await.unwrap();
            initialize(&store).await;
            let initial = store.doc_snapshot(&key()).await.unwrap();
            assert_eq!(
                inject_constraint_failure(&store, stage).await,
                Err(DocumentError::Database)
            );
            assert_eq!(store.doc_snapshot(&key()).await.unwrap(), initial);
            assert!(
                store
                    .doc_page(&key(), 0, 64)
                    .await
                    .unwrap()
                    .entries
                    .is_empty()
            );
            assert!(
                receipt::Entity::find()
                    .all(&store.connection)
                    .await
                    .unwrap()
                    .is_empty()
            );
            store.close().await.unwrap();
            let store = Store::open(&url).await.unwrap();
            assert_eq!(store.doc_snapshot(&key()).await.unwrap(), initial);
            let retry = store
                .doc_edit(&key(), "retry-command", &[], "candidate 文本", "candidate")
                .await
                .unwrap();
            assert!(!retry.duplicate && retry.durable && retry.applied);
            assert_eq!(retry.sequence, 1);
            // Close and restore immediately at the boundary where SQL commit has returned but the caller has not yet published.
            store.close().await.unwrap();
            let store = Store::open(&url).await.unwrap();
            let restored = store
                .doc_edit(&key(), "retry-command", &[], "candidate 文本", "candidate")
                .await
                .unwrap();
            assert!(restored.duplicate && restored.durable && restored.applied);
            assert_eq!(restored.batch_id, retry.batch_id);
            assert_eq!(restored.snapshot, retry.snapshot);
            store.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn sqlite_rebuild_repairs_projection_without_changing_raw_receipts_or_identity() {
        let store = Store::open("sqlite::memory:").await.unwrap();
        initialize(&store).await;
        let saved = store
            .doc_edit(&key(), "receipt", &[], "持久👩🏽‍🚀", "title")
            .await
            .unwrap();
        let before = store.doc_page(&key(), 0, 64).await.unwrap();
        let mut corrupt: document::ActiveModel = document::Entity::find_by_id(document_pk(&key()))
            .one(&store.connection)
            .await
            .unwrap()
            .unwrap()
            .into();
        corrupt.text = Set("bad projection".into());
        corrupt.title = Set("wrong".into());
        corrupt.applied_version = Set(vec![255]);
        corrupt.pending = Set(-1);
        corrupt.update(&store.connection).await.unwrap();
        assert_eq!(store.doc_snapshot(&key()).await, Err(DocumentError::Schema));
        assert_eq!(store.doc_rebuild(&key()).await.unwrap(), saved.snapshot);
        assert_eq!(store.doc_page(&key(), 0, 64).await.unwrap(), before);
        let duplicate = store
            .doc_edit(&key(), "receipt", &[], "持久👩🏽‍🚀", "title")
            .await
            .unwrap();
        assert!(duplicate.duplicate);
        assert_eq!(duplicate.batch_id, saved.batch_id);
        store.close().await.unwrap();
    }

    #[tokio::test]
    async fn sqlite_first_failed_import_rolls_back_namespace_capacity_and_identity() {
        let store = Store::open("sqlite::memory:").await.unwrap();
        initialize(&store).await;
        assert_eq!(
            store.doc_import(&key(), "bad", &[0; 16]).await,
            Err(DocumentError::InvalidBatch)
        );
        assert!(
            document::Entity::find()
                .all(&store.connection)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            workspace::Entity::find()
                .all(&store.connection)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            inbox::Entity::find()
                .all(&store.connection)
                .await
                .unwrap()
                .is_empty()
        );
        store.doc_import(&key(), "bad", &raw()).await.unwrap();
        assert_eq!(
            workspace::Entity::find()
                .one(&store.connection)
                .await
                .unwrap()
                .unwrap()
                .documents,
            1
        );
        store.close().await.unwrap();
    }

    #[cfg(feature = "postgres")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
    async fn postgres_existing_documents_do_not_lock_metadata_or_other_documents() {
        use std::time::Duration;
        let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
        Store::migrate(&url).await.unwrap();
        let a = Store::open(&url).await.unwrap();
        let b = Store::open(&url).await.unwrap();
        let k = DocumentKey {
            workspace_id: uuid::Uuid::new_v4().to_string(),
            ..key()
        };
        let other = DocumentKey {
            document_id: "other".into(),
            ..k.clone()
        };
        a.doc_snapshot(&k).await.unwrap();
        a.doc_snapshot(&other).await.unwrap();
        let held = a.connection.begin().await.unwrap();
        lock_document(&held, &k).await.unwrap();
        crate::entities::metadata::Entity::find_by_id(1)
            .lock_exclusive()
            .one(&held)
            .await
            .unwrap();
        let written = tokio::time::timeout(
            Duration::from_secs(5),
            b.doc_edit(&other, "independent", &[], "not blocked", ""),
        )
        .await
        .expect("unrelated document must not wait for held document/identity locks")
        .unwrap();
        assert!(written.durable);
        held.rollback().await.unwrap();
        a.close().await.unwrap();
        b.close().await.unwrap();
    }
}
