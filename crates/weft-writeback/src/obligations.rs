//! Indexed `weft-writeback` obligations in the caller's final SQLite transaction.
//! The caller owns CAS/DB coverage and lifecycle fencing. A negative result is
//! only this FORMAT2 journal's contribution, never permission to release a file.

use crate::{
    Error, Phase, Result, Snapshot,
    entities::{root, session},
    journal::unpack,
    types::{uuid, validate_file},
};
use sea_orm::{ColumnTrait, DatabaseTransaction, EntityTrait, QueryFilter, QueryOrder};
use weft_core::files::Manifest;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ObligationRole {
    RecoverySource,
    PendingPublication,
}

#[derive(Clone, Debug)]
pub struct SessionObligations {
    pub root_id: String,
    pub snapshot: Snapshot,
    pub recovery_source: Option<Manifest>,
    pub pending_file: Option<Manifest>,
}

#[derive(Clone, Debug)]
pub struct FileObligation {
    pub role: ObligationRole,
    pub session: SessionObligations,
}

/// Read one exact session using the supplied transaction, including both roles.
/// No connection, transaction, filesystem operation or recovery is started here.
pub async fn session_obligations(
    tx: &DatabaseTransaction,
    root_id: &str,
    session_id: &str,
) -> Result<Option<SessionObligations>> {
    uuid(root_id)?;
    uuid(session_id)?;
    crate::validate_schema(tx).await?;
    match session::Entity::find_by_id((root_id.to_owned(), session_id.to_owned()))
        .one(tx)
        .await?
    {
        Some(row) => read_session(tx, row).await.map(Some),
        None => Ok(None),
    }
}

/// Find a blocking role across every root and Item space in this database.
/// Each role uses its hash index and loads at most one bounded snapshot. None
/// means both indexes have no hit, under the strict format/writer precondition;
/// it does not audit opaque history or prove coverage of other databases/writers.
pub async fn file_obligation(
    tx: &DatabaseTransaction,
    file: &Manifest,
) -> Result<Option<FileObligation>> {
    file.validate()?;
    crate::validate_schema(tx).await?;
    for (role, column) in [
        (
            ObligationRole::RecoverySource,
            session::Column::RecoverySourceHash,
        ),
        (
            ObligationRole::PendingPublication,
            session::Column::PendingFileHash,
        ),
    ] {
        if let Some(row) = session::Entity::find()
            .filter(column.eq(&file.hash))
            .order_by_asc(session::Column::RootId)
            .order_by_asc(session::Column::SessionId)
            .one(tx)
            .await?
        {
            let session = read_session(tx, row).await?;
            let projected = match role {
                ObligationRole::RecoverySource => &session.recovery_source,
                ObligationRole::PendingPublication => &session.pending_file,
            }
            .as_ref()
            .ok_or(Error::Schema)?;
            // Query by hash, not hash+size: a conflicting size must reject.
            if projected.hash != file.hash || projected.size != file.size {
                return Err(Error::Schema);
            }
            return Ok(Some(FileObligation { role, session }));
        }
    }
    Ok(None)
}

async fn read_session(tx: &DatabaseTransaction, row: session::Model) -> Result<SessionObligations> {
    let snapshot = unpack(&row)?;
    // An orphan session is not an obligation from an admitted FORMAT2 root.
    root::Entity::find_by_id(row.root_id.clone())
        .one(tx)
        .await?
        .ok_or(Error::Schema)?;
    let projection = project(
        &snapshot,
        row.active_operation.as_deref(),
        row.close_operation.as_deref(),
    )?;
    Ok(SessionObligations {
        root_id: row.root_id,
        snapshot,
        recovery_source: projection.recovery_source,
        pending_file: projection.pending_file,
    })
}

pub(crate) struct Projection {
    pub recovery_source: Option<Manifest>,
    pub pending_file: Option<Manifest>,
}

/// Derive sparse roles only after validating the complete phase/close/ACK shape.
/// Historical initial/expected files and redo hashes are not durable CAS pins.
pub(crate) fn project(
    snapshot: &Snapshot,
    active_operation: Option<&str>,
    close_operation: Option<&str>,
) -> Result<Projection> {
    snapshot.request.validate().map_err(|_| Error::Schema)?;
    if snapshot.size > i64::MAX as u64
        || snapshot.durable_revision > i64::MAX as u64
        || snapshot.retained_payload_bytes > i64::MAX as u64
        || snapshot.operations > i32::MAX as u32
    {
        return Err(Error::Schema);
    }
    for op in [active_operation, close_operation].into_iter().flatten() {
        uuid(op).map_err(|_| Error::Schema)?;
    }
    if active_operation.is_some() != (snapshot.phase == Phase::Applying)
        || close_operation.is_some()
            != matches!(
                snapshot.phase,
                Phase::Sealing | Phase::PendingPublish | Phase::Published | Phase::Retiring
            )
    {
        return Err(Error::Schema);
    }
    if snapshot.phase == Phase::Initializing {
        if snapshot.durable_revision != 0
            || snapshot.operations != 0
            || snapshot.retained_payload_bytes != 0
            || snapshot.size != snapshot.request.initial_file.size
        {
            return Err(Error::Schema);
        }
    } else if snapshot.durable_revision == 0
        || snapshot.durable_revision > u64::from(snapshot.operations) + 1
        || (snapshot.phase == Phase::Applying
            && snapshot.durable_revision > u64::from(snapshot.operations))
    {
        return Err(Error::Schema);
    }

    let published = matches!(snapshot.phase, Phase::Published | Phase::Retiring);
    let needs_pending = snapshot.phase == Phase::PendingPublish || published;
    if needs_pending != snapshot.pending.is_some() {
        return Err(Error::Schema);
    }
    if let Some(pending) = &snapshot.pending {
        validate_file(&pending.new_file).map_err(|_| Error::Schema)?;
        if Some(pending.operation_id.as_str()) != close_operation
            || pending.expected_file != snapshot.request.initial_file
            || pending.durable_revision != snapshot.durable_revision
            || pending.new_file.size != snapshot.size
            || pending.new_file.media_type != snapshot.request.initial_file.media_type
            || (published
                && !pending
                    .catalog_revision
                    .is_some_and(|revision| revision > 0 && revision <= i64::MAX as u64))
            || (!published && (pending.catalog_revision.is_some() || pending.remote_acknowledged))
            || (snapshot.phase == Phase::Retiring && !pending.remote_acknowledged)
        {
            return Err(Error::Schema);
        }
    }
    let recovery_source = (snapshot.phase == Phase::Initializing).then(|| Manifest {
        hash: snapshot.request.initial_file.hash.clone(),
        size: snapshot.request.initial_file.size,
    });
    let pending_file = snapshot
        .pending
        .as_ref()
        .filter(|pending| {
            snapshot.phase == Phase::PendingPublish
                || (snapshot.phase == Phase::Published && !pending.remote_acknowledged)
        })
        .map(|pending| Manifest {
            hash: pending.new_file.hash.clone(),
            size: pending.new_file.size,
        });
    Ok(Projection {
        recovery_source,
        pending_file,
    })
}
