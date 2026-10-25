//! Same-path remote file replacement. A real new native object replaces each
//! applied alias independently; no in-place `weft-writeback` write enters this branch.
use super::*;
use crate::{EntryKind, incarnation};
use sea_orm::{ActiveModelTrait, IntoActiveModel, Set};

pub(super) fn replaces(source: &Entry, desired: &crate::DesiredEntry) -> bool {
    source.present
        && source.kind == EntryKind::File
        && desired.kind == EntryKind::File
        && source.file != desired.file
}

pub(super) fn staged(state: &State) -> bool {
    state.source.as_ref().is_some_and(|source| {
        source.present
            && source.kind == EntryKind::File
            && state.temporary.kind == EntryKind::File
            && source.file_id == state.temporary.file_id
            && source.native_incarnation != state.temporary.native_incarnation
    })
}

pub(super) async fn mixed(
    tx: &DatabaseTransaction,
    value: &PublicationIntent,
) -> CatalogResult<bool> {
    if let PublicationChange::Put {
        expected: Some(expected),
        desired,
        ..
    } = &value.change
    {
        let source = sql::snapshot(&publication::checked(tx, &value.mount_id, *expected).await?)?;
        return Ok(replaces(&source, desired)
            && (source.parent != desired.parent || source.name != desired.name));
    }
    Ok(false)
}

async fn exact(tx: &DatabaseTransaction, mount: &str, value: &Entry) -> CatalogResult<()> {
    if sql::snapshot(&sql::entry(tx, mount, value.occurrence_id).await?)? != *value {
        return Err(CatalogError::Conflict);
    }
    Ok(())
}

fn create(value: &Entry) -> PublicationCallback {
    PublicationCallback::Create {
        parent: value.parent,
        name: value.name.clone(),
        kind: value.kind,
        link_target: None,
    }
}

pub(super) async fn apply(
    tx: &DatabaseTransaction,
    row: &mut stage::Model,
    state: &mut State,
    value: &PublicationIntent,
    callback: &PublicationCallback,
) -> CatalogResult<Option<Entry>> {
    let PublicationChange::Put { desired, .. } = &value.change else {
        return Err(CatalogError::Schema);
    };
    let source = state.source.as_ref().ok_or(CatalogError::Schema)?.clone();
    let temporary = state.temporary.clone();
    if source.parent != desired.parent
        || source.name != desired.name
        || source.file == desired.file
        || state.destination.as_ref() != Some(&source)
    {
        return Err(CatalogError::Schema);
    }
    match phase(row)? {
        PublicationStagePhase::Reserved => {
            if *callback != create(&temporary) {
                return Err(CatalogError::Conflict);
            }
            graph_current(tx, value).await?;
            exact(tx, &row.mount_id, &source).await?;
            exact(tx, &row.mount_id, &temporary).await?;
            publication::target(
                tx,
                &row.mount_id,
                temporary.parent,
                &temporary.name,
                None,
                None,
            )
            .await?;
            let materialized = callback::namespace(
                tx,
                &row.mount_id,
                temporary.occurrence_id,
                temporary.parent,
                &temporary.name,
                true,
            )
            .await?;
            state.temporary = materialized.clone();
            state.first = Some(callback.clone());
            write_state(tx, row, state, "materialized", true).await?;
            Ok(Some(materialized))
        }
        PublicationStagePhase::Materialized => {
            if state.first.as_ref() == Some(callback) {
                return Ok(Some(temporary));
            }
            exact(tx, &row.mount_id, &temporary).await?;
            if *callback
                == (PublicationCallback::RevertRemove {
                    file_id: temporary.file_id,
                    native_incarnation: temporary.native_incarnation,
                    parent: temporary.parent,
                    name: temporary.name.clone(),
                })
            {
                // Only the newly created object is withdrawn. The source path,
                // canonical bytes and any in-place update are never restored.
                incarnation::discard_temporary(tx, &row.mount_id, &temporary, true).await?;
                let restored =
                    sql::snapshot(&sql::entry(tx, &row.mount_id, source.occurrence_id).await?)?;
                state.terminal = Some(callback.clone());
                state.terminal_entry = Some(restored.clone());
                write_state(tx, row, state, "reverted", true).await?;
                return Ok(Some(restored));
            }
            let terminal = PublicationCallback::Rename {
                file_id: temporary.file_id,
                native_incarnation: temporary.native_incarnation,
                source_parent: temporary.parent,
                source_name: temporary.name.clone(),
                destination_parent: source.parent,
                destination_name: source.name.clone(),
                over_file_id: Some(source.file_id),
                over_native_incarnation: Some(source.native_incarnation),
            };
            if *callback != terminal {
                return Err(CatalogError::Conflict);
            }
            graph_current(tx, value).await?;
            exact(tx, &row.mount_id, &source).await?;
            publication::target(
                tx,
                &row.mount_id,
                source.parent,
                &source.name,
                None,
                Some(source.stamp()),
            )
            .await?;
            incarnation::install(tx, &row.mount_id, &source, &temporary).await?;
            incarnation::retire(tx, &row.mount_id, &source).await?;
            incarnation::discard_temporary(tx, &row.mount_id, &temporary, true).await?;
            let revision = sql::revision(tx).await?;
            let current = incarnation::object(tx, &row.mount_id, &source.canonical_item_id).await?;
            let mut applied = sql::entry(tx, &row.mount_id, source.occurrence_id)
                .await?
                .into_active_model();
            applied.native_incarnation = Set(sql::number(temporary.native_incarnation)?);
            applied.file_hash = Set(Some(current.file_hash));
            applied.file_size = Set(Some(current.file_size));
            applied.media_type = Set(Some(current.media_type));
            applied.content_revision = Set(Some(current.revision));
            applied.revision = Set(sql::number(revision)?);
            let applied = sql::snapshot(&applied.update(tx).await?)?;
            crate::native::namespace_changed(tx, &row.mount_id, &applied, &[source.parent]).await?;
            publication::record_receipt(
                tx,
                &row.mount_id,
                &row.operation_id,
                applied.occurrence_id,
                applied.file_id,
                applied.revision,
            )
            .await?;
            state.terminal = Some(callback.clone());
            state.terminal_entry = Some(applied.clone());
            write_state(tx, row, state, "applied", false).await?;
            Ok(Some(applied))
        }
        PublicationStagePhase::Applied | PublicationStagePhase::Reverted => {
            if state.terminal.as_ref() != Some(callback) {
                return Err(CatalogError::Conflict);
            }
            Ok(state.terminal_entry.clone())
        }
        _ => Err(CatalogError::Schema),
    }
}
