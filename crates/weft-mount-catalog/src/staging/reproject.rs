use super::*;
use crate::{
    EntryKind,
    catalog::{hide, put},
};

pub(super) async fn no_children(
    tx: &DatabaseTransaction,
    mount: &str,
    value: &Entry,
) -> CatalogResult<()> {
    if value.kind == EntryKind::Directory
        && entry::Entity::find()
            .filter(entry::Column::MountId.eq(mount))
            .filter(entry::Column::Parent.eq(sql::number(value.occurrence_id.0)?))
            .filter(entry::Column::LiveName.is_not_null())
            .one(tx)
            .await?
            .is_some()
    {
        return Err(CatalogError::NotEmpty);
    }
    Ok(())
}

fn rename(
    source: &Entry,
    destination: &Entry,
    over: Option<&Entry>,
    reverse: bool,
) -> PublicationCallback {
    if reverse {
        PublicationCallback::RevertRename {
            file_id: source.file_id,
            native_incarnation: source.native_incarnation,
            source_parent: source.parent,
            source_name: source.name.clone(),
            destination_parent: destination.parent,
            destination_name: destination.name.clone(),
            over_file_id: over.map(|e| e.file_id),
            over_native_incarnation: over.map(|e| e.native_incarnation),
        }
    } else {
        PublicationCallback::Rename {
            file_id: source.file_id,
            native_incarnation: source.native_incarnation,
            source_parent: source.parent,
            source_name: source.name.clone(),
            destination_parent: destination.parent,
            destination_name: destination.name.clone(),
            over_file_id: over.map(|e| e.file_id),
            over_native_incarnation: over.map(|e| e.native_incarnation),
        }
    }
}

async fn exact(tx: &DatabaseTransaction, mount: &str, expected: &Entry) -> CatalogResult<()> {
    if sql::snapshot(&sql::entry(tx, mount, expected.occurrence_id).await?)? != *expected {
        return Err(CatalogError::Conflict);
    }
    Ok(())
}

async fn create(
    tx: &DatabaseTransaction,
    row: &mut stage::Model,
    state: &mut State,
    value: &PublicationIntent,
    callback: &PublicationCallback,
) -> CatalogResult<Entry> {
    let temporary = &state.temporary;
    if *callback
        != (PublicationCallback::Create {
            parent: temporary.parent,
            name: temporary.name.clone(),
            kind: temporary.kind,
            link_target: temporary.link_target.clone(),
        })
    {
        return Err(CatalogError::Conflict);
    }
    graph_current(tx, value).await?;
    exact(tx, &row.mount_id, temporary).await?;
    exact(
        tx,
        &row.mount_id,
        state.source.as_ref().ok_or(CatalogError::Schema)?,
    )
    .await?;
    publication::target(
        tx,
        &row.mount_id,
        temporary.parent,
        &temporary.name,
        None,
        None,
    )
    .await?;
    let temporary = callback::namespace(
        tx,
        &row.mount_id,
        temporary.occurrence_id,
        temporary.parent,
        &temporary.name,
        true,
    )
    .await?;
    state.temporary = temporary.clone();
    state.first = Some(callback.clone());
    write_state(tx, row, state, "materialized", true).await?;
    Ok(temporary)
}

async fn park(
    tx: &DatabaseTransaction,
    row: &mut stage::Model,
    state: &mut State,
    value: &PublicationIntent,
    callback: &PublicationCallback,
) -> CatalogResult<Entry> {
    let source = state.source.as_ref().ok_or(CatalogError::Schema)?;
    let old = state.old_temporary.as_ref().ok_or(CatalogError::Schema)?;
    if !source.present || state.reversal.is_some() || *callback != rename(source, old, None, false)
    {
        return Err(CatalogError::Conflict);
    }
    graph_current(tx, value).await?;
    exact(tx, &row.mount_id, source).await?;
    exact(tx, &row.mount_id, &state.temporary).await?;
    publication::target(tx, &row.mount_id, old.parent, &old.name, None, None).await?;
    let old = callback::namespace(
        tx,
        &row.mount_id,
        old.occurrence_id,
        old.parent,
        &old.name,
        true,
    )
    .await?;
    state.old_temporary = Some(old.clone());
    state.parked = Some(callback.clone());
    write_state(tx, row, state, "parked", true).await?;
    Ok(old)
}

async fn complete(
    tx: &DatabaseTransaction,
    row: &mut stage::Model,
    state: &mut State,
    callback: &PublicationCallback,
) -> CatalogResult<Entry> {
    let installed = state.installed.clone().ok_or(CatalogError::Schema)?;
    // A successful receipt identifies the new incarnation, not the retired slot.
    publication::record_receipt(
        tx,
        &row.mount_id,
        &row.operation_id,
        installed.occurrence_id,
        installed.file_id,
        installed.revision,
    )
    .await?;
    state.terminal = Some(callback.clone());
    state.terminal_entry = Some(installed.clone());
    write_state(tx, row, state, "applied", false).await?;
    Ok(installed)
}

async fn install(
    tx: &DatabaseTransaction,
    row: &mut stage::Model,
    state: &mut State,
    value: &PublicationIntent,
    callback: &PublicationCallback,
) -> CatalogResult<Entry> {
    let (desired, replace) = match &value.change {
        PublicationChange::Put {
            desired, replace, ..
        }
        | PublicationChange::Reproject {
            desired, replace, ..
        } => (desired, replace),
        PublicationChange::Remove { .. } => return Err(CatalogError::Schema),
    };
    if state.reversal.is_some() {
        return Err(CatalogError::Conflict);
    }
    let source = state.source.as_ref().ok_or(CatalogError::Schema)?;
    let mut final_entry = state.temporary.clone();
    final_entry.parent = desired.parent;
    final_entry.name = desired.name.clone();
    let over = state.destination.as_ref();
    let same_native = state.temporary.kind == EntryKind::File
        && over.is_some_and(|entry| {
            entry.kind == EntryKind::File
                && entry.file_id == state.temporary.file_id
                && entry.native_incarnation == state.temporary.native_incarnation
        });
    let expected_callback = if same_native {
        // rename between hard links would not consume the temporary name.
        PublicationCallback::Remove {
            file_id: state.temporary.file_id,
            native_incarnation: state.temporary.native_incarnation,
            parent: state.temporary.parent,
            name: state.temporary.name.clone(),
        }
    } else {
        rename(&state.temporary, &final_entry, over, false)
    };
    if *callback != expected_callback {
        return Err(CatalogError::Conflict);
    }
    graph_current(tx, value).await?;
    exact(tx, &row.mount_id, &state.temporary).await?;
    if source.present {
        exact(
            tx,
            &row.mount_id,
            state.old_temporary.as_ref().ok_or(CatalogError::Schema)?,
        )
        .await?;
    } else {
        exact(tx, &row.mount_id, source).await?;
        no_children(tx, &row.mount_id, source).await?;
    }
    let target = publication::target(
        tx,
        &row.mount_id,
        desired.parent,
        &desired.name,
        Some(source.occurrence_id),
        *replace,
    )
    .await?;
    if let Some(target) = target {
        let target = sql::snapshot(&target)?;
        if (target.kind == EntryKind::Directory) != (desired.kind == EntryKind::Directory) {
            return Err(CatalogError::Conflict);
        }
        callback::removable(tx, &row.mount_id, &target).await?;
        hide(tx, &row.mount_id, target.occurrence_id).await?;
    }
    if content::staged(state) {
        crate::incarnation::install(tx, &row.mount_id, source, &state.temporary).await?;
    }
    // Only this actual install callback switches the logical path binding.
    // Old edge identity, type, FileId and child parent IDs remain unchanged.
    entry::Entity::update_many()
        .col_expr(
            entry::Column::BoundEntryId,
            Expr::val(Option::<String>::None),
        )
        .filter(entry::Column::MountId.eq(&row.mount_id))
        .filter(entry::Column::OccurrenceId.eq(sql::number(source.occurrence_id.0)?))
        .exec(tx)
        .await?;
    let installed = put(
        tx,
        &row.mount_id,
        Some(state.temporary.occurrence_id),
        desired,
        true,
    )
    .await?;
    let needs_retirement = source.present;
    state.installed = Some(installed.clone());
    state.installation = Some(callback.clone());
    if needs_retirement {
        write_state(tx, row, state, "installed", true).await?;
        Ok(installed)
    } else {
        complete(tx, row, state, callback).await
    }
}

async fn unpark(
    tx: &DatabaseTransaction,
    row: &mut stage::Model,
    state: &mut State,
    callback: &PublicationCallback,
) -> CatalogResult<Entry> {
    let old = state.old_temporary.as_ref().ok_or(CatalogError::Schema)?;
    let source = state.source.as_ref().ok_or(CatalogError::Schema)?;
    if *callback != rename(old, source, None, true) {
        return Err(CatalogError::Conflict);
    }
    exact(tx, &row.mount_id, old).await?;
    publication::target(
        tx,
        &row.mount_id,
        source.parent,
        &source.name,
        Some(source.occurrence_id),
        None,
    )
    .await?;
    let restored = callback::namespace(
        tx,
        &row.mount_id,
        source.occurrence_id,
        source.parent,
        &source.name,
        true,
    )
    .await?;
    state.restored = Some(restored.clone());
    state.reversal = Some(callback.clone());
    // Materialized with a recorded reversal is cleanup-only across restart.
    write_state(tx, row, state, "materialized", true).await?;
    Ok(restored)
}

async fn discard_new(
    tx: &DatabaseTransaction,
    row: &mut stage::Model,
    state: &mut State,
    callback: &PublicationCallback,
) -> CatalogResult<Option<Entry>> {
    let temporary = &state.temporary;
    if *callback
        != (PublicationCallback::RevertRemove {
            file_id: temporary.file_id,
            native_incarnation: temporary.native_incarnation,
            parent: temporary.parent,
            name: temporary.name.clone(),
        })
    {
        return Err(CatalogError::Conflict);
    }
    exact(tx, &row.mount_id, temporary).await?;
    no_children(tx, &row.mount_id, temporary).await?;
    if content::staged(state) {
        crate::incarnation::discard_temporary(tx, &row.mount_id, temporary, true).await?;
    } else {
        hide(tx, &row.mount_id, temporary.occurrence_id).await?;
    }
    let source = state.source.as_ref().ok_or(CatalogError::Schema)?;
    let restored = sql::snapshot(&sql::entry(tx, &row.mount_id, source.occurrence_id).await?)?;
    if restored != *state.restored.as_ref().unwrap_or(source) {
        return Err(CatalogError::Conflict);
    }
    state.terminal = Some(callback.clone());
    state.terminal_entry = Some(restored.clone());
    write_state(tx, row, state, "reverted", true).await?;
    Ok(Some(restored))
}

async fn retire(
    tx: &DatabaseTransaction,
    row: &mut stage::Model,
    state: &mut State,
    value: &PublicationIntent,
    callback: &PublicationCallback,
) -> CatalogResult<Entry> {
    scope_current(tx, value).await?;
    let old = state.old_temporary.as_ref().ok_or(CatalogError::Schema)?;
    if *callback
        != (PublicationCallback::Remove {
            file_id: old.file_id,
            native_incarnation: old.native_incarnation,
            parent: old.parent,
            name: old.name.clone(),
        })
    {
        return Err(CatalogError::Conflict);
    }
    exact(tx, &row.mount_id, old).await?;
    // Installed proves retirement of this old projection even while its `weft-storage`
    // child edges remain alive. Only actual postorder callbacks remove children.
    no_children(tx, &row.mount_id, old).await?;
    hide(tx, &row.mount_id, old.occurrence_id).await?;
    complete(tx, row, state, callback).await
}

pub(super) async fn apply(
    tx: &DatabaseTransaction,
    row: &mut stage::Model,
    state: &mut State,
    value: &PublicationIntent,
    callback: &PublicationCallback,
) -> CatalogResult<Option<Entry>> {
    match phase(row)? {
        PublicationStagePhase::Abandoned => Err(CatalogError::Schema),
        PublicationStagePhase::Reserved => create(tx, row, state, value, callback).await.map(Some),
        PublicationStagePhase::Materialized => {
            if state.reversal.as_ref() == Some(callback) {
                return Ok(state.restored.clone());
            }
            if state.reversal.is_none() && state.first.as_ref() == Some(callback) {
                return Ok(Some(state.temporary.clone()));
            }
            if matches!(callback, PublicationCallback::RevertRemove { .. }) {
                return discard_new(tx, row, state, callback).await;
            }
            if state.source.as_ref().is_some_and(|entry| entry.present) {
                park(tx, row, state, value, callback).await.map(Some)
            } else {
                install(tx, row, state, value, callback).await.map(Some)
            }
        }
        PublicationStagePhase::Parked => {
            if state.parked.as_ref() == Some(callback) {
                return Ok(state.old_temporary.clone());
            }
            if matches!(callback, PublicationCallback::RevertRename { .. }) {
                unpark(tx, row, state, callback).await.map(Some)
            } else {
                install(tx, row, state, value, callback).await.map(Some)
            }
        }
        PublicationStagePhase::Installed => {
            if state.installation.as_ref() == Some(callback) {
                return Ok(state.installed.clone());
            }
            retire(tx, row, state, value, callback).await.map(Some)
        }
        PublicationStagePhase::Applied | PublicationStagePhase::Reverted => {
            if state.terminal.as_ref() != Some(callback) {
                return Err(CatalogError::Conflict);
            }
            Ok(state.terminal_entry.clone())
        }
    }
}
