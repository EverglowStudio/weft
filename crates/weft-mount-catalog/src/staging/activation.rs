//! A refresh parks the public directory at an absent private name. The same
//! callback installs the reserved activation; its immutable input does not move.
use super::*;
use crate::{
    EntryKind,
    catalog::{hide, put},
    generation,
};

pub(super) fn is_refresh(value: &PublicationIntent) -> bool {
    matches!(&value.change, PublicationChange::Put {
        expected: None, desired, replace: Some(_),
    } if desired.kind == EntryKind::GenerationLink)
}

fn same_directory(before: &Entry, after: &Entry) -> bool {
    before.occurrence_id == after.occurrence_id
        && before.file_id == after.file_id
        && before.native_incarnation == after.native_incarnation
        && before.canonical_item_id == after.canonical_item_id
}

fn remove(entry: &Entry) -> PublicationCallback {
    PublicationCallback::Remove {
        file_id: entry.file_id,
        native_incarnation: entry.native_incarnation,
        parent: entry.parent,
        name: entry.name.clone(),
    }
}

// Called only for a Reserved refresh. The cleanup's exact duplicate returns
// its own tombstone, even though the new reserved row has the same private name.
pub(super) fn cleaned_temp(state: &State, callback: &PublicationCallback) -> Option<Entry> {
    let retired = &state.retired_generation_temp.as_ref()?.entry;
    (*callback == remove(retired)).then(|| retired.clone())
}

// Earlier refreshes created a real native temp, possibly followed by an
// uncompleted rename ticket. Only its actual rmdir can release the private
// name. Allocate the new activation in this transaction, never reuse the
// removed item's occurrence, FileId or incarnation.
pub(super) async fn discard_created_temp(
    tx: &DatabaseTransaction,
    row: &mut stage::Model,
    state: &mut State,
    value: &PublicationIntent,
    callback: &PublicationCallback,
) -> CatalogResult<Entry> {
    let PublicationChange::Put {
        desired,
        replace: Some(stamp),
        ..
    } = &value.change
    else {
        return Err(CatalogError::Conflict);
    };
    let temp = &state.temporary;
    let mount = &row.mount_id;
    let old = state.destination.as_ref().ok_or(CatalogError::Conflict)?;
    let Some(PublicationCallback::Create {
        parent,
        name,
        kind,
        link_target,
    }) = &state.first
    else {
        return Err(CatalogError::Conflict);
    };
    let created = match kind {
        EntryKind::Directory => link_target.is_none(),
        EntryKind::GenerationLink => link_target == &desired.link_target,
        _ => false,
    };
    if !temp.present
        || *callback != remove(temp)
        || *parent != temp.parent
        || *name != temp.name
        || !created
        || state.retired_generation_temp.is_some()
        || state.source.is_some()
        || state.old_temporary.is_some()
        || old.stamp() != *stamp
        || temp.file_id == old.file_id
        || temp.parent != desired.parent
        || temp.canonical_item_id != desired.canonical_item_id
        || temp.entry_id.as_ref() != Some(&desired.entry_id)
    {
        return Err(CatalogError::Conflict);
    }
    generation::validate_intent(tx, value).await?;
    let issued = match generation::load_for_callback(tx, mount, &row.operation_id).await {
        Ok(step) => Some(step),
        Err(CatalogError::Conflict) => None, // Prepared: mkdir was the last issued syscall.
        Err(error) => return Err(error),
    };
    let target =
        publication::target(tx, mount, desired.parent, &desired.name, None, Some(*stamp)).await?;
    exact(
        target.as_ref().ok_or(CatalogError::Conflict)?,
        old,
        Some(&desired.entry_id),
    )?;
    exact(
        &sql::entry(tx, mount, temp.occurrence_id).await?,
        temp,
        None,
    )?;
    reproject::no_children(tx, mount, temp).await?;
    hide(tx, mount, temp.occurrence_id).await?;
    let retired = sql::snapshot(&sql::entry(tx, mount, temp.occurrence_id).await?)?;
    let mut private = desired.clone();
    private.name.clone_from(&temp.name);
    state.temporary = reserve(tx, mount, &private).await?;
    state.retired_generation_temp = Some(RetiredGenerationTemp {
        entry: retired.clone(),
        issued,
    });
    row.occurrence_id = sql::number(state.temporary.occurrence_id.0)?;
    stage::Entity::update_many()
        .col_expr(stage::Column::OccurrenceId, Expr::val(row.occurrence_id))
        .filter(stage::Column::MountId.eq(mount))
        .filter(stage::Column::OperationId.eq(&row.operation_id))
        .exec(tx)
        .await?;
    write_state(tx, row, state, "reserved", true).await?;
    Ok(retired)
}

fn exact(row: &entry::Model, expected: &Entry, binding: Option<&str>) -> CatalogResult<()> {
    if row.kind != generation::DIRECTORY
        || row.reserved == expected.present
        || row.bound_entry_id.as_deref() != binding
        || row.live_name.as_deref() != expected.present.then_some(expected.name.as_str())
        || sql::snapshot(row)? != *expected
    {
        return Err(CatalogError::Conflict);
    }
    Ok(())
}

pub(super) async fn install(
    tx: &DatabaseTransaction,
    row: &mut stage::Model,
    state: &mut State,
    value: &PublicationIntent,
    callback: &PublicationCallback,
) -> CatalogResult<Entry> {
    let PublicationChange::Put {
        expected: None,
        desired,
        replace,
    } = &value.change
    else {
        return Err(CatalogError::Conflict);
    };
    let mount = &row.mount_id;
    let temporary = &state.temporary;
    let old = state.destination.as_ref();
    if desired.kind != EntryKind::GenerationLink
        || state.source.is_some()
        || state.old_temporary.is_some()
        || old.map(Entry::stamp) != *replace
        || temporary.parent != desired.parent
        || temporary.entry_id.as_ref() != Some(&desired.entry_id)
        || temporary.canonical_item_id != desired.canonical_item_id
    {
        return Err(CatalogError::Conflict);
    }
    let (source, parent, name) = match (old, temporary.present) {
        (Some(old), false) => (old, temporary.parent, &temporary.name),
        (None, true) => (temporary, desired.parent, &desired.name),
        _ => return Err(CatalogError::Conflict),
    };
    let rename = PublicationCallback::Rename {
        file_id: source.file_id,
        native_incarnation: source.native_incarnation,
        source_parent: source.parent,
        source_name: source.name.clone(),
        destination_parent: parent,
        destination_name: name.clone(),
        over_file_id: None,
        over_native_incarnation: None,
    };
    if *callback != rename {
        return Err(CatalogError::Conflict);
    }
    let issued = generation::load_for_callback(tx, mount, &row.operation_id).await?;
    if issued.callback != rename
        || state
            .retired_generation_temp
            .as_ref()
            .and_then(|temp| temp.issued.as_ref())
            == Some(&issued)
    {
        return Err(CatalogError::Conflict);
    }
    generation::validate_intent(tx, value).await?;
    graph_current(tx, value).await?;
    exact(
        &sql::entry(tx, mount, temporary.occurrence_id).await?,
        temporary,
        None,
    )?;
    reproject::no_children(tx, mount, temporary).await?;
    let target =
        publication::target(tx, mount, desired.parent, &desired.name, None, *replace).await?;
    if let Some(old) = old {
        exact(
            target.as_ref().ok_or(CatalogError::Conflict)?,
            old,
            Some(&desired.entry_id),
        )?;
        if old.file_id == temporary.file_id || old.occurrence_id == temporary.occurrence_id {
            return Err(CatalogError::Conflict);
        }
        publication::target(tx, mount, temporary.parent, &temporary.name, None, None).await?;
        // The actual rename moved old/public here. Release its boundary
        // binding and name before installing the distinct new/public.
        entry::Entity::update_many()
            .col_expr(
                entry::Column::BoundEntryId,
                Expr::val(Option::<String>::None),
            )
            .col_expr(entry::Column::Name, Expr::val(temporary.name.as_str()))
            .col_expr(entry::Column::LiveName, Expr::val(temporary.name.as_str()))
            .col_expr(
                entry::Column::Revision,
                Expr::val(sql::number(sql::revision(tx).await?)?),
            )
            .filter(entry::Column::MountId.eq(mount))
            .filter(entry::Column::OccurrenceId.eq(sql::number(old.occurrence_id.0)?))
            .exec(tx)
            .await?;
        state.parked_activation = Some(sql::snapshot(
            &sql::entry(tx, mount, old.occurrence_id).await?,
        )?);
        generation::detach_frozen_members(tx, mount, old.occurrence_id).await?;
        reproject::no_children(tx, mount, old).await?;
    }
    let installed = put(tx, mount, Some(temporary.occurrence_id), desired, true).await?;
    if !same_directory(temporary, &installed) {
        return Err(CatalogError::Conflict);
    }
    let receipt = publication::record_receipt(
        tx,
        mount,
        &row.operation_id,
        installed.occurrence_id,
        installed.file_id,
        installed.revision,
    )
    .await?;
    generation::installed(tx, mount, &row.operation_id, &receipt).await?;
    state.installed = Some(installed.clone());
    state.installation = Some(callback.clone());
    if old.is_some() {
        write_state(tx, row, state, "installed", true).await?;
    } else {
        state.terminal = Some(callback.clone());
        state.terminal_entry = Some(installed.clone());
        write_state(tx, row, state, "applied", false).await?;
    }
    Ok(installed)
}

pub(super) async fn retire(
    tx: &DatabaseTransaction,
    row: &mut stage::Model,
    state: &mut State,
    callback: &PublicationCallback,
) -> CatalogResult<Entry> {
    let installed = state.installed.as_ref().ok_or(CatalogError::Schema)?;
    let parked = state
        .parked_activation
        .as_ref()
        .ok_or(CatalogError::Schema)?;
    let old = state.destination.as_ref().ok_or(CatalogError::Schema)?;
    if !same_directory(old, parked)
        || parked.parent != state.temporary.parent
        || parked.name != state.temporary.name
        || !same_directory(&state.temporary, installed)
        || installed.parent != old.parent
        || installed.name != old.name
    {
        return Err(CatalogError::Schema);
    }
    exact(
        &sql::entry(tx, &row.mount_id, installed.occurrence_id).await?,
        installed,
        installed.entry_id.as_deref(),
    )?;
    exact(
        &sql::entry(tx, &row.mount_id, parked.occurrence_id).await?,
        parked,
        None,
    )?;
    if state.installation.as_ref() == Some(callback)
        && matches!(
            callback,
            PublicationCallback::Rename {
                over_file_id: None,
                over_native_incarnation: None,
                ..
            }
        )
    {
        return Ok(installed.clone());
    }
    if *callback != remove(parked) {
        return Err(CatalogError::Conflict);
    }
    reproject::no_children(tx, &row.mount_id, parked).await?;
    hide(tx, &row.mount_id, parked.occurrence_id).await?;
    crate::derived::read::project_public_anchor(tx, &row.mount_id, parked.occurrence_id).await?;
    // The install receipt is already durable. Cleanup must not revise it or
    // replace its subject with the removed physical directory.
    let installed = installed.clone();
    state.terminal = Some(callback.clone());
    state.terminal_entry = Some(installed.clone());
    write_state(tx, row, state, "applied", false).await?;
    Ok(installed)
}
