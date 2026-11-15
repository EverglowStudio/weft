use super::*;
use crate::{
    EntryKind,
    catalog::{hide, put},
};

fn rename_callback(state: &State, destination: &Entry, revert: bool) -> PublicationCallback {
    let temporary = &state.temporary;
    let over = if revert {
        None
    } else {
        state.destination.as_ref()
    };
    let over_file_id = over.map(|e| e.file_id);
    let over_native_incarnation = over.map(|e| e.native_incarnation);
    if revert {
        PublicationCallback::RevertRename {
            file_id: temporary.file_id,
            native_incarnation: temporary.native_incarnation,
            source_parent: temporary.parent,
            source_name: temporary.name.clone(),
            destination_parent: destination.parent,
            destination_name: destination.name.clone(),
            over_file_id,
            over_native_incarnation,
        }
    } else {
        PublicationCallback::Rename {
            file_id: temporary.file_id,
            native_incarnation: temporary.native_incarnation,
            source_parent: temporary.parent,
            source_name: temporary.name.clone(),
            destination_parent: destination.parent,
            destination_name: destination.name.clone(),
            over_file_id,
            over_native_incarnation,
        }
    }
}

fn first_callback(state: &State) -> PublicationCallback {
    let temporary = &state.temporary;
    match state.source.as_ref().filter(|source| source.present) {
        Some(source) => PublicationCallback::Rename {
            file_id: source.file_id,
            native_incarnation: source.native_incarnation,
            source_parent: source.parent,
            source_name: source.name.clone(),
            destination_parent: temporary.parent,
            destination_name: temporary.name.clone(),
            over_file_id: None,
            over_native_incarnation: None,
        },
        None => PublicationCallback::Create {
            parent: temporary.parent,
            name: temporary.name.clone(),
            kind: temporary.kind,
            link_target: temporary.link_target.clone(),
        },
    }
}

pub(super) async fn namespace(
    tx: &DatabaseTransaction,
    mount: &str,
    id: OccurrenceId,
    parent: OccurrenceId,
    name: &str,
    present: bool,
) -> CatalogResult<Entry> {
    let revision = sql::revision(tx).await?;
    entry::Entity::update_many()
        .col_expr(entry::Column::Parent, Expr::val(sql::number(parent.0)?))
        .col_expr(entry::Column::Name, Expr::val(name))
        .col_expr(
            entry::Column::LiveName,
            Expr::val(present.then(|| name.to_owned())),
        )
        .col_expr(entry::Column::Reserved, Expr::val(false))
        .col_expr(entry::Column::Revision, Expr::val(sql::number(revision)?))
        .filter(entry::Column::MountId.eq(mount))
        .filter(entry::Column::OccurrenceId.eq(sql::number(id.0)?))
        .exec(tx)
        .await?;
    sql::snapshot(&sql::entry(tx, mount, id).await?)
}

async fn materialize(
    tx: &DatabaseTransaction,
    row: &mut stage::Model,
    state: &mut State,
    value: &PublicationIntent,
    callback: &PublicationCallback,
) -> CatalogResult<Entry> {
    if *callback != first_callback(state) {
        return Err(CatalogError::Conflict);
    }
    let classify = obsolete::eligible(state, value);
    let graph_changed = if classify {
        obsolete::graph(tx, value).await?
    } else {
        graph_current(tx, value).await?;
        None
    };
    let current =
        sql::snapshot(&sql::entry(tx, &row.mount_id, state.temporary.occurrence_id).await?)?;
    let expected = state.source.as_ref().unwrap_or(&state.temporary);
    let entry_changed = if classify {
        obsolete::entry(tx, &row.mount_id, expected, &current).await?
    } else {
        if current != *expected {
            return Err(CatalogError::Conflict);
        }
        None
    };
    graph::ancestors(tx, &row.mount_id, state.temporary.parent).await?;
    if sql::named(
        tx,
        &row.mount_id,
        state.temporary.parent,
        &state.temporary.name,
    )
    .await?
    .is_some()
    {
        return Err(CatalogError::Conflict);
    }
    if let PublicationChange::Put {
        desired, replace, ..
    } = &value.change
    {
        graph::ancestors(tx, &row.mount_id, desired.parent).await?;
        publication::target(
            tx,
            &row.mount_id,
            desired.parent,
            &desired.name,
            Some(state.temporary.occurrence_id),
            *replace,
        )
        .await?;
    }
    // All non-content checks precede this rejection and the first SQL write.
    // Same-incarnation publication takes precedence if both content facts moved.
    obsolete::reject(entry_changed.or(graph_changed))?;
    let temporary = namespace(
        tx,
        &row.mount_id,
        state.temporary.occurrence_id,
        state.temporary.parent,
        &state.temporary.name,
        true,
    )
    .await?;
    state.temporary = temporary.clone();
    state.first = Some(callback.clone());
    write_state(tx, row, state, "materialized", true).await?;
    Ok(temporary)
}

async fn temporary_current(
    tx: &DatabaseTransaction,
    mount: &str,
    state: &State,
    forward: bool,
) -> CatalogResult<Entry> {
    let temporary = &state.temporary;
    let current = sql::snapshot(&sql::entry(tx, mount, temporary.occurrence_id).await?)?;
    if !current.present
        || current.parent != temporary.parent
        || current.name != temporary.name
        || current.file_id != temporary.file_id
        || current.native_incarnation != temporary.native_incarnation
        || current.kind != temporary.kind
        || current.canonical_item_id != temporary.canonical_item_id
        || (forward && current != *temporary)
    {
        return Err(CatalogError::Conflict);
    }
    Ok(current)
}

pub(super) async fn removable(
    tx: &DatabaseTransaction,
    mount: &str,
    value: &Entry,
) -> CatalogResult<()> {
    if value.kind == EntryKind::Directory {
        if entry::Entity::find()
            .filter(entry::Column::MountId.eq(mount))
            .filter(entry::Column::Parent.eq(sql::number(value.occurrence_id.0)?))
            .filter(entry::Column::LiveName.is_not_null())
            .one(tx)
            .await?
            .is_some()
        {
            return Err(CatalogError::NotEmpty);
        }
        let mount_row = sql::mount(tx, mount).await?;
        // A hidden or deleted canonical no longer exposes graph children, but
        // an ordinary live folder cannot be rmdir'ed over lazy unseen edges.
        let row = sql::entry(tx, mount, value.occurrence_id).await?;
        if !removal_allowed(tx, &mount_row, &row).await?
            && !graph::empty(tx, &mount_row, &value.canonical_item_id).await?
        {
            return Err(CatalogError::NotEmpty);
        }
    }
    Ok(())
}

fn forward_callback(
    state: &State,
    value: &PublicationIntent,
) -> CatalogResult<PublicationCallback> {
    let temporary = &state.temporary;
    match &value.change {
        PublicationChange::Put { desired, .. } => {
            if same_inode(state, desired) {
                // rename(temp, final) between aliases is a POSIX no-op. Only
                // the actual unlink of the temporary link can settle this Put.
                Ok(PublicationCallback::Remove {
                    file_id: temporary.file_id,
                    native_incarnation: temporary.native_incarnation,
                    parent: temporary.parent,
                    name: temporary.name.clone(),
                })
            } else {
                let mut destination = temporary.clone();
                destination.parent = desired.parent;
                destination.name = desired.name.clone();
                Ok(rename_callback(state, &destination, false))
            }
        }
        PublicationChange::Remove { .. } => Ok(PublicationCallback::Remove {
            file_id: temporary.file_id,
            native_incarnation: temporary.native_incarnation,
            parent: temporary.parent,
            name: temporary.name.clone(),
        }),
        PublicationChange::Reproject { .. } => Err(CatalogError::Conflict),
    }
}

fn same_inode(state: &State, desired: &crate::DesiredEntry) -> bool {
    let temporary = &state.temporary;
    state.destination.as_ref().is_some_and(|entry| {
        entry.file_id == temporary.file_id
            && entry.native_incarnation == temporary.native_incarnation
            && entry.canonical_item_id == temporary.canonical_item_id
            && entry.kind == EntryKind::File
            && temporary.kind == EntryKind::File
            && desired.kind == EntryKind::File
    })
}

async fn forward(
    tx: &DatabaseTransaction,
    row: &mut stage::Model,
    state: &mut State,
    value: &PublicationIntent,
    callback: &PublicationCallback,
) -> CatalogResult<Entry> {
    if matches!(&value.change, PublicationChange::Put { desired, .. }
        if desired.kind == EntryKind::GenerationLink)
    {
        // The physical temporary and applied entries are ordinary directories.
        // Only the persisted generation intent authorizes this rename protocol.
        return activation::install(tx, row, state, value, callback).await;
    }
    let classify = obsolete::eligible(state, value);
    // Admission is against immutable operands, not a freshly loaded row that
    // might let an unrelated callback inherit a content-only disposition.
    if classify && *callback != forward_callback(state, value)? {
        return Err(CatalogError::Conflict);
    }
    let (current, entry_changed) = if classify {
        let current =
            sql::snapshot(&sql::entry(tx, &row.mount_id, state.temporary.occurrence_id).await?)?;
        let reason = obsolete::entry(tx, &row.mount_id, &state.temporary, &current).await?;
        (current, reason)
    } else {
        (
            temporary_current(tx, &row.mount_id, state, true).await?,
            None,
        )
    };
    let graph_changed = if classify {
        obsolete::graph(tx, value).await?
    } else {
        graph_current(tx, value).await?;
        None
    };
    if !classify && *callback != forward_callback(state, value)? {
        return Err(CatalogError::Conflict);
    }
    let applied = match &value.change {
        PublicationChange::Reproject { .. } => return Err(CatalogError::Conflict),
        PublicationChange::Put {
            desired, replace, ..
        } => {
            let same_inode = same_inode(state, desired);
            let chain = graph::ancestors(tx, &row.mount_id, desired.parent).await?;
            if chain
                .iter()
                .any(|parent| parent.occurrence_id == row.occurrence_id)
            {
                return Err(CatalogError::Conflict);
            }
            let target = publication::target(
                tx,
                &row.mount_id,
                desired.parent,
                &desired.name,
                Some(current.occurrence_id),
                *replace,
            )
            .await?;
            let target = target.as_ref().map(sql::snapshot).transpose()?;
            if let Some(target) = &target {
                if (target.kind == EntryKind::Directory) != (current.kind == EntryKind::Directory)
                    || (target.file_id == current.file_id && !same_inode)
                {
                    return Err(CatalogError::Conflict);
                }
                removable(tx, &row.mount_id, target).await?;
            }
            obsolete::reject(entry_changed.or(graph_changed))?;
            if let Some(target) = target {
                hide(tx, &row.mount_id, target.occurrence_id).await?;
            }
            put(
                tx,
                &row.mount_id,
                Some(current.occurrence_id),
                desired,
                true,
            )
            .await?
        }
        PublicationChange::Remove { .. } => {
            removable(tx, &row.mount_id, &current).await?;
            hide(tx, &row.mount_id, current.occurrence_id).await?;
            sql::snapshot(&sql::entry(tx, &row.mount_id, current.occurrence_id).await?)?
        }
    };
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
    Ok(applied)
}

async fn revert(
    tx: &DatabaseTransaction,
    row: &mut stage::Model,
    state: &mut State,
    callback: &PublicationCallback,
) -> CatalogResult<Option<Entry>> {
    // An ordinary `weft-writeback` content commit may have changed revision and bytes since
    // materialization. Reversal restores only namespace, never those attributes.
    let current = temporary_current(tx, &row.mount_id, state, false).await?;
    let restored = match state.source.as_ref().filter(|source| source.present) {
        Some(source) => {
            if *callback != rename_callback(state, source, true) {
                return Err(CatalogError::Conflict);
            }
            graph::ancestors(tx, &row.mount_id, source.parent).await?;
            publication::target(
                tx,
                &row.mount_id,
                source.parent,
                &source.name,
                Some(current.occurrence_id),
                None,
            )
            .await?;
            Some(
                namespace(
                    tx,
                    &row.mount_id,
                    current.occurrence_id,
                    source.parent,
                    &source.name,
                    true,
                )
                .await?,
            )
        }
        None => {
            if *callback
                != (PublicationCallback::RevertRemove {
                    file_id: current.file_id,
                    native_incarnation: current.native_incarnation,
                    parent: current.parent,
                    name: current.name.clone(),
                })
            {
                return Err(CatalogError::Conflict);
            }
            match &state.source {
                Some(hidden) => {
                    removable(tx, &row.mount_id, &current).await?;
                    Some(
                        namespace(
                            tx,
                            &row.mount_id,
                            current.occurrence_id,
                            hidden.parent,
                            &hidden.name,
                            false,
                        )
                        .await?,
                    )
                }
                None => {
                    // This new slot was never installed. Only its realized
                    // children constrain the actual reverse rmdir; alive `weft-storage`
                    // children belong to the still-unpublished logical path.
                    reproject::no_children(tx, &row.mount_id, &current).await?;
                    hide(tx, &row.mount_id, current.occurrence_id).await?;
                    None
                }
            }
        }
    };
    state.terminal = Some(callback.clone());
    state.terminal_entry = restored.clone();
    write_state(tx, row, state, "reverted", true).await?;
    Ok(restored)
}

pub(super) async fn apply(
    tx: &DatabaseTransaction,
    mount: &str,
    operation: &str,
    callback: &PublicationCallback,
) -> CatalogResult<PublicationCallbackResult> {
    let mut row = stage::Entity::find_by_id((mount.to_owned(), operation.to_owned()))
        .one(tx)
        .await?
        .ok_or(CatalogError::NotFound)?;
    let mut state: State = sql::decode(&row.state)?;
    let before = snapshot(tx, &row, &state).await?;
    if before.publication.superseded.is_some() || before.publication.abandonment.is_some() {
        return Err(CatalogError::Conflict);
    }
    let entry = if state.old_temporary.is_some()
        || matches!(
            before.publication.intent.change,
            PublicationChange::Reproject { .. }
        ) {
        reproject::apply(
            tx,
            &mut row,
            &mut state,
            &before.publication.intent,
            callback,
        )
        .await?
    } else if content::staged(&state) {
        content::apply(
            tx,
            &mut row,
            &mut state,
            &before.publication.intent,
            callback,
        )
        .await?
    } else {
        match before.phase {
            PublicationStagePhase::Reserved
                if activation::is_refresh(&before.publication.intent) =>
            {
                Some(match activation::cleaned_temp(&state, callback) {
                    Some(retired) => retired,
                    None => {
                        activation::install(
                            tx,
                            &mut row,
                            &mut state,
                            &before.publication.intent,
                            callback,
                        )
                        .await?
                    }
                })
            }
            PublicationStagePhase::Materialized
                if activation::is_refresh(&before.publication.intent) =>
            {
                Some(
                    activation::discard_created_temp(
                        tx,
                        &mut row,
                        &mut state,
                        &before.publication.intent,
                        callback,
                    )
                    .await?,
                )
            }
            PublicationStagePhase::Installed
                if activation::is_refresh(&before.publication.intent) =>
            {
                Some(activation::retire(tx, &mut row, &mut state, callback).await?)
            }
            PublicationStagePhase::Abandoned
            | PublicationStagePhase::Parked
            | PublicationStagePhase::Installed => return Err(CatalogError::Schema),
            PublicationStagePhase::Reserved => Some(
                materialize(
                    tx,
                    &mut row,
                    &mut state,
                    &before.publication.intent,
                    callback,
                )
                .await?,
            ),
            PublicationStagePhase::Materialized => {
                if state.first.as_ref() == Some(callback) {
                    Some(state.temporary.clone())
                } else if matches!(
                    callback,
                    PublicationCallback::RevertRename { .. }
                        | PublicationCallback::RevertRemove { .. }
                ) {
                    revert(tx, &mut row, &mut state, callback).await?
                } else {
                    Some(
                        forward(
                            tx,
                            &mut row,
                            &mut state,
                            &before.publication.intent,
                            callback,
                        )
                        .await?,
                    )
                }
            }
            PublicationStagePhase::Applied | PublicationStagePhase::Reverted => {
                // A delayed first callback is not a replay of the terminal syscall.
                if state.terminal.as_ref() != Some(callback) {
                    return Err(CatalogError::Conflict);
                }
                state.terminal_entry.clone()
            }
        }
    };
    let staging = snapshot(tx, &row, &state).await?;
    Ok(PublicationCallbackResult {
        receipt: staging.publication.receipt.clone(),
        staging,
        entry,
    })
}
