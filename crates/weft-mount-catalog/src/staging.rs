use crate::{
    CatalogError, CatalogResult, CatalogStore, Entry, OccurrenceId, PublicationCallback,
    PublicationCallbackResult, PublicationChange, PublicationIntent, PublicationStagePhase,
    StagedPublication, TemporarySlot,
    catalog::reserve,
    entities::{entry, intent, mount, stage},
    graph, names, publication, sql,
};
use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, DatabaseTransaction, EntityTrait, QueryFilter,
    sea_query::Expr,
};
use serde::{Deserialize, Serialize};

mod abandon;
mod activation;
mod callback;
mod content;
mod obsolete;
mod reproject;

pub(crate) async fn pending_slots(
    tx: &DatabaseTransaction,
    value: &PublicationIntent,
) -> CatalogResult<u64> {
    Ok(
        if matches!(value.change, PublicationChange::Reproject { .. })
            || content::mixed(tx, value).await?
        {
            2
        } else {
            1
        },
    )
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct State {
    pub(crate) temporary: Entry,
    old_temporary: Option<Entry>,
    parked: Option<PublicationCallback>,
    // Exact old directory after a generation refresh rename, before its rmdir.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    parked_activation: Option<Entry>,
    // A refresh prepared by the old protocol may already own a real temp.
    // Its rmdir and any previous rename ticket remain history after reissue.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retired_generation_temp: Option<RetiredGenerationTemp>,
    installed: Option<Entry>,
    installation: Option<PublicationCallback>,
    restored: Option<Entry>,
    reversal: Option<PublicationCallback>,
    source: Option<Entry>,
    pub(crate) destination: Option<Entry>,
    pub(crate) first: Option<PublicationCallback>,
    terminal: Option<PublicationCallback>,
    pub(crate) terminal_entry: Option<Entry>,
}

#[derive(Clone, Serialize, Deserialize)]
struct RetiredGenerationTemp {
    entry: Entry,
    issued: Option<crate::GenerationStep>,
}

fn phase(row: &stage::Model) -> CatalogResult<PublicationStagePhase> {
    match row.phase.as_str() {
        "reserved" => Ok(PublicationStagePhase::Reserved),
        "materialized" => Ok(PublicationStagePhase::Materialized),
        "parked" => Ok(PublicationStagePhase::Parked),
        "installed" => Ok(PublicationStagePhase::Installed),
        "applied" => Ok(PublicationStagePhase::Applied),
        "reverted" => Ok(PublicationStagePhase::Reverted),
        "abandoned" => Ok(PublicationStagePhase::Abandoned),
        _ => Err(CatalogError::Schema),
    }
}

async fn snapshot(
    db: &impl ConnectionTrait,
    row: &stage::Model,
    state: &State,
) -> CatalogResult<StagedPublication> {
    let publication = publication::pending(
        intent::Entity::find_by_id((row.mount_id.clone(), row.operation_id.clone()))
            .one(db)
            .await?
            .ok_or(CatalogError::Schema)?,
    )?;
    let phase = phase(row)?;
    // The generation install callback receipts the new public directory before
    // the publisher removes the parked old object. Ordinary Installed stages
    // still receive their receipt only after retirement.
    let installed_refresh =
        phase == PublicationStagePhase::Installed && activation::is_refresh(&publication.intent);
    let slot = if state.old_temporary.is_some() {
        TemporarySlot::New
    } else {
        TemporarySlot::Single
    };
    if state.temporary.occurrence_id.0 != row.occurrence_id as u64
        || state.temporary.name != names::temporary_name(&row.operation_id, slot)?
        || (phase == PublicationStagePhase::Applied || installed_refresh)
            != publication.receipt.is_some()
        || (installed_refresh
            && (state.parked_activation.is_none() || state.installation.is_none()))
        || (phase == PublicationStagePhase::Abandoned) != publication.abandonment.is_some()
    {
        return Err(CatalogError::Schema);
    }
    if let Some(receipt) = &publication.receipt {
        let applied = if installed_refresh {
            state.installed.as_ref()
        } else {
            state.terminal_entry.as_ref()
        }
        .ok_or(CatalogError::Schema)?;
        if receipt.operation_id != row.operation_id
            || receipt.occurrence_id != applied.occurrence_id
            || receipt.file_id != applied.file_id
            || receipt.native_incarnation != applied.native_incarnation
            || receipt.catalog_revision != applied.revision
        {
            return Err(CatalogError::Schema);
        }
    }
    let mut temporary = state.temporary.clone();
    temporary.present = matches!(
        phase,
        PublicationStagePhase::Materialized | PublicationStagePhase::Parked
    );
    let mut old_temporary = state.old_temporary.clone();
    if let Some(old) = &mut old_temporary {
        if Some(sql::number(old.occurrence_id.0)?) != row.old_occurrence_id
            || old.name != names::temporary_name(&row.operation_id, TemporarySlot::Old)?
        {
            return Err(CatalogError::Schema);
        }
        old.present = matches!(
            phase,
            PublicationStagePhase::Parked | PublicationStagePhase::Installed
        );
    }
    Ok(StagedPublication {
        publication,
        phase,
        temporary,
        old_temporary,
        source: state.source.clone(),
        destination: state.destination.clone(),
    })
}

async fn write_state(
    tx: &DatabaseTransaction,
    row: &mut stage::Model,
    state: &State,
    phase: &str,
    active: bool,
) -> CatalogResult<()> {
    let encoded = sql::encode(state)?;
    stage::Entity::update_many()
        .col_expr(stage::Column::State, Expr::val(encoded.clone()))
        .col_expr(stage::Column::Phase, Expr::val(phase))
        .col_expr(stage::Column::Active, Expr::val(active))
        .filter(stage::Column::MountId.eq(&row.mount_id))
        .filter(stage::Column::OperationId.eq(&row.operation_id))
        .exec(tx)
        .await?;
    row.state = encoded;
    row.phase = phase.into();
    row.active = active;
    Ok(())
}

/// The authoritative graph can change after preparation. A forward callback
/// must not acknowledge a now-obsolete desired version or resurrected removal.
async fn scope_current(
    tx: &DatabaseTransaction,
    value: &PublicationIntent,
) -> CatalogResult<mount::Model> {
    let mount = sql::mount(tx, &value.mount_id).await?;
    let current = graph::cursor(tx, &sql::space(&mount)).await?;
    if value.cursor.epoch != mount.epoch
        || value.cursor.epoch != current.epoch
        || value.cursor.through < mount.through as u64
        || value.cursor.through > current.through
        || graph::root(tx, &sql::space(&mount), &mount.root_item_id).await? != mount.epoch
    {
        return Err(CatalogError::Conflict);
    }
    Ok(mount)
}

pub(crate) async fn graph_current(
    tx: &DatabaseTransaction,
    value: &PublicationIntent,
) -> CatalogResult<()> {
    let mount = scope_current(tx, value).await?;
    match &value.change {
        PublicationChange::Put { desired, .. } | PublicationChange::Reproject { desired, .. } => {
            if desired_current(tx, &mount, desired).await? != *desired {
                return Err(CatalogError::Conflict);
            }
        }
        PublicationChange::Remove { expected } => {
            let entry = sql::entry(tx, &value.mount_id, expected.occurrence_id).await?;
            if !removal_allowed(tx, &mount, &entry).await? {
                return Err(CatalogError::Conflict);
            }
        }
    }
    Ok(())
}

async fn desired_current(
    tx: &DatabaseTransaction,
    mount: &mount::Model,
    desired: &crate::DesiredEntry,
) -> CatalogResult<crate::DesiredEntry> {
    names::normalize_name(&desired.name)?;
    if desired.kind == crate::EntryKind::GenerationLink {
        return crate::generation::desired_current(tx, &mount.mount_id, desired).await;
    }
    let chain = graph::ancestors(tx, &mount.mount_id, desired.parent).await?;
    if subtree_barrier(tx, &mount.mount_id, &chain).await? {
        return Err(CatalogError::Conflict);
    }
    let parent = sql::entry(tx, &mount.mount_id, desired.parent).await?;
    let edge = graph::edge(
        tx,
        &sql::space(mount),
        &parent.canonical_item_id,
        &desired.entry_id,
    )
    .await?
    .ok_or(CatalogError::Conflict)?;
    graph::desired(tx, mount, &parent, &edge).await
}

pub(crate) async fn subtree_barrier(
    db: &impl ConnectionTrait,
    mount: &str,
    chain: &[entry::Model],
) -> CatalogResult<bool> {
    let ids: Vec<i64> = chain
        .iter()
        .filter(|e| e.occurrence_id != OccurrenceId::ROOT.0 as i64)
        .map(|e| e.occurrence_id)
        .collect();
    if ids.is_empty() {
        return Ok(false);
    }
    // A source-less Put has no logical binding until its final rename. Its
    // temporary directory must stay unexpanded so a real reverse rmdir can
    // remove it without deleting the canonical folder's unseen children.
    // Existing source tombstones keep their binding and are not in this set.
    let unbound: Vec<i64> = chain
        .iter()
        .filter(|e| e.bound_entry_id.is_none())
        .map(|e| e.occurrence_id)
        .collect();
    Ok(stage::Entity::find()
        .filter(stage::Column::MountId.eq(mount))
        .filter(stage::Column::Active.eq(true))
        .filter(
            Condition::any()
                .add(
                    Condition::all()
                        .add(stage::Column::TargetEdge.is_null())
                        .add(stage::Column::OccurrenceId.is_in(ids.clone())),
                )
                .add(
                    Condition::all()
                        .add(stage::Column::OldOccurrenceId.is_null())
                        .add(stage::Column::TargetEdge.is_not_null())
                        .add(stage::Column::OccurrenceId.is_in(unbound)),
                )
                .add(
                    Condition::all()
                        .add(stage::Column::OldOccurrenceId.is_not_null())
                        .add(
                            Condition::any()
                                .add(stage::Column::OldOccurrenceId.is_in(ids.clone()))
                                .add(
                                    Condition::all()
                                        .add(stage::Column::Phase.ne("installed"))
                                        .add(stage::Column::OccurrenceId.is_in(ids)),
                                ),
                        ),
                ),
        )
        .one(db)
        .await?
        .is_some())
}

async fn incoming_visible(
    db: &impl ConnectionTrait,
    mount: &mount::Model,
    value: &entry::Model,
) -> CatalogResult<bool> {
    if value.occurrence_id == OccurrenceId::ROOT.0 as i64 {
        return Ok(true);
    }
    let parent = sql::entry(db, &mount.mount_id, OccurrenceId(value.parent as u64)).await?;
    let Some(edge) = value.entry_id.as_deref() else {
        return Err(CatalogError::Conflict);
    };
    Ok(
        graph::edge(db, &sql::space(mount), &parent.canonical_item_id, edge)
            .await?
            .is_some_and(|edge| edge.item_id == value.canonical_item_id),
    )
}

/// A child's own graph edge can remain alive after an ancestor path disappears.
/// Only a prepared parent removal plus a fresh `weft-storage` invisibility check permits
/// that local postorder removal. The authoritative children are never mutated.
pub(crate) async fn removal_allowed(
    db: &impl ConnectionTrait,
    mount: &mount::Model,
    value: &entry::Model,
) -> CatalogResult<bool> {
    if value.occurrence_id == OccurrenceId::ROOT.0 as i64 {
        return Ok(false);
    }
    let chain = graph::ancestors(db, &mount.mount_id, OccurrenceId(value.parent as u64)).await?;
    let ancestors: Vec<i64> = chain.iter().map(|entry| entry.occurrence_id).collect();
    if stage::Entity::find()
        .filter(stage::Column::MountId.eq(&mount.mount_id))
        .filter(stage::Column::Active.eq(true))
        .filter(stage::Column::OldOccurrenceId.is_in(ancestors))
        .filter(stage::Column::Phase.ne("installed"))
        .one(db)
        .await?
        .is_some()
    {
        return Ok(false);
    }
    if !incoming_visible(db, mount, value).await? {
        return Ok(true);
    }
    for ancestor in &chain {
        if stage::Entity::find()
            .filter(stage::Column::MountId.eq(&mount.mount_id))
            .filter(stage::Column::Active.eq(true))
            .filter(stage::Column::Phase.eq("installed"))
            .filter(stage::Column::OldOccurrenceId.eq(ancestor.occurrence_id))
            .one(db)
            .await?
            .is_some()
        {
            return Ok(true);
        }
        if subtree_barrier(db, &mount.mount_id, std::slice::from_ref(ancestor)).await?
            && !incoming_visible(db, mount, ancestor).await?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(crate) async fn exists(
    db: &impl ConnectionTrait,
    mount: &str,
    operation: &str,
) -> CatalogResult<bool> {
    Ok(
        stage::Entity::find_by_id((mount.to_owned(), operation.to_owned()))
            .one(db)
            .await?
            .is_some(),
    )
}

/// An active overlay reserves both the final edge/name and the old namespace
/// required by an actual reverse rename. It never reserves a graph Item.
pub(crate) async fn blocks(
    db: &impl ConnectionTrait,
    mount: &str,
    parent: OccurrenceId,
    name: &str,
    edge: &str,
) -> CatalogResult<bool> {
    let parent = sql::number(parent.0)?;
    Ok(stage::Entity::find()
        .filter(stage::Column::MountId.eq(mount))
        .filter(stage::Column::Active.eq(true))
        .filter(
            Condition::any()
                .add(
                    Condition::all()
                        .add(stage::Column::TargetParent.eq(parent))
                        .add(
                            Condition::any()
                                .add(stage::Column::TargetName.eq(name))
                                .add(stage::Column::TargetEdge.eq(edge)),
                        ),
                )
                .add(
                    Condition::all()
                        .add(stage::Column::SourceParent.eq(parent))
                        .add(stage::Column::SourceName.eq(name)),
                ),
        )
        .one(db)
        .await?
        .is_some())
}

pub(crate) async fn guard_entry(
    tx: &DatabaseTransaction,
    mount: &str,
    occurrence: OccurrenceId,
) -> CatalogResult<()> {
    let id = sql::number(occurrence.0)?;
    if stage::Entity::find()
        .filter(stage::Column::MountId.eq(mount))
        .filter(stage::Column::Active.eq(true))
        .filter(
            Condition::any()
                .add(stage::Column::OccurrenceId.eq(id))
                .add(stage::Column::OldOccurrenceId.eq(id))
                .add(stage::Column::DestinationOccurrenceId.eq(id)),
        )
        .one(tx)
        .await?
        .is_some()
    {
        return Err(CatalogError::Conflict);
    }
    Ok(())
}

pub(crate) async fn prepare_in_transaction(
    tx: &DatabaseTransaction,
    value: &PublicationIntent,
) -> CatalogResult<StagedPublication> {
    let pending = publication::prepare_in_transaction(tx, value).await?;
    if let Some(row) =
        stage::Entity::find_by_id((value.mount_id.clone(), value.operation_id.clone()))
            .one(tx)
            .await?
    {
        return snapshot(tx, &row, &sql::decode(&row.state)?).await;
    }
    if pending.receipt.is_some() || pending.abandonment.is_some() || pending.superseded.is_some() {
        return Err(CatalogError::Conflict);
    }
    publication::preconditions(tx, value).await?;
    graph_current(tx, value).await?;
    let (expected, desired, replace) = match &value.change {
        PublicationChange::Put {
            expected,
            desired,
            replace,
        } => (*expected, Some(desired), *replace),
        PublicationChange::Reproject {
            expected,
            desired,
            replace,
        } => (Some(*expected), Some(desired), *replace),
        PublicationChange::Remove { expected } => (Some(*expected), None, None),
    };
    let source = match expected {
        Some(stamp) => {
            guard_entry(tx, &value.mount_id, stamp.occurrence_id).await?;
            Some(sql::snapshot(
                &publication::checked(tx, &value.mount_id, stamp).await?,
            )?)
        }
        None => None,
    };
    let mut destination = match replace {
        Some(stamp) => {
            guard_entry(tx, &value.mount_id, stamp.occurrence_id).await?;
            Some(sql::snapshot(
                &publication::checked(tx, &value.mount_id, stamp).await?,
            )?)
        }
        None => None,
    };
    let is_reproject = matches!(value.change, PublicationChange::Reproject { .. });
    if let (Some(source), Some(desired)) = (&source, desired) {
        let changed_projection =
            source.kind != desired.kind || source.link_target != desired.link_target;
        if is_reproject != changed_projection {
            return Err(CatalogError::Conflict);
        }
        if is_reproject
            && (source.kind == crate::EntryKind::File || desired.kind == crate::EntryKind::File)
        {
            return Err(CatalogError::Conflict);
        }
    }
    if is_reproject && source.is_none() {
        return Err(CatalogError::Invalid);
    }
    let content_replacement = matches!(value.change, PublicationChange::Put { .. })
        && source
            .as_ref()
            .zip(desired)
            .is_some_and(|(source, desired)| content::replaces(source, desired));
    let mixed_content = content_replacement
        && source
            .as_ref()
            .zip(desired)
            .is_some_and(|(source, desired)| {
                source.parent != desired.parent || source.name != desired.name
            });
    let two_slots = is_reproject || mixed_content;
    if mixed_content {
        publication::reserve_second_slot(tx, value).await?;
    }
    if content_replacement && !mixed_content {
        let source = source.as_ref().ok_or(CatalogError::Schema)?;
        destination = Some(source.clone());
    }
    let slot = if two_slots {
        TemporarySlot::New
    } else {
        TemporarySlot::Single
    };
    let temporary_name = names::temporary_name(&value.operation_id, slot)?;
    let parent = if two_slots {
        desired.ok_or(CatalogError::Schema)?.parent
    } else {
        source
            .as_ref()
            .filter(|entry| entry.present)
            .map(|entry| entry.parent)
            .or_else(|| desired.map(|entry| entry.parent))
            .ok_or(CatalogError::Invalid)?
    };
    graph::ancestors(tx, &value.mount_id, parent).await?;
    if sql::named(tx, &value.mount_id, parent, &temporary_name)
        .await?
        .is_some()
    {
        return Err(CatalogError::Conflict);
    }
    if let Some(desired) = desired
        && blocks(
            tx,
            &value.mount_id,
            desired.parent,
            &desired.name,
            &desired.entry_id,
        )
        .await?
    {
        return Err(CatalogError::Conflict);
    }
    let mut temporary = if content_replacement {
        crate::incarnation::reserve(
            tx,
            &value.mount_id,
            source.as_ref().ok_or(CatalogError::Schema)?,
            desired.ok_or(CatalogError::Schema)?,
            &temporary_name,
        )
        .await?
    } else if !is_reproject && let Some(source) = &source {
        source.clone()
    } else {
        let mut desired = desired.ok_or(CatalogError::Invalid)?.clone();
        desired.name = temporary_name.clone();
        reserve(tx, &value.mount_id, &desired).await?
    };
    temporary.parent = parent;
    temporary.name = temporary_name;
    temporary.present = false;
    let old_temporary = if two_slots {
        let source = source.as_ref().ok_or(CatalogError::Schema)?;
        // A tombstoned root has no physical object to park. Refuse a legacy
        // nonempty tombstone rather than pretend its descendants were retired.
        if !source.present {
            reproject::no_children(tx, &value.mount_id, source).await?;
        }
        let mut old = source.clone();
        old.name = names::temporary_name(&value.operation_id, TemporarySlot::Old)?;
        old.present = false;
        if sql::named(tx, &value.mount_id, old.parent, &old.name)
            .await?
            .is_some()
        {
            return Err(CatalogError::Conflict);
        }
        Some(old)
    } else {
        None
    };
    let state = State {
        temporary,
        old_temporary,
        source,
        destination,
        first: None,
        parked: None,
        parked_activation: None,
        retired_generation_temp: None,
        installed: None,
        installation: None,
        restored: None,
        reversal: None,
        terminal: None,
        terminal_entry: None,
    };
    let (target_parent, target_name, target_edge) = match desired {
        Some(desired) => (
            desired.parent,
            desired.name.clone(),
            Some(desired.entry_id.clone()),
        ),
        None => (
            parent,
            state
                .source
                .as_ref()
                .ok_or(CatalogError::Schema)?
                .name
                .clone(),
            None,
        ),
    };
    let row = stage::Model {
        mount_id: value.mount_id.clone(),
        operation_id: value.operation_id.clone(),
        occurrence_id: sql::number(state.temporary.occurrence_id.0)?,
        old_occurrence_id: state
            .old_temporary
            .as_ref()
            .map(|old| sql::number(old.occurrence_id.0))
            .transpose()?,
        target_parent: sql::number(target_parent.0)?,
        target_name,
        target_edge,
        source_parent: sql::number(state.source.as_ref().map_or(parent, |entry| entry.parent).0)?,
        source_name: state
            .source
            .as_ref()
            .filter(|e| e.present)
            .map_or_else(|| state.temporary.name.clone(), |e| e.name.clone()),
        destination_occurrence_id: state
            .destination
            .as_ref()
            .map(|e| sql::number(e.occurrence_id.0))
            .transpose()?,
        active: true,
        phase: "reserved".into(),
        state: sql::encode(&state)?,
    };
    use sea_orm::IntoActiveModel;
    stage::Entity::insert(row.clone().into_active_model())
        .exec(tx)
        .await?;
    snapshot(tx, &row, &state).await
}

/// Called only inside supersede's Immediate transaction after its caller has
/// drained old work and reconciled the real namespace. A materialized slot can
/// never be dismissed here; it needs an actual reverse callback first.
pub(crate) async fn superseding(
    tx: &DatabaseTransaction,
    original: &PublicationIntent,
) -> CatalogResult<bool> {
    let Some(row) =
        stage::Entity::find_by_id((original.mount_id.clone(), original.operation_id.clone()))
            .one(tx)
            .await?
    else {
        return Ok(false);
    };
    if !matches!(
        phase(&row)?,
        PublicationStagePhase::Reserved | PublicationStagePhase::Reverted
    ) {
        return Err(CatalogError::Conflict);
    }
    let state: State = sql::decode(&row.state)?;
    if content::staged(&state) {
        crate::incarnation::discard_temporary(tx, &row.mount_id, &state.temporary, false).await?;
    }
    if state.source.is_none() || state.old_temporary.is_some() {
        // Keep the reserved ID/tombstone and capacity forever, but do not let
        // that obsolete edge association prevent the successor's reservation.
        entry::Entity::update_many()
            .col_expr(
                entry::Column::BoundEntryId,
                Expr::val(Option::<String>::None),
            )
            .filter(entry::Column::MountId.eq(&row.mount_id))
            .filter(entry::Column::OccurrenceId.eq(row.occurrence_id))
            .exec(tx)
            .await?;
    }
    stage::Entity::update_many()
        .col_expr(stage::Column::Active, Expr::val(false))
        .filter(stage::Column::MountId.eq(&row.mount_id))
        .filter(stage::Column::OperationId.eq(&row.operation_id))
        .exec(tx)
        .await?;
    Ok(true)
}

impl CatalogStore {
    /// Persist identity and intent in one Immediate transaction. Nothing becomes
    /// visible until the first actual filesystem callback commits.
    pub async fn prepare_staged(
        &self,
        value: &PublicationIntent,
    ) -> CatalogResult<StagedPublication> {
        let tx = self.begin().await?;
        let result = prepare_in_transaction(&tx, value).await;
        sql::finish(tx, result).await
    }

    pub async fn staging(
        &self,
        mount: &str,
        operation: &str,
    ) -> CatalogResult<Option<StagedPublication>> {
        sql::uuid(mount)?;
        sql::uuid(operation)?;
        let tx = self.begin().await?;
        let result = async {
            let Some(row) = stage::Entity::find_by_id((mount.to_owned(), operation.to_owned()))
                .one(&tx)
                .await?
            else {
                return Ok(None);
            };
            snapshot(&tx, &row, &sql::decode(&row.state)?)
                .await
                .map(Some)
        }
        .await;
        sql::finish(tx, result).await
    }

    /// The caller owns a syscall-specific callback ticket, captured at native
    /// handler admission. Never classify a delayed callback using a newer ticket.
    /// A top-level ObsoleteRejected proves a content-only rejection and successful
    /// SQL rollback. Native reply completion, syscall drain and namespace checks
    /// remain the caller's responsibility; never recover from a Rollback wrapper.
    pub async fn publication_callback(
        &self,
        mount: &str,
        operation: &str,
        callback: &PublicationCallback,
    ) -> CatalogResult<PublicationCallbackResult> {
        sql::uuid(mount)?;
        sql::uuid(operation)?;
        sql::encode(callback)?;
        match callback {
            PublicationCallback::Rename {
                native_incarnation,
                over_file_id,
                over_native_incarnation,
                ..
            }
            | PublicationCallback::RevertRename {
                native_incarnation,
                over_file_id,
                over_native_incarnation,
                ..
            } => {
                if *native_incarnation < 2
                    || over_file_id.is_some() != over_native_incarnation.is_some()
                    || over_native_incarnation.is_some_and(|inc| inc < 2)
                {
                    return Err(CatalogError::Conflict);
                }
            }
            PublicationCallback::Remove {
                native_incarnation, ..
            }
            | PublicationCallback::RevertRemove {
                native_incarnation, ..
            } if *native_incarnation < 2 => return Err(CatalogError::Conflict),
            _ => {}
        }
        let tx = self.begin().await?;
        let result = callback::apply(&tx, mount, operation, callback).await;
        sql::finish(tx, result).await
    }
}
