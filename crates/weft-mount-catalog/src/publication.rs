use crate::{
    CatalogCursor, CatalogError, CatalogResult, CatalogStore, EntryStamp, MAX_PAGE, OccurrenceId,
    PendingPublication, PublicationChange, PublicationIntent, PublicationReceipt,
    SupersededPublication,
    catalog::{hide, put},
    entities::{entry, intent, mount},
    graph, sql, staging,
};

pub(crate) const MAX_PENDING: u64 = 1024;
use sea_orm::{
    ColumnTrait, Condition, DatabaseTransaction, EntityTrait, QueryFilter, QueryOrder, QuerySelect,
    Set, sea_query::Expr,
};

async fn capacity(tx: &DatabaseTransaction, mount: &str, additional: u64) -> CatalogResult<()> {
    // Unsettled supersession ancestors still consume admission capacity.
    let count = intent::Entity::find()
        .filter(intent::Column::MountId.eq(mount))
        .filter(intent::Column::Settled.eq(false))
        .select_only()
        .column(intent::Column::PendingSlots)
        .limit(MAX_PENDING)
        .into_tuple::<i32>()
        .all(tx)
        .await?
        .into_iter()
        .try_fold(0u64, |sum, slots| {
            if !(1..=2).contains(&slots) {
                return Err(CatalogError::Schema);
            }
            Ok(sum + slots as u64)
        })?;
    if count + additional > MAX_PENDING {
        return Err(CatalogError::Capacity);
    }
    Ok(())
}

/// A never-staged mixed Put can retain its original immutable intent. The
/// second namespace slot is charged before it becomes a two-slot operation.
pub(crate) async fn reserve_second_slot(
    tx: &DatabaseTransaction,
    value: &PublicationIntent,
) -> CatalogResult<()> {
    let row = intent::Entity::find_by_id((value.mount_id.clone(), value.operation_id.clone()))
        .one(tx)
        .await?
        .ok_or(CatalogError::Schema)?;
    if row.pending_slots == 2 {
        return Ok(());
    }
    if row.pending_slots != 1
        || row.receipt.is_some()
        || row.abandonment.is_some()
        || row.superseded_by.is_some()
        || row.settled
        || row.payload != sql::encode(value)?
        || staging::exists(tx, &value.mount_id, &value.operation_id).await?
    {
        return Err(CatalogError::Conflict);
    }
    capacity(tx, &value.mount_id, 1).await?;
    intent::Entity::update_many()
        .col_expr(intent::Column::PendingSlots, Expr::val(2))
        .filter(intent::Column::MountId.eq(&value.mount_id))
        .filter(intent::Column::OperationId.eq(&value.operation_id))
        .exec(tx)
        .await?;
    Ok(())
}

pub(crate) async fn checked(
    tx: &DatabaseTransaction,
    mount: &str,
    expected: EntryStamp,
) -> CatalogResult<entry::Model> {
    let row = sql::entry(tx, mount, expected.occurrence_id).await?;
    if row.revision as u64 != expected.revision {
        return Err(CatalogError::Conflict);
    }
    Ok(row)
}

pub(crate) async fn target(
    tx: &DatabaseTransaction,
    mount: &str,
    parent: OccurrenceId,
    name: &str,
    source: Option<OccurrenceId>,
    expected: Option<EntryStamp>,
) -> CatalogResult<Option<entry::Model>> {
    let actual = sql::named(tx, mount, parent, name)
        .await?
        .filter(|row| Some(OccurrenceId(row.occurrence_id as u64)) != source);
    match (&actual, expected) {
        (None, None) => Ok(actual),
        (Some(row), Some(expected))
            if row.occurrence_id as u64 == expected.occurrence_id.0
                && row.revision as u64 == expected.revision =>
        {
            Ok(actual)
        }
        _ => Err(CatalogError::Conflict),
    }
}

pub(crate) fn placement(
    change: &PublicationChange,
) -> Option<(Option<EntryStamp>, &crate::DesiredEntry, Option<EntryStamp>)> {
    match change {
        PublicationChange::Put {
            expected,
            desired,
            replace,
        } => Some((*expected, desired, *replace)),
        PublicationChange::Reproject {
            expected,
            desired,
            replace,
        } => Some((Some(*expected), desired, *replace)),
        PublicationChange::Remove { .. } => None,
    }
}

pub(crate) async fn preconditions(
    tx: &DatabaseTransaction,
    value: &PublicationIntent,
) -> CatalogResult<()> {
    if let Some((expected, desired, replace)) = placement(&value.change) {
        let chain = graph::ancestors(tx, &value.mount_id, desired.parent).await?;
        crate::generation::writable(chain.first().ok_or(CatalogError::Schema)?)?;
        if let Some(expected) = expected {
            let old = checked(tx, &value.mount_id, expected).await?;
            crate::generation::writable(&old)?;
            if old.reserved
                || old.bound_entry_id.as_deref() != Some(&desired.entry_id)
                || old.canonical_item_id != desired.canonical_item_id
                || chain
                    .iter()
                    .any(|parent| parent.occurrence_id == old.occurrence_id)
            {
                return Err(CatalogError::Conflict);
            }
            let old = sql::snapshot(&old)?;
            let reproject = matches!(value.change, PublicationChange::Reproject { .. });
            if reproject != (old.kind != desired.kind || old.link_target != desired.link_target)
                || (reproject
                    && (old.kind == crate::EntryKind::File
                        || desired.kind == crate::EntryKind::File))
            {
                return Err(CatalogError::Conflict);
            }
        }
        if let Some(old) =
            sql::occurrence(tx, &value.mount_id, desired.parent, &desired.entry_id).await?
            && expected.map(|v| v.occurrence_id.0) != Some(old.occurrence_id as u64)
            && !(desired.kind == crate::EntryKind::GenerationLink
                && replace == Some(sql::snapshot(&old)?.stamp()))
        {
            return Err(CatalogError::Conflict);
        }
        let destination = target(
            tx,
            &value.mount_id,
            desired.parent,
            &desired.name,
            expected.map(|v| v.occurrence_id),
            replace,
        )
        .await?;
        if let Some(destination) = destination {
            if desired.kind == crate::EntryKind::GenerationLink {
                if destination.kind != crate::generation::DIRECTORY
                    || destination.bound_entry_id.as_ref() != Some(&desired.entry_id)
                {
                    return Err(CatalogError::Conflict);
                }
            } else {
                crate::generation::writable(&destination)?;
            }
        }
    } else if let PublicationChange::Remove { expected } = &value.change {
        let row = checked(tx, &value.mount_id, *expected).await?;
        crate::generation::writable(&row)?;
        if row.reserved || row.live_name.is_none() || expected.occurrence_id == OccurrenceId::ROOT {
            return Err(CatalogError::Conflict);
        }
    }
    Ok(())
}

// Also used by the legacy unstaged callback, so a previously prepared intent
// cannot bypass an overlay created before that callback eventually arrives.
async fn overlay_guard(tx: &DatabaseTransaction, value: &PublicationIntent) -> CatalogResult<()> {
    if let Some((expected, desired, replace)) = placement(&value.change) {
        for stamp in [expected, replace].into_iter().flatten() {
            staging::guard_entry(tx, &value.mount_id, stamp.occurrence_id).await?;
        }
        let chain = graph::ancestors(tx, &value.mount_id, desired.parent).await?;
        if staging::subtree_barrier(tx, &value.mount_id, &chain).await?
            || staging::blocks(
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
    } else if let PublicationChange::Remove { expected } = &value.change {
        staging::guard_entry(tx, &value.mount_id, expected.occurrence_id).await?;
    }
    Ok(())
}

pub(crate) async fn prepare_in_transaction(
    tx: &DatabaseTransaction,
    value: &PublicationIntent,
) -> CatalogResult<PendingPublication> {
    sql::uuid(&value.operation_id)?;
    sql::uuid(&value.mount_id)?;
    sql::uuid(&value.cursor.epoch)?;
    let payload = sql::encode(value)?;
    if let Some(old) =
        intent::Entity::find_by_id((value.mount_id.clone(), value.operation_id.clone()))
            .one(tx)
            .await?
    {
        if old.payload != payload {
            return Err(CatalogError::Conflict);
        }
        return pending(old);
    }
    let mount = sql::mount(tx, &value.mount_id).await?;
    let current = graph::cursor(tx, &sql::space(&mount)).await?;
    if value.cursor.epoch != mount.epoch
        || value.cursor.epoch != current.epoch
        || value.cursor.through < mount.through as u64
        || value.cursor.through > current.through
    {
        return Err(CatalogError::Conflict);
    }
    preconditions(tx, value).await?;
    overlay_guard(tx, value).await?;
    let (source, parent, name) = if let Some((expected, desired, _)) = placement(&value.change) {
        let parent = sql::entry(tx, &value.mount_id, desired.parent).await?;
        if desired.kind == crate::EntryKind::GenerationLink {
            crate::generation::validate_intent(tx, value).await?;
            crate::generation::desired_current(tx, &value.mount_id, desired).await?;
        } else {
            let graph = graph::edge(
                tx,
                &sql::space(&mount),
                &parent.canonical_item_id,
                &desired.entry_id,
            )
            .await?
            .ok_or(CatalogError::Conflict)?;
            if graph::desired(tx, &mount, &parent, &graph).await? != *desired {
                return Err(CatalogError::Conflict);
            }
        }
        (
            expected
                .map(|v| sql::number(v.occurrence_id.0))
                .transpose()?,
            parent.occurrence_id,
            desired.name.clone(),
        )
    } else if let PublicationChange::Remove { expected } = &value.change {
        let row = sql::entry(tx, &value.mount_id, expected.occurrence_id).await?;
        if !staging::removal_allowed(tx, &mount, &row).await? {
            return Err(CatalogError::Conflict);
        }
        (Some(row.occurrence_id), row.parent, row.name)
    } else {
        return Err(CatalogError::Schema);
    };
    let conflict = Condition::any().add(
        Condition::all()
            .add(intent::Column::TargetParent.eq(parent))
            .add(intent::Column::TargetName.eq(&name)),
    );
    let conflict = if let Some(source) = source {
        conflict.add(intent::Column::SourceOccurrenceId.eq(source))
    } else {
        conflict
    };
    if intent::Entity::find()
        .filter(intent::Column::MountId.eq(&value.mount_id))
        .filter(intent::Column::Settled.eq(false))
        .filter(intent::Column::SupersededBy.is_null())
        .filter(conflict)
        .one(tx)
        .await?
        .is_some()
    {
        return Err(CatalogError::Conflict);
    }
    let slots = staging::pending_slots(tx, value).await?;
    capacity(tx, &value.mount_id, slots).await?;
    let model = intent::ActiveModel {
        mount_id: Set(value.mount_id.clone()),
        operation_id: Set(value.operation_id.clone()),
        epoch: Set(value.cursor.epoch.clone()),
        through: Set(sql::number(value.cursor.through)?),
        source_occurrence_id: Set(source),
        target_parent: Set(parent),
        target_name: Set(name),
        settled: Set(false),
        pending_slots: Set(slots as i32),
        superseded_by: Set(None),
        payload: Set(payload),
        receipt: Set(None),
        abandonment: Set(None),
    };
    intent::Entity::insert(model).exec(tx).await?;
    Ok(PendingPublication {
        intent: value.clone(),
        receipt: None,
        abandonment: None,
        superseded: None,
    })
}

impl CatalogStore {
    /// Durable preparation returns before `weft-mount-publisher` issues a syscall. It never marks
    /// OS visibility or the graph journal cursor as applied.
    pub async fn prepare(&self, value: &PublicationIntent) -> CatalogResult<PendingPublication> {
        let tx = self.begin().await?;
        let result = prepare_in_transaction(&tx, value).await;
        sql::finish(tx, result).await
    }

    /// `weft-mount-publisher` must first drain the obsolete syscall/callback and reconcile the
    /// actual OS namespace to the replacement's exact catalog preconditions.
    /// This reserves a fresh successor; it does not claim either syscall was
    /// applied. The entire chain blocks the cursor until a real successor
    /// callback commits. Late callbacks for the obsolete operation conflict.
    pub async fn supersede(
        &self,
        original: &PublicationIntent,
        replacement: &PublicationIntent,
    ) -> CatalogResult<PendingPublication> {
        sql::uuid(&original.operation_id)?;
        sql::uuid(&original.mount_id)?;
        sql::uuid(&original.cursor.epoch)?;
        if original.mount_id != replacement.mount_id
            || original.cursor.epoch != replacement.cursor.epoch
            || original.operation_id == replacement.operation_id
            || replacement.cursor.through < original.cursor.through
            || !same_subject(&original.change, &replacement.change)
        {
            return Err(CatalogError::Conflict);
        }
        let tx = self.begin().await?;
        let result = async {
            let row = intent::Entity::find_by_id((
                original.mount_id.clone(),
                original.operation_id.clone(),
            ))
            .one(&tx)
            .await?
            .ok_or(CatalogError::Conflict)?;
            if row.payload != sql::encode(original)? {
                return Err(CatalogError::Conflict);
            }
            if let Some(successor) = row.superseded_by {
                if successor != replacement.operation_id {
                    return Err(CatalogError::Conflict);
                }
                return prepare_in_transaction(&tx, replacement).await;
            }
            if row.settled
                || intent::Entity::find_by_id((
                    replacement.mount_id.clone(),
                    replacement.operation_id.clone(),
                ))
                .one(&tx)
                .await?
                .is_some()
            {
                return Err(CatalogError::Conflict);
            }
            let staged = staging::superseding(&tx, original).await?;
            // Legacy intents require stale preconditions. Staged reservations
            // can also be reconciled before first visibility, or by a genuine
            // reverse callback. Neither case invents an applied receipt.
            if !staged {
                match preconditions(&tx, original).await {
                    Err(
                        CatalogError::Conflict
                        | CatalogError::NotFound
                        | CatalogError::NotDirectory,
                    ) => {}
                    Err(error) => return Err(error),
                    Ok(()) => return Err(CatalogError::Conflict),
                }
            }
            intent::Entity::update_many()
                .col_expr(
                    intent::Column::SupersededBy,
                    Expr::val(replacement.operation_id.clone()),
                )
                .filter(intent::Column::MountId.eq(&original.mount_id))
                .filter(intent::Column::OperationId.eq(&original.operation_id))
                .exec(&tx)
                .await?;
            let pending = prepare_in_transaction(&tx, replacement).await?;
            if staged {
                // No gap in which lazy lookup can realize the successor edge.
                staging::prepare_in_transaction(&tx, replacement).await?;
            }
            Ok(pending)
        }
        .await;
        sql::finish(tx, result).await
    }

    /// The real OS callback calls this; a successful syscall return alone must
    /// not call it. Retries return the exact durable receipt without graph echo.
    pub async fn apply(&self, mount: &str, operation: &str) -> CatalogResult<PublicationReceipt> {
        sql::uuid(mount)?;
        sql::uuid(operation)?;
        let tx = self.begin().await?;
        let result = async {
            if staging::exists(&tx, mount, operation).await? {
                return Err(CatalogError::Conflict);
            }
            let row = intent::Entity::find_by_id((mount.to_owned(), operation.to_owned()))
                .one(&tx)
                .await?
                .ok_or(CatalogError::NotFound)?;
            if row.superseded_by.is_some() || row.abandonment.is_some() {
                return Err(CatalogError::Conflict);
            }
            if let Some(receipt) = row.receipt {
                return sql::decode(&receipt);
            }
            let value: PublicationIntent = sql::decode(&row.payload)?;
            if placement(&value.change)
                .is_some_and(|(_, desired, _)| desired.kind == crate::EntryKind::GenerationLink)
            {
                return Err(CatalogError::Conflict);
            }
            preconditions(&tx, &value).await?;
            overlay_guard(&tx, &value).await?;
            if staging::pending_slots(&tx, &value).await? != 1 {
                return Err(CatalogError::Conflict);
            }
            staging::graph_current(&tx, &value).await?;
            let (occurrence_id, revision) = match &value.change {
                PublicationChange::Reproject { .. } => return Err(CatalogError::Conflict),
                PublicationChange::Remove { expected } => (
                    expected.occurrence_id,
                    hide(&tx, mount, expected.occurrence_id).await?,
                ),
                PublicationChange::Put {
                    expected,
                    desired,
                    replace,
                } => {
                    if let Some(target) = replace {
                        hide(&tx, mount, target.occurrence_id).await?;
                    }
                    let entry =
                        put(&tx, mount, expected.map(|v| v.occurrence_id), desired, true).await?;
                    (entry.occurrence_id, entry.revision)
                }
            };
            let applied = sql::entry(&tx, mount, occurrence_id).await?;
            record_receipt(
                &tx,
                mount,
                operation,
                occurrence_id,
                crate::FileId(applied.file_id as u64),
                revision,
            )
            .await
        }
        .await;
        sql::finish(tx, result).await
    }

    pub async fn publication(
        &self,
        mount: &str,
        operation: &str,
    ) -> CatalogResult<Option<PendingPublication>> {
        sql::uuid(mount)?;
        sql::uuid(operation)?;
        intent::Entity::find_by_id((mount.to_owned(), operation.to_owned()))
            .one(self.read_connection()?)
            .await?
            .map(pending)
            .transpose()
    }

    pub async fn pending(
        &self,
        mount: &str,
        after: &str,
        limit: u32,
    ) -> CatalogResult<Vec<PendingPublication>> {
        sql::uuid(mount)?;
        if !after.is_empty() {
            sql::uuid(after)?;
        }
        if !(1..=MAX_PAGE).contains(&limit) {
            return Err(CatalogError::Invalid);
        }
        intent::Entity::find()
            .filter(intent::Column::MountId.eq(mount))
            .filter(intent::Column::Settled.eq(false))
            .filter(intent::Column::SupersededBy.is_null())
            .filter(intent::Column::OperationId.gt(after))
            .order_by_asc(intent::Column::OperationId)
            .limit(u64::from(limit))
            .all(self.read_connection()?)
            .await?
            .into_iter()
            .map(pending)
            .collect()
    }

    /// Advance only after all prepared callbacks through this position have
    /// durable receipts. Epoch changes require explicit `weft-mount-publisher` reconciliation.
    pub async fn advance_cursor(
        &self,
        mount_id: &str,
        expected: &CatalogCursor,
        next: &CatalogCursor,
    ) -> CatalogResult<()> {
        if expected == next {
            let read_tx = self.attribute_read_snapshot().await?;
            let result = async {
                let row = sql::mount(&read_tx, mount_id).await?;
                let current = graph::cursor(&read_tx, &sql::space(&row)).await?;
                if row.epoch != expected.epoch
                    || row.through as u64 != expected.through
                    || next.epoch != current.epoch
                    || next.through > current.through
                {
                    return Err(CatalogError::Conflict);
                }
                if intent::Entity::find()
                    .filter(intent::Column::MountId.eq(mount_id))
                    .filter(intent::Column::Settled.eq(false))
                    .filter(intent::Column::Through.lte(sql::number(next.through)?))
                    .one(&read_tx)
                    .await?
                    .is_some()
                {
                    return Err(CatalogError::Conflict);
                }
                Ok(())
            }
            .await;
            let _ = read_tx.rollback().await;
            return result;
        }
        let tx = self.begin().await?;
        let result = async {
            let row = sql::mount(&tx, mount_id).await?;
            let current = graph::cursor(&tx, &sql::space(&row)).await?;
            if row.epoch != expected.epoch
                || row.through as u64 != expected.through
                || next.epoch != expected.epoch
                || next.through < expected.through
                || next.epoch != current.epoch
                || next.through > current.through
            {
                return Err(CatalogError::Conflict);
            }
            if intent::Entity::find()
                .filter(intent::Column::MountId.eq(mount_id))
                .filter(intent::Column::Settled.eq(false))
                .filter(intent::Column::Through.lte(sql::number(next.through)?))
                .one(&tx)
                .await?
                .is_some()
            {
                return Err(CatalogError::Conflict);
            }
            mount::Entity::update_many()
                .col_expr(
                    mount::Column::Through,
                    Expr::val(sql::number(next.through)?),
                )
                .filter(mount::Column::MountId.eq(mount_id))
                .exec(&tx)
                .await?;
            Ok(())
        }
        .await;
        sql::finish(tx, result).await
    }
}

pub(crate) fn pending(row: intent::Model) -> CatalogResult<PendingPublication> {
    if (row.receipt.is_some() && row.abandonment.is_some())
        || row.settled != (row.receipt.is_some() || row.abandonment.is_some())
        || !(1..=2).contains(&row.pending_slots)
    {
        return Err(CatalogError::Schema);
    }
    let receipt: Option<PublicationReceipt> =
        row.receipt.as_deref().map(sql::decode).transpose()?;
    let abandonment: Option<crate::AbandonmentReceipt> =
        row.abandonment.as_deref().map(sql::decode).transpose()?;
    let (receipt, abandonment, superseded) = match row.superseded_by {
        Some(replacement_operation_id) => {
            let settled_by = receipt
                .map(crate::PublicationSettlement::Applied)
                .or_else(|| abandonment.map(crate::PublicationSettlement::Abandoned));
            (
                None,
                None,
                Some(SupersededPublication {
                    replacement_operation_id,
                    settled_by,
                }),
            )
        }
        None => {
            if receipt
                .as_ref()
                .is_some_and(|r| r.operation_id != row.operation_id)
                || abandonment
                    .as_ref()
                    .is_some_and(|r| r.operation_id != row.operation_id)
            {
                return Err(CatalogError::Schema);
            }
            (receipt, abandonment, None)
        }
    };
    Ok(PendingPublication {
        intent: sql::decode(&row.payload)?,
        receipt,
        abandonment,
        superseded,
    })
}

pub(crate) async fn record_receipt(
    tx: &DatabaseTransaction,
    mount: &str,
    operation: &str,
    occurrence_id: OccurrenceId,
    file_id: crate::FileId,
    revision: u64,
) -> CatalogResult<PublicationReceipt> {
    let receipt = PublicationReceipt {
        operation_id: operation.into(),
        occurrence_id,
        file_id,
        catalog_revision: revision,
        native_incarnation: sql::entry(tx, mount, occurrence_id)
            .await?
            .native_incarnation as u64,
    };
    intent::Entity::update_many()
        .col_expr(intent::Column::Settled, Expr::val(true))
        .col_expr(intent::Column::Receipt, Expr::val(sql::encode(&receipt)?))
        .filter(intent::Column::MountId.eq(mount))
        .filter(intent::Column::OperationId.eq(operation))
        .exec(tx)
        .await?;
    settle_ancestors(tx, mount, &receipt).await?;
    Ok(receipt)
}

fn same_subject(old: &PublicationChange, new: &PublicationChange) -> bool {
    use PublicationChange::{Put, Remove, Reproject};
    match (old, new) {
        (
            Put {
                expected: None,
                desired: old,
                ..
            },
            Put { desired: new, .. },
        ) => old.entry_id == new.entry_id && old.canonical_item_id == new.canonical_item_id,
        (
            Put {
                expected: Some(old),
                ..
            }
            | Reproject { expected: old, .. }
            | Remove { expected: old },
            Put {
                expected: Some(new),
                ..
            }
            | Reproject { expected: new, .. }
            | Remove { expected: new },
        ) => old.occurrence_id == new.occurrence_id,
        _ => false,
    }
}

async fn settle_ancestors(
    tx: &DatabaseTransaction,
    mount: &str,
    receipt: &PublicationReceipt,
) -> CatalogResult<()> {
    let encoded = sql::encode(receipt)?;
    let mut successor = receipt.operation_id.clone();
    for _ in 0..MAX_PENDING {
        let Some(row) = intent::Entity::find()
            .filter(intent::Column::MountId.eq(mount))
            .filter(intent::Column::SupersededBy.eq(&successor))
            .one(tx)
            .await?
        else {
            return Ok(());
        };
        if row.settled && row.receipt.as_deref() != Some(encoded.as_str()) {
            return Err(CatalogError::Conflict);
        }
        intent::Entity::update_many()
            .col_expr(intent::Column::Settled, Expr::val(true))
            .col_expr(intent::Column::Receipt, Expr::val(encoded.clone()))
            .filter(intent::Column::MountId.eq(mount))
            .filter(intent::Column::OperationId.eq(&row.operation_id))
            .exec(tx)
            .await?;
        successor = row.operation_id;
    }
    Err(CatalogError::Capacity)
}
