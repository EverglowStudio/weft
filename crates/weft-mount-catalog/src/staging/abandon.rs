use super::*;
use crate::{AbandonStaged, AbandonmentReceipt, NamespaceObservation};

async fn eligible(
    tx: &DatabaseTransaction,
    row: &stage::Model,
    state: &State,
    value: &PublicationIntent,
) -> CatalogResult<()> {
    let PublicationChange::Put {
        expected: None,
        desired,
        replace,
    } = &value.change
    else {
        return Err(CatalogError::Conflict);
    };
    if !matches!(
        phase(row)?,
        PublicationStagePhase::Reserved | PublicationStagePhase::Reverted
    ) || state.source.is_some()
        || state.old_temporary.is_some()
        || state.installed.is_some()
    {
        return Err(CatalogError::Conflict);
    }
    let mount = sql::mount(tx, &value.mount_id).await?;
    let current = graph::cursor(tx, &sql::space(&mount)).await?;
    if value.cursor.epoch != mount.epoch
        || current.epoch != mount.epoch
        || value.cursor.through < mount.through as u64
        || value.cursor.through > current.through
        || graph::root(tx, &sql::space(&mount), &mount.root_item_id).await? != mount.epoch
    {
        return Err(CatalogError::Conflict);
    }
    let parent = sql::entry(tx, &value.mount_id, desired.parent).await?;
    if graph::edge(
        tx,
        &sql::space(&mount),
        &parent.canonical_item_id,
        &desired.entry_id,
    )
    .await?
    .is_some()
        || sql::entry(tx, &value.mount_id, state.temporary.occurrence_id)
            .await?
            .live_name
            .is_some()
        || sql::named(
            tx,
            &value.mount_id,
            state.temporary.parent,
            &state.temporary.name,
        )
        .await?
        .is_some()
    {
        return Err(CatalogError::Conflict);
    }
    publication::target(
        tx,
        &value.mount_id,
        desired.parent,
        &desired.name,
        None,
        *replace,
    )
    .await?;
    Ok(())
}

fn observations(request: &AbandonStaged, state: &State) -> CatalogResult<()> {
    let PublicationChange::Put { desired, .. } = &request.intent.change else {
        return Err(CatalogError::Conflict);
    };
    if request.temporary
        != (NamespaceObservation::Missing {
            parent: state.temporary.parent,
            name: state.temporary.name.clone(),
        })
    {
        return Err(CatalogError::Conflict);
    }
    let destination = match &state.destination {
        Some(value) => NamespaceObservation::Present {
            parent: value.parent,
            name: value.name.clone(),
            file_id: value.file_id,
            kind: value.kind,
        },
        None => NamespaceObservation::Missing {
            parent: desired.parent,
            name: desired.name.clone(),
        },
    };
    if request.destination != destination {
        return Err(CatalogError::Conflict);
    }
    Ok(())
}

async fn settle(
    tx: &DatabaseTransaction,
    row: &mut stage::Model,
    state: &State,
    receipt: &AbandonmentReceipt,
) -> CatalogResult<()> {
    intent::Entity::update_many()
        .col_expr(intent::Column::Settled, Expr::val(true))
        .col_expr(
            intent::Column::Abandonment,
            Expr::val(sql::encode(receipt)?),
        )
        .filter(intent::Column::MountId.eq(&row.mount_id))
        .filter(intent::Column::OperationId.eq(&row.operation_id))
        .filter(intent::Column::Receipt.is_null())
        .exec(tx)
        .await?;
    // The stage remains Reserved/Reverted for superseded ancestors, whose own
    // outcome is queried through the tagged successor settlement, not a receipt.
    let ancestor = row.operation_id != receipt.operation_id;
    let final_phase = if ancestor {
        row.phase.clone()
    } else {
        "abandoned".into()
    };
    write_state(tx, row, state, &final_phase, false).await
}

impl CatalogStore {
    /// `weft-mount-publisher` must first stop admission, join issued syscalls and sealed callbacks,
    /// then inspect these exact paths relative to actual mounted directory FDs.
    /// SQL rechecks catalog/graph facts; it does not attest to kernel state.
    pub async fn abandon_staged(
        &self,
        request: &AbandonStaged,
    ) -> CatalogResult<AbandonmentReceipt> {
        sql::uuid(&request.session_id)?;
        sql::uuid(&request.intent.mount_id)?;
        sql::uuid(&request.intent.operation_id)?;
        let payload = sql::encode(request)?;
        let scope = sql::encode(&("abandon", &request.intent.mount_id))?;
        let tx = self.begin().await?;
        let result = async {
            if let Some(saved) =
                sql::saved(&tx, &scope, &request.intent.operation_id, &payload).await?
            {
                return Ok(saved);
            }
            let original = intent::Entity::find_by_id((
                request.intent.mount_id.clone(),
                request.intent.operation_id.clone(),
            ))
            .one(&tx)
            .await?
            .ok_or(CatalogError::NotFound)?;
            if original.payload != sql::encode(&request.intent)?
                || original.settled
                || original.superseded_by.is_some()
            {
                return Err(CatalogError::Conflict);
            }
            let mut row = stage::Entity::find_by_id((
                request.intent.mount_id.clone(),
                request.intent.operation_id.clone(),
            ))
            .one(&tx)
            .await?
            .ok_or(CatalogError::Conflict)?;
            let state: State = sql::decode(&row.state)?;
            eligible(&tx, &row, &state, &request.intent).await?;
            observations(request, &state)?;
            let receipt = AbandonmentReceipt {
                operation_id: request.intent.operation_id.clone(),
                session_id: request.session_id.clone(),
                step: request.step,
                catalog_revision: sql::revision(&tx).await?,
            };
            settle(&tx, &mut row, &state, &receipt).await?;
            let PublicationChange::Put {
                desired: subject, ..
            } = &request.intent.change
            else {
                return Err(CatalogError::Schema);
            };
            let mut successor = request.intent.operation_id.clone();
            let mut ended = false;
            for _ in 0..publication::MAX_PENDING {
                let Some(parent) = intent::Entity::find()
                    .filter(intent::Column::MountId.eq(&request.intent.mount_id))
                    .filter(intent::Column::SupersededBy.eq(&successor))
                    .one(&tx)
                    .await?
                else {
                    ended = true;
                    break;
                };
                if parent.settled {
                    return Err(CatalogError::Conflict);
                }
                let value: PublicationIntent = sql::decode(&parent.payload)?;
                let PublicationChange::Put {
                    expected: None,
                    desired,
                    ..
                } = &value.change
                else {
                    return Err(CatalogError::Conflict);
                };
                if desired.entry_id != subject.entry_id
                    || desired.canonical_item_id != subject.canonical_item_id
                {
                    return Err(CatalogError::Conflict);
                }
                let mut ancestor =
                    stage::Entity::find_by_id((row.mount_id.clone(), parent.operation_id.clone()))
                        .one(&tx)
                        .await?
                        .ok_or(CatalogError::Conflict)?;
                let state: State = sql::decode(&ancestor.state)?;
                eligible(&tx, &ancestor, &state, &value).await?;
                settle(&tx, &mut ancestor, &state, &receipt).await?;
                successor = parent.operation_id;
            }
            if !ended {
                return Err(CatalogError::Capacity);
            }
            sql::save(&tx, &scope, &request.intent.operation_id, payload, &receipt).await?;
            Ok(receipt)
        }
        .await;
        sql::finish(tx, result).await
    }
}
