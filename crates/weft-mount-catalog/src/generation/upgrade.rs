//! Normalize v8 generation activations inside the existing mount's open transaction.
use crate::{
    CatalogError, CatalogResult, Entry, EntryKind, GenerationPublication, PublicationCallback,
    entities::{attributes, entry, generation_publication, stage},
    generation_target, sql,
    staging::State,
};
use sea_orm::{
    ColumnTrait, DatabaseTransaction, EntityTrait, QueryFilter, QueryOrder, QuerySelect,
    sea_query::Expr,
};

fn check_target(target: Option<&str>, canonical: &str) -> CatalogResult<()> {
    if target.and_then(generation_target).as_deref() != Some(canonical) {
        return Err(CatalogError::Schema);
    }
    Ok(())
}

async fn upgrade_entries(tx: &DatabaseTransaction, mount: &str) -> CatalogResult<()> {
    let mut after = 0;
    loop {
        // Retired activations need their original native identity too. They may
        // outlive the generation header, so do not look up or follow the target.
        let rows = entry::Entity::find()
            .filter(entry::Column::MountId.eq(mount))
            .filter(entry::Column::Kind.eq("generation_link"))
            .filter(entry::Column::OccurrenceId.gt(after))
            .order_by_asc(entry::Column::OccurrenceId)
            .limit(u64::from(crate::MAX_PAGE))
            .select_only()
            .columns([
                entry::Column::OccurrenceId,
                entry::Column::FileId,
                entry::Column::CanonicalItemId,
                entry::Column::LinkTarget,
            ])
            .into_tuple::<(i64, i64, String, Option<String>)>()
            .all(tx)
            .await?;
        let Some(last) = rows.last() else {
            return Ok(());
        };
        after = last.0;
        for (_, _, canonical, target) in &rows {
            check_target(target.as_deref(), canonical)?;
        }
        attributes::Entity::update_many()
            .col_expr(attributes::Column::Mode, Expr::val(0o755))
            .filter(attributes::Column::MountId.eq(mount))
            .filter(attributes::Column::Mode.eq(0o777))
            .filter(attributes::Column::FileId.is_in(rows.iter().map(|row| row.1)))
            .exec(tx)
            .await?;
        entry::Entity::update_many()
            .col_expr(entry::Column::Kind, Expr::val(super::DIRECTORY))
            .col_expr(entry::Column::LinkTarget, Expr::val(Option::<String>::None))
            .col_expr(
                entry::Column::GenerationId,
                Expr::col(entry::Column::CanonicalItemId),
            )
            .filter(entry::Column::MountId.eq(mount))
            .filter(entry::Column::OccurrenceId.is_in(rows.iter().map(|row| row.0)))
            .exec(tx)
            .await?;
        if rows.len() < crate::MAX_PAGE as usize {
            return Ok(());
        }
    }
}

fn upgrade_snapshot(entry: &mut Entry) -> CatalogResult<bool> {
    if entry.kind != EntryKind::GenerationLink {
        return Ok(false);
    }
    check_target(entry.link_target.as_deref(), &entry.canonical_item_id)?;
    entry.kind = EntryKind::Directory;
    entry.link_target = None;
    Ok(true)
}

fn upgrade_stage(state: &mut State, phase: &str) -> CatalogResult<bool> {
    // V8 generation switches had one newly reserved slot and optionally
    // replaced the previous activation. They never used the reproject slots.
    let mut changed = upgrade_snapshot(&mut state.temporary)?;
    for entry in [&mut state.destination, &mut state.terminal_entry]
        .into_iter()
        .flatten()
    {
        changed |= upgrade_snapshot(entry)?;
    }
    // First publication still admits replay of Create in Materialized.
    // A materialized refresh must rmdir the real old slot; its Create, like
    // an already-applied rename, remains the original historical callback.
    if phase == "materialized"
        && let Some(PublicationCallback::Create {
            kind, link_target, ..
        }) = &mut state.first
        && *kind == EntryKind::GenerationLink
    {
        check_target(link_target.as_deref(), &state.temporary.canonical_item_id)?;
        if state.destination.is_none() {
            *kind = EntryKind::Directory;
            *link_target = None;
            changed = true;
        }
    }
    Ok(changed)
}

pub(crate) async fn upgrade(tx: &DatabaseTransaction, mount: &str) -> CatalogResult<()> {
    upgrade_entries(tx, mount).await?;
    // A v8 Installed switch is already Applied in staging and has an intent
    // receipt, but the publisher can still replay its rename and settle it.
    let pending = generation_publication::Entity::find()
        .filter(generation_publication::Column::MountId.eq(mount))
        .filter(generation_publication::Column::Phase.is_in(["prepared", "issued", "installed"]))
        .all(tx)
        .await?;
    for group in pending {
        let key = (mount.to_owned(), group.operation_id.clone());
        let row = stage::Entity::find_by_id(key)
            .one(tx)
            .await?
            .ok_or(CatalogError::Schema)?;
        let mut state = sql::decode(&row.state)?;
        if upgrade_stage(&mut state, &row.phase)? {
            stage::Entity::update_many()
                .col_expr(stage::Column::State, Expr::val(sql::encode(&state)?))
                .filter(stage::Column::MountId.eq(mount))
                .filter(stage::Column::OperationId.eq(&group.operation_id))
                .exec(tx)
                .await?;
        }
        let mut value: GenerationPublication = sql::decode(&group.state)?;
        if let Some(previous) = &mut value.previous
            && upgrade_snapshot(previous)?
        {
            generation_publication::Entity::update_many()
                .col_expr(
                    generation_publication::Column::State,
                    Expr::val(sql::encode(&value)?),
                )
                .filter(generation_publication::Column::MountId.eq(mount))
                .filter(generation_publication::Column::OperationId.eq(&group.operation_id))
                .exec(tx)
                .await?;
        }
    }
    Ok(())
}
