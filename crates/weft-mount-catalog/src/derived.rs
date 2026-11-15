//! Durable retained inputs. Product reads run after these short transactions.
mod read;
mod realize;

use crate::{
    CatalogError, CatalogResult, CatalogStore, DerivedBinding, DerivedGeneration, DerivedMount,
    DerivedPhase, DerivedPlan, DirectorySource, GenerationPublication, GenerationRootRef,
    OccurrenceId,
    entities::{derived, derived_node, entry, generation, generation_publication},
    graph, names, sql,
};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait, IntoActiveModel, QueryFilter,
    QueryOrder, QuerySelect, Set, sea_query::Expr,
};
use weft_storage::Store;

// JSON byte arrays need at most four characters per byte. Keep larger plan,
// key and cursor envelopes local; ordinary catalog receipts stay at 16 KiB.
const MAX_PLAN_RECORD_BYTES: usize =
    4 * crate::MAX_DERIVED_PLAN_BYTES + 4 * crate::MAX_DERIVED_KEY_BYTES + 4096;
const MAX_KEY_RECORD_BYTES: usize = 4 * crate::MAX_DERIVED_KEY_BYTES + 256;

fn encode_bounded(value: &impl serde::Serialize, max: usize) -> CatalogResult<String> {
    let encoded = serde_json::to_string(value).map_err(|_| CatalogError::Invalid)?;
    if encoded.len() > max {
        return Err(CatalogError::Capacity);
    }
    Ok(encoded)
}

fn decode_bounded<T: serde::de::DeserializeOwned>(value: &str, max: usize) -> CatalogResult<T> {
    if value.len() > max {
        return Err(CatalogError::Schema);
    }
    serde_json::from_str(value).map_err(|_| CatalogError::Schema)
}

/// At most 32 boundaries with two durable owners each. Retiring counts as one
/// of those two; another preparation waits for its leases and bounded cleanup.
pub const MAX_DERIVED_GENERATIONS: u64 = 64;

fn decode(row: &derived::Model) -> CatalogResult<DerivedGeneration> {
    let plan: DerivedPlan = decode_bounded(&row.plan, MAX_PLAN_RECORD_BYTES)?;
    plan.validate()?;
    Ok(DerivedGeneration {
        boundary_id: row.boundary_id.clone(),
        parent: OccurrenceId(row.parent as u64),
        name: row.name.clone(),
        binding: DerivedBinding {
            generation_id: row.generation_id.clone(),
            input: sql::decode(&row.input)?,
            plan,
        },
        phase: match row.phase.as_str() {
            "preparing" => DerivedPhase::Preparing,
            "ready" => DerivedPhase::Ready,
            "current" => DerivedPhase::Current,
            "retiring" => DerivedPhase::Retiring,
            "released" => DerivedPhase::Released,
            _ => return Err(CatalogError::Schema),
        },
        dirty: crate::CatalogCursor {
            epoch: row.dirty_epoch.clone(),
            through: row.dirty_head as u64,
        },
    })
}

async fn load(db: &impl ConnectionTrait, mount: &str, id: &str) -> CatalogResult<derived::Model> {
    derived::Entity::find_by_id((mount.to_owned(), id.to_owned()))
        .one(db)
        .await?
        .ok_or(CatalogError::StaleDirectory)
}

async fn source(
    db: &impl ConnectionTrait,
    mount: &str,
    row: &entry::Model,
) -> CatalogResult<DirectorySource> {
    if row.kind == crate::generation::DIRECTORY {
        // The materialized preimage (or the detached private rename target)
        // has no membership in its own physical directory.
        return Ok(DirectorySource::Current);
    }
    let Some(generation_id) = &row.generation_id else {
        return Ok(DirectorySource::Current);
    };
    let Some(header) = derived::Entity::find_by_id((mount.to_owned(), generation_id.clone()))
        .one(db)
        .await?
    else {
        // Frozen roots retain their existing path. A retired lazy root has no
        // generation header and must not be interpreted as authoritative data.
        if generation::Entity::find_by_id((mount.to_owned(), generation_id.clone()))
            .one(db)
            .await?
            .is_none()
        {
            return Err(CatalogError::StaleDirectory);
        }
        return Ok(DirectorySource::Current);
    };
    if matches!(header.phase.as_str(), "preparing" | "released") {
        return Err(CatalogError::StaleDirectory);
    }
    let node = derived_node::Entity::find_by_id((mount.to_owned(), row.occurrence_id))
        .one(db)
        .await?
        .ok_or(CatalogError::Schema)?;
    if node.generation_id != *generation_id {
        return Err(CatalogError::Schema);
    }
    Ok(DirectorySource::Derived {
        binding: decode(&header)?.binding,
        directory: decode_bounded(
            node.directory.as_deref().ok_or(CatalogError::Schema)?,
            MAX_KEY_RECORD_BYTES,
        )?,
    })
}

async fn view(
    db: &impl ConnectionTrait,
    mount: &str,
    id: OccurrenceId,
    activation: Option<&str>,
) -> CatalogResult<(entry::Model, DirectorySource)> {
    let row = sql::entry(db, mount, id).await?;
    let contents = crate::generation::contents(db, mount, &row, activation).await?;
    let backing = if contents == id {
        row
    } else {
        sql::entry(db, mount, contents).await?
    };
    let source = source(db, mount, &backing).await?;
    Ok((backing, source))
}

impl CatalogStore {
    pub async fn directory_source(
        &self,
        mount: &str,
        id: OccurrenceId,
    ) -> CatalogResult<DirectorySource> {
        self.directory_source_with_generation(mount, id, None).await
    }

    pub async fn directory_source_with_generation(
        &self,
        mount: &str,
        id: OccurrenceId,
        activation: Option<&str>,
    ) -> CatalogResult<DirectorySource> {
        Ok(self.directory_view(mount, id, activation).await?.1)
    }

    pub(crate) async fn directory_view(
        &self,
        mount: &str,
        id: OccurrenceId,
        activation: Option<&str>,
    ) -> CatalogResult<(OccurrenceId, DirectorySource)> {
        let tx = self.begin().await?;
        let result = view(&tx, mount, id, activation)
            .await
            .map(|(row, source)| (OccurrenceId(row.occurrence_id as u64), source));
        sql::finish(tx, result).await
    }

    /// Retain and record the candidate atomically. The host holds CAS-use for
    /// this operation. No query adapter, Owner call or OS work runs in the tx.
    pub async fn begin_derived(
        &self,
        mount: &str,
        request: &DerivedMount,
    ) -> CatalogResult<DerivedGeneration> {
        request.plan.validate()?;
        sql::uuid(&request.boundary_id)?;
        if names::normalize_name(&request.name)? != request.name {
            return Err(CatalogError::Invalid);
        }
        let tx = self.begin().await?;
        let result = async {
            let config = sql::mount(&tx, mount).await?;
            let parent = sql::entry(&tx, mount, request.parent).await?;
            crate::generation::writable(&parent)?;
            graph::ancestors(&tx, mount, request.parent).await?;
            let rows = derived::Entity::find()
                .filter(derived::Column::MountId.eq(mount))
                .limit(MAX_DERIVED_GENERATIONS + 1)
                .all(&tx)
                .await?;
            if rows.len() as u64 >= MAX_DERIVED_GENERATIONS {
                return Err(CatalogError::Capacity);
            }
            let same: Vec<_> = rows
                .iter()
                .filter(|r| r.boundary_id == request.boundary_id)
                .collect();
            if same.iter().any(|r| r.phase != "current") {
                return Err(CatalogError::Conflict);
            }
            if same.is_empty()
                && rows
                    .iter()
                    .map(|r| &r.boundary_id)
                    .collect::<std::collections::BTreeSet<_>>()
                    .len()
                    >= 32
            {
                return Err(CatalogError::Capacity);
            }
            for current in same {
                let old = decode(current)?;
                if old.parent != request.parent
                    || old.name != request.name
                    || old.binding.plan.root != request.plan.root
                    || old.binding.plan.format != request.plan.format
                {
                    return Err(CatalogError::Conflict);
                }
            }
            let id = uuid::Uuid::new_v4().to_string();
            let input =
                Store::item_retain_current_in_transaction(&tx, &sql::space(&config), &id).await?;
            let row = derived::Model {
                mount_id: mount.into(),
                generation_id: id,
                boundary_id: request.boundary_id.clone(),
                parent: sql::number(request.parent.0)?,
                name: request.name.clone(),
                phase: "preparing".into(),
                dirty_epoch: input.version.epoch.clone(),
                dirty_head: sql::number(input.version.change_head)?,
                input: sql::encode(&input)?,
                plan: encode_bounded(&request.plan, MAX_PLAN_RECORD_BYTES)?,
            };
            derived::Entity::insert(row.clone().into_active_model())
                .exec(&tx)
                .await?;
            decode(&row)
        }
        .await;
        sql::finish(tx, result).await
    }

    /// Persist only the bounded prepared plan and one lazy root.
    pub async fn complete_derived(
        &self,
        mount: &str,
        binding: &DerivedBinding,
        plan: &DerivedPlan,
    ) -> CatalogResult<GenerationRootRef> {
        plan.validate()?;
        if plan.digest != binding.plan.digest
            || plan.root != binding.plan.root
            || plan.format != binding.plan.format
        {
            return Err(CatalogError::Conflict);
        }
        let tx = self.begin().await?;
        let result = async {
            let row = load(&tx, mount, &binding.generation_id).await?;
            if row.phase != "preparing" || decode(&row)?.binding != *binding {
                return Err(CatalogError::Conflict);
            }
            let root = realize::root(&tx, &row, plan).await?;
            // Model conversion marks fields Unchanged; explicitly persist both
            // the prepared plan and Ready before publication can admit it.
            let mut row = row.into_active_model();
            row.plan = Set(encode_bounded(plan, MAX_PLAN_RECORD_BYTES)?);
            row.phase = Set("ready".into());
            derived::Entity::update(row).exec(&tx).await?;
            Ok(root)
        }
        .await;
        sql::finish(tx, result).await
    }

    pub async fn derived_generations(&self, mount: &str) -> CatalogResult<Vec<DerivedGeneration>> {
        let rows = derived::Entity::find()
            .filter(derived::Column::MountId.eq(mount))
            .order_by_asc(derived::Column::BoundaryId)
            .order_by_asc(derived::Column::GenerationId)
            .limit(MAX_DERIVED_GENERATIONS + 1)
            .all(&self.connection)
            .await?;
        if rows.len() as u64 > MAX_DERIVED_GENERATIONS {
            return Err(CatalogError::Schema);
        }
        rows.iter().map(decode).collect()
    }

    /// Changes advance only this dirty head; they never retarget a reader.
    pub async fn dirty_derived(&self, mount: &str) -> CatalogResult<()> {
        let tx = self.begin().await?;
        let result = async {
            let config = sql::mount(&tx, mount).await?;
            let head = graph::cursor(&tx, &sql::space(&config)).await?;
            derived::Entity::update_many()
                .col_expr(derived::Column::DirtyEpoch, Expr::val(head.epoch))
                .col_expr(
                    derived::Column::DirtyHead,
                    Expr::val(sql::number(head.through)?),
                )
                .filter(derived::Column::MountId.eq(mount))
                .filter(derived::Column::Phase.eq("current"))
                .exec(&tx)
                .await?;
            Ok(())
        }
        .await;
        sql::finish(tx, result).await
    }

    /// Release only an unissued failed preparation or a settled, drained old
    /// generation. The host must hold its admission barrier and CAS-use guard.
    /// Issued/Installed are recovered by the real publisher, never by this API.
    pub async fn release_derived(&self, mount: &str, id: &str) -> CatalogResult<()> {
        let tx = self.begin().await?;
        let result = async {
            let row = load(&tx, mount, id).await?;
            if row.phase == "released" {
                return Ok(());
            }
            if row.phase == "current" {
                return Err(CatalogError::Conflict);
            }
            let publications = generation_publication::Entity::find()
                .filter(generation_publication::Column::MountId.eq(mount))
                .filter(generation_publication::Column::GenerationId.eq(id))
                .limit(2)
                .all(&tx)
                .await?;
            if row.phase != "retiring" && !publications.is_empty()
                || publications.iter().any(|p| p.phase != "settled")
            {
                return Err(CatalogError::Conflict);
            }
            let input = decode(&row)?.binding.input;
            Store::item_release_retained_in_transaction(&tx, &input).await?;
            derived::Entity::update_many()
                .col_expr(derived::Column::Phase, Expr::val("released"))
                .filter(derived::Column::MountId.eq(mount))
                .filter(derived::Column::GenerationId.eq(id))
                .exec(&tx)
                .await?;
            Ok(())
        }
        .await;
        sql::finish(tx, result).await
    }

    /// Bounded metadata retirement. File rows remain immutable, budgeted
    /// tombstones for native readers; no retained input or directory key remains.
    pub async fn prune_derived(&self, mount: &str) -> CatalogResult<bool> {
        let tx = self.begin().await?;
        let result = async {
            let config = sql::mount(&tx, mount).await?;
            let mut more = false;
            if let Some(row) = derived::Entity::find()
                .filter(derived::Column::MountId.eq(mount))
                .filter(derived::Column::Phase.eq("released"))
                .order_by_asc(derived::Column::GenerationId)
                .one(&tx)
                .await?
            {
                prune_generation(&tx, &row).await?;
                more = true;
            }
            let pruned = Store::item_prune_retained_in_transaction(
                &tx,
                &sql::space(&config),
                crate::MAX_PAGE,
            )
            .await?;
            Ok(more || pruned.has_more)
        }
        .await;
        sql::finish(tx, result).await
    }

    /// End only this owned publication attempt's exact, unpublished candidate.
    /// Any durable intent belongs to publisher recovery, even after an error.
    /// False preserves that lifecycle; a read/commit error never proves absence.
    pub async fn discard_derived_candidate(
        &self,
        candidate: &GenerationRootRef,
    ) -> CatalogResult<bool> {
        let tx = self.begin().await?;
        let result = async {
            let mount = &candidate.mount_id;
            let row = load(&tx, mount, &candidate.generation_id).await?;
            if row.phase != "ready"
                || generation_publication::Entity::find()
                    .filter(generation_publication::Column::MountId.eq(mount))
                    .filter(
                        generation_publication::Column::GenerationId.eq(&candidate.generation_id),
                    )
                    .one(&tx)
                    .await?
                    .is_some()
            {
                return Ok(false);
            }
            let root =
                generation::Entity::find_by_id((mount.clone(), candidate.generation_id.clone()))
                    .one(&tx)
                    .await?
                    .ok_or(CatalogError::Schema)?;
            if crate::generation::root_ref(&tx, root).await? != *candidate {
                return Err(CatalogError::Conflict);
            }
            Store::item_release_retained_in_transaction(&tx, &decode(&row)?.binding.input).await?;
            derived::Entity::update_many()
                .col_expr(derived::Column::Phase, Expr::val("released"))
                .filter(derived::Column::MountId.eq(mount))
                .filter(derived::Column::GenerationId.eq(&candidate.generation_id))
                .exec(&tx)
                .await?;
            // An owned first publish exposes no root before admission. Its one
            // node fits this same bounded prune and cannot block an immediate retry.
            prune_generation(&tx, &row).await?;
            Ok(true)
        }
        .await;
        sql::finish(tx, result).await
    }
}

async fn prune_generation(tx: &DatabaseTransaction, row: &derived::Model) -> CatalogResult<()> {
    let mount = &row.mount_id;
    let nodes = derived_node::Entity::find()
        .filter(derived_node::Column::MountId.eq(mount))
        .filter(derived_node::Column::GenerationId.eq(&row.generation_id))
        .order_by_asc(derived_node::Column::OccurrenceId)
        .limit(crate::MAX_PAGE as u64)
        .all(tx)
        .await?;
    for node in &nodes {
        entry::Entity::update_many()
            .col_expr(entry::Column::LiveName, Expr::val(Option::<String>::None))
            .filter(entry::Column::MountId.eq(mount))
            .filter(entry::Column::OccurrenceId.eq(node.occurrence_id))
            .exec(tx)
            .await?;
        derived_node::Entity::delete_by_id((mount.clone(), node.occurrence_id))
            .exec(tx)
            .await?;
    }
    if nodes.len() < crate::MAX_PAGE as usize {
        generation::Entity::delete_by_id((mount.clone(), row.generation_id.clone()))
            .exec(tx)
            .await?;
        derived::Entity::delete_by_id((mount.clone(), row.generation_id.clone()))
            .exec(tx)
            .await?;
    }
    Ok(())
}

/// Called only in the publisher's actual post-syscall settlement transaction.
pub(super) async fn settled(
    tx: &DatabaseTransaction,
    value: &GenerationPublication,
) -> CatalogResult<()> {
    let mount = &value.request.next.mount_id;
    let id = &value.request.next.generation_id;
    let Some(row) = derived::Entity::find_by_id((mount.clone(), id.clone()))
        .one(tx)
        .await?
    else {
        return Ok(());
    };
    if row.phase != "ready" {
        return Err(CatalogError::Conflict);
    }
    if let Some(previous) = &value.previous {
        if let Some(old) =
            derived::Entity::find_by_id((mount.clone(), previous.canonical_item_id.clone()))
                .one(tx)
                .await?
        {
            if old.phase != "current" || old.boundary_id != row.boundary_id {
                return Err(CatalogError::Conflict);
            }
            derived::Entity::update_many()
                .col_expr(derived::Column::Phase, Expr::val("retiring"))
                .filter(derived::Column::MountId.eq(mount))
                .filter(derived::Column::GenerationId.eq(&old.generation_id))
                .exec(tx)
                .await?;
        }
    }
    derived::Entity::update_many()
        .col_expr(derived::Column::Phase, Expr::val("current"))
        .filter(derived::Column::MountId.eq(mount))
        .filter(derived::Column::GenerationId.eq(id))
        .exec(tx)
        .await?;
    Ok(())
}
