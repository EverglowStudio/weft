//! Immutable published views. Product pages are compiled outside catalog transactions.
mod equivalent;
pub(crate) mod live;
pub(crate) mod read;
mod realize;
pub(crate) mod retirement;
pub(crate) mod shared;

use crate::{
    CatalogError, CatalogResult, CatalogStore, DerivedBinding, DerivedBuildDecision,
    DerivedBuildMetrics as BuildMetrics, DerivedBuildObservation, DerivedBuildOutcome,
    DerivedGeneration, DerivedInputVersion, DerivedMount, DerivedPhase, DerivedPlan, DerivedReuse,
    DerivedSnapshot, DirectorySource, GenerationPublication, GenerationRootRef, OccurrenceId,
    entities::{
        derived, entry, generation, generation_publication, mount, vfs_entry, vfs_link_override,
        vfs_reclaim, vfs_slab, vfs_subtree,
    },
    graph, names, sql,
};
use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, DatabaseTransaction, EntityTrait, IntoActiveModel,
    PaginatorTrait, QueryFilter, QueryOrder, QuerySelect, Set,
    sea_query::{Expr, ExprTrait, Order, Query},
};
use std::{collections::BTreeSet, time::Instant};
use weft_storage::{
    Store,
    items::{ItemReadVersion, ItemSpaceKey},
};

// JSON byte arrays need at most four characters per byte. Keep larger plan,
// key and cursor envelopes local; ordinary catalog receipts stay at 16 KiB.
const MAX_PLAN_RECORD_BYTES: usize =
    4 * crate::MAX_DERIVED_PLAN_BYTES + 4 * crate::MAX_DERIVED_KEY_BYTES + 4096;
pub(crate) const MAX_KEY_RECORD_BYTES: usize = 4 * crate::MAX_DERIVED_KEY_BYTES + 256;

#[cfg(test)]
pub(crate) use realize::{MAX_BATCH_ENTRIES, encode_directory_identity_key};

fn view_key(row: &derived::Model) -> u64 {
    let hash = blake3::hash(row.boundary_id.as_bytes());
    u64::from_le_bytes(hash.as_bytes()[..8].try_into().expect("eight digest bytes"))
}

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

/// Shared bound for current, prepared and still-retained immutable generations.
pub const MAX_DERIVED_GENERATIONS: u64 = 64;

pub(crate) fn plan_identity(row: &derived::Model) -> CatalogResult<crate::DerivedPlanIdentity> {
    let plan: DerivedPlan = decode_bounded(&row.plan, MAX_PLAN_RECORD_BYTES)?;
    plan.validate()?;
    Ok(crate::DerivedPlanIdentity {
        format: plan.format,
        digest: plan.digest,
        root: plan.root,
    })
}

fn decode(row: &derived::Model) -> CatalogResult<DerivedGeneration> {
    let plan: DerivedPlan = decode_bounded(&row.plan, MAX_PLAN_RECORD_BYTES)?;
    plan.validate()?;
    Ok(DerivedGeneration {
        boundary_id: row.boundary_id.clone(),
        parent: OccurrenceId(row.parent as u64),
        name: row.name.clone(),
        binding: DerivedBinding {
            generation_id: row.generation_id.clone(),
            input: DerivedInputVersion {
                space: ItemSpaceKey {
                    app_id: row.app_id.clone(),
                    workspace_id: row.workspace_id.clone(),
                },
                version: ItemReadVersion {
                    epoch: row.input_epoch.clone(),
                    change_head: u64::try_from(row.input_head).map_err(|_| CatalogError::Schema)?,
                },
            },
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

async fn guarded_file_key(
    db: &impl ConnectionTrait,
    mount: &str,
    file: i64,
) -> CatalogResult<Option<Vec<u8>>> {
    use crate::entities::derived_identity as identity;
    Ok(identity::Entity::find()
        .filter(identity::Column::MountId.eq(mount))
        .filter(identity::Column::FileId.eq(file))
        .filter(identity::Column::AccessKey.is_not_null())
        .select_only()
        .column(identity::Column::AccessKey)
        .into_tuple::<Vec<u8>>()
        .one(db)
        .await?)
}

async fn checked_previous(
    db: &impl ConnectionTrait,
    candidate: &derived::Model,
    previous: &DerivedBinding,
    allow_digest_change: bool,
) -> CatalogResult<derived::Model> {
    let row = load(db, &candidate.mount_id, &previous.generation_id).await?;
    let proposed = decode(candidate)?.binding;
    if row.phase != "current"
        || row.boundary_id != candidate.boundary_id
        || decode(&row)?.binding != *previous
        || previous.input.space != proposed.input.space
        || previous.input.version.epoch != candidate.input_epoch
        || previous.input.version.change_head > proposed.input.version.change_head
        || (!allow_digest_change && previous.plan.digest != proposed.plan.digest)
        || previous.plan.format != proposed.plan.format
        || previous.plan.root != proposed.plan.root
    {
        return Err(CatalogError::StaleDirectory);
    }
    Ok(row)
}

async fn advance_unchanged(
    tx: &DatabaseTransaction,
    row: derived::Model,
    target: &DerivedInputVersion,
    live: &ItemReadVersion,
    plan: &DerivedPlan,
) -> CatalogResult<()> {
    let head = sql::number(target.version.change_head)?;
    let dirty = std::cmp::max(row.dirty_head, sql::number(live.change_head)?);
    let mut active = row.into_active_model();
    active.input_head = Set(head);
    active.dirty_head = Set(dirty);
    active.plan = Set(encode_bounded(plan, MAX_PLAN_RECORD_BYTES)?);
    derived::Entity::update(active).exec(tx).await?;
    Ok(())
}

async fn check_input(
    tx: &DatabaseTransaction,
    input: &DerivedInputVersion,
    pinned: bool,
) -> CatalogResult<ItemReadVersion> {
    let state = Store::item_state_in_transaction(tx, &input.space).await?;
    let live = ItemReadVersion::from(&state);
    if live != input.version
        && (!pinned
            || !Store::item_can_publish_pinned(tx, &input.space, &input.version, &live).await?)
    {
        return Err(CatalogError::StaleDirectory);
    }
    Ok(live)
}

impl CatalogStore {
    pub async fn derived_root_access_key(
        &self,
        mount: &str,
        id: OccurrenceId,
    ) -> CatalogResult<Option<Vec<u8>>> {
        let inode = sql::number(id.0)?;
        Ok(derived::Entity::find()
            .filter(derived::Column::MountId.eq(mount))
            .filter(derived::Column::RootAccessKey.is_not_null())
            .filter(
                derived::Column::PublicInode
                    .eq(inode)
                    .or(derived::Column::RootInode.eq(inode)),
            )
            .select_only()
            .column(derived::Column::RootAccessKey)
            .into_tuple::<Vec<u8>>()
            .one(self.read_connection()?)
            .await?)
    }

    /// A native file identity retains its access rule across publication and pruning.
    pub async fn derived_access_key(
        &self,
        mount: &str,
        file_id: crate::FileId,
    ) -> CatalogResult<Option<Vec<u8>>> {
        guarded_file_key(self.read_connection()?, mount, sql::number(file_id.0)?).await
    }

    /// Resolve a current, exact product selection before contacting its owner.
    /// Ordinary graph entries continue to use the graph mutation path.
    pub async fn selected_derived_file(
        &self,
        mount: &str,
        expected: crate::EntryStamp,
    ) -> CatalogResult<Option<crate::DerivedFileSelection>> {
        let tx = self.attribute_read_snapshot().await?;
        let result = async {
            let decoded = shared::decode_shared_occurrence(expected.occurrence_id);
            let physical_inode = match decoded {
                Some((_, physical)) => physical,
                None => sql::number(expected.occurrence_id.0)?,
            };
            let Some(row) = vfs_entry::Entity::find_by_id((mount.to_owned(), physical_inode))
                .one(&tx)
                .await?
            else {
                return Ok(None);
            };
            if row.kind != 2 {
                return Err(CatalogError::PermissionDenied);
            }
            if u64::try_from(row.revision).ok() != Some(expected.revision) {
                return Err(CatalogError::Conflict);
            }
            // The same protected member remains read-only through parent retirement.
            if guarded_file_key(&tx, mount, row.file_id).await?.is_some() {
                return Err(CatalogError::PermissionDenied);
            }
            let head = match decoded {
                Some((ordinal, _)) => read::header_by_ordinal(&tx, mount, ordinal).await?,
                None => read::header(&tx, mount, row.generation_sequence).await?,
            };
            head.activation(&tx, mount, None).await?;
            let header = load(&tx, mount, &head.generation_id).await?;
            if decoded.is_some()
                && !shared::is_reachable_in(
                    &tx,
                    mount,
                    header.gen_seq,
                    header.root_inode,
                    row.generation_sequence,
                    row.parent_inode,
                )
                .await?
            {
                return Err(CatalogError::StaleDirectory);
            }
            let generation = decode(&header)?;
            let at_root =
                row.generation_sequence == header.gen_seq && row.parent_inode == header.root_inode;
            let directory = if at_root {
                generation.binding.plan.root.clone()
            } else {
                let parent = shared::resolve_parent_row(
                    &tx,
                    mount,
                    header.gen_seq,
                    row.generation_sequence,
                    row.parent_inode,
                )
                .await?;
                crate::DerivedDirectory {
                    key: parent.product_key,
                }
            };
            directory.validate()?;
            if row.product_key.is_empty() || row.product_key.len() > crate::MAX_DERIVED_KEY_BYTES {
                return Err(CatalogError::Schema);
            }
            // A top-level member was selected under its public directory. Its
            // sealed row stores the private compilation root, even on a catalog
            // with no attached native owner.
            let mut entry = read::get(&tx, mount, expected.occurrence_id).await?;
            if at_root {
                let public = header.public_inode.ok_or(CatalogError::StaleDirectory)?;
                entry.parent =
                    OccurrenceId(u64::try_from(public).map_err(|_| CatalogError::Schema)?);
            }
            Ok(Some(crate::DerivedFileSelection {
                binding: generation.binding,
                directory,
                member_key: row.product_key,
                entry,
            }))
        }
        .await;
        sql::finish(tx, result).await
    }

    /// Check immutable mount references in the caller's file-lifecycle transaction.
    /// PostgreSQL stores have no node-local mount catalog. On SQLite an absent
    /// catalog is valid, while an incomplete or incompatible one fails closed.
    pub async fn derived_file_in_use(
        tx: &DatabaseTransaction,
        hash: &str,
    ) -> Result<bool, sea_orm::DbErr> {
        use crate::entities::metadata;
        use sea_orm::{DbBackend, DbErr, sea_query::Alias};
        if tx.get_database_backend() != DbBackend::Sqlite {
            return Ok(false);
        }
        let tables = Query::select()
            .expr(1)
            .from(Alias::new("sqlite_schema"))
            .and_where(Expr::col(Alias::new("type")).eq("table"))
            .and_where(Expr::col(Alias::new("name")).like("weft_mount_%"))
            .limit(1)
            .to_owned();
        if tx.query_one(&tables).await?.is_none() {
            return Ok(false);
        }
        let version = metadata::Entity::find_by_id(1)
            .select_only()
            .column(metadata::Column::SchemaVersion)
            .into_tuple::<i32>()
            .one(tx)
            .await?;
        if version != Some(crate::schema::VERSION) {
            return Err(DbErr::Custom("incompatible mount catalog".into()));
        }
        Ok(vfs_entry::Entity::find()
            .select_only()
            .column(vfs_entry::Column::ChildInode)
            .filter(vfs_entry::Column::CasHash.eq(hash))
            .into_tuple::<i64>()
            .one(tx)
            .await?
            .is_some())
    }

    pub async fn directory_source_with_generation(
        &self,
        mount: &str,
        id: OccurrenceId,
        activation: Option<&str>,
    ) -> CatalogResult<DirectorySource> {
        let tx = self.attribute_read_snapshot().await?;
        let result = read::directory(&tx, mount, id, activation)
            .await
            .map(|view| match view {
                read::Directory::Current(_) => DirectorySource::Current,
                read::Directory::Materialized { generation_id, .. } => {
                    DirectorySource::Derived { generation_id }
                }
            });
        sql::finish(tx, result).await
    }

    pub async fn directory_source(
        &self,
        mount: &str,
        id: OccurrenceId,
    ) -> CatalogResult<DirectorySource> {
        self.directory_source_with_generation(mount, id, None).await
    }

    /// Reserve a private root and bind its source head before compiling any product pages.
    pub async fn begin_derived(
        &self,
        mount: &str,
        request: &DerivedMount,
    ) -> CatalogResult<DerivedGeneration> {
        self.begin_derived_using(mount, request, None).await
    }

    pub async fn begin_derived_using(
        &self,
        mount: &str,
        request: &DerivedMount,
        snapshot: Option<&DerivedSnapshot<'_>>,
    ) -> CatalogResult<DerivedGeneration> {
        self.try_begin_derived_using(mount, request, snapshot)
            .await?
            .ok_or(CatalogError::Capacity)
    }

    /// Only a full generation table defers reservation. Other capacity
    /// constraints remain errors even when a concurrent refresh wins a slot.
    pub async fn try_begin_derived_using(
        &self,
        mount: &str,
        request: &DerivedMount,
        snapshot: Option<&DerivedSnapshot<'_>>,
    ) -> CatalogResult<Option<DerivedGeneration>> {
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
            if graph::ancestors_from_row(&tx, mount, parent).await?.len() >= crate::MAX_DEPTH {
                return Err(CatalogError::Capacity);
            }
            let rows = derived::Entity::find()
                .filter(derived::Column::MountId.eq(mount))
                .limit(MAX_DERIVED_GENERATIONS + 1)
                .all(&tx)
                .await?;
            if rows.len() as u64 == MAX_DERIVED_GENERATIONS {
                return Ok(None);
            }
            if rows.len() as u64 > MAX_DERIVED_GENERATIONS {
                return Err(CatalogError::Schema);
            }
            let same: Vec<_> = rows
                .iter()
                .filter(|r| r.boundary_id == request.boundary_id)
                .collect();
            if same
                .iter()
                .any(|r| matches!(r.phase.as_str(), "preparing" | "ready"))
            {
                return Err(CatalogError::Conflict);
            }
            if same.is_empty()
                && rows
                    .iter()
                    .map(|r| &r.boundary_id)
                    .collect::<std::collections::BTreeSet<_>>()
                    .len()
                    >= crate::MAX_DERIVED_BOUNDARIES
            {
                return Err(CatalogError::Capacity);
            }
            for current in same.into_iter().filter(|r| r.phase == "current") {
                let old = decode(current)?;
                if old.parent != request.parent
                    || old.name != request.name
                    || old.binding.plan.root != request.plan.root
                    || old.binding.plan.format != request.plan.format
                {
                    return Err(CatalogError::Conflict);
                }
            }
            let id = uuid::Uuid::now_v7().to_string();
            let space = sql::space(&config);
            let live = Store::item_state_in_transaction(&tx, &space).await?;
            let input = if let Some(snapshot) = snapshot {
                let pinned = &snapshot.input;
                if pinned.space != space
                    || pinned.version.epoch != live.epoch
                    || pinned.version.change_head > live.change_head
                {
                    return Err(CatalogError::StaleDirectory);
                }
                pinned.version.clone()
            } else {
                ItemReadVersion::from(&live)
            };
            let ordinal = config.next_derived_ordinal;
            if ordinal <= 0 || ordinal as u64 > shared::MAX_SHARED_ORDINAL {
                return Err(CatalogError::Capacity);
            }
            let next_ordinal = ordinal.checked_add(1).ok_or(CatalogError::Capacity)?;
            mount::Entity::update_many()
                .col_expr(mount::Column::NextDerivedOrdinal, Expr::val(next_ordinal))
                .filter(mount::Column::MountId.eq(mount))
                .exec(&tx)
                .await?;
            let root = realize::root(&tx, mount, &id, request).await?;
            let inode = sql::number(root.occurrence_id.0)?;
            let row = derived::Model {
                mount_id: mount.into(),
                generation_id: id,
                boundary_id: request.boundary_id.clone(),
                parent: sql::number(request.parent.0)?,
                name: request.name.clone(),
                phase: "preparing".into(),
                // The private root is already a unique, monotonically allocated mount integer.
                gen_seq: inode,
                gen_ordinal: ordinal,
                root_inode: inode,
                public_inode: None,
                public_snapshot: None,
                root_access_key: None,
                dirty_epoch: live.epoch,
                dirty_head: sql::number(live.change_head)?,
                input_epoch: input.epoch,
                input_head: sql::number(input.change_head)?,
                app_id: space.app_id,
                workspace_id: space.workspace_id,
                plan: encode_bounded(&request.plan, MAX_PLAN_RECORD_BYTES)?,
            };
            derived::Entity::insert(row.clone().into_active_model())
                .exec(&tx)
                .await?;
            decode(&row).map(Some)
        }
        .await;
        sql::finish(tx, result).await
    }

    pub async fn derived_input(&self, space: &ItemSpaceKey) -> CatalogResult<DerivedInputVersion> {
        let tx = self.attribute_read_snapshot().await?;
        let result = Store::item_state_in_transaction(&tx, space)
            .await
            .map(|state| DerivedInputVersion {
                space: space.clone(),
                version: ItemReadVersion::from(&state),
            })
            .map_err(CatalogError::from);
        sql::finish(tx, result).await
    }

    /// Advance the checked input without allocating or changing a public inode.
    pub async fn advance_derived_unchanged(
        &self,
        mount: &str,
        current: &DerivedBinding,
        target: &DerivedInputVersion,
        plan: &DerivedPlan,
    ) -> CatalogResult<bool> {
        self.advance_derived_unchanged_using(mount, current, target, plan, None)
            .await
    }

    /// A pinned no-op can retain its generation across proven additions just
    /// like a newly compiled tree. Only the captured prefix becomes clean.
    pub async fn advance_derived_unchanged_using(
        &self,
        mount: &str,
        current: &DerivedBinding,
        target: &DerivedInputVersion,
        plan: &DerivedPlan,
        snapshot: Option<&DerivedSnapshot<'_>>,
    ) -> CatalogResult<bool> {
        let started = Instant::now();
        plan.validate()?;
        if plan.digest != current.plan.digest
            || plan.root != current.plan.root
            || plan.format != current.plan.format
            || target.space != current.input.space
            || target.version.epoch != current.input.version.epoch
            || target.version.change_head <= current.input.version.change_head
            || snapshot.is_some_and(|pin| pin.input != *target)
        {
            return Err(CatalogError::Conflict);
        }
        // An unchanged plan cannot replace the retained root's authority.
        // Resolve the product key outside the catalog transaction.
        let access = if snapshot.is_some() {
            self.derived_namespace
                .as_ref()
                .ok_or(CatalogError::Unsupported)?
                .root_access_key(plan)?
        } else {
            None
        };
        let tx = self.begin().await?;
        let result = async {
            let row = load(&tx, mount, &current.generation_id).await?;
            if row.phase != "current" || decode(&row)?.binding != *current {
                return Ok(None);
            }
            if snapshot.is_some() && row.root_access_key != access {
                return Err(CatalogError::Conflict);
            }
            let pinned = snapshot.is_some() && row.root_access_key.is_none();
            let live = check_input(&tx, target, pinned).await?;
            let retained = (view_key(&row), row.gen_ordinal);
            advance_unchanged(&tx, row, target, &live, plan).await?;
            Ok(Some(retained))
        }
        .await;
        let advanced = sql::finish(tx, result).await?;
        if let Some((view_key, ordinal)) = advanced
            && let Some(namespace) = &self.derived_namespace
        {
            namespace.observe_build(DerivedBuildObservation {
                view_key,
                generation_ordinal: ordinal,
                retained_ordinal: Some(ordinal),
                decision: DerivedBuildDecision::Unchanged,
                outcome: DerivedBuildOutcome::Retained,
                rule_switch: false,
                elapsed: started.elapsed(),
                metrics: BuildMetrics::default(),
            });
        }
        Ok(advanced.is_some())
    }

    /// A conservative refresh may compile the same visible tree. Keep the
    /// original activation and release the unpublished copy in one transaction.
    /// The caller owns the refresh boundary and the candidate until this returns.
    pub async fn discard_equivalent_derived(
        &self,
        previous: &DerivedBinding,
        candidate: &GenerationRootRef,
        check: &(dyn Fn() -> CatalogResult<()> + Sync),
    ) -> CatalogResult<bool> {
        let started = Instant::now();
        let mount = &candidate.mount_id;
        let db = self.read_connection()?;
        let next = load(db, mount, &candidate.generation_id).await?;
        let proposed = decode(&next)?.binding;
        if proposed.input.version.epoch != previous.input.version.epoch
            || proposed.input.version.change_head <= previous.input.version.change_head
            || proposed.plan.digest != previous.plan.digest
        {
            return Ok(false);
        }
        let current = checked_previous(db, &next, previous, false).await?;
        let current_root = self.generation_root(mount, &current.generation_id).await?;
        let namespace = self
            .derived_namespace
            .as_ref()
            .ok_or(CatalogError::Unsupported)?;
        if next.phase != "ready" {
            return Err(CatalogError::Conflict);
        }
        // Live directories also publish native events for acknowledged
        // removals, which a comparison of immutable rows cannot prove.
        if namespace.live_directories(&previous.plan)
            || namespace.live_directories(&proposed.plan)
            || current_root.nodes != candidate.nodes
            || current_root.root.file_id != candidate.root.file_id
            || current.root_access_key != next.root_access_key
            || namespace.foreground_refresh(&previous.plan)
                != namespace.foreground_refresh(&proposed.plan)
        {
            return Ok(false);
        }
        if self.generation_root(mount, &next.generation_id).await? != *candidate {
            return Err(CatalogError::Conflict);
        }
        if !equivalent::trees(self, &current, &next, candidate.nodes, check).await? {
            return Ok(false);
        }

        check()?;
        let tx = self.begin().await?;
        let result = async {
            check()?;
            let row = load(&tx, mount, &candidate.generation_id).await?;
            if row.phase != "ready"
                || decode(&row)?.binding != proposed
                || row.root_access_key != next.root_access_key
                || generation_publication::Entity::find()
                    .filter(generation_publication::Column::MountId.eq(mount))
                    .filter(generation_publication::Column::GenerationId.eq(&row.generation_id))
                    .one(&tx)
                    .await?
                    .is_some()
            {
                return Err(CatalogError::Conflict);
            }
            let current = checked_previous(&tx, &row, previous, false).await?;
            let state = Store::item_state_in_transaction(&tx, &proposed.input.space).await?;
            let live = ItemReadVersion::from(&state);
            if live.epoch != proposed.input.version.epoch
                || live.change_head < proposed.input.version.change_head
            {
                return Err(CatalogError::StaleDirectory);
            }
            // Equality proves only the sealed input. Leave any changes that
            // arrived during the comparison dirty for the next refresh.
            advance_unchanged(&tx, current, &proposed.input, &live, &proposed.plan).await?;
            let mut released = row.into_active_model();
            released.phase = Set("released".into());
            derived::Entity::update(released).exec(&tx).await?;
            Ok(true)
        }
        .await;
        let discarded = sql::finish(tx, result).await?;
        namespace.observe_build(DerivedBuildObservation {
            view_key: view_key(&next),
            generation_ordinal: next.gen_ordinal,
            retained_ordinal: Some(current.gen_ordinal),
            decision: DerivedBuildDecision::Equivalent,
            outcome: DerivedBuildOutcome::Retained,
            rule_switch: false,
            elapsed: started.elapsed(),
            metrics: BuildMetrics::default(),
        });
        Ok(discarded)
    }

    /// Compile a complete immutable tree before exposing its root to the publisher.
    pub async fn complete_derived(
        &self,
        mount: &str,
        binding: &DerivedBinding,
        plan: &DerivedPlan,
    ) -> CatalogResult<GenerationRootRef> {
        self.complete_derived_with_reuse(mount, binding, plan, None)
            .await
    }

    pub async fn complete_derived_with_reuse(
        &self,
        mount: &str,
        binding: &DerivedBinding,
        plan: &DerivedPlan,
        reuse: Option<(&DerivedBinding, &BTreeSet<Vec<u8>>)>,
    ) -> CatalogResult<GenerationRootRef> {
        let none = BTreeSet::new();
        let reuse = reuse.map(|(previous, dirty_directories)| DerivedReuse {
            previous,
            dirty_directories,
            dirty_subtrees: &none,
            root_append: None,
        });
        self.complete_derived_using(mount, binding, plan, reuse, None)
            .await
    }

    pub async fn complete_derived_using(
        &self,
        mount: &str,
        binding: &DerivedBinding,
        plan: &DerivedPlan,
        reuse: Option<DerivedReuse<'_>>,
        snapshot: Option<&DerivedSnapshot<'_>>,
    ) -> CatalogResult<GenerationRootRef> {
        self.complete_derived_with_checkpoints(mount, binding, plan, reuse, snapshot, &|| Ok(()))
            .await
    }

    /// Complete an unissued candidate, checking the caller's lifecycle before
    /// each batch. A failed checkpoint leaves any committed rows in the
    /// preparation for the caller to release.
    pub async fn complete_derived_with_checkpoints(
        &self,
        mount: &str,
        binding: &DerivedBinding,
        plan: &DerivedPlan,
        reuse: Option<DerivedReuse<'_>>,
        snapshot: Option<&DerivedSnapshot<'_>>,
        check: &(dyn Fn() -> CatalogResult<()> + Sync),
    ) -> CatalogResult<GenerationRootRef> {
        self.complete_derived_inner(mount, binding, plan, reuse, snapshot, check, false)
            .await
    }

    /// Complete an unissued rule/renderer hot-switch candidate without requiring
    /// any CRDT write (`change_head` may stay identical to the active generation).
    /// Unlike `complete_derived_with_checkpoints`, explicit `reuse` may copy-on-write
    /// share untouched subtrees across a `plan.digest` change when the caller proves
    /// every affected directory is marked dirty.
    pub async fn complete_derived_rule_switch(
        &self,
        mount: &str,
        binding: &DerivedBinding,
        plan: &DerivedPlan,
        reuse: Option<DerivedReuse<'_>>,
        snapshot: Option<&DerivedSnapshot<'_>>,
        check: &(dyn Fn() -> CatalogResult<()> + Sync),
    ) -> CatalogResult<GenerationRootRef> {
        self.complete_derived_inner(mount, binding, plan, reuse, snapshot, check, true)
            .await
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Shared internal completion path unifying strict refresh and cross-digest rule hot-switch."
    )]
    async fn complete_derived_inner(
        &self,
        mount: &str,
        binding: &DerivedBinding,
        plan: &DerivedPlan,
        reuse: Option<DerivedReuse<'_>>,
        snapshot: Option<&DerivedSnapshot<'_>>,
        check: &(dyn Fn() -> CatalogResult<()> + Sync),
        allow_digest_change: bool,
    ) -> CatalogResult<GenerationRootRef> {
        let started = Instant::now();
        check()?;
        plan.validate()?;
        if plan.digest != binding.plan.digest
            || plan.root != binding.plan.root
            || plan.format != binding.plan.format
        {
            return Err(CatalogError::Conflict);
        }
        let db = self.read_connection()?;
        let header = load(db, mount, &binding.generation_id).await?;
        if header.phase != "preparing" || decode(&header)?.binding != *binding {
            return Err(CatalogError::Conflict);
        }
        let prepared = DerivedBinding {
            plan: plan.clone(),
            ..binding.clone()
        };
        let (prior, version_source) = if let Some(reuse) = &reuse {
            if !reuse.dirty_directories.contains(&plan.root.key)
                || !reuse.dirty_subtrees.is_subset(reuse.dirty_directories)
            {
                return Err(CatalogError::Invalid);
            }
            let src = checked_previous(db, &header, reuse.previous, allow_digest_change).await?;
            realize::validate_dirty_ancestor_coverage(
                db,
                mount,
                src.gen_seq,
                src.root_inode,
                &plan.root.key,
                reuse.dirty_directories,
                reuse.dirty_subtrees,
            )
            .await?;
            let vs = (src.gen_seq, src.root_inode);
            (
                Some(realize::Reuse {
                    generation: src.gen_seq,
                    root_inode: src.root_inode,
                    dirty_directories: reuse.dirty_directories,
                    dirty_subtrees: reuse.dirty_subtrees,
                    root_append: reuse.root_append,
                }),
                Some(vs),
            )
        } else {
            // Even on a full refresh or rule hot-swap without directory reuse,
            // preserve unchanged file versions (incarnation/revision/mtime)
            // against the boundary's active current generation.
            let current: Option<(i64, i64)> = derived::Entity::find()
                .select_only()
                .columns([derived::Column::GenSeq, derived::Column::RootInode])
                .filter(derived::Column::MountId.eq(mount))
                .filter(derived::Column::BoundaryId.eq(&header.boundary_id))
                .filter(derived::Column::Phase.eq("current"))
                .into_tuple()
                .one(db)
                .await?;
            (None, current)
        };
        let namespace = self
            .derived_namespace
            .as_ref()
            .ok_or(CatalogError::Unsupported)?;
        let access = namespace.root_access_key(plan)?;
        if let Some(snapshot) = snapshot
            && (snapshot.input != binding.input || access.is_some())
        {
            return Err(CatalogError::Conflict);
        }
        if access
            .as_ref()
            .is_some_and(|key| key.is_empty() || key.len() > crate::MAX_DERIVED_KEY_BYTES)
        {
            return Err(CatalogError::Invalid);
        }
        let decision = match &prior {
            Some(source) if source.root_append.is_some() => DerivedBuildDecision::RootAppend,
            Some(_) => DerivedBuildDecision::Partial,
            None if version_source.is_some() => DerivedBuildDecision::Full,
            None => DerivedBuildDecision::Initial,
        };
        let mut metrics = BuildMetrics::default();
        if let Some(source) = &prior {
            metrics.dirty_directories = source.dirty_directories.len();
            metrics.dirty_subtrees = source.dirty_subtrees.len();
        }
        let result = async {
            let mut compiled = realize::compile(
                self,
                &header,
                &prepared,
                prior.as_ref(),
                version_source,
                snapshot,
                check,
                &mut metrics,
            )
            .await?;
            check()?;
            let begin = Instant::now();
            let tx = self.begin().await;
            metrics.begin_time += begin.elapsed();
            let tx = tx?;
            let result = async {
                check()?;
                let row = load(&tx, mount, &binding.generation_id).await?;
                if row.phase != "preparing" {
                    return Err(CatalogError::Conflict);
                }
                // Batch checks only avoid wasted work. Seal against the original
                // input so the full publication proof and its budgets still apply.
                let live = check_input(&tx, &binding.input, snapshot.is_some()).await?;
                let prev_reuse = if let Some(reuse) = reuse {
                    let src =
                        checked_previous(&tx, &row, reuse.previous, allow_digest_change).await?;
                    Some((src.gen_seq, src.root_inode))
                } else {
                    None
                };
                realize::persist_subtree_nodes(&tx, mount, &compiled.dir_subtree_nodes).await?;
                let links = Instant::now();
                let finalized = realize::finalize_links(
                    &tx,
                    mount,
                    row.gen_seq,
                    prev_reuse,
                    &mut compiled,
                    &mut metrics,
                )
                .await;
                metrics.link_time = links.elapsed();
                finalized?;
                let record = generation::Model {
                    mount_id: mount.into(),
                    generation_id: row.generation_id.clone(),
                    boundary_id: row.boundary_id.clone(),
                    root: row.root_inode,
                    parent: row.parent,
                    name: row.name.clone(),
                    nodes: i64::from(compiled.total),
                };
                generation::Entity::insert(record.clone().into_active_model())
                    .exec(&tx)
                    .await?;
                let root = crate::generation::root_ref(&tx, record).await?;
                let mut row = row.into_active_model();
                row.plan = Set(encode_bounded(plan, MAX_PLAN_RECORD_BYTES)?);
                row.root_access_key = Set(access);
                row.dirty_epoch = Set(live.epoch);
                row.dirty_head = Set(sql::number(live.change_head)?);
                row.phase = Set("ready".into());
                derived::Entity::update(row).exec(&tx).await?;
                Ok(root)
            }
            .await;
            sql::finish(tx, result).await
        }
        .await;
        namespace.observe_build(DerivedBuildObservation {
            view_key: view_key(&header),
            generation_ordinal: header.gen_ordinal,
            retained_ordinal: None,
            decision,
            outcome: match &result {
                Ok(_) => DerivedBuildOutcome::Ready,
                Err(CatalogError::Conflict) => DerivedBuildOutcome::Conflict,
                Err(CatalogError::StaleDirectory) => DerivedBuildOutcome::Stale,
                Err(CatalogError::Closed) => DerivedBuildOutcome::Closed,
                Err(CatalogError::Capacity) => DerivedBuildOutcome::Capacity,
                Err(_) => DerivedBuildOutcome::Failed,
            },
            rule_switch: allow_digest_change,
            elapsed: started.elapsed(),
            metrics,
        });
        result
    }

    pub async fn derived_generations(&self, mount: &str) -> CatalogResult<Vec<DerivedGeneration>> {
        let rows = derived::Entity::find()
            .filter(derived::Column::MountId.eq(mount))
            .order_by_asc(derived::Column::BoundaryId)
            .order_by_asc(derived::Column::GenerationId)
            .limit(MAX_DERIVED_GENERATIONS + 1)
            .all(self.read_connection()?)
            .await?;
        if rows.len() as u64 > MAX_DERIVED_GENERATIONS {
            return Err(CatalogError::Schema);
        }
        rows.iter().map(decode).collect()
    }

    /// Return the active `Current` derived generation for one boundary, if installed.
    pub async fn current_derived_generation(
        &self,
        mount: &str,
        boundary_id: &str,
    ) -> CatalogResult<Option<DerivedGeneration>> {
        sql::uuid(boundary_id)?;
        let row = derived::Entity::find()
            .filter(derived::Column::MountId.eq(mount))
            .filter(derived::Column::BoundaryId.eq(boundary_id))
            .filter(derived::Column::Phase.eq("current"))
            .one(self.read_connection()?)
            .await?;
        row.as_ref().map(decode).transpose()
    }

    /// Report whether the desired derived mount requires a new generation switch
    /// (because no `Current` generation exists yet or its `plan.digest` differs).
    /// Returns `Conflict` if the boundary's structural location or plan format changed.
    pub async fn derived_rule_switch_needed(
        &self,
        mount: &str,
        desired: &DerivedMount,
    ) -> CatalogResult<bool> {
        desired.plan.validate()?;
        sql::uuid(&desired.boundary_id)?;
        if names::normalize_name(&desired.name)? != desired.name {
            return Err(CatalogError::Invalid);
        }
        let Some(current) = self
            .current_derived_generation(mount, &desired.boundary_id)
            .await?
        else {
            return Ok(true);
        };
        if current.parent != desired.parent
            || current.name != desired.name
            || current.binding.plan.root != desired.plan.root
            || current.binding.plan.format != desired.plan.format
        {
            return Err(CatalogError::Conflict);
        }
        Ok(current.binding.plan.digest != desired.plan.digest)
    }

    /// Unpublish an active derived view boundary, removing its public anchor
    /// directory entry and marking the generation `retiring` for background
    /// reclamation. Returns `Ok(false)` if no `Current` generation exists.
    pub async fn unpublish_derived_boundary(
        &self,
        mount: &str,
        boundary_id: &str,
    ) -> CatalogResult<bool> {
        sql::uuid(mount)?;
        sql::uuid(boundary_id)?;
        let tx = self.begin().await?;
        let result = async {
            let Some(current) = derived::Entity::find()
                .filter(derived::Column::MountId.eq(mount))
                .filter(derived::Column::BoundaryId.eq(boundary_id))
                .filter(derived::Column::Phase.eq("current"))
                .one(&tx)
                .await?
            else {
                return Ok(false);
            };
            if generation_publication::Entity::find()
                .filter(generation_publication::Column::MountId.eq(mount))
                .filter(generation_publication::Column::BoundaryId.eq(boundary_id))
                .filter(generation_publication::Column::Phase.ne("settled"))
                .one(&tx)
                .await?
                .is_some()
            {
                return Err(CatalogError::Conflict);
            }
            if let Some(anchor_id) = current.public_inode {
                let anchor = entry::Entity::find_by_id((mount.to_owned(), anchor_id))
                    .one(&tx)
                    .await?
                    .ok_or(CatalogError::Conflict)?;
                if anchor.kind != crate::generation::DIRECTORY
                    || anchor.bound_entry_id.as_deref() != Some(boundary_id)
                {
                    return Err(CatalogError::Conflict);
                }
                let parent = sql::entry(&tx, mount, OccurrenceId(current.parent as u64)).await?;
                let parent_snapshot = sql::snapshot(&parent)?;
                let removed = entry::Entity::delete_by_id((mount.to_owned(), anchor_id))
                    .exec(&tx)
                    .await?
                    .rows_affected;
                if removed > 0 {
                    subtract_entries(&tx, mount, removed).await?;
                }
                crate::native::namespace_changed(
                    &tx,
                    mount,
                    &parent_snapshot,
                    &[parent_snapshot.occurrence_id],
                )
                .await?;
            }
            let mut retiring = current.into_active_model();
            retiring.phase = Set("retiring".into());
            retiring.public_inode = Set(None);
            derived::Entity::update(retiring).exec(&tx).await?;
            Ok(true)
        }
        .await;
        let unpublished = sql::finish(tx, result).await?;
        if unpublished {
            self.live_derived.remove_root(mount, boundary_id);
        }
        Ok(unpublished)
    }

    /// Check whether any derived generation needs refresh or candidate cleanup
    /// without loading or deserializing persisted plan blobs.
    pub async fn has_derived_refresh_work(&self, mount: &str) -> CatalogResult<bool> {
        let rows: Vec<(String, String, i64, String, i64)> = derived::Entity::find()
            .select_only()
            .columns([
                derived::Column::Phase,
                derived::Column::InputEpoch,
                derived::Column::InputHead,
                derived::Column::DirtyEpoch,
                derived::Column::DirtyHead,
            ])
            .filter(derived::Column::MountId.eq(mount))
            .limit(MAX_DERIVED_GENERATIONS + 1)
            .into_tuple()
            .all(self.read_connection()?)
            .await?;
        if rows.len() as u64 > MAX_DERIVED_GENERATIONS {
            return Err(CatalogError::Schema);
        }
        Ok(rows.iter().any(
            |(phase, input_epoch, input_head, dirty_epoch, dirty_head)| {
                matches!(phase.as_str(), "preparing" | "ready")
                    || (phase == "current"
                        && (input_epoch != dirty_epoch || input_head != dirty_head))
            },
        ))
    }

    /// Changes advance only this dirty head; they never retarget a reader.
    pub async fn dirty_derived(&self, mount: &str) -> CatalogResult<()> {
        let read_tx = self.attribute_read_snapshot().await?;
        let needs_update = async {
            let config = sql::mount(&read_tx, mount).await?;
            let head = graph::cursor(&read_tx, &sql::space(&config)).await?;
            let head_through = sql::number(head.through)?;
            Ok::<_, CatalogError>(
                derived::Entity::find()
                    .select_only()
                    .column(derived::Column::GenerationId)
                    .filter(derived::Column::MountId.eq(mount))
                    .filter(derived::Column::Phase.eq("current"))
                    .filter(
                        Condition::any()
                            .add(derived::Column::DirtyEpoch.ne(&head.epoch))
                            .add(derived::Column::DirtyHead.ne(head_through)),
                    )
                    .into_tuple::<String>()
                    .one(&read_tx)
                    .await?
                    .is_some(),
            )
        }
        .await;
        let _ = read_tx.rollback().await;
        if !needs_update? {
            return Ok(());
        }
        let tx = self.begin().await?;
        let result = async {
            let config = sql::mount(&tx, mount).await?;
            let head = graph::cursor(&tx, &sql::space(&config)).await?;
            let head_through = sql::number(head.through)?;
            derived::Entity::update_many()
                .col_expr(derived::Column::DirtyEpoch, Expr::val(head.epoch.clone()))
                .col_expr(derived::Column::DirtyHead, Expr::val(head_through))
                .filter(derived::Column::MountId.eq(mount))
                .filter(derived::Column::Phase.eq("current"))
                .filter(
                    Condition::any()
                        .add(derived::Column::DirtyEpoch.ne(&head.epoch))
                        .add(derived::Column::DirtyHead.ne(head_through)),
                )
                .exec(&tx)
                .await?;
            Ok(())
        }
        .await;
        sql::finish(tx, result).await
    }

    /// Release only an unissued failed preparation or a settled, drained old
    /// generation. The host must fence admission first and hold its CAS-use guard.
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

    /// Release exactly this unpublished preparation. The mount host must own
    /// its boundary lock and hold the CAS-use guard. The recovery decision
    /// and update share one transaction with the publication-intent check.
    pub async fn release_unowned_preparation(
        &self,
        mount: &str,
        expected: &DerivedGeneration,
    ) -> CatalogResult<bool> {
        let tx = self.begin().await?;
        let result = async {
            let id = &expected.binding.generation_id;
            let row = match load(&tx, mount, id).await {
                Ok(row) => row,
                Err(CatalogError::StaleDirectory) => return Ok(false),
                Err(error) => return Err(error),
            };
            if row.phase != "preparing"
                || row.public_inode.is_some()
                || row.public_snapshot.is_some()
                || decode(&row)? != *expected
                || generation::Entity::find_by_id((mount.to_owned(), id.clone()))
                    .one(&tx)
                    .await?
                    .is_some()
                || generation_publication::Entity::find()
                    .filter(generation_publication::Column::MountId.eq(mount))
                    .filter(generation_publication::Column::GenerationId.eq(id))
                    .one(&tx)
                    .await?
                    .is_some()
            {
                return Ok(false);
            }
            let mut row = row.into_active_model();
            row.phase = Set("released".into());
            derived::Entity::update(row).exec(&tx).await?;
            Ok(true)
        }
        .await;
        sql::finish(tx, result).await
    }

    /// A coalesced wake after a committed deletion takes a full mount below
    /// the limit. Subscribers must recheck admission in their own transaction.
    pub fn derived_slot_available(&self) -> tokio::sync::watch::Receiver<()> {
        self.derived_slot.subscribe()
    }

    async fn finish_prune(
        &self,
        tx: DatabaseTransaction,
        result: CatalogResult<(bool, bool)>,
    ) -> CatalogResult<bool> {
        let (progress, freed_slot) = sql::finish(tx, result).await?;
        if freed_slot {
            self.derived_slot.send_replace(());
        }
        Ok(progress)
    }

    /// Reclaim released rows without reusing an occurrence identifier.
    pub async fn prune_derived(&self, mount: &str) -> CatalogResult<bool> {
        self.prune_derived_batch(mount, None).await
    }

    /// Reclaim one batch of this released generation under the host's CAS-use
    /// guard. Returns false when absent, still active or already reclaimed.
    pub async fn prune_released_generation(&self, mount: &str, id: &str) -> CatalogResult<bool> {
        self.prune_derived_batch(mount, Some(id)).await
    }

    async fn prune_derived_batch(&self, mount: &str, id: Option<&str>) -> CatalogResult<bool> {
        let tx = self.begin().await?;
        let result = async {
            let mut released = derived::Entity::find()
                .filter(derived::Column::MountId.eq(mount))
                .filter(derived::Column::Phase.eq("released"));
            if let Some(id) = id {
                released = released.filter(derived::Column::GenerationId.eq(id));
            } else {
                released = released.order_by_asc(derived::Column::GenSeq);
            }
            if let Some(row) = released.one(&tx).await? {
                return Ok((true, prune_generation(&tx, &row).await?));
            }
            Ok((id.is_none() && prune_reclaim(&tx, mount).await?, false))
        }
        .await;
        self.finish_prune(tx, result).await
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
                return Ok((false, false));
            }
            let root =
                generation::Entity::find_by_id((mount.clone(), candidate.generation_id.clone()))
                    .one(&tx)
                    .await?
                    .ok_or(CatalogError::Schema)?;
            if crate::generation::root_ref(&tx, root).await? != *candidate {
                return Err(CatalogError::Conflict);
            }
            derived::Entity::update_many()
                .col_expr(derived::Column::Phase, Expr::val("released"))
                .filter(derived::Column::MountId.eq(mount))
                .filter(derived::Column::GenerationId.eq(&candidate.generation_id))
                .exec(&tx)
                .await?;
            // Remove one bounded batch here. The maintenance loop drains larger candidates.
            Ok((true, prune_generation(&tx, &row).await?))
        }
        .await;
        self.finish_prune(tx, result).await
    }
}

// One budget across physical entries, residual edges, queued slices and link
// overrides. An entry may also release one edge and enqueue one backing slice.
pub(crate) const PRUNE_BATCH: u64 = 1024;

async fn release_outgoing_subtree_edges(
    tx: &DatabaseTransaction,
    mount: &str,
    owner_gen: i64,
    edges: &[(i64, i64, i64)],
) -> CatalogResult<()> {
    for chunk in edges.chunks(400) {
        vfs_subtree::Entity::delete_many()
            .filter(vfs_subtree::Column::MountId.eq(mount))
            .filter(vfs_subtree::Column::OwnerGen.eq(owner_gen))
            .filter(vfs_subtree::Column::OwnerInode.is_in(chunk.iter().map(|edge| edge.0)))
            .exec(tx)
            .await?;
    }
    let targets: Vec<_> = edges
        .iter()
        .map(|&(_, source, parent)| (source, parent))
        .collect();
    shared::enqueue_reclaims(tx, mount, &targets).await
}

pub(crate) fn reclaim_parent_slice_query(
    mount: &str,
    gen_seq: i64,
    parent_inode: i64,
    limit: u64,
) -> sea_orm::Select<vfs_entry::Entity> {
    // Lead with `SortOrder` so SQLite seeks `weft_mount_vfs_readdir
    // (mount_id, gen, parent_inode, sort_order, child_inode)` directly instead
    // of scanning the whole generation via `weft_mount_vfs_gen`.
    vfs_entry::Entity::find()
        .select_only()
        .columns([
            vfs_entry::Column::ChildInode,
            vfs_entry::Column::Kind,
            vfs_entry::Column::ChildrenGen,
            vfs_entry::Column::ChildrenParentInode,
        ])
        .filter(vfs_entry::Column::MountId.eq(mount))
        .filter(vfs_entry::Column::GenerationSequence.eq(gen_seq))
        .filter(vfs_entry::Column::ParentInode.eq(parent_inode))
        .order_by_asc(vfs_entry::Column::SortOrder)
        .order_by_asc(vfs_entry::Column::ChildInode)
        .limit(limit)
}

async fn reclaim_parent_slice(
    tx: &DatabaseTransaction,
    mount: &str,
    gen_seq: i64,
    parent_inode: i64,
    limit: u64,
) -> CatalogResult<u64> {
    let rows: Vec<(i64, i32, i64, i64)> =
        reclaim_parent_slice_query(mount, gen_seq, parent_inode, limit)
            .into_tuple()
            .all(tx)
            .await?;
    if rows.is_empty() {
        return Ok(0);
    }
    let mut own_subdirs = Vec::new();
    let mut shared_edges = Vec::new();
    let mut inodes = Vec::with_capacity(rows.len());
    for (child_inode, kind, children_gen, children_parent) in rows {
        inodes.push(child_inode);
        if kind == 1 {
            if children_gen == gen_seq && children_parent == child_inode {
                own_subdirs.push((gen_seq, child_inode));
            } else if children_gen > 0 && children_parent > 0 {
                shared_edges.push((child_inode, children_gen, children_parent));
            }
        }
    }
    shared::enqueue_reclaims(tx, mount, &own_subdirs).await?;
    if !shared_edges.is_empty() {
        release_outgoing_subtree_edges(tx, mount, gen_seq, &shared_edges).await?;
    }
    let mut removed = 0u64;
    for chunk in inodes.chunks(400) {
        removed += vfs_entry::Entity::delete_many()
            .filter(vfs_entry::Column::MountId.eq(mount))
            .filter(vfs_entry::Column::ChildInode.is_in(chunk.iter().copied()))
            .exec(tx)
            .await?
            .rows_affected;
    }
    Ok(removed)
}

async fn has_generation_entries(
    tx: &DatabaseTransaction,
    mount: &str,
    gen_seq: i64,
) -> CatalogResult<bool> {
    Ok(vfs_entry::Entity::find()
        .select_only()
        .column(vfs_entry::Column::ChildInode)
        .filter(vfs_entry::Column::MountId.eq(mount))
        .filter(vfs_entry::Column::GenerationSequence.eq(gen_seq))
        .into_tuple::<i64>()
        .one(tx)
        .await?
        .is_some())
}

async fn cleanup_empty_slab(
    tx: &DatabaseTransaction,
    mount: &str,
    gen_seq: i64,
) -> CatalogResult<()> {
    if has_generation_entries(tx, mount, gen_seq).await? {
        return Ok(());
    }
    let has_reclaim = vfs_reclaim::Entity::find()
        .select_only()
        .column(vfs_reclaim::Column::ParentInode)
        .filter(vfs_reclaim::Column::MountId.eq(mount))
        .filter(vfs_reclaim::Column::GenSeq.eq(gen_seq))
        .into_tuple::<i64>()
        .one(tx)
        .await?
        .is_some();
    if has_reclaim {
        return Ok(());
    }
    vfs_slab::Entity::delete_by_id((mount.to_owned(), gen_seq))
        .exec(tx)
        .await?;
    Ok(())
}

async fn prune_generation(tx: &DatabaseTransaction, row: &derived::Model) -> CatalogResult<bool> {
    let mount = &row.mount_id;
    let gen_seq = row.gen_seq;
    let has_incoming = shared::has_incoming_subtrees(tx, mount, gen_seq).await?;
    let removed = if !has_incoming {
        let rows: Vec<(i64, i32, i64, i64)> = vfs_entry::Entity::find()
            .select_only()
            .columns([
                vfs_entry::Column::ChildInode,
                vfs_entry::Column::Kind,
                vfs_entry::Column::ChildrenGen,
                vfs_entry::Column::ChildrenParentInode,
            ])
            .filter(vfs_entry::Column::MountId.eq(mount))
            .filter(vfs_entry::Column::GenerationSequence.eq(gen_seq))
            .order_by_asc(vfs_entry::Column::ChildInode)
            .limit(PRUNE_BATCH)
            .into_tuple()
            .all(tx)
            .await?;
        let mut shared_edges = Vec::new();
        let mut inodes = Vec::with_capacity(rows.len());
        for (child_inode, kind, children_gen, children_parent) in rows {
            inodes.push(child_inode);
            if kind == 1 && children_gen != gen_seq && children_gen > 0 && children_parent > 0 {
                shared_edges.push((child_inode, children_gen, children_parent));
            }
        }
        if !shared_edges.is_empty() {
            release_outgoing_subtree_edges(tx, mount, gen_seq, &shared_edges).await?;
        }
        let mut deleted = 0u64;
        for chunk in inodes.chunks(400) {
            deleted += vfs_entry::Entity::delete_many()
                .filter(vfs_entry::Column::MountId.eq(mount))
                .filter(vfs_entry::Column::ChildInode.is_in(chunk.iter().copied()))
                .exec(tx)
                .await?
                .rows_affected;
        }
        deleted
    } else {
        reclaim_parent_slice(tx, mount, gen_seq, row.root_inode, PRUNE_BATCH).await?
    };

    let complete = removed < PRUNE_BATCH
        && prune_generation_tail(tx, row, has_incoming, PRUNE_BATCH - removed).await?;
    let mut released = removed;
    if complete {
        released += entry::Entity::delete_by_id((mount.clone(), row.root_inode))
            .exec(tx)
            .await?
            .rows_affected;
        generation::Entity::delete_by_id((mount.clone(), row.generation_id.clone()))
            .exec(tx)
            .await?;
        let deleted = derived::Entity::delete_by_id((mount.clone(), row.generation_id.clone()))
            .exec(tx)
            .await?;
        if deleted.rows_affected != 1 {
            return Err(CatalogError::Schema);
        }
    }
    if released > 0 {
        subtract_entries(tx, mount, released).await?;
    }
    Ok(complete
        && derived::Entity::find()
            .filter(derived::Column::MountId.eq(mount))
            .count(tx)
            .await?
            == MAX_DERIVED_GENERATIONS - 1)
}

// Leave the released header as the durable work marker until every private
// table has drained. Each retry seeks the first remaining key in the same
// generation. Incoming references can change between transactions.
async fn prune_generation_tail(
    tx: &DatabaseTransaction,
    row: &derived::Model,
    has_incoming: bool,
    mut remaining: u64,
) -> CatalogResult<bool> {
    let mount = &row.mount_id;
    let gen_seq = row.gen_seq;
    let keep_slab = has_incoming && has_generation_entries(tx, mount, gen_seq).await?;

    if !keep_slab {
        // Prior trims may have left outgoing edges after their owners went away.
        let edges: Vec<(i64, i64, i64)> = vfs_subtree::Entity::find()
            .select_only()
            .columns([
                vfs_subtree::Column::OwnerInode,
                vfs_subtree::Column::SourceGen,
                vfs_subtree::Column::SourceParentInode,
            ])
            .filter(vfs_subtree::Column::MountId.eq(mount))
            .filter(vfs_subtree::Column::OwnerGen.eq(gen_seq))
            .order_by_asc(vfs_subtree::Column::OwnerInode)
            .limit(remaining)
            .into_tuple()
            .all(tx)
            .await?;
        release_outgoing_subtree_edges(tx, mount, gen_seq, &edges).await?;
        remaining -= edges.len() as u64;
        if remaining == 0 {
            return Ok(false);
        }
        let parents = Query::select()
            .column(vfs_reclaim::Column::ParentInode)
            .from(vfs_reclaim::Entity)
            .and_where(vfs_reclaim::Column::MountId.eq(mount))
            .and_where(vfs_reclaim::Column::GenSeq.eq(gen_seq))
            .order_by(vfs_reclaim::Column::ParentInode, Order::Asc)
            .limit(remaining)
            .to_owned();
        remaining -= vfs_reclaim::Entity::delete_many()
            .filter(vfs_reclaim::Column::MountId.eq(mount))
            .filter(vfs_reclaim::Column::GenSeq.eq(gen_seq))
            .filter(Expr::col(vfs_reclaim::Column::ParentInode).in_subquery(parents))
            .exec(tx)
            .await?
            .rows_affected;
        if remaining == 0 {
            return Ok(false);
        }
    }

    let files = Query::select()
        .column(vfs_link_override::Column::FileId)
        .from(vfs_link_override::Entity)
        .and_where(vfs_link_override::Column::MountId.eq(mount))
        .and_where(vfs_link_override::Column::GenSeq.eq(gen_seq))
        .order_by(vfs_link_override::Column::FileId, Order::Asc)
        .limit(remaining)
        .to_owned();
    let deleted = vfs_link_override::Entity::delete_many()
        .filter(vfs_link_override::Column::MountId.eq(mount))
        .filter(vfs_link_override::Column::GenSeq.eq(gen_seq))
        .filter(Expr::col(vfs_link_override::Column::FileId).in_subquery(files))
        .exec(tx)
        .await?;
    if deleted.rows_affected == remaining {
        return Ok(false);
    }

    if keep_slab {
        vfs_slab::Entity::insert(vfs_slab::ActiveModel {
            mount_id: Set(mount.clone()),
            gen_seq: Set(gen_seq),
            app_id: Set(row.app_id.clone()),
            workspace_id: Set(row.workspace_id.clone()),
        })
        .on_conflict(
            sea_orm::sea_query::OnConflict::columns([
                vfs_slab::Column::MountId,
                vfs_slab::Column::GenSeq,
            ])
            .do_nothing()
            .to_owned(),
        )
        .exec_without_returning(tx)
        .await?;
    } else {
        vfs_slab::Entity::delete_by_id((mount.clone(), gen_seq))
            .exec(tx)
            .await?;
    }
    Ok(true)
}

// A held generation can have an arbitrarily long queue after partial trims.
// Probe just its first key, then seek past the entire prefix if still active.
async fn next_reclaim_generation(
    db: &impl ConnectionTrait,
    mount: &str,
) -> CatalogResult<Option<i64>> {
    let active_gen = Query::select()
        .expr(Expr::val(1))
        .from(derived::Entity)
        .and_where(derived::Column::MountId.eq(mount))
        .and_where(
            Expr::col((derived::Entity, derived::Column::GenSeq)).eq(Expr::col((
                vfs_reclaim::Entity,
                vfs_reclaim::Column::GenSeq,
            ))),
        )
        .and_where(derived::Column::Phase.ne("released"))
        .to_owned();
    let mut after = 0;
    for _ in 0..=MAX_DERIVED_GENERATIONS {
        let Some((sequence, active)) = vfs_reclaim::Entity::find()
            .select_only()
            .column(vfs_reclaim::Column::GenSeq)
            .column_as(Expr::exists(active_gen.clone()), "active")
            .filter(vfs_reclaim::Column::MountId.eq(mount))
            .filter(vfs_reclaim::Column::GenSeq.gt(after))
            .order_by_asc(vfs_reclaim::Column::GenSeq)
            .into_tuple::<(i64, bool)>()
            .one(db)
            .await?
        else {
            return Ok(None);
        };
        if !active {
            return Ok(Some(sequence));
        }
        after = sequence;
    }
    Err(CatalogError::Schema)
}

async fn prune_reclaim(tx: &DatabaseTransaction, mount: &str) -> CatalogResult<bool> {
    let Some(gen_seq) = next_reclaim_generation(tx, mount).await? else {
        return Ok(false);
    };
    let parents = vfs_reclaim::Entity::find()
        .select_only()
        .column(vfs_reclaim::Column::ParentInode)
        .filter(vfs_reclaim::Column::MountId.eq(mount))
        .filter(vfs_reclaim::Column::GenSeq.eq(gen_seq))
        .order_by_asc(vfs_reclaim::Column::ParentInode)
        .limit(64)
        .into_tuple::<i64>()
        .all(tx)
        .await?;
    let mut remaining = PRUNE_BATCH;
    for parent_inode in parents {
        if !shared::is_slice_protected(tx, mount, gen_seq, parent_inode).await? {
            remaining -= reclaim_parent_slice(tx, mount, gen_seq, parent_inode, remaining).await?;
            if remaining == 0 {
                break;
            }
        }
        vfs_reclaim::Entity::delete_by_id((mount.to_owned(), gen_seq, parent_inode))
            .exec(tx)
            .await?;
    }
    cleanup_empty_slab(tx, mount, gen_seq).await?;
    if remaining < PRUNE_BATCH {
        subtract_entries(tx, mount, PRUNE_BATCH - remaining).await?;
    }
    Ok(true)
}

async fn subtract_entries(
    tx: &DatabaseTransaction,
    mount: &str,
    released: u64,
) -> CatalogResult<()> {
    let count = sql::number(released)?;
    let updated = mount::Entity::update_many()
        .col_expr(
            mount::Column::RealizedEntries,
            Expr::col(mount::Column::RealizedEntries).sub(count),
        )
        .filter(mount::Column::MountId.eq(mount))
        .filter(mount::Column::RealizedEntries.gte(count))
        .exec(tx)
        .await?;
    if updated.rows_affected != 1 {
        return Err(CatalogError::Schema);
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
    if let Some(previous) = &value.previous
        && let Some(old) =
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
    derived::Entity::update_many()
        .col_expr(derived::Column::Phase, Expr::val("current"))
        .filter(derived::Column::MountId.eq(mount))
        .filter(derived::Column::GenerationId.eq(id))
        .exec(tx)
        .await?;
    shared::commit_subtrees(tx, mount, row.gen_seq).await?;
    Ok(())
}
