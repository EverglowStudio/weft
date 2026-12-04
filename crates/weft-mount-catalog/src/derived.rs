//! Immutable published views. Product pages are compiled outside catalog transactions.
mod equivalent;
pub(crate) mod live;
pub(crate) mod read;
mod realize;
mod retirement;

use crate::{
    CatalogError, CatalogResult, CatalogStore, DerivedBinding, DerivedGeneration,
    DerivedInputVersion, DerivedMount, DerivedPhase, DerivedPlan, DerivedReuse, DerivedSnapshot,
    DirectorySource, GenerationPublication, GenerationRootRef, OccurrenceId,
    entities::{derived, entry, generation, generation_publication, mount, vfs_entry},
    graph, names, sql,
};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait, IntoActiveModel, QueryFilter,
    QueryOrder, QuerySelect, Set,
    sea_query::{Expr, ExprTrait, Query},
};
use std::collections::BTreeSet;
use weft_storage::{
    Store,
    items::{ItemReadVersion, ItemSpaceKey},
};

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

/// Shared bound for current, prepared and still-retained immutable generations.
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
) -> CatalogResult<derived::Model> {
    let row = load(db, &candidate.mount_id, &previous.generation_id).await?;
    let proposed = decode(candidate)?.binding;
    if row.phase != "current"
        || row.boundary_id != candidate.boundary_id
        || decode(&row)?.binding != *previous
        || previous.input.space != proposed.input.space
        || previous.input.version.epoch != candidate.input_epoch
        || previous.input.version.change_head > proposed.input.version.change_head
        || previous.plan.digest != proposed.plan.digest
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
            .one(&self.connection)
            .await?)
    }

    /// A native file identity retains its access rule across publication and pruning.
    pub async fn derived_access_key(
        &self,
        mount: &str,
        file_id: crate::FileId,
    ) -> CatalogResult<Option<Vec<u8>>> {
        guarded_file_key(&self.connection, mount, sql::number(file_id.0)?).await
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
            let Some(row) = vfs_entry::Entity::find_by_id((
                mount.to_owned(),
                sql::number(expected.occurrence_id.0)?,
            ))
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
            let head = read::header(&tx, mount, row.generation_sequence).await?;
            head.activation(&tx, mount, None).await?;
            let header = load(&tx, mount, &head.generation_id).await?;
            let generation = decode(&header)?;
            let directory = if row.parent_inode == header.root_inode {
                generation.binding.plan.root.clone()
            } else {
                let parent = vfs_entry::Entity::find_by_id((mount.to_owned(), row.parent_inode))
                    .one(&tx)
                    .await?
                    .ok_or(CatalogError::Schema)?;
                if parent.kind != 1 || parent.generation_sequence != row.generation_sequence {
                    return Err(CatalogError::Schema);
                }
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
            if row.parent_inode == header.root_inode {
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
            if rows.len() as u64 >= MAX_DERIVED_GENERATIONS {
                return Err(CatalogError::Capacity);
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
            decode(&row)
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
        plan.validate()?;
        if plan.digest != current.plan.digest
            || plan.root != current.plan.root
            || plan.format != current.plan.format
            || target.space != current.input.space
            || target.version.epoch != current.input.version.epoch
            || target.version.change_head <= current.input.version.change_head
        {
            return Err(CatalogError::Conflict);
        }
        let tx = self.begin().await?;
        let result = async {
            let row = load(&tx, mount, &current.generation_id).await?;
            if row.phase != "current" || decode(&row)?.binding != *current {
                return Ok(false);
            }
            let state = Store::item_state_in_transaction(&tx, &target.space).await?;
            if ItemReadVersion::from(&state) != target.version {
                return Err(CatalogError::StaleDirectory);
            }
            advance_unchanged(&tx, row, target, &target.version, plan).await?;
            Ok(true)
        }
        .await;
        sql::finish(tx, result).await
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
        let mount = &candidate.mount_id;
        let next = load(&self.connection, mount, &candidate.generation_id).await?;
        let proposed = decode(&next)?.binding;
        if proposed.input.version.epoch != previous.input.version.epoch
            || proposed.input.version.change_head <= previous.input.version.change_head
        {
            return Ok(false);
        }
        let current = checked_previous(&self.connection, &next, previous).await?;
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
            let current = checked_previous(&tx, &row, previous).await?;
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
        sql::finish(tx, result).await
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
        check()?;
        plan.validate()?;
        if plan.digest != binding.plan.digest
            || plan.root != binding.plan.root
            || plan.format != binding.plan.format
        {
            return Err(CatalogError::Conflict);
        }
        let header = load(&self.connection, mount, &binding.generation_id).await?;
        if header.phase != "preparing" || decode(&header)?.binding != *binding {
            return Err(CatalogError::Conflict);
        }
        let prepared = DerivedBinding {
            plan: plan.clone(),
            ..binding.clone()
        };
        let prior = if let Some(reuse) = &reuse {
            if !reuse.dirty_directories.contains(&plan.root.key)
                || !reuse.dirty_subtrees.is_subset(reuse.dirty_directories)
            {
                return Err(CatalogError::Invalid);
            }
            let src = checked_previous(&self.connection, &header, reuse.previous).await?;
            Some(realize::Reuse {
                generation: src.gen_seq,
                root_inode: src.root_inode,
                dirty_directories: reuse.dirty_directories,
                dirty_subtrees: reuse.dirty_subtrees,
                root_append: reuse.root_append,
            })
        } else {
            None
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
        let reader = snapshot.map_or(namespace.as_ref(), |snapshot| snapshot.reader.as_ref());
        let count = realize::compile(self, &header, &prepared, prior, reader, check).await?;
        check()?;
        let tx = self.begin().await?;
        let result = async {
            check()?;
            let row = load(&tx, mount, &binding.generation_id).await?;
            if row.phase != "preparing" {
                return Err(CatalogError::Conflict);
            }
            let state = Store::item_state_in_transaction(&tx, &binding.input.space).await?;
            let live = ItemReadVersion::from(&state);
            if live != binding.input.version
                && (snapshot.is_none()
                    || !Store::item_can_publish_pinned(
                        &tx,
                        &binding.input.space,
                        &binding.input.version,
                        &live,
                    )
                    .await?)
            {
                return Err(CatalogError::StaleDirectory);
            }
            if let Some(reuse) = reuse {
                checked_previous(&tx, &row, reuse.previous).await?;
            }
            realize::finalize_links(&tx, mount, row.gen_seq).await?;
            let record = generation::Model {
                mount_id: mount.into(),
                generation_id: row.generation_id.clone(),
                boundary_id: row.boundary_id.clone(),
                root: row.root_inode,
                parent: row.parent,
                name: row.name.clone(),
                nodes: i64::from(count),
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

    /// Reclaim released rows without reusing an occurrence identifier.
    pub async fn prune_derived(&self, mount: &str) -> CatalogResult<bool> {
        let tx = self.begin().await?;
        let result = async {
            let row = derived::Entity::find()
                .filter(derived::Column::MountId.eq(mount))
                .filter(derived::Column::Phase.eq("released"))
                .order_by_asc(derived::Column::GenSeq)
                .one(&tx)
                .await?;
            if let Some(row) = row {
                prune_generation(&tx, &row).await?;
                return Ok(true);
            }
            Ok(false)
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
            derived::Entity::update_many()
                .col_expr(derived::Column::Phase, Expr::val("released"))
                .filter(derived::Column::MountId.eq(mount))
                .filter(derived::Column::GenerationId.eq(&candidate.generation_id))
                .exec(&tx)
                .await?;
            // Remove one bounded batch here. The maintenance loop drains larger candidates.
            prune_generation(&tx, &row).await?;
            Ok(true)
        }
        .await;
        sql::finish(tx, result).await
    }
}

async fn prune_generation(tx: &DatabaseTransaction, row: &derived::Model) -> CatalogResult<()> {
    let mount = &row.mount_id;
    const BATCH: u64 = 4096;
    let batch = Query::select()
        .column(vfs_entry::Column::ChildInode)
        .from(vfs_entry::Entity)
        .and_where(Expr::col(vfs_entry::Column::MountId).eq(mount.clone()))
        .and_where(Expr::col(vfs_entry::Column::GenerationSequence).eq(row.gen_seq))
        .order_by(vfs_entry::Column::ChildInode, sea_orm::Order::Asc)
        .limit(BATCH)
        .to_owned();
    let removed = vfs_entry::Entity::delete_many()
        .filter(vfs_entry::Column::MountId.eq(mount))
        .filter(Expr::col(vfs_entry::Column::ChildInode).in_subquery(batch))
        .exec(tx)
        .await?
        .rows_affected;
    let mut released = removed;
    if removed < BATCH {
        released += entry::Entity::delete_by_id((mount.clone(), row.root_inode))
            .exec(tx)
            .await?
            .rows_affected;
        generation::Entity::delete_by_id((mount.clone(), row.generation_id.clone()))
            .exec(tx)
            .await?;
        derived::Entity::delete_by_id((mount.clone(), row.generation_id.clone()))
            .exec(tx)
            .await?;
    }
    subtract_entries(tx, mount, released).await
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
    Ok(())
}
