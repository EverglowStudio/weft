use crate::{
    CatalogCursor, CatalogError, CatalogResult, DesiredEntry, DirectoryPage, DirectoryPageError,
    Entry, EntryKind, MAX_PAGE, MountConfig, OccurrenceId,
    entities::{derived, entry, mount, object},
    graph, names, schema, sql, staging,
};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, Condition, DatabaseConnection, DatabaseTransaction, DbBackend,
    EntityTrait, QueryFilter, QueryOrder, QuerySelect, Set, TransactionTrait,
    sea_query::{Expr, ExprTrait, Query},
};
use weft_storage::Store;

/// A repository on the caller's platform connection. It owns no pool or tasks.
#[derive(Clone)]
pub struct CatalogStore {
    pub(crate) connection: DatabaseConnection,
    pub(crate) read_connection: DatabaseConnection,
    pub(crate) derived_namespace: Option<std::sync::Arc<dyn crate::DerivedNamespace>>,
    pub(crate) live_derived: crate::derived::live::Boundaries,
    pub(crate) derived_slot: tokio::sync::watch::Sender<()>,
}

impl CatalogStore {
    /// Construct a handle only; never creates, repairs, or migrates a schema.
    /// A host must explicitly initialize a new domain or use strict `open`.
    pub fn new(store: &Store) -> Self {
        Self {
            connection: store.connection().clone(),
            read_connection: store.read_connection().clone(),
            derived_namespace: None,
            live_derived: Default::default(),
            derived_slot: tokio::sync::watch::channel(()).0,
        }
    }

    #[cfg(test)]
    pub(crate) fn set_metric_callback(
        &mut self,
        callback: impl Fn(&sea_orm::metric::Info<'_>) + Send + Sync + 'static,
    ) {
        let callback = std::sync::Arc::new(callback);
        let read_callback = callback.clone();
        self.connection
            .set_metric_callback(move |info| callback(info));
        self.read_connection
            .set_metric_callback(move |info| read_callback(info));
    }

    /// Fixed product adapter on the same Store/Owner. It is never called while
    /// a catalog transaction or an Owner storage closure is held.
    pub fn with_derived_namespace(
        mut self,
        namespace: Option<std::sync::Arc<dyn crate::DerivedNamespace>>,
    ) -> Self {
        self.derived_namespace = namespace;
        self
    }

    /// Strict existing-schema open. This node-local catalog supports SQLite.
    pub async fn open(store: &Store) -> CatalogResult<Self> {
        let catalog = Self::new(store);
        catalog.check_backend()?;
        schema::validate(&catalog.connection).await?;
        Ok(catalog)
    }

    /// Explicit fresh-domain initialization. Never initializes the platform Store.
    pub async fn initialize(store: &Store) -> CatalogResult<Self> {
        let catalog = Self::new(store);
        let tx = catalog.begin().await?;
        let result = schema::initialize(&tx).await;
        sql::finish(tx, result).await?;
        Ok(catalog)
    }

    fn check_backend(&self) -> CatalogResult<()> {
        if self.connection.get_database_backend() != DbBackend::Sqlite {
            return Err(CatalogError::Invalid);
        }
        Ok(())
    }

    pub(crate) fn read_connection(&self) -> CatalogResult<&DatabaseConnection> {
        self.check_backend()?;
        Ok(&self.read_connection)
    }

    /// Immediate SQLite transactions fence file metadata before catalog SQL.
    /// Callers composing `weft-writeback` must roll back this entire transaction on any error.
    pub async fn begin(&self) -> CatalogResult<DatabaseTransaction> {
        self.begin_with(CatalogError::from).await
    }

    async fn begin_with<E: From<CatalogError>>(
        &self,
        begin_error: impl FnOnce(sea_orm::DbErr) -> E,
    ) -> Result<DatabaseTransaction, E> {
        self.check_backend()?;
        let tx = self
            .connection
            .begin_with_options(sea_orm::TransactionOptions {
                sqlite_transaction_mode: Some(sea_orm::SqliteTransactionMode::Immediate),
                ..Default::default()
            })
            .await
            .map_err(begin_error)?;
        if let Err(error) = weft_storage::lock_file_lifecycle(&tx).await {
            // Preserve the helper's safe database cause without exposing raw SQL.
            let primary = match error {
                weft_storage::StoreError::Database(error) => {
                    CatalogError::Item(weft_storage::items::ItemError::Database(error))
                }
                _ => CatalogError::Schema,
            };
            return sql::finish(tx, Err(primary)).await.map_err(E::from);
        }
        Ok(tx)
    }

    /// One deferred SQLite snapshot for the pure attribute readers. The Store
    /// and catalog must already be initialized or strictly opened. These paths
    /// neither retain file references nor perform lifecycle work, so they do
    /// not need the metadata-writer fence in `begin`.
    pub(crate) async fn attribute_read_snapshot(&self) -> CatalogResult<DatabaseTransaction> {
        self.check_backend()?;
        Ok(self.read_connection.begin_with_config(None, None).await?)
    }

    pub async fn create_mount(&self, config: &MountConfig) -> CatalogResult<Entry> {
        sql::uuid(&config.mount_id)?;
        sql::uuid(&config.root_item_id)?;
        sql::key(&config.space)?;
        if config.max_realized_entries == 0 {
            return Err(CatalogError::Invalid);
        }
        let maximum = sql::number(config.max_realized_entries)?;
        let tx = self.begin().await?;
        let result = async {
            schema::validate(&tx).await?;
            if let Some(old) = mount::Entity::find_by_id(config.mount_id.clone())
                .one(&tx)
                .await?
            {
                if old.app_id != config.space.app_id
                    || old.workspace_id != config.space.workspace_id
                    || old.root_item_id != config.root_item_id
                    || old.max_realized_entries != maximum
                {
                    return Err(CatalogError::Conflict);
                }
                return sql::snapshot(
                    &sql::entry(&tx, &config.mount_id, OccurrenceId::ROOT).await?,
                );
            }
            let epoch = graph::root(&tx, &config.space, &config.root_item_id).await?;
            mount::Entity::insert(mount::ActiveModel {
                mount_id: Set(config.mount_id.clone()),
                app_id: Set(config.space.app_id.clone()),
                workspace_id: Set(config.space.workspace_id.clone()),
                root_item_id: Set(config.root_item_id.clone()),
                next_occurrence_id: Set(3),
                next_derived_ordinal: Set(1),
                realized_entries: Set(1),
                max_realized_entries: Set(maximum),
                epoch: Set(epoch),
                through: Set(0),
            })
            .exec(&tx)
            .await?;
            let revision = sql::revision(&tx).await?;
            let root = entry::ActiveModel {
                mount_id: Set(config.mount_id.clone()),
                occurrence_id: Set(2),
                file_id: Set(2),
                native_incarnation: Set(2),
                parent: Set(2),
                entry_id: Set(None),
                bound_entry_id: Set(None),
                canonical_item_id: Set(config.root_item_id.clone()),
                name: Set(String::new()),
                live_name: Set(Some(String::new())),
                kind: Set("directory".into()),
                file_hash: Set(None),
                file_size: Set(None),
                media_type: Set(None),
                link_target: Set(None),
                revision: Set(sql::number(revision)?),
                content_revision: Set(None),
                reserved: Set(false),
                observed: Set(true),
                generation_id: Set(None),
            }
            .insert(&tx)
            .await?;
            sql::snapshot(&root)
        }
        .await;
        sql::finish(tx, result).await
    }

    /// Get the applied identity, including an unlinked identity retained for old FDs.
    pub async fn get(&self, mount: &str, id: OccurrenceId) -> CatalogResult<Entry> {
        if let Some(entry) =
            crate::derived::read::probe::get(self.read_connection()?, mount, id).await?
        {
            return Ok(entry);
        }
        let tx = self.attribute_read_snapshot().await?;
        let result = crate::derived::read::get(&tx, mount, id).await;
        sql::finish(tx, result).await
    }

    /// Get current shared inode attributes independently of a particular path.
    pub async fn file(&self, mount: &str, id: crate::FileId) -> CatalogResult<crate::FileSnapshot> {
        sql::uuid(mount)?;
        let db = self.read_connection()?;
        if entry::Entity::find()
            .filter(entry::Column::MountId.eq(mount))
            .filter(entry::Column::FileId.eq(sql::number(id.0)?))
            .filter(entry::Column::Reserved.eq(false))
            .one(db)
            .await?
            .is_none()
        {
            return Err(CatalogError::NotFound);
        }
        let value = object::Entity::find()
            .filter(object::Column::MountId.eq(mount))
            .filter(object::Column::FileId.eq(sql::number(id.0)?))
            .one(db)
            .await?
            .ok_or(CatalogError::NotFound)?;
        if value.file_size < 0 || value.revision < 0 {
            return Err(CatalogError::Schema);
        }
        Ok(crate::FileSnapshot {
            file_id: id,
            canonical_item_id: value.canonical_item_id,
            file: weft_storage::items::ItemFile {
                hash: value.file_hash,
                size: value.file_size as u64,
                media_type: value.media_type,
            },
            content_revision: value.revision as u64,
        })
    }

    pub async fn lookup(
        &self,
        mount: &str,
        parent: OccurrenceId,
        name: &str,
    ) -> CatalogResult<Entry> {
        self.lookup_with_generation(mount, parent, name, None).await
    }

    pub async fn lookup_with_generation(
        &self,
        mount: &str,
        public_parent: OccurrenceId,
        name: &str,
        activation: Option<&str>,
    ) -> CatalogResult<Entry> {
        use crate::derived::read::{self, Directory};
        if let Some(entry) = read::probe::lookup(
            self.read_connection()?,
            mount,
            public_parent,
            name,
            activation,
        )
        .await?
        {
            return Ok(entry);
        }
        let tx = self.attribute_read_snapshot().await?;
        let view = read::directory(&tx, mount, public_parent, activation).await;
        let parent = match view {
            Ok(Directory::Materialized {
                sequence,
                ordinal,
                children_gen,
                children_parent,
                public_inode,
                ..
            }) => {
                let result = read::lookup(
                    &tx,
                    mount,
                    public_parent,
                    name,
                    sequence,
                    ordinal,
                    children_gen,
                    children_parent,
                    public_inode,
                )
                .await;
                return sql::finish(tx, result).await;
            }
            Ok(Directory::Current(parent)) => sql::finish(tx, Ok(parent)).await?,
            Err(error) => return sql::finish(tx, Err(error)).await,
        };
        if name == "." || name == ".." {
            let tx = self.attribute_read_snapshot().await?;
            let result = async {
                let mut directory = sql::snapshot(&sql::entry(&tx, mount, public_parent).await?)?;
                if name == "." {
                    return Ok(directory);
                }
                crate::incarnation::public_parents::project(&tx, mount, &mut directory).await?;
                sql::snapshot(&sql::entry(&tx, mount, directory.parent).await?)
            }
            .await;
            return sql::finish(tx, result).await;
        }
        let tx = self.begin().await?;
        let result = lookup_current(
            &tx,
            mount,
            public_parent,
            parent,
            name,
            activation.is_none(),
            true,
        )
        .await
        .and_then(|entry| entry.ok_or(CatalogError::Schema));
        sql::finish(tx, result).await
    }

    /// Current directories use immutable Entry UUID order. Derived directories
    /// use their materialized generation and deterministic listing order.
    /// Two bounded keyset queries merge applied rows and previously unseen graph rows.
    pub async fn page(
        &self,
        mount: &str,
        parent: OccurrenceId,
        after: &str,
        limit: u32,
    ) -> CatalogResult<DirectoryPage> {
        self.page_with_generation(mount, parent, after, limit, None)
            .await
    }

    /// The host supplies an activation only while owning a directory callback
    /// lease. Frozen rows stay immutable; an ordinary page revalidates current.
    pub async fn page_with_generation(
        &self,
        mount: &str,
        parent: OccurrenceId,
        after: &str,
        limit: u32,
        lease_generation: Option<&str>,
    ) -> CatalogResult<DirectoryPage> {
        self.page_for_mount(mount, parent, after, limit, lease_generation)
            .await
            .map_err(CatalogError::from)
    }

    /// Preserve the exact failure stage for native directory enumeration.
    pub async fn page_for_mount(
        &self,
        mount: &str,
        parent: OccurrenceId,
        after: &str,
        limit: u32,
        lease_generation: Option<&str>,
    ) -> Result<DirectoryPage, DirectoryPageError> {
        let public_parent = parent;
        use crate::derived::read::{self, Directory};
        if let Some(page) = read::probe::page(
            self.read_connection()?,
            mount,
            parent,
            after,
            limit,
            lease_generation,
        )
        .await?
        {
            return Ok(page);
        }
        let tx = self.attribute_read_snapshot().await?;
        let view = read::directory(&tx, mount, public_parent, lease_generation).await;
        let parent = match view {
            Ok(Directory::Materialized {
                sequence,
                ordinal,
                children_gen,
                children_parent,
                ..
            }) => {
                let result = read::page(
                    &tx,
                    mount,
                    public_parent,
                    sequence,
                    ordinal,
                    children_gen,
                    children_parent,
                    after,
                    limit,
                )
                .await;
                return sql::finish(tx, result).await.map_err(Into::into);
            }
            Ok(Directory::Current(parent)) => sql::finish(tx, Ok(parent)).await?,
            Err(error) => return sql::finish(tx, Err(error)).await.map_err(Into::into),
        };
        if !(1..=MAX_PAGE).contains(&limit) {
            return Err(CatalogError::Invalid.into());
        }
        let (after_id, after_occurrence, saved_generation) = if after.is_empty() {
            (String::new(), 0, String::new())
        } else {
            let (saved_mount, saved_parent, id, occurrence, generation): (
                String,
                OccurrenceId,
                String,
                u64,
                String,
            ) = sql::decode(after).map_err(|_| CatalogError::Invalid)?;
            if saved_mount != mount {
                return Err(CatalogError::Invalid.into());
            }
            if saved_parent != public_parent {
                return Err(if generation.is_empty() {
                    CatalogError::Invalid.into()
                } else {
                    CatalogError::StaleDirectory.into()
                });
            }
            sql::uuid(&id)?;
            (id, sql::number(occurrence)?, generation)
        };
        let tx = self.begin_with(DirectoryPageError::BeginImmediate).await?;
        let result = async {
            let current_generation = match lease_generation {
                Some(generation) => generation.to_owned(),
                None => crate::generation::directory_generation(&tx, mount, public_parent).await?,
            };
            if !after.is_empty() && saved_generation != current_generation {
                return Err(CatalogError::StaleDirectory);
            }
            let mount = sql::mount(&tx, mount).await?;
            let chain = graph::ancestors(&tx, &mount.mount_id, parent).await?;
            let directory = chain.first().ok_or(CatalogError::Schema)?;
            // Only an actual page request observes a directory, including an
            // empty one. Publisher discovery uses observed_directories/desired.
            entry::Entity::update_many()
                .col_expr(entry::Column::Observed, Expr::val(true))
                .filter(entry::Column::MountId.eq(&mount.mount_id))
                .filter(entry::Column::OccurrenceId.eq(sql::number(parent.0)?))
                .exec(&tx)
                .await?;
            let applied = entry::Entity::find()
                .filter(entry::Column::MountId.eq(&mount.mount_id))
                .filter(entry::Column::Parent.eq(sql::number(parent.0)?))
                .filter(
                    Condition::any()
                        .add(entry::Column::EntryId.gt(&after_id))
                        .add(
                            Condition::all()
                                .add(entry::Column::EntryId.eq(&after_id))
                                .add(entry::Column::OccurrenceId.gt(after_occurrence)),
                        ),
                )
                .filter(entry::Column::LiveName.is_not_null())
                // Compilation roots are private, including generations created by older hosts.
                .filter(
                    Expr::col(entry::Column::OccurrenceId).not_in_subquery(
                        Query::select()
                            .column(derived::Column::RootInode)
                            .from(derived::Entity)
                            .and_where(derived::Column::MountId.eq(&mount.mount_id))
                            .to_owned(),
                    ),
                )
                .order_by_asc(entry::Column::EntryId)
                .order_by_asc(entry::Column::OccurrenceId)
                .limit(u64::from(limit) + 1)
                .all(&tx)
                .await?;
            let fresh = if directory.generation_id.is_some()
                || staging::subtree_barrier(&tx, &mount.mount_id, &chain).await?
            {
                Vec::new()
            } else {
                graph::unseen(&tx, &mount, directory, &after_id, limit + 1).await?
            };
            enum Row {
                Applied(entry::Model),
                Fresh(graph::GraphEntry),
            }
            let mut rows: Vec<((String, u64), Row)> = applied
                .into_iter()
                .map(|row| {
                    (
                        (
                            row.entry_id.clone().unwrap_or_default(),
                            row.occurrence_id as u64,
                        ),
                        Row::Applied(row),
                    )
                })
                .chain(
                    fresh
                        .into_iter()
                        .map(|row| ((row.edge_id.clone(), 0), Row::Fresh(row))),
                )
                .collect();
            rows.sort_by(|a, b| a.0.cmp(&b.0));
            let has_more = rows.len() > limit as usize;
            rows.truncate(limit as usize);
            let mut through = after.to_owned();
            let scope = crate::generation::frozen::Scope::for_parent(
                &tx,
                &mount.mount_id,
                parent,
                public_parent,
            )
            .await?;
            let mut entries = Vec::with_capacity(rows.len());
            for ((id, occurrence), row) in rows {
                through = sql::encode(&(
                    &mount.mount_id,
                    public_parent,
                    &id,
                    occurrence,
                    &current_generation,
                ))?;
                let mut value = match row {
                    Row::Applied(row) => match &scope {
                        Some(scope) => scope
                            .member(&tx, &mount.mount_id, &row, true)
                            .await?
                            .ok_or(CatalogError::Schema)?,
                        None => sql::snapshot(&row)?,
                    },
                    Row::Fresh(row) => {
                        let desired = graph::desired(&tx, &mount, directory, &row).await?;
                        // An unapplied replacement cannot silently occupy the old
                        // path. `weft-mount-publisher` must supply its exact replacement precondition.
                        if sql::named(&tx, &mount.mount_id, parent, &desired.name)
                            .await?
                            .is_some()
                            || staging::blocks(
                                &tx,
                                &mount.mount_id,
                                parent,
                                &desired.name,
                                &row.edge_id,
                            )
                            .await?
                            || graph::has_moved_source(&tx, &mount.mount_id, &row).await?
                        {
                            continue;
                        }
                        put(&tx, &mount.mount_id, None, &desired, false).await?
                    }
                };
                // A fresh candidate receives its durable occurrence here. The
                // cursor must pass that row as well, not return it again next page.
                through = sql::encode(&(
                    &mount.mount_id,
                    public_parent,
                    &id,
                    // An applied key belongs to the immutable storage row. A
                    // public native occurrence must never become its seek key.
                    if occurrence == 0 {
                        value.occurrence_id.0
                    } else {
                        occurrence
                    },
                    &current_generation,
                ))?;
                value.parent = public_parent;
                entries.push(value);
            }
            Ok(DirectoryPage {
                entries,
                through,
                has_more,
            })
        }
        .await;
        sql::finish(tx, result).await.map_err(Into::into)
    }

    /// Query one desired edge for `weft-mount-publisher`. Reading it never changes an applied row.
    pub async fn desired(
        &self,
        mount: &str,
        parent: OccurrenceId,
        edge: &str,
    ) -> CatalogResult<Option<DesiredEntry>> {
        let tx = self.begin().await?;
        let result = async {
            let mount = sql::mount(&tx, mount).await?;
            let chain = graph::ancestors(&tx, &mount.mount_id, parent).await?;
            let parent = chain.first().ok_or(CatalogError::Schema)?;
            if parent.generation_id.is_some() {
                // Immutable desired entries come from the same realized source,
                // never from a live DIRECTORY_RELATION with a similar UUID.
                return entry::Entity::find()
                    .filter(entry::Column::MountId.eq(&mount.mount_id))
                    .filter(entry::Column::Parent.eq(parent.occurrence_id))
                    .filter(entry::Column::EntryId.eq(edge))
                    .filter(entry::Column::LiveName.is_not_null())
                    .one(&tx)
                    .await?
                    .map(|row| {
                        let e = sql::snapshot(&row)?;
                        Ok(DesiredEntry {
                            parent: e.parent,
                            entry_id: e.entry_id.ok_or(CatalogError::Schema)?,
                            canonical_item_id: e.canonical_item_id,
                            name: e.name,
                            kind: e.kind,
                            file: e.file,
                            link_target: e.link_target,
                        })
                    })
                    .transpose();
            }
            match graph::edge(&tx, &sql::space(&mount), &parent.canonical_item_id, edge).await? {
                Some(row) => graph::desired(&tx, &mount, parent, &row).await.map(Some),
                None => Ok(None),
            }
        }
        .await;
        sql::finish(tx, result).await
    }

    /// Indexed existing path identity, including tombstones. A new reservation
    /// has not been materialized and is not an existing filesystem occurrence.
    pub async fn occurrence(
        &self,
        mount: &str,
        parent: OccurrenceId,
        edge: &str,
    ) -> CatalogResult<Option<Entry>> {
        sql::uuid(mount)?;
        sql::uuid(edge)?;
        let db = self.read_connection()?;
        let parent_row = sql::entry(db, mount, parent).await?;
        if parent_row.kind != "directory" || parent_row.reserved {
            return Err(CatalogError::NotDirectory);
        }
        sql::occurrence(db, mount, parent, edge)
            .await?
            .filter(|row| !row.reserved)
            .as_ref()
            .map(sql::snapshot)
            .transpose()
    }

    /// Exact applied destination precondition without lazy realization or a
    /// directory-observed side effect. Reserved names resolve only real stages.
    pub async fn applied_lookup(
        &self,
        mount: &str,
        parent: OccurrenceId,
        name: &str,
    ) -> CatalogResult<Option<Entry>> {
        sql::uuid(mount)?;
        let name = names::component(name)?;
        let tx = self.begin().await?;
        let result = async {
            graph::ancestors(&tx, mount, parent).await?;
            sql::named(&tx, mount, parent, &name)
                .await?
                .filter(|row| !row.reserved)
                .as_ref()
                .map(sql::snapshot)
                .transpose()
        }
        .await;
        sql::finish(tx, result).await
    }

    /// Bounded fan-out discovery; never enumerate all possible graph paths.
    pub async fn realized(
        &self,
        mount: &str,
        canonical: Option<&str>,
        edge: Option<&str>,
        after: OccurrenceId,
        limit: u32,
    ) -> CatalogResult<Vec<Entry>> {
        sql::uuid(mount)?;
        if !(1..=MAX_PAGE).contains(&limit) {
            return Err(CatalogError::Invalid);
        }
        let mut query = entry::Entity::find()
            .filter(entry::Column::GenerationId.is_null())
            .filter(entry::Column::MountId.eq(mount))
            .filter(entry::Column::Reserved.eq(false))
            .filter(entry::Column::OccurrenceId.gt(sql::number(after.0)?));
        query = query.filter(
            Condition::any()
                .add(entry::Column::BoundEntryId.is_not_null())
                .add(entry::Column::OccurrenceId.eq(2)),
        );
        if let Some(id) = canonical {
            sql::uuid(id)?;
            query = query.filter(entry::Column::CanonicalItemId.eq(id));
        }
        if let Some(id) = edge {
            sql::uuid(id)?;
            query = query.filter(entry::Column::EntryId.eq(id));
        }
        query
            .order_by_asc(entry::Column::OccurrenceId)
            .limit(u64::from(limit))
            .all(self.read_connection()?)
            .await?
            .iter()
            .map(sql::snapshot)
            .collect()
    }

    /// Directories actually enumerated by the filesystem. Does not observe or
    /// expand any directory merely by discovering it.
    pub async fn observed_directories(
        &self,
        mount: &str,
        after: OccurrenceId,
        limit: u32,
    ) -> CatalogResult<Vec<Entry>> {
        sql::uuid(mount)?;
        if !(1..=MAX_PAGE).contains(&limit) {
            return Err(CatalogError::Invalid);
        }
        entry::Entity::find()
            .filter(entry::Column::GenerationId.is_null())
            .filter(entry::Column::MountId.eq(mount))
            .filter(entry::Column::Observed.eq(true))
            .filter(
                Condition::any()
                    .add(entry::Column::BoundEntryId.is_not_null())
                    .add(entry::Column::OccurrenceId.eq(2)),
            )
            .filter(entry::Column::Reserved.eq(false))
            .filter(entry::Column::Kind.eq("directory"))
            .filter(entry::Column::LiveName.is_not_null())
            .filter(entry::Column::OccurrenceId.gt(sql::number(after.0)?))
            .order_by_asc(entry::Column::OccurrenceId)
            .limit(u64::from(limit))
            .all(self.read_connection()?)
            .await?
            .iter()
            .map(sql::snapshot)
            .collect()
    }

    /// Bounded postorder discovery for the publisher. Never visits graph edges
    /// or observes a directory. Only physically present realized children count.
    pub async fn realized_children(
        &self,
        mount: &str,
        parent: OccurrenceId,
        after: OccurrenceId,
        limit: u32,
    ) -> CatalogResult<Vec<Entry>> {
        sql::uuid(mount)?;
        if !(1..=MAX_PAGE).contains(&limit) {
            return Err(CatalogError::Invalid);
        }
        let tx = self.begin().await?;
        let result = async {
            let directory = sql::entry(&tx, mount, parent).await?;
            if directory.reserved || directory.kind != "directory" {
                return Err(CatalogError::NotDirectory);
            }
            entry::Entity::find()
                .filter(entry::Column::MountId.eq(mount))
                .filter(entry::Column::Parent.eq(sql::number(parent.0)?))
                .filter(entry::Column::OccurrenceId.ne(sql::number(parent.0)?))
                .filter(entry::Column::OccurrenceId.gt(sql::number(after.0)?))
                .filter(entry::Column::Reserved.eq(false))
                .filter(entry::Column::LiveName.is_not_null())
                .order_by_asc(entry::Column::OccurrenceId)
                .limit(u64::from(limit))
                .all(&tx)
                .await?
                .iter()
                .map(sql::snapshot)
                .collect()
        }
        .await;
        sql::finish(tx, result).await
    }

    pub async fn cursor(&self, mount: &str) -> CatalogResult<CatalogCursor> {
        let row = sql::mount(self.read_connection()?, mount).await?;
        Ok(CatalogCursor {
            epoch: row.epoch,
            through: row.through as u64,
        })
    }
}

// None is an unseen graph or frozen occurrence that must be realized under the writer fence.
pub(crate) async fn lookup_current(
    tx: &DatabaseTransaction,
    mount: &str,
    public_parent: OccurrenceId,
    parent: OccurrenceId,
    name: &str,
    check_generation: bool,
    realize: bool,
) -> CatalogResult<Option<Entry>> {
    let mount = sql::mount(tx, mount).await?;
    let chain = graph::ancestors(tx, &mount.mount_id, parent).await?;
    let directory = chain.first().ok_or(CatalogError::Schema)?;
    if check_generation && directory.generation_id.is_some() {
        crate::generation::directory_generation(tx, &mount.mount_id, public_parent).await?;
    }
    let name = names::component(name)?;
    if let Some(row) = sql::named(tx, &mount.mount_id, parent, &name).await? {
        if let Some(id) = crate::generation_target(&name)
            && derived::Entity::find_by_id((mount.mount_id.clone(), id))
                .filter(derived::Column::RootInode.eq(row.occurrence_id))
                .select_only()
                .column(derived::Column::RootInode)
                .into_tuple::<i64>()
                .one(tx)
                .await?
                .is_some()
        {
            return Err(CatalogError::NotFound);
        }
        if let Some(scope) =
            crate::generation::frozen::Scope::for_parent(tx, &mount.mount_id, parent, public_parent)
                .await?
        {
            return scope.member(tx, &mount.mount_id, &row, realize).await;
        }
        let mut entry = sql::snapshot(&row)?;
        entry.parent = public_parent;
        return Ok(Some(entry));
    }
    if directory.generation_id.is_some() || names::reserved(&name) {
        return Err(CatalogError::NotFound);
    }
    if staging::subtree_barrier(tx, &mount.mount_id, &chain).await? {
        return Err(CatalogError::NotFound);
    }
    for value in graph::lookup(tx, &mount, directory, &name).await? {
        // An existing occurrence is an applied snapshot, including tombstones.
        // A graph change cannot silently rename or resurrect it on lookup.
        if sql::occurrence(tx, &mount.mount_id, parent, &value.edge_id)
            .await?
            .is_some()
            || graph::has_moved_source(tx, &mount.mount_id, &value).await?
        {
            continue;
        }
        let desired = graph::desired(tx, &mount, directory, &value).await?;
        if desired.name == name
            && !staging::blocks(tx, &mount.mount_id, parent, &name, &value.edge_id).await?
        {
            if !realize {
                return Ok(None);
            }
            return put(tx, &mount.mount_id, None, &desired, false)
                .await
                .map(Some);
        }
    }
    Err(CatalogError::NotFound)
}

pub(crate) async fn allocate(
    tx: &DatabaseTransaction,
    mount_id: &str,
) -> CatalogResult<OccurrenceId> {
    Ok(OccurrenceId(allocate_many(tx, mount_id, 1).await? as u64))
}

pub(crate) async fn allocate_many(
    tx: &DatabaseTransaction,
    mount_id: &str,
    count: i64,
) -> CatalogResult<i64> {
    let row = sql::mount(tx, mount_id).await?;
    if count < 1
        || row.max_realized_entries - row.realized_entries < count
        || row
            .next_occurrence_id
            .checked_add(count)
            .is_none_or(|end| end > crate::derived::shared::FIRST_RESERVED_OCCURRENCE)
    {
        return Err(CatalogError::Capacity);
    }
    mount::Entity::update_many()
        .col_expr(
            mount::Column::NextOccurrenceId,
            Expr::col(mount::Column::NextOccurrenceId).add(count),
        )
        .col_expr(
            mount::Column::RealizedEntries,
            Expr::col(mount::Column::RealizedEntries).add(count),
        )
        .filter(mount::Column::MountId.eq(mount_id))
        .exec(tx)
        .await?;
    Ok(row.next_occurrence_id)
}

pub(crate) async fn put(
    tx: &DatabaseTransaction,
    mount: &str,
    existing: Option<OccurrenceId>,
    desired: &DesiredEntry,
    publish: bool,
) -> CatalogResult<Entry> {
    store_entry(tx, mount, existing, desired, publish, false).await
}

pub(crate) async fn reserve(
    tx: &DatabaseTransaction,
    mount: &str,
    desired: &DesiredEntry,
) -> CatalogResult<Entry> {
    store_entry(tx, mount, None, desired, false, true).await
}

async fn store_entry(
    tx: &DatabaseTransaction,
    mount: &str,
    existing: Option<OccurrenceId>,
    desired: &DesiredEntry,
    publish: bool,
    reserved: bool,
) -> CatalogResult<Entry> {
    sql::uuid(&desired.entry_id)?;
    sql::uuid(&desired.canonical_item_id)?;
    if names::component(&desired.name)? != desired.name
        || (desired.kind == EntryKind::File) != desired.file.is_some()
        || matches!(
            desired.kind,
            EntryKind::CycleLink | EntryKind::GenerationLink
        ) != desired.link_target.is_some()
    {
        return Err(CatalogError::Invalid);
    }
    if let Some(file) = &desired.file {
        sql::file(file)?;
    }
    let id = match existing {
        Some(id) => id,
        None => allocate(tx, mount).await?,
    };
    if id == OccurrenceId::ROOT {
        return Err(CatalogError::Invalid);
    }
    let observed = match existing {
        Some(id) => sql::entry(tx, mount, id).await?.observed,
        None => false,
    };
    if let Some(existing) = existing {
        let previous = sql::entry(tx, mount, existing).await?;
        if previous.kind == "file" {
            let current =
                crate::incarnation::object(tx, mount, &previous.canonical_item_id).await?;
            // Ordinary namespace mutation cannot turn an old physical object
            // into the current native generation during partial alias cutover.
            if previous.native_incarnation != current.native_incarnation {
                return Err(CatalogError::Conflict);
            }
        }
    }
    let revision = sql::revision(tx).await?;
    let object = if let Some(file) = &desired.file {
        Some(
            file_object(
                tx,
                mount,
                &desired.canonical_item_id,
                id,
                file,
                revision,
                publish,
            )
            .await?,
        )
    } else {
        None
    };
    let row = entry::ActiveModel {
        mount_id: Set(mount.into()),
        occurrence_id: Set(sql::number(id.0)?),
        parent: Set(sql::number(desired.parent.0)?),
        file_id: Set(object.as_ref().map_or(sql::number(id.0)?, |o| o.file_id)),
        native_incarnation: Set(object
            .as_ref()
            .map_or(sql::number(id.0)?, |o| o.native_incarnation)),
        entry_id: Set(Some(desired.entry_id.clone())),
        bound_entry_id: Set((!reserved).then(|| desired.entry_id.clone())),
        canonical_item_id: Set(desired.canonical_item_id.clone()),
        name: Set(desired.name.clone()),
        live_name: Set((!reserved).then(|| desired.name.clone())),
        kind: Set(match desired.kind {
            EntryKind::Directory => "directory",
            EntryKind::File => "file",
            EntryKind::CycleLink => "cycle",
            EntryKind::GenerationLink => crate::generation::DIRECTORY,
        }
        .into()),
        file_hash: Set(object.as_ref().map(|o| o.file_hash.clone())),
        file_size: Set(object.as_ref().map(|o| o.file_size)),
        media_type: Set(object.as_ref().map(|o| o.media_type.clone())),
        link_target: Set(if desired.kind == EntryKind::GenerationLink {
            None
        } else {
            desired.link_target.clone()
        }),
        revision: Set(sql::number(revision)?),
        content_revision: Set(object.as_ref().map(|o| o.revision)),
        reserved: Set(reserved),
        observed: Set(observed),
        generation_id: Set(
            (desired.kind == EntryKind::GenerationLink).then(|| desired.canonical_item_id.clone())
        ),
    };
    let row = if existing.is_some() {
        row.update(tx).await?
    } else {
        row.insert(tx).await?
    };
    let value = sql::snapshot(&row)?;
    if existing.is_none() && row.file_id == row.occurrence_id {
        crate::native::allocated(tx, mount, &value).await?;
    }
    Ok(value)
}

async fn file_object(
    tx: &DatabaseTransaction,
    mount: &str,
    canonical: &str,
    first: OccurrenceId,
    file: &weft_storage::items::ItemFile,
    revision: u64,
    publish: bool,
) -> CatalogResult<object::Model> {
    if let Some(old) = object::Entity::find_by_id((mount.to_owned(), canonical.to_owned()))
        .one(tx)
        .await?
    {
        // Visiting another alias cannot publish an as-yet-unapplied graph version.
        if !publish
            || (old.file_hash == file.hash
                && old.file_size as u64 == file.size
                && old.media_type == file.media_type)
        {
            return Ok(old);
        }
        if crate::entities::native_mount::Entity::find_by_id(mount.to_owned())
            .one(tx)
            .await?
            .is_some()
        {
            // A configured native mount requires actual Create/rename-over.
            // The graph-only apply entry point cannot update kernel objects.
            return Err(CatalogError::Conflict);
        }
        update_object(tx, mount, canonical, file, revision).await?;
        return object::Entity::find_by_id((mount.to_owned(), canonical.to_owned()))
            .one(tx)
            .await?
            .ok_or(CatalogError::Schema);
    }
    Ok(object::ActiveModel {
        mount_id: Set(mount.into()),
        canonical_item_id: Set(canonical.into()),
        file_id: Set(sql::number(first.0)?),
        native_incarnation: Set(sql::number(first.0)?),
        file_hash: Set(file.hash.clone()),
        file_size: Set(sql::number(file.size)?),
        media_type: Set(file.media_type.clone()),
        revision: Set(sql::number(revision)?),
    }
    .insert(tx)
    .await?)
}

pub(crate) async fn update_object(
    tx: &DatabaseTransaction,
    mount: &str,
    canonical: &str,
    file: &weft_storage::items::ItemFile,
    revision: u64,
) -> CatalogResult<()> {
    object::Entity::update_many()
        .col_expr(object::Column::FileHash, Expr::val(file.hash.clone()))
        .col_expr(object::Column::FileSize, Expr::val(sql::number(file.size)?))
        .col_expr(
            object::Column::MediaType,
            Expr::val(file.media_type.clone()),
        )
        .col_expr(object::Column::Revision, Expr::val(sql::number(revision)?))
        .filter(object::Column::MountId.eq(mount))
        .filter(object::Column::CanonicalItemId.eq(canonical))
        .exec(tx)
        .await?;
    entry::Entity::update_many()
        .col_expr(entry::Column::FileHash, Expr::val(file.hash.clone()))
        .col_expr(entry::Column::FileSize, Expr::val(sql::number(file.size)?))
        .col_expr(entry::Column::MediaType, Expr::val(file.media_type.clone()))
        .col_expr(entry::Column::Revision, Expr::val(sql::number(revision)?))
        .col_expr(
            entry::Column::ContentRevision,
            Expr::val(sql::number(revision)?),
        )
        .filter(entry::Column::MountId.eq(mount))
        .filter(entry::Column::CanonicalItemId.eq(canonical))
        .filter(entry::Column::Kind.eq("file"))
        .filter(entry::Column::GenerationId.is_null())
        .exec(tx)
        .await?;
    Ok(())
}

pub(crate) async fn hide(
    tx: &DatabaseTransaction,
    mount: &str,
    id: OccurrenceId,
) -> CatalogResult<u64> {
    if id == OccurrenceId::ROOT {
        return Err(CatalogError::Invalid);
    }
    let revision = sql::revision(tx).await?;
    entry::Entity::update_many()
        .col_expr(entry::Column::LiveName, Expr::val(Option::<String>::None))
        .col_expr(entry::Column::Revision, Expr::val(sql::number(revision)?))
        .filter(entry::Column::MountId.eq(mount))
        .filter(entry::Column::OccurrenceId.eq(sql::number(id.0)?))
        .exec(tx)
        .await?;
    Ok(revision)
}

#[cfg(test)]
mod file_lifecycle_contract {
    use super::*;
    use sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Query, Table},
    };
    use std::time::Duration;

    const WAIT: Duration = Duration::from_millis(100);
    const DEADLINE: Duration = Duration::from_secs(5);

    async fn platform() -> (tempfile::TempDir, Store, String) {
        let root = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", root.path().join("catalog.db").display());
        let store = Store::open(&url).await.unwrap();
        (root, store, url)
    }

    async fn metadata(db: &impl ConnectionTrait) -> (i32, String, i64, String) {
        let row = db
            .query_one(
                Query::select()
                    .columns([
                        Alias::new("schema_version"),
                        Alias::new("owner_id"),
                        Alias::new("writer_epoch"),
                        Alias::new("writer_holder_id"),
                    ])
                    .from(Alias::new("weft_metadata"))
                    .and_where(Expr::col(Alias::new("id")).eq(1)),
            )
            .await
            .unwrap()
            .unwrap();
        (
            row.try_get("", "schema_version").unwrap(),
            row.try_get("", "owner_id").unwrap(),
            row.try_get("", "writer_epoch").unwrap(),
            row.try_get("", "writer_holder_id").unwrap(),
        )
    }

    #[tokio::test]
    async fn missing_fence_row_rejects_before_catalog_sql_and_releases_pool() {
        let (_root, store, _) = platform().await;
        let original = metadata(store.connection()).await;
        store
            .connection()
            .execute(
                Query::delete()
                    .from_table(Alias::new("weft_metadata"))
                    .and_where(Expr::col(Alias::new("id")).eq(1)),
            )
            .await
            .unwrap();
        assert!(matches!(
            tokio::time::timeout(DEADLINE, CatalogStore::initialize(&store))
                .await
                .unwrap(),
            Err(CatalogError::Schema)
        ));
        let tables = store
            .connection()
            .query_all(
                Query::select()
                    .column(Alias::new("name"))
                    .from(Alias::new("sqlite_schema"))
                    .and_where(Expr::col(Alias::new("type")).eq("table"))
                    .and_where(Expr::col(Alias::new("name")).like("weft_mount%")),
            )
            .await
            .unwrap();
        assert!(tables.is_empty());
        store
            .connection()
            .execute(
                Query::insert()
                    .into_table(Alias::new("weft_metadata"))
                    .columns([
                        Alias::new("id"),
                        Alias::new("schema_version"),
                        Alias::new("owner_id"),
                        Alias::new("writer_epoch"),
                        Alias::new("writer_holder_id"),
                    ])
                    .values_panic([
                        1.into(),
                        original.0.into(),
                        original.1.clone().into(),
                        original.2.into(),
                        original.3.clone().into(),
                    ]),
            )
            .await
            .unwrap();
        let catalog = tokio::time::timeout(DEADLINE, CatalogStore::initialize(&store))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(metadata(store.connection()).await, original);
        drop(catalog);
        store.close().await.unwrap();
    }

    #[tokio::test]
    async fn helper_database_failure_retains_sanitized_class_and_releases_pool() {
        let (_root, store, _) = platform().await;
        let catalog = CatalogStore::new(&store);
        store
            .connection()
            .execute(Table::rename().table(
                Alias::new("weft_metadata"),
                Alias::new("contract_saved_metadata"),
            ))
            .await
            .unwrap();
        assert!(matches!(
            tokio::time::timeout(DEADLINE, catalog.begin())
                .await
                .unwrap(),
            Err(CatalogError::Item(
                weft_storage::items::ItemError::Database(_)
            ))
        ));
        // Use the same singleton pool after the failed owned transaction.
        store
            .connection()
            .execute(Table::rename().table(
                Alias::new("contract_saved_metadata"),
                Alias::new("weft_metadata"),
            ))
            .await
            .unwrap();
        let tx = tokio::time::timeout(DEADLINE, catalog.begin())
            .await
            .unwrap()
            .unwrap();
        sql::finish(tx, Ok(())).await.unwrap();
        drop(catalog);
        store.close().await.unwrap();
    }

    #[tokio::test]
    async fn immediate_begin_waits_and_original_finish_rolls_back_business_write() {
        let (_root, store, url) = platform().await;
        let other = Store::open_existing(&url).await.unwrap();
        let catalog = CatalogStore::new(&store);
        let original = metadata(store.connection()).await;
        let held = other
            .connection()
            .begin_with_options(sea_orm::TransactionOptions {
                sqlite_transaction_mode: Some(sea_orm::SqliteTransactionMode::Immediate),
                ..Default::default()
            })
            .await
            .unwrap();
        weft_storage::lock_file_lifecycle(&held).await.unwrap();
        let tx = {
            let waiting = catalog.begin();
            tokio::pin!(waiting);
            assert!(tokio::time::timeout(WAIT, &mut waiting).await.is_err());
            held.rollback().await.unwrap();
            tokio::time::timeout(DEADLINE, &mut waiting)
                .await
                .unwrap()
                .unwrap()
        };
        assert_eq!(metadata(&tx).await, original);
        tx.execute(
            Query::update()
                .table(Alias::new("weft_metadata"))
                .value(Alias::new("owner_id"), uuid::Uuid::now_v7().to_string())
                .and_where(Expr::col(Alias::new("id")).eq(1)),
        )
        .await
        .unwrap();
        assert!(matches!(
            sql::finish::<()>(tx, Err(CatalogError::Conflict)).await,
            Err(CatalogError::Conflict)
        ));
        assert_eq!(metadata(store.connection()).await, original);
        let retry = tokio::time::timeout(DEADLINE, catalog.begin())
            .await
            .unwrap()
            .unwrap();
        sql::finish(retry, Ok(())).await.unwrap();
        drop(catalog);
        other.close().await.unwrap();
        store.close().await.unwrap();
    }
}
