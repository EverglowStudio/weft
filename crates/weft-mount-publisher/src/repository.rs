use crate::{Error, Result, native::Component};
use futures::{FutureExt, future::BoxFuture};
use std::{sync::Arc, time::Instant};
use weft_core::service::Owner;
use weft_mount_catalog::{
    AbandonStaged, AbandonmentReceipt, AttributeSnapshot, CatalogCursor, CatalogError,
    CatalogResult, CatalogStore, DesiredEntry, Entry, EntryKind, FileId, FileSnapshot, MAX_DEPTH,
    MAX_PAGE, MountConfig, OccurrenceId, PendingPublication, PublicationCallback,
    PublicationCallbackResult, PublicationIntent, StagedPublication,
};
use weft_storage::{
    DatabaseBackend, DatabaseError,
    items::{ItemList, ItemSpaceState},
};

#[derive(Clone)]
pub(crate) struct Repository {
    pub owner: Arc<Owner>,
    pub config: MountConfig,
}

impl Repository {
    pub(crate) async fn open(owner: Arc<Owner>, config: MountConfig) -> Result<Self> {
        let saved = config.clone();
        owner
            .storage(move |store| {
                async move {
                    Ok(async {
                        let catalog = CatalogStore::open(store).await?;
                        catalog.create_mount(&saved).await
                    }
                    .await)
                }
                .boxed()
            })
            .await??;
        Ok(Self { owner, config })
    }

    /// Preserve the catalog's typed error as the inner result. These futures
    /// must be retained by an owned queue: Owner skips a queued request when
    /// its observer disappears. The closure contains only SQL, never native I/O.
    pub(crate) async fn catalog<T, F>(&self, work: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(CatalogStore, String) -> BoxFuture<'static, CatalogResult<T>> + Send + 'static,
    {
        let mount = self.config.mount_id.clone();
        self.owner
            .storage(move |store| {
                async move {
                    // Measure Catalog work, including its gates, after actor dispatch.
                    // This does not isolate pool acquisition, BEGIN, or SQL time.
                    let started = Instant::now();
                    let result = work(CatalogStore::new(store), mount).await;
                    if let Err(CatalogError::Database(db_err)) = &result {
                        let elapsed = started.elapsed();
                        let safe = DatabaseError::from(db_err.as_ref().clone());
                        let sqlite_code = safe
                            .code()
                            .filter(|code| code.backend() == DatabaseBackend::Sqlite)
                            .and_then(|code| code.value().parse::<i32>().ok());
                        tracing::warn!(
                            target: "weft::db_failure",
                            entry = "publisher",
                            pool = "owner",
                            scope = "catalog_work",
                            op = "catalog",
                            elapsed_us = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX),
                            db_category = safe.category().as_str(),
                            sqlite_code,
                        );
                    }
                    Ok(result)
                }
                .boxed()
            })
            .await?
            .map_err(Error::from)
    }

    pub(crate) async fn entry(&self, id: OccurrenceId) -> Result<Entry> {
        self.catalog(move |catalog, mount| async move { catalog.get(&mount, id).await }.boxed())
            .await
    }

    /// Scheduling only: this is canonical current content, not native identity.
    pub(crate) async fn file(&self, id: FileId) -> Result<FileSnapshot> {
        self.catalog(move |catalog, mount| async move { catalog.file(&mount, id).await }.boxed())
            .await
    }

    pub(crate) async fn validate_native(&self, value: &Entry) -> Result<AttributeSnapshot> {
        let occurrence = value.occurrence_id;
        let incarnation = value.native_incarnation;
        self.catalog(move |catalog, mount| {
            async move {
                catalog
                    .validate_native(&mount, occurrence, incarnation)
                    .await
            }
            .boxed()
        })
        .await
    }

    pub(crate) async fn path(&self, parent: OccurrenceId) -> Result<Vec<Component>> {
        self.catalog(move |catalog, mount| {
            async move {
                let mut id = parent;
                let mut components = Vec::new();
                for _ in 0..MAX_DEPTH {
                    let entry = catalog.get(&mount, id).await?;
                    if !entry.present || entry.kind != EntryKind::Directory {
                        return Err(CatalogError::NotDirectory);
                    }
                    if id == OccurrenceId::ROOT {
                        components.reverse();
                        return Ok(components);
                    }
                    components.push(Component {
                        name: entry.name,
                        file_id: entry.file_id,
                    });
                    id = entry.parent;
                }
                Err(CatalogError::Capacity)
            }
            .boxed()
        })
        .await
    }

    /// Identity ancestry, including materialized temporary directory names.
    /// Recovery uses this bound rather than UUID order to find a parent barrier.
    pub(crate) async fn ancestor_occurrences(
        &self,
        parent: OccurrenceId,
    ) -> Result<Vec<OccurrenceId>> {
        self.catalog(move |catalog, mount| {
            async move {
                let mut id = parent;
                let mut result = Vec::new();
                for _ in 0..MAX_DEPTH {
                    let entry = catalog.get(&mount, id).await?;
                    result.push(id);
                    if id == OccurrenceId::ROOT {
                        return Ok(result);
                    }
                    id = entry.parent;
                }
                Err(CatalogError::Capacity)
            }
            .boxed()
        })
        .await
    }

    pub(crate) async fn cursor(&self) -> Result<CatalogCursor> {
        self.catalog(move |catalog, mount| async move { catalog.cursor(&mount).await }.boxed())
            .await
    }

    pub(crate) async fn state(&self) -> Result<ItemSpaceState> {
        let key = self.config.space.clone();
        self.owner
            .storage(move |store| async move { Ok(store.item_state(&key).await) }.boxed())
            .await?
            .map_err(Error::from)
    }

    pub(crate) async fn children(&self, parent: String, after: String) -> Result<ItemList> {
        let key = self.config.space.clone();
        self.owner
            .storage(move |store| {
                async move {
                    Ok(store
                        .item_children(&key, Some(&parent), &after, MAX_PAGE)
                        .await)
                }
                .boxed()
            })
            .await?
            .map_err(Error::from)
    }

    pub(crate) async fn parents(&self, child: String, after: String) -> Result<ItemList> {
        let key = self.config.space.clone();
        self.owner
            .storage(move |store| {
                async move { Ok(store.item_parents(&key, &child, &after, MAX_PAGE).await) }.boxed()
            })
            .await?
            .map_err(Error::from)
    }

    pub(crate) async fn desired(
        &self,
        parent: OccurrenceId,
        edge: String,
    ) -> Result<Option<DesiredEntry>> {
        self.catalog(move |catalog, mount| {
            async move { catalog.desired(&mount, parent, &edge).await }.boxed()
        })
        .await
    }

    pub(crate) async fn occurrence(
        &self,
        parent: OccurrenceId,
        edge: String,
    ) -> Result<Option<Entry>> {
        self.catalog(move |catalog, mount| {
            async move { catalog.occurrence(&mount, parent, &edge).await }.boxed()
        })
        .await
    }

    pub(crate) async fn named(&self, parent: OccurrenceId, name: String) -> Result<Option<Entry>> {
        self.catalog(move |catalog, mount| {
            async move { catalog.applied_lookup(&mount, parent, &name).await }.boxed()
        })
        .await
    }

    pub(crate) async fn child_after(
        &self,
        parent: OccurrenceId,
        after: OccurrenceId,
    ) -> Result<Option<Entry>> {
        self.catalog(move |catalog, mount| {
            async move {
                Ok(catalog
                    .realized_children(&mount, parent, after, 1)
                    .await?
                    .into_iter()
                    .next())
            }
            .boxed()
        })
        .await
    }

    pub(crate) async fn realized(
        &self,
        canonical: Option<String>,
        edge: Option<String>,
        after: OccurrenceId,
    ) -> Result<Vec<Entry>> {
        self.catalog(move |catalog, mount| {
            async move {
                catalog
                    .realized(
                        &mount,
                        canonical.as_deref(),
                        edge.as_deref(),
                        after,
                        MAX_PAGE,
                    )
                    .await
            }
            .boxed()
        })
        .await
    }

    pub(crate) async fn observed(&self, after: OccurrenceId) -> Result<Vec<Entry>> {
        self.catalog(move |catalog, mount| {
            async move { catalog.observed_directories(&mount, after, MAX_PAGE).await }.boxed()
        })
        .await
    }

    pub(crate) async fn pending(&self, after: String) -> Result<Vec<PendingPublication>> {
        self.catalog(move |catalog, mount| {
            async move { catalog.pending(&mount, &after, MAX_PAGE).await }.boxed()
        })
        .await
    }

    pub(crate) async fn prepare(&self, intent: PublicationIntent) -> Result<StagedPublication> {
        self.catalog(move |catalog, _| async move { catalog.prepare_staged(&intent).await }.boxed())
            .await
    }

    pub(crate) async fn staging(&self, operation: String) -> Result<StagedPublication> {
        self.catalog(move |catalog, mount| {
            async move {
                catalog
                    .staging(&mount, &operation)
                    .await?
                    .ok_or(CatalogError::NotFound)
            }
            .boxed()
        })
        .await
    }

    pub(crate) async fn callback(
        &self,
        operation: String,
        callback: PublicationCallback,
    ) -> Result<PublicationCallbackResult> {
        self.catalog(move |catalog, mount| {
            async move {
                catalog
                    .publication_callback(&mount, &operation, &callback)
                    .await
            }
            .boxed()
        })
        .await
    }

    pub(crate) async fn supersede(
        &self,
        original: PublicationIntent,
        replacement: PublicationIntent,
    ) -> Result<StagedPublication> {
        self.catalog(move |catalog, _| {
            async move {
                catalog.supersede(&original, &replacement).await?;
                catalog.prepare_staged(&replacement).await
            }
            .boxed()
        })
        .await
    }

    pub(crate) async fn abandon(&self, request: AbandonStaged) -> Result<AbandonmentReceipt> {
        self.catalog(move |catalog, _| {
            async move { catalog.abandon_staged(&request).await }.boxed()
        })
        .await
    }

    pub(crate) async fn advance(&self, expected: CatalogCursor, next: CatalogCursor) -> Result<()> {
        self.catalog(move |catalog, mount| {
            async move { catalog.advance_cursor(&mount, &expected, &next).await }.boxed()
        })
        .await
    }
}
