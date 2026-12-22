//! Native ownership of the existing file, ingest, plugin, logging and Item services.
//! Product identities and account/route policy remain in the caller.
#![cfg(unix)]
#![deny(unsafe_code)]

mod error;
mod layout;
#[cfg(any(target_os = "macos", target_os = "linux"))]
pub mod mount;
mod reads;
#[cfg(test)]
mod startup_contracts;

pub use error::{Error, Result};
use futures::future::BoxFuture;
pub use reads::{MAX_READ_BYTES, ReadChunk};
use std::{
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};
use tracing::instrument::WithSubscriber;
use weft_core::{managed_files::ManagedFiles, peer::RouteConfig, service::Owner};
use weft_host_logging::Logging;
use weft_ingest::IngestRuntime;
use weft_plugin_host::{Attempt, Host, PluginHandle, Registration};
use weft_storage::Store;

pub const LOCAL_IMPORT_PLUGIN: &str = "weft.local-import";

#[derive(Clone, Debug)]
pub struct Config {
    pub data_root: PathBuf,
    pub ingest: weft_ingest::Config,
    pub log_filter: String,
}

/// One owned pre-Owner product check over this host's Store and selected CAS.
/// Both arguments clone the instances retained by Services; no new owner or pool
/// is opened. Return a fixed-message ConnectError with the typed cause as source.
/// The callback must finish its work before returning and must not start services.
pub type StartupCheck = Box<
    dyn FnOnce(
            Arc<Store>,
            weft_core::files::FileStore,
        ) -> BoxFuture<'static, std::result::Result<(), weft_core::ConnectError>>
        + Send,
>;

type Completion = weft_core::task::Owned<Result<()>>;

pub struct FileHost {
    services: Arc<Services>,
    closing: AtomicBool,
    done: Mutex<Option<Completion>>,
}

struct Services {
    read_tasks: tokio_util::task::TaskTracker,
    read_slots: Arc<tokio::sync::Semaphore>,
    read_failure: tokio::sync::watch::Sender<Option<Error>>,
    layout: Option<layout::Layout>,
    logging: Option<Arc<Logging>>,
    platform: Option<Arc<Store>>,
    owner: Option<Arc<Owner>>,
    files: Option<Arc<ManagedFiles>>,
    plugins: Option<Arc<Host>>,
    ingest: Option<Arc<IngestRuntime>>,
    file_store: Option<weft_core::files::FileStore>,
    cas_root: Option<PathBuf>,
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    read_cache: tokio::sync::OnceCell<(
        weft_file_cache::CacheLimits,
        Arc<weft_file_cache::FileCache>,
    )>,
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    mount: Mutex<Option<mount::Opening>>,
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    mount_failure: tokio::sync::watch::Sender<Option<Error>>,
}
impl Default for Services {
    fn default() -> Self {
        Self {
            read_tasks: tokio_util::task::TaskTracker::new(),
            read_slots: Arc::new(tokio::sync::Semaphore::new(16)),
            read_failure: tokio::sync::watch::channel(None).0,
            layout: None,
            logging: None,
            platform: None,
            owner: None,
            files: None,
            plugins: None,
            ingest: None,
            file_store: None,
            cas_root: None,
            #[cfg(any(target_os = "macos", target_os = "linux"))]
            read_cache: tokio::sync::OnceCell::new(),
            #[cfg(any(target_os = "macos", target_os = "linux"))]
            mount: Mutex::new(None),
            #[cfg(any(target_os = "macos", target_os = "linux"))]
            mount_failure: tokio::sync::watch::channel(None).0,
        }
    }
}

impl FileHost {
    /// Create a new private root. An existing path is rejected, even if it is empty.
    pub async fn initialize(config: Config) -> Result<Arc<Self>> {
        Self::launch(config, None, true, None, None).await
    }
    /// Reopen current native SQLite state; never create a database or repair its schema.
    pub async fn open(config: Config) -> Result<Arc<Self>> {
        Self::launch(config, None, false, None, None).await
    }

    /// Create a new private library with an explicitly selected external CAS.
    /// The caller validates its generation binding and owns source gates until
    /// this host has really closed. This does not prove a previous writer stopped.
    pub async fn initialize_with_cas(config: Config, cas_root: PathBuf) -> Result<Arc<Self>> {
        Self::launch(config, Some(cas_root), true, None, None).await
    }

    /// Reopen the existing library using the caller's validated CAS binding.
    /// Supply it on every open; no alternate root is inferred or persisted here.
    pub async fn open_with_cas(config: Config, cas_root: PathBuf) -> Result<Arc<Self>> {
        Self::launch(config, Some(cas_root), false, None, None).await
    }

    /// Initialize a fresh library, then await product admission before Owner.
    /// An external CAS retains the caller-owned binding/source-gate contract of
    /// initialize_with_cas. The check does not establish global CAS coverage.
    pub async fn initialize_checked(
        config: Config,
        cas_root: Option<PathBuf>,
        check: StartupCheck,
    ) -> Result<Arc<Self>> {
        Self::launch(config, cas_root, true, Some(check), None).await
    }

    /// Strictly open the platform, then await product admission before Owner.
    /// The same selected FileStore is attached only after the check succeeds.
    pub async fn open_checked(
        config: Config,
        cas_root: Option<PathBuf>,
        check: StartupCheck,
        route: Option<RouteConfig>,
    ) -> Result<Arc<Self>> {
        Self::launch(config, cas_root, false, Some(check), route).await
    }

    async fn launch(
        config: Config,
        cas_root: Option<PathBuf>,
        initialize: bool,
        check: Option<StartupCheck>,
        route: Option<RouteConfig>,
    ) -> Result<Arc<Self>> {
        // Dropping the opening observer leaves ownership with this task. Its
        // returned host is dropped (and drains) if nobody receives it.
        tokio::spawn(async move {
            let mut services = Services::default();
            let result = services
                .open(config, cas_root, initialize, check, route)
                .await;
            match result {
                Ok(()) => Ok(Arc::new(Self {
                    services: Arc::new(services),
                    closing: AtomicBool::new(false),
                    done: Mutex::new(None),
                })),
                Err(error) => Error::combine(Err(error), services.close().await),
            }
        })
        .await?
    }
    pub fn root(&self) -> &Path {
        &self.services.layout.as_ref().expect("opened layout").root
    }
    /// Return the selected path passed to this host's FileStore at open.
    /// This is the external CAS root or the standard library-local CAS path.
    /// The accessor adds no normalization or root validation.
    /// The path remains available during and after close.
    pub fn cas_root(&self) -> &Path {
        self.services.cas_root.as_deref().expect("opened CAS")
    }
    pub fn owner(&self) -> Arc<Owner> {
        self.services.owner.as_ref().expect("opened Owner").clone()
    }
    pub fn platform(&self) -> Arc<Store> {
        self.services
            .platform
            .as_ref()
            .expect("opened Store")
            .clone()
    }
    pub fn files(&self) -> Arc<ManagedFiles> {
        self.services.files.as_ref().expect("attached CAS").clone()
    }
    /// Attach this host's existing CAS to a caller-owned authenticated listener,
    /// enforcing live workspace-scoped authorization on both `FileService` RPCs
    /// and `FileHttp` GET/HEAD ticket reads.
    /// Configure once before serving; the caller must stop and join the listener
    /// before closing this host. This does not create another CAS writer/runtime.
    pub fn with_lan_files(
        &self,
        config: weft_core::lan::LanConfig,
        app_id: impl Into<String>,
        workspace_id: impl Into<String>,
    ) -> Result<weft_core::lan::LanConfig> {
        let _gate = self.done.lock().expect("host close");
        self.ensure_open()?;
        Ok(config.with_workspace_files(
            self.services.file_store.as_ref().expect("same CAS").clone(),
            self.owner(),
            app_id,
            workspace_id,
        ))
    }

    /// Attach this host's existing CAS to a caller-owned authenticated listener
    /// with explicit `FileScopeAuthorizer` and `TicketAuthorizer` hooks.
    pub fn with_lan_files_authorized(
        &self,
        config: weft_core::lan::LanConfig,
        authorize: weft_core::files::FileScopeAuthorizer,
        ticket_authorizer: weft_core::file_http::TicketAuthorizer,
    ) -> Result<weft_core::lan::LanConfig> {
        let _gate = self.done.lock().expect("host close");
        self.ensure_open()?;
        Ok(
            config.with_files(weft_core::lan::LanFileAccess::with_authorizers(
                self.services.file_store.as_ref().expect("same CAS").clone(),
                authorize,
                ticket_authorizer,
            )),
        )
    }
    pub fn ingest(&self) -> Arc<IngestRuntime> {
        self.services
            .ingest
            .as_ref()
            .expect("opened ingest")
            .clone()
    }
    pub fn plugins(&self) -> Arc<Host> {
        self.services
            .plugins
            .as_ref()
            .expect("opened plugins")
            .clone()
    }
    pub fn logging(&self) -> Arc<Logging> {
        self.services
            .logging
            .as_ref()
            .expect("opened logging")
            .clone()
    }
    pub fn is_closing(&self) -> bool {
        self.closing.load(Ordering::Acquire)
    }
    pub(crate) fn ensure_open(&self) -> Result<()> {
        if self.is_closing() {
            Err(Error::Closed)
        } else {
            Ok(())
        }
    }

    /// The private root is the local authorization boundary; listeners do not accept remote credentials.
    pub fn bind_local(&self, name: &str) -> Result<tokio::net::UnixListener> {
        let _gate = self.done.lock().expect("host close");
        self.ensure_open()?;
        self.services
            .layout
            .as_ref()
            .expect("opened layout")
            .bind(name)
    }

    /// Select alongside transport and shutdown signals. Normal explicit close
    /// is represented as Closed; worker failures keep their original typed cause.
    pub async fn wait_failure(&self) -> Error {
        let owner = self.owner();
        let stop = owner.lifetime();
        let logs = self.logging().observer();
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        {
            tokio::select! {
                error = owner.item_file_worker_failure() => error.into(),
                error = self.read_failure() => error,
                error = mount::wait_failure(&self.services) => error,
                result = logs.wait_stopped() => result.err().map(Error::from).unwrap_or(Error::Closed),
                _ = stop.cancelled() => Error::Closed,
            }
        }
        #[cfg(not(any(target_os = "macos", target_os = "linux")))]
        {
            tokio::select! {
                error = owner.item_file_worker_failure() => error.into(),
                error = self.read_failure() => error,
                result = logs.wait_stopped() => result.err().map(Error::from).unwrap_or(Error::Closed),
                _ = stop.cancelled() => Error::Closed,
            }
        }
    }
    pub async fn register_local_import(&self, registration: Registration) -> Result<PluginHandle> {
        self.ensure_open()?;
        if registration.plugin_id != LOCAL_IMPORT_PLUGIN {
            return Err(Error::Invalid("local-import registration required"));
        }
        Ok(self
            .plugins()
            .register(registration)
            .with_subscriber(self.logging().dispatch())
            .await?)
    }

    /// Return real `weft-local-import` target/sidecar observations without interpreting them as Item properties.
    /// Reuse the exact context for an explicitly submitted/resumed `weft-ingest` attempt.
    pub async fn resolve_local_source(
        &self,
        plugin: &PluginHandle,
        root: &Path,
    ) -> Result<(weft_plugin_sdk::Target, Vec<u8>)> {
        self.ensure_open()?;
        if plugin.manifest().plugin_id != LOCAL_IMPORT_PLUGIN || !root.is_absolute() {
            return Err(Error::Invalid(
                "local provider and absolute source required",
            ));
        }
        let root = root
            .to_str()
            .ok_or(Error::Invalid("UTF-8 source path required"))?;
        let context = serde_json::to_vec(&serde_json::json!({"root":root}))
            .map_err(|_| Error::Invalid("local context"))?;
        if context.len() > 8192 {
            return Err(Error::Invalid("local context exceeds 8 KiB"));
        }
        let attempt = Attempt::new(uuid::Uuid::now_v7().to_string(), 1)?;
        let target = plugin
            .describe(
                &attempt,
                weft_plugin_sdk::DiscoverRequest {
                    target: String::new(),
                    context: context.clone(),
                    ..Default::default()
                },
                std::time::Duration::from_secs(30),
            )
            .with_subscriber(self.logging().dispatch())
            .await?;
        Ok((target, context))
    }

    fn start_close(&self) -> Completion {
        let mut done = self.done.lock().expect("host close");
        if let Some(done) = done.as_ref() {
            return done.clone();
        }
        self.closing.store(true, Ordering::Release);
        self.ingest().begin_close();
        self.services.read_tasks.close();
        let services = self.services.clone();
        let task = tokio::spawn(async move { services.close().await });
        let completion =
            weft_core::task::Owned::observe(async move { task.await? }, Error::task_lost);
        *done = Some(completion.clone());
        completion
    }
    /// Detach native mount work while its callback transport is still available,
    /// then stop product transport. This joins all services before their Owner
    /// and releases the root lock only after actual completion, including errors.
    pub async fn close(&self) -> Result<()> {
        self.start_close().await
    }
}
impl Drop for FileHost {
    fn drop(&mut self) {
        if tokio::runtime::Handle::try_current().is_ok() {
            drop(self.start_close());
        } else if let Some(ingest) = &self.services.ingest {
            ingest.begin_close();
        }
    }
}

impl Services {
    async fn open(
        &mut self,
        config: Config,
        cas_root: Option<PathBuf>,
        initialize: bool,
        check: Option<StartupCheck>,
        route: Option<RouteConfig>,
    ) -> Result<()> {
        let local_cas = cas_root.is_none();
        self.layout = Some(
            tokio::task::spawn_blocking(move || {
                layout::Layout::open(&config.data_root, initialize, local_cas)
            })
            .await??,
        );
        let layout = self.layout.as_ref().expect("opened layout");
        let logs = layout.root.join("logs");
        let filter = config.log_filter;
        self.logging = Some(Arc::new(
            tokio::task::spawn_blocking(move || Logging::open(logs, &filter))
                .await?
                .map_err(|error| Error::LoggingInit(Arc::new(error)))?,
        ));
        let url = layout.database_url()?;
        self.platform = Some(Arc::new(if initialize {
            Store::open(&url).await?
        } else {
            Store::open_existing(&url).await?
        }));
        let connection = self.platform.as_ref().expect("opened Store").connection();
        if initialize {
            use weft_storage::sea_orm::TransactionTrait;
            let tx = connection
                .begin()
                .await
                .map_err(weft_storage::StoreError::from)?;
            weft_ingest::JobStore::ensure_schema(&tx).await?;
            tx.commit().await.map_err(weft_storage::StoreError::from)?;
        } else {
            weft_ingest::JobStore::validate_schema(connection).await?;
        }
        let cas = cas_root.unwrap_or_else(|| layout.root.join("cas"));
        let (files, cas) = tokio::task::spawn_blocking(move || {
            weft_core::files::FileStore::open(&cas).map(|files| (files, cas))
        })
        .await??;
        self.cas_root = Some(cas);
        // `weft-writeback` must share the very same CAS pins and disk writer ownership.
        self.file_store = Some(files.clone());
        if let Some(check) = check {
            check(
                self.platform.as_ref().expect("opened Store").clone(),
                files.clone(),
            )
            .await?;
        }
        self.owner = Some(Owner::open_existing_with_route(&url, route.as_ref()).await?);
        let owner = self.owner.as_ref().expect("opened Owner");
        if owner.identity()
            != self
                .platform
                .as_ref()
                .expect("opened Store")
                .identity()
                .await?
        {
            return Err(Error::Invalid(
                "Owner and ingest database identities differ",
            ));
        }
        owner.attach_files(files)?;
        self.files = Some(owner.files()?);
        self.plugins = Some(Arc::new(Host::with_capacity(
            config.ingest.provider_capacity,
        )));
        let refresh = Arc::downgrade(owner);
        let completion: weft_ingest::CompletionObserver = Arc::new(move || {
            let owner = refresh.clone();
            Box::pin(async move {
                owner
                    .upgrade()
                    .ok_or_else(|| {
                        weft_core::ConnectError::failed_precondition("host Owner closed")
                    })?
                    .storage_write(|_| Box::pin(async { Ok(()) }))
                    .await
            })
        });
        self.ingest = Some(Arc::new(
            IngestRuntime::open_with_completion(
                self.platform.as_ref().expect("opened Store").clone(),
                self.files.as_ref().expect("attached CAS").clone(),
                layout.root.join("staging"),
                config.ingest,
                completion,
            )
            .with_subscriber(self.logging.as_ref().expect("opened logging").dispatch())
            .await?,
        ));
        Ok(())
    }
    async fn close(&self) -> Result<()> {
        let mut result = Ok(());
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        {
            let opening = self.mount.lock().expect("mount initialization").clone();
            if let Some(opening) = opening {
                result = match opening.await {
                    Ok(mount) => mount.close().await,
                    Err(error) => Err(error),
                };
            }
            if let Some((_, cache)) = self.read_cache.get() {
                result = Error::combine(result, cache.close().await.map_err(Error::from));
            }
        }
        self.read_tasks.close();
        self.read_tasks.wait().await;
        if let Some(error) = self.read_failure.borrow().clone() {
            result = Error::combine(result, Err(error));
        }
        if let Some(ingest) = &self.ingest {
            result = Error::combine(result, ingest.close().await.map_err(Error::from));
        }
        if let Some(plugins) = &self.plugins {
            result = Error::combine(result, plugins.close().await.map_err(Error::from));
        }
        if let Some(owner) = &self.owner {
            result = Error::combine(result, owner.close().await.map_err(Error::from));
        }
        if let Some(files) = &self.files {
            result = Error::combine(result, files.close().await.map_err(Error::from));
        }
        if let Some(platform) = &self.platform {
            result = Error::combine(result, platform.close_pools().await.map_err(Error::from));
        }
        if let Some(logging) = &self.logging {
            if let Err(error) = &result {
                tracing::dispatcher::with_default(&logging.dispatch(), || {
                    if let Error::Cleanup { cause, cleanup } = error {
                        tracing::error!(target: "weft::file_host", operation = "close",
                            error = %cause, cleanup_error = %cleanup,
                            "file host cleanup failed");
                    } else {
                        tracing::error!(target: "weft::file_host", operation = "close",
                            error = %error, "file host cleanup failed");
                    }
                });
            }
            result = Error::combine(
                result,
                logging.close().await.map(|_| ()).map_err(Error::from),
            );
        }
        if let Some(layout) = &self.layout {
            layout.release();
        }
        result
    }
}
