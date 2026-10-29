//! Host ownership contracts only; no mounted syscall is emulated here.
use super::*;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::Notify;
use weft_mount_catalog::{
    CatalogError, DerivedBinding, DerivedDirectory, DerivedEntry, DerivedFuture, DerivedMount,
    DerivedNamespace, DerivedPage, DerivedPhase, DerivedPlan, OccurrenceId,
};
use weft_storage::items::{ItemError, ItemPropertyReadRequest, ItemReadPoint, RetainedItemInput};

#[derive(Default)]
struct Namespace {
    block_once: AtomicBool,
    fail: AtomicBool,
    entered: Notify,
    release: Notify,
}
impl DerivedNamespace for Namespace {
    fn prepare<'a>(
        &'a self,
        plan: &'a DerivedPlan,
        _input: &'a RetainedItemInput,
    ) -> DerivedFuture<'a, DerivedPlan> {
        Box::pin(async move {
            if self.block_once.swap(false, Ordering::SeqCst) {
                self.entered.notify_one();
                self.release.notified().await;
            }
            if self.fail.load(Ordering::SeqCst) {
                return Err(CatalogError::Unsupported);
            }
            Ok(plan.clone())
        })
    }
    fn page<'a>(
        &'a self,
        _binding: &'a DerivedBinding,
        _directory: &'a DerivedDirectory,
        after: &'a str,
        _limit: u32,
    ) -> DerivedFuture<'a, DerivedPage> {
        Box::pin(async move {
            Ok(DerivedPage {
                entries: vec![],
                through: after.into(),
                has_more: false,
            })
        })
    }
    fn lookup<'a>(
        &'a self,
        _binding: &'a DerivedBinding,
        _directory: &'a DerivedDirectory,
        _name: &'a str,
    ) -> DerivedFuture<'a, Option<DerivedEntry>> {
        Box::pin(async { Ok(None) })
    }
}

fn request(name: &str) -> DerivedMount {
    DerivedMount {
        boundary_id: id(),
        parent: OccurrenceId::ROOT,
        name: name.into(),
        plan: DerivedPlan {
            format: 1,
            bytes: b"one saved group".to_vec(),
            digest: "a".repeat(64),
            root: DerivedDirectory {
                key: name.as_bytes().to_vec(),
            },
        },
    }
}
async fn valid(host: &FileHost, input: &RetainedItemInput) -> std::result::Result<(), ItemError> {
    host.platform()
        .item_properties_at(
            &input.space,
            &ItemReadPoint::Retained(input.clone()),
            &ItemPropertyReadRequest {
                owners: vec![],
                paths: vec![],
                expected: input.version.clone(),
            },
        )
        .await
        .map(|_| ())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn derived_owned_prepare_drains_before_close_and_reopens_exact_token() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let namespace = Arc::new(Namespace::default());
        namespace.block_once.store(true, Ordering::SeqCst);
        let f = Fixture::with_namespace(Some(namespace.clone())).await;
        let task = tokio::spawn({
            let mount = f.mount.clone();
            async move { mount.prepare_derived(request("group")).await }
        });
        namespace.entered.notified().await;
        let catalog = CatalogStore::open(&f.host.platform()).await.unwrap();
        let before = catalog
            .derived_generations(&f.options.catalog.mount_id)
            .await
            .unwrap();
        assert_eq!(before.len(), 1);
        assert_eq!(before[0].phase, DerivedPhase::Preparing);
        valid(&f.host, &before[0].binding.input).await.unwrap();
        let mut close = tokio::spawn({
            let host = f.host.clone();
            async move { host.close().await }
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(30), &mut close)
                .await
                .is_err()
        );
        namespace.release.notify_one();
        let root = task.await.unwrap().unwrap();
        assert_eq!(root.nodes, 0);
        close.await.unwrap().unwrap();
        let reopened = FileHost::open(config(f.host.root())).await.unwrap();
        reopened.open_mount(f.options.clone()).await.unwrap();
        let catalog = CatalogStore::open(&reopened.platform()).await.unwrap();
        let saved = catalog
            .derived_generations(&f.options.catalog.mount_id)
            .await
            .unwrap();
        assert_eq!(saved[0].binding.input, before[0].binding.input);
        assert_eq!(saved[0].phase, DerivedPhase::Ready);
        valid(&reopened, &saved[0].binding.input).await.unwrap();
        // A crashed preparation has no root or native intent. Reopen releases
        // that precise owner, while keeping the unrelated ready candidate.
        let orphan = catalog
            .begin_derived(&f.options.catalog.mount_id, &request("unfinished"))
            .await
            .unwrap();
        reopened.close().await.unwrap();
        let again = FileHost::open(config(f.host.root())).await.unwrap();
        again.open_mount(f.options.clone()).await.unwrap();
        assert!(matches!(
            valid(&again, &orphan.binding.input).await,
            Err(ItemError::StaleVersion)
        ));
        valid(&again, &saved[0].binding.input).await.unwrap();
        assert_eq!(
            CatalogStore::open(&again.platform())
                .await
                .unwrap()
                .derived_generations(&f.options.catalog.mount_id)
                .await
                .unwrap()
                .len(),
            1
        );
        again.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn owned_publish_observer_loss_and_close_release_unadmitted_ready_candidate() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let namespace = Arc::new(Namespace::default());
        namespace.block_once.store(true, Ordering::SeqCst);
        let f = Fixture::with_namespace(Some(namespace.clone())).await;
        let request = request("owned-first-publish");
        let task = tokio::spawn({
            let mount = f.mount.clone();
            let request = request.clone();
            async move { mount.publish_derived(id(), request, None).await }
        });
        namespace.entered.notified().await;
        let catalog = CatalogStore::open(&f.host.platform()).await.unwrap();
        let candidate = catalog
            .derived_generations(&f.options.catalog.mount_id)
            .await
            .unwrap();
        assert_eq!(candidate.len(), 1);
        valid(&f.host, &candidate[0].binding.input).await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        // Close stops publisher admission, but must still join preparation and
        // the exact no-intent cleanup after its observer has disappeared.
        f.mount.prepare_unmount().await.unwrap();
        let mut close = tokio::spawn({
            let host = f.host.clone();
            async move { host.close().await }
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(30), &mut close)
                .await
                .is_err()
        );
        namespace.release.notify_one();
        close.await.unwrap().unwrap();
        let reopened = FileHost::open(config(f.host.root())).await.unwrap();
        let mount = reopened.open_mount(f.options.clone()).await.unwrap();
        let catalog = CatalogStore::open(&reopened.platform()).await.unwrap();
        assert!(
            catalog
                .derived_generations(&f.options.catalog.mount_id)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            catalog
                .pending_generations(&f.options.catalog.mount_id)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(matches!(
            valid(&reopened, &candidate[0].binding.input).await,
            Err(ItemError::StaleVersion)
        ));
        // This unmounted contract proves retry admission, not native publication.
        let retry = mount.prepare_derived(request.clone()).await.unwrap();
        assert_eq!(retry.boundary_id, request.boundary_id);
        reopened.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn derived_prepare_failure_releases_only_its_owner_and_keeps_host_open() {
    let namespace = Arc::new(Namespace::default());
    let f = Fixture::with_namespace(Some(namespace.clone())).await;
    let good = f.mount.prepare_derived(request("good")).await.unwrap();
    let catalog = CatalogStore::open(&f.host.platform()).await.unwrap();
    let good_input = catalog
        .derived_generations(&f.options.catalog.mount_id)
        .await
        .unwrap()[0]
        .binding
        .input
        .clone();
    namespace.fail.store(true, Ordering::SeqCst);
    assert!(matches!(
        f.mount.prepare_derived(request("unsupported")).await,
        Err(weft_file_host::Error::Catalog(CatalogError::Unsupported))
    ));
    while f.mount.refresh_derived().await.unwrap() {}
    let saved = catalog
        .derived_generations(&f.options.catalog.mount_id)
        .await
        .unwrap();
    assert_eq!(saved.len(), 1);
    assert_eq!(saved[0].binding.generation_id, good.generation_id);
    valid(&f.host, &good_input).await.unwrap();
    namespace.fail.store(false, Ordering::SeqCst);
    f.mount.prepare_derived(request("next")).await.unwrap();
    f.host.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn derived_requires_explicit_namespace_before_retaining_input() {
    let f = Fixture::new().await;
    assert!(matches!(
        f.mount.prepare_derived(request("group")).await,
        Err(weft_file_host::Error::Catalog(CatalogError::Unsupported))
    ));
    assert!(
        CatalogStore::open(&f.host.platform())
            .await
            .unwrap()
            .derived_generations(&f.options.catalog.mount_id)
            .await
            .unwrap()
            .is_empty()
    );
    f.host.close().await.unwrap();
}
