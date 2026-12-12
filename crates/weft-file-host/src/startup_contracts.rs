//! Direct SQLite/CAS contracts for checked startup; no provider or network.
use super::{Config, Error, FileHost, StartupCheck};
use std::{fs::OpenOptions, path::Path, sync::Arc, time::Duration};
use tokio::sync::oneshot;
use weft_core::{
    ConnectError,
    files::{FileReader, FileStore, Manifest},
};
use weft_storage::{
    Store,
    sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Query},
    },
};

const WAIT: Duration = Duration::from_secs(30);

fn config(root: &Path) -> Config {
    Config {
        data_root: root.to_owned(),
        log_filter: "info".into(),
        ingest: weft_ingest::Config {
            lease_ms: 3_000,
            call_timeout: WAIT,
            provider_capacity: Default::default(),
            max_staging_bytes: 32 * 1024 * 1024,
        },
    }
}

fn assert_platform_closed(platform: &Store, root: &Path) {
    for connection in [platform.read_connection(), platform.connection()] {
        let pool = connection.get_sqlite_connection_pool();
        assert!(pool.is_closed());
        assert_eq!(pool.size(), 0);
    }
    match std::fs::metadata(root.join("library.sqlite-wal")) {
        Ok(wal) => assert_eq!(wal.len(), 0),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => panic!("cannot inspect WAL after close: {error}"),
    }
}

struct Seen {
    platform: Arc<Store>,
    manifest: Manifest,
    _reader: FileReader,
}

fn identity_check(next: String, observed: oneshot::Sender<Seen>) -> StartupCheck {
    Box::new(move |platform, files| {
        Box::pin(async move {
            // Mutate only this empty contract DB. Owner snapshots this identity at
            // construction: equality below detects an Owner started before the check.
            let update = Query::update()
                .table(Alias::new("weft_metadata"))
                .value(Alias::new("owner_id"), next)
                .to_owned();
            assert_eq!(
                platform
                    .connection()
                    .execute(&update)
                    .await
                    .unwrap()
                    .rows_affected(),
                1
            );
            let (manifest, reader) = tokio::task::spawn_blocking(move || {
                let source = tempfile::NamedTempFile::new().unwrap();
                std::fs::write(source.path(), b"checked startup selected CAS").unwrap();
                let manifest = files.import_file(source.path()).unwrap();
                let reader = files.open_reader(&manifest.hash).unwrap();
                (manifest, reader)
            })
            .await
            .unwrap();
            assert!(
                observed
                    .send(Seen {
                        platform,
                        manifest,
                        _reader: reader
                    })
                    .is_ok()
            );
            Ok(())
        })
    })
}

#[tokio::test]
async fn checked_initialize_and_reopen_run_before_owner_and_attach_the_same_cas() {
    tokio::time::timeout(WAIT, async {
        for external in [false, true] {
            let temporary = tempfile::tempdir().unwrap();
            let root = temporary.path().join("library");
            let cas = external.then(|| temporary.path().join("selected-cas"));
            for initialize in [true, false] {
                let identity = format!("owner-{}", uuid::Uuid::now_v7());
                let (tx, rx) = oneshot::channel();
                let check = identity_check(identity.clone(), tx);
                let host = if initialize {
                    FileHost::initialize_checked(config(&root), cas.clone(), check).await
                } else {
                    FileHost::open_checked(config(&root), cas.clone(), check, None).await
                }
                .unwrap();
                let seen = rx.await.unwrap();
                assert!(Arc::ptr_eq(&host.platform(), &seen.platform));
                assert_eq!(host.owner().identity(), identity);
                assert_eq!(host.cas_root(), cas.as_deref().unwrap_or(&root.join("cas")));
                let attached = host.services.file_store.as_ref().unwrap().clone();
                let expected = seen.manifest.clone();
                tokio::task::spawn_blocking(move || {
                    assert_eq!(attached.manifest(&expected.hash).unwrap(), expected);
                    // An independently opened FileStore would have zero pins.
                    assert_eq!(attached.pin_count(&expected.hash).unwrap(), 1);
                })
                .await
                .unwrap();
                drop(seen);
                host.close().await.unwrap();
                assert_platform_closed(&host.platform(), &root);
            }
            if external {
                assert!(!root.join("cas").exists());
            }
        }
    })
    .await
    .unwrap();
}

#[derive(Debug, thiserror::Error)]
#[error("private fixture primary")]
struct AdmissionFailure;

fn rejected() -> ConnectError {
    ConnectError::failed_precondition("product startup rejected").with_source(AdmissionFailure)
}

#[tokio::test]
async fn failed_check_preserves_its_typed_source_and_finishes_original_cleanup() {
    tokio::time::timeout(WAIT, async {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().join("library");
        let (tx, rx) = oneshot::channel();
        let error = FileHost::initialize_checked(
            config(&root),
            None,
            Box::new(move |platform, _| {
                Box::pin(async move {
                    assert!(tx.send(platform).is_ok());
                    Err(rejected())
                })
            }),
        )
        .await
        .err()
        .expect("startup must reject");
        let platform = rx.await.unwrap();
        let Error::Core(core) = &error else {
            panic!("typed Core failure expected");
        };
        assert!(core.source_arc().unwrap().is::<AdmissionFailure>());
        assert!(!core.to_string().contains("private fixture"));
        assert!(!error.to_string().contains("private fixture"));
        assert!(platform.identity().await.is_err());
        assert_platform_closed(&platform, &root);
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .open(root.join("host.lock"))
            .unwrap();
        lock.try_lock().unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn dropping_open_observer_leaves_callback_and_cleanup_owned_until_actual_unlock() {
    tokio::time::timeout(WAIT, async {
        for reject in [false, true] {
            let temporary = tempfile::tempdir().unwrap();
            let root = temporary.path().join("library");
            let (entered, ready) = oneshot::channel();
            let (release, gate) = oneshot::channel();
            let input = config(&root);
            let observer = tokio::spawn(async move {
                FileHost::initialize_checked(
                    input,
                    None,
                    Box::new(move |platform, _| {
                        Box::pin(async move {
                            assert!(entered.send(platform).is_ok());
                            gate.await.unwrap();
                            if reject { Err(rejected()) } else { Ok(()) }
                        })
                    }),
                )
                .await
            });
            let platform = ready.await.unwrap();
            observer.abort();
            let Err(join) = observer.await else {
                panic!("observer must be dropped");
            };
            assert!(join.is_cancelled());
            let lock = OpenOptions::new()
                .read(true)
                .write(true)
                .open(root.join("host.lock"))
                .unwrap();
            assert!(matches!(
                lock.try_lock(),
                Err(std::fs::TryLockError::WouldBlock)
            ));
            assert!(platform.identity().await.is_ok());
            release.send(()).unwrap();
            // Observe the original close's final lock release, not a guessed sleep.
            loop {
                match lock.try_lock() {
                    Ok(()) => break,
                    Err(std::fs::TryLockError::WouldBlock) => tokio::task::yield_now().await,
                    Err(error) => panic!("lock observation failed: {error}"),
                }
            }
            assert!(platform.identity().await.is_err());
            assert_platform_closed(&platform, &root);
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn strict_platform_reopen_rejects_before_invoking_the_product_check() {
    tokio::time::timeout(WAIT, async {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().join("library");
        let host = FileHost::initialize(config(&root)).await.unwrap();
        let update = Query::update()
            .table(Alias::new("weft_metadata"))
            .value(Alias::new("schema_version"), -1)
            .to_owned();
        host.platform().connection().execute(&update).await.unwrap();
        host.close().await.unwrap();
        let invoked = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let observed = invoked.clone();
        let result = FileHost::open_checked(
            config(&root),
            None,
            Box::new(move |_, _: FileStore| {
                observed.store(true, std::sync::atomic::Ordering::SeqCst);
                Box::pin(async { Ok(()) })
            }),
            None,
        )
        .await;
        assert!(result.is_err());
        assert!(!invoked.load(std::sync::atomic::Ordering::SeqCst));
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .open(root.join("host.lock"))
            .unwrap();
        lock.try_lock().unwrap();
    })
    .await
    .unwrap();
}
