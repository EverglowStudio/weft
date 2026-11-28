#![cfg(unix)]
use std::{
    fs,
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use weft_core::files::{FileStore, Manifest};
use weft_file_host::{Config, Error, FileHost};

fn config(root: &Path) -> Config {
    Config {
        data_root: root.to_owned(),
        ingest: weft_ingest::Config {
            lease_ms: 3000,
            call_timeout: Duration::from_secs(30),
            provider_capacity: Default::default(),
            max_staging_bytes: 8 * 1024 * 1024,
        },
        log_filter: "off".into(),
    }
}

fn seed(root: &Path, input: &Path, bytes: &[u8]) -> (Manifest, PathBuf) {
    let files = FileStore::open(root).unwrap();
    fs::write(input, bytes).unwrap();
    let manifest = files.import_file(input).unwrap();
    let path = files.ready_path(&manifest.hash).unwrap();
    (manifest, path)
}

#[tokio::test]
async fn external_cas_is_shared_preserved_and_reopened_without_a_library_cas() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().join("library");
    let cas = temporary.path().join("external cas");
    let original = b"existing immutable external content";
    let (old, object) = seed(&cas, &temporary.path().join("old.input"), original);
    fs::set_permissions(&cas, fs::Permissions::from_mode(0o755)).unwrap();
    fs::set_permissions(&object, fs::Permissions::from_mode(0o444)).unwrap();
    let old_metadata = fs::metadata(&object).unwrap();
    let host = FileHost::initialize_with_cas(config(&root), cas.clone())
        .await
        .unwrap();
    let identity = host.owner().identity().to_owned();
    assert_eq!(host.root(), std::path::absolute(&root).unwrap().as_path());
    assert_eq!(host.cas_root(), cas.as_path());
    assert!(!root.join("cas").exists());
    assert!(root.join("library.sqlite").is_file());
    assert!(root.join("logs").is_dir());
    assert!(root.join("staging").is_dir());
    assert!(Arc::ptr_eq(&host.files(), &host.owner().files().unwrap()));
    assert_eq!(host.files().ready_path(&old.hash).await.unwrap(), object);
    assert_eq!(fs::read(&object).unwrap(), original);
    let input = temporary.path().join("new.input");
    fs::write(&input, b"new external content").unwrap();
    let new = host.files().import_file(&input).await.unwrap();
    let new_path = host.files().ready_path(&new.hash).await.unwrap();
    assert!(new_path.starts_with(fs::canonicalize(&cas).unwrap()));
    assert_eq!(fs::read(new_path).unwrap(), b"new external content");
    assert_eq!(fs::metadata(&cas).unwrap().mode() & 0o777, 0o755);
    let after = fs::metadata(&object).unwrap();
    assert_eq!(
        (after.dev(), after.ino()),
        (old_metadata.dev(), old_metadata.ino())
    );
    assert_eq!(after.mode(), old_metadata.mode());
    host.close().await.unwrap();
    host.close().await.unwrap();
    assert_eq!(host.cas_root(), cas.as_path());
    // Standard open still requires its own local CAS. It does not infer this binding.
    assert!(FileHost::open(config(&root)).await.is_err());
    assert!(!root.join("cas").exists());
    let reopened = FileHost::open_with_cas(config(&root), cas).await.unwrap();
    assert_eq!(reopened.cas_root(), host.cas_root());
    assert_eq!(reopened.owner().identity(), identity);
    for manifest in [old, new] {
        let reader = reopened.files().open_reader(&manifest.hash).await.unwrap();
        assert_eq!(reader.manifest(), &manifest);
        reopened.files().ready_path(&manifest.hash).await.unwrap();
    }
    reopened.close().await.unwrap();
    assert_eq!(reopened.cas_root(), host.cas_root());
}

#[tokio::test]
async fn explicit_cas_selection_and_standard_entry_points_keep_their_own_roots() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().join("library");
    let host = FileHost::initialize(config(&root)).await.unwrap();
    let local_cas = host.root().join("cas");
    assert_eq!(host.cas_root(), local_cas.as_path());
    let input = temporary.path().join("local.input");
    fs::write(&input, b"standard local bytes").unwrap();
    let local = host.files().import_file(&input).await.unwrap();
    assert!(
        host.files()
            .ready_path(&local.hash)
            .await
            .unwrap()
            .starts_with(fs::canonicalize(root.join("cas")).unwrap())
    );
    host.close().await.unwrap();
    let cas = temporary.path().join("selected cas");
    let (external, path) = seed(
        &cas,
        &temporary.path().join("external.input"),
        b"selected bytes",
    );
    let selected = FileHost::open_with_cas(config(&root), cas.clone())
        .await
        .unwrap();
    assert_eq!(selected.cas_root(), cas.as_path());
    assert_eq!(
        selected.files().ready_path(&external.hash).await.unwrap(),
        path
    );
    assert!(selected.files().ready_path(&local.hash).await.is_err());
    selected.close().await.unwrap();
    assert_eq!(selected.cas_root(), cas.as_path());
    let standard = FileHost::open(config(&root)).await.unwrap();
    assert_eq!(standard.cas_root(), local_cas.as_path());
    assert!(standard.files().ready_path(&local.hash).await.is_ok());
    assert!(standard.files().ready_path(&external.hash).await.is_err());
    standard.close().await.unwrap();
    assert_eq!(standard.cas_root(), local_cas.as_path());
    assert_eq!(host.cas_root(), local_cas.as_path());
}

#[tokio::test]
async fn external_startup_failure_drains_the_original_services_and_never_falls_back() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().join("library");
    let cas = temporary.path().join("selected cas");
    let (manifest, object) = seed(&cas, &temporary.path().join("source"), b"keep these bytes");
    let mut invalid = config(&root);
    // The existing ingest validation runs after Owner has attached this CAS.
    invalid.ingest.call_timeout = Duration::ZERO;
    assert!(matches!(
        FileHost::initialize_with_cas(invalid, cas.clone()).await,
        Err(Error::Ingest(weft_ingest::Error::Invalid(_)))
    ));
    assert!(!root.join("cas").exists());
    assert_eq!(fs::read(&object).unwrap(), b"keep these bytes");
    let host = FileHost::open_with_cas(config(&root), cas.clone())
        .await
        .unwrap();
    assert_eq!(
        host.files().ready_path(&manifest.hash).await.unwrap(),
        object
    );
    host.close().await.unwrap();
    let invalid_cas = temporary.path().join("not-a-directory");
    fs::write(&invalid_cas, b"not CAS").unwrap();
    assert!(matches!(
        FileHost::open_with_cas(config(&root), invalid_cas.clone()).await,
        Err(Error::Files(_))
    ));
    assert_eq!(fs::read(invalid_cas).unwrap(), b"not CAS");
    assert!(!root.join("cas").exists());
    let reopened = FileHost::open_with_cas(config(&root), cas).await.unwrap();
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn library_creation_and_existing_only_guards_run_before_external_cas_open() {
    let temporary = tempfile::tempdir().unwrap();
    let missing_root = temporary.path().join("missing library");
    let untouched_cas = temporary.path().join("must remain missing");
    assert!(
        FileHost::open_with_cas(config(&missing_root), untouched_cas.clone())
            .await
            .is_err()
    );
    assert!(!missing_root.exists());
    assert!(!untouched_cas.exists());
    let existing_root = temporary.path().join("already exists");
    fs::create_dir(&existing_root).unwrap();
    assert!(
        FileHost::initialize_with_cas(config(&existing_root), untouched_cas.clone())
            .await
            .is_err()
    );
    assert!(!untouched_cas.exists());
    assert_eq!(fs::read_dir(existing_root).unwrap().count(), 0);
}
