//! P1-01 regressions: visible initialization paths do not prove a successful
//! file/directory sync. These are syscall-boundary injections, not power loss.
use super::*;
use crate::fault::{Fault, Faults};

const BASE: &[u8] = b"initial bytes";

fn assert_sync_failure<T>(result: Result<T>, fault: Fault) {
    match result {
        Err(Error::Io(error)) => assert_eq!(
            error.to_string(),
            format!("injected {fault:?} failure before sync_all")
        ),
        Err(error) => panic!("expected {fault:?} sync failure, got {error:?}"),
        Ok(_) => panic!("admitted success before {fault:?} completed"),
    }
}

async fn open_faulted(f: &Fixture, faults: &Faults) -> Result<Writeback> {
    Writeback::open_owned(
        f.store.clone(),
        f.files.clone(),
        f.dirty(),
        limits(),
        f.file_use().await,
        faults.clone(),
    )
    .await
}

async fn reopen_faulted(f: &Fixture, faults: &Faults) -> Result<Writeback> {
    // Reopen the actual SQLite file and runtime. Reuse the immutable CAS handle
    // so CAS initialization cannot incidentally sync the dirty root's parent.
    let store = Arc::new(Store::open(&f.url()).await.unwrap());
    Writeback::open_owned(
        store,
        f.files.clone(),
        f.dirty(),
        limits(),
        f.file_use().await,
        faults.clone(),
    )
    .await
}

async fn try_handle(f: &Fixture, runtime: &Writeback) -> Result<WriteHandle> {
    runtime
        .open_write(
            f.request.clone(),
            f.source(),
            CancellationToken::new(),
            f.file_use().await,
        )?
        .wait()
        .await
}

async fn assert_initializing(f: &Fixture, runtime: &Writeback) {
    let snapshot = runtime
        .snapshot(f.request.session_id.clone(), f.file_use().await)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(snapshot.request, f.request);
    assert_eq!(snapshot.phase, Phase::Initializing);
    assert_eq!(snapshot.durable_revision, 0);
    assert_eq!(snapshot.operations, 0);
    assert_eq!(snapshot.size, BASE.len() as u64);
    assert_eq!(snapshot.retained_payload_bytes, 0);
    assert!(snapshot.pending.is_none());
    assert_eq!(
        runtime
            .list(String::new(), MAX_PAGE, f.file_use().await)
            .unwrap()
            .wait()
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(
        f.dirty()
            .join(format!("{}.work", f.request.session_id))
            .is_file()
    );
    assert_eq!(f.files.pin_count(&f.request.initial_file.hash).unwrap(), 0);
}

async fn truncate_and_reopen(f: &Fixture, runtime: Writeback, retained_failure: Option<Fault>) {
    let h = try_handle(f, &runtime).await.unwrap();
    assert_eq!(h.request(), &f.request);
    assert_eq!(contents(&h, BASE.len(), &f.files).await, BASE);
    let snapshot = runtime
        .snapshot(f.request.session_id.clone(), f.file_use().await)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(snapshot.phase, Phase::Dirty);
    assert_eq!(snapshot.durable_revision, 1);

    // No ordinary write/redo fsync may accidentally repair the directory gap.
    let operation = id();
    let receipt = h
        .truncate(
            operation.clone(),
            4,
            CancellationToken::new(),
            f.file_use().await,
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(receipt.durable_revision, 2);
    assert_eq!(receipt.size, 4);
    assert_eq!(contents(&h, 4, &f.files).await, &BASE[..4]);
    for entry in std::fs::read_dir(f.dirty()).unwrap() {
        assert!(
            !entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .ends_with(".redo")
        );
    }
    assert_eq!(f.file().await, f.request.initial_file);
    drop(h);
    match retained_failure {
        Some(fault) => assert_sync_failure(runtime.close().await, fault),
        None => runtime.close().await.unwrap(),
    }
    drop(runtime);

    let reopened = reopen_faulted(f, &Faults::default()).await.unwrap();
    let h = reopened
        .resume(f.request.session_id.clone(), f.file_use().await)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(h.request(), &f.request);
    assert_eq!(contents(&h, 4, &f.files).await, &BASE[..4]);
    assert_eq!(
        reopened
            .mutation_receipt(f.request.session_id.clone(), operation, f.file_use().await)
            .unwrap()
            .wait()
            .await
            .unwrap(),
        Some(receipt)
    );
    drop(h);
    reopened.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn root_initialization_retries_parent_owner_file_and_owner_directory_sync() {
    for fault in [
        Fault::RootParentSync,
        Fault::OwnerFileSync,
        Fault::OwnerDirectorySync,
    ] {
        let f = Fixture::new(BASE).await;
        let faults = Faults::default();
        let mut previous_owner = None;
        for _ in 0..2 {
            faults.arm(fault);
            assert_sync_failure(reopen_faulted(&f, &faults).await, fault);
            assert!(f.dirty().is_dir());
            let owner_path = f.dirty().join("owner.json");
            if matches!(fault, Fault::RootParentSync) {
                assert!(!owner_path.exists());
            } else {
                let bytes = std::fs::read(owner_path).unwrap();
                let owner: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                assert!(owner["root_id"].as_str().is_some());
                if let Some(previous) = previous_owner.replace(bytes.clone()) {
                    assert_eq!(previous, bytes);
                }
            }
        }
        let runtime = reopen_faulted(&f, &faults).await.unwrap();
        if let Some(previous) = previous_owner {
            assert_eq!(
                std::fs::read(f.dirty().join("owner.json")).unwrap(),
                previous
            );
        }
        assert!(
            runtime
                .list(String::new(), MAX_PAGE, f.file_use().await)
                .unwrap()
                .wait()
                .await
                .unwrap()
                .is_empty()
        );
        truncate_and_reopen(&f, runtime, None).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn initializing_sync_failure_recover_same_session_retry_then_truncate() {
    for fault in [
        Fault::InitializingFileSync,
        Fault::InitializingDirectorySync,
    ] {
        let f = Fixture::new(BASE).await;
        let faults = Faults::default();
        let runtime = open_faulted(&f, &faults).await.unwrap();
        faults.arm(fault);
        assert_sync_failure(try_handle(&f, &runtime).await, fault);
        assert_initializing(&f, &runtime).await;

        faults.arm(fault);
        assert_sync_failure(
            runtime.recover(f.file_use().await).unwrap().wait().await,
            fault,
        );
        assert!(matches!(
            runtime
                .resume(f.request.session_id.clone(), f.file_use().await)
                .unwrap()
                .wait()
                .await,
            Err(Error::RecoveryRequired)
        ));
        assert_initializing(&f, &runtime).await;

        runtime
            .recover(f.file_use().await)
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_initializing(&f, &runtime).await;
        faults.arm(fault);
        assert_sync_failure(try_handle(&f, &runtime).await, fault);
        // Existing Initializing work was hydrated, but no Dirty fact/handle was
        // admitted when its final file/directory durability barrier failed.
        assert_eq!(
            std::fs::read(f.dirty().join(format!("{}.work", f.request.session_id))).unwrap(),
            BASE
        );
        assert_initializing(&f, &runtime).await;

        runtime
            .recover(f.file_use().await)
            .unwrap()
            .wait()
            .await
            .unwrap();
        truncate_and_reopen(&f, runtime, Some(fault)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn initializing_sync_failure_reopen_same_session_retry_then_truncate() {
    for fault in [
        Fault::InitializingFileSync,
        Fault::InitializingDirectorySync,
    ] {
        let f = Fixture::new(BASE).await;
        let faults = Faults::default();
        let runtime = open_faulted(&f, &faults).await.unwrap();
        faults.arm(fault);
        assert_sync_failure(try_handle(&f, &runtime).await, fault);
        assert_initializing(&f, &runtime).await;
        assert_sync_failure(runtime.close().await, fault);
        drop(runtime);

        for _ in 0..2 {
            faults.arm(fault);
            assert_sync_failure(reopen_faulted(&f, &faults).await, fault);
        }
        let runtime = reopen_faulted(&f, &faults).await.unwrap();
        assert_initializing(&f, &runtime).await;
        faults.arm(fault);
        assert_sync_failure(try_handle(&f, &runtime).await, fault);
        assert_initializing(&f, &runtime).await;
        assert_sync_failure(runtime.close().await, fault);
        drop(runtime);

        let runtime = reopen_faulted(&f, &faults).await.unwrap();
        assert_initializing(&f, &runtime).await;
        truncate_and_reopen(&f, runtime, None).await;
    }
}
