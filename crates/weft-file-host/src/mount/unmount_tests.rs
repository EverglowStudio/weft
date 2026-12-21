//! Publication preparation against real SQL/CAS and the actual publisher worker.
//! The root-descriptor contract opens the local OS root, not an FSKit volume.
use super::{host, id};
use crate::{Error, mount::extension_process_identity};
use std::{collections::BTreeSet, os::unix::fs::MetadataExt, time::Duration};
use tokio::sync::oneshot;
use weft_mount_bridge::{self as wire, MountService};
use weft_mount_publisher as publisher;

#[tokio::test]
async fn native_detach_reopens_only_after_clean_drain() {
    let (_temporary, host, mount) = host().await;
    let options = mount.inner.options.clone();
    let info = mount
        .bootstrap(wire::BootstrapRequest {
            mount_id: options.catalog.mount_id.clone(),
            process: extension_process_identity(std::process::id(), id()).unwrap(),
        })
        .await
        .unwrap();
    let mut stale = info.session.clone();
    stale.session_id = id();
    assert!(mount.detach(stale).await.is_err());
    let mut observed = Box::pin(mount.wait_native_detach());
    assert!(futures::poll!(&mut observed).is_pending());

    let (release, released) = oneshot::channel();
    mount.inner.background.spawn(async move {
        released.await.unwrap();
    });
    let mut detach = Box::pin(mount.detach(info.session));
    assert!(futures::poll!(&mut detach).is_pending());
    observed.await;
    mount.wait_native_detach().await;
    assert!(matches!(
        host.open_mount(options.clone()).await,
        Err(Error::Conflict)
    ));
    release.send(()).unwrap();
    detach.await.unwrap();
    assert!(futures::poll!(Box::pin(host.wait_failure())).is_pending());
    let reopened = host.open_mount(options).await.unwrap();
    assert!(futures::poll!(Box::pin(reopened.wait_native_detach())).is_pending());
    host.close().await.unwrap();
}

#[tokio::test]
async fn native_detach_preserves_abnormal_disconnect() {
    let (_temporary, host, mount) = host().await;
    let options = mount.inner.options.clone();
    let info = mount
        .bootstrap(wire::BootstrapRequest {
            mount_id: options.catalog.mount_id.clone(),
            process: extension_process_identity(std::process::id(), id()).unwrap(),
        })
        .await
        .unwrap();
    assert!(mount.disconnect(info.session.clone()).await.is_err());
    assert!(futures::poll!(Box::pin(mount.wait_native_detach())).is_pending());
    assert!(matches!(host.wait_failure().await, Error::Disconnected));
    assert!(mount.detach(info.session).await.is_err());
    assert!(matches!(
        host.open_mount(options).await,
        Err(Error::Conflict)
    ));
    host.close().await.unwrap_err();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prepare_unmount_owned_join_keeps_native_controls_available() {
    let (_temporary, host, mount) = host().await;
    let info = mount
        .bootstrap(wire::BootstrapRequest {
            mount_id: mount.inner.options.catalog.mount_id.clone(),
            process: extension_process_identity(std::process::id(), id()).unwrap(),
        })
        .await
        .unwrap();
    mount.native_ready(info.session.clone()).await.unwrap();
    let created = mount
        .create(wire::CreateRequest {
            session: info.session.clone(),
            operation_id: id(),
            parent: 2,
            name: "prepare.bin".into(),
            kind: wire::EntryKind::File,
            attributes: Default::default(),
        })
        .await
        .unwrap();
    let target = wire::ItemRequest {
        session: info.session.clone(),
        item: created.item.entry.identity(),
        native_incarnation: created.item.native_incarnation,
    };
    let opened = mount
        .open(wire::OpenRequest {
            target: target.clone(),
            handle_id: id(),
            mode: wire::OpenMode::Write,
        })
        .await
        .unwrap();
    let handle = wire::HandleRequest {
        session: info.session.clone(),
        handle_id: opened.handle_id,
    };
    let data = b"native controls remain alive".to_vec();
    mount
        .write(wire::WriteRequest {
            handle: handle.clone(),
            operation_id: id(),
            offset: 0,
            data: data.clone(),
        })
        .await
        .unwrap();

    // Pin one owned scheduler-tracker task at a deterministic barrier. This
    // observes the real tracker join; it does not emulate a native syscall.
    let (release, released) = oneshot::channel();
    mount.inner.background.spawn(async move {
        released.await.unwrap();
    });
    let mut observer = Box::pin(mount.prepare_unmount());
    assert!(futures::poll!(&mut observer).is_pending());
    drop(observer);
    assert!(!mount.inner.admission.lock().unwrap().closing);
    assert!(!mount.inner.background.is_empty());
    mount.synchronize(info.session.clone()).await.unwrap();
    assert_eq!(
        mount.flush(handle.clone()).await.unwrap().attributes.size,
        data.len() as u64
    );
    let mut repeated = Box::pin(mount.prepare_unmount());
    assert!(futures::poll!(&mut repeated).is_pending());
    release.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(2), repeated)
        .await
        .unwrap()
        .unwrap();
    mount.prepare_unmount().await.unwrap();
    assert!(mount.inner.background.is_closed());
    assert!(mount.inner.background.is_empty());
    assert!(matches!(
        mount.inner.publisher.reconcile(),
        Err(publisher::Error::Closed)
    ));
    assert!(
        !mount
            .inner
            .callbacks
            .sealed
            .load(std::sync::atomic::Ordering::Acquire)
    );
    {
        let admission = mount.inner.admission.lock().unwrap();
        assert!(!admission.closing);
        let native = admission.session.as_ref().unwrap();
        assert!(!native.drained && !native.detaching);
    }
    mount.synchronize(info.session.clone()).await.unwrap();
    assert_eq!(
        mount.flush(handle.clone()).await.unwrap().attributes.size,
        data.len() as u64
    );
    MountService::close(mount.as_ref(), handle.clone())
        .await
        .unwrap();
    MountService::close(mount.as_ref(), handle).await.unwrap();
    mount
        .reclaim(wire::ReclaimRequest {
            target,
            retain_id: created.item.retain_id.unwrap(),
        })
        .await
        .unwrap();
    assert_eq!(
        mount.inner.active.stats().leases,
        1,
        "session root survives"
    );
    assert!(matches!(
        mount.attach_mounted(host.root().to_owned()).await,
        Err(Error::Closed)
    ));
    mount.detach(info.session).await.unwrap();
    mount.close().await.unwrap();
    assert_eq!(mount.inner.active.stats().leases, 0);
    assert!(!host.owner().lifetime().is_cancelled());
    host.close().await.unwrap();
}

fn root_descriptors(root: &std::fs::Metadata) -> BTreeSet<i32> {
    let descriptors: Vec<_> = std::fs::read_dir("/dev/fd")
        .unwrap()
        .map(|entry| {
            entry
                .unwrap()
                .file_name()
                .to_str()
                .unwrap()
                .parse::<i32>()
                .unwrap()
        })
        .collect();
    // Close the directory enumeration before opening any temporary duplicates.
    descriptors
        .into_iter()
        .filter(|fd| {
            // The path's own metadata describes macOS /dev/fd, not the vnode.
            // Open a safe owned duplicate and drop it after reading metadata;
            // retain only the original integer, never a duplicate across await.
            std::fs::File::open(format!("/dev/fd/{fd}"))
                .and_then(|file| file.metadata())
                .is_ok_and(|metadata| metadata.dev() == root.dev() && metadata.ino() == root.ino())
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prepare_unmount_releases_real_publisher_root_after_observer_drop() {
    let (_temporary, host, mount) = host().await;
    // Isolate a descriptor-only `weft-mount-publisher` contract. Never run its projection planner
    // against the host OS root, and never claim this establishes an FSKit mount.
    mount.inner.scheduler_stop.cancel();
    mount.inner.background.close();
    mount.inner.background.wait().await;
    let root = std::fs::metadata("/").unwrap();
    assert_eq!(
        root.ino(),
        2,
        "the macOS OS root supplies catalog root inode 2"
    );
    let before = root_descriptors(&root);
    mount
        .inner
        .publisher
        .attach("/".into())
        .unwrap()
        .wait()
        .await
        .unwrap();
    let added: BTreeSet<_> = root_descriptors(&root)
        .difference(&before)
        .copied()
        .collect();
    assert_eq!(added.len(), 1, "actual publisher root descriptor is open");
    let lifecycle = mount.inner.lifecycle.lock().await;
    let mut observer = Box::pin(mount.prepare_unmount());
    assert!(futures::poll!(&mut observer).is_pending());
    drop(observer);
    assert!(added.is_subset(&root_descriptors(&root)));
    drop(lifecycle);
    // No observer polls the shared preparation during this wait. The owned
    // worker must independently finish and release the exact descriptor.
    tokio::time::timeout(Duration::from_secs(2), async {
        while !added.is_disjoint(&root_descriptors(&root)) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    mount.prepare_unmount().await.unwrap();
    mount.prepare_unmount().await.unwrap();
    assert!(matches!(
        mount.inner.publisher.reconcile(),
        Err(publisher::Error::Closed)
    ));
    assert!(!mount.inner.admission.lock().unwrap().closing);
    host.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prepare_unmount_retains_publisher_error_and_full_close_primary() {
    let (temporary, host, mount) = host().await;
    mount.inner.scheduler_stop.cancel();
    mount.inner.background.close();
    mount.inner.background.wait().await;
    assert!(
        mount
            .inner
            .publisher
            .attach(temporary.path().join("absent-publisher-root"))
            .unwrap()
            .wait()
            .await
            .is_err()
    );
    mount.inner.fail(Error::Disconnected);
    let first = mount.prepare_unmount().await.unwrap_err();
    let repeated = mount.prepare_unmount().await.unwrap_err();
    assert!(matches!(first, Error::Publisher(_)));
    assert_eq!(format!("{first:?}"), format!("{repeated:?}"));
    assert!(mount.inner.admission.lock().unwrap().closing);
    assert!(matches!(mount.wait_failure().await, Error::Disconnected));
    let first_close = mount.close().await.unwrap_err();
    let repeated_close = mount.close().await.unwrap_err();
    assert_eq!(format!("{first_close:?}"), format!("{repeated_close:?}"));
    match first_close {
        Error::Cleanup { cause, cleanup } => {
            assert!(matches!(*cause, Error::Disconnected));
            assert!(matches!(*cleanup, Error::Publisher(_)));
        }
        other => panic!("lost typed primary/cleanup error: {other:?}"),
    }
    assert!(host.close().await.is_err());
}
