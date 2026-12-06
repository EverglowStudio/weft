//! Real catalog publication and MountService reads, without an OS mount.
use super::{host_with_namespace, id};
use crate::mount::{MountHost, extension_process_identity};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::sync::Notify;
use weft_mount_bridge::{self as wire, MountService};
use weft_mount_catalog as catalog;
use weft_storage::items::{ItemContentKind, ItemFile, ItemMutation};

#[derive(Default)]
struct Views {
    file: OnceLock<(String, ItemFile)>,
    entered: Notify,
    resume: Notify,
}
impl catalog::DerivedNamespace for Views {
    fn prepare<'a>(
        &'a self,
        plan: &'a catalog::DerivedPlan,
        _: &'a catalog::DerivedInputVersion,
    ) -> catalog::DerivedFuture<'a, catalog::DerivedPlan> {
        Box::pin(async move {
            if plan.root.key == b"background" {
                self.entered.notify_one();
                self.resume.notified().await;
            }
            Ok(plan.clone())
        })
    }
    fn page<'a>(
        &'a self,
        _: &'a catalog::DerivedBinding,
        directory: &'a catalog::DerivedDirectory,
        _: &'a str,
        _: u32,
    ) -> catalog::DerivedFuture<'a, catalog::DerivedPage> {
        Box::pin(async move {
            let value = if directory.key.ends_with(b"/folder") {
                let Some((item, file)) = self.file.get() else {
                    return Ok(catalog::DerivedPage {
                        entries: Vec::new(),
                        through: String::new(),
                        has_more: false,
                    });
                };
                catalog::DerivedEntry {
                    identity: b"leaf".to_vec(),
                    name: "leaf.bin".into(),
                    target: catalog::DerivedTarget::File {
                        canonical_item_id: item.clone(),
                        file: file.clone(),
                    },
                    mtime_ns: None,
                }
            } else {
                let mut key = directory.key.clone();
                key.extend_from_slice(b"/folder");
                catalog::DerivedEntry {
                    identity: key.clone(),
                    name: "folder".into(),
                    target: catalog::DerivedTarget::Directory(catalog::DerivedDirectory { key }),
                    mtime_ns: None,
                }
            };
            let mut entries = vec![value];
            if directory.key == b"first/folder" {
                let mut sibling = entries[0].clone();
                sibling.name = "sibling.bin".into();
                sibling.identity = b"sibling".to_vec();
                entries.push(sibling);
            }
            Ok(catalog::DerivedPage {
                entries,
                through: String::new(),
                has_more: false,
            })
        })
    }
}

fn request(view: &str) -> catalog::DerivedMount {
    catalog::DerivedMount {
        boundary_id: id(),
        parent: catalog::OccurrenceId::ROOT,
        name: view.into(),
        plan: catalog::DerivedPlan {
            format: 1,
            bytes: view.as_bytes().to_vec(),
            digest: "a".repeat(64),
            root: catalog::DerivedDirectory {
                key: view.as_bytes().to_vec(),
            },
        },
    }
}

async fn install(mount: &MountHost, next: catalog::GenerationRootRef) {
    let repo = &mount.inner.catalog;
    let mount_id = &mount.inner.options.catalog.mount_id;
    let previous = repo
        .applied_lookup(mount_id, next.parent, &next.name)
        .await
        .unwrap();
    let op = id();
    repo.prepare_generation_switch(&catalog::GenerationSwitch {
        operation_id: op.clone(),
        expected: previous.as_ref().map(catalog::Entry::stamp),
        next: next.clone(),
    })
    .await
    .unwrap();
    let temp = repo
        .staging(mount_id, &op)
        .await
        .unwrap()
        .unwrap()
        .temporary;
    let (source, destination) = if let Some(old) = &previous {
        (old, temp.name.clone())
    } else {
        repo.publication_callback(
            mount_id,
            &op,
            &catalog::PublicationCallback::Create {
                parent: temp.parent,
                name: temp.name.clone(),
                kind: catalog::EntryKind::Directory,
                link_target: None,
            },
        )
        .await
        .unwrap();
        (&temp, next.name.clone())
    };
    let rename = catalog::PublicationCallback::Rename {
        file_id: source.file_id,
        native_incarnation: source.native_incarnation,
        source_parent: source.parent,
        source_name: source.name.clone(),
        destination_parent: next.parent,
        destination_name: destination,
        over_file_id: None,
        over_native_incarnation: None,
    };
    let session = id();
    repo.generation_issued(
        mount_id,
        &op,
        &catalog::GenerationStep {
            session_id: session.clone(),
            step: 2,
            callback: rename.clone(),
        },
    )
    .await
    .unwrap();
    repo.publication_callback(mount_id, &op, &rename)
        .await
        .unwrap();
    repo.generation_executed(
        mount_id,
        &op,
        &catalog::GenerationExecution {
            session_id: session.clone(),
            step: 2,
            syscall_started_ns: 1,
            syscall_returned_ns: 3,
            callbacks_drained_ns: 4,
        },
    )
    .await
    .unwrap();
    if let Some(old) = &previous {
        repo.publication_callback(
            mount_id,
            &op,
            &catalog::PublicationCallback::Remove {
                file_id: old.file_id,
                native_incarnation: old.native_incarnation,
                parent: temp.parent,
                name: temp.name,
            },
        )
        .await
        .unwrap();
    }
    repo.settle_generation(mount_id, &op, &session, 2 + u64::from(previous.is_some()))
        .await
        .unwrap();
}

fn target(session: &wire::MountSession, item: &wire::Snapshot) -> wire::ItemRequest {
    wire::ItemRequest {
        session: session.clone(),
        item: item.entry.identity(),
        native_incarnation: item.native_incarnation,
    }
}

async fn lookup(mount: &MountHost, parent: &wire::ItemRequest, name: &str) -> wire::Snapshot {
    mount
        .lookup(wire::LookupRequest {
            target: parent.clone(),
            name: name.into(),
        })
        .await
        .unwrap()
}

async fn reclaim(mount: &MountHost, session: &wire::MountSession, value: wire::Snapshot) {
    mount
        .reclaim(wire::ReclaimRequest {
            target: target(session, &value),
            retain_id: value.retain_id.unwrap(),
        })
        .await
        .unwrap();
}

async fn read_view(
    mount: &MountHost,
    root: &wire::ItemRequest,
    name: &str,
) -> (wire::Snapshot, wire::HandleRequest) {
    let view = lookup(mount, root, name).await;
    let folder = lookup(mount, &target(&root.session, &view), "folder").await;
    let directory = target(&root.session, &folder);
    let lease = mount
        .begin_directory(wire::BeginDirectoryRequest {
            target: directory.clone(),
            lease_id: id(),
        })
        .await
        .unwrap();
    let page = mount
        .page(wire::PageRequest {
            target: directory.clone(),
            through: String::new(),
            limit: 128,
            lease_id: Some(lease.lease_id.clone()),
            include_dots: true,
        })
        .await
        .unwrap();
    assert_eq!(page.entries.len(), if name == "first" { 2 } else { 1 });
    assert_eq!(
        page.dots.as_ref().unwrap().parent.entry.occurrence_id,
        view.entry.occurrence_id
    );
    let file = lookup(mount, &directory, "leaf.bin").await;
    let file_target = target(&root.session, &file);
    assert_eq!(
        mount.get(file_target.clone()).await.unwrap().entry,
        page.entries[0].entry
    );
    let opened = mount
        .open(wire::OpenRequest {
            target: file_target,
            handle_id: id(),
            mode: wire::OpenMode::Read,
        })
        .await
        .unwrap();
    let handle = wire::HandleRequest {
        session: root.session.clone(),
        handle_id: opened.handle_id,
    };
    let bytes = mount
        .read(wire::ReadRequest {
            handle: handle.clone(),
            offset: 0,
            length: 128,
        })
        .await
        .unwrap();
    assert_eq!(bytes.data, b"materialized fixture");
    mount
        .end_directory(wire::EndDirectoryRequest {
            session: root.session.clone(),
            lease_id: lease.lease_id,
        })
        .await
        .unwrap();
    reclaim(mount, &root.session, folder).await;
    reclaim(mount, &root.session, view).await;
    (file, handle)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_view_reads_survive_compilation_and_retire_after_last_file_and_fd() {
    let namespace = Arc::new(Views::default());
    let (tmp, host, mount) = host_with_namespace(Some(namespace.clone())).await;
    let path = tmp.path().join("input");
    std::fs::write(&path, b"materialized fixture").unwrap();
    let blob = mount.inner.files.import_file(&path).unwrap();
    let file = ItemFile {
        hash: blob.hash,
        size: blob.size,
        media_type: "application/octet-stream".into(),
    };
    let created = host
        .platform()
        .item_mutate(
            &mount.inner.options.catalog.space,
            &id(),
            None,
            &[ItemMutation::Create {
                types: vec![],
                temp_id: "leaf".into(),
                title: "leaf".into(),
                kind: ItemContentKind::File,
                properties: Default::default(),
                file: Some(file.clone()),
            }],
        )
        .await
        .unwrap();
    namespace
        .file
        .set((created.created_items["leaf"].clone(), file))
        .unwrap();
    let left = request("first");
    let right = request("second");
    let g1 = mount.prepare_derived(left.clone()).await.unwrap();
    let g2 = mount.prepare_derived(right.clone()).await.unwrap();
    install(&mount, g1.clone()).await;
    install(&mount, g2.clone()).await;
    let info = mount
        .bootstrap(wire::BootstrapRequest {
            mount_id: mount.inner.options.catalog.mount_id.clone(),
            process: extension_process_identity(std::process::id(), id()).unwrap(),
        })
        .await
        .unwrap();

    let slow_request = request("background");
    let background = tokio::spawn({
        let mount = mount.clone();
        let slow_request = slow_request.clone();
        async move { mount.prepare_derived(slow_request).await }
    });
    tokio::time::timeout(Duration::from_secs(5), namespace.entered.notified())
        .await
        .unwrap();
    let mut same_boundary = Box::pin(mount.prepare_derived(slow_request));
    assert!(futures::poll!(&mut same_boundary).is_pending());
    let independent = tokio::time::timeout(
        Duration::from_secs(5),
        mount.prepare_derived(request("independent")),
    )
    .await
    .expect("an unrelated boundary must prepare while the slow one is paused")
    .unwrap();
    assert!(futures::poll!(&mut same_boundary).is_pending());
    let shared = mount.inner.snapshots.read().await;
    let root = target(&info.session, &info.root);
    // Both complete while another reader and the product compiler are paused.
    // Any exclusive read admission or compilation-wide barrier would deadlock here.
    let ((f1, h1), (f2, h2)) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(
            read_view(&mount, &root, &left.name),
            read_view(&mount, &root, &right.name)
        )
    })
    .await
    .unwrap();
    drop(shared);
    namespace.resume.notify_one();
    let background = background.await.unwrap().unwrap();
    assert_ne!(
        background.root.occurrence_id,
        independent.root.occurrence_id
    );
    assert!(matches!(
        same_boundary.await,
        Err(crate::Error::Catalog(catalog::CatalogError::Conflict))
    ));

    let first = lookup(&mount, &root, &left.name).await;
    let folder = lookup(&mount, &target(&info.session, &first), "folder").await;
    let sibling = lookup(&mount, &target(&info.session, &folder), "sibling.bin").await;
    reclaim(&mount, &info.session, folder).await;
    reclaim(&mount, &info.session, first).await;
    install(&mount, mount.prepare_derived(left).await.unwrap()).await;
    install(&mount, mount.prepare_derived(right).await.unwrap()).await;
    // The first generation holds two leaves, the second only an open FD.
    MountService::close(mount.as_ref(), h1).await.unwrap();
    reclaim(&mount, &info.session, f2).await;
    while mount.inner.retire_derived().await.unwrap() {}
    assert_eq!(
        mount
            .inner
            .catalog
            .retiring_batch(
                &info.session.mount_id,
                &g1.generation_id,
                catalog::OccurrenceId(0),
            )
            .await
            .unwrap()
            .len(),
        2
    );
    // Releasing a later inode must not wait for the first retained leaf.
    reclaim(&mount, &info.session, sibling).await;
    while mount.inner.retire_derived().await.unwrap() {}
    let rows = mount
        .inner
        .catalog
        .derived_generations(&info.session.mount_id)
        .await
        .unwrap();
    for old in [&g1, &g2] {
        let remaining = mount
            .inner
            .catalog
            .retiring_batch(
                &info.session.mount_id,
                &old.generation_id,
                catalog::OccurrenceId(0),
            )
            .await
            .unwrap();
        // The unretained parent has drained; only the held leaf survives.
        assert_eq!(remaining.len(), 1);
        assert_eq!(
            rows.iter()
                .find(|r| r.binding.generation_id == old.generation_id)
                .unwrap()
                .phase,
            catalog::DerivedPhase::Retiring
        );
    }
    assert_eq!(
        mount.get(target(&info.session, &f1)).await.unwrap().entry,
        f1.entry
    );
    assert_eq!(
        mount
            .read(wire::ReadRequest {
                handle: h2.clone(),
                offset: 0,
                length: 128
            })
            .await
            .unwrap()
            .data,
        b"materialized fixture"
    );
    reclaim(&mount, &info.session, f1).await;
    MountService::close(mount.as_ref(), h2).await.unwrap();
    while mount.inner.retire_derived().await.unwrap() {}
    let rows = mount
        .inner
        .catalog
        .derived_generations(&info.session.mount_id)
        .await
        .unwrap();
    assert!(
        rows.iter()
            .all(|r| r.binding.generation_id != g1.generation_id
                && r.binding.generation_id != g2.generation_id)
    );
    mount.detach(info.session).await.unwrap();
    host.close().await.unwrap();
}

#[tokio::test]
async fn native_directory_pages_share_lease_identity_with_the_ordinary_path() {
    let (_tmp, host, mount) = host_with_namespace(Some(Arc::new(Views::default()))).await;
    let input = request("empty-leaf");
    install(&mount, mount.prepare_derived(input).await.unwrap()).await;
    let info = mount
        .bootstrap(wire::BootstrapRequest {
            mount_id: mount.inner.options.catalog.mount_id.clone(),
            process: extension_process_identity(std::process::id(), id()).unwrap(),
        })
        .await
        .unwrap();
    let root = target(&info.session, &info.root);
    let view = lookup(&mount, &root, "empty-leaf").await;
    let anchor = target(&info.session, &view);
    let child = lookup(&mount, &anchor, "folder").await;
    let folder = target(&info.session, &child);
    let page = |target: &wire::ItemRequest, lease_id, include_dots| wire::PageRequest {
        target: target.clone(),
        through: String::new(),
        limit: 32,
        lease_id,
        include_dots,
    };
    for target in [&root, &anchor, &folder] {
        let lease_id = id();
        let lease = mount
            .begin_directory(wire::BeginDirectoryRequest {
                target: target.clone(),
                lease_id: lease_id.clone(),
            })
            .await
            .unwrap();
        let leased = mount
            .page(page(target, Some(lease_id.clone()), false))
            .await
            .unwrap();
        let unleased = mount.page(page(target, None, false)).await.unwrap();
        let with_dots = mount
            .page(page(target, Some(lease_id.clone()), true))
            .await
            .unwrap();
        // Each delivered snapshot receives a new host sequence, including when
        // the durable entry and all attributes have stayed unchanged.
        for next in [&unleased.entries, &with_dots.entries] {
            assert_eq!(leased.entries.len(), next.len());
            for (first, second) in leased.entries.iter().zip(next) {
                assert!(first.sequence < second.sequence);
                let mut expected = first.clone();
                expected.sequence = second.sequence;
                assert_eq!(&expected, second);
            }
        }
        assert_eq!(leased.has_more, with_dots.has_more);
        assert_eq!(leased.through, with_dots.through);
        if target == &folder {
            assert!(leased.entries.is_empty());
        }
        let other = if target == &root { &anchor } else { &root };
        assert!(matches!(
            mount.page(page(other, Some(lease_id.clone()), false)).await,
            Err(wire::MountError::Failure {
                code: wire::FailureCode::Stale,
                ..
            })
        ));
        assert!(matches!(
            mount.page(page(target, Some(id()), false)).await,
            Err(wire::MountError::Failure {
                code: wire::FailureCode::Stale,
                ..
            })
        ));
        assert!(matches!(
            mount
                .begin_directory(wire::BeginDirectoryRequest {
                    target: other.clone(),
                    lease_id: lease_id.clone()
                })
                .await,
            Err(wire::MountError::Failure {
                code: wire::FailureCode::Conflict,
                ..
            })
        ));
        let mut stale = target.clone();
        stale.item.file_id += 1;
        assert!(matches!(
            mount.page(page(&stale, Some(lease_id), false)).await,
            Err(wire::MountError::Failure {
                code: wire::FailureCode::Stale,
                ..
            })
        ));
        assert!(matches!(
            mount
                .begin_directory(wire::BeginDirectoryRequest {
                    target: stale,
                    lease_id: id()
                })
                .await,
            Err(wire::MountError::Failure {
                code: wire::FailureCode::Stale,
                ..
            })
        ));
        mount
            .end_directory(wire::EndDirectoryRequest {
                session: info.session.clone(),
                lease_id: lease.lease_id,
            })
            .await
            .unwrap();
    }
    reclaim(&mount, &info.session, child).await;
    reclaim(&mount, &info.session, view).await;
    mount.detach(info.session).await.unwrap();
    host.close().await.unwrap();
}
