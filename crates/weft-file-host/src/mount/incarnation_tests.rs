//! Real SQLite/CAS/`weft-file-cache`/`weft-writeback` composition contracts. Catalog callbacks below are
//! invoked explicitly to test DTO ownership; they are not mounted FSKit evidence.

use super::{host, id};
use crate::{
    FileHost,
    mount::{MountHost, extension_process_identity},
};
use std::sync::Arc;
use weft_mount_bridge::{self as wire, MountService};
use weft_mount_catalog as catalog;
use weft_storage::items::{ItemFile, ItemMutation, ItemOrderTarget, ItemRef};

const OLD: &[u8] = b"old content retained by the first native incarnation";
const NEW: &[u8] = b"remote replacement content, with an independently fixed size and reader";
const LOCAL: &[u8] = b"ordinary P15 writes keep this native incarnation";

struct Fixture {
    temporary: tempfile::TempDir,
    host: Arc<FileHost>,
    mount: Arc<MountHost>,
    session: wire::MountSession,
    first: wire::Snapshot,
    alias: wire::Snapshot,
}

impl Fixture {
    async fn new() -> Self {
        let (temporary, host, mount) = host().await;
        let info = mount
            .bootstrap(wire::BootstrapRequest {
                mount_id: mount.inner.options.catalog.mount_id.clone(),
                process: extension_process_identity(std::process::id(), id()).unwrap(),
            })
            .await
            .unwrap();
        let made = mount
            .create(wire::CreateRequest {
                session: info.session.clone(),
                operation_id: id(),
                parent: 2,
                name: "first.bin".into(),
                kind: wire::EntryKind::File,
                attributes: Default::default(),
            })
            .await
            .unwrap();
        let target = target(&info.session, &made.item);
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
        mount
            .write(wire::WriteRequest {
                handle: handle.clone(),
                operation_id: id(),
                offset: 0,
                data: OLD.to_vec(),
            })
            .await
            .unwrap();
        MountService::close(mount.as_ref(), handle).await.unwrap();
        let first = mount.get(target).await.unwrap();
        assert_eq!(first.native_incarnation, made.item.native_incarnation);
        mount
            .inner
            .store
            .item_mutate(
                &mount.inner.options.catalog.space,
                &id(),
                None,
                &[ItemMutation::Link {
                    relation: weft_storage::items::DIRECTORY_RELATION.into(),
                    types: vec![],
                    temp_id: "alias".into(),
                    parent: ItemRef::Id(mount.inner.options.catalog.root_item_id.clone()),
                    child: ItemRef::Id(first.entry.canonical_item_id.clone()),
                    name: "alias.bin".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                }],
            )
            .await
            .unwrap();
        let alias = mount
            .lookup(wire::LookupRequest {
                target: wire::ItemRequest {
                    session: info.session.clone(),
                    item: wire::ItemIdentity {
                        occurrence_id: 2,
                        file_id: 2,
                    },
                    native_incarnation: 2,
                },
                name: "alias.bin".into(),
            })
            .await
            .unwrap();
        assert_eq!(alias.entry.file_id, first.entry.file_id);
        assert_eq!(alias.native_incarnation, first.native_incarnation);
        Self {
            temporary,
            host,
            mount,
            session: info.session,
            first,
            alias,
        }
    }

    async fn remote(&self, bytes: &[u8]) -> ItemFile {
        let path = self.temporary.path().join(format!("input-{}", id()));
        std::fs::write(&path, bytes).unwrap();
        let manifest = self.mount.inner.files.import_file(&path).unwrap();
        let file = ItemFile {
            hash: manifest.hash,
            size: manifest.size,
            media_type: "application/octet-stream".into(),
        };
        self.mount
            .inner
            .store
            .item_mutate(
                &self.mount.inner.options.catalog.space,
                &id(),
                None,
                &[ItemMutation::SetFile {
                    item: ItemRef::Id(self.first.entry.canonical_item_id.clone()),
                    file: file.clone(),
                }],
            )
            .await
            .unwrap();
        file
    }

    async fn replace(&self, occurrence: u64) -> (wire::Snapshot, wire::MutationResult) {
        let inner = &self.mount.inner;
        let mount = &inner.options.catalog.mount_id;
        let old = inner
            .catalog
            .get(mount, catalog::OccurrenceId(occurrence))
            .await
            .unwrap();
        let desired = inner
            .catalog
            .desired(mount, old.parent, old.entry_id.as_ref().unwrap())
            .await
            .unwrap()
            .unwrap();
        let state = inner
            .store
            .item_state(&inner.options.catalog.space)
            .await
            .unwrap();
        let plan = catalog::PublicationIntent {
            mount_id: mount.clone(),
            operation_id: id(),
            cursor: catalog::CatalogCursor {
                epoch: state.epoch,
                through: state.change_head,
            },
            change: catalog::PublicationChange::Put {
                expected: Some(old.stamp()),
                desired,
                replace: None,
            },
        };
        let stage = inner.catalog.prepare_staged(&plan).await.unwrap();
        let temp = &stage.temporary;
        assert_eq!(temp.file_id, old.file_id);
        assert_ne!(temp.native_incarnation, old.native_incarnation);
        assert_ne!(temp.occurrence_id, old.occurrence_id);
        let create = wire::ActualCallback::Create {
            parent: temp.parent.0,
            name: temp.name.clone(),
            kind: wire::EntryKind::File,
            link_target: None,
        };
        let created = self.deliver(&plan, &create).await;
        let wire::CallbackDelivery::Applied {
            mutation: created, ..
        } = created
        else {
            panic!("real create SQL must produce an applied DTO")
        };
        assert_eq!(created.item.entry.occurrence_id, temp.occurrence_id.0);
        assert!(created.item.retain_id.is_some());
        let rename = wire::ActualCallback::Rename {
            file_id: temp.file_id.0,
            native_incarnation: temp.native_incarnation,
            source_parent: temp.parent.0,
            source_name: temp.name.clone(),
            destination_parent: old.parent.0,
            destination_name: old.name.clone(),
            over_file_id: Some(old.file_id.0),
            over_native_incarnation: Some(old.native_incarnation),
        };
        let wire::CallbackDelivery::Applied {
            entry,
            mutation,
            receipt,
        } = self.deliver(&plan, &rename).await
        else {
            panic!("real replacement SQL must produce an applied DTO")
        };
        let entry = *entry.unwrap();
        assert!(receipt.is_some());
        assert_eq!(entry.entry.occurrence_id, occurrence);
        assert_eq!(entry.native_incarnation, temp.native_incarnation);
        assert_eq!(mutation.item.entry.occurrence_id, temp.occurrence_id.0);
        assert_eq!(mutation.item.native_incarnation, temp.native_incarnation);
        assert!(!mutation.item.entry.present);
        assert!(mutation.item.retain_id.is_some());
        assert!(
            entry.retain_id.is_none(),
            "only the actual native item owns a token"
        );
        let over = mutation.over_item.as_ref().unwrap();
        assert_eq!(over.entry.occurrence_id, occurrence);
        assert_eq!(over.native_incarnation, old.native_incarnation);
        assert!(!over.entry.present);
        assert!(over.retain_id.is_none());
        (created.item.clone(), *mutation)
    }

    async fn deliver(
        &self,
        plan: &catalog::PublicationIntent,
        actual: &wire::ActualCallback,
    ) -> wire::CallbackDelivery {
        let inner = &self.mount.inner;
        let file_use = inner.acquire_writeback_use().await.unwrap();
        let order = inner.snapshots.write().await;
        let result = inner
            .catalog
            .publication_callback(
                &plan.mount_id,
                &plan.operation_id,
                &super::super::actual_in(actual),
            )
            .await
            .unwrap();
        inner
            .callback_delivery(actual, result, &order, &file_use)
            .await
            .unwrap()
    }

    async fn open(&self, item: &wire::Snapshot, mode: wire::OpenMode) -> wire::HandleRequest {
        let opened = self
            .mount
            .open(wire::OpenRequest {
                target: target(&self.session, item),
                handle_id: id(),
                mode,
            })
            .await
            .unwrap();
        assert_eq!(opened.snapshot.native_incarnation, item.native_incarnation);
        wire::HandleRequest {
            session: self.session.clone(),
            handle_id: opened.handle_id,
        }
    }

    async fn read(
        &self,
        handle: &wire::HandleRequest,
        bytes: &[u8],
        incarnation: u64,
    ) -> wire::Snapshot {
        let result = self
            .mount
            .read(wire::ReadRequest {
                handle: handle.clone(),
                offset: 0,
                length: 1024,
            })
            .await
            .unwrap();
        assert_eq!(result.data, bytes);
        assert_eq!(result.snapshot.attributes.size, bytes.len() as u64);
        assert_eq!(result.snapshot.native_incarnation, incarnation);
        result.snapshot
    }

    async fn close(&self, handle: wire::HandleRequest) {
        MountService::close(self.mount.as_ref(), handle)
            .await
            .unwrap();
    }

    async fn finish(self) {
        self.mount.detach(self.session).await.unwrap();
        self.host.close().await.unwrap();
    }
}

fn target(session: &wire::MountSession, snapshot: &wire::Snapshot) -> wire::ItemRequest {
    wire::ItemRequest {
        session: session.clone(),
        item: snapshot.entry.identity(),
        native_incarnation: snapshot.native_incarnation,
    }
}

fn stale(error: wire::MountError) {
    assert!(matches!(
        error,
        wire::MountError::Failure {
            code: wire::FailureCode::Stale | wire::FailureCode::Conflict,
            ..
        }
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_alias_replacement_keeps_fixed_reader_and_old_native_snapshot() {
    let f = Fixture::new().await;
    let old = f.open(&f.first, wire::OpenMode::Read).await;
    let fixed = f.read(&old, OLD, f.first.native_incarnation).await;
    let prototype = f
        .mount
        .inner
        .catalog
        .get(&f.session.mount_id, catalog::OccurrenceId::ROOT)
        .await
        .unwrap();
    super::hold_native_files(&f.mount, &prototype);
    assert!(f.mount.inner.items.lock().unwrap().len() > 5_077);
    f.remote(NEW).await;
    let (new, _) = f.replace(f.first.entry.occurrence_id).await;
    let still_old = f.mount.get(target(&f.session, &f.alias)).await.unwrap();
    assert_eq!(still_old.native_incarnation, f.first.native_incarnation);
    assert_eq!(still_old.attributes.size, OLD.len() as u64);
    let mut unretained = target(&f.session, &f.first);
    unretained.native_incarnation = new.native_incarnation;
    stale(f.mount.get(unretained.clone()).await.unwrap_err());
    stale(
        f.mount
            .open(wire::OpenRequest {
                target: unretained,
                handle_id: id(),
                mode: wire::OpenMode::Read,
            })
            .await
            .unwrap_err(),
    );
    let (new_alias, _) = f.replace(f.alias.entry.occurrence_id).await;
    assert_eq!(new.native_incarnation, new_alias.native_incarnation);
    assert_eq!(new.entry.file_id, f.first.entry.file_id);
    for name in ["first.bin", "alias.bin"] {
        let fresh = f
            .mount
            .lookup(wire::LookupRequest {
                target: wire::ItemRequest {
                    session: f.session.clone(),
                    item: wire::ItemIdentity {
                        occurrence_id: 2,
                        file_id: 2,
                    },
                    native_incarnation: 2,
                },
                name: name.into(),
            })
            .await
            .unwrap();
        assert_eq!(fresh.native_incarnation, new.native_incarnation);
        assert_eq!(fresh.entry.file_id, f.first.entry.file_id);
        let reader = f.open(&fresh, wire::OpenMode::Read).await;
        f.read(&reader, NEW, new.native_incarnation).await;
        f.close(reader).await;
    }
    let old_attrs = f.mount.get(target(&f.session, &f.first)).await.unwrap();
    // Namespace retirement changes the real link count, while the retained
    // generation keeps its bytes, size, mode and timestamps. Held-reader DTOs
    // below remain the exact original snapshot, including their old count.
    assert_eq!(fixed.attributes.link_count, 2);
    assert_eq!(old_attrs.attributes.link_count, 0);
    assert_eq!(
        old_attrs.attributes,
        wire::Attributes {
            link_count: 0,
            ..fixed.attributes.clone()
        }
    );
    assert_eq!(old_attrs.entry.file, fixed.entry.file);
    assert_eq!(old_attrs.native_incarnation, f.first.native_incarnation);
    let reopened_old_native = f.open(&f.first, wire::OpenMode::Read).await;
    f.read(&reopened_old_native, OLD, f.first.native_incarnation)
        .await;
    let old_after = f.read(&old, OLD, f.first.native_incarnation).await;
    assert_eq!(old_after, fixed);
    stale(
        f.mount
            .open(wire::OpenRequest {
                target: target(&f.session, &f.first),
                handle_id: id(),
                mode: wire::OpenMode::Write,
            })
            .await
            .unwrap_err(),
    );
    stale(
        f.mount
            .set_attributes(wire::SetAttributesRequest {
                target: target(&f.session, &f.first),
                operation_id: id(),
                update: wire::AttributeUpdate {
                    modify_time_ns: Some(123),
                    ..Default::default()
                },
            })
            .await
            .unwrap_err(),
    );
    stale(
        f.mount
            .list_xattrs(target(&f.session, &f.first))
            .await
            .unwrap_err(),
    );
    f.close(reopened_old_native).await;
    f.close(old).await;
    f.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn materialized_temp_keeps_its_identity_through_ordinary_write_and_next_retirement() {
    let f = Fixture::new().await;
    f.remote(NEW).await;
    let (native, _) = f.replace(f.first.entry.occurrence_id).await;
    let (alias_native, _) = f.replace(f.alias.entry.occurrence_id).await;
    let writer = f.open(&native, wire::OpenMode::Write).await;
    let shared = f.open(&alias_native, wire::OpenMode::Read).await;
    let result = f
        .mount
        .truncate(wire::TruncateRequest {
            handle: writer.clone(),
            operation_id: id(),
            size: 0,
        })
        .await
        .unwrap();
    assert_eq!(result.native_incarnation, native.native_incarnation);
    f.mount
        .write(wire::WriteRequest {
            handle: writer.clone(),
            operation_id: id(),
            offset: 0,
            data: LOCAL.to_vec(),
        })
        .await
        .unwrap();
    f.read(&shared, LOCAL, native.native_incarnation).await;
    f.close(writer).await;
    f.close(shared).await;
    let after = f.mount.get(target(&f.session, &native)).await.unwrap();
    assert_eq!(after.entry.occurrence_id, native.entry.occurrence_id);
    assert!(!after.entry.present);
    assert_eq!(after.native_incarnation, native.native_incarnation);
    assert_eq!(after.attributes.size, LOCAL.len() as u64);
    let held = f.open(&native, wire::OpenMode::Read).await;
    f.read(&held, LOCAL, native.native_incarnation).await;
    f.remote(OLD).await;
    let (next, _) = f.replace(f.first.entry.occurrence_id).await;
    f.replace(f.alias.entry.occurrence_id).await;
    assert_ne!(next.native_incarnation, native.native_incarnation);
    let retired = f.mount.get(target(&f.session, &native)).await.unwrap();
    assert_eq!(after.attributes.link_count, 2);
    assert_eq!(retired.attributes.link_count, 0);
    assert_eq!(
        retired.attributes,
        wire::Attributes {
            link_count: 0,
            ..after.attributes.clone()
        }
    );
    assert_eq!(retired.entry.file, after.entry.file);
    f.read(&held, LOCAL, native.native_incarnation).await;
    let reopened = f.open(&native, wire::OpenMode::Read).await;
    f.read(&reopened, LOCAL, native.native_incarnation).await;
    let fresh = f.open(&next, wire::OpenMode::Read).await;
    f.read(&fresh, OLD, next.native_incarnation).await;
    f.close(reopened).await;
    f.close(held).await;
    f.close(fresh).await;
    f.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exact_reclaim_cannot_release_another_incarnation_or_its_open_reader() {
    let f = Fixture::new().await;
    f.remote(NEW).await;
    let (new, _) = f.replace(f.first.entry.occurrence_id).await;
    let reader = f.open(&new, wire::OpenMode::Read).await;
    let token = new.retain_id.clone().unwrap();
    let mut wrong = target(&f.session, &new);
    wrong.native_incarnation = f.first.native_incarnation;
    stale(
        f.mount
            .reclaim(wire::ReclaimRequest {
                target: wrong,
                retain_id: token.clone(),
            })
            .await
            .unwrap_err(),
    );
    assert!(f.mount.inner.items.lock().unwrap().contains_key(&token));
    let newer = f
        .mount
        .lookup(wire::LookupRequest {
            target: wire::ItemRequest {
                session: f.session.clone(),
                item: wire::ItemIdentity {
                    occurrence_id: 2,
                    file_id: 2,
                },
                native_incarnation: 2,
            },
            name: "first.bin".into(),
        })
        .await
        .unwrap();
    let newer_token = newer.retain_id.clone().unwrap();
    let gate = f.mount.inner.snapshots.write().await;
    f.mount
        .reclaim(wire::ReclaimRequest {
            target: target(&f.session, &new),
            retain_id: token,
        })
        .await
        .unwrap();
    assert!(
        f.mount
            .inner
            .items
            .lock()
            .unwrap()
            .contains_key(&newer_token)
    );
    drop(gate);
    f.read(&reader, NEW, new.native_incarnation).await;
    f.close(reader).await;
    f.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inspection_samples_applied_incarnation_with_a_retained_temporary_writer() {
    let f = Fixture::new().await;
    f.remote(NEW).await;
    let (native, _) = f.replace(f.first.entry.occurrence_id).await;
    f.replace(f.alias.entry.occurrence_id).await;
    let occurrence = catalog::OccurrenceId(f.first.entry.occurrence_id);
    let temporary = catalog::OccurrenceId(native.entry.occurrence_id);
    assert_ne!(occurrence, temporary);
    let writer = f.open(&native, wire::OpenMode::Write).await;
    f.mount
        .truncate(wire::TruncateRequest {
            handle: writer.clone(),
            operation_id: id(),
            size: 0,
        })
        .await
        .unwrap();
    f.mount
        .write(wire::WriteRequest {
            handle: writer.clone(),
            operation_id: id(),
            offset: 0,
            data: LOCAL.to_vec(),
        })
        .await
        .unwrap();
    let dirty = f.mount.inner.inspect_snapshot(occurrence).await.unwrap();
    assert_eq!(dirty.entry.occurrence_id, occurrence);
    assert_eq!(dirty.entry.native_incarnation, native.native_incarnation);
    assert!(dirty.entry.present);
    assert_eq!(dirty.entry.file.as_ref().unwrap().size, NEW.len() as u64);
    assert_eq!(dirty.size, LOCAL.len() as u64);
    assert_eq!(dirty.write_revision.unwrap().session_id, writer.handle_id);
    f.close(writer).await;
    let sealed = f.mount.inner.inspect_snapshot(occurrence).await.unwrap();
    assert_eq!(sealed.entry.file.as_ref().unwrap().size, LOCAL.len() as u64);
    assert_eq!(sealed.size, LOCAL.len() as u64);
    assert!(sealed.write_revision.is_none());
    assert_eq!(
        sealed.entry,
        f.mount
            .inner
            .catalog
            .attributes_native(&f.session.mount_id, occurrence, native.native_incarnation,)
            .await
            .unwrap()
            .entry
    );
    // `weft-mount-publisher`'s occurrence-only inspector must not invent an incarnation for a
    // consumed temporary row. Native access still has its exact retained ID.
    assert!(matches!(
        f.mount.inner.inspect_snapshot(temporary).await,
        Err(crate::Error::Catalog(catalog::CatalogError::NotFound))
    ));
    let retained = f.mount.get(target(&f.session, &native)).await.unwrap();
    assert!(!retained.entry.present);
    assert_eq!(retained.attributes.size, LOCAL.len() as u64);
    let old = f.mount.get(target(&f.session, &f.first)).await.unwrap();
    assert_eq!(old.native_incarnation, f.first.native_incarnation);
    assert_eq!(old.attributes.size, OLD.len() as u64);

    f.remote(OLD).await;
    let (next, _) = f.replace(f.first.entry.occurrence_id).await;
    f.replace(f.alias.entry.occurrence_id).await;
    let current_writer = f.open(&next, wire::OpenMode::Write).await;
    f.mount
        .write(wire::WriteRequest {
            handle: current_writer.clone(),
            operation_id: id(),
            offset: 0,
            data: NEW.to_vec(),
        })
        .await
        .unwrap();
    let newer_dirty = f.mount.inner.inspect_snapshot(occurrence).await.unwrap();
    assert_eq!(
        newer_dirty.entry.native_incarnation,
        next.native_incarnation
    );
    assert_eq!(newer_dirty.size, NEW.len() as u64);
    assert_eq!(
        newer_dirty.write_revision.unwrap().session_id,
        current_writer.handle_id
    );
    f.close(current_writer).await;
    let current = f.mount.inner.inspect_snapshot(occurrence).await.unwrap();
    assert_ne!(
        current.entry.native_incarnation,
        sealed.entry.native_incarnation
    );
    assert_eq!(current.size, NEW.len() as u64);
    assert_eq!(
        current.entry,
        f.mount
            .inner
            .catalog
            .attributes_native(&f.session.mount_id, occurrence, next.native_incarnation,)
            .await
            .unwrap()
            .entry
    );
    let retired = f.mount.get(target(&f.session, &native)).await.unwrap();
    assert_eq!(retired.native_incarnation, native.native_incarnation);
    assert_eq!(retired.entry.file, retained.entry.file);
    assert_eq!(retired.attributes.size, LOCAL.len() as u64);
    assert!(f.mount.inner.snapshots.try_write().is_ok());
    f.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_reply_ids_share_the_step_without_holding_data_gate_across_native_completion() {
    use std::sync::atomic::Ordering;
    use std::time::Duration;
    let f = Fixture::new().await;
    f.remote(NEW).await;
    let inner = &f.mount.inner;
    let old = inner
        .catalog
        .get(
            &f.session.mount_id,
            catalog::OccurrenceId(f.first.entry.occurrence_id),
        )
        .await
        .unwrap();
    let desired = inner
        .catalog
        .desired(
            &f.session.mount_id,
            old.parent,
            old.entry_id.as_ref().unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
    let state = inner
        .store
        .item_state(&inner.options.catalog.space)
        .await
        .unwrap();
    let plan = catalog::PublicationIntent {
        mount_id: f.session.mount_id.clone(),
        operation_id: id(),
        cursor: catalog::CatalogCursor {
            epoch: state.epoch,
            through: state.change_head,
        },
        change: catalog::PublicationChange::Put {
            expected: Some(old.stamp()),
            desired,
            replace: None,
        },
    };
    let stage = inner.catalog.prepare_staged(&plan).await.unwrap();
    let mut begin = super::request(&f.session.mount_id, 1);
    begin.session = f.session.clone();
    begin.ticket.operation_id = plan.operation_id;
    begin.actual = wire::ActualCallback::Create {
        parent: stage.temporary.parent.0,
        name: stage.temporary.name,
        kind: wire::EntryKind::File,
        link_target: None,
    };
    let mut second = begin.clone();
    second.reply_id = id();
    let (one, receive_one) = inner
        .callbacks
        .register(begin.clone(), &inner.publisher)
        .unwrap();
    let (two, receive_two) = inner
        .callbacks
        .register(second.clone(), &inner.publisher)
        .unwrap();
    // This controls only the already-admitted SQL boundary. Both jobs use real
    // SQLite and the production reply handler/turn/registry; it does not arm a
    // pretend Publisher Gate or claim that a native filesystem syscall occurred.
    let queue = |slot: Arc<super::super::Slot>, work: super::super::CallbackWork| {
        let inner = inner.clone();
        let tasks = inner.callbacks.tasks.clone();
        tasks.spawn(async move {
            let file_use = inner.acquire_writeback_use().await.unwrap();
            let _turn = inner.callbacks.turn.lock().await;
            let order = inner.snapshots.clone().write_owned().await;
            let result = inner
                .catalog
                .publication_callback(
                    &slot.begin.session.mount_id,
                    &slot.begin.ticket.operation_id,
                    &super::super::actual_in(&slot.begin.actual),
                )
                .await
                .map_err(weft_mount_publisher::Error::from);
            let result = inner
                .reply_callback(slot.clone(), work.receive, order, result, file_use.clone())
                .await
                .map_err(crate::Error::from);
            slot.drained.store(true, Ordering::Release);
            work.completion.finish(result);
        });
    };
    let mut delivered = one.delivery.subscribe();
    queue(one.clone(), receive_one.unwrap());
    tokio::time::timeout(Duration::from_secs(2), async {
        while delivered.borrow_and_update().is_none() {
            delivered.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    let first_delivery = one.delivery.borrow().clone().unwrap();
    drop(delivered);
    queue(two.clone(), receive_two.unwrap());
    let (same, receive_duplicate) = inner
        .callbacks
        .register(begin.clone(), &inner.publisher)
        .unwrap();
    assert!(Arc::ptr_eq(&same, &one));
    assert!(receive_duplicate.is_none());
    assert_eq!(same.delivery.borrow().clone(), Some(first_delivery.clone()));
    assert!(two.delivery.borrow().is_none());
    // Get uses the ordinary snapshot gate while the first native reply is held.
    tokio::time::timeout(
        Duration::from_secs(2),
        f.mount.get(target(&f.session, &f.first)),
    )
    .await
    .unwrap()
    .unwrap();
    let wire::CallbackDelivery::Applied { mutation, .. } = first_delivery else {
        panic!("real SQL delivery")
    };
    f.mount
        .reclaim(wire::ReclaimRequest {
            target: target(&f.session, &mutation.item),
            retain_id: mutation.item.retain_id.clone().unwrap(),
        })
        .await
        .unwrap();
    let mut second_delivery = two.delivery.subscribe();
    tokio::time::timeout(
        Duration::from_secs(2),
        inner.complete_callback(wire::CompleteCallbackRequest {
            begin: begin.clone(),
            outcome: wire::NativeReplyOutcome::Replied,
        }),
    )
    .await
    .unwrap()
    .unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while second_delivery.borrow_and_update().is_none() {
            second_delivery.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert!(one.drained.load(Ordering::Acquire));
    assert!(!two.drained.load(Ordering::Acquire));
    let ordinary = inner.snapshots.write().await;
    let native_error = wire::MountError::new(wire::FailureCode::Io, "native block failed");
    assert!(
        tokio::time::timeout(
            Duration::from_secs(2),
            inner.complete_callback(wire::CompleteCallbackRequest {
                begin: second,
                outcome: wire::NativeReplyOutcome::Failed {
                    error: native_error.clone()
                },
            })
        )
        .await
        .unwrap()
        .is_err()
    );
    drop(ordinary);
    inner.callbacks.drain().await;
    assert!(two.drained.load(Ordering::Acquire));
    assert!(
        matches!(f.mount.wait_failure().await, crate::Error::Native(error) if error == native_error)
    );
    assert!(f.mount.detach(f.session).await.is_err());
    assert!(f.host.close().await.is_err());
    assert!(f.host.close().await.is_err());
}

fn assert_db_failure_pool_timeout_records(
    directory: &std::path::Path,
    sources: &[[&str; 4]],
) -> String {
    let output = std::fs::read_to_string(directory.join(weft_host_logging::ACTIVE_FILE)).unwrap();
    assert!(output.ends_with('\n'));
    let lines: Vec<_> = output.split_inclusive('\n').collect();
    assert_eq!(lines.len(), sources.len(), "one row per failed operation");
    let mut remaining = sources.to_vec();
    for (index, line) in lines.into_iter().enumerate() {
        assert!(line.len() <= weft_host_logging::MAX_RECORD_BYTES);
        let mut record: serde_json::Value = serde_json::from_str(line).unwrap();
        super::check_diagnostic_frame(&mut record, index as u64 + 1);
        assert_eq!(record.as_object().unwrap().len(), 4);
        assert!(record["timestamp_ms"].as_u64().is_some());
        assert_eq!(record["level"], "WARN");
        assert_eq!(record["target"], "weft::db_failure");
        let fields = record["fields"].as_object().unwrap();
        assert_eq!(fields.len(), 6, "anonymous schema without a SQLite code");
        let source = ["entry", "op", "pool", "scope"].map(|key| fields[key].as_str().unwrap());
        let index = remaining
            .iter()
            .position(|expected| *expected == source)
            .unwrap();
        remaining.swap_remove(index);
        assert_eq!(fields["db_category"], "pool_timeout");
        assert!(fields["elapsed_us"].as_u64().is_some());
    }
    output
}

#[tokio::test(flavor = "current_thread")]
async fn db_failure_native_page_busy_preserves_the_lease_and_cursor() {
    use std::time::Duration;
    use weft_host_logging::{Counts, Logging};
    use weft_storage::sea_orm::{
        ConnectionTrait, SqliteTransactionMode, TransactionOptions, TransactionTrait,
        sea_query::{Alias, Query},
    };

    const WAIT: Duration = Duration::from_secs(15);
    let logs = tempfile::tempdir().unwrap();
    let logging = Logging::open(logs.path(), "off,weft::db_failure=warn").unwrap();
    let _default = tracing::dispatcher::set_default(&logging.dispatch());
    let f = Fixture::new().await;
    let inner = &f.mount.inner;
    let root = f.mount.get_root(f.session.mount_id.clone()).await.unwrap();
    let parent = target(&f.session, &root);
    let lease = f
        .mount
        .begin_directory(wire::BeginDirectoryRequest {
            target: parent.clone(),
            lease_id: id(),
        })
        .await
        .unwrap();
    assert!(lease.generation.is_empty());
    let mut page = wire::PageRequest {
        target: parent.clone(),
        through: String::new(),
        limit: 1,
        lease_id: Some(lease.lease_id.clone()),
        include_dots: false,
    };
    let first = f.mount.page(page.clone()).await.unwrap();
    assert_eq!(first.entries.len(), 1);
    assert!(first.has_more && !first.through.is_empty());
    page.through = first.through;
    let items = inner.items.lock().unwrap().len();
    let cursor = inner.catalog.cursor(&f.session.mount_id).await.unwrap();

    // The Owner has an independent pool on the same WAL database. Keep
    // maintenance queued there while the platform pool serves the page.
    let (locked, ready) = tokio::sync::oneshot::channel();
    let (release, done) = tokio::sync::oneshot::channel();
    let writer = inner.owner.storage(move |store| {
        Box::pin(async move {
            let tx = store
                .connection()
                .begin_with_options(TransactionOptions {
                    sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
                    ..Default::default()
                })
                .await
                .unwrap();
            let mode = tx
                .query_one(
                    Query::select()
                        .column(Alias::new("journal_mode"))
                        .from(Alias::new("pragma_journal_mode")),
                )
                .await
                .unwrap()
                .unwrap()
                .try_get::<String>("", "journal_mode")
                .unwrap();
            assert_eq!(mode, "wal");
            locked.send(()).unwrap();
            done.await.unwrap();
            tx.rollback().await.unwrap();
            Ok(())
        })
    });
    let request = async {
        ready.await.unwrap();
        let result = f.mount.page(page.clone()).await;
        release.send(()).unwrap();
        result
    };
    let (writer, result) = tokio::time::timeout(WAIT, async { tokio::join!(writer, request) })
        .await
        .unwrap();
    writer.unwrap();
    assert!(matches!(
        result,
        Err(wire::MountError::Failure {
            code: wire::FailureCode::Capacity,
            ..
        })
    ));
    assert!(inner.failure.borrow().is_none());
    assert!(inner.host_failure.borrow().is_none());
    assert!(!inner.admission.lock().unwrap().closing);
    assert!(!inner.scheduler_stop.is_cancelled());
    assert_eq!(inner.items.lock().unwrap().len(), items);
    assert_eq!(inner.page_lease(&page).unwrap(), Some(lease.generation));
    assert_eq!(
        inner.catalog.cursor(&f.session.mount_id).await.unwrap(),
        cursor
    );

    let next = f.mount.page(page).await.unwrap();
    assert_eq!(next.entries.len(), 1);
    assert!(!next.has_more);
    let expected = if first.entries[0].entry.identity() == f.first.entry.identity() {
        &f.alias
    } else {
        assert_eq!(first.entries[0].entry.identity(), f.alias.entry.identity());
        &f.first
    };
    assert_eq!(next.entries[0].entry.identity(), expected.entry.identity());
    assert_eq!(
        next.entries[0].native_incarnation,
        expected.native_incarnation
    );
    f.mount
        .end_directory(wire::EndDirectoryRequest {
            session: f.session.clone(),
            lease_id: lease.lease_id,
        })
        .await
        .unwrap();
    f.mount
        .reclaim(wire::ReclaimRequest {
            target: parent,
            retain_id: root.retain_id.unwrap(),
        })
        .await
        .unwrap();
    tokio::time::timeout(WAIT, f.finish()).await.unwrap();

    assert_eq!(logging.close().await.unwrap(), Counts::default());
    let output = std::fs::read(logs.path().join(weft_host_logging::ACTIVE_FILE)).unwrap();
    let mut record: serde_json::Value = serde_json::from_slice(&output).unwrap();
    super::check_diagnostic_frame(&mut record, 1);
    assert_eq!(record["target"], "weft::db_failure");
    assert_eq!(record["level"], "WARN");
    assert_eq!(
        record["fields"],
        serde_json::json!({
            "entry": "native",
            "op": "page",
            "pool": "platform",
            "scope": "native_work",
            "db_category": "query",
            "sqlite_code": 5,
            "elapsed_us": record["fields"]["elapsed_us"].as_u64().unwrap(),
        })
    );
}

#[tokio::test(flavor = "current_thread")]
async fn db_failure_native_page_closed_writer_pool_remains_fatal() {
    use std::time::Duration;
    use weft_storage::{DatabaseCategory, DatabaseError};

    const WAIT: Duration = Duration::from_secs(15);
    let f = Fixture::new().await;
    let inner = &f.mount.inner;
    let root = f.mount.get_root(f.session.mount_id.clone()).await.unwrap();
    let page = wire::PageRequest {
        target: target(&f.session, &root),
        through: String::new(),
        limit: 1,
        lease_id: None,
        include_dots: false,
    };
    inner
        .store
        .connection()
        .get_sqlite_connection_pool()
        .close()
        .await;
    assert!(matches!(
        f.mount.page(page.clone()).await,
        Err(wire::MountError::Failure {
            code: wire::FailureCode::Io,
            ..
        })
    ));
    let Some(crate::Error::Catalog(catalog::CatalogError::Database(cause))) =
        inner.failure.borrow().clone()
    else {
        panic!("the original catalog failure must remain fatal");
    };
    let safe = DatabaseError::from(cause.as_ref().clone());
    assert_eq!(safe.category(), DatabaseCategory::PoolClosed);
    let Some(crate::Error::Catalog(catalog::CatalogError::Database(host_cause))) =
        inner.host_failure.borrow().clone()
    else {
        panic!("the host must retain the same failure");
    };
    assert!(Arc::ptr_eq(&cause, &host_cause));
    assert!(inner.admission.lock().unwrap().closing);
    assert!(inner.scheduler_stop.is_cancelled());
    assert!(matches!(
        f.mount.page(page).await,
        Err(wire::MountError::Failure {
            code: wire::FailureCode::Closed,
            ..
        })
    ));
    assert!(
        tokio::time::timeout(WAIT, f.mount.detach(f.session.clone()))
            .await
            .unwrap()
            .is_err()
    );
    assert!(
        tokio::time::timeout(WAIT, f.host.close())
            .await
            .unwrap()
            .is_err()
    );
}

#[tokio::test(flavor = "current_thread")]
async fn db_failure_native_read_pool_timeout_is_retryable_in_the_same_session() {
    use std::time::Duration;
    use weft_host_logging::{Counts, Logging};

    const WAIT: Duration = Duration::from_secs(15);
    let logs = tempfile::tempdir().unwrap();
    let logging = Logging::open(logs.path(), "off,weft::db_failure=warn").unwrap();
    let dispatch = logging.dispatch();
    let _default = tracing::dispatcher::set_default(&dispatch);
    let f = Fixture::new().await;
    let request = target(&f.session, &f.first);
    let name = "user.pool-timeout".to_owned();
    let value = b"existing attribute";
    f.mount
        .set_xattr(wire::SetXattrRequest {
            target: request.clone(),
            operation_id: id(),
            name: name.clone(),
            value: value.to_vec(),
            policy: wire::XattrPolicy::Create,
        })
        .await
        .unwrap();
    let xattr = wire::XattrRequest {
        target: request.clone(),
        name,
    };
    let root = f.mount.get_root(f.session.mount_id.clone()).await.unwrap();
    let parent = target(&f.session, &root);
    let lookup = wire::LookupRequest {
        target: parent.clone(),
        name: f.first.entry.name.clone(),
    };
    let directory = f
        .mount
        .begin_directory(wire::BeginDirectoryRequest {
            target: parent.clone(),
            lease_id: id(),
        })
        .await
        .unwrap();
    let page = wire::PageRequest {
        target: parent.clone(),
        through: String::new(),
        limit: 16,
        lease_id: Some(directory.lease_id.clone()),
        include_dots: false,
    };
    let handle = f.open(&f.first, wire::OpenMode::Read).await;
    let inner = &f.mount.inner;
    // Keep the publisher's separate acquisition and close contract outside
    // this checkout. Only the admitted namespace and metadata callbacks compete.
    inner.scheduler_stop.cancel();
    inner.background.close();
    inner.background.wait().await;
    let items = inner.items.lock().unwrap().len();
    let pool = inner.store.read_connection().get_sqlite_connection_pool();
    let max_connections = pool.options().get_max_connections() as usize;
    assert!(max_connections >= 1);
    assert_eq!(pool.options().get_acquire_timeout(), Duration::from_secs(5));
    let mut held = Vec::with_capacity(max_connections);
    for _ in 0..max_connections {
        held.push(
            tokio::time::timeout(WAIT, pool.acquire())
                .await
                .unwrap()
                .unwrap(),
        );
    }
    let begin_dir = wire::BeginDirectoryRequest {
        target: parent.clone(),
        lease_id: id(),
    };
    let (attr, metadata, child, list, begin_err) = tokio::time::timeout(WAIT, async {
        tokio::join!(
            f.mount.get_xattr(xattr.clone()),
            f.mount.get(request.clone()),
            f.mount.lookup(lookup.clone()),
            f.mount.page(page.clone()),
            f.mount.begin_directory(begin_dir.clone()),
        )
    })
    .await
    .unwrap();
    for error in [
        attr.unwrap_err(),
        metadata.unwrap_err(),
        child.unwrap_err(),
        list.unwrap_err(),
        begin_err.unwrap_err(),
    ] {
        assert!(matches!(
            error,
            wire::MountError::Failure {
                code: wire::FailureCode::Capacity,
                ..
            }
        ));
    }
    assert!(inner.failure.borrow().is_none());
    assert!(inner.host_failure.borrow().is_none());
    assert!(!inner.admission.lock().unwrap().closing);
    assert_eq!(inner.items.lock().unwrap().len(), items);
    drop(held);

    let retried_dir = f.mount.begin_directory(begin_dir).await.unwrap();
    f.mount
        .end_directory(wire::EndDirectoryRequest {
            session: f.session.clone(),
            lease_id: retried_dir.lease_id,
        })
        .await
        .unwrap();
    assert_eq!(f.mount.get_xattr(xattr).await.unwrap(), value);
    let snapshot = f.mount.get(request).await.unwrap();
    assert_eq!(snapshot.entry.identity(), f.first.entry.identity());
    assert_eq!(snapshot.native_incarnation, f.first.native_incarnation);
    let child = f.mount.lookup(lookup).await.unwrap();
    assert_eq!(child.entry.identity(), snapshot.entry.identity());
    assert_eq!(child.native_incarnation, snapshot.native_incarnation);
    let list = f.mount.page(page).await.unwrap();
    assert!(list.entries.iter().any(|entry| {
        entry.entry.identity() == child.entry.identity()
            && entry.native_incarnation == child.native_incarnation
    }));
    f.read(&handle, OLD, f.first.native_incarnation).await;
    f.mount
        .reclaim(wire::ReclaimRequest {
            target: target(&f.session, &child),
            retain_id: child.retain_id.unwrap(),
        })
        .await
        .unwrap();
    f.mount
        .end_directory(wire::EndDirectoryRequest {
            session: f.session.clone(),
            lease_id: directory.lease_id,
        })
        .await
        .unwrap();
    f.mount
        .reclaim(wire::ReclaimRequest {
            target: parent,
            retain_id: root.retain_id.unwrap(),
        })
        .await
        .unwrap();
    f.close(handle).await;
    tokio::time::timeout(WAIT, f.finish()).await.unwrap();
    assert_eq!(logging.close().await.unwrap(), Counts::default());
    assert_db_failure_pool_timeout_records(
        logs.path(),
        &[
            ["native", "get_xattr", "platform", "native_work"],
            ["native", "get", "platform", "native_work"],
            ["native", "lookup", "platform", "native_work"],
            ["native", "page", "platform", "native_work"],
            ["native", "begin_directory", "platform", "native_work"],
        ],
    );
}

#[tokio::test(flavor = "current_thread")]
async fn db_failure_native_set_attributes_pool_timeout_is_retryable_before_mutation() {
    use std::time::Duration;
    use weft_host_logging::{Counts, Logging};

    const WAIT: Duration = Duration::from_secs(15);
    let logs = tempfile::tempdir().unwrap();
    let logging = Logging::open(logs.path(), "off,weft::db_failure=warn").unwrap();
    let dispatch = logging.dispatch();
    let _default = tracing::dispatcher::set_default(&dispatch);
    let f = Fixture::new().await;
    let inner = &f.mount.inner;
    inner.scheduler_stop.cancel();
    inner.background.close();
    inner.background.wait().await;

    let target = target(&f.session, &f.first);
    // Exhaust the read pool during checked(), then the write pool during
    // metadata checkout and during resize validation before opening a writer.
    for (connection, size, mtime) in [
        (inner.store.read_connection(), Some(4), 123),
        (inner.store.connection(), None, 456),
        (inner.store.connection(), Some(2), 789),
    ] {
        let before = f.mount.get(target.clone()).await.unwrap();
        let request = wire::SetAttributesRequest {
            target: target.clone(),
            operation_id: id(),
            update: wire::AttributeUpdate {
                size,
                modify_time_ns: Some(mtime),
                ..Default::default()
            },
        };
        let pool = connection.get_sqlite_connection_pool();
        let mut held = Vec::new();
        for _ in 0..pool.options().get_max_connections() {
            held.push(
                tokio::time::timeout(WAIT, pool.acquire())
                    .await
                    .unwrap()
                    .unwrap(),
            );
        }
        let error = tokio::time::timeout(WAIT, f.mount.set_attributes(request.clone()))
            .await
            .unwrap()
            .unwrap_err();
        assert!(matches!(
            error,
            wire::MountError::Failure {
                code: wire::FailureCode::Capacity,
                ..
            }
        ));
        assert!(inner.failure.borrow().is_none());
        assert!(inner.host_failure.borrow().is_none());
        assert!(!inner.admission.lock().unwrap().closing);
        drop(held);

        let unchanged = f.mount.get(target.clone()).await.unwrap();
        assert_eq!(unchanged.entry, before.entry);
        assert_eq!(unchanged.attributes, before.attributes);
        let retried = f.mount.set_attributes(request).await.unwrap();
        assert_eq!(
            retried.attributes.size,
            size.unwrap_or(before.attributes.size)
        );
        assert_eq!(retried.attributes.modify_time_ns, mtime);
        assert_eq!(retried.native_incarnation, before.native_incarnation);
        assert_eq!(
            f.mount.get(target.clone()).await.unwrap().attributes,
            retried.attributes
        );
    }
    tokio::time::timeout(WAIT, f.finish()).await.unwrap();
    assert_eq!(logging.close().await.unwrap(), Counts::default());
    assert_db_failure_pool_timeout_records(
        logs.path(),
        &[["native", "set_attributes", "platform", "native_work"]; 3],
    );
}

#[tokio::test(flavor = "current_thread")]
async fn db_failure_native_set_xattr_checkout_is_retryable_before_mutation() {
    use std::time::Duration;
    use weft_host_logging::{Counts, Logging};

    const WAIT: Duration = Duration::from_secs(15);
    let logs = tempfile::tempdir().unwrap();
    let logging = Logging::open(logs.path(), "off,weft::db_failure=warn").unwrap();
    let dispatch = logging.dispatch();
    let _default = tracing::dispatcher::set_default(&dispatch);
    let f = Fixture::new().await;
    let inner = &f.mount.inner;
    inner.scheduler_stop.cancel();
    inner.background.close();
    inner.background.wait().await;
    let request = target(&f.session, &f.first);
    for (connection, policy) in [
        (inner.store.read_connection(), wire::XattrPolicy::Create),
        (inner.store.connection(), wire::XattrPolicy::Replace),
    ] {
        let mutation = wire::SetXattrRequest {
            target: request.clone(),
            operation_id: id(),
            name: "user.retry".into(),
            value: if matches!(policy, wire::XattrPolicy::Create) {
                vec![1]
            } else {
                vec![2]
            },
            policy,
        };
        let attribute = wire::XattrRequest {
            target: request.clone(),
            name: mutation.name.clone(),
        };
        let before = f.mount.get_xattr(attribute.clone()).await;
        let pool = connection.get_sqlite_connection_pool();
        let mut held = Vec::new();
        for _ in 0..pool.options().get_max_connections() {
            held.push(
                tokio::time::timeout(WAIT, pool.acquire())
                    .await
                    .unwrap()
                    .unwrap(),
            );
        }
        let error = tokio::time::timeout(WAIT, f.mount.set_xattr(mutation.clone()))
            .await
            .unwrap()
            .unwrap_err();
        assert!(matches!(
            error,
            wire::MountError::Failure {
                code: wire::FailureCode::Capacity,
                ..
            }
        ));
        assert!(inner.failure.borrow().is_none());
        assert!(inner.host_failure.borrow().is_none());
        assert!(!inner.admission.lock().unwrap().closing);
        drop(held);
        assert_eq!(f.mount.get_xattr(attribute.clone()).await, before);
        let expected = mutation.value.clone();
        f.mount.set_xattr(mutation).await.unwrap();
        assert_eq!(f.mount.get_xattr(attribute).await.unwrap(), expected);
    }
    tokio::time::timeout(WAIT, f.finish()).await.unwrap();
    assert_eq!(logging.close().await.unwrap(), Counts::default());
    assert_db_failure_pool_timeout_records(
        logs.path(),
        &[["native", "set_xattr", "platform", "native_work"]; 2],
    );
}

#[tokio::test(flavor = "current_thread")]
async fn db_failure_native_snapshot_pool_timeout_after_xattr_commit_remains_fatal() {
    use std::time::Duration;
    use weft_host_logging::{Counts, Logging};
    use weft_storage::{DatabaseCategory, DatabaseError};

    const WAIT: Duration = Duration::from_secs(15);
    let logs = tempfile::tempdir().unwrap();
    let logging = Logging::open(logs.path(), "off,weft::db_failure=warn").unwrap();
    let dispatch = logging.dispatch();
    // All owned tasks run on this test's current-thread runtime.
    let _default = tracing::dispatcher::set_default(&dispatch);
    let f = Fixture::new().await;
    let request = target(&f.session, &f.first);
    let healthy = f.mount.get(request.clone()).await.unwrap();
    assert_eq!(healthy.entry.identity(), f.first.entry.identity());
    assert_eq!(healthy.native_incarnation, f.first.native_incarnation);
    let mut missing = request.clone();
    missing.native_incarnation = i64::MAX as u64;
    assert!(matches!(
        f.mount.get(missing).await,
        Err(wire::MountError::Failure {
            code: wire::FailureCode::NotFound,
            ..
        })
    ));
    let inner = &f.mount.inner;
    assert!(inner.failure.borrow().is_none());
    inner.scheduler_stop.cancel();
    inner.background.close();
    inner.background.wait().await;
    // Park the Owner's notification queue. Catalog writes are independent of it,
    // so we can witness the commit before starving the final snapshot's pool.
    let (ready, waiting) = tokio::sync::oneshot::channel();
    let (release, resume) = tokio::sync::oneshot::channel();
    let owner = inner.owner.clone();
    let gate = tokio::spawn(async move {
        owner
            .storage(move |_| {
                Box::pin(async move {
                    ready.send(()).unwrap();
                    resume.await.unwrap();
                    Ok(())
                })
            })
            .await
    });
    tokio::time::timeout(WAIT, waiting).await.unwrap().unwrap();
    let mutation = wire::SetXattrRequest {
        target: request.clone(),
        operation_id: id(),
        name: "user.pool-timeout".into(),
        value: vec![1],
        policy: wire::XattrPolicy::Create,
    };
    let mount = f.mount.clone();
    let write = tokio::spawn(async move { mount.set_xattr(mutation).await });
    let held = tokio::time::timeout(WAIT, async {
        loop {
            match inner
                .catalog
                .get_xattr(
                    &inner.options.catalog.mount_id,
                    catalog::OccurrenceId(request.item.occurrence_id),
                    "user.pool-timeout",
                )
                .await
            {
                Ok(value) => {
                    assert_eq!(value, [1]);
                    break;
                }
                Err(catalog::CatalogError::NoAttribute) => tokio::task::yield_now().await,
                Err(error) => panic!("unexpected catalog read error: {error:?}"),
            }
        }
        let pool = inner.store.read_connection().get_sqlite_connection_pool();
        assert_eq!(pool.options().get_acquire_timeout(), Duration::from_secs(5));
        let mut held = Vec::new();
        for _ in 0..pool.options().get_max_connections() {
            held.push(pool.acquire().await.unwrap());
        }
        held
    })
    .await
    .unwrap();
    release.send(()).unwrap();
    tokio::time::timeout(WAIT, gate)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let error = tokio::time::timeout(WAIT, write)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(matches!(
        &error,
        wire::MountError::Failure {
            code: wire::FailureCode::Io,
            ..
        }
    ));
    let crate::Error::Catalog(catalog::CatalogError::Database(cause)) =
        inner.failure.borrow().clone().unwrap()
    else {
        panic!("the original direct Catalog failure must remain fatal");
    };
    let safe = DatabaseError::from(cause.as_ref().clone());
    assert_eq!(safe.category(), DatabaseCategory::PoolTimeout);
    assert!(safe.code().is_none());
    assert_eq!(
        error,
        crate::mount::snapshot::error(crate::Error::Catalog(catalog::CatalogError::Database(
            cause.clone()
        )))
    );
    let Some(crate::Error::Catalog(catalog::CatalogError::Database(host_cause))) =
        inner.host_failure.borrow().clone()
    else {
        panic!("host and mount must retain the same failure");
    };
    assert!(Arc::ptr_eq(&cause, &host_cause));
    assert!(inner.admission.lock().unwrap().closing);
    assert!(matches!(
        f.mount.get(request).await,
        Err(wire::MountError::Failure {
            code: wire::FailureCode::Closed,
            ..
        })
    ));
    drop(held);
    assert!(
        tokio::time::timeout(WAIT, f.mount.detach(f.session.clone()))
            .await
            .unwrap()
            .is_err()
    );
    assert!(
        tokio::time::timeout(WAIT, f.host.close())
            .await
            .unwrap()
            .is_err()
    );
    assert_eq!(logging.close().await.unwrap(), Counts::default());
    assert_db_failure_pool_timeout_records(
        logs.path(),
        &[["native", "set_xattr", "platform", "native_work"]],
    );
}

#[tokio::test(flavor = "current_thread")]
async fn db_failure_callback_delivery_precedes_complete_and_survives_observer_drop() {
    use std::{sync::atomic::Ordering, time::Duration};
    use tokio::sync::oneshot;
    use weft_host_logging::{ACTIVE_FILE, Counts, Logging};
    use weft_mount_publisher as publisher;
    use weft_storage::{
        DatabaseCategory, DatabaseError,
        sea_orm::{DbErr, RuntimeErr},
    };

    const WAIT: Duration = Duration::from_secs(15);
    const PRIVATE: &str = "SELECT private_name FROM /s13-private-path?item_id=private-id";
    let logs = tempfile::tempdir().unwrap();
    let logging = Logging::open(logs.path(), "off,weft::db_failure=warn").unwrap();
    let dispatch = logging.dispatch();
    let _default = tracing::dispatcher::set_default(&dispatch);
    let f = Fixture::new().await;
    f.remote(NEW).await;
    let inner = &f.mount.inner;
    let old = inner
        .catalog
        .get(
            &f.session.mount_id,
            catalog::OccurrenceId(f.first.entry.occurrence_id),
        )
        .await
        .unwrap();
    let desired = inner
        .catalog
        .desired(
            &f.session.mount_id,
            old.parent,
            old.entry_id.as_ref().unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
    let state = inner
        .store
        .item_state(&inner.options.catalog.space)
        .await
        .unwrap();
    let plan = catalog::PublicationIntent {
        mount_id: f.session.mount_id.clone(),
        operation_id: id(),
        cursor: catalog::CatalogCursor {
            epoch: state.epoch,
            through: state.change_head,
        },
        change: catalog::PublicationChange::Put {
            expected: Some(old.stamp()),
            desired,
            replace: None,
        },
    };
    let stage = inner.catalog.prepare_staged(&plan).await.unwrap();
    let mut begin = super::request(&f.session.mount_id, 1);
    begin.session = f.session.clone();
    begin.ticket.operation_id = plan.operation_id;
    begin.actual = wire::ActualCallback::Create {
        parent: stage.temporary.parent.0,
        name: stage.temporary.name,
        kind: wire::EntryKind::File,
        link_target: None,
    };
    let (slot, receive) = inner
        .callbacks
        .register(begin.clone(), &inner.publisher)
        .unwrap();
    let mut delivered = slot.delivery.subscribe();
    let (prepared, ready) = oneshot::channel();
    let (resume, resume_delivery) = oneshot::channel();
    let worker = inner.clone();
    let completing = slot.clone();
    inner.callbacks.tasks.spawn(async move {
        let file_use = worker.acquire_writeback_use().await.unwrap();
        let _turn = worker.callbacks.turn.lock().await;
        let order = worker.snapshots.clone().write_owned().await;
        let sql = worker
            .catalog
            .publication_callback(
                &completing.begin.session.mount_id,
                &completing.begin.ticket.operation_id,
                &super::super::actual_in(&completing.begin.actual),
            )
            .await
            .unwrap();
        // Pause only after real successful SQL, before the production DTO conversion.
        prepared.send(Arc::downgrade(&file_use)).unwrap();
        resume_delivery.await.unwrap();
        let work = receive.unwrap();
        let replied = worker
            .reply_callback(
                completing.clone(),
                work.receive,
                order,
                Ok(sql),
                file_use.clone(),
            )
            .await;
        let result = completing.completion_result(replied);
        if let Err(error) = &result {
            worker.retain_if_fatal(error);
        }
        completing.drained.store(true, Ordering::Release);
        work.completion.finish(result);
    });
    let retained = tokio::time::timeout(WAIT, ready).await.unwrap().unwrap();
    let pool = inner.store.read_connection().get_sqlite_connection_pool();
    let max_connections = pool.options().get_max_connections() as usize;
    assert!(max_connections >= 1);
    assert_eq!(pool.options().get_acquire_timeout(), Duration::from_secs(5));
    let mut held = Vec::with_capacity(max_connections);
    for _ in 0..max_connections {
        held.push(
            tokio::time::timeout(WAIT, pool.acquire())
                .await
                .unwrap()
                .unwrap(),
        );
    }
    resume.send(()).unwrap();
    tokio::time::timeout(WAIT, async {
        while delivered.borrow_and_update().is_none() {
            delivered.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    let dto = slot.delivery.borrow().clone().unwrap();
    assert!(matches!(
        &dto,
        wire::CallbackDelivery::Failed {
            error: wire::MountError::Failure {
                code: wire::FailureCode::Io,
                ..
            }
        }
    ));
    assert!(
        inner.failure.borrow().is_none(),
        "conversion fatal still waits for Complete"
    );
    assert!(!inner.admission.lock().unwrap().closing);
    assert!(slot.done.completed().is_none());
    assert!(!slot.drained.load(Ordering::Acquire));
    assert!(slot.reply.lock().unwrap().outcome.is_none());
    assert!(inner.snapshots.try_write().is_ok());
    assert!(inner.callbacks.turn.try_lock().is_err());
    assert!(retained.upgrade().is_some());
    drop(delivered);
    let (same, repeated_receive) = inner
        .callbacks
        .register(begin.clone(), &inner.publisher)
        .unwrap();
    assert!(Arc::ptr_eq(&same, &slot));
    assert!(repeated_receive.is_none());
    assert_eq!(same.delivery.borrow().clone(), Some(dto.clone()));

    // A Publisher error skips conversion entirely. Queue this negative branch
    // behind the real failing delivery, using the same reply/turn/Complete composition.
    let mut negative = begin.clone();
    negative.reply_id = id();
    let (negative_slot, negative_receive) = inner
        .callbacks
        .register(negative.clone(), &inner.publisher)
        .unwrap();
    let mut negative_delivered = negative_slot.delivery.subscribe();
    let private_cause = Arc::new(DbErr::Query(RuntimeErr::Internal(PRIVATE.into())));
    let publisher_error =
        publisher::Error::Catalog(catalog::CatalogError::Database(private_cause.clone()));
    let worker = inner.clone();
    let completing = negative_slot.clone();
    inner.callbacks.tasks.spawn(async move {
        let file_use = worker.acquire_writeback_use().await.unwrap();
        let _turn = worker.callbacks.turn.lock().await;
        let order = worker.snapshots.clone().write_owned().await;
        let work = negative_receive.unwrap();
        let replied = worker
            .reply_callback(
                completing.clone(),
                work.receive,
                order,
                Err(publisher_error.clone()),
                file_use.clone(),
            )
            .await;
        let result = completing.completion_result(match replied {
            Ok(()) => Err(publisher_error),
            Err(cleanup) => Err(publisher::Error::Cleanup {
                cause: Arc::new(publisher_error),
                cleanup: Arc::new(cleanup),
            }),
        });
        if let Err(error) = &result {
            worker.retain_if_fatal(error);
        }
        completing.drained.store(true, Ordering::Release);
        work.completion.finish(result);
    });
    let mut draining = Box::pin(inner.callbacks.drain());
    assert!(futures::poll!(&mut draining).is_pending());
    assert!(slot.done.completed().is_none());
    assert!(!slot.drained.load(Ordering::Acquire));
    assert!(retained.upgrade().is_some());
    // Only this test logger drains here. Production submits the event without
    // flushing, and native Complete has not been signalled by any observer.
    assert_eq!(logging.close().await.unwrap(), Counts::default());
    let before_complete = assert_db_failure_pool_timeout_records(
        logs.path(),
        &[[
            "native_callback",
            "callback_delivery",
            "platform",
            "delivery_work",
        ]],
    );
    assert!(!before_complete.contains(PRIVATE));
    assert!(inner.failure.borrow().is_none());
    assert!(slot.reply.lock().unwrap().outcome.is_none());
    assert!(inner.snapshots.try_write().is_ok());
    assert!(inner.callbacks.turn.try_lock().is_err());
    assert!(retained.upgrade().is_some());
    drop(held);
    let complete = wire::CompleteCallbackRequest {
        begin: begin.clone(),
        outcome: wire::NativeReplyOutcome::Replied,
    };
    assert!(matches!(
        tokio::time::timeout(WAIT, inner.complete_callback(complete.clone()))
            .await
            .unwrap(),
        Err(crate::Error::Publisher(publisher::Error::ReplyLost))
    ));
    assert!(slot.drained.load(Ordering::Acquire));
    assert!(
        retained.upgrade().is_none(),
        "the original owned FileUse really ended"
    );
    let crate::Error::Catalog(catalog::CatalogError::Database(cause)) =
        inner.failure.borrow().clone().unwrap()
    else {
        panic!("Complete must retain the original direct conversion error");
    };
    let safe = DatabaseError::from(cause.as_ref().clone());
    assert_eq!(safe.category(), DatabaseCategory::PoolTimeout);
    assert!(safe.code().is_none());
    assert_eq!(
        dto,
        wire::CallbackDelivery::Failed {
            error: crate::mount::snapshot::error(crate::Error::Catalog(
                catalog::CatalogError::Database(cause.clone())
            )),
        }
    );
    assert!(inner.admission.lock().unwrap().closing);
    tokio::time::timeout(WAIT, async {
        while negative_delivered.borrow_and_update().is_none() {
            negative_delivered.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert!(matches!(
        &*negative_slot.delivery.borrow(),
        Some(wire::CallbackDelivery::Failed { .. })
    ));
    assert!(negative_slot.done.completed().is_none());
    assert!(!negative_slot.drained.load(Ordering::Acquire));
    assert!(futures::poll!(&mut draining).is_pending());
    let Err(crate::Error::Publisher(publisher::Error::Catalog(catalog::CatalogError::Database(
        returned,
    )))) = tokio::time::timeout(
        WAIT,
        inner.complete_callback(wire::CompleteCallbackRequest {
            begin: negative,
            outcome: wire::NativeReplyOutcome::Replied,
        }),
    )
    .await
    .unwrap()
    else {
        panic!("the incoming Publisher error must continue unchanged");
    };
    assert!(Arc::ptr_eq(&private_cause, &returned));
    tokio::time::timeout(WAIT, &mut draining).await.unwrap();
    assert!(negative_slot.drained.load(Ordering::Acquire));
    assert!(inner.callbacks.turn.try_lock().is_ok());
    let (same, repeated_receive) = inner.callbacks.register(begin, &inner.publisher).unwrap();
    assert!(Arc::ptr_eq(&same, &slot));
    assert!(repeated_receive.is_none());
    assert_eq!(same.delivery.borrow().clone(), Some(dto));
    assert!(matches!(
        inner.complete_callback(complete).await,
        Err(crate::Error::Publisher(publisher::Error::ReplyLost))
    ));
    let Some(crate::Error::Catalog(catalog::CatalogError::Database(still_first))) =
        inner.failure.borrow().clone()
    else {
        panic!("the first direct conversion failure must remain sticky");
    };
    assert!(Arc::ptr_eq(&cause, &still_first));
    assert!(
        tokio::time::timeout(WAIT, f.mount.detach(f.session.clone()))
            .await
            .unwrap()
            .is_err()
    );
    assert!(
        tokio::time::timeout(WAIT, f.host.close())
            .await
            .unwrap()
            .is_err()
    );
    assert_eq!(
        logging.counts(),
        Counts::default(),
        "no attempted duplicate after the test logger closed"
    );
    assert_eq!(
        std::fs::read_to_string(logs.path().join(ACTIVE_FILE)).unwrap(),
        before_complete
    );
}

#[tokio::test]
async fn native_lookup_and_xattrs_check_the_session_identity_before_names() {
    let fixture = Fixture::new().await;
    let target = target(&fixture.session, &fixture.alias);
    let mount = &fixture.mount;
    let other_id = target.item.file_id + 100;
    let mut wrong_file = target.clone();
    wrong_file.item.file_id = other_id;
    let mut missing = target.clone();
    missing.item.occurrence_id = i64::MAX as u64;
    let mut zero = target.clone();
    zero.native_incarnation = 0;
    let mut unknown = target.clone();
    unknown.native_incarnation = other_id;
    let xattr = |target: &wire::ItemRequest, name: &str| wire::XattrRequest {
        target: target.clone(),
        name: name.into(),
    };
    let lookup = |target: &wire::ItemRequest| wire::LookupRequest {
        target: target.clone(),
        name: ".".into(),
    };
    for (request, expected) in [
        (&wrong_file, wire::FailureCode::Stale),
        (&zero, wire::FailureCode::Stale),
        (&missing, wire::FailureCode::NotFound),
        (&unknown, wire::FailureCode::NotFound),
    ] {
        for error in [
            mount.lookup(lookup(request)).await.unwrap_err(),
            mount.list_xattrs(request.clone()).await.unwrap_err(),
            mount.get_xattr(xattr(request, "")).await.unwrap_err(),
        ] {
            assert!(matches!(error, wire::MountError::Failure {code, ..} if code == expected));
        }
    }
    assert!(matches!(
        mount.lookup(lookup(&target)).await,
        Err(wire::MountError::Failure {
            code: wire::FailureCode::NotDirectory,
            ..
        })
    ));
    assert!(matches!(
        mount.get_xattr(xattr(&target, "")).await,
        Err(wire::MountError::Failure {
            code: wire::FailureCode::InvalidArgument,
            ..
        })
    ));
    assert!(matches!(
        mount.get_xattr(xattr(&target, "user.missing")).await,
        Err(wire::MountError::Failure {
            code: wire::FailureCode::NoAttribute,
            ..
        })
    ));
    assert!(mount.list_xattrs(target.clone()).await.unwrap().is_empty());
    mount
        .reclaim(wire::ReclaimRequest {
            target: target.clone(),
            retain_id: fixture.alias.retain_id.clone().unwrap(),
        })
        .await
        .unwrap();
    for error in [
        mount.lookup(lookup(&target)).await.unwrap_err(),
        mount.get_xattr(xattr(&target, "")).await.unwrap_err(),
        mount.list_xattrs(target).await.unwrap_err(),
    ] {
        assert!(matches!(
            error,
            wire::MountError::Failure {
                code: wire::FailureCode::Stale,
                ..
            }
        ));
    }
    fixture.finish().await;
}
