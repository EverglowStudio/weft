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
        let mut order = inner.snapshots.lock().await;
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
            .callback_delivery(actual, result, &mut order, &file_use)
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
    let gate = f.mount.inner.snapshots.lock().await;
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
    assert!(f.mount.inner.snapshots.try_lock().is_ok());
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
    let queue = |slot: Arc<super::super::Slot>, receive| {
        let inner = inner.clone();
        let tasks = inner.callbacks.tasks.clone();
        tasks.spawn(async move {
            let file_use = inner.acquire_writeback_use().await.unwrap();
            let _turn = inner.callbacks.turn.lock().await;
            let order = inner.snapshots.clone().lock_owned().await;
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
                .reply_callback(slot.clone(), receive, order, result, file_use.clone())
                .await
                .map_err(crate::Error::from);
            slot.done.send_replace(Some(result));
            slot.drained.store(true, Ordering::Release);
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
    let ordinary = inner.snapshots.lock().await;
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
