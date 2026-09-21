//! Real SQLite/CAS and ordinary-disk contracts, not an FSKit callback emulator.
//! Disk inodes are deliberately separate from catalog FileIds/incarnations.
//! Each SQL fixture callback below follows its independently asserted disk call;
//! only the production mounted contract can prove kernel callback correlation.
use crate::{
    Error,
    contracts::{Fixture, folder, link, plans, temp},
    executor::Executor,
    gate::Gate,
    native::Native,
    repository::Repository,
};
use futures::FutureExt;
use std::{fs, io::Read, os::unix::fs::MetadataExt};
use weft_core::files::FileStore;
use weft_mount_catalog::*;
use weft_storage::items::{ItemFile, ItemKind, ItemMutation, ItemOrderTarget, ItemRef};

pub(crate) struct Files {
    pub(crate) sql: Fixture,
    pub(crate) disk: tempfile::TempDir,
    pub(crate) old: [Entry; 2],
    pub(crate) new_file: ItemFile,
}

impl Files {
    pub(crate) async fn alias(&self, name: &str) -> StagedPublication {
        let result = self
            .sql
            .mutate(vec![link(
                name,
                ItemRef::Id(self.sql.config.root_item_id.clone()),
                ItemRef::Id(self.old[0].canonical_item_id.clone()),
            )])
            .await;
        let repository = self.sql.repository().await;
        let desired = repository
            .desired(OccurrenceId::ROOT, result.created_edges[name].clone())
            .await
            .unwrap()
            .unwrap();
        let state = repository.state().await.unwrap();
        repository
            .prepare(PublicationIntent {
                operation_id: uuid::Uuid::new_v4().to_string(),
                mount_id: self.sql.config.mount_id.clone(),
                cursor: CatalogCursor {
                    epoch: state.epoch,
                    through: state.change_head,
                },
                change: PublicationChange::Put {
                    expected: None,
                    desired,
                    replace: None,
                },
            })
            .await
            .unwrap()
    }

    /// Exercise the real P15 catalog hook plus SetFile/Ready in one Immediate
    /// transaction. The full P15 session/host interlock belongs to B's contracts.
    pub(crate) async fn seal(&self) -> ItemFile {
        use weft_storage::{
            items::{LocalFileFact, LocalFileStatus},
            sea_orm::{SqliteTransactionMode, TransactionOptions, TransactionTrait},
        };
        fs::write(self.disk.path().join("alpha"), [b's'; 84]).unwrap();
        let manifest = FileStore::open(self.disk.path().join("cas"))
            .unwrap()
            .import_file(self.disk.path().join("alpha"))
            .unwrap();
        let file = ItemFile {
            hash: manifest.hash,
            size: manifest.size,
            media_type: "application/octet-stream".into(),
        };
        let request = FileCommit {
            space: self.sql.config.space.clone(),
            operation_id: uuid::Uuid::new_v4().to_string(),
            canonical_item_id: self.old[0].canonical_item_id.clone(),
            expected_file: self.old[0].file.clone().unwrap(),
            new_file: file.clone(),
            dirty_session_id: uuid::Uuid::new_v4().to_string(),
            durable_revision: 3,
        };
        self.sql
            .owner
            .storage_write(move |store| {
                async move {
                    let tx = store
                        .connection()
                        .begin_with_options(TransactionOptions {
                            sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
                            ..Default::default()
                        })
                        .await
                        .unwrap();
                    let catalog = CatalogStore::new(store);
                    let receipt = catalog
                        .commit_file_in_transaction(&tx, &request)
                        .await
                        .unwrap();
                    store
                        .item_mutate_in_transaction(
                            &tx,
                            &request.space,
                            &request.operation_id,
                            None,
                            &[ItemMutation::SetFile {
                                item: ItemRef::Id(request.canonical_item_id.clone()),
                                file: request.new_file.clone(),
                            }],
                        )
                        .await
                        .unwrap();
                    store
                        .item_record_file_fact_in_transaction(
                            &tx,
                            &request.space,
                            &request.canonical_item_id,
                            &LocalFileFact {
                                hash: request.new_file.hash.clone(),
                                size: request.new_file.size,
                                status: LocalFileStatus::Ready,
                                verified_bytes: request.new_file.size,
                            },
                            false,
                        )
                        .await
                        .unwrap();
                    tx.commit().await.unwrap();
                    assert_eq!(catalog.file_receipt(&request).await.unwrap(), Some(receipt));
                    Ok(())
                }
                .boxed()
            })
            .await
            .unwrap();
        file
    }

    pub(crate) async fn new() -> Self {
        let disk = tempfile::tempdir().unwrap();
        fs::write(disk.path().join("alpha"), [b'o'; 78]).unwrap();
        fs::hard_link(disk.path().join("alpha"), disk.path().join("beta")).unwrap();
        fs::write(disk.path().join("new-content"), [b'n'; 90]).unwrap();
        let cas = FileStore::open(disk.path().join("cas")).unwrap();
        let file = |name: &str| {
            let imported = cas.import_file(disk.path().join(name)).unwrap();
            ItemFile {
                hash: imported.hash,
                size: imported.size,
                media_type: "application/octet-stream".into(),
            }
        };
        let old_file = file("alpha");
        let new_file = file("new-content");
        let sql = Fixture::new(vec![
            folder("root"),
            folder("destination"),
            ItemMutation::Create {
                temp_id: "file".into(),
                kind: ItemKind::File,
                title: "File".into(),
                properties: Default::default(),
                file: Some(old_file),
            },
            link("alpha", temp("root"), temp("file")),
            link("beta", temp("root"), temp("file")),
            link("destination", temp("root"), temp("destination")),
        ])
        .await;
        let old = [
            sql.lookup(OccurrenceId::ROOT, "alpha".into()).await,
            sql.lookup(OccurrenceId::ROOT, "beta".into()).await,
        ];
        let mount = sql.config.mount_id.clone();
        sql.owner
            .storage(move |store| {
                async move {
                    Ok(CatalogStore::new(store)
                        .configure_attributes(&mount, 501, 20)
                        .await)
                }
                .boxed()
            })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(old[0].file_id, old[1].file_id);
        assert_eq!(old[0].native_incarnation, old[1].native_incarnation);
        Self {
            sql,
            disk,
            old,
            new_file,
        }
    }

    pub(crate) async fn change(&self, mut extra: Vec<ItemMutation>) {
        extra.push(ItemMutation::SetFile {
            item: ItemRef::Id(self.old[0].canonical_item_id.clone()),
            file: self.new_file.clone(),
        });
        self.sql.mutate(extra).await;
    }

    pub(crate) fn native(&self) -> Native {
        Native::open(
            self.disk.path(),
            FileId(fs::metadata(self.disk.path()).unwrap().ino()),
        )
        .unwrap()
    }

    async fn attributes(&self, entry: &Entry) -> AttributeSnapshot {
        let mount = self.sql.config.mount_id.clone();
        let occurrence = entry.occurrence_id;
        let incarnation = entry.native_incarnation;
        self.sql
            .owner
            .storage(move |store| {
                async move {
                    Ok(CatalogStore::new(store)
                        .attributes_native(&mount, occurrence, incarnation)
                        .await)
                }
                .boxed()
            })
            .await
            .unwrap()
            .unwrap()
    }

    pub(crate) async fn create(
        &self,
        repository: &Repository,
        stage: &StagedPublication,
    ) -> StagedPublication {
        let directory = self.native().directory(&[]).unwrap();
        let before = directory
            .observe(&stage.source.as_ref().unwrap().name)
            .unwrap()
            .unwrap();
        directory
            .create(&stage.temporary.name, EntryKind::File, None)
            .unwrap();
        let temporary = directory.observe(&stage.temporary.name).unwrap().unwrap();
        assert_ne!(
            before.file_id, temporary.file_id,
            "real exclusive Create allocates a new inode"
        );
        // Ordinary disk needs fixture bytes. Production Create obtains immutable
        // virtual contents from catalog/CAS and never writes or truncates here.
        fs::copy(
            self.disk.path().join("new-content"),
            self.disk.path().join(&stage.temporary.name),
        )
        .unwrap();
        assert_eq!(
            directory
                .observe(&stage.source.as_ref().unwrap().name)
                .unwrap(),
            Some(before)
        );
        let result = repository
            .callback(
                stage.publication.intent.operation_id.clone(),
                PublicationCallback::Create {
                    parent: stage.temporary.parent,
                    name: stage.temporary.name.clone(),
                    kind: EntryKind::File,
                    link_target: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(result.staging.phase, PublicationStagePhase::Materialized);
        assert!(result.receipt.is_none());
        let actual = result.entry.unwrap();
        assert_eq!(actual.occurrence_id, stage.temporary.occurrence_id);
        assert_eq!(
            actual.native_incarnation,
            stage.temporary.native_incarnation
        );
        result.staging
    }
}

async fn plan_for(repository: &Repository, occurrence: OccurrenceId) -> PublicationIntent {
    plans(repository)
        .await
        .into_iter()
        .find(|intent| {
            matches!(&intent.change, PublicationChange::Put { expected: Some(stamp), .. }
            if stamp.occurrence_id == occurrence)
        })
        .expect("unapplied alias must remain discoverable")
}

pub(crate) fn install(stage: &StagedPublication) -> PublicationCallback {
    let destination = stage.destination.as_ref().unwrap();
    PublicationCallback::Rename {
        file_id: stage.temporary.file_id,
        native_incarnation: stage.temporary.native_incarnation,
        source_parent: stage.temporary.parent,
        source_name: stage.temporary.name.clone(),
        destination_parent: destination.parent,
        destination_name: destination.name.clone(),
        over_file_id: Some(destination.file_id),
        over_native_incarnation: Some(destination.native_incarnation),
    }
}

fn assert_replacement(stage: &StagedPublication, old: &Entry, file: &ItemFile) {
    assert!(matches!(
        stage.publication.intent.change,
        PublicationChange::Put { .. }
    ));
    assert_eq!(stage.source.as_ref(), Some(old));
    assert_eq!(stage.destination.as_ref(), Some(old));
    assert!(stage.old_temporary.is_none());
    assert_ne!(stage.temporary.occurrence_id, old.occurrence_id);
    assert_eq!(stage.temporary.file_id, old.file_id);
    assert_ne!(stage.temporary.native_incarnation, old.native_incarnation);
    assert_ne!(stage.temporary.native_incarnation, 0);
    assert_eq!(stage.temporary.file.as_ref(), Some(file));
}

#[tokio::test]
async fn every_realized_alias_requires_create_and_exact_replace_before_cursor_advance() {
    let mut files = Files::new().await;
    let mut held = fs::File::open(files.disk.path().join("alpha")).unwrap();
    let cas = FileStore::open(files.disk.path().join("cas")).unwrap();
    let mut reader = cas
        .open_reader(&files.old[0].file.as_ref().unwrap().hash)
        .unwrap();
    let old_attributes = files.attributes(&files.old[0]).await;
    files.change(vec![]).await;
    let repository = files.sql.repository().await;
    let cursor = repository.cursor().await.unwrap();
    let first = repository
        .prepare(plan_for(&repository, files.old[0].occurrence_id).await)
        .await
        .unwrap();
    let second_intent = plan_for(&repository, files.old[1].occurrence_id).await;
    assert_replacement(&first, &files.old[0], &files.new_file);
    let incarnation = first.temporary.native_incarnation;
    let target = first.publication.intent.cursor.clone();
    let first = files.create(&repository, &first).await;
    assert_eq!(
        repository.entry(files.old[0].occurrence_id).await.unwrap(),
        files.old[0]
    );
    assert!(matches!(
        repository.advance(cursor.clone(), target.clone()).await,
        Err(Error::Catalog(CatalogError::Conflict))
    ));
    let actual = install(&first);
    let mut stale = actual.clone();
    if let PublicationCallback::Rename {
        native_incarnation, ..
    } = &mut stale
    {
        *native_incarnation = files.old[0].native_incarnation;
    }
    assert!(matches!(
        repository
            .callback(first.publication.intent.operation_id.clone(), stale)
            .await,
        Err(Error::Catalog(CatalogError::Conflict))
    ));
    let directory = files.native().directory(&[]).unwrap();
    directory
        .rename(&first.temporary.name, &directory, "alpha", true)
        .unwrap();
    let result = repository
        .callback(
            first.publication.intent.operation_id.clone(),
            actual.clone(),
        )
        .await
        .unwrap();
    assert_eq!(result.staging.phase, PublicationStagePhase::Applied);
    assert_eq!(
        result.entry.as_ref().unwrap().occurrence_id,
        files.old[0].occurrence_id
    );
    assert_eq!(
        result.entry.as_ref().unwrap().native_incarnation,
        incarnation
    );
    assert_eq!(
        result.receipt.as_ref().unwrap().occurrence_id,
        files.old[0].occurrence_id
    );
    assert_eq!(
        result.receipt.as_ref().unwrap().native_incarnation,
        incarnation
    );
    assert_eq!(
        repository
            .callback(first.publication.intent.operation_id.clone(), actual)
            .await
            .unwrap(),
        result
    );
    assert_eq!(
        fs::read(files.disk.path().join("alpha")).unwrap(),
        [b'n'; 90]
    );
    assert_eq!(
        fs::read(files.disk.path().join("beta")).unwrap(),
        [b'o'; 78]
    );
    assert_eq!(
        repository.entry(files.old[1].occurrence_id).await.unwrap(),
        files.old[1],
        "one installed alias must not update the other alias's applied bytes"
    );
    let planned = plan_for(&repository, files.old[1].occurrence_id).await;
    assert_eq!(planned.change, second_intent.change);
    let second = repository.prepare(planned).await.unwrap();
    assert_replacement(&second, &files.old[1], &files.new_file);
    assert_eq!(second.temporary.native_incarnation, incarnation);
    assert!(matches!(
        repository.advance(cursor.clone(), target.clone()).await,
        Err(Error::Catalog(CatalogError::Conflict))
    ));
    drop(repository);
    files.sql.reopen().await;
    let repository = files.sql.repository().await;
    assert_eq!(
        repository
            .staging(second.publication.intent.operation_id.clone())
            .await
            .unwrap(),
        second
    );
    let second = files.create(&repository, &second).await;
    let directory = files.native().directory(&[]).unwrap();
    directory
        .rename(&second.temporary.name, &directory, "beta", true)
        .unwrap();
    let result = repository
        .callback(
            second.publication.intent.operation_id.clone(),
            install(&second),
        )
        .await
        .unwrap();
    assert_eq!(result.staging.phase, PublicationStagePhase::Applied);
    assert_eq!(
        result.entry.as_ref().unwrap().occurrence_id,
        files.old[1].occurrence_id
    );
    assert_eq!(
        result.entry.as_ref().unwrap().native_incarnation,
        incarnation
    );
    assert_eq!(
        result.receipt.as_ref().unwrap().native_incarnation,
        incarnation
    );
    assert_eq!(
        fs::read(files.disk.path().join("beta")).unwrap(),
        [b'n'; 90]
    );
    let mut bytes = Vec::new();
    held.read_to_end(&mut bytes).unwrap();
    assert_eq!(bytes, [b'o'; 78]);
    assert_eq!(held.metadata().unwrap().len(), 78);
    assert_eq!(reader.read_at(0, 78).unwrap().as_ref(), &[b'o'; 78]);
    let old = files.attributes(&files.old[0]).await;
    assert!(!old.entry.present);
    assert_eq!(old.entry.file, files.old[0].file);
    assert_eq!(
        old.entry.native_incarnation,
        files.old[0].native_incarnation
    );
    assert_eq!(old.attributes.mode, old_attributes.attributes.mode);
    assert_eq!(
        old.attributes.modify_time_ns,
        old_attributes.attributes.modify_time_ns
    );
    let temporary = files.attributes(&first.temporary).await;
    assert!(!temporary.entry.present);
    assert_eq!(temporary.entry.file.as_ref(), Some(&files.new_file));
    assert_eq!(temporary.entry.native_incarnation, incarnation);
    assert!(plans(&repository).await.into_iter().all(
        |intent| !matches!(intent.change, PublicationChange::Put { expected: Some(stamp), .. }
            if files.old.iter().any(|entry| entry.occurrence_id == stamp.occurrence_id))
    ));
    repository.advance(cursor, target.clone()).await.unwrap();
    assert_eq!(repository.cursor().await.unwrap(), target);
    files.sql.owner.close().await.unwrap();
}

#[tokio::test]
async fn executor_creates_new_temporary_but_missing_native_callback_cannot_install_or_settle() {
    let files = Files::new().await;
    files.change(vec![]).await;
    let repository = files.sql.repository().await;
    let stage = repository
        .prepare(plan_for(&repository, files.old[0].occurrence_id).await)
        .await
        .unwrap();
    let cursor = repository.cursor().await.unwrap();
    let gate = Gate::new();
    // Direct component binding is intentionally an ordinary directory. There
    // is no native callback, so the owned real Create must report ReplyLost.
    gate.session(Some(uuid::Uuid::new_v4().to_string()))
        .unwrap();
    let executor = Executor {
        repository: repository.clone(),
        native: files.native(),
        gate: gate.clone(),
        inspector: None,
    };
    assert!(matches!(
        executor.publish(stage.clone()).await,
        Err(Error::ReplyLost)
    ));
    let directory = files.native().directory(&[]).unwrap();
    let old = directory.observe("alpha").unwrap().unwrap();
    let new = directory.observe(&stage.temporary.name).unwrap().unwrap();
    assert_ne!(old.file_id, new.file_id);
    assert_eq!(old.size, 78);
    assert_eq!(
        new.size, 0,
        "publisher never copies media bytes into the new file"
    );
    assert_eq!(gate.quiescent().unwrap().1, 1);
    assert_eq!(
        repository
            .staging(stage.publication.intent.operation_id.clone())
            .await
            .unwrap(),
        stage
    );
    assert_eq!(
        repository.entry(files.old[0].occurrence_id).await.unwrap(),
        files.old[0]
    );
    assert_eq!(repository.cursor().await.unwrap(), cursor);
    assert!(matches!(
        repository
            .advance(cursor, stage.publication.intent.cursor.clone())
            .await,
        Err(Error::Catalog(CatalogError::Conflict))
    ));
    directory
        .remove(&stage.temporary.name, EntryKind::File)
        .unwrap();
    files.sql.owner.close().await.unwrap();
}

#[tokio::test]
async fn materialized_content_reopen_reverses_only_new_temporary_and_fences_late_install() {
    let mut files = Files::new().await;
    files.change(vec![]).await;
    let repository = files.sql.repository().await;
    let stage = repository
        .prepare(plan_for(&repository, files.old[0].occurrence_id).await)
        .await
        .unwrap();
    let stage = files.create(&repository, &stage).await;
    let operation = stage.publication.intent.operation_id.clone();
    let cursor = repository.cursor().await.unwrap();
    drop(repository);
    files.sql.reopen().await;
    let repository = files.sql.repository().await;
    assert_eq!(repository.staging(operation.clone()).await.unwrap(), stage);
    let remove = PublicationCallback::RevertRemove {
        file_id: stage.temporary.file_id,
        native_incarnation: stage.temporary.native_incarnation,
        parent: stage.temporary.parent,
        name: stage.temporary.name.clone(),
    };
    let mut stale = remove.clone();
    if let PublicationCallback::RevertRemove {
        native_incarnation, ..
    } = &mut stale
    {
        *native_incarnation = files.old[0].native_incarnation;
    }
    assert!(matches!(
        repository.callback(operation.clone(), stale).await,
        Err(Error::Catalog(CatalogError::Conflict))
    ));
    files
        .native()
        .directory(&[])
        .unwrap()
        .remove(&stage.temporary.name, EntryKind::File)
        .unwrap();
    let result = repository
        .callback(operation.clone(), remove.clone())
        .await
        .unwrap();
    assert_eq!(result.staging.phase, PublicationStagePhase::Reverted);
    assert!(result.receipt.is_none());
    assert_eq!(
        repository
            .callback(operation.clone(), remove)
            .await
            .unwrap(),
        result
    );
    assert!(matches!(
        repository
            .callback(operation.clone(), install(&stage))
            .await,
        Err(Error::Catalog(CatalogError::Conflict))
    ));
    for old in &files.old {
        assert_eq!(repository.entry(old.occurrence_id).await.unwrap(), *old);
        assert_eq!(
            fs::read(files.disk.path().join(&old.name)).unwrap(),
            [b'o'; 78]
        );
    }
    assert!(matches!(
        repository
            .advance(cursor.clone(), stage.publication.intent.cursor.clone())
            .await,
        Err(Error::Catalog(CatalogError::Conflict))
    ));
    let replacement = crate::publication::replacement(&repository, &result.staging)
        .await
        .unwrap();
    let next = repository
        .supersede(stage.publication.intent, replacement)
        .await
        .unwrap();
    assert_eq!(next.phase, PublicationStagePhase::Reserved);
    assert_ne!(next.temporary.occurrence_id, stage.temporary.occurrence_id);
    assert_replacement(&next, &files.old[0], &files.new_file);
    assert!(
        repository
            .staging(operation)
            .await
            .unwrap()
            .publication
            .receipt
            .is_none()
    );
    assert_eq!(repository.cursor().await.unwrap(), cursor);
    files.sql.owner.close().await.unwrap();
}

#[tokio::test]
async fn simultaneous_content_and_name_or_parent_change_remains_pending_with_no_receipt() {
    for move_parent in [false, true] {
        let files = Files::new().await;
        let change = if move_parent {
            let destination = files
                .sql
                .lookup(OccurrenceId::ROOT, "destination".into())
                .await;
            ItemMutation::MoveEdge {
                edge_id: files.old[0].entry_id.clone().unwrap(),
                parent: ItemRef::Id(destination.canonical_item_id),
                order: ItemOrderTarget::End,
            }
        } else {
            ItemMutation::SetEdgeName {
                edge_id: files.old[0].entry_id.clone().unwrap(),
                name: "renamed".into(),
            }
        };
        files.change(vec![change]).await;
        let repository = files.sql.repository().await;
        let cursor = repository.cursor().await.unwrap();
        let intent = plan_for(&repository, files.old[0].occurrence_id).await;
        assert!(matches!(
            repository.prepare(intent.clone()).await,
            Err(Error::Catalog(CatalogError::Conflict))
        ));
        let pending = repository.pending(String::new()).await.unwrap();
        let pending = pending
            .iter()
            .find(|pending| pending.intent == intent)
            .expect("unsupported combination remains durable pending");
        assert!(
            pending.receipt.is_none()
                && pending.abandonment.is_none()
                && pending.superseded.is_none()
        );
        assert!(matches!(
            repository.advance(cursor.clone(), intent.cursor).await,
            Err(Error::Catalog(CatalogError::Conflict))
        ));
        assert_eq!(repository.cursor().await.unwrap(), cursor);
        for old in &files.old {
            assert_eq!(repository.entry(old.occurrence_id).await.unwrap(), *old);
            assert_eq!(
                fs::read(files.disk.path().join(&old.name)).unwrap(),
                [b'o'; 78]
            );
        }
        files.sql.owner.close().await.unwrap();
    }
}
