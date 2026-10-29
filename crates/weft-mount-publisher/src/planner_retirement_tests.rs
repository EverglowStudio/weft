//! Real `weft-storage`/Owner/SQLite callbacks and ordinary disk operations. Catalog IDs
//! remain distinct from disk inodes; these contracts do not emulate FSKit.
use super::*;
use crate::contracts::{Fixture, folder, link, temp};
use futures::FutureExt;
use std::{
    fs,
    io::Read,
    os::unix::fs::{MetadataExt, symlink},
    path::{Path, PathBuf},
    time::Duration,
};
use weft_core::files::FileStore;
use weft_mount_catalog::{
    CatalogStore, PublicationCallback, PublicationStagePhase, StagedPublication,
};
use weft_storage::{
    items::{ItemContentKind, ItemFile, ItemMutation, ItemOrderTarget, ItemRef},
    sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query, Table},
    },
};

const WAIT: Duration = Duration::from_secs(15);
const DATA: &[u8] = b"retained descendant content";

async fn observe(fixture: &Fixture, parent: OccurrenceId) {
    let mount = fixture.config.mount_id.clone();
    fixture
        .owner
        .storage(move |store| {
            async move {
                Ok(CatalogStore::new(store)
                    .page(&mount, parent, "", MAX_PAGE)
                    .await)
            }
            .boxed()
        })
        .await
        .unwrap()
        .unwrap();
}

async fn intent(repository: &Repository, change: PublicationChange) -> PublicationIntent {
    let state = repository.state().await.unwrap();
    PublicationIntent {
        operation_id: Uuid::new_v4().to_string(),
        mount_id: repository.config.mount_id.clone(),
        cursor: CatalogCursor {
            epoch: state.epoch,
            through: state.change_head,
        },
        change,
    }
}

async fn path(repository: &Repository, disk: &Path, entry: &Entry) -> PathBuf {
    let mut path = disk.to_owned();
    for component in repository.path(entry.parent).await.unwrap() {
        path.push(component.name);
    }
    path.join(&entry.name)
}

fn create_disk(path: &Path, entry: &Entry) {
    match entry.kind {
        EntryKind::Directory => fs::create_dir(path).unwrap(),
        EntryKind::CycleLink | EntryKind::GenerationLink => {
            symlink(entry.link_target.as_ref().unwrap(), path).unwrap()
        }
        EntryKind::File => fs::write(path, DATA).unwrap(),
    }
}

async fn create_slot(
    repository: &Repository,
    operation: &str,
    entry: &Entry,
    disk: &Path,
) -> StagedPublication {
    create_disk(&path(repository, disk, entry).await, entry);
    repository
        .callback(
            operation.into(),
            PublicationCallback::Create {
                parent: entry.parent,
                name: entry.name.clone(),
                kind: entry.kind,
                link_target: entry.link_target.clone(),
            },
        )
        .await
        .unwrap()
        .staging
}

async fn rename_slot(
    repository: &Repository,
    operation: &str,
    from: &Entry,
    to: &Entry,
    disk: &Path,
) -> StagedPublication {
    let source = path(repository, disk, from).await;
    let destination = path(repository, disk, to).await;
    let before = fs::symlink_metadata(&source).unwrap();
    assert!(
        fs::symlink_metadata(&destination)
            .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
    );
    fs::rename(&source, &destination).unwrap();
    let after = fs::symlink_metadata(&destination).unwrap();
    assert_eq!(
        (before.dev(), before.ino(), before.mode()),
        (after.dev(), after.ino(), after.mode())
    );
    assert!(!source.exists());
    repository
        .callback(
            operation.into(),
            PublicationCallback::Rename {
                file_id: from.file_id,
                native_incarnation: from.native_incarnation,
                source_parent: from.parent,
                source_name: from.name.clone(),
                destination_parent: to.parent,
                destination_name: to.name.clone(),
                over_file_id: None,
                over_native_incarnation: None,
            },
        )
        .await
        .unwrap()
        .staging
}

async fn remove_slot(
    repository: &Repository,
    operation: &str,
    entry: &Entry,
    disk: &Path,
) -> StagedPublication {
    let path = path(repository, disk, entry).await;
    if entry.kind == EntryKind::Directory {
        fs::remove_dir(&path).unwrap();
    } else {
        fs::remove_file(&path).unwrap();
    }
    repository
        .callback(
            operation.into(),
            PublicationCallback::Remove {
                file_id: entry.file_id,
                native_incarnation: entry.native_incarnation,
                parent: entry.parent,
                name: entry.name.clone(),
            },
        )
        .await
        .unwrap()
        .staging
}

async fn apply_put(repository: &Repository, plan: PublicationIntent, disk: &Path) -> Entry {
    let stage = repository.prepare(plan.clone()).await.unwrap();
    let stage = if let Some(source) = stage.source.as_ref().filter(|entry| entry.present) {
        rename_slot(
            repository,
            &plan.operation_id,
            source,
            &stage.temporary,
            disk,
        )
        .await
    } else {
        create_slot(repository, &plan.operation_id, &stage.temporary, disk).await
    };
    assert_eq!(stage.phase, PublicationStagePhase::Materialized);
    let PublicationChange::Put { desired, .. } = plan.change else {
        unreachable!()
    };
    let mut target = stage.temporary.clone();
    target.parent = desired.parent;
    target.name = desired.name;
    let applied = rename_slot(
        repository,
        &plan.operation_id,
        &stage.temporary,
        &target,
        disk,
    )
    .await;
    assert_eq!(applied.phase, PublicationStagePhase::Applied);
    let receipt = applied.publication.receipt.unwrap();
    assert_eq!(receipt.occurrence_id, target.occurrence_id);
    repository.entry(receipt.occurrence_id).await.unwrap()
}

async fn remove_child(repository: &Repository, entry: &Entry, disk: &Path) {
    let plan = intent(
        repository,
        PublicationChange::Remove {
            expected: entry.stamp(),
        },
    )
    .await;
    let stage = repository.prepare(plan.clone()).await.unwrap();
    let stage = rename_slot(
        repository,
        &plan.operation_id,
        entry,
        &stage.temporary,
        disk,
    )
    .await;
    assert_eq!(stage.phase, PublicationStagePhase::Materialized);
    let applied = remove_slot(repository, &plan.operation_id, &stage.temporary, disk).await;
    assert_eq!(applied.phase, PublicationStagePhase::Applied);
    assert_eq!(
        applied.publication.receipt.unwrap().occurrence_id,
        entry.occurrence_id
    );
    assert!(!repository.entry(entry.occurrence_id).await.unwrap().present);
}

async fn planner(repository: &Repository) -> Planner {
    let state = repository.state().await.unwrap();
    let mut planner = Planner::new(CatalogCursor {
        epoch: state.epoch,
        through: state.change_head,
    });
    assert!(matches!(
        planner.tick(repository).await.unwrap(),
        Tick::Continue
    ));
    assert!(matches!(planner.phase, Phase::Observed));
    assert!(!planner.rows.is_empty()); // This is the actual observed() page.
    planner
}

#[tokio::test]
async fn observed_page_and_open_scan_survive_same_pass_reproject_retirement() {
    tokio::time::timeout(WAIT, async {
        let disk = tempfile::tempdir().unwrap();
        fs::write(disk.path().join("payload"), DATA).unwrap();
        let blob = FileStore::open(disk.path().join("cas"))
            .unwrap()
            .import_file(disk.path().join("payload"))
            .unwrap();
        let fixture = Fixture::new(vec![
            folder("root"),
            folder("A"),
            folder("B"),
            folder("c"),
            folder("D"),
            ItemMutation::Create {
                types: vec!["weft:file".into()],
                temp_id: "file".into(),
                kind: ItemContentKind::File,
                title: "file".into(),
                properties: Default::default(),
                file: Some(ItemFile {
                    hash: blob.hash,
                    size: blob.size,
                    media_type: "application/octet-stream".into(),
                }),
            },
            link("A", temp("root"), temp("A")),
            link("B", temp("root"), temp("B")),
            link("back", temp("B"), temp("A")),
            link("c", temp("A"), temp("c")),
            link("D", temp("A"), temp("D")),
            link("file", temp("c"), temp("file")),
        ])
        .await;
        let a = fixture.lookup(OccurrenceId::ROOT, "A".into()).await;
        let b = fixture.lookup(OccurrenceId::ROOT, "B".into()).await;
        let back = fixture.lookup(b.occurrence_id, "back".into()).await;
        assert_eq!(back.kind, EntryKind::Directory);
        let c = fixture.lookup(back.occurrence_id, "c".into()).await;
        let d = fixture.lookup(back.occurrence_id, "D".into()).await;
        let file = fixture.lookup(c.occurrence_id, "file".into()).await;
        for entry in [&back, &c, &d] {
            observe(&fixture, entry.occurrence_id).await;
        }
        let native = disk.path().join("native");
        fs::create_dir_all(native.join("B/back/c")).unwrap();
        fs::create_dir(native.join("A")).unwrap();
        fs::create_dir(native.join("B/back/D")).unwrap();
        fs::write(native.join("B/back/c/file"), DATA).unwrap();
        let held_directory = fs::File::open(native.join("B/back")).unwrap();
        let held_inode = held_directory.metadata().unwrap().ino();
        let mut held_file = fs::File::open(native.join("B/back/c/file")).unwrap();
        let repository = fixture.repository().await;
        let before = repository.cursor().await.unwrap();
        let mut page_cache = planner(&repository).await;
        for entry in [&back, &c, &d] {
            assert!(page_cache.rows.iter().any(|row| row == entry));
        }
        let mut edge_cache = planner(&repository).await;
        for _ in 0..MAX_PAGE {
            if edge_cache.directory.as_ref().is_some_and(|scan| {
                scan.directory.occurrence_id == back.occurrence_id && !scan.edges.is_empty()
            }) {
                break;
            }
            assert!(matches!(
                edge_cache.tick(&repository).await.unwrap(),
                Tick::Continue | Tick::Inspect(_)
            ));
        }
        let scan = edge_cache.directory.as_ref().unwrap();
        assert_eq!(scan.directory.occurrence_id, back.occurrence_id);
        assert!(
            scan.edges.contains(&fixture.edges["c"]) && scan.edges.contains(&fixture.edges["D"])
        );

        fixture
            .mutate(vec![ItemMutation::MoveEdge {
                edge_id: fixture.edges["B"].clone(),
                parent: ItemRef::Id(a.canonical_item_id.clone()),
                order: ItemOrderTarget::End,
            }])
            .await;
        let desired = repository
            .desired(a.occurrence_id, fixture.edges["B"].clone())
            .await
            .unwrap()
            .unwrap();
        let moved = apply_put(
            &repository,
            intent(&repository, put_change(Some(&b), desired, None)).await,
            &native,
        )
        .await;
        assert_eq!(
            (moved.occurrence_id, moved.file_id, moved.native_incarnation),
            (b.occurrence_id, b.file_id, b.native_incarnation)
        );
        let desired = repository
            .desired(back.parent, fixture.edges["back"].clone())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(desired.kind, EntryKind::CycleLink);
        let plan = intent(&repository, put_change(Some(&back), desired.clone(), None)).await;
        let stage = repository.prepare(plan.clone()).await.unwrap();
        assert!(matches!(
            repository
                .advance(before.clone(), plan.cursor.clone())
                .await,
            Err(Error::Catalog(CatalogError::Conflict))
        ));
        let created = create_slot(&repository, &plan.operation_id, &stage.temporary, &native).await;
        assert_eq!(created.phase, PublicationStagePhase::Materialized);
        let parked = rename_slot(
            &repository,
            &plan.operation_id,
            &back,
            stage.old_temporary.as_ref().unwrap(),
            &native,
        )
        .await;
        assert_eq!(parked.phase, PublicationStagePhase::Parked);
        let mut target = created.temporary.clone();
        target.parent = desired.parent;
        target.name = desired.name;
        let installed = rename_slot(
            &repository,
            &plan.operation_id,
            &created.temporary,
            &target,
            &native,
        )
        .await;
        assert_eq!(installed.phase, PublicationStagePhase::Installed);
        assert!(installed.publication.receipt.is_none());
        for entry in [&file, &c, &d] {
            remove_child(&repository, entry, &native).await;
        }
        let applied = remove_slot(
            &repository,
            &plan.operation_id,
            installed.old_temporary.as_ref().unwrap(),
            &native,
        )
        .await;
        assert_eq!(applied.phase, PublicationStagePhase::Applied);
        assert_eq!(
            applied.publication.receipt.unwrap().occurrence_id,
            target.occurrence_id
        );
        assert_eq!(
            fs::read_link(native.join("A/B/back")).unwrap(),
            PathBuf::from("..")
        );
        assert_eq!(held_directory.metadata().unwrap().ino(), held_inode);
        let mut bytes = Vec::new();
        held_file.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, DATA);
        for entry in [&back, &c, &d, &file] {
            let current = repository.entry(entry.occurrence_id).await.unwrap();
            assert!(!current.present);
            assert_eq!(
                (current.file_id, current.native_incarnation),
                (entry.file_id, entry.native_incarnation)
            );
        }
        // This is the real hidden-parent NotFound; no repository error stub.
        assert!(matches!(
            repository
                .desired(back.occurrence_id, fixture.edges["c"].clone())
                .await,
            Err(Error::Catalog(CatalogError::NotFound))
        ));
        let realized = repository
            .realized(None, None, OccurrenceId(0))
            .await
            .unwrap();
        assert!(
            realized
                .iter()
                .any(|entry| entry.occurrence_id == c.occurrence_id)
        );
        assert!(
            realized
                .iter()
                .any(|entry| entry.occurrence_id == d.occurrence_id)
        );
        for cached in [&mut page_cache, &mut edge_cache] {
            let target = cached.target.clone();
            for step in 0..MAX_PAGE {
                match cached.tick(&repository).await.unwrap() {
                    Tick::Continue | Tick::Inspect(_) => {}
                    Tick::Publish(_) => {
                        panic!("retired observed rows must not allocate a new path")
                    }
                    Tick::Complete => break,
                }
                assert!(step + 1 < MAX_PAGE);
            }
            assert!(matches!(cached.phase, Phase::Complete));
            assert_eq!(cached.target, target); // No whole-pass restart.
        }
        assert_eq!(
            repository
                .realized(None, None, OccurrenceId(0))
                .await
                .unwrap(),
            realized
        );
        assert_eq!(repository.cursor().await.unwrap(), before);
        assert!(repository.pending(String::new()).await.unwrap().is_empty());
        let current = repository.state().await.unwrap();
        assert!(current.change_head > page_cache.target.through); // Runtime must rediscover, not advance this stale pass.
        fixture.owner.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn retired_observed_cache_preserves_ordinary_tombstone_restore() {
    tokio::time::timeout(WAIT, async {
        let fixture = Fixture::new(vec![folder("root"), folder("ordinary"), link("ordinary", temp("root"), temp("ordinary"))]).await;
        let directory = fixture.lookup(OccurrenceId::ROOT, "ordinary".into()).await;
        observe(&fixture, directory.occurrence_id).await;
        let repository = fixture.repository().await;
        let before = repository.cursor().await.unwrap();
        let mut cached = planner(&repository).await;
        assert!(cached.rows.contains(&directory));
        let disk = tempfile::tempdir().unwrap();
        fs::create_dir(disk.path().join("ordinary")).unwrap();
        fixture.mutate(vec![ItemMutation::Unlink { edge_id: fixture.edges["ordinary"].clone() }]).await;
        remove_child(&repository, &directory, disk.path()).await;
        assert!(observed_directory(&repository, directory.occurrence_id).await.unwrap().is_none());
        fixture.mutate(vec![ItemMutation::RestoreEdge { edge_id: fixture.edges["ordinary"].clone() }]).await;
        let mut restored = None;
        for _ in 0..MAX_PAGE {
            match cached.tick(&repository).await.unwrap() {
                Tick::Publish(plan) => {
                    assert!(matches!(&plan.change, PublicationChange::Put { expected: Some(stamp), desired, .. } if stamp.occurrence_id == directory.occurrence_id && desired.name == "ordinary"));
                    restored = Some(apply_put(&repository, plan, disk.path()).await);
                    break;
                }
                Tick::Continue | Tick::Inspect(_) => {}
                Tick::Complete => panic!("ordinary tombstone restoration was skipped"),
            }
        }
        let restored = restored.unwrap();
        assert!(restored.present);
        assert_eq!((restored.occurrence_id, restored.file_id), (directory.occurrence_id, directory.file_id));
        assert!(disk.path().join("ordinary").is_dir());
        assert_eq!(repository.cursor().await.unwrap(), before);
        fixture.owner.close().await.unwrap();
    }).await.unwrap();
}

async fn set_number(fixture: &Fixture, occurrence: OccurrenceId, column: &'static str, value: u64) {
    let mount = fixture.config.mount_id.clone();
    fixture
        .owner
        .storage(move |store| {
            async move {
                let statement = Query::update()
                    .table(Alias::new("weft_mount_entry"))
                    .value(Alias::new(column), value as i64)
                    .and_where(Expr::col(Alias::new("mount_id")).eq(mount))
                    .and_where(Expr::col(Alias::new("occurrence_id")).eq(occurrence.0 as i64))
                    .to_owned();
                Ok(store.connection().execute(&statement).await)
            }
            .boxed()
        })
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn observed_cache_keeps_missing_ancestor_database_and_cycle_errors_fatal() {
    tokio::time::timeout(WAIT, async {
        let fixture = Fixture::new(vec![
            folder("root"),
            folder("parent"),
            folder("child"),
            link("parent", temp("root"), temp("parent")),
            link("child", temp("parent"), temp("child")),
        ])
        .await;
        let parent = fixture.lookup(OccurrenceId::ROOT, "parent".into()).await;
        let child = fixture.lookup(parent.occurrence_id, "child".into()).await;
        observe(&fixture, child.occurrence_id).await;
        let repository = fixture.repository().await;
        let before = repository.cursor().await.unwrap();
        let mut cached = planner(&repository).await;
        assert!(cached.rows.contains(&child));
        set_number(&fixture, child.occurrence_id, "occurrence_id", 999).await;
        assert!(matches!(
            observed_directory(&repository, child.occurrence_id).await,
            Err(Error::Catalog(CatalogError::NotFound))
        ));
        set_number(
            &fixture,
            OccurrenceId(999),
            "occurrence_id",
            child.occurrence_id.0,
        )
        .await;
        set_number(&fixture, parent.occurrence_id, "parent", 999).await;
        assert!(matches!(
            observed_directory(&repository, child.occurrence_id).await,
            Err(Error::Catalog(CatalogError::NotFound))
        ));
        set_number(
            &fixture,
            parent.occurrence_id,
            "parent",
            child.occurrence_id.0,
        )
        .await;
        assert!(matches!(
            observed_directory(&repository, child.occurrence_id).await,
            Err(Error::Catalog(CatalogError::Schema))
        ));
        set_number(
            &fixture,
            parent.occurrence_id,
            "parent",
            OccurrenceId::ROOT.0,
        )
        .await;
        fixture
            .owner
            .storage(move |store| {
                async move {
                    Ok(store
                        .connection()
                        .execute(Table::rename().table(
                            Alias::new("weft_mount_entry"),
                            Alias::new("held_mount_entry"),
                        ))
                        .await)
                }
                .boxed()
            })
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            cached.tick(&repository).await,
            Err(Error::Catalog(CatalogError::Database(_)))
        ));
        fixture
            .owner
            .storage(move |store| {
                async move {
                    Ok(store
                        .connection()
                        .execute(Table::rename().table(
                            Alias::new("held_mount_entry"),
                            Alias::new("weft_mount_entry"),
                        ))
                        .await)
                }
                .boxed()
            })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            observed_directory(&repository, child.occurrence_id)
                .await
                .unwrap(),
            Some(child)
        );
        assert_eq!(repository.cursor().await.unwrap(), before);
        assert!(repository.pending(String::new()).await.unwrap().is_empty());
        fixture.owner.close().await.unwrap();
    })
    .await
    .unwrap();
}
