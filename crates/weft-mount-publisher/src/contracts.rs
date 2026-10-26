//! SQLite/Owner planning contracts. These do not emulate a mounted filesystem;
//! native syscall contracts and production FSKit evidence are separate.
use crate::{
    planner::{Planner, Tick},
    repository::Repository,
    *,
};
use futures::FutureExt;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use tempfile::TempDir;
use weft_core::service::Owner;
use weft_mount_catalog::*;
use weft_storage::{Store, items::*};

fn id() -> String {
    uuid::Uuid::new_v4().to_string()
}
pub(crate) fn temp(value: &str) -> ItemRef {
    ItemRef::Temp(value.into())
}
fn reference(value: &str) -> ItemRef {
    ItemRef::Id(value.into())
}
pub(crate) fn folder(value: &str) -> ItemMutation {
    ItemMutation::Create {
        types: vec![weft_storage::items::DIRECTORY_TYPE.into()],
        temp_id: value.into(),
        kind: ItemContentKind::Metadata,
        title: value.into(),
        properties: BTreeMap::new(),
        file: None,
    }
}
pub(crate) fn link(value: &str, parent: ItemRef, child: ItemRef) -> ItemMutation {
    ItemMutation::Link {
        relation: weft_storage::items::DIRECTORY_RELATION.into(),
        types: vec![],
        temp_id: value.into(),
        parent,
        child,
        name: value.into(),
        properties: BTreeMap::new(),
        order: ItemOrderTarget::End,
    }
}

pub(crate) struct Fixture {
    _directory: TempDir,
    url: String,
    pub(crate) owner: Arc<Owner>,
    pub(crate) config: MountConfig,
    items: BTreeMap<String, String>,
    pub(crate) edges: BTreeMap<String, String>,
}

impl Fixture {
    pub(crate) async fn new(operations: Vec<ItemMutation>) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite:{}",
            directory.path().join("publisher.sqlite").display()
        );
        let store = Store::open(&url).await.unwrap();
        let space = ItemSpaceKey {
            app_id: "publisher-contract".into(),
            workspace_id: id(),
        };
        let result = store
            .item_mutate(&space, &id(), None, &operations)
            .await
            .unwrap();
        let config = MountConfig {
            mount_id: id(),
            space,
            root_item_id: result.created_items["root"].clone(),
            max_realized_entries: 4096,
        };
        let catalog = CatalogStore::initialize(&store).await.unwrap();
        catalog.create_mount(&config).await.unwrap();
        drop(catalog);
        store.close().await.unwrap();
        let owner = Owner::open_existing(&url).await.unwrap();
        Self {
            _directory: directory,
            url,
            owner,
            config,
            items: result.created_items,
            edges: result.created_edges,
        }
    }

    pub(crate) async fn repository(&self) -> Repository {
        Repository::open(self.owner.clone(), self.config.clone())
            .await
            .unwrap()
    }

    pub(crate) async fn lookup(&self, parent: OccurrenceId, name: String) -> Entry {
        let mount = self.config.mount_id.clone();
        self.owner
            .storage(move |store| {
                async move { Ok(CatalogStore::new(store).lookup(&mount, parent, &name).await) }
                    .boxed()
            })
            .await
            .unwrap()
            .unwrap()
    }

    async fn page(&self, parent: OccurrenceId) -> DirectoryPage {
        let mount = self.config.mount_id.clone();
        self.owner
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
            .unwrap()
    }

    /// A graph move has no prepared publication yet. Native lookup/page must
    /// leave its destination absent so the publisher can reuse the old source.
    pub(crate) async fn guarded_move_target(
        &self,
        parent: OccurrenceId,
        edge: String,
        name: String,
    ) {
        let mount = self.config.mount_id.clone();
        let lookup = self
            .owner
            .storage(move |store| {
                async move { Ok(CatalogStore::new(store).lookup(&mount, parent, &name).await) }
                    .boxed()
            })
            .await
            .unwrap();
        assert!(matches!(lookup, Err(CatalogError::NotFound)));
        let page = self.page(parent).await;
        assert!(
            page.entries
                .iter()
                .all(|entry| entry.entry_id.as_deref() != Some(edge.as_str()))
        );
        let repository = self.repository().await;
        assert!(repository.occurrence(parent, edge).await.unwrap().is_none());
    }

    pub(crate) async fn mutate(&self, mutations: Vec<ItemMutation>) -> ItemMutationResult {
        let key = self.config.space.clone();
        self.owner
            .storage_write(move |store| {
                async move { Ok(store.item_mutate(&key, &id(), None, &mutations).await) }.boxed()
            })
            .await
            .unwrap()
            .unwrap()
    }

    pub(crate) async fn reopen(&mut self) {
        self.owner.close().await.unwrap();
        self.owner = Owner::open_existing(&self.url).await.unwrap();
    }
}

pub(crate) async fn plans(repository: &Repository) -> Vec<PublicationIntent> {
    let state = repository.state().await.unwrap();
    let mut planner = Planner::new(CatalogCursor {
        epoch: state.epoch,
        through: state.change_head,
    });
    let mut result = Vec::new();
    // Fixture termination assertion, not a production total-directory limit.
    for _ in 0..20_000 {
        match planner.tick(repository).await.unwrap() {
            Tick::Publish(intent) => result.push(intent),
            Tick::Complete => return result,
            Tick::Continue | Tick::Inspect(_) => {}
        }
    }
    panic!("bounded fixture planning did not finish");
}

#[tokio::test]
async fn unmounted_backlog_survives_reopen_without_realizing_or_echoing_graph_changes() {
    let fixture = Fixture::new(vec![
        folder("root"),
        folder("folder"),
        folder("nested"),
        link("folder", temp("root"), temp("folder")),
        link("nested", temp("folder"), temp("nested")),
    ])
    .await;
    let repository = fixture.repository().await;
    let before = repository.state().await.unwrap();
    let publisher = Publisher::open(fixture.owner.clone(), fixture.config.clone())
        .await
        .unwrap();
    for _ in 0..2 {
        let progress = publisher.reconcile().unwrap().wait().await.unwrap();
        assert!(!progress.mounted);
        assert!(progress.more);
        assert_eq!(progress.cursor.through, 0);
        assert_eq!(progress.target.through, before.change_head);
        assert_eq!(progress.published, 0);
    }
    let intents = plans(&repository).await;
    assert_eq!(intents.len(), 1);
    let PublicationChange::Put {
        expected: None,
        desired,
        ..
    } = &intents[0].change
    else {
        panic!("new root child")
    };
    assert_eq!(desired.entry_id, fixture.edges["folder"]);
    assert_eq!(
        repository
            .realized(None, None, OccurrenceId(0))
            .await
            .unwrap()
            .len(),
        1
    );
    let stage = repository.prepare(intents[0].clone()).await.unwrap();
    assert_eq!(stage.phase, PublicationStagePhase::Reserved);
    assert!(!stage.temporary.present);
    assert!(
        repository
            .occurrence(OccurrenceId::ROOT, fixture.edges["folder"].clone())
            .await
            .unwrap()
            .is_none()
    );
    let after = repository.state().await.unwrap();
    assert_eq!(after.head, before.head);
    assert_eq!(after.change_head, before.change_head);
    assert_eq!(after.applied_version, before.applied_version);
    publisher.close().await.unwrap();
    fixture.owner.close().await.unwrap();
    let reopened = Owner::open_existing(&fixture.url).await.unwrap();
    let repository = Repository::open(reopened.clone(), fixture.config.clone())
        .await
        .unwrap();
    let pending = repository.pending(String::new()).await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].intent, intents[0]);
    assert_eq!(repository.prepare(intents[0].clone()).await.unwrap(), stage);
    let publisher = Publisher::open(reopened.clone(), fixture.config.clone())
        .await
        .unwrap();
    assert_eq!(
        publisher
            .reconcile()
            .unwrap()
            .wait()
            .await
            .unwrap()
            .cursor
            .through,
        0
    );
    publisher.close().await.unwrap();
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn observed_keyset_crosses_128_and_does_not_expand_lookup_only_directories() {
    let mut operations = vec![folder("root"), folder("leaf")];
    for i in 0..130 {
        let name = format!("directory-{i}");
        operations.push(folder(&name));
        operations.push(link(&name, temp("root"), temp(&name)));
    }
    let fixture = Fixture::new(operations).await;
    let mut observed = BTreeSet::new();
    for i in 0..130 {
        let entry = fixture
            .lookup(OccurrenceId::ROOT, format!("directory-{i}"))
            .await;
        if i != 129 {
            assert!(fixture.page(entry.occurrence_id).await.entries.is_empty());
            observed.insert(entry.occurrence_id);
        }
    }
    let mut links = Vec::new();
    for i in 0..130 {
        links.push(link(
            &format!("leaf-{i}"),
            reference(&fixture.items[&format!("directory-{i}")]),
            reference(&fixture.items["leaf"]),
        ));
    }
    fixture.mutate(links).await;
    let repository = fixture.repository().await;
    let first = repository.observed(OccurrenceId(0)).await.unwrap();
    assert_eq!(first.len(), MAX_PAGE as usize);
    let second = repository
        .observed(first.last().unwrap().occurrence_id)
        .await
        .unwrap();
    assert_eq!(second.len(), 2); // Root plus 129 actually enumerated directories.
    let intents = plans(&repository).await;
    let planned: BTreeSet<_> = intents
        .into_iter()
        .map(|intent| {
            let PublicationChange::Put {
                expected: None,
                desired,
                ..
            } = intent.change
            else {
                panic!("only unseen children")
            };
            desired.parent
        })
        .collect();
    assert_eq!(planned, observed);
    assert_eq!(
        repository
            .realized(None, None, OccurrenceId(0))
            .await
            .unwrap()
            .len(),
        128
    );
    assert!(repository.pending(String::new()).await.unwrap().is_empty());
    fixture.owner.close().await.unwrap();
}

#[tokio::test]
async fn graph_move_plans_parent_namespace_before_reprojecting_descendants() {
    use crate::native::{Component, Native};
    use std::{
        fs,
        os::unix::fs::{MetadataExt, symlink},
    };

    let fixture = Fixture::new(vec![
        folder("root"),
        folder("a"),
        folder("b"),
        folder("c"),
        link("a", temp("root"), temp("a")),
        link("b", temp("a"), temp("b")),
        link("back", temp("b"), temp("a")),
        link("c", temp("a"), temp("c")),
    ])
    .await;
    let a = fixture.lookup(OccurrenceId::ROOT, "a".into()).await;
    let b = fixture.lookup(a.occurrence_id, "b".into()).await;
    let back = fixture.lookup(b.occurrence_id, "back".into()).await;
    assert_eq!(back.kind, EntryKind::CycleLink);
    // Actual ordinary-disk rename checks are separate from the SQL identities.
    // Explicit catalog callbacks below do not emulate an FSKit mount.
    let disk = tempfile::tempdir().unwrap();
    fs::create_dir_all(disk.path().join("a/b")).unwrap();
    symlink("..", disk.path().join("a/b/back")).unwrap();
    let held = fs::File::open(disk.path().join("a/b")).unwrap();
    let disk_inode = held.metadata().unwrap().ino();
    let native = Native::open(
        disk.path(),
        FileId(fs::metadata(disk.path()).unwrap().ino()),
    )
    .unwrap();
    let root = native.directory(&[]).unwrap();
    let source_parent = native
        .directory(&[Component {
            name: "a".into(),
            file_id: FileId(fs::metadata(disk.path().join("a")).unwrap().ino()),
        }])
        .unwrap();
    fixture
        .mutate(vec![ItemMutation::MoveEdge {
            edge_id: fixture.edges["b"].clone(),
            parent: reference(&fixture.items["root"]),
            order: ItemOrderTarget::End,
        }])
        .await;
    let repository = fixture.repository().await;
    let cursor = repository.cursor().await.unwrap();
    assert!(repository.pending(String::new()).await.unwrap().is_empty());
    // Reproduce graph03's exact race: stat/readdir reach the new parent before
    // the first publisher reservation. Neither may allocate a competing B.
    fixture
        .guarded_move_target(OccurrenceId::ROOT, fixture.edges["b"].clone(), "b".into())
        .await;
    assert!(repository.pending(String::new()).await.unwrap().is_empty());
    assert_eq!(repository.entry(b.occurrence_id).await.unwrap(), b);
    assert_eq!(repository.entry(back.occurrence_id).await.unwrap(), back);
    let intents = plans(&repository).await;
    let moved = intents.iter().find(|intent| matches!(&intent.change, PublicationChange::Put { expected: Some(stamp), desired, .. } if stamp.occurrence_id == b.occurrence_id && desired.parent == OccurrenceId::ROOT)).unwrap();
    assert!(
        matches!(&moved.change, PublicationChange::Put { desired, .. } if desired.kind == EntryKind::Directory)
    );
    // This is the pre-move applied ancestry. Publisher must first execute the
    // parent move; its later pass recomputes the back edge's projection.
    assert_eq!(repository.entry(back.occurrence_id).await.unwrap(), back);
    assert_eq!(repository.entry(b.occurrence_id).await.unwrap(), b);
    assert_eq!(
        repository
            .occurrence(b.occurrence_id, fixture.edges["back"].clone())
            .await
            .unwrap()
            .unwrap(),
        back
    );
    // Advance only the SQL fixture through catalog callbacks to inspect the
    // next planner decision. Ordinary disk calls prove rename identity only;
    // they do not establish native callback correlation or mounted visibility.
    let stage = repository.prepare(moved.clone()).await.unwrap();
    assert_eq!(stage.temporary.occurrence_id, b.occurrence_id);
    assert_eq!(stage.temporary.file_id, b.file_id);
    assert_eq!(stage.temporary.native_incarnation, b.native_incarnation);
    assert!(stage.old_temporary.is_none());
    source_parent
        .rename("b", &source_parent, &stage.temporary.name, false)
        .unwrap();
    assert_eq!(
        source_parent
            .observe(&stage.temporary.name)
            .unwrap()
            .unwrap()
            .file_id,
        FileId(disk_inode)
    );
    let materialized = repository
        .callback(
            moved.operation_id.clone(),
            PublicationCallback::Rename {
                file_id: b.file_id,
                native_incarnation: b.native_incarnation,
                source_parent: b.parent,
                source_name: b.name.clone(),
                destination_parent: stage.temporary.parent,
                destination_name: stage.temporary.name.clone(),
                over_file_id: None,
                over_native_incarnation: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        materialized.staging.phase,
        PublicationStagePhase::Materialized
    );
    assert!(materialized.receipt.is_none());
    assert_eq!(repository.cursor().await.unwrap(), cursor);
    let PublicationChange::Put { desired, .. } = &moved.change else {
        unreachable!()
    };
    source_parent
        .rename(&stage.temporary.name, &root, &desired.name, false)
        .unwrap();
    assert!(
        source_parent
            .observe(&stage.temporary.name)
            .unwrap()
            .is_none()
    );
    assert!(source_parent.observe("b").unwrap().is_none());
    assert_eq!(
        root.observe("b").unwrap().unwrap().file_id,
        FileId(disk_inode)
    );
    assert_eq!(held.metadata().unwrap().ino(), disk_inode);
    assert_eq!(
        fs::read_link(disk.path().join("b/back")).unwrap(),
        std::path::Path::new("..")
    );
    let result = repository
        .callback(
            moved.operation_id.clone(),
            PublicationCallback::Rename {
                file_id: b.file_id,
                native_incarnation: b.native_incarnation,
                source_parent: stage.temporary.parent,
                source_name: stage.temporary.name,
                destination_parent: desired.parent,
                destination_name: desired.name.clone(),
                over_file_id: None,
                over_native_incarnation: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(result.staging.phase, PublicationStagePhase::Applied);
    assert_eq!(result.receipt.as_ref().unwrap().file_id, b.file_id);
    assert_eq!(
        result.receipt.as_ref().unwrap().native_incarnation,
        b.native_incarnation
    );
    assert_eq!(
        result.receipt.as_ref().unwrap().occurrence_id,
        b.occurrence_id
    );
    let installed = repository.entry(b.occurrence_id).await.unwrap();
    assert_eq!(installed.parent, OccurrenceId::ROOT);
    assert_eq!(installed.name, "b");
    assert_eq!(installed.file_id, b.file_id);
    assert_eq!(installed.native_incarnation, b.native_incarnation);
    let next = plans(&repository).await;
    assert!(next.iter().any(|intent| matches!(&intent.change,
        PublicationChange::Reproject { expected, desired, .. }
        if expected.occurrence_id == back.occurrence_id && desired.kind == EntryKind::Directory)));
    assert!(!next.iter().any(|intent| matches!(&intent.change,
        PublicationChange::Remove { expected }
        if expected.occurrence_id == b.occurrence_id || expected.occurrence_id == back.occurrence_id)));
    let reproject = next.into_iter().find(|intent| matches!(&intent.change,
        PublicationChange::Reproject { expected, .. } if expected.occurrence_id == back.occurrence_id)).unwrap();
    let stage = repository.prepare(reproject).await.unwrap();
    assert_eq!(stage.source.as_ref(), Some(&back));
    assert_eq!(stage.temporary.kind, EntryKind::Directory);
    assert_ne!(stage.temporary.file_id, back.file_id);
    assert_eq!(stage.old_temporary.as_ref().unwrap().file_id, back.file_id);
    assert!(stage.publication.receipt.is_none());
    assert!(matches!(
        repository
            .advance(cursor, stage.publication.intent.cursor)
            .await,
        Err(Error::Catalog(CatalogError::Conflict))
    ));
    // Planning does not prematurely convert the old symlink's identity.
    assert_eq!(repository.entry(back.occurrence_id).await.unwrap(), back);
    fixture.owner.close().await.unwrap();
}
