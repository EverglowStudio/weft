use super::*;
use crate::entities::entry;
use sea_orm::{ColumnTrait, QueryFilter};

fn folders(f: &Fixture, boundary: &str) -> FrozenGeneration {
    let mut tree = input(f, boundary, 0);
    for name in ["album", "sibling"] {
        tree.nodes.push(FrozenNode {
            parent: 0,
            id: id(),
            name: name.into(),
            kind: FrozenNodeKind::Directory,
        });
    }
    for (parent, name) in [(1, "01"), (1, "02"), (1, "03"), (2, "only")] {
        tree.nodes.push(FrozenNode {
            parent,
            id: id(),
            name: name.into(),
            kind: FrozenNodeKind::File(f.old.clone()),
        });
    }
    tree
}

async fn activate(f: &Fixture, next: &GenerationRootRef, previous: Option<&Entry>) -> Entry {
    install(f, next.clone(), previous.map(Entry::stamp)).await;
    f.catalog
        .lookup(&f.config.mount_id, next.parent, &next.name)
        .await
        .unwrap()
}

fn named<'a>(page: &'a DirectoryPage, name: &str) -> &'a Entry {
    page.entries
        .iter()
        .find(|entry| entry.name == name)
        .unwrap()
}

fn native(entry: &Entry) -> (OccurrenceId, u64) {
    (entry.occurrence_id, entry.native_incarnation)
}

#[track_caller]
fn assert_stale<T: std::fmt::Debug>(result: CatalogResult<T>) {
    assert!(
        matches!(&result, Err(CatalogError::StaleDirectory)),
        "expected StaleDirectory, got {result:?}"
    );
}

async fn check_parent(
    catalog: &CatalogStore,
    mount: &str,
    child: &Entry,
    parent: &Entry,
    generation: Option<&str>,
    batch: &AttributeSnapshot,
) {
    let get = catalog.get(mount, child.occurrence_id).await.unwrap();
    let attrs = catalog
        .attributes(mount, child.occurrence_id)
        .await
        .unwrap();
    let exact = catalog
        .attributes_native(mount, child.occurrence_id, child.native_incarnation)
        .await
        .unwrap();
    for entry in [&get, &attrs.entry, &exact.entry, &batch.entry] {
        assert_eq!(
            (native(entry), entry.file_id, entry.parent),
            (native(child), child.file_id, parent.occurrence_id)
        );
    }
    for snapshot in [&attrs, &exact, batch] {
        assert_eq!(snapshot.parent_file_id, parent.file_id);
    }
    let dotdot = catalog
        .lookup_with_generation(mount, child.occurrence_id, "..", generation)
        .await
        .unwrap();
    let by_id = catalog.get(mount, get.parent).await.unwrap();
    for entry in [dotdot, by_id] {
        assert_eq!(
            (native(&entry), entry.file_id),
            (native(parent), parent.file_id)
        );
    }
}

#[tokio::test]
async fn reactivating_the_same_frozen_input_keeps_both_child_handles_and_the_old_cursor() {
    let f = Fixture::open(128).await;
    let mount = &f.config.mount_id;
    let catalog = &f.catalog;
    catalog.configure_attributes(mount, 501, 20).await.unwrap();
    let boundary = id();
    let a = catalog
        .prepare_generation(&folders(&f, &boundary))
        .await
        .unwrap();
    let b = catalog
        .prepare_generation(&input(&f, &boundary, 1))
        .await
        .unwrap();

    let a1 = activate(&f, &a, None).await;
    let active = ActiveEntries::new(2).unwrap();
    let looked_up = catalog
        .lookup(mount, a1.occurrence_id, "album")
        .await
        .unwrap();
    let old = active.retain(looked_up).unwrap();
    let listed = catalog.page(mount, a1.occurrence_id, "", 2).await.unwrap();
    assert_eq!(named(&listed, "album"), old.entry());
    let unheld = named(&listed, "sibling").occurrence_id;
    let old_id = old.entry().occurrence_id;
    let old_generation = catalog.directory_generation(mount, old_id).await.unwrap();
    assert_eq!(
        old_generation,
        catalog
            .directory_generation(mount, a1.occurrence_id)
            .await
            .unwrap()
    );
    let first = catalog
        .page_with_generation(mount, old_id, "", 1, Some(&old_generation))
        .await
        .unwrap();
    assert!(first.has_more);

    let backing = catalog
        .lookup(mount, a.root.occurrence_id, "album")
        .await
        .unwrap();
    assert_ne!(backing.occurrence_id, old_id);
    let backing_first = catalog
        .page(mount, backing.occurrence_id, "", 1)
        .await
        .unwrap();

    let middle = activate(&f, &b, Some(&a1)).await;
    assert!(matches!(
        catalog.lookup(mount, middle.occurrence_id, "album").await,
        Err(CatalogError::NotFound)
    ));
    let a2 = activate(&f, &a, Some(&middle)).await;
    assert_ne!(a1.file_id, a2.file_id);
    // Issue A2 by enumeration first; the following lookup must recover that same child.
    let listed = catalog.page(mount, a2.occurrence_id, "", 2).await.unwrap();
    let current = active.retain(named(&listed, "album").clone()).unwrap();
    assert_eq!(
        &catalog
            .lookup(mount, a2.occurrence_id, "album")
            .await
            .unwrap(),
        current.entry()
    );
    let current_id = current.entry().occurrence_id;
    assert_ne!(old_id, current_id);
    assert_ne!(native(old.entry()), native(current.entry()));
    assert_ne!(old.entry().file_id, current.entry().file_id);
    assert_eq!(active.stats().entries, 2);

    // A fresh catalog handle has only the durable evidence for these two still-held identities.
    let catalog = CatalogStore::open(&f.store).await.unwrap();
    let generation = catalog
        .directory_generation(mount, current_id)
        .await
        .unwrap();
    assert_ne!(generation, old_generation);
    assert_eq!(
        generation,
        catalog
            .directory_generation(mount, a2.occurrence_id)
            .await
            .unwrap()
    );
    for (id, expected) in [
        (old_id, Some(old_generation.as_str())),
        (current_id, Some(generation.as_str())),
        (backing.occurrence_id, None),
    ] {
        assert_eq!(
            catalog
                .held_directory_generation(mount, id)
                .await
                .unwrap()
                .as_deref(),
            expected
        );
    }
    assert_stale(catalog.directory_generation(mount, old_id).await);
    assert_stale(catalog.directory_generation(mount, unheld).await);
    assert_stale(catalog.lookup(mount, unheld, "only").await);

    let snapshots = catalog
        .attributes_native_page(mount, &[native(old.entry()), native(current.entry())])
        .await
        .unwrap();
    let [old_attrs, new_attrs] = snapshots.as_slice() else {
        panic!("expected both native children")
    };
    assert!(!old_attrs.entry.present);
    assert_eq!(old_attrs.attributes.link_count, 0);
    assert!(new_attrs.entry.present);
    assert_eq!(new_attrs.attributes.link_count, 1);
    check_parent(
        &catalog,
        mount,
        old.entry(),
        &a1,
        Some(&old_generation),
        old_attrs,
    )
    .await;
    check_parent(&catalog, mount, current.entry(), &a2, None, new_attrs).await;

    let fresh = catalog.page(mount, current_id, "", 1).await.unwrap();
    assert!(fresh.has_more);
    assert_eq!(fresh.entries[0].name, first.entries[0].name);
    assert_eq!(fresh.entries[0].parent, current_id);
    // The bytes still name the same frozen file, but reclaiming the old
    // native object must never reclaim the new occurrence or its link.
    let old_file = &first.entries[0];
    let new_file = &fresh.entries[0];
    assert_eq!(old_file.file_id, new_file.file_id);
    assert_ne!(old_file.native_incarnation, new_file.native_incarnation);
    let file_attrs = catalog
        .attributes_native_page(mount, &[native(old_file), native(new_file)])
        .await
        .unwrap();
    for (snapshot, links) in file_attrs.iter().zip([0, 1]) {
        assert_eq!(snapshot.attributes.link_count, links);
        assert_eq!(snapshot.entry.file, old_file.file);
    }
    assert_stale(catalog.page(mount, current_id, &first.through, 1).await);
    // Change only the activation on the backing directory. Conversely, even
    // when the token matches the cursor, changing its target must fail.
    assert_stale(
        catalog
            .page(mount, backing.occurrence_id, &backing_first.through, 1)
            .await,
    );
    for (target, token) in [
        (current_id, generation.as_str()),
        (current_id, old_generation.as_str()),
        (backing.occurrence_id, old_generation.as_str()),
        (old_id, generation.as_str()),
    ] {
        assert_stale(
            catalog
                .page_with_generation(mount, target, &first.through, 1, Some(token))
                .await,
        );
    }

    let second = catalog
        .page_with_generation(mount, old_id, &first.through, 1, Some(&old_generation))
        .await
        .unwrap();
    assert!(second.has_more);
    let last = catalog
        .page_with_generation(mount, old_id, &second.through, 1, Some(&old_generation))
        .await
        .unwrap();
    assert!(!last.has_more);
    let mut names = Vec::new();
    for page in [&first, &second, &last] {
        let [entry] = page.entries.as_slice() else {
            panic!("expected one frozen file per page")
        };
        assert_eq!(entry.parent, old_id);
        assert_eq!(entry.file.as_ref(), Some(&f.old));
        let looked_up = catalog
            .lookup_with_generation(mount, old_id, &entry.name, Some(&old_generation))
            .await
            .unwrap();
        assert_eq!(
            (native(&looked_up), looked_up.file_id),
            (native(entry), entry.file_id)
        );
        names.push(entry.name.as_str());
    }
    names.sort_unstable();
    assert_eq!(names, ["01", "02", "03"]);

    current.finish(Ok(())).unwrap();
    old.finish(Ok(())).unwrap();
    active.close().await.unwrap();
    drop(catalog);
    f.close().await;
}

#[tokio::test]
async fn publishing_a_frozen_root_does_not_allocate_rows_for_unvisited_members() {
    let f = Fixture::open(128).await;
    let mount = &f.config.mount_id;
    let boundary = id();
    let mut tree = input(&f, &boundary, 32);
    for node in tree.nodes.iter_mut().step_by(2) {
        node.kind = FrozenNodeKind::Directory;
    }
    let ids: Vec<_> = tree.nodes.iter().map(|node| node.id.clone()).collect();
    let a = f.catalog.prepare_generation(&tree).await.unwrap();
    let b = f
        .catalog
        .prepare_generation(&input(&f, &boundary, 0))
        .await
        .unwrap();
    let member_rows = || async {
        entry::Entity::find()
            .filter(entry::Column::MountId.eq(mount))
            .filter(entry::Column::CanonicalItemId.is_in(ids.iter().cloned()))
            .count(f.store.connection())
            .await
            .unwrap()
    };
    let frozen_rows = ids.len() as u64;
    assert_eq!(member_rows().await, frozen_rows);
    let a1 = activate(&f, &a, None).await;
    assert_eq!(member_rows().await, frozen_rows);
    f.catalog
        .lookup(mount, a1.occurrence_id, "unit-0000")
        .await
        .unwrap();
    let issued = member_rows().await;
    assert!(issued <= frozen_rows + 1);
    let middle = activate(&f, &b, Some(&a1)).await;
    let a2 = activate(&f, &a, Some(&middle)).await;
    assert_eq!(member_rows().await, issued);
    let first = f
        .catalog
        .page(mount, a2.occurrence_id, "", 1)
        .await
        .unwrap();
    assert!(first.has_more);
    let [only] = first.entries.as_slice() else {
        panic!("expected one issued member")
    };
    let after_page = member_rows().await;
    assert!(after_page <= issued + 1);
    assert_eq!(
        &f.catalog
            .lookup(mount, a2.occurrence_id, &only.name)
            .await
            .unwrap(),
        only
    );
    assert_eq!(member_rows().await, after_page);
    f.close().await;
}
