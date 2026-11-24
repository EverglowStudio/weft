use super::*;
use std::sync::Mutex;

fn key(entry: &Entry) -> (OccurrenceId, u64) {
    (entry.occurrence_id, entry.native_incarnation)
}

async fn installed_parent(f: &Materialized, root: &GenerationRootRef) -> (OccurrenceId, FileId) {
    let visible = f
        .catalog
        .applied_lookup(&root.mount_id, root.parent, &root.name)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(visible.kind, EntryKind::Directory);
    assert_ne!(visible.occurrence_id, root.root.occurrence_id);
    (visible.occurrence_id, visible.file_id)
}

fn parent_of(snapshot: &AttributeSnapshot) -> (OccurrenceId, FileId) {
    (snapshot.entry.parent, snapshot.parent_file_id)
}

#[derive(Debug, Default, PartialEq, Eq)]
struct SqlCounts {
    statements: usize,
    selects: usize,
    fences: usize,
}

// SeaORM reports executed statements on this connection and its transactions.
// BEGIN/COMMIT are driver operations. Attribute readers use deferred snapshots
// and must not execute a lifecycle fence (UPDATE weft_metadata).
fn traced(catalog: &CatalogStore) -> (CatalogStore, Arc<Mutex<SqlCounts>>) {
    let mut catalog = catalog.clone();
    let counts = Arc::new(Mutex::new(SqlCounts::default()));
    let observed = counts.clone();
    catalog.connection.set_metric_callback(move |info| {
        let mut counts = observed.lock().unwrap();
        counts.statements += 1;
        let mut words = info.statement.sql.split_ascii_whitespace();
        match words.next() {
            Some("SELECT" | "WITH") => counts.selects += 1,
            Some("UPDATE") if words.next() == Some("\"weft_metadata\"") => counts.fences += 1,
            _ => {}
        }
    });
    (catalog, counts)
}

async fn check_page(
    catalog: &CatalogStore,
    mount: &str,
    requested: &[(OccurrenceId, u64)],
) -> (Vec<AttributeSnapshot>, SqlCounts) {
    let (reader, counts) = traced(catalog);
    let page = reader
        .attributes_native_page(mount, requested)
        .await
        .unwrap();
    let page_sql = std::mem::take(&mut *counts.lock().unwrap());
    assert_eq!(page.len(), requested.len());
    assert_eq!(page_sql.fences, 0, "{page_sql:?}");
    for (snapshot, &(occurrence, native)) in page.iter().zip(requested) {
        let single = reader
            .attributes_native(mount, occurrence, native)
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_vec(snapshot).unwrap(),
            serde_json::to_vec(&single).unwrap(),
            "occurrence {occurrence:?}, native incarnation {native}"
        );
    }
    let singles = counts.lock().unwrap();
    assert_eq!(singles.fences, 0, "{singles:?}");
    eprintln!(
        "{} attributes: page {page_sql:?}; single reads {singles:?}",
        requested.len()
    );
    (page, page_sql)
}

#[tokio::test]
async fn native_attribute_page_batches_128_distinct_files_and_honors_limits() {
    let f = Materialized::open().await;
    let mount = &f.config.mount_id;
    let additions = (2..=MAX_PAGE)
        .map(|i| {
            let file = if i % 2 == 0 { &f.old } else { &f.new };
            create(
                &format!("page-{i:03}"),
                ItemContentKind::File,
                Some(file.clone()),
            )
        })
        .collect::<Vec<_>>();
    f.mutate(&additions).await;
    let (_, root) = f.prepare(&f.request(&id(), false)).await;
    f.install(root.clone()).await;
    let public = installed_parent(&f, &root).await;
    let files = f
        .catalog
        .page(mount, root.root.occurrence_id, "", MAX_PAGE)
        .await
        .unwrap();
    assert_eq!(files.entries.len(), 128);
    assert!(files.has_more);
    assert!(!files.through.is_empty());
    let tail = f
        .catalog
        .page(mount, root.root.occurrence_id, &files.through, MAX_PAGE)
        .await
        .unwrap();
    assert_eq!(tail.entries.len(), 1);
    assert!(!tail.has_more);
    assert_ne!(f.old.size, f.new.size);
    for file in [&f.old, &f.new] {
        assert!(
            files
                .entries
                .iter()
                .any(|entry| entry.file.as_ref() == Some(file))
        );
    }
    // Reverse enumeration order so returning rows in occurrence/SQL order fails.
    let requested: Vec<_> = files.entries.iter().rev().map(key).collect();
    let last = key(&tail.entries[0]);
    let (tail, _) = check_page(&f.catalog, mount, &[last]).await;
    let (_, small) = check_page(&f.catalog, mount, &requested[..8]).await;
    let (head, full) = check_page(&f.catalog, mount, &requested).await;
    assert!(head.iter().chain(&tail).all(|row| parent_of(row) == public));
    assert!((1..=7).contains(&full.selects), "{full:?}");
    assert_eq!(full, small, "SQL work must not grow per file");

    let mut all = requested;
    all.push(last);
    assert_eq!(
        all.iter()
            .map(|&(occurrence, _)| occurrence)
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        129
    );
    assert!(matches!(
        f.catalog.attributes_native_page(mount, &all).await,
        Err(CatalogError::Invalid)
    ));
    let closed = CatalogStore::new(&f.store);
    let mount = mount.clone();
    f.close().await;
    // A transaction cannot even begin on this closed pool.
    assert!(
        closed
            .attributes_native_page(&mount, &[])
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn native_attribute_page_keeps_alias_parents_and_retired_incarnations() {
    let f = Materialized::open().await;
    let mount = &f.config.mount_id;
    let request = f.request(&id(), true);
    let (old_generation, root) = f.prepare(&request).await;
    f.install(root.clone()).await;
    let old_parent = installed_parent(&f, &root).await;
    let dirs = f
        .catalog
        .page(mount, root.root.occurrence_id, "", 2)
        .await
        .unwrap()
        .entries;
    let item = &f.items["old"];
    let a = f
        .catalog
        .lookup(mount, dirs[0].occurrence_id, item)
        .await
        .unwrap();
    let b = f
        .catalog
        .lookup(mount, dirs[1].occurrence_id, item)
        .await
        .unwrap();
    assert_ne!(a.occurrence_id, b.occurrence_id);
    assert_eq!(
        (a.file_id, a.native_incarnation),
        (b.file_id, b.native_incarnation)
    );
    let (aliases, _) = check_page(
        &f.catalog,
        mount,
        &[key(&b), key(&dirs[0]), key(&a), key(&b)],
    )
    .await;
    assert_eq!(aliases[0].parent_file_id, dirs[1].file_id);
    assert_eq!(parent_of(&aliases[1]), old_parent);
    assert_eq!(aliases[2].parent_file_id, dirs[0].file_id);
    assert_eq!(aliases[0].attributes.link_count, 130);

    f.mutate(&[ItemMutation::SetFile {
        item: reference(item),
        file: f.new.clone(),
    }])
    .await;
    let (_, next) = f.prepare(&request).await;
    f.install(next.clone()).await;
    let new_parent = installed_parent(&f, &next).await;
    assert_ne!(old_parent, new_parent);
    let (retiring, _) = check_page(&f.catalog, mount, &[key(&dirs[0])]).await;
    assert_eq!(parent_of(&retiring[0]), old_parent);
    let dir = f
        .catalog
        .page(mount, next.root.occurrence_id, "", 1)
        .await
        .unwrap()
        .entries
        .remove(0);
    let current = f
        .catalog
        .lookup(mount, dir.occurrence_id, item)
        .await
        .unwrap();
    let ordinary = f
        .catalog
        .lookup(mount, OccurrenceId::ROOT, "save.tmp")
        .await
        .unwrap();
    assert_eq!(current.file_id, a.file_id);
    assert_ne!(current.native_incarnation, a.native_incarnation);
    let (held, _) = check_page(
        &f.catalog,
        mount,
        &[key(&current), key(&a), key(&dir), key(&dirs[0])],
    )
    .await;
    assert_eq!(parent_of(&held[2]), new_parent);
    assert_eq!(parent_of(&held[3]), old_parent);
    let (mixed, _) = check_page(
        &f.catalog,
        mount,
        &[
            key(&current),
            key(&b),
            key(&ordinary),
            key(&a),
            key(&dir),
            key(&current),
        ],
    )
    .await;
    assert_eq!(mixed[0].entry.file.as_ref(), Some(&f.new));
    assert_eq!(mixed[0].attributes.link_count, 130);
    assert!(mixed[1].entry.present);
    assert_eq!(mixed[1].entry.file.as_ref(), Some(&f.old));
    assert_eq!(mixed[1].attributes.link_count, 130);

    // A public inode can be shared across generations; cross-pairing a real
    // occurrence with the other generation's native ID is still NotFound.
    let stale = (a.occurrence_id, current.native_incarnation);
    let invalid = (current.occurrence_id, 1);
    let too_large = (current.occurrence_id, u64::MAX);
    for (bad, later) in [(stale, too_large), (invalid, stale), (too_large, invalid)] {
        let expected = f
            .catalog
            .attributes_native(mount, bad.0, bad.1)
            .await
            .unwrap_err();
        let error = f
            .catalog
            .attributes_native_page(mount, &[key(&current), bad, later])
            .await
            .unwrap_err();
        assert_eq!(
            std::mem::discriminant(&error),
            std::mem::discriminant(&expected),
            "{bad:?}: {error}"
        );
    }
    f.retire(&old_generation.binding.generation_id).await;
    assert!(matches!(
        f.catalog
            .attributes_native(mount, a.occurrence_id, a.native_incarnation)
            .await,
        Err(CatalogError::NotFound)
    ));
    f.close().await;
}
