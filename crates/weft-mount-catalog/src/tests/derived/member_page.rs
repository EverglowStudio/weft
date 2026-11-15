use super::*;
use sea_orm::Value;
use std::sync::Mutex;

// One response from the product for the same retained binding. Swapping the
// response lets a test reorder members or change just one part of a target.
struct ProductPage(Vec<DerivedEntry>);

impl DerivedNamespace for ProductPage {
    fn prepare<'a>(
        &'a self,
        plan: &'a DerivedPlan,
        _: &'a RetainedItemInput,
    ) -> DerivedFuture<'a, DerivedPlan> {
        Box::pin(async move { Ok(plan.clone()) })
    }

    fn page<'a>(
        &'a self,
        _: &'a DerivedBinding,
        _: &'a DerivedDirectory,
        after: &'a str,
        limit: u32,
    ) -> DerivedFuture<'a, DerivedPage> {
        Box::pin(async move {
            assert!(after.is_empty() && self.0.len() <= limit as usize);
            Ok(DerivedPage {
                entries: self.0.clone(),
                through: "end".into(),
                has_more: false,
            })
        })
    }

    fn lookup<'a>(
        &'a self,
        _: &'a DerivedBinding,
        _: &'a DerivedDirectory,
        name: &'a str,
    ) -> DerivedFuture<'a, Option<DerivedEntry>> {
        Box::pin(async move { Ok(self.0.iter().find(|entry| entry.name == name).cloned()) })
    }
}

fn reader(f: &Lazy, entries: &[DerivedEntry]) -> CatalogStore {
    f.catalog
        .clone()
        .with_derived_namespace(Some(Arc::new(ProductPage(entries.to_vec()))))
}

async fn installed() -> (Lazy, OccurrenceId) {
    let f = Lazy::open().await;
    let (_, root) = f.prepare(&f.request(&id(), false)).await;
    let parent = root.root.occurrence_id;
    f.install(root).await;
    (f, parent)
}

fn directory(identity: u8, name: &str, key: &[u8]) -> DerivedEntry {
    DerivedEntry {
        identity: vec![identity],
        name: name.into(),
        target: DerivedTarget::Directory(DerivedDirectory { key: key.to_vec() }),
    }
}

fn file(identity: u8, name: &str, canonical: &str, file: &ItemFile) -> DerivedEntry {
    DerivedEntry {
        identity: vec![identity],
        name: name.into(),
        target: DerivedTarget::File {
            canonical_item_id: canonical.into(),
            file: file.clone(),
        },
    }
}

async fn assert_hot_page(f: &Lazy, parent: OccurrenceId, product: &[DerivedEntry], want: &[Entry]) {
    let mut catalog = reader(f, product);
    // Admission also reads both tables, but for the directory, not its children.
    // Count only SELECTs that bind this page's member keys (including scalar reads).
    let keys: [(&str, Vec<Value>); 2] = [
        (
            "FROM \"weft_mount_derived_node\"",
            product
                .iter()
                .map(|e| blake3::hash(&e.identity).to_hex().to_string().into())
                .collect(),
        ),
        (
            "FROM \"weft_mount_entry\"",
            want.iter()
                .map(|e| i64::try_from(e.occurrence_id.0).unwrap().into())
                .collect(),
        ),
    ];
    let names: Vec<Value> = product.iter().map(|e| e.name.clone().into()).collect();
    let reads = Arc::new(Mutex::new([Vec::new(), Vec::new()]));
    let observed = reads.clone();
    catalog.connection.set_metric_callback(move |info| {
        let sql = &info.statement.sql;
        if !sql.starts_with("SELECT ") && !sql.starts_with("WITH ") {
            return;
        }
        let Some(values) = &info.statement.values else {
            return;
        };
        for (index, (from, keys)) in keys.iter().enumerate() {
            if sql.contains(*from) {
                let bound = keys.iter().filter(|key| values.0.contains(key)).count();
                if bound > 0 || names.iter().any(|name| values.0.contains(name)) {
                    observed.lock().unwrap()[index].push(bound);
                }
            }
        }
    });

    let hot = catalog
        .page(&f.config.mount_id, parent, "", MAX_PAGE)
        .await
        .unwrap();
    assert_eq!(hot.entries, want);
    assert_eq!(
        *reads.lock().unwrap(),
        [vec![want.len()], vec![want.len()]],
        "one identity load and one occurrence load, each binding every member"
    );
}

#[tokio::test]
async fn derived_member_page_mixes_hits_and_misses_then_batches_hot_entries_in_product_order() {
    let (f, parent) = installed().await;
    let mount = &f.config.mount_id;
    let mut product = [
        file(7, "zulu.bin", &f.items["old"], &f.old),
        directory(1, "alpha", b"second-dir"),
        file(9, "echo.bin", &f.items["new"], &f.new),
        directory(4, "bravo", b"first-dir"),
        file(2, "delta.bin", &f.items["old"], &f.old),
    ];
    let catalog = reader(&f, &product);
    let cached_dir = catalog.lookup(mount, parent, "bravo").await.unwrap();
    let cached_file = catalog.lookup(mount, parent, "zulu.bin").await.unwrap();
    for name in ["alpha", "echo.bin", "delta.bin"] {
        assert!(
            catalog
                .applied_lookup(mount, parent, name)
                .await
                .unwrap()
                .is_none()
        );
    }

    let mixed = catalog.page(mount, parent, "", MAX_PAGE).await.unwrap();
    let mut want = Vec::new();
    for member in &product {
        let entry = catalog
            .applied_lookup(mount, parent, &member.name)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(entry.parent, parent);
        match &member.target {
            DerivedTarget::Directory(key) => {
                let DirectorySource::Derived { directory, .. } = catalog
                    .directory_source(mount, entry.occurrence_id)
                    .await
                    .unwrap()
                else {
                    panic!("expected a derived directory: {}", member.name);
                };
                assert_eq!(&directory, key);
            }
            DerivedTarget::File {
                canonical_item_id,
                file,
            } => {
                assert_eq!(entry.kind, EntryKind::File);
                assert_eq!(&entry.canonical_item_id, canonical_item_id);
                assert_eq!(entry.file.as_ref(), Some(file));
            }
        }
        want.push(entry);
    }
    assert_eq!(want[0], cached_file);
    assert_eq!(want[3], cached_dir);
    assert_ne!(want[0].occurrence_id, want[4].occurrence_id);
    assert_eq!(want[0].native_incarnation, want[4].native_incarnation);
    assert_eq!(mixed.entries, want);

    product.reverse();
    want.reverse();
    assert_hot_page(&f, parent, &product, &want).await;
    f.close().await;
}

#[tokio::test]
async fn derived_member_page_rejects_changed_targets_and_names_without_partial_writes() {
    let (f, parent) = installed().await;
    let mount = &f.config.mount_id;
    let old = &f.items["old"];
    let kept_file = |canonical: &str, content: &ItemFile| file(1, "kept.bin", canonical, content);
    let kept_dir = |name: &str, key: &[u8]| directory(2, name, key);
    let original = reader(
        &f,
        &[kept_file(old, &f.old), kept_dir("group", b"original")],
    );
    let before = original.page(mount, parent, "", MAX_PAGE).await.unwrap();
    let pending = directory(3, "pending", b"new");

    for (change, changed) in [
        ("file canonical item", kept_file(&f.items["new"], &f.old)),
        (
            "file hash",
            kept_file(
                old,
                &ItemFile {
                    hash: f.new.hash.clone(),
                    ..f.old.clone()
                },
            ),
        ),
        (
            "file size",
            kept_file(
                old,
                &ItemFile {
                    size: f.new.size,
                    ..f.old.clone()
                },
            ),
        ),
        (
            "file media type",
            kept_file(
                old,
                &ItemFile {
                    media_type: "text/plain".into(),
                    ..f.old.clone()
                },
            ),
        ),
        ("directory key", kept_dir("group", b"changed")),
        ("display name", kept_dir("renamed", b"original")),
        ("directory identity", directory(4, "group", b"original")),
    ] {
        let catalog = reader(&f, &[pending.clone(), changed]);
        let result = catalog.page(mount, parent, "", MAX_PAGE).await;
        assert!(
            matches!(&result, Err(CatalogError::Conflict)),
            "{change}: {result:?}"
        );
        assert_eq!(
            catalog
                .applied_lookup(mount, parent, &pending.name)
                .await
                .unwrap(),
            None,
            "{change} left the preceding member visible"
        );
    }
    assert_eq!(
        original
            .page(mount, parent, "", MAX_PAGE)
            .await
            .unwrap()
            .entries,
        before.entries
    );
    f.close().await;
}
