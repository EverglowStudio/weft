use super::*;
use crate::entities::{derived, generation_publication, vfs_entry, xattr};
use sea_orm::{DbBackend, Set, Statement};
use std::sync::Mutex;

fn page_request(entry: &Entry, leased: bool) -> NativePageRequest<'_> {
    NativePageRequest {
        directory: entry.occurrence_id,
        native_incarnation: entry.native_incarnation,
        after: "",
        limit: 1,
        has_lease: leased,
    }
}

async fn indexed_page(store: &Store, statement: Statement, lease: bool) {
    let sql = statement.sql;
    assert_eq!(sql.contains("EXISTS"), !lease, "{sql}");
    let plan = Statement::from_sql_and_values(
        DbBackend::Sqlite,
        format!("EXPLAIN QUERY PLAN {sql}"),
        statement.values.unwrap().0,
    );
    let steps: Vec<String> = store
        .connection()
        .query_all_raw(plan)
        .await
        .unwrap()
        .iter()
        .map(|row| row.try_get("", "detail").unwrap())
        .collect();
    assert!(
        steps
            .iter()
            .all(|step| !step.contains("SCAN ") && !step.contains("TEMP B-TREE")),
        "{steps:?}"
    );
    assert!(
        steps
            .iter()
            .any(|step| step.contains("weft_mount_vfs_readdir")),
        "{steps:?}"
    );
}

#[tokio::test]
async fn sealed_anchors_and_members_read_one_indexed_statement() {
    let f = Materialized::open().await;
    let mount = &f.config.mount_id;
    let (generation, root) = f.prepare(&f.request(&id(), true)).await;
    f.install(root.clone()).await;
    let anchor = f
        .catalog
        .applied_lookup(mount, root.parent, &root.name)
        .await
        .unwrap()
        .unwrap();
    let folder = f
        .catalog
        .lookup(mount, anchor.occurrence_id, "group-000")
        .await
        .unwrap();
    let activation = anchor.occurrence_id.0.to_string();

    let mut reader = f.catalog.clone();
    let log = Arc::new(Mutex::new(Vec::new()));
    let sink = log.clone();
    reader
        .connection
        .set_metric_callback(move |info| sink.lock().unwrap().push(info.statement.clone()));
    let single_select = || {
        let mut statements = std::mem::take(&mut *log.lock().unwrap());
        assert_eq!(statements.len(), 1, "{statements:?}");
        let statement = statements.pop().unwrap();
        assert!(statement.sql.starts_with("SELECT "), "{}", statement.sql);
        statement
    };
    for entry in [&anchor, &folder] {
        let parent = entry.occurrence_id;
        let native = entry.native_incarnation;
        let expected = f
            .catalog
            .attributes_native(mount, parent, native)
            .await
            .unwrap();
        let child = f
            .catalog
            .page(mount, parent, "", 1)
            .await
            .unwrap()
            .entries
            .remove(0);
        let child_native = f
            .catalog
            .attributes_native(mount, child.occurrence_id, child.native_incarnation)
            .await
            .unwrap();
        assert_eq!(
            reader.get(mount, parent).await.unwrap().file_id,
            entry.file_id
        );
        single_select();
        assert_eq!(reader.attributes(mount, parent).await.unwrap(), expected);
        single_select();
        assert_eq!(
            reader
                .attributes_native(mount, parent, native)
                .await
                .unwrap(),
            expected
        );
        single_select();
        assert!(matches!(
            reader.attributes_native(mount, parent, native + 1).await,
            Err(CatalogError::NotFound)
        ));
        single_select();
        assert_eq!(
            reader.lookup(mount, parent, &child.name).await.unwrap(),
            child
        );
        single_select();
        assert_eq!(
            reader
                .lookup_native(mount, parent, native, &child.name, |_| Ok(false))
                .await
                .unwrap(),
            child_native
        );
        single_select();
        for (bad, invalid) in [
            ("absent", false),
            ("a\0b", true),
            (".weft-publish-secret", false),
        ] {
            let error = reader.lookup(mount, parent, bad).await.unwrap_err();
            assert!(if invalid {
                matches!(error, CatalogError::Invalid)
            } else {
                matches!(error, CatalogError::NotFound)
            });
            single_select();
            let error = reader
                .lookup_native(mount, parent, native, bad, |_| Ok(false))
                .await
                .unwrap_err();
            assert!(if invalid {
                matches!(error, CatalogError::Invalid)
            } else {
                matches!(error, CatalogError::NotFound)
            });
            single_select();
        }
        assert!(matches!(
            reader
                .get_xattr_native_admitted(mount, parent, native, "a\0b", |_| Ok(()))
                .await,
            Err(CatalogError::Invalid)
        ));
        single_select();
        assert!(matches!(
            reader
                .get_xattr_native_admitted(mount, parent, native, "user.missing", |_| Ok(()))
                .await,
            Err(CatalogError::NoAttribute)
        ));
        single_select();
        assert!(
            reader
                .list_xattrs_native_admitted(mount, parent, native, |_| Ok(()))
                .await
                .unwrap()
                .is_empty()
        );
        single_select();
        xattr::Entity::insert(xattr::ActiveModel {
            mount_id: Set(mount.clone()),
            file_id: Set(entry.file_id.0 as i64),
            name: Set("user.test".into()),
            value: Set(vec![17, 21]),
        })
        .exec(f.store.connection())
        .await
        .unwrap();
        assert_eq!(
            reader
                .get_xattr_native_admitted(mount, parent, native, "user.test", |_| Ok(()))
                .await
                .unwrap(),
            [17, 21]
        );
        single_select();
        assert_eq!(
            reader
                .list_xattrs_native_admitted(mount, parent, native, |_| Ok(()))
                .await
                .unwrap(),
            ["user.test"]
        );
        log.lock().unwrap().clear();

        let (observed, active, input) = reader
            .begin_directory_native(mount, parent, native, |_| Ok(false))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (observed, active, input),
            (
                expected.entry.clone(),
                activation.clone(),
                generation.binding.generation_id.clone()
            )
        );
        single_select();
        for leased in [false, true] {
            let page = reader
                .page_with_generation(mount, parent, "", 1, leased.then_some(&activation))
                .await
                .unwrap();
            assert_eq!(page.entries, std::slice::from_ref(&child));
            indexed_page(&f.store, single_select(), leased).await;
            let page = reader
                .page_native(mount, page_request(entry, leased), |file| {
                    assert_eq!(file, entry.file_id);
                    Ok(if leased {
                        NativeDirectoryAccess::Lease(activation.clone())
                    } else {
                        NativeDirectoryAccess::Held(false)
                    })
                })
                .await
                .unwrap()
                .unwrap();
            assert_eq!(page.entries, std::slice::from_ref(&child_native));
            indexed_page(&f.store, single_select(), leased).await;
        }
    }

    let removed = vfs_entry::Entity::delete_many()
        .filter(vfs_entry::Column::MountId.eq(mount))
        .filter(vfs_entry::Column::ParentInode.eq(folder.occurrence_id.0 as i64))
        .exec(f.store.connection())
        .await
        .unwrap();
    assert!(removed.rows_affected > 0);
    let empty = reader
        .page(mount, folder.occurrence_id, "", 1)
        .await
        .unwrap();
    assert!(empty.entries.is_empty() && !empty.has_more && empty.through.is_empty());
    single_select();
    let empty = reader
        .page_native(mount, page_request(&folder, false), |_| {
            Ok(NativeDirectoryAccess::Held(false))
        })
        .await
        .unwrap()
        .unwrap();
    assert!(empty.entries.is_empty() && !empty.has_more && empty.through.is_empty());
    single_select();

    let changed = generation_publication::Entity::update_many()
        .col_expr(generation_publication::Column::Phase, Expr::val("issued"))
        .filter(generation_publication::Column::MountId.eq(mount))
        .exec(f.store.connection())
        .await
        .unwrap();
    assert_eq!(changed.rows_affected, 1);
    assert!(matches!(
        reader.page(mount, anchor.occurrence_id, "", 0).await,
        Err(CatalogError::StaleDirectory)
    ));
    single_select();
    let native = anchor.native_incarnation;
    let named = reader
        .lookup_native(mount, anchor.occurrence_id, native, &folder.name, |_| {
            Ok(true)
        })
        .await
        .unwrap();
    assert_eq!(named.entry, folder);
    single_select();
    assert!(
        reader
            .page_native(mount, page_request(&anchor, true), |_| Ok(
                NativeDirectoryAccess::Lease(activation.clone())
            ))
            .await
            .unwrap()
            .is_some()
    );
    single_select();
    assert!(matches!(
        reader
            .begin_directory_native(mount, anchor.occurrence_id, native, |_| Ok(false))
            .await,
        Err(CatalogError::StaleDirectory)
    ));
    single_select();
    assert!(
        reader
            .begin_directory_native(mount, anchor.occurrence_id, native, |_| Ok(true))
            .await
            .unwrap()
            .is_some()
    );
    single_select();
    // A sealed snapshot can outlive its unlinked public occurrence. The host
    // must resolve that retained identity on the original transactional path.
    use crate::entities::entry as occurrence;
    occurrence::Entity::update_many()
        .col_expr(occurrence::Column::LiveName, Expr::val(None::<String>))
        .filter(occurrence::Column::MountId.eq(mount))
        .filter(occurrence::Column::OccurrenceId.eq(anchor.occurrence_id.0 as i64))
        .exec(f.store.connection())
        .await
        .unwrap();
    assert!(
        reader
            .begin_directory_native(mount, anchor.occurrence_id, native, |_| panic!(
                "unlinked anchor must fall back"
            ))
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        reader
            .page_native(mount, page_request(&anchor, true), |_| panic!(
                "unlinked anchor must fall back"
            ))
            .await
            .unwrap()
            .is_none()
    );
    occurrence::Entity::update_many()
        .col_expr(occurrence::Column::LiveName, Expr::val(anchor.name.clone()))
        .filter(occurrence::Column::MountId.eq(mount))
        .filter(occurrence::Column::OccurrenceId.eq(anchor.occurrence_id.0 as i64))
        .exec(f.store.connection())
        .await
        .unwrap();
    // Unsealed roots retain the transaction-backed public identity path.
    derived::Entity::update_many()
        .col_expr(derived::Column::PublicSnapshot, Expr::val(None::<String>))
        .filter(derived::Column::MountId.eq(mount))
        .exec(f.store.connection())
        .await
        .unwrap();
    assert!(
        reader
            .page_native(mount, page_request(&anchor, false), |_| panic!(
                "unsealed anchor must fall back"
            ))
            .await
            .unwrap()
            .is_none()
    );
    drop(reader);
    f.close().await;
}

/// Warm catalog boundary measurements. The end-to-end Finder gate additionally
/// includes the host, FSKit, the product views and its own first-screen fixture.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "run separately in release mode for timing"]
async fn materialized_catalog_latency() {
    let f = Materialized::open().await;
    let mount = &f.config.mount_id;
    let extra: Vec<_> = (0..22)
        .map(|index| {
            create(
                &format!("timing-{index}"),
                ItemContentKind::File,
                Some(f.old.clone()),
            )
        })
        .collect();
    f.mutate(&extra).await;
    let (_, root) = f.prepare(&f.request(&id(), false)).await;
    f.install(root.clone()).await;
    let anchor = f
        .catalog
        .applied_lookup(mount, root.parent, &root.name)
        .await
        .unwrap()
        .unwrap();
    let mut children = f
        .catalog
        .page(mount, anchor.occurrence_id, "", 64)
        .await
        .unwrap()
        .entries;
    let count = children.len();
    let child = children.remove(0);
    let mut samples = [Vec::new(), Vec::new(), Vec::new()];
    for index in 0..320 {
        let start = std::time::Instant::now();
        let item = f.catalog.get(mount, child.occurrence_id).await.unwrap();
        let get = start.elapsed();
        let start = std::time::Instant::now();
        let found = f
            .catalog
            .lookup(mount, anchor.occurrence_id, &child.name)
            .await
            .unwrap();
        let lookup = start.elapsed();
        let start = std::time::Instant::now();
        let page = f
            .catalog
            .page(mount, anchor.occurrence_id, "", 64)
            .await
            .unwrap();
        let page_time = start.elapsed();
        assert_eq!(item.occurrence_id, found.occurrence_id);
        assert_eq!(page.entries.len(), count);
        if index >= 20 {
            for (times, elapsed) in samples.iter_mut().zip([get, lookup, page_time]) {
                times.push(elapsed.as_nanos());
            }
        }
    }
    let p95_ns = samples.map(|mut times| {
        times.sort_unstable();
        times[284]
    });
    eprintln!("300 warm samples, {count} children: get/lookup/page P95 (ns) {p95_ns:?}");
    f.close().await;
}
