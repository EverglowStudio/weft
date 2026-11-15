use super::*;
use crate::{entities::entry, graph};
use sea_orm::IntoActiveModel;
use std::sync::Mutex;

// Count real SQLite statements, including the lifecycle fence in each begin.
// BEGIN/COMMIT themselves are driver operations, outside SeaORM's callback.
fn traced(catalog: &CatalogStore) -> (CatalogStore, Arc<Mutex<(usize, usize)>>) {
    let mut catalog = catalog.clone();
    let counts = Arc::new(Mutex::new((0, 0)));
    let observed = counts.clone();
    catalog.connection.set_metric_callback(move |info| {
        let mut counts = observed.lock().unwrap();
        let mut words = info.statement.sql.split_ascii_whitespace();
        match words.next() {
            Some("SELECT" | "WITH") => counts.0 += 1,
            Some("UPDATE") if words.next() == Some("\"weft_metadata\"") => counts.1 += 1,
            _ => {}
        }
    });
    (catalog, counts)
}

#[tokio::test]
async fn published_warm_lookup_reuses_admission_row_with_three_fences() {
    for groups in [false, true] {
        let f = Lazy::open().await;
        let mount = &f.config.mount_id;
        let (_, root) = f.prepare(&f.request(&id(), groups)).await;
        f.install(root.clone()).await;
        let public = f
            .catalog
            .applied_lookup(mount, root.parent, &root.name)
            .await
            .unwrap()
            .unwrap();
        assert_ne!(public.occurrence_id, root.root.occurrence_id);
        let activation = f
            .catalog
            .directory_generation(mount, public.occurrence_id)
            .await
            .unwrap();
        assert_eq!(activation, public.occurrence_id.0.to_string());
        // Materialize before tracing: lookup must return these exact entries
        // without calling the product adapter or including page SQL in its count.
        let mut expected = f
            .catalog
            .page_with_generation(mount, public.occurrence_id, "", 2, Some(&activation))
            .await
            .unwrap()
            .entries;
        assert_eq!(expected.len(), 2);
        expected.reverse();
        for member in &expected {
            assert_eq!(member.parent, public.occurrence_id);
            let backing = f.catalog.get(mount, member.occurrence_id).await.unwrap();
            assert_eq!(backing.parent, root.root.occurrence_id);
        }
        assert_eq!(f.lookups.load(Ordering::SeqCst), 0);

        let (catalog, counts) = traced(&f.catalog);
        let mut actual = Vec::new();
        for member in &expected {
            actual.push(
                catalog
                    .lookup_with_generation(
                        mount,
                        public.occurrence_id,
                        &member.name,
                        Some(&activation),
                    )
                    .await
                    .unwrap(),
            );
            // directory_view 5 + admission 6 + retained/named 2. The admission
            // previously selected and hydrated its backing row a second time.
            assert_eq!(std::mem::take(&mut *counts.lock().unwrap()), (13, 3));
        }
        assert_eq!(actual, expected, "complete entries in requested order");
        assert_eq!(f.lookups.load(Ordering::SeqCst), 0);
        drop(catalog);
        f.close().await;
    }
}

#[tokio::test]
async fn ancestors_keep_live_kind_and_cycle_validation_order() {
    let f = Lazy::open().await;
    let mount = &f.config.mount_id;
    let directory = f
        .catalog
        .lookup(mount, OccurrenceId::ROOT, "P1")
        .await
        .unwrap();
    let tx = f.catalog.begin().await.unwrap();
    for (live, kind, expected) in [
        (None, "file", CatalogError::NotFound),
        (Some("P1"), "file", CatalogError::NotDirectory),
        (Some("P1"), "directory", CatalogError::Schema),
    ] {
        entry::Entity::update_many()
            .col_expr(entry::Column::LiveName, Expr::val(live))
            .col_expr(entry::Column::Kind, Expr::val(kind))
            .col_expr(
                entry::Column::Parent,
                Expr::val(directory.occurrence_id.0 as i64),
            )
            .filter(entry::Column::MountId.eq(mount))
            .filter(entry::Column::OccurrenceId.eq(directory.occurrence_id.0 as i64))
            .exec(&tx)
            .await
            .unwrap();
        let error = graph::ancestors(&tx, mount, directory.occurrence_id)
            .await
            .unwrap_err();
        assert_eq!(
            std::mem::discriminant(&error),
            std::mem::discriminant(&expected),
            "{error:?}, expected {expected:?}"
        );
    }
    tx.rollback().await.unwrap();
    f.close().await;
}

#[tokio::test]
async fn ancestors_stop_at_max_depth_without_selecting_an_extra_row() {
    let f = Lazy::open().await;
    let mount = &f.config.mount_id;
    let (catalog, counts) = traced(&f.catalog);
    let tx = catalog.begin().await.unwrap();
    let root = entry::Entity::find_by_id((mount.clone(), OccurrenceId::ROOT.0 as i64))
        .one(&tx)
        .await
        .unwrap()
        .unwrap();
    let mut parent = root.occurrence_id;
    let mut ancestors = Vec::new();
    for depth in 1..=MAX_DEPTH {
        let mut row = root.clone();
        row.occurrence_id = 1000 + depth as i64;
        row.file_id = row.occurrence_id;
        row.native_incarnation = row.occurrence_id;
        row.parent = parent;
        row.name = format!("depth-{depth}");
        row.live_name = Some(row.name.clone());
        parent = row.occurrence_id;
        ancestors.push(row.into_active_model());
    }
    entry::Entity::insert_many(ancestors)
        .exec(&tx)
        .await
        .unwrap();
    // The root may be the 256th row, but a walk needing 257 rows must stop
    // without even selecting that last root. This is also the baseline contract.
    for depth in [MAX_DEPTH - 1, MAX_DEPTH] {
        *counts.lock().unwrap() = (0, 0);
        let result = graph::ancestors(&tx, mount, OccurrenceId(1000 + depth as u64)).await;
        assert_eq!(std::mem::take(&mut *counts.lock().unwrap()), (MAX_DEPTH, 0));
        if depth == MAX_DEPTH - 1 {
            let chain = result.unwrap();
            assert_eq!(chain.len(), MAX_DEPTH);
            let expected: Vec<_> = (1..MAX_DEPTH)
                .rev()
                .map(|depth| 1000 + depth as i64)
                .chain(std::iter::once(root.occurrence_id))
                .collect();
            assert_eq!(
                chain
                    .iter()
                    .map(|row| row.occurrence_id)
                    .collect::<Vec<_>>(),
                expected
            );
        } else {
            assert!(matches!(result, Err(CatalogError::Capacity)));
        }
    }
    tx.rollback().await.unwrap();
    drop(catalog);
    f.close().await;
}
