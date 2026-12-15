use super::*;
use crate::{
    derived::PRUNE_BATCH,
    entities::{vfs_link_override, vfs_reclaim, vfs_slab, vfs_subtree},
};
use sea_orm::{
    DbBackend, Set, Statement,
    sea_query::{Alias, Func, Query},
};
use std::{collections::BTreeSet, sync::Mutex};

// SQLite's counter is connection-local. The Store owns one writer and this
// fixture runs no background tasks, so deltas cover the complete transaction.
async fn changes(f: &Materialized) -> i64 {
    f.store
        .connection()
        .query_one(Query::select().expr(Func::cust(Alias::new("total_changes"))))
        .await
        .unwrap()
        .unwrap()
        .try_get_by_index(0)
        .unwrap()
}

async fn seed_overrides(tx: &sea_orm::DatabaseTransaction, mount: &str, sequence: i64, n: i64) {
    for start in (0..n).step_by(128) {
        let keys = start..std::cmp::min(start + 128, n);
        vfs_link_override::Entity::insert_many(keys.map(|key| vfs_link_override::ActiveModel {
            mount_id: Set(mount.to_owned()),
            gen_seq: Set(sequence),
            file_id: Set(100_000 + key),
            link_count: Set(2),
        }))
        .exec_without_returning(tx)
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn slot_wakes_only_after_the_shared_slab_and_final_overrides_commit() {
    let f = Materialized::open().await;
    let mount = &f.config.mount_id;
    let request = f.request(&id(), true);
    let (old, first) = f.prepare(&request).await;
    let sequence = first.root.occurrence_id.0 as i64;
    f.install(first).await;
    let next = f.catalog.begin_derived(mount, &request).await.unwrap();
    let dirty = BTreeSet::from([request.plan.root.key.clone()]);
    let root = f
        .catalog
        .complete_derived_with_reuse(
            mount,
            &next.binding,
            &next.binding.plan,
            Some((&old.binding, &dirty)),
        )
        .await
        .unwrap();
    f.install(root).await;
    let anchor = f
        .catalog
        .lookup(mount, request.parent, &request.name)
        .await
        .unwrap();
    let group = f
        .catalog
        .lookup(mount, anchor.occurrence_id, "group-129")
        .await
        .unwrap();
    let member = f
        .catalog
        .lookup(mount, group.occurrence_id, &f.items["old"])
        .await
        .unwrap();
    assert!(shared_occurrence_ordinal(member.occurrence_id).is_some());

    let tx = f.catalog.begin().await.unwrap();
    seed_overrides(&tx, mount, sequence, PRUNE_BATCH as i64).await;
    tx.commit().await.unwrap();
    f.catalog
        .release_derived(mount, &old.binding.generation_id)
        .await
        .unwrap();
    for _ in 2..MAX_DERIVED_GENERATIONS {
        let filler = f.catalog.begin_derived(mount, &request).await.unwrap();
        f.catalog
            .release_derived(mount, &filler.binding.generation_id)
            .await
            .unwrap();
    }
    let mut slots = f.catalog.derived_slot_available();
    for finished in [false, true] {
        assert!(f.catalog.prune_derived(mount).await.unwrap());
        assert_eq!(slots.has_changed().unwrap(), finished);
        assert_eq!(
            f.headers().await as u64,
            MAX_DERIVED_GENERATIONS - u64::from(finished)
        );
        assert_eq!(
            f.catalog
                .lookup(mount, group.occurrence_id, &f.items["old"])
                .await
                .unwrap(),
            member
        );
        let overrides = vfs_link_override::Entity::find()
            .count(f.store.connection())
            .await
            .unwrap();
        assert_eq!(overrides == 0, finished);
        let slab = vfs_slab::Entity::find_by_id((mount.clone(), sequence))
            .one(f.store.connection())
            .await
            .unwrap();
        assert_eq!(slab.is_some(), finished);
    }
    slots.mark_unchanged();
    assert!(
        !f.catalog
            .prune_released_generation(mount, &next.binding.generation_id)
            .await
            .unwrap()
    );
    assert!(!slots.has_changed().unwrap());
    f.close().await;
}

#[tokio::test]
async fn discarded_candidate_drains_auxiliary_rows_in_bounded_transactions() {
    let f = Materialized::open().await;
    let mount = f.config.mount_id.clone();
    let request = f.request(&id(), false);
    let (_, initial) = f.prepare(&request).await;
    let current = initial.root.occurrence_id.0 as i64;
    f.install(initial).await;
    let anchor = f
        .catalog
        .lookup(&mount, request.parent, &request.name)
        .await
        .unwrap();
    let member = f
        .catalog
        .lookup(&mount, anchor.occurrence_id, &f.items["old"])
        .await
        .unwrap();
    let before = crate::sql::mount(f.store.connection(), &mount)
        .await
        .unwrap();
    let (_, candidate) = f.prepare(&request).await;
    let sequence = candidate.root.occurrence_id.0 as i64;

    // Expand the tail left by prior trims independently of the physical tree.
    // Each leftover edge targets a slice of the still-installed generation.
    let n = PRUNE_BATCH as i64 * 3 + 17;
    let tx = f.catalog.begin().await.unwrap();
    seed_overrides(&tx, &mount, sequence, n).await;
    for start in (0..n).step_by(128) {
        let keys = (start..std::cmp::min(start + 128, n)).map(|i| i + 100_000);
        vfs_reclaim::Entity::insert_many(keys.clone().map(|key| vfs_reclaim::ActiveModel {
            mount_id: Set(mount.clone()),
            gen_seq: Set(sequence),
            parent_inode: Set(key),
        }))
        .exec_without_returning(&tx)
        .await
        .unwrap();
        vfs_subtree::Entity::insert_many(keys.map(|key| vfs_subtree::ActiveModel {
            mount_id: Set(mount.clone()),
            owner_gen: Set(sequence),
            owner_inode: Set(key),
            source_gen: Set(current),
            source_parent_inode: Set(key),
            committed: Set(false),
        }))
        .exec_without_returning(&tx)
        .await
        .unwrap();
    }
    tx.commit().await.unwrap();

    let start = changes(&f).await;
    assert!(
        f.catalog
            .discard_derived_candidate(&candidate)
            .await
            .unwrap()
    );
    let mut writes = vec![changes(&f).await - start];
    assert!(f.catalog.derived_retirement(&mount).await.unwrap().0);
    let f = f.reopen().await;
    let statements = Arc::new(Mutex::new(BTreeMap::new()));
    let captured = statements.clone();
    let mut traced = f.catalog.clone();
    traced.set_metric_callback(move |info| {
        let sql = &info.statement.sql;
        if (sql.starts_with("SELECT") || sql.starts_with("DELETE"))
            && sql.contains("weft_mount_vfs_")
        {
            captured
                .lock()
                .unwrap()
                .entry(sql.clone())
                .or_insert_with(|| info.statement.values.as_ref().unwrap().0.clone());
        }
    });
    for _ in 0..16 {
        let start = changes(&f).await;
        if !traced.prune_derived(&mount).await.unwrap() {
            break;
        }
        writes.push(changes(&f).await - start);
    }
    eprintln!("auxiliary rows per table={n}, SQLite writes per transaction={writes:?}");
    // Releasing a residual edge writes twice (delete edge, enqueue target).
    // The first and last transactions also update a fixed set of headers.
    assert!(
        writes.iter().all(|&n| n <= 2 * PRUNE_BATCH as i64 + 8),
        "{writes:?}"
    );
    assert_eq!(f.headers().await, 1);
    assert_eq!(
        f.catalog.derived_retirement(&mount).await.unwrap(),
        (false, vec![])
    );
    assert_eq!(
        f.catalog
            .lookup(&mount, request.parent, &request.name)
            .await
            .unwrap(),
        anchor
    );
    assert_eq!(
        f.catalog
            .lookup(&mount, anchor.occurrence_id, &f.items["old"])
            .await
            .unwrap(),
        member
    );
    let db = f.store.connection();
    assert_eq!(
        crate::sql::mount(db, &mount)
            .await
            .unwrap()
            .realized_entries,
        before.realized_entries
    );
    assert_eq!(
        vfs_link_override::Entity::find().count(db).await.unwrap(),
        0
    );
    assert_eq!(vfs_subtree::Entity::find().count(db).await.unwrap(), 0);
    assert_eq!(
        vfs_reclaim::Entity::find().count(db).await.unwrap(),
        n as u64
    );
    assert_eq!(
        vfs_reclaim::Entity::find()
            .filter(vfs_reclaim::Column::GenSeq.eq(current))
            .count(db)
            .await
            .unwrap(),
        n as u64
    );

    // A long active prefix must not hide a later unprotected queue entry.
    vfs_reclaim::Entity::insert(vfs_reclaim::ActiveModel {
        mount_id: Set(mount.clone()),
        gen_seq: Set(sequence),
        parent_inode: Set(sequence),
    })
    .exec(db)
    .await
    .unwrap();
    assert!(traced.derived_retirement(&mount).await.unwrap().0);
    assert!(traced.prune_derived(&mount).await.unwrap());
    assert!(!traced.prune_derived(&mount).await.unwrap());
    assert_eq!(
        vfs_reclaim::Entity::find().count(db).await.unwrap(),
        n as u64
    );
    drop(traced);

    let queries = std::mem::take(&mut *statements.lock().unwrap());
    let mut details = Vec::new();
    for (sql, values) in queries {
        let plan = Statement::from_sql_and_values(
            DbBackend::Sqlite,
            format!("EXPLAIN QUERY PLAN {sql}"),
            values,
        );
        for row in db.query_all_raw(plan).await.unwrap() {
            details.push(row.try_get::<String>("", "detail").unwrap());
        }
    }
    assert!(
        details
            .iter()
            .all(|line| !line.contains("SCAN ") && !line.contains("TEMP B-TREE")),
        "{details:?}"
    );
    for seek in [
        "owner_gen=?",
        "gen_seq>?",
        "gen_seq=? AND parent_inode=?",
        "gen_seq=? AND file_id=?",
    ] {
        assert!(
            details.iter().any(|line| line.contains(seek)),
            "missing {seek}: {details:?}"
        );
    }
    f.close().await;
}
