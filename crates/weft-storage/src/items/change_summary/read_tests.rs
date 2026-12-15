//! SQLite reads against a synthetic operation journal in the production schema.
use super::*;
use sea_orm::Set;
use std::cell::{Cell, RefCell};

fn change(sequence: u64, owners: usize) -> ItemChangeSummary {
    let key = format!("field-{}", sequence % 8);
    ItemChangeSummary {
        properties: BTreeSet::from([key.clone()]),
        property_paths: BTreeSet::from([vec![key]]),
        touched_item_ids: (0..owners)
            .map(|n| uuid::Uuid::from_u128(u128::from(sequence) * 512 + n as u128).to_string())
            .collect(),
        ..Default::default()
    }
}

async fn journal(
    rows: Vec<Option<Vec<u8>>>,
) -> (tempfile::TempDir, Store, ItemSpaceKey, ItemReadVersion) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&format!(
        "sqlite://{}",
        dir.path().join("items.db").display()
    ))
    .await
    .unwrap();
    let key = ItemSpaceKey {
        app_id: "summary".into(),
        workspace_id: "windows".into(),
    };
    let tx = persistence::begin(&store).await.unwrap();
    let mut space = persistence::lock_space(&tx, &key).await.unwrap();
    const BATCH: usize = 32;
    for (batch, block) in rows.chunks(BATCH).enumerate() {
        let ops = block.iter().enumerate().map(|(i, bytes)| {
            let sequence = (BATCH * batch + i + 1) as i64;
            operation::ActiveModel {
                app_id: Set(key.app_id.clone()),
                workspace_id: Set(key.workspace_id.clone()),
                batch_id: Set(uuid::Uuid::from_u128(sequence as u128).to_string()),
                sequence: Set(Some(sequence)),
                change_sequence: Set(Some(sequence)),
                change_summary: Set(bytes.clone()),
                manifest_bytes: Set(0),
                doc_ids: Set(b"[]".to_vec()),
                durable: Set(true),
                applied: Set(true),
                ..Default::default()
            }
        });
        operation::Entity::insert_many(ops)
            .exec_without_returning(&tx)
            .await
            .unwrap();
    }
    space.head = rows.len() as i64;
    space.change_head = space.head;
    persistence::save(&tx, &space).await.unwrap();
    tx.commit().await.unwrap();
    let version = ItemReadVersion::from(&store.item_state(&key).await.unwrap());
    (dir, store, key, version)
}

tokio::task_local! {
    static READS: RefCell<Vec<(u64, u64)>>;
}

pub(super) fn record(after: u64, count: u64) {
    let _ = READS.try_with(|reads| reads.borrow_mut().push((after, count)));
}

async fn check_reads<T>(expected: &[(u64, u64)], query: impl Future<Output = T>) -> T {
    READS
        .scope(RefCell::default(), async {
            let result = query.await;
            READS.with(|reads| assert_eq!(&*reads.borrow(), expected));
            result
        })
        .await
}

fn at(head: &ItemReadVersion, change_head: u64) -> ItemReadVersion {
    ItemReadVersion {
        change_head,
        ..head.clone()
    }
}

fn changes(owners: usize) -> Vec<Option<Vec<u8>>> {
    (1..=MAX_CHANGE_SUMMARY_BATCHES + 1)
        .map(|i| change(i, owners).encoded().unwrap())
        .collect()
}

#[tokio::test]
async fn a_dense_window_keeps_the_logical_limit_and_the_last_commit() {
    let (_dir, store, key, head) = journal(changes(1)).await;
    let from = at(&head, 0);
    let pin = store.pin_item_reads(&key).await.unwrap();
    let limit = MAX_CHANGE_SUMMARY_BATCHES;
    let prefix = SQLITE_SUMMARY_PREFIX;
    let page = check_reads(
        &[(0, prefix), (prefix, limit - prefix)],
        pin.read(async |reader| reader.item_change_summary_page(&key, &from, &head).await),
    )
    .await
    .unwrap()
    .unwrap();
    drop(pin);
    assert_eq!(page.through, at(&head, limit));
    assert_eq!(
        page.summary,
        summarize((1..=limit).map(|i| change(i, 1))).unwrap()
    );
    let tail = store
        .item_change_summary_page(&key, &page.through, &head)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(tail.through, head);
    assert_eq!(*tail.summary, change(head.change_head, 1));
    let half = limit / 2;
    let retry = check_reads(
        &[(1, half)],
        store.item_change_summary_page_through(&key, &at(&head, 1), &head, 1 + half),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(retry.through, at(&head, 1 + half));
    assert_eq!(
        retry.summary,
        summarize((2..=1 + half).map(|i| change(i, 1))).unwrap()
    );
    assert_eq!(
        store.item_change_summary(&key, &from, &head).await,
        Ok(ItemChangeDelta::Overflow)
    );
    assert_eq!(
        store.item_change_summary(&key, &at(&head, 1), &head).await,
        Ok(ItemChangeDelta::Summary(
            summarize((2..=head.change_head).map(|i| change(i, 1))).unwrap()
        ))
    );
    assert_eq!(
        store
            .item_change_summary_page(&key, &from, &page.through)
            .await,
        Err(ItemError::StaleVersion)
    );
    store.close().await.unwrap();
}

#[tokio::test]
async fn raw_capacity_precedes_filtering_on_either_side_of_the_probe() {
    let prefix = SQLITE_SUMMARY_PREFIX;
    let tail = (prefix, MAX_CHANGE_SUMMARY_BATCHES - prefix);
    for (owners, expected) in [(8, vec![(0, prefix)]), (7, vec![(0, prefix), tail])] {
        let (_dir, store, key, head) = journal(changes(owners)).await;
        let from = at(&head, 0);
        let accepted = (MAX_CHANGE_SUMMARY_IDS / owners) as u64;
        let next = Cell::new(1);
        let page = check_reads(
            &expected,
            store.item_change_summary_window_through_filtered(
                &key,
                &from,
                &head,
                head.change_head,
                |summary| {
                    assert_eq!(*summary, change(next.get(), owners));
                    next.set(next.get() + 1);
                    false
                },
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(next.get(), accepted + 1);
        assert_eq!(page.through, at(&head, accepted));
        assert_eq!(*page.summary, ItemChangeSummary::default());
        let end = accepted / 2;
        let retry = check_reads(
            &[(0, end)],
            store.item_change_summary_page_through(&key, &from, &head, end),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(retry.through, at(&head, end));
        assert_eq!(
            retry.summary,
            summarize((1..=end).map(|i| change(i, owners))).unwrap()
        );
        store.close().await.unwrap();
    }
}

#[tokio::test]
async fn a_gap_at_either_end_of_a_read_never_skips_a_commit() {
    let prefix = SQLITE_SUMMARY_PREFIX;
    let mut rows = changes(1);
    // Leave a valid row after the gap. A null summary stops independently.
    let null_at = prefix + 3;
    rows[(null_at - 1) as usize] = None;
    rows[(null_at + prefix) as usize] = Some(b"invalid json".to_vec());
    let (_dir, store, key, head) = journal(rows).await;
    operation::Entity::delete_many()
        .filter(operation::Column::ChangeSequence.eq(prefix as i64 + 1))
        .exec(store.connection())
        .await
        .unwrap();

    // Missing first row of the second read, then missing last row of the first.
    for start in [0, 1] {
        let page = store
            .item_change_summary_page(&key, &at(&head, start), &head)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(page.through, at(&head, prefix));
        assert_eq!(
            page.summary,
            summarize((start + 1..=prefix).map(|i| change(i, 1))).unwrap()
        );
    }
    for start in [prefix, null_at - 1] {
        assert_eq!(
            store
                .item_change_summary_page(&key, &at(&head, start), &head)
                .await,
            Ok(None)
        );
    }
    // The first row of the refill must surface its decoding error.
    assert_eq!(
        store
            .item_change_summary_page(&key, &at(&head, null_at), &head)
            .await,
        Err(ItemError::Schema)
    );
    store.close().await.unwrap();
}

#[tokio::test]
async fn the_next_multi_page_commit_is_read_and_filtered_as_a_whole() {
    let mut commit = CommitSummary::default();
    let mut complete = ItemChangeSummary::default();
    for i in 1..=2 * MAX_CHANGE_SUMMARY_IDS {
        let owner = change(1000 + i as u64, 1);
        complete.merge(owner.clone());
        commit
            .record(|row| {
                *row = owner;
                Ok(())
            })
            .unwrap();
    }
    let bytes = commit.encoded().unwrap().unwrap();
    assert!(bytes.len() > MAX_CHANGE_SUMMARY_BYTES);
    let prefix = SQLITE_SUMMARY_PREFIX;
    let mut rows = changes(1);
    rows[prefix as usize] = Some(bytes);
    rows[prefix as usize + 1] = Some(b"invalid json".to_vec());
    let (_dir, store, key, head) = journal(rows).await;
    let page = store
        .item_change_summary_window_through_filtered(
            &key,
            &at(&head, 0),
            &head,
            head.change_head,
            |_| true,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(page.through, at(&head, prefix));
    assert_eq!(
        page.summary,
        summarize((1..=prefix).map(|i| change(i, 1))).unwrap()
    );
    assert_eq!(
        store
            .item_change_summary_page(&key, &page.through, &head)
            .await,
        Ok(None)
    );
    let seen = Cell::new(false);
    let next = store
        .item_change_summary_window_through_filtered(
            &key,
            &page.through,
            &head,
            head.change_head,
            |change| {
                assert!(!seen.replace(true));
                assert_eq!(change, &complete);
                true
            },
        )
        .await
        .unwrap()
        .unwrap();
    assert!(seen.get());
    assert_eq!(next.through, at(&head, prefix + 1));
    assert_eq!(*next.summary, complete);
    assert_eq!(
        store
            .item_change_summary_page(&key, &next.through, &head)
            .await,
        Err(ItemError::Schema)
    );
    store.close().await.unwrap();
}
