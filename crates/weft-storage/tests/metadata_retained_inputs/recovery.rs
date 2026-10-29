use super::{item_support, support::*};
use serde_json::json;
use weft_storage::{Store, items::*};

pub async fn pending_dependencies(target: &Store) {
    let source = Store::open("sqlite::memory:").await.unwrap();
    let key = space("remote-recovery");
    let seed = apply(
        &source,
        &key,
        "seed",
        &[
            index("score", true),
            create("old", &["work"], json!({"score": 0})),
        ],
    )
    .await;
    let id = &seed.created_items["old"];
    item_support::forward(&source, target, &key).await;
    let applied = target.item_state(&key).await.unwrap();
    let input = target.item_retain_current(&key, "published").await.unwrap();
    let point = ItemReadPoint::Retained(input.clone());
    assert_eq!(input.version, ItemReadVersion::from(&applied));
    let middle = apply(
        &source,
        &key,
        "middle",
        &[title(id, "middle"), set(id, "score", json!(1))],
    )
    .await;
    let latest = apply(
        &source,
        &key,
        "latest",
        &[
            title(id, "latest"),
            set(id, "score", json!(2)),
            create("late", &["work"], json!({"score": 3})),
        ],
    )
    .await;
    let middle_manifest = source
        .item_manifest(&key, &middle.receipt.batch_id)
        .await
        .unwrap()
        .unwrap();
    let latest_manifest = source
        .item_manifest(&key, &latest.receipt.batch_id)
        .await
        .unwrap()
        .unwrap();
    assert!(
        latest_manifest
            .dependencies
            .contains(&middle.receipt.batch_id)
    );

    // Delivery is deliberately out of order. A durable pending operation is
    // not an applied input, even if retain is called before its dependency arrives.
    let pending = item_support::transfer(&source, target, &key, &latest_manifest).await;
    assert!(pending.receipts[0].durable);
    assert!(!pending.receipts[0].applied);
    assert!(pending.state.pending > 0);
    assert_eq!(pending.state.change_head, applied.change_head);
    let pending_reader = target
        .item_retain_current(&key, "while-pending")
        .await
        .unwrap();
    assert_eq!(pending_reader.version, input.version);
    assert_eq!(
        target
            .item_get(&key, id)
            .await
            .unwrap()
            .unwrap()
            .summary
            .title,
        "old"
    );

    // Supplying the missing dependency runs the existing bounded recovery path,
    // applying multiple revisions while the retained input remains H0.
    let recovered = item_support::transfer(&source, target, &key, &middle_manifest).await;
    assert!(recovered.receipts[0].applied);
    let state = target.item_recover(&key, 128).await.unwrap();
    assert_eq!(state.pending, 0);
    assert_eq!(state.change_head, applied.change_head + 2);
    assert_eq!(
        target
            .item_get(&key, id)
            .await
            .unwrap()
            .unwrap()
            .summary
            .title,
        "latest"
    );
    let old = target.item_get_at(&key, &point, id).await.unwrap().unwrap();
    assert_eq!(old.summary.title, "old");
    assert_eq!(old.properties["score"], json!(0));
    assert!(
        target
            .item_get_at(&key, &point, &latest.created_items["late"])
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        list_titles(
            &target
                .item_query_at(
                    &key,
                    &point,
                    &matching("work", "score", ItemScalar::Integer(0)),
                    "",
                    128
                )
                .await
                .unwrap()
        ),
        ["old"]
    );
    assert_eq!(
        list_titles(
            &target
                .item_query(
                    &key,
                    &matching("work", "score", ItemScalar::Integer(2)),
                    "",
                    128
                )
                .await
                .unwrap()
        ),
        ["latest"]
    );
    let duplicate = item_support::transfer(&source, target, &key, &latest_manifest).await;
    assert!(duplicate.receipts[0].duplicate);
    assert_eq!(duplicate.state, state);
    assert_eq!(
        target.item_get_at(&key, &point, id).await.unwrap(),
        Some(old)
    );
    assert_eq!(
        target
            .item_prune_retained(&key, 1)
            .await
            .unwrap()
            .removed_rows,
        0
    );
    target.item_release_retained(&input).await.unwrap();
    assert_eq!(
        target
            .item_get_at(&key, &ItemReadPoint::Retained(pending_reader.clone()), id)
            .await
            .unwrap()
            .unwrap()
            .summary
            .title,
        "old"
    );
    target.item_release_retained(&pending_reader).await.unwrap();
    assert!(prune_all(target, &key, 128).await > 0);
    source.close().await.unwrap();
}
