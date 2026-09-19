//! Bounded command identity, version and namespace properties over real SQLite.
#![cfg(not(target_arch = "wasm32"))]
mod support;
use proptest::{
    prelude::*,
    test_runner::{Config, TestCaseResult, TestRunner},
};
use std::time::Duration;
use weft_core::{ErrorCode, client::Client, items::*, service::Owner};

async fn contract(client: &Client, text: &str, title: &str, retries: usize) -> TestCaseResult {
    let space = support::space(&uuid::Uuid::new_v4().to_string());
    let key = support::create_document(client, &space, "create").await;
    let initial = client.item_body_get(key.clone()).await.unwrap();
    prop_assert_eq!(initial.state.head, 1);
    prop_assert_eq!(initial.text.as_deref(), Some(""));
    prop_assert!(!initial.state.selected);
    let metadata = client
        .item_snapshot(GetItem {
            space: space.clone(),
            item_id: key.item_id.clone(),
        })
        .await
        .unwrap();
    client
        .item_apply(ApplyItems {
            space: space.clone(),
            command_id: "title".into(),
            expected_version: Some(metadata.state.applied_version),
            mutations: vec![ItemMutation::SetTitle {
                item: ItemRef::Id(key.item_id.clone()),
                title: title.into(),
            }],
        })
        .await
        .unwrap();
    let request = support::edit(
        &key,
        "same-command",
        Some(initial.state.applied_version.clone()),
        text,
    );
    let saved = client.item_body_edit(request.clone()).await.unwrap();
    prop_assert!(saved.receipt.durable && saved.receipt.applied && !saved.receipt.duplicate);
    prop_assert_eq!(saved.receipt.sequence, 2);
    let first = saved.snapshot.clone();
    prop_assert_eq!(first.text.as_deref(), Some(text));
    prop_assert_eq!((first.state.head, first.state.pending), (2, 0));
    prop_assert!(first.state.selected);
    for _ in 0..retries {
        let retry = client.item_body_edit(request.clone()).await.unwrap();
        prop_assert!(retry.receipt.durable && retry.receipt.applied && retry.receipt.duplicate);
        prop_assert_eq!(
            (&retry.receipt.batch_id, retry.receipt.sequence),
            (&saved.receipt.batch_id, 2)
        );
        prop_assert_eq!(retry.snapshot, first.clone());
    }
    for conflict in [
        EditItemBody {
            text: format!("{text}!"),
            ..request.clone()
        },
        EditItemBody {
            expected_version: Some(first.state.applied_version.clone()),
            ..request.clone()
        },
        EditItemBody {
            expected_version: None,
            ..request.clone()
        },
    ] {
        prop_assert_eq!(
            client.item_body_edit(conflict).await.unwrap_err().code,
            ErrorCode::Aborted
        );
        prop_assert_eq!(
            client.item_body_get(key.clone()).await.unwrap(),
            first.clone()
        );
    }
    let updated = format!("{text}\nnext 🦀");
    prop_assert_eq!(
        client
            .item_body_edit(support::edit(
                &key,
                "next",
                Some(initial.state.applied_version),
                &updated
            ))
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    let next = client
        .item_body_edit(support::edit(
            &key,
            "next",
            Some(first.state.applied_version),
            &updated,
        ))
        .await
        .unwrap();
    prop_assert!(next.receipt.durable && next.receipt.applied && !next.receipt.duplicate);
    let current = next.snapshot;
    prop_assert_eq!((current.state.head, current.state.pending), (3, 0));
    prop_assert_eq!(current.text.as_deref(), Some(updated.as_str()));
    let old = client.item_body_edit(request).await.unwrap();
    prop_assert!(old.receipt.duplicate && old.receipt.durable && old.receipt.applied);
    prop_assert_eq!(old.receipt.sequence, 2);
    prop_assert_eq!(old.snapshot, current.clone());
    let page = support::bodies(client, &key).await;
    prop_assert_eq!(page.entries.len(), 3);
    prop_assert_eq!(page.entries[1].sequence, 2);
    prop_assert_eq!(&page.entries[1].batch_id, &saved.receipt.batch_id);
    prop_assert_eq!(&page.entries[2].batch_id, &next.receipt.batch_id);
    let other = support::create_document(client, &space, "other").await;
    for isolated in [
        ItemBodyKey {
            space: ItemSpaceKey {
                app_id: "other-app".into(),
                ..space.clone()
            },
            item_id: key.item_id.clone(),
        },
        ItemBodyKey {
            space: ItemSpaceKey {
                workspace_id: format!("{}-other", space.workspace_id),
                ..space.clone()
            },
            item_id: key.item_id.clone(),
        },
    ] {
        let empty = client.item_body_get(isolated.clone()).await.unwrap();
        prop_assert_eq!(empty.state.availability, ItemBodyAvailability::NotLoaded);
        prop_assert_eq!(empty.text, None);
        let invalid = support::imports(&isolated, &page.entries);
        prop_assert!(client.item_body_import_many(invalid).await.is_err());
        prop_assert_eq!(client.item_body_get(isolated).await.unwrap().state.head, 0);
    }
    let isolated = client
        .item_body_edit(support::edit(&other, "same-command", None, "isolated"))
        .await
        .unwrap();
    prop_assert!(isolated.receipt.durable && !isolated.receipt.duplicate);
    prop_assert_eq!(client.item_body_get(key.clone()).await.unwrap(), current);
    prop_assert_eq!(
        client
            .item_snapshot(GetItem {
                space,
                item_id: key.item_id
            })
            .await
            .unwrap()
            .item
            .summary
            .title,
        title
    );
    Ok(())
}
#[test]
fn bounded_body_retry_conflict_and_namespace_properties() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let directory = tempfile::tempdir().unwrap();
    let database = format!(
        "sqlite:{}",
        directory.path().join("properties.db").display()
    );
    let owner = runtime.block_on(Owner::open(&database)).unwrap();
    let client = Client::direct(owner.clone());
    runtime.block_on(async {
        let key =
            support::create_document(&client, &support::space("invalid-text"), "create").await;
        let initial = client.item_body_get(key.clone()).await.unwrap();
        assert_eq!(
            client
                .item_body_edit(support::edit(&key, "retry", None, "\0\t\r\n"))
                .await
                .unwrap_err()
                .code,
            ErrorCode::InvalidArgument
        );
        assert_eq!(client.item_body_get(key.clone()).await.unwrap(), initial);
        let invalid_title = ApplyItems {
            space: key.space.clone(),
            command_id: "title".into(),
            expected_version: None,
            mutations: vec![ItemMutation::SetTitle {
                item: ItemRef::Id(key.item_id.clone()),
                title: "title\0".into(),
            }],
        };
        assert_eq!(
            client.item_apply(invalid_title).await.unwrap_err().code,
            ErrorCode::InvalidArgument
        );
        let saved = client
            .item_body_edit(support::edit(&key, "retry", None, "valid"))
            .await
            .unwrap();
        assert!(saved.receipt.durable && !saved.receipt.duplicate);
        assert_eq!(saved.receipt.sequence, 2);
    });
    let run_case = |text: &str, title: &str, retries| {
        runtime.block_on(async {
            tokio::time::timeout(
                Duration::from_secs(10),
                contract(&client, text, title, retries),
            )
            .await
            .expect("body property timed out")
        })
    };
    for (text, title) in [
        ("hello", "title"),
        ("中文\n👩🏽‍🚀e\u{301}", "文档 📝"),
        ("\t\r\n", ""),
    ] {
        run_case(text, title, 3).unwrap();
    }
    let mut runner = TestRunner::new(Config {
        cases: 24,
        max_shrink_iters: 32,
        max_shrink_time: 10_000,
        failure_persistence: None,
        ..Config::default()
    });
    let strategy = (
        proptest::collection::vec(proptest::char::range('\u{1}', char::MAX), 0..48),
        proptest::collection::vec(proptest::char::range('\u{1}', char::MAX), 0..16),
        1usize..5,
    );
    let result = runner.run(&strategy, |(body, title, retries)| {
        run_case(
            &format!("body:{}", body.into_iter().collect::<String>()),
            &title.into_iter().collect::<String>(),
            retries,
        )
    });
    runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(10), async {
            assert!(client.close().await);
            owner.close().await.unwrap();
        })
        .await
        .unwrap();
    });
    result.unwrap();
}
