//! Bounded business properties over real document commands, receipts and SQLite.
#![cfg(not(target_arch = "wasm32"))]

use proptest::{
    prelude::*,
    test_runner::{Config, TestCaseResult, TestRunner},
};
use std::time::Duration;
use weft_core::{ErrorCode, client::Client, proto::weft::documents::v1::*, service::Owner};

fn edit(
    key: &DocumentKey,
    command: &str,
    version: &[PeerVersion],
    text: &str,
    title: &str,
) -> EditRequest {
    EditRequest {
        key: Some(key.clone()).into(),
        command_id: command.into(),
        expected_version: version.to_vec(),
        text: text.into(),
        title: title.into(),
        ..Default::default()
    }
}

async fn contract(client: &Client, text: &str, title: &str, retries: usize) -> TestCaseResult {
    let key = DocumentKey {
        app_id: "aster".into(),
        workspace_id: uuid::Uuid::new_v4().to_string(),
        document_id: "document".into(),
        ..Default::default()
    };
    let initial = client.doc_query(key.clone()).await.unwrap();
    prop_assert_eq!(initial.head, 0);
    prop_assert!(initial.text.is_empty() && initial.title.is_empty());
    let request = edit(&key, "same-command", &initial.version, text, title);
    let saved = client.doc_edit(request.clone()).await.unwrap();
    prop_assert!(saved.durable && saved.applied && !saved.duplicate);
    prop_assert_eq!(saved.sequence, 1);
    let first = saved.snapshot.as_option().unwrap().clone();
    prop_assert_eq!(
        (&first.text, &first.title),
        (&text.to_owned(), &title.to_owned())
    );
    prop_assert_eq!((first.head, first.pending), (1, 0));
    for _ in 0..retries {
        let retry = client.doc_edit(request.clone()).await.unwrap();
        prop_assert!(retry.durable && retry.applied && retry.duplicate);
        prop_assert_eq!((&retry.batch_id, retry.sequence), (&saved.batch_id, 1));
        prop_assert_eq!(retry.snapshot.as_option(), Some(&first));
    }

    // Each field is part of the command identity. Rejected reuse must leave the
    // accepted document and its receipt intact, including after later edits.
    for conflict in [
        EditRequest {
            text: format!("{text}!"),
            ..request.clone()
        },
        EditRequest {
            title: format!("{title}!"),
            ..request.clone()
        },
        EditRequest {
            expected_version: first.version.clone(),
            ..request.clone()
        },
    ] {
        prop_assert_eq!(
            client.doc_edit(conflict).await.unwrap_err().code,
            ErrorCode::Aborted
        );
        prop_assert_eq!(client.doc_query(key.clone()).await.unwrap(), first.clone());
    }

    let updated_text = format!("{text}\nnext 🦀");
    let stale = edit(&key, "next-command", &initial.version, &updated_text, title);
    prop_assert_eq!(
        client.doc_edit(stale).await.unwrap_err().code,
        ErrorCode::Aborted
    );
    let next = client
        .doc_edit(edit(
            &key,
            "next-command",
            &first.version,
            &updated_text,
            title,
        ))
        .await
        .unwrap();
    prop_assert!(next.durable && next.applied && !next.duplicate);
    let current = next.snapshot.as_option().unwrap().clone();
    prop_assert_eq!((current.head, current.pending), (2, 0));
    prop_assert_eq!(&current.text, &updated_text);
    let old_retry = client.doc_edit(request.clone()).await.unwrap();
    prop_assert!(old_retry.duplicate && old_retry.durable && old_retry.applied);
    prop_assert_eq!(
        (&old_retry.batch_id, old_retry.sequence),
        (&saved.batch_id, 1)
    );
    prop_assert_eq!(old_retry.snapshot.as_option(), Some(&current));
    let page = client
        .doc_page(PageRequest {
            key: Some(key.clone()).into(),
            limit: 64,
            ..Default::default()
        })
        .await
        .unwrap();
    prop_assert_eq!(page.updates.len(), 2);
    prop_assert_eq!(page.updates[0].sequence, 1);
    prop_assert_eq!(&page.updates[0].batch_id, &saved.batch_id);
    prop_assert_eq!(page.updates[1].sequence, 2);
    prop_assert_eq!(&page.updates[1].batch_id, &next.batch_id);

    // Vary each namespace axis independently; identical command IDs and document
    // IDs in other scopes must neither conflict nor expose the original text.
    for isolated in [
        DocumentKey {
            app_id: "trove".into(),
            ..key.clone()
        },
        DocumentKey {
            workspace_id: format!("{}-other", key.workspace_id),
            ..key.clone()
        },
        DocumentKey {
            document_id: "other-document".into(),
            ..key.clone()
        },
    ] {
        let empty = client.doc_query(isolated.clone()).await.unwrap();
        prop_assert_eq!(empty.head, 0);
        prop_assert!(empty.text.is_empty() && empty.title.is_empty());
        let isolated_ack = client
            .doc_edit(edit(
                &isolated,
                "same-command",
                &empty.version,
                "isolated",
                "other",
            ))
            .await
            .unwrap();
        prop_assert!(!isolated_ack.duplicate && isolated_ack.durable && isolated_ack.applied);
        let isolated_state = client.doc_query(isolated).await.unwrap();
        prop_assert_eq!(isolated_state.head, 1);
        prop_assert_eq!(isolated_state.text, "isolated");
        prop_assert_eq!(
            client.doc_query(key.clone()).await.unwrap(),
            current.clone()
        );
    }
    Ok(())
}

#[test]
fn bounded_document_retry_conflict_and_namespace_properties() {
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
    let run_case = |text: &str, title: &str, retries| {
        runtime.block_on(async {
            tokio::time::timeout(
                Duration::from_secs(10),
                contract(&client, text, title, retries),
            )
            .await
            .expect("document contract timed out")
        })
    };

    // Fixed examples exercise Unicode/newlines independently of random sampling.
    for (text, title) in [
        ("hello", "title"),
        ("中文\n👩🏽‍🚀e\u{301}", "文档 📝"),
        ("\0\t\r\n", ""),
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
    // A nonempty prefix guarantees that the first edit changes the version.
    // TestRunner reports the minimized input on failure; no random artifact is
    // written into the source tree. Promote regressions into fixed examples above.
    let strategy = (
        proptest::collection::vec(any::<char>(), 0..48),
        proptest::collection::vec(any::<char>(), 0..16),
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
        .expect("document fixture did not close");
    });
    result.unwrap();
}
