#![cfg(not(target_arch = "wasm32"))]
mod support;

use futures::{FutureExt, StreamExt};
use std::{sync::atomic::Ordering, time::Duration};
use support::*;
use weft_core::{client::Client, items::*, service::Owner};
use weft_ui::{
    UiError, UiPhase,
    documents::{ItemDocumentSession, ItemDocumentUiOutcome, ItemDocumentUiState},
};

#[tokio::test]
async fn same_client_two_sessions_observe_independent_saves_and_close_independently() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let key = create(&owner, "aster", "first").await;
    let other = create(&owner, "trove", "other").await;
    let client = Client::direct(owner.clone());
    let first = ItemDocumentSession::open_selected(client.clone(), key.clone())
        .await
        .unwrap();
    let second = ItemDocumentSession::open_selected(client.clone(), key.clone())
        .await
        .unwrap();
    let independent = ItemDocumentSession::open_selected(client.clone(), other.clone())
        .await
        .unwrap();
    ready(&first).await;
    ready(&second).await;
    let untouched = ready(&independent).await.body.unwrap();
    let mut slow_display = second.changes();
    let attached = slow_display.next().await.unwrap();
    let mut dropped_reader = first.states();
    dropped_reader.next().await.unwrap();
    drop(dropped_reader);
    let title = first
        .save_title("title".into(), "标题".into())
        .await
        .unwrap();
    let body = first
        .save_body("body".into(), "正文 🦀".into())
        .await
        .unwrap();
    assert!(title.receipt.durable && title.receipt.applied);
    assert!(body.receipt.durable && body.receipt.applied);
    assert_eq!(body.snapshot.text.as_deref(), Some("正文 🦀"));
    let observed = until(&second, |s| {
        s.body
            .as_ref()
            .is_some_and(|v| v.text.as_deref() == Some("正文 🦀"))
            && s.metadata
                .as_ref()
                .is_some_and(|v| v.item.summary.title == "标题")
    })
    .await;
    let latest = slow_display.next().await.unwrap();
    assert!(latest.sequence > attached.sequence);
    assert_eq!(latest.metadata, observed.metadata);
    assert_eq!(latest.body, observed.body);
    for save in [&observed.title_save, &observed.body_save] {
        assert_eq!(save.pending, 0);
        assert_eq!(save.outcome, ItemDocumentUiOutcome::Idle);
        assert!(
            save.last_ack.is_none(),
            "observing another session's edit is not an ACK"
        );
    }
    let own = current(&first).await;
    assert_eq!(own.title_save.last_ack.as_ref(), Some(&title.receipt));
    assert_eq!(own.body_save.last_ack.as_ref(), Some(&body.receipt));
    let (a, b) = tokio::join!(first.close(), first.close());
    a.unwrap();
    b.unwrap();
    assert_eq!(current(&first).await.phase, UiPhase::Closed);
    assert!(!client.stats.closed.load(Ordering::Relaxed));
    second
        .save_body("second".into(), "继续编辑".into())
        .await
        .unwrap();
    assert_eq!(
        client
            .item_body_get(key.clone())
            .await
            .unwrap()
            .text
            .as_deref(),
        Some("继续编辑")
    );
    assert_eq!(client.item_body_get(other).await.unwrap(), untouched);
    assert_eq!(current(&independent).await.phase, UiPhase::Ready);
    let mut final_reader = first.states();
    assert_eq!(final_reader.next().await.unwrap().phase, UiPhase::Closed);
    assert!(final_reader.next().await.is_none());
    second.close().await.unwrap();
    independent.close().await.unwrap();
    assert!(
        owner.item_body_get(key).await.unwrap().state.selected,
        "closing preserves selection"
    );
    assert_eq!(client.stats.watches.load(Ordering::Relaxed), 0);
    assert_eq!(owner.stats.watches.load(Ordering::Relaxed), 0);
    assert_eq!(client.stats.calls.load(Ordering::Relaxed), 0);
    client.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn title_reorder_and_other_body_changes_do_not_invalidate_body_draft() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let key = create(&owner, "aster", "first").await;
    let other = create(&owner, "aster", "other").await;
    let linked = apply(
        &owner,
        &key,
        "link",
        vec![
            ItemMutation::Link {
                relation: DIRECTORY_RELATION.into(),
                types: Vec::new(),
                temp_id: "edge".into(),
                parent: ItemRef::Id(other.item_id.clone()),
                child: ItemRef::Id(key.item_id.clone()),
                name: "first".into(),
                properties: Default::default(),
                order: ItemOrderTarget::End,
            },
            ItemMutation::Link {
                relation: DIRECTORY_RELATION.into(),
                types: Vec::new(),
                temp_id: "parallel-edge".into(),
                parent: ItemRef::Id(other.item_id.clone()),
                child: ItemRef::Id(key.item_id.clone()),
                name: "first".into(),
                properties: Default::default(),
                order: ItemOrderTarget::End,
            },
        ],
    )
    .await;
    let client = Client::direct(owner.clone());
    let session = ItemDocumentSession::open_selected(client.clone(), key.clone())
        .await
        .unwrap();
    let before = ready(&session).await;
    let version = before.body.unwrap().state.applied_version;
    let renamed = session
        .save_title("renamed".into(), "renamed".into())
        .await
        .unwrap();
    let organization = apply(
        &owner,
        &key,
        "reordered",
        vec![ItemMutation::ReorderEdge {
            edge_id: linked.created_edges["edge"].clone(),
            order: ItemOrderTarget::End,
        }],
    )
    .await;
    assert_ne!(
        organization.state.applied_version,
        renamed.state.applied_version
    );
    edit(&owner, &other, "other-body", "other body").await;
    let observed = until(&session, |s| {
        s.metadata
            .as_ref()
            .is_some_and(|v| v.state.applied_version == organization.state.applied_version)
    })
    .await;
    assert_eq!(observed.body.unwrap().state.applied_version, version);
    let saved = session
        .save_body_expected(
            "body-draft".into(),
            version.clone(),
            "preserved draft".into(),
        )
        .await
        .unwrap();
    assert!(saved.receipt.durable && saved.receipt.applied);
    assert_eq!(
        current(&session).await.body_save.last_expected_version,
        Some(version)
    );
    assert_eq!(
        owner
            .item_snapshot(get(&key))
            .await
            .unwrap()
            .item
            .summary
            .title,
        "renamed"
    );
    session.close().await.unwrap();
    client.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn explicit_body_and_title_drafts_conflict_only_against_their_own_versions() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let key = create(&owner, "aster", "first").await;
    let client = Client::direct(owner.clone());
    let first = ItemDocumentSession::open_selected(client.clone(), key.clone())
        .await
        .unwrap();
    let second = ItemDocumentSession::open_selected(client.clone(), key.clone())
        .await
        .unwrap();
    let draft = ready(&first).await;
    ready(&second).await;
    second
        .save_body("winner".into(), "another body".into())
        .await
        .unwrap();
    until(&first, |s| {
        s.body
            .as_ref()
            .is_some_and(|v| v.text.as_deref() == Some("another body"))
    })
    .await;
    let error = first
        .save_body_expected(
            "stale-body".into(),
            draft.body.unwrap().state.applied_version,
            "stale".into(),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "Conflict");
    let state = current(&first).await;
    assert_eq!(state.body_save.outcome, ItemDocumentUiOutcome::Conflict);
    assert_eq!(state.body_save.last_command_id, "stale-body");
    assert!(state.body_save.last_ack.is_none());
    assert_eq!(state.body_save.pending, 0);
    assert_eq!(state.body.unwrap().text.as_deref(), Some("another body"));
    let title_version = draft.metadata.unwrap().state.applied_version;
    first
        .save_title_expected(
            "independent-title".into(),
            title_version.clone(),
            "new title".into(),
        )
        .await
        .unwrap();
    until(&second, |s| {
        s.metadata
            .as_ref()
            .is_some_and(|v| v.item.summary.title == "new title")
    })
    .await;
    let error = second
        .save_title_expected("stale-title".into(), title_version, "stale title".into())
        .await
        .unwrap_err();
    assert_eq!(error.code, "Conflict");
    assert_eq!(
        current(&second).await.title_save.outcome,
        ItemDocumentUiOutcome::Conflict
    );
    assert_eq!(
        owner
            .item_snapshot(get(&key))
            .await
            .unwrap()
            .item
            .summary
            .title,
        "new title"
    );
    first.close().await.unwrap();
    second.close().await.unwrap();
    client.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn duplicate_reuses_original_version_and_changed_payload_conflicts() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let key = create(&owner, "aster", "first").await;
    let client = Client::direct(owner.clone());
    let session = ItemDocumentSession::open_selected(client.clone(), key.clone())
        .await
        .unwrap();
    let base = ready(&session).await;
    let body = session
        .save_body("same-id".into(), "one".into())
        .await
        .unwrap();
    let repeated = session
        .save_body("same-id".into(), "one".into())
        .await
        .unwrap();
    assert!(repeated.receipt.duplicate);
    assert_eq!(repeated.snapshot.state.head, body.snapshot.state.head);
    assert_eq!(
        current(&session).await.body_save.last_expected_version,
        Some(base.body.unwrap().state.applied_version)
    );
    assert_eq!(
        session
            .save_body("same-id".into(), "different".into())
            .await
            .unwrap_err()
            .code,
        "Conflict"
    );
    assert_eq!(
        current(&session).await.body_save.outcome,
        ItemDocumentUiOutcome::Conflict
    );
    assert_eq!(
        client
            .item_body_get(key.clone())
            .await
            .unwrap()
            .text
            .as_deref(),
        Some("one")
    );
    let title = session
        .save_title("same-id".into(), "title".into())
        .await
        .unwrap();
    until(&session, |s| {
        s.metadata
            .as_ref()
            .is_some_and(|v| v.item.summary.title == "title")
    })
    .await;
    let repeated_title = session
        .save_title("same-id".into(), "title".into())
        .await
        .unwrap();
    assert!(repeated_title.receipt.duplicate);
    assert_eq!(repeated_title.state.head, title.state.head);
    assert_eq!(
        current(&session).await.title_save.last_expected_version,
        Some(base.metadata.unwrap().state.applied_version)
    );
    assert_eq!(
        session
            .save_title("same-id".into(), "different".into())
            .await
            .unwrap_err()
            .code,
        "Conflict"
    );
    // Some(empty) must not silently become an unconditional write to an initialized body.
    assert_eq!(
        session
            .save_body_expected("empty-vv".into(), Vec::new(), "bad".into())
            .await
            .unwrap_err()
            .code,
        "Conflict"
    );
    session.close().await.unwrap();
    client.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn application_namespaces_isolate_document_sessions_and_command_ids() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let a = create(&owner, "aster", "document").await;
    let t = create(&owner, "trove", "document").await;
    let client = Client::direct(owner.clone());
    let aster = ItemDocumentSession::open_selected(client.clone(), a.clone())
        .await
        .unwrap();
    let trove = ItemDocumentSession::open_selected(client.clone(), t.clone())
        .await
        .unwrap();
    ready(&aster).await;
    ready(&trove).await;
    aster
        .save_body("same-id".into(), "Aster".into())
        .await
        .unwrap();
    trove
        .save_body("same-id".into(), "Trove".into())
        .await
        .unwrap();
    assert_eq!(
        owner.item_body_get(a).await.unwrap().text.as_deref(),
        Some("Aster")
    );
    assert_eq!(
        owner.item_body_get(t).await.unwrap().text.as_deref(),
        Some("Trove")
    );
    trove.close().await.unwrap();
    aster
        .save_body("next".into(), "Aster 2".into())
        .await
        .unwrap();
    aster.close().await.unwrap();
    client.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn open_requires_existing_document_and_does_not_create_or_initialize() {
    let source = Owner::open("sqlite::memory:").await.unwrap();
    let target = Owner::open("sqlite::memory:").await.unwrap();
    let key = create(&source, "aster", "document").await;
    let client = Client::direct(target.clone());
    assert_eq!(
        ItemDocumentSession::open_selected(client.clone(), key.clone())
            .await
            .err()
            .unwrap()
            .code,
        "NotFound"
    );
    assert_eq!(
        target
            .item_body_get(key.clone())
            .await
            .unwrap()
            .state
            .availability,
        ItemBodyAvailability::NotLoaded
    );
    assert_eq!(client.stats.watches.load(Ordering::Relaxed), 0);
    copy_metadata(&source, &target, &key).await;
    let session = ItemDocumentSession::open_selected(client.clone(), key.clone())
        .await
        .unwrap();
    let state = ready(&session).await;
    let body = state.body.unwrap();
    assert!(body.state.selected);
    assert_eq!(
        body.state.availability,
        ItemBodyAvailability::AwaitingInitialization
    );
    assert!(body.text.is_none());
    assert_eq!(body.state.head, 0);
    assert_eq!(
        session
            .save_body("early".into(), String::new())
            .await
            .unwrap_err()
            .code,
        "FailedPrecondition"
    );
    assert_eq!(current(&session).await.phase, UiPhase::Ready);
    session
        .save_title("title-before-body".into(), "editable metadata".into())
        .await
        .unwrap();
    import_body(&target, &key, body_entries(&source, &key).await).await;
    let initialized = until(&session, |s| {
        s.body
            .as_ref()
            .is_some_and(|v| v.state.availability == ItemBodyAvailability::Ready)
    })
    .await;
    assert_eq!(initialized.body.unwrap().text.as_deref(), Some(""));
    session
        .save_body("after-init".into(), "ready".into())
        .await
        .unwrap();
    apply(
        &target,
        &key,
        "delete",
        vec![ItemMutation::Delete {
            item: ItemRef::Id(key.item_id.clone()),
        }],
    )
    .await;
    until(&session, |s| {
        s.metadata.as_ref().is_some_and(|v| !v.item.summary.alive)
    })
    .await;
    assert_eq!(
        session
            .save_body("new-after-delete".into(), "rejected".into())
            .await
            .unwrap_err()
            .code,
        "NotFound"
    );
    assert!(
        session
            .save_body("after-init".into(), "ready".into())
            .await
            .unwrap()
            .receipt
            .duplicate
    );
    assert_eq!(
        ItemDocumentSession::open_selected(client.clone(), key.clone())
            .await
            .err()
            .unwrap()
            .code,
        "NotFound"
    );
    apply(
        &target,
        &key,
        "restore",
        vec![ItemMutation::Restore {
            item: ItemRef::Id(key.item_id.clone()),
        }],
    )
    .await;
    until(&session, |s| {
        s.metadata.as_ref().is_some_and(|v| v.item.summary.alive)
    })
    .await;
    session
        .save_body("after-restore".into(), "restored".into())
        .await
        .unwrap();
    session.close().await.unwrap();
    client.close().await;
    source.close().await.unwrap();
    target.close().await.unwrap();
}

#[tokio::test]
async fn durable_pending_body_is_not_ready_or_a_local_save_ack() {
    let source = Owner::open("sqlite::memory:").await.unwrap();
    let target = Owner::open("sqlite::memory:").await.unwrap();
    let key = create(&source, "aster", "document").await;
    edit(&source, &key, "cause", "a").await;
    edit(&source, &key, "child", "ab").await;
    copy_metadata(&source, &target, &key).await;
    let client = Client::direct(target.clone());
    let session = ItemDocumentSession::open_selected(client.clone(), key.clone())
        .await
        .unwrap();
    ready(&session).await;
    let entries = body_entries(&source, &key).await;
    assert_eq!(
        entries.len(),
        3,
        "initialization is an independent body batch"
    );
    let pending = import_body(&target, &key, vec![entries[2].clone()]).await;
    assert!(pending.receipts[0].durable);
    assert!(!pending.receipts[0].applied);
    let state = until(&session, |s| {
        s.body.as_ref().is_some_and(|v| v.state.pending > 0)
    })
    .await;
    assert_eq!(state.body_save.pending, 0);
    assert_eq!(state.body_save.outcome, ItemDocumentUiOutcome::Idle);
    assert!(state.body_save.last_ack.is_none());
    assert!(state.body.unwrap().text.is_none());
    assert_eq!(
        session
            .save_body("pending-edit".into(), "no".into())
            .await
            .unwrap_err()
            .code,
        "FailedPrecondition"
    );
    let cause = import_body(&target, &key, entries[..2].to_vec()).await;
    assert!(cause.receipts.iter().all(|v| v.durable && v.applied));
    until(&session, |s| {
        s.body
            .as_ref()
            .is_some_and(|v| v.text.as_deref() == Some("ab") && v.state.pending == 0)
    })
    .await;
    assert!(current(&session).await.body_save.last_ack.is_none());
    session.close().await.unwrap();
    client.close().await;
    source.close().await.unwrap();
    target.close().await.unwrap();
}

#[tokio::test]
async fn cancelled_body_ack_requires_identical_retry_even_after_delete_and_does_not_block_title() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let peer = Owner::open("sqlite::memory:").await.unwrap();
    let key = create(&owner, "aster", "document").await;
    edit(&owner, &key, "local-seed", "local seed").await;
    copy_metadata(&owner, &peer, &key).await;
    import_body(&peer, &key, body_entries(&owner, &key).await).await;
    edit(&peer, &key, "peer-seed", "peer seed").await;
    import_body(&owner, &key, body_entries(&peer, &key).await).await;
    peer.close().await.unwrap();
    let bridge = Bridge::new(owner.clone(), 82);
    let client = Client::port(bridge.caller.clone());
    let session = ItemDocumentSession::open_selected(client.clone(), key.clone())
        .await
        .unwrap();
    ready(&session).await;
    bridge.paused.store(true, Ordering::SeqCst);
    let writer = session.clone();
    let pending = tokio::spawn(async move {
        writer
            .save_body("uncertain".into(), "committed".into())
            .await
    });
    until(&session, |s| s.body_save.pending == 1).await;
    wait_committed(&owner, &key, "committed").await;
    let head = owner.item_body_get(key.clone()).await.unwrap().state.head;
    assert_eq!(
        session
            .save_body("busy".into(), "other".into())
            .await
            .unwrap_err()
            .code,
        "ResourceExhausted"
    );
    pending.abort();
    assert!(pending.await.unwrap_err().is_cancelled());
    bridge.unblock();
    let unknown = until(&session, |s| {
        s.body_save.pending == 0 && s.body_save.outcome == ItemDocumentUiOutcome::OutcomeUnknown
    })
    .await;
    assert_eq!(unknown.body_save.last_command_id, "uncertain");
    assert!(unknown.body_save.last_ack.is_none());
    let original = unknown.body_save.last_expected_version.clone().unwrap();
    let mut reversed = original.clone();
    assert_eq!(reversed.len(), 2);
    reversed.reverse();
    assert_eq!(
        session
            .save_body_expected("uncertain".into(), reversed, "committed".into())
            .await
            .unwrap_err()
            .code,
        "OutcomeUnknown"
    );
    until(&session, |s| {
        s.body
            .as_ref()
            .is_some_and(|v| v.text.as_deref() == Some("committed"))
    })
    .await;
    assert_eq!(
        current(&session).await.body_save.outcome,
        ItemDocumentUiOutcome::OutcomeUnknown
    );
    for (id, text) in [("new-id", "committed"), ("uncertain", "changed")] {
        assert_eq!(
            session
                .save_body(id.into(), text.into())
                .await
                .unwrap_err()
                .code,
            "OutcomeUnknown"
        );
    }
    let title = session
        .save_title("independent-title".into(), "still editable".into())
        .await
        .unwrap();
    assert!(title.receipt.durable && title.receipt.applied);
    assert_eq!(
        current(&session).await.body_save.last_expected_version,
        Some(original)
    );
    apply(
        &owner,
        &key,
        "delete",
        vec![ItemMutation::Delete {
            item: ItemRef::Id(key.item_id.clone()),
        }],
    )
    .await;
    until(&session, |s| {
        s.metadata.as_ref().is_some_and(|v| !v.item.summary.alive)
    })
    .await;
    assert_eq!(
        owner.item_body_get(key.clone()).await.unwrap().state.head,
        head,
        "unknown writes are never replayed automatically"
    );
    let receipt = session
        .save_body("uncertain".into(), "committed".into())
        .await
        .unwrap();
    assert!(receipt.receipt.duplicate);
    let resolved = current(&session).await;
    assert_eq!(
        resolved.body_save.outcome,
        ItemDocumentUiOutcome::Acknowledged
    );
    assert_eq!(resolved.title_save.last_ack.as_ref(), Some(&title.receipt));
    assert_eq!(
        owner.item_body_get(key.clone()).await.unwrap().state.head,
        head
    );
    assert_eq!(
        session
            .save_body("new-after-delete".into(), "no".into())
            .await
            .unwrap_err()
            .code,
        "NotFound"
    );
    session.close().await.unwrap();
    assert_eq!(bridge.caller.active_calls(), 0);
    assert_eq!(bridge.caller.active_watches(), 0);
    client.close().await;
    bridge.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn cancelled_title_ack_does_not_block_body_or_rebase_its_explicit_retry() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let key = create(&owner, "aster", "document").await;
    let bridge = Bridge::new(owner.clone(), 86);
    let client = Client::port(bridge.caller.clone());
    let session = ItemDocumentSession::open_selected(client.clone(), key.clone())
        .await
        .unwrap();
    let before = ready(&session).await;
    bridge.paused.store(true, Ordering::SeqCst);
    let writer = session.clone();
    let pending = tokio::spawn(async move {
        writer
            .save_title("uncertain-title".into(), "committed title".into())
            .await
    });
    until(&session, |s| s.title_save.pending == 1).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while owner
            .item_snapshot(get(&key))
            .await
            .unwrap()
            .item
            .summary
            .title
            != "committed title"
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        session
            .save_title("busy-title".into(), "other".into())
            .await
            .unwrap_err()
            .code,
        "ResourceExhausted"
    );
    pending.abort();
    assert!(pending.await.unwrap_err().is_cancelled());
    bridge.unblock();
    until(&session, |s| {
        s.title_save.pending == 0
            && s.title_save.outcome == ItemDocumentUiOutcome::OutcomeUnknown
            && s.metadata
                .as_ref()
                .is_some_and(|v| v.item.summary.title == "committed title")
    })
    .await;
    assert_eq!(
        session
            .save_title("new-title".into(), "no".into())
            .await
            .unwrap_err()
            .code,
        "OutcomeUnknown"
    );
    assert_eq!(
        session
            .save_title("uncertain-title".into(), "changed".into())
            .await
            .unwrap_err()
            .code,
        "OutcomeUnknown"
    );
    let body = session
        .save_body("independent-body".into(), "body while title unknown".into())
        .await
        .unwrap();
    assert!(body.receipt.durable && body.receipt.applied);
    let state = current(&session).await;
    assert_eq!(
        state.title_save.outcome,
        ItemDocumentUiOutcome::OutcomeUnknown
    );
    assert_eq!(
        state.title_save.last_expected_version,
        Some(before.metadata.unwrap().state.applied_version)
    );
    let title = session
        .save_title("uncertain-title".into(), "committed title".into())
        .await
        .unwrap();
    assert!(title.receipt.duplicate);
    let state = current(&session).await;
    assert_eq!(
        state.title_save.outcome,
        ItemDocumentUiOutcome::Acknowledged
    );
    assert_eq!(state.body_save.last_ack.as_ref(), Some(&body.receipt));
    session.close().await.unwrap();
    client.close().await;
    bridge.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn parent_client_close_drains_both_pending_saves_and_stops_recovery() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let key = create(&owner, "aster", "document").await;
    let bridge = Bridge::new(owner.clone(), 83);
    let client = Client::port(bridge.caller.clone());
    let session = ItemDocumentSession::open_selected(client.clone(), key.clone())
        .await
        .unwrap();
    ready(&session).await;
    bridge.paused.store(true, Ordering::SeqCst);
    let body_writer = session.clone();
    let title_writer = session.clone();
    let body = tokio::spawn(async move {
        body_writer
            .save_body("closing-body".into(), "saved".into())
            .await
    });
    let title = tokio::spawn(async move {
        title_writer
            .save_title("closing-title".into(), "saved title".into())
            .await
    });
    until(&session, |s| {
        s.body_save.pending == 1 && s.title_save.pending == 1
    })
    .await;
    wait_committed(&owner, &key, "saved").await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while owner
            .item_snapshot(get(&key))
            .await
            .unwrap()
            .item
            .summary
            .title
            != "saved title"
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let lifetime = client.lifetime();
    let closing_client = client.clone();
    let closing = tokio::spawn(async move { closing_client.close().await });
    lifetime.cancelled().await;
    bridge.unblock();
    assert!(
        tokio::time::timeout(Duration::from_secs(5), closing)
            .await
            .unwrap()
            .unwrap()
    );
    let closed = until(&session, |s| s.phase == UiPhase::Closed).await;
    assert_eq!(body.await.unwrap().unwrap_err().code, "OutcomeUnknown");
    assert_eq!(title.await.unwrap().unwrap_err().code, "OutcomeUnknown");
    for save in [&closed.body_save, &closed.title_save] {
        assert_eq!(save.pending, 0);
        assert_eq!(save.outcome, ItemDocumentUiOutcome::OutcomeUnknown);
    }
    assert_eq!(closed.body_save.last_command_id, "closing-body");
    assert_eq!(closed.title_save.last_command_id, "closing-title");
    assert_eq!(client.stats.calls.load(Ordering::Relaxed), 0);
    assert_eq!(client.stats.watches.load(Ordering::Relaxed), 0);
    assert_eq!(owner.stats.watches.load(Ordering::Relaxed), 0);
    assert_eq!(bridge.caller.active_calls(), 0);
    assert_eq!(bridge.caller.active_watches(), 0);
    let sent = bridge.caller.stats.sent.load(Ordering::Relaxed);
    session.close().await.unwrap();
    assert_eq!(current(&session).await.sequence, closed.sequence);
    assert_eq!(bridge.caller.stats.sent.load(Ordering::Relaxed), sent);
    assert_eq!(
        session
            .save_body("late".into(), String::new())
            .await
            .unwrap_err()
            .code,
        "Closed"
    );
    assert_eq!(
        session
            .save_title("late".into(), String::new())
            .await
            .unwrap_err()
            .code,
        "Closed"
    );
    assert_eq!(
        owner.item_body_get(key).await.unwrap().text.as_deref(),
        Some("saved")
    );
    session.close().await.unwrap();
    bridge.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn independent_queues_reject_the_ninth_request_and_close_skips_queued_writes() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let key = create(&owner, "aster", "document").await;
    let client = Client::direct(owner.clone());
    let session = ItemDocumentSession::open_selected(client.clone(), key.clone())
        .await
        .unwrap();
    let before = ready(&session).await;
    let mut bodies = Vec::new();
    let mut titles = Vec::new();
    // Poll without yielding this current-thread executor: commands enter the real queues but the
    // actor cannot consume them yet. Queue limits must not depend on unbounded waiting senders.
    for i in 0..8 {
        let mut body =
            Box::pin(session.save_body(format!("queued-body-{i}"), "not written".into()));
        assert!(body.as_mut().now_or_never().is_none());
        bodies.push(body);
        let mut title =
            Box::pin(session.save_title(format!("queued-title-{i}"), "not written".into()));
        assert!(title.as_mut().now_or_never().is_none());
        titles.push(title);
    }
    assert_eq!(
        session
            .save_body("overflow-body".into(), String::new())
            .now_or_never()
            .unwrap()
            .unwrap_err()
            .code,
        "ResourceExhausted"
    );
    assert_eq!(
        session
            .save_title("overflow-title".into(), String::new())
            .now_or_never()
            .unwrap()
            .unwrap_err()
            .code,
        "ResourceExhausted"
    );
    drop(bodies);
    drop(titles);
    session.close().await.unwrap();
    assert_eq!(
        owner.item_body_get(key.clone()).await.unwrap(),
        before.body.unwrap()
    );
    assert_eq!(
        owner.item_snapshot(get(&key)).await.unwrap(),
        before.metadata.unwrap()
    );
    assert_eq!(owner.stats.watches.load(Ordering::Relaxed), 0);
    client.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn owned_native_stream_does_not_keep_dropped_session_alive() {
    fn assert_send_static<T: futures::Stream<Item = ItemDocumentUiState> + Send + 'static>(_: &T) {}
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let key = create(&owner, "aster", "document").await;
    let client = Client::direct(owner.clone());
    let session = ItemDocumentSession::open_selected(client.clone(), key.clone())
        .await
        .unwrap();
    ready(&session).await;
    let mut states = session.states();
    assert_send_static(&states);
    drop(session);
    tokio::time::timeout(Duration::from_secs(5), async {
        while states.next().await.expect("must publish Closed").phase != UiPhase::Closed {}
        assert!(states.next().await.is_none());
    })
    .await
    .unwrap();
    assert!(!client.lifetime().is_cancelled());
    assert_eq!(client.stats.watches.load(Ordering::Relaxed), 0);
    assert_eq!(owner.stats.watches.load(Ordering::Relaxed), 0);
    assert!(
        owner
            .item_body_get(key.clone())
            .await
            .unwrap()
            .state
            .selected
    );
    let sibling = ItemDocumentSession::open_selected(client.clone(), key)
        .await
        .unwrap();
    ready(&sibling).await;
    sibling
        .save_body("after-drop".into(), "still editable".into())
        .await
        .unwrap();
    sibling.close().await.unwrap();
    client.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn invalid_or_folder_keys_are_rejected_before_creating_watches() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let key = create(&owner, "aster", "document").await;
    let client = Client::direct(owner.clone());
    let mut invalid = key.clone();
    invalid.item_id = "bad\0key".into();
    assert_eq!(
        ItemDocumentSession::open_selected(client.clone(), invalid)
            .await
            .err()
            .unwrap()
            .code,
        "InvalidArgument"
    );
    let folder = apply(
        &owner,
        &key,
        "folder",
        vec![ItemMutation::Create {
            temp_id: "folder".into(),
            kind: ItemContentKind::Metadata,
            types: vec![DIRECTORY_TYPE.into()],
            title: "folder".into(),
            properties: Default::default(),
            file: None,
        }],
    )
    .await;
    let folder = ItemBodyKey {
        space: key.space,
        item_id: folder.created_items["folder"].clone(),
    };
    assert_eq!(
        ItemDocumentSession::open_selected(client.clone(), folder)
            .await
            .err()
            .unwrap()
            .code,
        "InvalidArgument"
    );
    assert_eq!(client.stats.watches.load(Ordering::Relaxed), 0);
    client.close().await;
    owner.close().await.unwrap();
}

#[test]
fn item_preconditions_and_access_errors_are_not_reported_as_closed_or_internal() {
    assert_eq!(
        UiError::from(weft_core::ConnectError::failed_precondition(
            "body not ready"
        ))
        .code,
        "FailedPrecondition"
    );
    assert_eq!(
        UiError::from(weft_core::ConnectError::not_found("item not found")).code,
        "NotFound"
    );
    assert_eq!(
        UiError::from(weft_core::ConnectError::permission_denied(
            "local endpoint required"
        ))
        .code,
        "PermissionDenied"
    );
}

async fn two_watches(bridge: &Bridge, owner: &Owner) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while bridge.server.active_watches() != 2
            || owner.stats.watches.load(Ordering::Relaxed) != 2
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn silent_port_watches_clean_up_and_recover_without_replaying_either_save() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let key = create(&owner, "aster", "document").await;
    let bridge = Bridge::new(owner.clone(), 84);
    let client = Client::port(bridge.caller.clone());
    let session = ItemDocumentSession::open_selected(client.clone(), key.clone())
        .await
        .unwrap();
    ready(&session).await;
    session
        .save_title("title-seed".into(), "seed title".into())
        .await
        .unwrap();
    session
        .save_body("body-seed".into(), "seed".into())
        .await
        .unwrap();
    until(&session, |s| {
        s.metadata
            .as_ref()
            .is_some_and(|v| v.item.summary.title == "seed title")
    })
    .await;
    two_watches(&bridge, &owner).await;
    let before = current(&session).await;
    bridge.paused.store(true, Ordering::SeqCst);
    let edited = edit(&owner, &key, "other-editor", "changed-during-blackhole").await;
    let committed_head = edited.snapshot.state.head;
    let server = bridge.server.clone();
    let caller = bridge.caller.clone();
    let stats = client.stats.clone();
    let paused = bridge.paused.clone();
    let resume = bridge.resume.clone();
    let restore = tokio::spawn(async move {
        tokio::time::timeout(Duration::from_secs(10), async {
            // The port's own idle deadline is shorter than the watch heartbeat deadline.
            while !server.wait_idle().await {
                assert!(!server.stats.closed.load(Ordering::Relaxed));
            }
        })
        .await
        .expect("silent watches must be cancelled after their idle deadlines");
        assert_eq!(stats.watches.load(Ordering::Relaxed), 0);
        assert_eq!(
            caller.active_watches(),
            2,
            "both subscriptions still await protocol cancellation ACKs"
        );
        assert_eq!(
            server.active_calls(),
            0,
            "a retired subscription must clean up before restarting"
        );
        paused.store(false, Ordering::SeqCst);
        resume.notify_waiters();
    });
    let reconnecting = tokio::time::timeout(Duration::from_secs(12), async {
        let mut states = session.states();
        while let Some(state) = states.next().await {
            if state.phase == UiPhase::Reconnecting {
                return state;
            }
        }
        panic!("state stream ended before reconnecting");
    })
    .await
    .expect("a silent stream must stop showing Ready");
    assert_eq!(reconnecting.error.as_ref().unwrap().code, "Unavailable");
    assert_eq!(reconnecting.body_save.outcome, before.body_save.outcome);
    assert_eq!(reconnecting.title_save.outcome, before.title_save.outcome);
    restore.await.unwrap();
    let recovered = until(&session, |s| {
        s.phase == UiPhase::Ready
            && s.body
                .as_ref()
                .is_some_and(|v| v.text.as_deref() == Some("changed-during-blackhole"))
    })
    .await;
    assert!(recovered.error.is_none());
    for (actual, expected) in [
        (&recovered.body_save, &before.body_save),
        (&recovered.title_save, &before.title_save),
    ] {
        assert_eq!(actual.last_command_id, expected.last_command_id);
        assert_eq!(actual.outcome, ItemDocumentUiOutcome::Acknowledged);
        assert_eq!(actual.last_ack, expected.last_ack);
        assert!(
            !actual.last_ack.as_ref().unwrap().duplicate,
            "watch recovery must never replay a write"
        );
    }
    assert_eq!(
        owner.item_body_get(key).await.unwrap().state.head,
        committed_head
    );
    two_watches(&bridge, &owner).await;
    assert_eq!(bridge.caller.active_watches(), 2);
    session.close().await.unwrap();
    assert_eq!(bridge.caller.active_calls(), 0);
    assert_eq!(bridge.server.active_calls(), 0);
    assert_eq!(owner.stats.watches.load(Ordering::Relaxed), 0);
    client.close().await;
    bridge.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn unchanged_head_heartbeats_keep_both_watches_ready_past_idle_deadline() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let key = create(&owner, "aster", "document").await;
    let bridge = Bridge::new(owner.clone(), 85);
    let client = Client::port(bridge.caller.clone());
    let session = ItemDocumentSession::open_selected(client.clone(), key)
        .await
        .unwrap();
    ready(&session).await;
    two_watches(&bridge, &owner).await;
    let mut states = session.states();
    let initial = states.next().await.unwrap();
    let mut display = session.changes();
    assert_eq!(display.next().await.unwrap().body, initial.body);
    let mut sequence = initial.sequence;
    let started = std::time::Instant::now();
    // Two observers can publish together. Measure real elapsed time rather than counting a
    // fixed number of aggregate states that might span less than the six-second deadline.
    while started.elapsed() < Duration::from_secs(8) {
        let state = tokio::time::timeout(Duration::from_secs(4), states.next())
            .await
            .expect("core must send unchanged heartbeats")
            .unwrap();
        assert!(state.sequence > sequence);
        sequence = state.sequence;
        assert_eq!(state.phase, UiPhase::Ready);
        assert!(state.error.is_none());
        assert_eq!(state.body, initial.body);
        assert_eq!(state.metadata, initial.metadata);
        assert_eq!(state.body_save.outcome, ItemDocumentUiOutcome::Idle);
        assert_eq!(state.title_save.outcome, ItemDocumentUiOutcome::Idle);
        assert!(
            display.next().now_or_never().is_none(),
            "unchanged heartbeat copied to display"
        );
    }
    tokio::time::timeout(Duration::from_secs(2), session.close())
        .await
        .expect("close must not wait for a heartbeat")
        .unwrap();
    assert_eq!(states.next().await.unwrap().phase, UiPhase::Closed);
    assert!(states.next().await.is_none());
    assert_eq!(display.next().await.unwrap().phase, UiPhase::Closed);
    assert!(display.next().await.is_none());
    assert_eq!(bridge.caller.active_calls(), 0);
    assert_eq!(bridge.server.active_calls(), 0);
    assert_eq!(client.stats.watches.load(Ordering::Relaxed), 0);
    client.close().await;
    bridge.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn observing_does_not_select_or_initialize_a_body_and_selected_open_is_explicit() {
    let source = Owner::open("sqlite::memory:").await.unwrap();
    let target = Owner::open("sqlite::memory:").await.unwrap();
    let key = create(&source, "aster", "document").await;
    let client = Client::direct(target.clone());
    assert_eq!(
        ItemDocumentSession::open(client.clone(), key.clone())
            .await
            .err()
            .unwrap()
            .code,
        "NotFound"
    );
    copy_metadata(&source, &target, &key).await;
    let before = target.item_body_get(key.clone()).await.unwrap();
    assert_eq!(before.state.availability, ItemBodyAvailability::NotLoaded);
    let observer = ItemDocumentSession::open(client.clone(), key.clone())
        .await
        .unwrap();
    assert_eq!(ready(&observer).await.body.as_ref(), Some(&before));
    assert_eq!(target.item_body_get(key.clone()).await.unwrap(), before);
    assert_eq!(
        observer
            .save_body("unloaded".into(), "no".into())
            .await
            .unwrap_err()
            .code,
        "FailedPrecondition"
    );
    observer.close().await.unwrap();
    assert_eq!(target.item_body_get(key.clone()).await.unwrap(), before);

    let selected = ItemDocumentSession::open_selected(client.clone(), key.clone())
        .await
        .unwrap();
    let loading = ready(&selected).await.body.unwrap();
    assert!(loading.state.selected);
    assert_eq!(
        loading.state.availability,
        ItemBodyAvailability::AwaitingInitialization
    );
    assert!(loading.text.is_none());
    selected.close().await.unwrap();
    assert!(
        target
            .item_body_get(key.clone())
            .await
            .unwrap()
            .state
            .selected
    );
    import_body(&target, &key, body_entries(&source, &key).await).await;
    let reopened = ItemDocumentSession::open(client.clone(), key.clone())
        .await
        .unwrap();
    let body = ready(&reopened).await.body.unwrap();
    assert!(
        body.state.selected,
        "observation must preserve an existing selection too"
    );
    assert_eq!(body.text.as_deref(), Some(""));
    reopened.close().await.unwrap();
    client.close().await;
    source.close().await.unwrap();
    target.close().await.unwrap();
}

#[tokio::test]
async fn remote_http_and_port_proxy_open_without_selecting_and_reject_explicit_selection() {
    use tokio::net::TcpListener;
    use weft_core::{
        CancellationToken,
        lan::{self, AccessConfig},
    };

    const TOKEN: &str = "item-document-ui-remote-token-0123456789";
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let key = create(&owner, "aster", "document").await;
    let before = owner.item_body_get(key.clone()).await.unwrap();
    assert!(!before.state.selected);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let stop = CancellationToken::new();
    // The authenticated HTTP endpoint has the same local-only operation boundary as HTTPS.
    let serving = tokio::spawn(lan::serve_ssh_loopback(
        listener,
        owner.clone(),
        std::sync::Arc::new(|_, _| Ok(())),
        stop.clone(),
        AccessConfig::new(TOKEN).unwrap(),
    ));
    let remote = Client::authenticated_loopback(&url, TOKEN).unwrap();
    let bridge = Bridge::proxy(remote.clone(), 87);
    let routed = Client::port(bridge.caller.clone());
    for client in [&remote, &routed] {
        let error = ItemDocumentSession::open_selected(client.clone(), key.clone())
            .await
            .err()
            .unwrap();
        assert_eq!(
            error.code, "PermissionDenied",
            "selection must not fall back to observation after access denial"
        );
    }
    assert_eq!(owner.item_body_get(key.clone()).await.unwrap(), before);
    assert_eq!(owner.stats.watches.load(Ordering::Relaxed), 0);
    let direct_session = ItemDocumentSession::open(remote.clone(), key.clone())
        .await
        .unwrap();
    let routed_session = ItemDocumentSession::open(routed.clone(), key.clone())
        .await
        .unwrap();
    for session in [&direct_session, &routed_session] {
        assert_eq!(ready(session).await.body.as_ref(), Some(&before));
    }
    assert_eq!(owner.item_body_get(key.clone()).await.unwrap(), before);
    let title = direct_session
        .save_title("remote-title".into(), "remote title".into())
        .await
        .unwrap();
    let body = routed_session
        .save_body("remote-body".into(), "remote body".into())
        .await
        .unwrap();
    assert!(title.receipt.durable && title.receipt.applied);
    assert!(body.receipt.durable && body.receipt.applied);
    for session in [&direct_session, &routed_session] {
        until(session, |s| {
            s.metadata
                .as_ref()
                .is_some_and(|v| v.item.summary.title == "remote title")
                && s.body
                    .as_ref()
                    .is_some_and(|v| v.text.as_deref() == Some("remote body"))
        })
        .await;
    }
    assert_eq!(
        current(&direct_session).await.body_save.outcome,
        ItemDocumentUiOutcome::Idle
    );
    assert_eq!(
        current(&routed_session).await.title_save.outcome,
        ItemDocumentUiOutcome::Idle
    );
    direct_session.close().await.unwrap();
    routed_session.close().await.unwrap();
    assert_eq!(bridge.caller.active_calls(), 0);
    assert_eq!(bridge.caller.active_watches(), 0);
    routed.close().await;
    bridge.close().await;
    remote.close().await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while owner.stats.watches.load(Ordering::Relaxed) != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("remote session cleanup must finish before server shutdown");
    stop.cancel();
    tokio::time::timeout(Duration::from_secs(5), serving)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(owner.stats.watches.load(Ordering::Relaxed), 0);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn lost_port_receipt_survives_child_and_database_reopen_only_on_original_target() {
    use weft_ui::documents::ItemDocumentWorkspace;
    let dir = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", dir.path().join("documents.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let key = create(&owner, "notes", "draft").await;
    let bridge = Bridge::new(owner.clone(), 170);
    let client = Client::port(bridge.caller.clone());
    let parent = ItemDocumentWorkspace::default();
    parent.attach(&client, "original").unwrap();
    let first = ItemDocumentSession::open_selected(client.clone(), key.clone())
        .await
        .unwrap();
    let before = ready(&first).await.body.unwrap();
    bridge.paused.store(true, Ordering::SeqCst);
    let writer = first.clone();
    let save = tokio::spawn(async move {
        writer
            .save_body("body-original".into(), "stored".into())
            .await
    });
    until(&first, |s| s.body_save.pending == 1).await;
    wait_committed(&owner, &key, "stored").await;
    let committed = owner.item_body_get(key.clone()).await.unwrap();
    bridge.caller.peer_lost();
    bridge.server.peer_lost();
    assert_eq!(save.await.unwrap().unwrap_err().code, "OutcomeUnknown");
    assert_eq!(first.close().await.unwrap_err().code, "Unavailable");
    assert_eq!(
        current(&first).await.body_save.outcome,
        ItemDocumentUiOutcome::OutcomeUnknown
    );
    client.close().await;
    bridge.close().await;
    owner.close().await.unwrap();

    let owner = Owner::open(&db).await.unwrap();
    let other = Client::direct(owner.clone());
    parent.attach(&other, "other-target").unwrap();
    let unrelated = ItemDocumentSession::open(other.clone(), key.clone())
        .await
        .unwrap();
    assert!(!ready(&unrelated).await.body_save.can_retry);
    assert_eq!(
        unrelated.retry_body().await.unwrap_err().code,
        "FailedPrecondition"
    );
    unrelated.close().await.unwrap();
    other.close().await;
    let replica = Owner::open("sqlite::memory:").await.unwrap();
    copy_metadata(&owner, &replica, &key).await;
    let other = Client::direct(replica.clone());
    parent.attach(&other, "original").unwrap();
    let unrelated = ItemDocumentSession::open(other.clone(), key.clone())
        .await
        .unwrap();
    assert!(!ready(&unrelated).await.body_save.can_retry);
    assert_eq!(
        unrelated.retry_body().await.unwrap_err().code,
        "FailedPrecondition"
    );
    unrelated.close().await.unwrap();
    other.close().await;
    replica.close().await.unwrap();

    let bridge = Bridge::new(owner.clone(), 171);
    let client = Client::port(bridge.caller.clone());
    parent.attach(&client, "original").unwrap();
    let second = ItemDocumentSession::open(client.clone(), key.clone())
        .await
        .unwrap();
    let saved = ready(&second).await;
    assert_eq!(saved.body, Some(committed.clone()));
    assert!(saved.body_save.can_retry && !saved.body_save.can_edit);
    assert!(saved.title_save.can_edit && !saved.title_save.can_retry);
    assert_eq!(
        saved.body_save.last_expected_version,
        Some(before.state.applied_version)
    );
    assert_eq!(
        second.retry_title().await.unwrap_err().code,
        "FailedPrecondition"
    );
    assert_eq!(
        second
            .save_draft(
                weft_ui::documents::DocumentField::Body,
                saved.body_save.last_expected_version.clone().unwrap(),
                "stored".into(),
                "new-control".into(),
            )
            .await
            .unwrap_err()
            .code,
        "OutcomeUnknown"
    );
    assert_eq!(
        second
            .save_body("body-original".into(), "changed draft".into())
            .await
            .unwrap_err()
            .code,
        "OutcomeUnknown"
    );
    assert_eq!(
        second
            .save_body("other".into(), "stored".into())
            .await
            .unwrap_err()
            .code,
        "OutcomeUnknown"
    );
    let sibling = ItemDocumentSession::open(client.clone(), key.clone())
        .await
        .unwrap();
    assert!(ready(&sibling).await.body_save.can_retry);
    let title = second
        .save_title("title".into(), "allowed".into())
        .await
        .unwrap();
    assert!(title.receipt.durable && title.receipt.applied);
    assert_eq!(owner.item_body_get(key.clone()).await.unwrap(), committed);
    let ack = second.retry_body().await.unwrap();
    assert!(ack.receipt.duplicate && ack.receipt.durable && ack.receipt.applied);
    assert_ne!(ack.receipt.batch_id, "body-original");
    assert_eq!(ack.snapshot, committed);
    let confirmed = current(&second).await;
    assert!(confirmed.body_save.can_edit && !confirmed.body_save.can_retry);
    assert_eq!(confirmed.body_save.last_ack, Some(ack.receipt));
    assert_eq!(confirmed.title_save.last_ack, Some(title.receipt));
    let other = until(&sibling, |s| s.body_save.can_edit).await;
    assert_eq!(other.body_save.outcome, ItemDocumentUiOutcome::Idle);
    assert!(other.title_save.last_ack.is_none() && other.body_save.last_ack.is_none());
    second.close().await.unwrap();
    assert_eq!(current(&sibling).await.phase, UiPhase::Ready);
    assert!(client.close().await);
    assert_eq!(current(&sibling).await.phase, UiPhase::Closed);
    assert_eq!(bridge.caller.active_watches(), 0);
    assert_eq!(owner.item_body_get(key).await.unwrap(), committed);
    bridge.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn live_metrics_are_opt_in_bounded_and_independent_of_subscribers() {
    use weft_ui::documents::DocumentField;
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let key = create(&owner, "notes", "metrics").await;
    let client = Client::direct(owner.clone());
    let session = ItemDocumentSession::open(client.clone(), key)
        .await
        .unwrap();
    ready(&session).await;
    session
        .save_body("disabled".into(), "seed".into())
        .await
        .unwrap();
    assert!(session.drain_metrics().events.is_empty());
    session.set_metrics_enabled(true);
    for subscribers in [0, 2] {
        let mut readers = (0..subscribers)
            .map(|_| session.states())
            .collect::<Vec<_>>();
        for reader in &mut readers {
            reader.next().await.unwrap();
        }
        for i in 0..67 {
            let command = format!("synthetic-{subscribers}-{i}");
            let saved = session
                .save_body(command.clone(), command.clone())
                .await
                .unwrap();
            for reader in &mut readers {
                let state = reader.next().await.unwrap();
                assert_eq!(state.body_save.last_command_id, command);
                assert_eq!(state.body_save.last_ack.as_ref(), Some(&saved.receipt));
            }
        }
        assert_eq!(
            session
                .save_body(String::new(), "invalid".into())
                .await
                .unwrap_err()
                .code,
            "InvalidArgument"
        );
        let batch = session.drain_metrics();
        assert_eq!((batch.events.len(), batch.dropped), (64, 3));
        assert!(
            batch
                .events
                .iter()
                .all(|event| event.field == DocumentField::Body
                    && event.outcome == ItemDocumentUiOutcome::Acknowledged)
        );
        assert!(session.drain_metrics().events.is_empty());
    }
    session
        .save_body("revoking".into(), "before".into())
        .await
        .unwrap();
    session.set_metrics_enabled(false);
    session
        .save_body("revoked".into(), "after".into())
        .await
        .unwrap();
    session.set_metrics_enabled(true);
    let empty = session.drain_metrics();
    assert_eq!((empty.events.len(), empty.dropped), (0, 0));
    session
        .save_body("closing".into(), "closed".into())
        .await
        .unwrap();
    session.close().await.unwrap();
    assert!(session.drain_metrics().events.is_empty());
    client.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn ui_drafts_reuse_their_rust_command_only_for_the_same_field_version_and_content() {
    use weft_ui::documents::DocumentField::*;
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let key = create(&owner, "notes", "ui").await;
    let client = Client::direct(owner.clone());
    let session = ItemDocumentSession::open(client.clone(), key.clone())
        .await
        .unwrap();
    let initial = ready(&session).await;
    let title = initial.metadata.unwrap().state.applied_version;
    let body = initial.body.unwrap().state.applied_version;
    let save = async |attempt: u32| {
        let (a, b) = tokio::join!(
            session.save_draft(
                Title,
                title.clone(),
                "title".into(),
                format!("title-{attempt}")
            ),
            session.save_draft(Body, body.clone(), "body".into(), format!("body-{attempt}"))
        );
        a.unwrap();
        b.unwrap();
        current(&session).await
    };
    let first = save(1).await;
    let again = save(2).await;
    assert_eq!(first.title_save.last_draft_id.as_deref(), Some("title-1"));
    assert_eq!(again.title_save.last_draft_id.as_deref(), Some("title-2"));
    assert_eq!(first.body_save.last_draft_id.as_deref(), Some("body-1"));
    assert_eq!(again.body_save.last_draft_id.as_deref(), Some("body-2"));
    assert_ne!(
        first.title_save.last_command_id,
        first.body_save.last_command_id
    );
    for (a, b) in [
        (first.title_save, again.title_save),
        (first.body_save.clone(), again.body_save),
    ] {
        assert_eq!(
            uuid::Uuid::parse_str(&a.last_command_id)
                .unwrap()
                .get_version_num(),
            7
        );
        assert_eq!(a.last_command_id, b.last_command_id);
        assert!(!a.last_ack.unwrap().duplicate && b.last_ack.unwrap().duplicate);
    }
    let err = session
        .save_draft(Body, body, "changed".into(), "input-change".into())
        .await
        .unwrap_err();
    assert_eq!(err.code, "Conflict");
    let failed = current(&session).await;
    assert_ne!(
        failed.body_save.last_command_id,
        first.body_save.last_command_id
    );
    session
        .save_draft(
            Body,
            first.body.unwrap().state.applied_version,
            "changed".into(),
            "next-input".into(),
        )
        .await
        .unwrap();
    let final_state = current(&session).await;
    assert_ne!(
        final_state.body_save.last_command_id,
        failed.body_save.last_command_id
    );
    assert_eq!(
        owner.item_body_get(key).await.unwrap().text.as_deref(),
        Some("changed")
    );
    session.close().await.unwrap();
    client.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn recover_deleted_document_only_while_the_original_receipt_is_unknown() {
    use weft_ui::documents::ItemDocumentWorkspace;
    let dir = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", dir.path().join("receipts.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let key = create(&owner, "notes", "draft").await;
    let parent = ItemDocumentWorkspace::default();
    let bridge = Bridge::new(owner.clone(), 177);
    let client = Client::port(bridge.caller.clone());
    parent.attach(&client, "original").unwrap();
    let first = ItemDocumentSession::open_selected(client.clone(), key.clone())
        .await
        .unwrap();
    ready(&first).await;
    bridge.paused.store(true, Ordering::SeqCst);
    let writer = first.clone();
    let pending = tokio::spawn(async move {
        writer
            .save_body("body-original".into(), "stored".into())
            .await
    });
    wait_committed(&owner, &key, "stored").await;
    let committed = owner.item_body_get(key.clone()).await.unwrap();
    bridge.caller.peer_lost();
    bridge.server.peer_lost();
    assert_eq!(pending.await.unwrap().unwrap_err().code, "OutcomeUnknown");
    assert_eq!(first.close().await.unwrap_err().code, "Unavailable");
    client.close().await;
    bridge.close().await;
    apply(
        &owner,
        &key,
        "delete",
        vec![ItemMutation::Delete {
            item: ItemRef::Id(key.item_id.clone()),
        }],
    )
    .await;
    owner.close().await.unwrap();

    let owner = Owner::open(&db).await.unwrap();
    let other = Client::direct(owner.clone());
    parent.attach(&other, "other").unwrap();
    assert_eq!(
        ItemDocumentSession::open(other.clone(), key.clone())
            .await
            .err()
            .unwrap()
            .code,
        "NotFound"
    );
    other.close().await;
    let client = Client::direct(owner.clone());
    parent.attach(&client, "original").unwrap();
    let recovery = ItemDocumentSession::open_selected(client.clone(), key.clone())
        .await
        .unwrap();
    let state = until(&recovery, |s| s.body_save.can_retry).await;
    assert!(!state.body_save.can_edit && !state.title_save.can_edit);
    assert_eq!(state.body_save.last_command_id, "body-original");
    assert_eq!(
        recovery
            .save_title("new".into(), "no".into())
            .await
            .unwrap_err()
            .code,
        "NotFound"
    );
    assert_eq!(
        recovery
            .save_body("other".into(), "no".into())
            .await
            .unwrap_err()
            .code,
        "OutcomeUnknown"
    );
    let receipt = recovery.retry_body().await.unwrap().receipt;
    assert!(receipt.duplicate && receipt.applied && receipt.durable);
    assert_eq!(
        owner.item_body_get(key.clone()).await.unwrap().state.head,
        committed.state.head
    );
    assert!(!current(&recovery).await.body_save.can_retry);
    recovery.close().await.unwrap();
    assert_eq!(
        ItemDocumentSession::open(client.clone(), key.clone())
            .await
            .err()
            .unwrap()
            .code,
        "NotFound"
    );
    client.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn lost_cancellation_ack_is_retained_by_close_without_overwriting_a_write() {
    use weft_ui::documents::ItemDocumentWorkspace;
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let key = create(&owner, "notes", "draft").await;
    let parent = ItemDocumentWorkspace::default();
    let bridge = Bridge::new(owner.clone(), 178);
    let client = Client::port(bridge.caller.clone());
    parent.attach(&client, "original").unwrap();
    let first = ItemDocumentSession::open_selected(client.clone(), key.clone())
        .await
        .unwrap();
    ready(&first).await;
    tokio::time::timeout(Duration::from_secs(4), async {
        while bridge.server.active_watches() != 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    bridge.paused.store(true, Ordering::SeqCst);
    let writer = first.clone();
    let pending = tokio::spawn(async move {
        writer
            .save_body("body-cancel".into(), "stored".into())
            .await
    });
    wait_committed(&owner, &key, "stored").await;
    let mut closing = Box::pin(first.close());
    assert!(futures::poll!(&mut closing).is_pending());
    tokio::time::timeout(Duration::from_secs(4), async {
        while bridge.server.active_calls() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(bridge.caller.active_calls(), 3);
    assert!(futures::poll!(&mut closing).is_pending());
    bridge.caller.peer_lost();
    bridge.server.peer_lost();
    let error = closing.await.unwrap_err();
    assert_eq!(error.code, "Unavailable");
    assert_eq!(first.close().await.unwrap_err(), error);
    assert_eq!(pending.await.unwrap().unwrap_err().code, "OutcomeUnknown");
    let state = current(&first).await;
    assert_eq!(state.phase, UiPhase::Closed);
    assert_eq!(
        state.body_save.outcome,
        ItemDocumentUiOutcome::OutcomeUnknown
    );
    assert_eq!(bridge.caller.active_calls(), 0);
    client.close().await;
    bridge.close().await;
    let next = Client::direct(owner.clone());
    parent.attach(&next, "original").unwrap();
    let second = ItemDocumentSession::open(next.clone(), key).await.unwrap();
    assert_eq!(
        ready(&second).await.body_save.last_command_id,
        "body-cancel"
    );
    assert!(second.retry_body().await.unwrap().receipt.duplicate);
    second.close().await.unwrap();
    next.close().await;
    owner.close().await.unwrap();
}
