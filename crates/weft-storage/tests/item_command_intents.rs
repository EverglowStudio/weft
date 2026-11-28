#![cfg(not(target_arch = "wasm32"))]
use weft_storage::{Store, items::*};

fn query(id: &str) -> QueryItemIntent {
    QueryItemIntent {
        space: ItemSpaceKey {
            app_id: "intent-test".into(),
            workspace_id: "one".into(),
        },
        command_id: id.into(),
        intent: ItemCommandIntent {
            operation: "bind".into(),
            content_digest: [17; 32],
        },
    }
}

fn plan(
    query: &QueryItemIntent,
    mutations: Vec<ItemMutation>,
    outcome: Vec<u8>,
) -> ApplyItemIntent {
    ApplyItemIntent {
        command: ApplyItems {
            space: query.space.clone(),
            command_id: query.command_id.clone(),
            expected_version: Some(vec![]),
            mutations,
        },
        intent: query.intent.clone(),
        outcome,
    }
}

fn create(title: &str) -> ItemMutation {
    ItemMutation::Create {
        temp_id: "result".into(),
        kind: ItemContentKind::Metadata,
        types: vec![],
        title: title.into(),
        properties: Default::default(),
        file: None,
    }
}

#[tokio::test]
async fn item_intent_read_only_miss_and_durable_noop_replay_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("items.db");
    let url = format!("sqlite:{}", path.display());
    let writer = Store::open(&url).await.unwrap();
    let read_only_url = format!("{url}?mode=ro");
    let reader = Store::open_existing(&read_only_url).await.unwrap();
    let q = query("bind");
    assert_eq!(reader.item_replay_intent(&q).await.unwrap(), None);
    let initial = writer
        .item_mutate(&q.space, "seed", None, &[create("existing")])
        .await
        .unwrap();
    assert_eq!(
        writer
            .item_mutate(&q.space, "seed", Some(&[]), &[create("existing")])
            .await,
        Err(ItemError::Conflict)
    );
    let outcome = initial.created_items["result"].as_bytes().to_vec();
    let mut bind = plan(&q, vec![], outcome.clone());
    assert_eq!(
        writer.item_apply_intent(&bind).await,
        Err(ItemError::StaleVersion)
    );
    assert_eq!(reader.item_replay_intent(&q).await.unwrap(), None);
    bind.command.expected_version = Some(initial.state.applied_version.clone());
    let bound = writer.item_apply_intent(&bind).await.unwrap();
    assert_eq!(bound.mutation.state, initial.state);
    assert_eq!(bound.mutation.receipt.sequence, 0);
    assert!(bound.mutation.receipt.durable && bound.mutation.receipt.applied);
    assert!(!bound.mutation.receipt.duplicate);
    assert_eq!(bound.outcome, outcome);
    let later = writer
        .item_mutate(&q.space, "advance", None, &[create("unrelated")])
        .await
        .unwrap();
    writer.close().await.unwrap();
    reader.close().await.unwrap();

    let reader = Store::open_existing(&read_only_url).await.unwrap();
    let mut expected = bound.clone();
    expected.mutation.state = later.state;
    expected.mutation.receipt.duplicate = true;
    assert_eq!(
        reader.item_replay_intent(&q).await.unwrap(),
        Some(expected.clone())
    );
    let mut elsewhere = q.clone();
    elsewhere.space.workspace_id = "two".into();
    assert!(
        reader
            .item_replay_intent(&elsewhere)
            .await
            .unwrap()
            .is_none()
    );
    for intent in [
        ItemCommandIntent {
            operation: "remove".into(),
            ..q.intent.clone()
        },
        ItemCommandIntent {
            content_digest: [18; 32],
            ..q.intent.clone()
        },
    ] {
        let other = QueryItemIntent {
            intent,
            ..q.clone()
        };
        assert_eq!(
            reader.item_replay_intent(&other).await,
            Err(ItemError::Conflict)
        );
    }
    reader.close().await.unwrap();
    let writer = Store::open_existing(&url).await.unwrap();
    bind.outcome = b"another binding".to_vec();
    bind.command.mutations = vec![create("replanned")];
    assert_eq!(writer.item_apply_intent(&bind).await.unwrap(), expected);
    bind.intent.content_digest = [19; 32];
    assert_eq!(
        writer.item_apply_intent(&bind).await,
        Err(ItemError::Conflict)
    );
    assert_eq!(
        writer.item_state(&q.space).await.unwrap(),
        expected.mutation.state
    );
    assert_eq!(
        writer.item_mutate(&q.space, "empty", None, &[]).await,
        Err(ItemError::InvalidMutation)
    );
    assert_eq!(
        writer
            .item_mutate(&q.space, "bind", None, &[create("another")])
            .await,
        Err(ItemError::Conflict)
    );
    assert_eq!(
        writer.item_replay_intent(&query("seed")).await,
        Err(ItemError::Conflict)
    );
    writer.close().await.unwrap();
}

#[tokio::test]
async fn item_intent_competing_owners_replay_one_plan_and_roll_back_failures() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("items.db").display());
    let left = Store::open(&url).await.unwrap();
    let right = Store::open_existing(&url).await.unwrap();
    let q = query("create");
    let large = plan(
        &q,
        vec![create("oversized")],
        vec![0; MAX_ITEM_INTENT_OUTCOME_BYTES + 1],
    );
    assert_eq!(
        left.item_apply_intent(&large).await,
        Err(ItemError::Capacity)
    );
    let invalid = plan(
        &q,
        vec![
            create("first"),
            ItemMutation::Delete {
                item: ItemRef::Id(uuid::Uuid::now_v7().to_string()),
            },
        ],
        vec![1],
    );
    assert_eq!(
        left.item_apply_intent(&invalid).await,
        Err(ItemError::NotFound)
    );
    assert_eq!(right.item_replay_intent(&q).await.unwrap(), None);
    let a = plan(&q, vec![create("one")], vec![1]);
    let b = plan(&q, vec![create("two")], vec![2]);
    let (a, b) = tokio::join!(left.item_apply_intent(&a), right.item_apply_intent(&b));
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_ne!(a.mutation.receipt.duplicate, b.mutation.receipt.duplicate);
    assert_eq!(a.mutation.receipt.batch_id, b.mutation.receipt.batch_id);
    assert_eq!(a.mutation.created_items, b.mutation.created_items);
    assert_eq!(a.outcome, b.outcome);
    let id = &a.mutation.created_items["result"];
    let title = left
        .item_get(&q.space, id)
        .await
        .unwrap()
        .unwrap()
        .summary
        .title;
    assert_eq!(title, if a.outcome == [1] { "one" } else { "two" });
    let replayed = right.item_replay_intent(&q).await.unwrap().unwrap();
    assert_eq!(replayed.mutation.state.item_count, 1);
    assert_eq!(replayed.mutation.state.head, 1);
    assert_eq!(replayed.mutation.state.change_head, 1);
    assert_eq!(replayed.mutation.created_items, a.mutation.created_items);
    left.close().await.unwrap();
    right.close().await.unwrap();
}
