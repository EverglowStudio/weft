use super::support::*;
use serde_json::json;
use weft_storage::{Store, items::*};

pub async fn tokens_and_pruning(store: &Store) {
    let key = space("ownership");
    let seed = apply(
        store,
        &key,
        "seed",
        &[
            create("a", &["work"], json!({})),
            create("b", &["work"], json!({})),
            create("c", &["work"], json!({})),
        ],
    )
    .await;
    let id = &seed.created_items["a"];
    let input = store.item_retain_current(&key, "published").await.unwrap();
    let reader = store.item_retain_existing(&input, "reader").await.unwrap();
    let point = ItemReadPoint::Retained(input.clone());
    assert_eq!(reader.version, input.version);
    assert_ne!(reader.retention_id, input.retention_id);
    assert_eq!(input.space, key);

    let mut malformed = vec![];
    let mut invalid = input.clone();
    invalid.database_id = "malformed".into();
    malformed.push(invalid);
    let mut invalid = input.clone();
    invalid.retention_id = "malformed".into();
    malformed.push(invalid);
    let mut invalid = input.clone();
    invalid.version.epoch = "malformed".into();
    malformed.push(invalid);
    let mut invalid = input.clone();
    invalid.version.change_head = u64::MAX;
    malformed.push(invalid);
    let mut invalid = input.clone();
    invalid.database_id = uuid::Uuid::new_v4().to_string();
    malformed.push(invalid);
    // A valid owner ID is not permission to substitute another historical head.
    let mut invalid = input.clone();
    invalid.version.change_head = 0;
    malformed.push(invalid);
    for invalid in malformed {
        assert_eq!(
            store
                .item_get_at(&key, &ItemReadPoint::Retained(invalid.clone()), id)
                .await,
            Err(ItemError::InvalidVersion)
        );
        assert_eq!(
            store.item_retain_existing(&invalid, "invalid-reader").await,
            Err(ItemError::InvalidVersion)
        );
        assert_eq!(
            store.item_release_retained(&invalid).await,
            Err(ItemError::InvalidVersion)
        );
    }
    let another_space = space("other-space");
    assert_eq!(
        store.item_get_at(&another_space, &point, id).await,
        Err(ItemError::InvalidVersion)
    );
    let mut stale_epoch = input.clone();
    stale_epoch.version.epoch = uuid::Uuid::new_v4().to_string();
    assert_eq!(
        store
            .item_get_at(&key, &ItemReadPoint::Retained(stale_epoch), id)
            .await,
        Err(ItemError::StaleVersion)
    );
    let mut invented_owner = input.clone();
    invented_owner.retention_id = uuid::Uuid::new_v4().to_string();
    assert_eq!(
        store
            .item_retain_existing(&invented_owner, "invented")
            .await,
        Err(ItemError::StaleVersion)
    );

    // Even the same logical space in another Store cannot use this database's token.
    let foreign = Store::open("sqlite::memory:").await.unwrap();
    apply(
        &foreign,
        &key,
        "foreign-seed",
        &[create("foreign", &["work"], json!({}))],
    )
    .await;
    assert_eq!(
        foreign
            .item_query_at(&key, &point, &query("work"), "", 1)
            .await,
        Err(ItemError::InvalidVersion)
    );
    assert_eq!(
        foreign.item_retain_existing(&input, "foreign").await,
        Err(ItemError::InvalidVersion)
    );
    assert_eq!(
        foreign.item_release_retained(&input).await,
        Err(ItemError::InvalidVersion)
    );
    foreign.close().await.unwrap();

    let first_changes = seed
        .created_items
        .iter()
        .map(|(name, id)| title(id, &format!("middle-{name}")))
        .collect::<Vec<_>>();
    apply(store, &key, "middle", &first_changes).await;
    let middle = store.item_retain_current(&key, "candidate").await.unwrap();
    assert!(middle.version.change_head > input.version.change_head);
    let middle_point = ItemReadPoint::Retained(middle.clone());
    let next_changes = seed
        .created_items
        .iter()
        .map(|(name, id)| title(id, &format!("latest-{name}")))
        .collect::<Vec<_>>();
    apply(store, &key, "latest", &next_changes).await;
    for limit in [0, 129] {
        assert_eq!(
            store.item_prune_retained(&key, limit).await,
            Err(ItemError::InvalidPage)
        );
    }
    let protected = store.item_prune_retained(&key, 128).await.unwrap();
    assert_eq!(protected.removed_rows, 0);
    assert_eq!(protected.removed_bytes, 0);
    assert!(!protected.has_more);
    store.item_release_retained(&input).await.unwrap();
    assert_eq!(
        store.item_get_at(&key, &point, id).await,
        Err(ItemError::StaleVersion)
    );
    assert_eq!(
        store.item_retain_existing(&input, "too-late").await,
        Err(ItemError::StaleVersion)
    );
    assert_eq!(
        store.item_release_retained(&input).await,
        Err(ItemError::StaleVersion)
    );
    assert_eq!(prune_all(store, &key, 128).await, 0);
    assert_eq!(
        store
            .item_get_at(&key, &ItemReadPoint::Retained(reader.clone()), id)
            .await
            .unwrap()
            .unwrap()
            .summary
            .title,
        "a"
    );
    store.item_release_retained(&reader).await.unwrap();
    let one = store.item_prune_retained(&key, 1).await.unwrap();
    assert_eq!(one.removed_rows, 1);
    assert!(one.removed_bytes > 0);
    assert!(one.has_more);
    assert!(prune_all(store, &key, 1).await > 0);
    // Retiring H0 must leave the distinct H1 readers intact.
    assert_eq!(
        list_titles(
            &store
                .item_query_at(&key, &middle_point, &query("work"), "", 128)
                .await
                .unwrap()
        ),
        ["middle-a", "middle-b", "middle-c"]
    );
    assert_eq!(
        store.item_retain_existing(&reader, "after-prune").await,
        Err(ItemError::StaleVersion)
    );
    store.item_release_retained(&middle).await.unwrap();
    assert!(prune_all(store, &key, 128).await > 0);
    assert_eq!(prune_all(store, &key, 128).await, 0);
    assert_eq!(
        store.item_get_at(&key, &middle_point, id).await,
        Err(ItemError::StaleVersion)
    );
    assert_eq!(
        list_titles(
            &store
                .item_query(&key, &query("work"), "", 128)
                .await
                .unwrap()
        ),
        ["latest-a", "latest-b", "latest-c"]
    );
    apply(store, &key, "unretained-write", &[title(id, "no-reader")]).await;
    assert_eq!(
        prune_all(store, &key, 128).await,
        0,
        "writes without owners must not accumulate history"
    );
}

pub async fn owner_capacity(store: &Store) {
    let key = space("capacity");
    let seed = apply(store, &key, "seed", &[create("old", &["work"], json!({}))]).await;
    let mut owners = Vec::new();
    for index in 0..128 {
        owners.push(
            store
                .item_retain_current(&key, &format!("owner-{index}"))
                .await
                .unwrap(),
        );
    }
    assert_eq!(
        store.item_retain_current(&key, "overflow").await,
        Err(ItemError::Capacity)
    );
    assert_eq!(
        store
            .item_retain_existing(&owners[0], "overflow-reader")
            .await,
        Err(ItemError::Capacity)
    );
    let id = &seed.created_items["old"];
    apply(store, &key, "change", &[title(id, "current")]).await;
    assert_eq!(
        store
            .item_get_at(&key, &ItemReadPoint::Retained(owners[0].clone()), id)
            .await
            .unwrap()
            .unwrap()
            .summary
            .title,
        "old"
    );
    store
        .item_release_retained(&owners.pop().unwrap())
        .await
        .unwrap();
    let replacement = store
        .item_retain_existing(&owners[0], "overflow-reader")
        .await
        .unwrap();
    assert_eq!(replacement.version, owners[0].version);
    for owner in owners {
        store.item_release_retained(&owner).await.unwrap();
    }
    store.item_release_retained(&replacement).await.unwrap();
    assert!(prune_all(store, &key, 128).await > 0);
}

async fn obligations(store: &Store, hash: &str) -> ItemFileObligations {
    let tx = fenced(store).await;
    let obligations = Store::item_file_obligations_in_transaction(&tx, hash, 128)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    obligations
}

pub async fn files_and_rebuild(store: &Store) {
    let key = space("files");
    // No CAS bytes or local availability rows are needed to prove the metadata obligation.
    let hash = |suffix: &str| {
        blake3::hash(format!("{}:{suffix}", key.workspace_id).as_bytes())
            .to_hex()
            .to_string()
    };
    let original = ItemFile {
        hash: hash("old"),
        size: 17,
        media_type: "application/octet-stream".into(),
    };
    let replacement = ItemFile {
        hash: hash("current"),
        size: 23,
        media_type: "image/jpeg".into(),
    };
    let seed = apply(
        store,
        &key,
        "seed",
        &[ItemMutation::Create {
            temp_id: "file".into(),
            kind: ItemContentKind::File,
            types: vec![],
            title: "file".into(),
            properties: Default::default(),
            file: Some(original.clone()),
        }],
    )
    .await;
    let id = &seed.created_items["file"];
    let input = store
        .item_retain_current(&key, "unvisited-file")
        .await
        .unwrap();
    let point = ItemReadPoint::Retained(input.clone());
    let current_and_retained = obligations(store, &original.hash).await;
    assert!(current_and_retained.retained);
    assert!(
        current_and_retained
            .items
            .iter()
            .any(|reference| reference.space == key && reference.item.summary.id == *id)
    );
    apply(
        store,
        &key,
        "new-hash",
        &[ItemMutation::SetFile {
            item: ItemRef::Id(id.clone()),
            file: replacement.clone(),
        }],
    )
    .await;
    let old = obligations(store, &original.hash).await;
    assert!(old.retained);
    assert!(old.items.is_empty());
    assert!(old.local.is_empty());
    let live = obligations(store, &replacement.hash).await;
    assert!(!live.retained);
    assert!(
        live.items
            .iter()
            .any(|reference| reference.space == key && reference.item.summary.id == *id)
    );
    assert!(!obligations(store, &hash("unrelated")).await.retained);
    assert_eq!(
        store
            .item_get_at(&key, &point, id)
            .await
            .unwrap()
            .unwrap()
            .summary
            .file,
        Some(original.clone())
    );
    assert_eq!(
        store
            .item_get(&key, id)
            .await
            .unwrap()
            .unwrap()
            .summary
            .file,
        Some(replacement.clone())
    );
    let before = store.item_state(&key).await.unwrap();
    assert_eq!(store.item_rebuild(&key).await, Err(ItemError::Conflict));
    assert_eq!(store.item_state(&key).await.unwrap(), before);
    assert_eq!(
        store
            .item_get_at(&key, &point, id)
            .await
            .unwrap()
            .unwrap()
            .summary
            .file,
        Some(original.clone())
    );
    assert_eq!(
        store
            .item_get(&key, id)
            .await
            .unwrap()
            .unwrap()
            .summary
            .file,
        Some(replacement.clone())
    );
    assert!(obligations(store, &original.hash).await.retained);
    store.item_release_retained(&input).await.unwrap();
    // Released-but-not-pruned history is no longer a file retention obligation.
    assert!(!obligations(store, &original.hash).await.retained);
    assert!(prune_all(store, &key, 128).await > 0);
    store.item_rebuild(&key).await.unwrap();
    assert_eq!(
        store.item_get_at(&key, &point, id).await,
        Err(ItemError::StaleVersion)
    );
    assert_eq!(
        store
            .item_get(&key, id)
            .await
            .unwrap()
            .unwrap()
            .summary
            .file,
        Some(replacement)
    );
}

pub async fn reopen(url: &str) {
    let store = Store::open(url).await.unwrap();
    let fixture = graph(&store, "reopen").await;
    let key = &fixture.key;
    let input = store.item_retain_current(key, "published").await.unwrap();
    let reader = store.item_retain_existing(&input, "reader").await.unwrap();
    let encoded = serde_json::to_vec(&input).unwrap();
    let first = store
        .item_query_at(
            key,
            &ItemReadPoint::Retained(input.clone()),
            &query("work"),
            "",
            1,
        )
        .await
        .unwrap();
    assert_eq!(list_titles(&first), ["a"]);
    change_graph(&store, &fixture).await;
    store.close().await.unwrap();
    let store = Store::open(url).await.unwrap();
    let restored: RetainedItemInput = serde_json::from_slice(&encoded).unwrap();
    assert_eq!(restored, input);
    let point = ItemReadPoint::Retained(restored.clone());
    assert_eq!(
        list_titles(
            &store
                .item_query_at(key, &point, &query("work"), &first.through, 128)
                .await
                .unwrap()
        ),
        ["b", "c"]
    );
    assert_eq!(
        list_titles(
            &store
                .item_query(key, &query("work"), "", 128)
                .await
                .unwrap()
        ),
        ["d", "z-a"]
    );
    assert_eq!(store.item_rebuild(key).await, Err(ItemError::Conflict));
    let accepted = store
        .item_retain_existing(&restored, "after-reopen")
        .await
        .unwrap();
    store.item_release_retained(&restored).await.unwrap();
    store.close().await.unwrap();
    let store = Store::open(url).await.unwrap();
    assert_eq!(
        store
            .item_query_at(key, &point, &query("work"), "", 1)
            .await,
        Err(ItemError::StaleVersion)
    );
    assert_eq!(
        store
            .item_retain_existing(&restored, "released-after-reopen")
            .await,
        Err(ItemError::StaleVersion)
    );
    let reader_point = ItemReadPoint::Retained(reader.clone());
    assert_eq!(
        list_titles(
            &store
                .item_query_at(key, &reader_point, &query("work"), "", 128)
                .await
                .unwrap()
        ),
        ["a", "b", "c"]
    );
    assert_eq!(
        store
            .item_query_at(key, &reader_point, &query("work"), &first.through, 1)
            .await,
        Err(ItemError::InvalidPage)
    );
    store.item_release_retained(&reader).await.unwrap();
    assert_eq!(prune_all(&store, key, 128).await, 0);
    store.item_release_retained(&accepted).await.unwrap();
    assert!(prune_all(&store, key, 128).await > 0);
    store.close().await.unwrap();
}

pub async fn concurrent_owners(url: &str) {
    let a = Store::open(url).await.unwrap();
    let b = Store::open(url).await.unwrap();
    let key = space("concurrent");
    let seed = apply(&a, &key, "seed", &[create("before", &["work"], json!({}))]).await;
    let id = &seed.created_items["before"];
    let changes = [title(id, "after")];
    let (acquired, changed) = tokio::join!(
        a.item_retain_current(&key, "racing-owner"),
        b.item_mutate(&key, "racing-write", None, &changes)
    );
    let input = acquired.unwrap();
    let changed = changed.unwrap();
    let expected = if input.version == ItemReadVersion::from(&seed.state) {
        "before"
    } else {
        assert_eq!(input.version, ItemReadVersion::from(&changed.state));
        "after"
    };
    apply(&b, &key, "later", &[title(id, "latest")]).await;
    let point = ItemReadPoint::Retained(input.clone());
    assert_eq!(
        a.item_get_at(&key, &point, id)
            .await
            .unwrap()
            .unwrap()
            .summary
            .title,
        expected
    );
    let (released, inherited) = tokio::join!(
        a.item_release_retained(&input),
        b.item_retain_existing(&input, "racing-reader")
    );
    released.unwrap();
    match inherited {
        Ok(reader) => {
            assert_eq!(reader.version, input.version);
            assert_eq!(prune_all(&a, &key, 1).await, 0);
            assert_eq!(
                b.item_get_at(&key, &ItemReadPoint::Retained(reader.clone()), id)
                    .await
                    .unwrap()
                    .unwrap()
                    .summary
                    .title,
                expected
            );
            b.item_release_retained(&reader).await.unwrap();
        }
        Err(error) => assert_eq!(error, ItemError::StaleVersion),
    }
    assert_eq!(
        a.item_get_at(&key, &point, id).await,
        Err(ItemError::StaleVersion)
    );
    assert!(prune_all(&a, &key, 1).await > 0);
    assert_eq!(
        b.item_get(&key, id).await.unwrap().unwrap().summary.title,
        "latest"
    );
    a.close().await.unwrap();
    b.close().await.unwrap();
}
