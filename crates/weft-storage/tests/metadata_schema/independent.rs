use super::*;

// Match SchemaSet's create followed by an atomic definition write.
fn declarations(name: &str) -> Vec<ItemMutation> {
    declarations_with_property(name, property("score", "unsigned", true))
}

fn declarations_with_property(name: &str, definition: Value) -> Vec<ItemMutation> {
    let mut plan = vec![];
    for (temp, kind, definition) in [
        ("schema-0", TYPE_SCHEMA_TYPE, json!({"name": name})),
        ("schema-2", PROPERTY_SCHEMA_TYPE, definition),
        ("schema-4", RELATION_SCHEMA_TYPE, relation("authors", "one")),
    ] {
        plan.push(ItemMutation::Create {
            temp_id: temp.into(),
            kind: ItemContentKind::Metadata,
            types: vec![kind.into()],
            title: definition["name"].as_str().unwrap().into(),
            properties: [(SCHEMA_DEFINITION_PROPERTY.into(), definition.clone())].into(),
            file: None,
        });
        plan.push(ItemMutation::EditProperties {
            item: ItemRef::Temp(temp.into()),
            mutations: vec![ItemPropertyMutation::MapSet {
                path: vec![],
                key: SCHEMA_DEFINITION_PROPERTY.into(),
                value: ItemPropertyValue::Atomic(definition),
            }],
        });
    }
    plan
}

#[tokio::test]
async fn schema_prediction_matches_reference_rule_validation() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let mut rejected = vec![];
    for (kind, target) in [("ref", "person"), ("string", "person"), ("ref", "")] {
        let mut definition = property("owner", kind, false);
        definition["ref_types"] = json!([target]);
        let command = ApplyItems {
            space: space(),
            command_id: "schema".into(),
            expected_version: None,
            mutations: declarations_with_property("person", definition),
        };
        let predicted = command.schema_items();
        let installed = store
            .item_mutate(
                &command.space,
                &command.command_id,
                None,
                &command.mutations,
            )
            .await;
        if kind == "ref" && target == "person" {
            assert_eq!(predicted.unwrap(), installed.unwrap().created_items);
        } else {
            assert_eq!(installed, Err(ItemError::SchemaViolation));
            rejected.push(predicted);
        }
    }
    assert_eq!(
        rejected,
        [
            Err(ItemError::SchemaViolation),
            Err(ItemError::SchemaViolation)
        ]
    );
}

#[tokio::test]
async fn pending_schema_retry_does_not_advance_projection() {
    let key = space();
    let source = Store::open("sqlite::memory:").await.unwrap();
    let definitions = declarations("person");
    let installed = mutate(&source, &key, "schema", &definitions).await;
    let original = source
        .item_manifest(&key, &installed.receipt.batch_id)
        .await
        .unwrap()
        .unwrap();
    let mut altered = original.clone();
    altered.parts[0].hash = "a".repeat(64);
    assert_eq!(
        source.item_receive_manifest(&key, &altered).await,
        Err(ItemError::Conflict)
    );
    for manifest in [&altered, &original] {
        let replica = Store::open("sqlite::memory:").await.unwrap();
        replica.item_receive_manifest(&key, manifest).await.unwrap();
        let pending = replica.item_state(&key).await.unwrap();
        assert_eq!(pending.pending, 1);
        assert_eq!(pending.item_count, 0);
        let retry = mutate(&replica, &key, "schema", &definitions).await;
        assert!(retry.receipt.duplicate && !retry.receipt.durable && !retry.receipt.applied);
        assert_eq!(retry.state, pending);
        assert_eq!(replica.item_state(&key).await.unwrap(), pending);
        if manifest == &original {
            item_support::forward(&source, &replica, &key).await;
            let complete = mutate(&replica, &key, "schema", &definitions).await;
            assert!(
                complete.receipt.duplicate && complete.receipt.durable && complete.receipt.applied
            );
            assert_eq!(complete.state.pending, 0);
            assert_eq!(complete.state.item_count, installed.state.item_count);
        }
    }
}

#[tokio::test]
async fn independent_schema_installations_converge() {
    let key = space();
    let a = Store::open("sqlite::memory:").await.unwrap();
    let b = Store::open("sqlite::memory:").await.unwrap();
    mutate(&a, &key, "prior", &[create("prior", &[], json!({}))]).await;
    let definitions = declarations("person");
    let first = mutate(&a, &key, "schema", &definitions).await;
    let second = mutate(&b, &key, "schema", &definitions).await;
    let mut manifest = a
        .item_manifest(&key, &first.receipt.batch_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        Some(&manifest),
        b.item_manifest(&key, &second.receipt.batch_id)
            .await
            .unwrap()
            .as_ref()
    );
    assert!(manifest.base_version.is_empty() && manifest.dependencies.is_empty());
    manifest.command_digest[0] ^= 1;
    assert_eq!(
        b.item_receive_manifest(&key, &manifest).await,
        Err(ItemError::Conflict)
    );
    // A replica without a local installation must decode the original raw
    // fragments, including after a complete projection rebuild.
    let fresh = Store::open("sqlite::memory:").await.unwrap();
    item_support::forward(&a, &fresh, &key).await;
    fresh.item_rebuild(&key).await.unwrap();
    for id in first.created_items.values() {
        let expected = a.item_get(&key, id).await.unwrap().unwrap();
        assert_eq!(fresh.item_get(&key, id).await.unwrap(), Some(expected));
    }
    assert!(issues(&fresh, &key).await.is_empty());
    let left = mutate(
        &a,
        &key,
        "left",
        &[create("left", &["person"], json!({"score": 1}))],
    )
    .await;
    let right = mutate(
        &b,
        &key,
        "right",
        &[create("right", &["person"], json!({"score": 2}))],
    )
    .await;
    sync(&a, &b, &key).await;
    assert_eq!(first.receipt.batch_id, second.receipt.batch_id);
    assert_eq!(first.created_items, second.created_items);
    assert_eq!(
        a.item_state(&key).await.unwrap().applied_version,
        b.item_state(&key).await.unwrap().applied_version
    );
    for store in [&a, &b] {
        assert_eq!(store.item_state(&key).await.unwrap().item_count, 6);
        assert_eq!(
            store
                .item_mutate(&key, "schema", None, &declarations("author"))
                .await,
            Err(ItemError::Conflict)
        );
        store.item_rebuild(&key).await.unwrap();
        assert!(issues(store, &key).await.is_empty());
        assert!(
            mutate(store, &key, "schema", &definitions)
                .await
                .receipt
                .duplicate
        );
        for id in [&left.created_items["left"], &right.created_items["right"]] {
            assert!(store.item_get(&key, id).await.unwrap().is_some());
        }
    }
}

#[tokio::test]
async fn different_declarations_and_ordinary_commands_still_conflict() {
    let a = Store::open("sqlite::memory:").await.unwrap();
    let b = Store::open("sqlite::memory:").await.unwrap();
    let ordinary = vec![create("ordinary", &[], json!({}))];
    let mut mixed = declarations("person");
    mixed.extend(ordinary.clone());
    for (left, right, expected) in [
        (declarations("person"), declarations("author"), None),
        (
            declarations("person"),
            declarations("person"),
            Some(&[][..]),
        ),
        (ordinary.clone(), ordinary, None),
        (mixed.clone(), mixed, None),
    ] {
        let key = space();
        let first = a.item_mutate(&key, "same", expected, &left).await.unwrap();
        let second = b.item_mutate(&key, "same", expected, &right).await.unwrap();
        assert_ne!(first.receipt.batch_id, second.receipt.batch_id);
        let incoming = a
            .item_manifest(&key, &first.receipt.batch_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            b.item_receive_manifest(&key, &incoming).await,
            Err(ItemError::Conflict)
        );
        assert_eq!(b.item_state(&key).await.unwrap(), second.state);
    }
}
