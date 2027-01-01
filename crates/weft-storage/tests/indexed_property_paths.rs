use weft_storage::{Store, items::*, sea_orm::TransactionTrait};

#[tokio::test]
async fn indexed_property_paths_distinguish_absent_values_from_missing_indexes() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let space = ItemSpaceKey {
        app_id: "paths".into(),
        workspace_id: "one".into(),
    };
    let define = |name: &str, value_index| ItemMutation::Create {
        temp_id: name.into(),
        kind: ItemContentKind::Metadata,
        types: vec![PROPERTY_SCHEMA_TYPE.into()],
        title: name.into(),
        properties: [(
            SCHEMA_DEFINITION_PROPERTY.into(),
            serde_json::to_value(ItemPropertyDefinition {
                name: name.into(),
                value_index,
                value_type: ItemSchemaValueType::Any,
                cardinality: ItemSchemaCardinality::One,
                ref_types: vec![],
            })
            .unwrap(),
        )]
        .into(),
        file: None,
    };
    store
        .item_mutate(
            &space,
            "seed",
            None,
            &[
                define("used", true),
                define("empty", true),
                define("disabled", false),
                ItemMutation::Create {
                    temp_id: "row".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![],
                    title: "row".into(),
                    properties: [("used".into(), 42.into()), ("disabled".into(), 1.into())].into(),
                    file: None,
                },
            ],
        )
        .await
        .unwrap();
    let tx = store.connection().begin().await.unwrap();
    let paths = indexed_property_paths_in(&tx, &space, &["empty", "used"])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(paths[0], None);
    assert!(paths[1].is_some());
    for field in ["disabled", "missing"] {
        assert_eq!(
            indexed_property_paths_in(&tx, &space, &["used", field])
                .await
                .unwrap(),
            None
        );
    }
    tx.commit().await.unwrap();
    store.close().await.unwrap();
}
