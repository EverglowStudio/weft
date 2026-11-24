//! Indexed filename/hash matching, including retained witnesses and byte ties.
use super::*;
use serde_json::json;

fn query(predicate: ItemPredicate) -> ItemQuery {
    ItemQuery {
        scope: ItemQueryScope::All,
        predicate,
        order: vec![],
    }
}

fn leaf(value: &str, prefix: bool) -> ItemPredicate {
    ItemPredicate::PathLeaf {
        path: vec!["relpath".into()],
        value: value.into(),
        prefix,
    }
}

fn hash(value: &str, prefix: bool) -> ItemPredicate {
    ItemPredicate::FileHash {
        value: value.into(),
        prefix,
    }
}

fn create(name: &str, path: serde_json::Value, file_hash: Option<&str>) -> ItemMutation {
    // The declared String/Many property requires arrays; null denotes absence
    // in this fixture so the missing-property tests exercise actual absence.
    let properties = match path {
        serde_json::Value::Null => ItemProperties::new(),
        serde_json::Value::Array(paths) => {
            serde_json::from_value(json!({"relpath": paths})).unwrap()
        }
        value => serde_json::from_value(json!({"relpath": [value]})).unwrap(),
    };
    ItemMutation::Create {
        temp_id: name.into(),
        kind: if file_hash.is_some() {
            ItemContentKind::File
        } else {
            ItemContentKind::Metadata
        },
        types: vec!["record".into()],
        // A decoy title proves PathLeaf reads the property, never title_sort.
        title: "decoy".into(),
        properties,
        file: file_hash.map(|value| ItemFile {
            hash: value.into(),
            size: 0,
            media_type: "application/octet-stream".into(),
        }),
    }
}

async fn ids(
    store: &Store,
    key: &ItemSpaceKey,
    point: &ItemReadPoint,
    predicate: ItemPredicate,
) -> Vec<String> {
    let page = store
        .item_query_at(key, point, &query(predicate), "", 128)
        .await
        .unwrap();
    assert!(!page.has_more);
    let mut ids: Vec<_> = page
        .entries
        .into_iter()
        .map(|entry| entry.item.id)
        .collect();
    ids.sort();
    ids
}

#[test]
fn filename_admission_and_driver_scope_are_bounded() {
    for value in [
        "".into(),
        "A".repeat(64),
        "g".repeat(64),
        "a".repeat(63),
        "a".repeat(65),
    ] {
        assert!(query(hash(&value, false)).normalized().is_err());
    }
    for value in ["", "A", "g"] {
        assert!(query(hash(value, true)).normalized().is_err());
    }
    for value in ["a", &"f".repeat(64)] {
        assert!(query(hash(value, true)).normalized().is_ok());
    }
    for value in ["a/b", "a\0b"] {
        assert!(query(leaf(value, false)).normalized().is_err());
    }
    assert!(query(leaf("", true)).normalized().is_err());
    assert!(query(leaf("", false)).normalized().is_ok());
    assert!(query(leaf("raw\\%_é", false)).normalized().is_ok());
    let mut invalid_path = leaf("a", false);
    if let ItemPredicate::PathLeaf { path, .. } = &mut invalid_path {
        path.clear();
    }
    assert!(query(invalid_path).normalized().is_err());
    let many = ItemPredicate::And {
        predicates: vec![hash("a", true); 129],
    };
    assert!(query(many.clone()).normalized().is_err());
    assert!(
        selection_queries::validate::Budget::default()
            .item(&many)
            .is_err()
    );

    let positive = leaf("a", true);
    assert!(filename_candidates::candidate(&positive).is_some());
    assert!(
        filename_candidates::candidate(&ItemPredicate::Or {
            predicates: vec![positive.clone(), leaf("b", true)]
        })
        .is_some()
    );
    for predicate in [
        ItemPredicate::Not {
            predicate: Box::new(positive.clone()),
        },
        ItemPredicate::Or {
            predicates: vec![positive.clone(), hash("a", true)],
        },
        ItemPredicate::Exists {
            relation: "contains".into(),
            direction: ItemRelationDirection::Outgoing,
            edge_predicate: ItemEdgePredicate::default(),
            target_predicate: Box::new(positive),
        },
    ] {
        assert!(filename_candidates::candidate(&predicate).is_none());
    }
}

#[tokio::test]
async fn filename_queries_use_literal_values_and_retained_native_indexes() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("leaf.db").display()
    );
    verified_filename_contract(&url).await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_filename_queries_use_literal_values_and_retained_native_indexes() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    verified_filename_contract(&url).await;
}

async fn verified_filename_contract(url: &str) {
    Store::migrate(url).await.unwrap();
    let store = Store::open_existing(url).await.unwrap();
    Store::check_offline(store.connection()).await.unwrap();
    filename_contract(&store).await;
    store.close().await.unwrap();
}

async fn filename_contract(store: &Store) {
    let key = ItemSpaceKey {
        app_id: "filename-query".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    };
    let long_a = format!("{}a", "x".repeat(3500));
    let long_b = format!("{}b", "x".repeat(3500));
    let split = format!("{}é", "s".repeat(63));
    let a_hash = "ab".repeat(32);
    let b_hash = "cd".repeat(32);
    let mut mutations = vec![ItemMutation::Create {
        temp_id: "definition".into(),
        kind: ItemContentKind::Metadata,
        types: vec![PROPERTY_SCHEMA_TYPE.into()],
        title: "relpath".into(),
        file: None,
        properties: serde_json::from_value(json!({"definition": ItemPropertyDefinition {
            name: "relpath".into(), value_index: true, value_type: ItemSchemaValueType::String,
            cardinality: ItemSchemaCardinality::Many, ref_types: vec![],
        }}))
        .unwrap(),
    }];
    for (name, paths, value) in [
        ("nfc", json!("dir/Café"), None),
        ("nfd", json!("dir/Cafe\u{301}"), None),
        ("escape", json!("dir/a%_\\tail"), None),
        ("percent", json!("dir/%2F.txt"), None),
        ("duplicate", json!(["one/shared", "two/shared"]), None),
        ("empty", json!(""), None),
        ("trailing", json!("dir/"), None),
        ("long-a", json!(format!("dir/{long_a}")), None),
        ("long-b", json!(format!("dir/{long_b}")), None),
        ("split", json!(format!("dir/{split}more")), None),
        ("missing", serde_json::Value::Null, None),
        ("nul", json!("dir/truncated\0suffix"), None),
        ("nul-parent", json!("dir\0/hidden"), None),
        ("file-a", json!("dir/file-a"), Some(a_hash.as_str())),
        ("file-b", json!("dir/file-b"), Some(b_hash.as_str())),
    ] {
        mutations.push(create(name, paths, value));
    }
    mutations.push(ItemMutation::Link {
        temp_id: "witness".into(),
        parent: ItemRef::Temp("missing".into()),
        child: ItemRef::Temp("file-b".into()),
        relation: "contains".into(),
        types: vec![],
        name: "witness".into(),
        properties: ItemProperties::new(),
        order: ItemOrderTarget::End,
    });
    let made = store
        .item_mutate(&key, "seed", None, &mutations)
        .await
        .unwrap();
    // Hash candidates use a global hash-first index, with a residual space
    // fence. A matching File in another space must never enter this owner set.
    let other_key = ItemSpaceKey {
        app_id: key.app_id.clone(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    };
    store
        .item_mutate(
            &other_key,
            "other-space",
            None,
            &[create("other-file", serde_json::Value::Null, Some(&a_hash))],
        )
        .await
        .unwrap();
    let retained = store
        .item_retain_current(&key, "filename-test")
        .await
        .unwrap();
    let old = ItemReadPoint::Retained(retained.clone());
    let expected = |names: &[&str]| {
        let mut values: Vec<_> = names
            .iter()
            .map(|name| made.created_items[*name].clone())
            .collect();
        values.sort();
        values
    };
    let literal_cases = [
        ("Café", false, vec!["nfc"]),
        ("Cafe\u{301}", false, vec!["nfd"]),
        ("a%_", true, vec!["escape"]),
        ("a%_\\tail", false, vec!["escape"]),
        ("%2F.txt", false, vec!["percent"]),
        ("shared", false, vec!["duplicate"]),
        ("", false, vec!["empty", "trailing"]),
        (long_a.as_str(), false, vec!["long-a"]),
        (long_b.as_str(), false, vec!["long-b"]),
        (split.as_str(), true, vec!["split"]),
        ("decoy", false, vec![]),
        ("truncated", false, vec![]),
        ("truncated", true, vec![]),
        ("hidden", false, vec![]),
    ];
    for (value, prefix, names) in &literal_cases {
        assert_eq!(
            ids(store, &key, &ItemReadPoint::Current, leaf(value, *prefix)).await,
            expected(names)
        );
    }
    for prefix_len in [63, 64, 65] {
        assert_eq!(
            ids(store, &key, &old, leaf(&long_a[..prefix_len], true)).await,
            expected(&["long-a", "long-b"])
        );
    }
    assert_eq!(
        ids(store, &key, &old, hash(&a_hash, false)).await,
        expected(&["file-a"])
    );
    assert_eq!(
        ids(store, &key, &old, hash("ab", true)).await,
        expected(&["file-a"])
    );
    let not_hash = ItemPredicate::And {
        predicates: vec![
            ItemPredicate::Ids {
                ids: expected(&["missing", "file-a", "file-b"]),
            },
            ItemPredicate::Not {
                predicate: Box::new(hash("ab", true)),
            },
        ],
    };
    assert_eq!(
        ids(store, &key, &old, not_hash).await,
        expected(&["missing", "file-b"])
    );
    let not_leaf = ItemPredicate::And {
        predicates: vec![
            ItemPredicate::Ids {
                ids: expected(&["missing", "nfc"]),
            },
            ItemPredicate::Not {
                predicate: Box::new(leaf("Café", false)),
            },
        ],
    };
    assert_eq!(
        ids(store, &key, &old, not_leaf).await,
        expected(&["missing"])
    );
    let target = |predicate| ItemPredicate::Exists {
        relation: "contains".into(),
        direction: ItemRelationDirection::Outgoing,
        edge_predicate: ItemEdgePredicate::default(),
        target_predicate: Box::new(predicate),
    };
    assert!(
        ids(store, &key, &old, target(hash("ab", true)))
            .await
            .is_empty()
    );
    assert_eq!(
        ids(store, &key, &old, target(hash("cd", true))).await,
        expected(&["missing"])
    );
    assert_eq!(
        ids(
            store,
            &key,
            &old,
            ItemPredicate::Or {
                predicates: vec![leaf("shared", false), leaf("shared", true)]
            }
        )
        .await,
        expected(&["duplicate"])
    );

    store
        .item_mutate(
            &key,
            "change",
            None,
            &[
                ItemMutation::SetProperty {
                    item: ItemRef::Id(made.created_items["long-b"].clone()),
                    key: "relpath".into(),
                    value: Some(json!(["new/renamed"])),
                },
                ItemMutation::SetFile {
                    item: ItemRef::Id(made.created_items["file-a"].clone()),
                    file: ItemFile {
                        hash: "ef".repeat(32),
                        size: 0,
                        media_type: "application/octet-stream".into(),
                    },
                },
                ItemMutation::SetProperty {
                    item: ItemRef::Id(made.created_items["escape"].clone()),
                    key: "relpath".into(),
                    value: Some(json!(["new/changed-escape"])),
                },
                ItemMutation::SetProperty {
                    item: ItemRef::Id(made.created_items["nfd"].clone()),
                    key: "relpath".into(),
                    value: Some(json!(["new/changed-nfd"])),
                },
                ItemMutation::SetProperty {
                    item: ItemRef::Id(made.created_items["nul"].clone()),
                    key: "relpath".into(),
                    value: Some(json!(["new/changed-nul"])),
                },
                ItemMutation::SetProperty {
                    item: ItemRef::Id(made.created_items["nul-parent"].clone()),
                    key: "relpath".into(),
                    value: Some(json!(["new/changed-nul-parent"])),
                },
                ItemMutation::SetProperty {
                    item: ItemRef::Id(made.created_items["empty"].clone()),
                    key: "relpath".into(),
                    value: Some(json!(["new/changed-empty"])),
                },
                ItemMutation::SetProperty {
                    item: ItemRef::Id(made.created_items["trailing"].clone()),
                    key: "relpath".into(),
                    value: Some(json!(["new/changed-trailing"])),
                },
            ],
        )
        .await
        .unwrap();
    // Exercise historical expression evaluation on the original escaped,
    // decomposed Unicode, NUL-containing and long values after replacement.
    for (value, prefix, names) in &literal_cases {
        assert_eq!(
            ids(store, &key, &old, leaf(value, *prefix)).await,
            expected(names)
        );
    }
    assert!(
        ids(store, &key, &ItemReadPoint::Current, leaf(&long_b, false))
            .await
            .is_empty()
    );
    assert!(
        ids(store, &key, &ItemReadPoint::Current, leaf("", false))
            .await
            .is_empty()
    );
    assert_eq!(
        ids(store, &key, &old, leaf(&long_b, false)).await,
        expected(&["long-b"])
    );
    assert_eq!(
        ids(store, &key, &old, leaf(&long_b, true)).await,
        expected(&["long-b"])
    );
    assert!(
        ids(store, &key, &ItemReadPoint::Current, hash("ab", true))
            .await
            .is_empty()
    );
    assert_eq!(
        ids(store, &key, &old, hash("ab", true)).await,
        expected(&["file-a"])
    );
    assert_eq!(
        ids(store, &key, &old, hash(&a_hash, false)).await,
        expected(&["file-a"])
    );

    // An ID-bounded query must probe each owner's property rows, even when a
    // global string-prefix index could serve the same range. Missing values
    // remain nonmatches, and the renamed NFD value comes from retained input.
    let owner_range = ItemPredicate::And {
        predicates: vec![
            ItemPredicate::Ids {
                ids: expected(&["nfc", "nfd", "missing"]),
            },
            ItemFilter {
                types: vec![],
                properties: vec![ItemPropertyFilter {
                    path: vec!["relpath".into()],
                    operator: ItemPropertyOperator::Lt,
                    value: ItemScalar::String("e".into()),
                }],
            }
            .into(),
        ],
    };
    for (point, names) in [
        (ItemReadPoint::Current, vec!["nfc"]),
        (old.clone(), vec!["nfc", "nfd"]),
    ] {
        assert_eq!(
            ids(store, &key, &point, owner_range.clone()).await,
            expected(&names)
        );
        let plan = store
            .item_query_explain_at(&key, &point, &query(owner_range.clone()), "", 1)
            .await
            .unwrap();
        if store.connection.get_database_backend() == DbBackend::Sqlite {
            let probes: Vec<_> = plan
                .iter()
                .filter(|line| {
                    [
                        "SEARCH fp ",
                        "SEARCH weft_item_eav_str ",
                        "SEARCH weft_item_eav_str_history ",
                    ]
                    .iter()
                    .any(|prefix| line.starts_with(*prefix))
                })
                .collect();
            assert_eq!(probes.len(), if point == old { 2 } else { 1 }, "{plan:#?}");
            for probe in probes {
                assert!(
                    probe.contains("space_id=?") && probe.contains("owner_key=?"),
                    "correlated range must seek its owner: {plan:#?}"
                );
            }
        }
    }

    for (predicate, current_index, history_index) in [
        (
            leaf(&long_b, false),
            "weft_item_eav_str_path_leaf",
            "weft_item_eav_str_history_path_leaf",
        ),
        (
            leaf("", false),
            "weft_item_eav_str_path_leaf",
            "weft_item_eav_str_history_path_leaf",
        ),
        (
            hash("ab", true),
            "weft_item_hash_obligation",
            "weft_item_history_query_2",
        ),
    ] {
        let indexed_bound = if matches!(&predicate, ItemPredicate::FileHash { .. }) {
            "file_hash>? AND file_hash<?"
        } else {
            "leaf_key=?"
        };
        for point in [&ItemReadPoint::Current, &old] {
            let plan = store
                .item_query_explain_at(&key, point, &query(predicate.clone()), "", 1)
                .await
                .unwrap();
            if store.connection.get_database_backend() == DbBackend::Sqlite {
                assert!(
                    plan.iter().any(|row| row.contains(current_index)
                        && row.starts_with("SEARCH filename_value ")
                        && row.contains(indexed_bound)),
                    "{plan:?}"
                );
                if point == &old {
                    assert!(
                        plan.iter().any(|row| row.contains(history_index)
                            && row.starts_with("SEARCH filename_value ")
                            && row.contains(indexed_bound)),
                        "{plan:?}"
                    );
                }
            }
        }
    }
    // Residual equality is applied before the requested page limit.
    let page = store
        .item_query_at(&key, &old, &query(leaf(&long_b, false)), "", 1)
        .await
        .unwrap();
    assert_eq!(page.entries.len(), 1);
    assert_eq!(page.entries[0].item.id, made.created_items["long-b"]);
    assert!(!page.has_more);
    store.item_release_retained(&retained).await.unwrap();
}
