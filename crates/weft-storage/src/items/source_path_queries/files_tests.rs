//! Complete File buckets preserve occurrence witnesses at current/retained points.
use super::*;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

fn create(name: &str, properties: serde_json::Value) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        kind: ItemContentKind::Metadata,
        types: vec![],
        title: name.into(),
        properties: serde_json::from_value(properties).unwrap(),
        file: None,
    }
}

fn file(name: &str, hash: &str) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        kind: ItemContentKind::File,
        types: vec![],
        title: name.into(),
        properties: Default::default(),
        file: Some(ItemFile {
            hash: hash.repeat(64),
            size: 1,
            media_type: "application/octet-stream".into(),
        }),
    }
}

fn link(name: &str, parent: ItemRef, child: ItemRef, relation: &str) -> ItemMutation {
    ItemMutation::Link {
        temp_id: name.into(),
        parent,
        child,
        relation: relation.into(),
        types: vec![],
        name: name.into(),
        properties: Default::default(),
        order: ItemOrderTarget::End,
    }
}

fn temp_link(name: &str, parent: &str, child: &str, relation: &str) -> ItemMutation {
    link(
        name,
        ItemRef::Temp(parent.into()),
        ItemRef::Temp(child.into()),
        relation,
    )
}

struct Fixture {
    key: ItemSpaceKey,
    items: BTreeMap<String, String>,
    edges: BTreeMap<String, String>,
    request: ItemSourceChildrenRequest,
}

fn hydration_seeks(plan: &[String], retained: bool) {
    let edge_probes: Vec<_> = plan
        .iter()
        .filter(|line| line.starts_with("SEARCH hydration_edge "))
        .collect();
    assert_eq!(edge_probes.len(), if retained { 2 } else { 1 }, "{plan:#?}");
    for probe in edge_probes {
        assert!(probe.contains("space_id=? AND edge_id=?"), "{plan:#?}");
    }
    // Use the bounded page's local keys as the outer loop. At a retained head
    // only the version check reads the corresponding Item before-image by UUID.
    let start = plan
        .iter()
        .position(|line| line == "SCAN page_keys")
        .unwrap();
    let probes = &plan[start + 1..];
    let current = if retained {
        "retained_current"
    } else {
        "hydration_item"
    };
    assert!(
        probes[0].starts_with(&format!("SEARCH {current} ")) && probes[0].contains("rowid=?"),
        "{plan:#?}"
    );
    if retained {
        assert!(
            probes[1].starts_with("SEARCH retained_history ")
                && probes[1].contains("space_id=? AND item_id=?"),
            "{plan:#?}"
        );
    }
    for relation in [
        "source_child_page",
        "source_page_edges",
        "source_page_items",
    ] {
        assert!(
            plan.iter()
                .any(|line| line == &format!("MATERIALIZE {relation}")),
            "{plan:#?}"
        );
    }
}

async fn seed(store: &Store) -> Fixture {
    let key = ItemSpaceKey {
        app_id: "source-files".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    };
    let mut schema = create(
        "schema",
        json!({"definition": ItemPropertyDefinition {
            name: "relative_path".into(),
            value_index: true,
            value_type: ItemSchemaValueType::String,
            cardinality: ItemSchemaCardinality::One,
            ref_types: vec![],
        }}),
    );
    if let ItemMutation::Create { types, .. } = &mut schema {
        types.push(PROPERTY_SCHEMA_TYPE.into());
    }
    let mut mutations = vec![
        schema,
        create("unit", json!({})),
        create("namespace", json!({})),
        create("other-namespace", json!({})),
        create("path", json!({})),
        file("file-a", "a"),
        file("file-b", "a"),
        file("wrong-file", "b"),
        temp_link("binding-a", "path", "file-a", "bytes"),
        temp_link("binding-b", "path", "file-b", "bytes"),
        temp_link("binding-wrong", "path", "wrong-file", "bytes"),
    ];
    for (source, relative, namespace, selected, owned) in [
        ("source-a", "parent/leaf", "namespace", true, true),
        ("source-b", "parent/leaf", "namespace", true, true),
        ("directory", "parent/nested/leaf", "namespace", true, true),
        ("outside", "parent/leaf", "namespace", false, true),
        ("other", "parent/leaf", "other-namespace", true, true),
        ("unowned", "parent/leaf", "namespace", true, false),
    ] {
        mutations.push(create(source, json!({"relative_path": relative})));
        mutations.push(temp_link(
            &format!("namespace-{source}"),
            source,
            namespace,
            "namespace",
        ));
        if selected {
            mutations.push(temp_link(
                &format!("unit-{source}"),
                "unit",
                source,
                "source",
            ));
        }
        if owned {
            mutations.push(temp_link(
                &format!("path-{source}"),
                source,
                "path",
                "owned-path",
            ));
        }
    }
    // Duplicate traversal/namespace witnesses must not duplicate File identities.
    mutations.push(temp_link("duplicate-unit", "unit", "source-a", "source"));
    mutations.push(temp_link(
        "duplicate-namespace",
        "source-a",
        "namespace",
        "namespace",
    ));
    let made = store
        .item_mutate(&key, "seed", None, &mutations)
        .await
        .unwrap();
    let request = ItemSourceChildrenRequest {
        scope: ItemSelectionScope {
            selection: ItemSelection::Query {
                query: ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemPredicate::Ids {
                        ids: vec![made.created_items["unit"].clone()],
                    },
                    order: vec![],
                },
            },
            groups: vec![],
            unit_predicate: ItemPredicate::default(),
            generation: "files".into(),
        },
        source_steps: vec![validate::step("source")],
        namespace_relation: "namespace".into(),
        path_relation: "owned-path".into(),
        file_relation: "bytes".into(),
        path: vec!["relative_path".into()],
        position: Some(ItemSourcePathPosition {
            namespace_id: made.created_items["namespace"].clone(),
            components: vec!["parent".into()],
        }),
        identity: Some(ItemSourceChildIdentity::Files {
            source_predicate: ItemPredicate::PathLeaf {
                path: vec!["relative_path".into()],
                value: "leaf".into(),
                prefix: false,
            },
            file_predicate: ItemPredicate::FileHash {
                value: "a".repeat(64),
                prefix: false,
            },
        }),
        after: String::new(),
        limit: 128,
        expected: ItemReadVersion::from(&made.state),
    };
    Fixture {
        key,
        items: made.created_items,
        edges: made.created_edges,
        request,
    }
}

#[tokio::test]
async fn files_keep_every_bound_occurrence_and_retained_graph() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    bound_occurrences_contract(&store).await;
    store.close().await.unwrap();
}

async fn bound_occurrences_contract(store: &Store) {
    let f = seed(store).await;
    let current = store
        .item_source_children(&f.key, &f.request)
        .await
        .unwrap();
    assert_eq!(current.entries.len(), 4);
    assert!(!current.has_more);
    assert!(current.through.is_empty());
    let mut actual = BTreeSet::new();
    for entry in &current.entries {
        let ItemSourceChild::File {
            identity,
            component,
            item,
            edge,
        } = entry
        else {
            panic!("Files returned a directory");
        };
        assert_eq!(component, "leaf");
        assert_eq!(identity.namespace_id, f.items["namespace"]);
        assert_eq!(identity.path_id, f.items["path"]);
        assert_eq!(identity.edge_id, edge.id);
        assert_eq!(edge.child, item.id);
        actual.insert((identity.source_id.clone(), item.id.clone()));
    }
    let expected: BTreeSet<_> = ["source-a", "source-b"]
        .into_iter()
        .flat_map(|source| {
            ["file-a", "file-b"].map(|file| (f.items[source].clone(), f.items[file].clone()))
        })
        .collect();
    assert_eq!(actual, expected);

    // A FileHash-only name template supplies no Source anchor. Reverse
    // adjacency candidates must still preserve the complete qualified bucket.
    let mut hash_only = f.request.clone();
    if let Some(ItemSourceChildIdentity::Files {
        source_predicate, ..
    }) = &mut hash_only.identity
    {
        *source_predicate = ItemPredicate::Or {
            predicates: vec![ItemPredicate::default()],
        };
    }
    assert_eq!(
        store
            .item_source_children(&f.key, &hash_only)
            .await
            .unwrap()
            .entries,
        current.entries
    );
    if store.connection.get_database_backend() == DbBackend::Sqlite {
        let hash_plan = store
            .item_source_children_explain(&f.key, &hash_only)
            .await
            .unwrap();
        hydration_seeks(&hash_plan, false);
        assert!(
            hash_plan
                .iter()
                .any(|line| line.contains("SEARCH") && line.contains("weft_item_hash_obligation")),
            "{hash_plan:#?}"
        );
        assert!(
            !hash_plan
                .iter()
                .any(|line| line == "SCAN i" || line.starts_with("SCAN i ")),
            "{hash_plan:#?}"
        );
    }

    // Neither predicate may bypass index admission, even on an empty match.
    for source_owner in [true, false] {
        let mut unindexed = f.request.clone();
        let Some(ItemSourceChildIdentity::Files {
            source_predicate,
            file_predicate,
        }) = &mut unindexed.identity
        else {
            unreachable!()
        };
        let predicate = if source_owner {
            source_predicate
        } else {
            file_predicate
        };
        *predicate = ItemPredicate::PathLeaf {
            path: vec!["unindexed".into()],
            value: "absent".into(),
            prefix: false,
        };
        assert!(matches!(
            store.item_source_children(&f.key, &unindexed).await,
            Err(ItemError::PropertyNotIndexed { property }) if property == "unindexed"
        ));
    }

    // A Source predicate must not be satisfied by another Source sharing Path.
    let mut exact_source = f.request.clone();
    if let Some(ItemSourceChildIdentity::Files {
        source_predicate, ..
    }) = &mut exact_source.identity
    {
        *source_predicate = ItemPredicate::Ids {
            ids: vec![f.items["source-a"].clone()],
        };
    }
    assert_eq!(
        store
            .item_source_children(&f.key, &exact_source)
            .await
            .unwrap()
            .entries
            .len(),
        2
    );
    let retained = store
        .item_retain_current(&f.key, "files-retained")
        .await
        .unwrap();
    let point = ItemReadPoint::Retained(retained.clone());
    assert_eq!(
        store
            .item_source_children_at(&f.key, &point, &f.request)
            .await
            .unwrap(),
        current
    );
    let changed = store
        .item_mutate(
            &f.key,
            "change",
            None,
            &[
                ItemMutation::SetProperty {
                    item: ItemRef::Id(f.items["source-a"].clone()),
                    key: "relative_path".into(),
                    value: Some(json!("moved/leaf")),
                },
                ItemMutation::Unlink {
                    edge_id: f.edges["binding-a"].clone(),
                },
                ItemMutation::SetTitle {
                    item: ItemRef::Id(f.items["file-b"].clone()),
                    title: "changed".into(),
                },
            ],
        )
        .await
        .unwrap();
    assert!(matches!(
        store.item_source_children(&f.key, &f.request).await,
        Err(ItemError::StaleVersion)
    ));
    let updated = ItemSourceChildrenRequest {
        expected: ItemReadVersion::from(&changed.state),
        ..f.request.clone()
    };
    let now = store.item_source_children(&f.key, &updated).await.unwrap();
    assert!(
        matches!(&now.entries[..], [ItemSourceChild::File { identity, item, .. }]
        if identity.source_id == f.items["source-b"] && item.id == f.items["file-b"] && item.title == "changed")
    );
    assert_eq!(
        store
            .item_source_children_at(&f.key, &point, &f.request)
            .await
            .unwrap(),
        current
    );
    store.item_release_retained(&retained).await.unwrap();
}

#[tokio::test]
async fn full_path_or_filters_use_indexes_and_preserve_retained_source_witnesses() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    full_path_or_contract(&store).await;
    store.close().await.unwrap();
}

async fn full_path_or_contract(store: &Store) {
    let f = seed(store).await;
    let retained = store
        .item_retain_current(&f.key, "full-path-or")
        .await
        .unwrap();
    let changed = store
        .item_mutate(
            &f.key,
            "move-source",
            None,
            &[ItemMutation::SetProperty {
                item: ItemRef::Id(f.items["source-a"].clone()),
                key: "relative_path".into(),
                value: Some(json!("moved/leaf")),
            }],
        )
        .await
        .unwrap();
    for (prefix, source_predicate) in super::plan_tests::full_path_candidates() {
        for (point, version, expected_sources) in [
            (
                ItemReadPoint::Current,
                ItemReadVersion::from(&changed.state),
                vec!["source-b"],
            ),
            (
                ItemReadPoint::Retained(retained.clone()),
                f.request.expected.clone(),
                vec!["source-a", "source-b"],
            ),
        ] {
            let mut request = f.request.clone();
            request.expected = version;
            request.identity = Some(ItemSourceChildIdentity::Files {
                source_predicate: source_predicate.clone(),
                // A leaf token's candidates constrain only the owner; name_filter
                // preserves the File-side OR of true predicates as well.
                file_predicate: ItemPredicate::Or {
                    predicates: vec![ItemPredicate::default()],
                },
            });
            let page = store
                .item_source_children_at(&f.key, &point, &request)
                .await
                .unwrap();
            assert_eq!(
                page.entries.len(),
                expected_sources.len() * 3,
                "{source_predicate:?}"
            );
            assert!(page.through.is_empty() && !page.has_more);
            let actual: BTreeSet<_> = page
                .entries
                .iter()
                .map(|entry| {
                    let ItemSourceChild::File { identity, .. } = entry else {
                        panic!("unexpected directory")
                    };
                    assert_eq!(identity.path_id, f.items["path"]);
                    identity.source_id.clone()
                })
                .collect();
            assert_eq!(
                actual,
                expected_sources
                    .iter()
                    .map(|source| f.items[*source].clone())
                    .collect::<BTreeSet<_>>()
            );
            if store.connection.get_database_backend() == DbBackend::Sqlite {
                let plan = store
                    .item_source_children_explain_at(&f.key, &point, &request)
                    .await
                    .unwrap();
                hydration_seeks(&plan, matches!(point, ItemReadPoint::Retained(_)));
                let current_index = if prefix {
                    "weft_item_property_value_prefix"
                } else {
                    "weft_item_property_lookup"
                };
                let history_index = if prefix {
                    "weft_item_property_history_value_prefix"
                } else {
                    "weft_item_property_history_query_0"
                };
                for index in std::iter::once(current_index)
                    .chain(matches!(point, ItemReadPoint::Retained(_)).then_some(history_index))
                {
                    assert!(
                        plan.iter()
                            .any(|line| line.starts_with("SEARCH filename_value ")
                                && line.contains(index)
                                && line.contains("path_id=?")),
                        "{source_predicate:?}: {plan:#?}"
                    );
                }
                for alias in ["i", "source_path_t0", "path_unit"] {
                    assert!(
                        !plan
                            .iter()
                            .any(|line| line.starts_with(&format!("SCAN {alias} "))
                                || line == &format!("SCAN {alias}")),
                        "{source_predicate:?}: {plan:#?}"
                    );
                }
            }
        }
    }
    store.item_release_retained(&retained).await.unwrap();
}

#[tokio::test]
async fn files_probe_overflow_after_complete_qualification() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    overflow_contract(&store).await;
    store.close().await.unwrap();
}

async fn overflow_contract(store: &Store) {
    let mut f = seed(store).await;
    if let Some(ItemSourceChildIdentity::Files {
        source_predicate, ..
    }) = &mut f.request.identity
    {
        *source_predicate = ItemPredicate::Ids {
            ids: vec![f.items["source-a"].clone()],
        };
    }
    // 126 extra qualified bindings plus the original two equals a complete 128.
    // 129 nonmatching File bindings must not consume the overflow probe.
    let mut mutations = Vec::new();
    for (prefix, count, file) in [("matching", 126, "file-a"), ("wrong", 129, "wrong-file")] {
        for n in 0..count {
            mutations.push(link(
                &format!("{prefix}-{n}"),
                ItemRef::Id(f.items["path"].clone()),
                ItemRef::Id(f.items[file].clone()),
                "bytes",
            ));
        }
    }
    let changed = store
        .item_mutate(&f.key, "at-limit", None, &mutations)
        .await
        .unwrap();
    f.request.expected = ItemReadVersion::from(&changed.state);
    let page = store
        .item_source_children(&f.key, &f.request)
        .await
        .unwrap();
    assert_eq!(page.entries.len(), 128);
    assert!(page.through.is_empty() && !page.has_more);
    let retained = store.item_retain_current(&f.key, "at-limit").await.unwrap();
    let changed = store
        .item_mutate(
            &f.key,
            "overflow",
            None,
            &[link(
                "overflow",
                ItemRef::Id(f.items["path"].clone()),
                ItemRef::Id(f.items["file-a"].clone()),
                "bytes",
            )],
        )
        .await
        .unwrap();
    let overflow = ItemSourceChildrenRequest {
        expected: ItemReadVersion::from(&changed.state),
        ..f.request.clone()
    };
    assert!(matches!(
        store.item_source_children(&f.key, &overflow).await,
        Err(ItemError::Capacity)
    ));
    assert_eq!(
        store
            .item_source_children_at(
                &f.key,
                &ItemReadPoint::Retained(retained.clone()),
                &f.request
            )
            .await
            .unwrap(),
        page
    );
    store.item_release_retained(&retained).await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_source_files_semantics_retained_and_overflow() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    Store::migrate(&url).await.unwrap();
    let store = Store::open(&url).await.unwrap();
    bound_occurrences_contract(&store).await;
    full_path_or_contract(&store).await;
    overflow_contract(&store).await;
    store.close().await.unwrap();
}
