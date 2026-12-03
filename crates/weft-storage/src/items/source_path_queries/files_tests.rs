//! Complete File buckets preserve occurrence witnesses in one live snapshot.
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

fn hydration_seeks(plan: &[String]) {
    let edge_probes: Vec<_> = plan
        .iter()
        .filter(|line| line.starts_with("SEARCH hydration_edge "))
        .collect();
    assert_eq!(edge_probes.len(), 1, "{plan:#?}");
    for probe in edge_probes {
        assert!(probe.contains("space_id=? AND edge_id=?"), "{plan:#?}");
    }
    // Use the bounded page's local keys as the outer loop.
    let start = plan
        .iter()
        .position(|line| line == "SCAN page_keys")
        .unwrap();
    let probes = &plan[start + 1..];
    let current = "hydration_item";
    assert!(
        probes[0].starts_with(&format!("SEARCH {current} ")) && probes[0].contains("rowid=?"),
        "{plan:#?}"
    );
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

fn indexed_string(name: &str) -> ItemMutation {
    let mut schema = create(
        name,
        json!({"definition": ItemPropertyDefinition {
            name: name.into(),
            value_index: true,
            value_type: ItemSchemaValueType::String,
            cardinality: ItemSchemaCardinality::One,
            ref_types: vec![],
        }}),
    );
    if let ItemMutation::Create { types, .. } = &mut schema {
        types.push(PROPERTY_SCHEMA_TYPE.into());
    }
    schema
}

async fn seed(store: &Store) -> Fixture {
    let key = ItemSpaceKey {
        app_id: "source-files".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    };
    let mut mutations = vec![
        indexed_string("relative_path"),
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

fn assert_string_owner_seek(plan: &[String], alias: &str) {
    let accesses: Vec<_> = plan
        .iter()
        .filter(|line| line.split_whitespace().nth(1) == Some(alias))
        .collect();
    let keys = "(space_id=? AND owner_kind=? AND owner_key=? AND path_id=?";
    assert!(
        accesses
            .iter()
            .any(|line| line.contains("INDEX weft_item_eav_str_owner ") && line.contains(keys)),
        "{alias}: {accesses:?}"
    );
    assert!(
        accesses
            .iter()
            .all(|line| line.starts_with("SEARCH ") && line.contains(keys)),
        "{alias}: {accesses:?}"
    );
}

#[tokio::test]
async fn sqlite_source_and_group_witnesses_seek_the_known_owner_before_and_after_analyze() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let f = seed(&store).await;
    let mut directory = f.request.clone();
    directory.identity = None;
    let changed = store
        .item_mutate(
            &f.key,
            "directory-component",
            None,
            &[
                indexed_string("directory_component"),
                ItemMutation::SetProperty {
                    item: ItemRef::Id(f.items["directory"].clone()),
                    key: "directory_component".into(),
                    value: Some(json!("nested")),
                },
            ],
        )
        .await
        .unwrap();
    directory.expected = ItemReadVersion::from(&changed.state);
    let root = ItemSourceChildrenRequest {
        position: None,
        ..directory.clone()
    };
    let prefix = ItemSourceChildrenRequest {
        identity: Some(Identity::DirectoryPrefix {
            value_prefix: "n".into(),
            component_path: vec!["directory_component".into()],
        }),
        ..directory.clone()
    };
    for analyze in [false, true] {
        if analyze {
            store
                .connection
                .execute_unprepared("ANALYZE")
                .await
                .unwrap();
        }
        let statistics = Query::select()
            .column("name")
            .from("sqlite_schema")
            .and_where(Expr::col("name").eq("sqlite_stat1"))
            .take();
        assert_eq!(
            store
                .connection
                .query_one(&statistics)
                .await
                .unwrap()
                .is_some(),
            analyze
        );
        for request in [&root, &directory, &prefix] {
            let plan = store
                .item_source_children_explain(&f.key, request)
                .await
                .unwrap();
            assert_string_owner_seek(&plan, "path_value");
            assert_string_owner_seek(&plan, "other_path");
            if request.identity.is_some() {
                assert_string_owner_seek(&plan, "component_value");
                let page = store.item_source_children(&f.key, request).await.unwrap();
                assert_eq!(page.entries.len(), 1);
            }
        }
        let tx = store.item_query_snapshot().await.unwrap();
        let input = QuerySource::resolve(&tx, &f.key).await.unwrap();
        let date = date_queries::DateUnitPlan::new(
            &input,
            &f.key,
            &DateQuery {
                query: ItemQuery::matching(ItemPredicate::default()),
                unit: DateUnitSelector::Identity,
                fields: vec![DateField {
                    name: "when".into(),
                    source: DateSourceSelector::Unit,
                    instant_path: Some(vec!["when".into()]),
                    civil_path: None,
                }],
                reduce: DateSourceReduce::Earliest,
                constraints: vec![],
                group_tz: DateTimeZone::Fixed { seconds: 0 },
                generation: "group".into(),
            },
            &DateMemberFilter::InstantRange {
                start_ms: 0,
                end_ms: 10,
            },
        )
        .unwrap();
        for (alias, value) in [
            ("group_value", date_queries::GroupValue::Missing),
            (
                "source_group_property",
                date_queries::GroupValue::Scalar {
                    kind: Expr::val("string"),
                    data: Expr::val(b"parent/leaf".to_vec()),
                },
            ),
        ] {
            let correlation = date_queries::GroupCorrelation {
                selector: ItemGroupSelector::Property {
                    source: DateSourceSelector::Unit,
                    path: directory.path.clone(),
                },
                value,
            };
            let select = date
                .correlated(
                    physical_keys::uuid_bytes(&f.items["unit"]).unwrap().into(),
                    &correlation,
                )
                .unwrap();
            let plan = query_dsl::explain(&tx, select).await.unwrap();
            assert_string_owner_seek(&plan, alias);
        }
        tx.rollback().await.unwrap();
    }
    store.close().await.unwrap();
}

#[tokio::test]
async fn files_keep_every_bound_occurrence_after_changes() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    bound_occurrences_contract(&store).await;
    store.close().await.unwrap();
}

#[tokio::test]
async fn source_prefix_pages_preserve_names_and_bindings_with_either_index() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    source_prefix_pages(&store).await;
    store.close().await.unwrap();
}

async fn source_prefix_pages(store: &Store) {
    let f = seed(store).await;
    let first = "é".repeat(33);
    let mut setup = Vec::new();
    for (source, relative) in [
        ("source-a", "selected/leaf"),
        ("source-b", "selected/leaf"),
        ("directory", "selected/nested/leaf"),
        ("outside", "selected/hidden"),
        ("other", "selected/other-namespace"),
        ("unowned", "selected/unowned"),
    ] {
        setup.push(ItemMutation::SetProperty {
            item: ItemRef::Id(f.items[source].clone()),
            key: "relative_path".into(),
            value: Some(json!(format!("{first}/{relative}"))),
        });
    }
    // A linked, selected Source with the same 64-byte index key belongs to a
    // different directory. The full byte prefix must still exclude it.
    setup.extend([
        create(
            "sibling",
            json!({"relative_path": format!("{first}/selected-sibling/leaf")}),
        ),
        link(
            "sibling-namespace",
            ItemRef::Temp("sibling".into()),
            ItemRef::Id(f.items["namespace"].clone()),
            "namespace",
        ),
        link(
            "sibling-selected",
            ItemRef::Id(f.items["unit"].clone()),
            ItemRef::Temp("sibling".into()),
            "source",
        ),
        link(
            "sibling-path",
            ItemRef::Temp("sibling".into()),
            ItemRef::Id(f.items["path"].clone()),
            "owned-path",
        ),
    ]);
    for index in 0..32 {
        let name = format!("namespace-only-{index}");
        setup.push(create(&name, json!({})));
        setup.push(link(
            &format!("edge-{index}"),
            ItemRef::Temp(name),
            ItemRef::Id(f.items["namespace"].clone()),
            "namespace",
        ));
    }
    let state = store
        .item_mutate(&f.key, "long-source-prefix", None, &setup)
        .await
        .unwrap()
        .state;
    let mut request = ItemSourceChildrenRequest {
        position: Some(ItemSourcePathPosition {
            namespace_id: f.items["namespace"].clone(),
            components: vec![first.clone(), "selected".into()],
        }),
        identity: None,
        limit: 2,
        expected: ItemReadVersion::from(&state),
        ..f.request
    };
    let mut narrow = Vec::new();
    for prefix_first in [true, false] {
        if !prefix_first {
            // Raw prefix visits now outnumber namespace edges. These Sources
            // belong to different paths and cannot alter the directory.
            let noise: Vec<_> = (0..40)
                .map(|index| {
                    create(
                        &format!("prefix-only-{index}"),
                        json!({
                            "relative_path": format!("{first}/selected-sibling/{index}")
                        }),
                    )
                })
                .collect();
            let changed = store
                .item_mutate(&f.key, "broad-source-prefix", None, &noise)
                .await
                .unwrap();
            request.expected = ItemReadVersion::from(&changed.state);
        }
        request.after.clear();
        if store.connection.get_database_backend() == DbBackend::Sqlite {
            let plan = store
                .item_source_children_explain(&f.key, &request)
                .await
                .unwrap();
            let path = plan
                .iter()
                .position(|step| step.starts_with("SEARCH path_value "))
                .unwrap();
            let namespace = plan
                .iter()
                .position(|step| step.starts_with("SEARCH namespace_e0 "))
                .unwrap();
            assert_eq!(path < namespace, prefix_first, "{plan:#?}");
        }
        let mut entries = Vec::new();
        for number in 0..4 {
            let page = store.item_source_children(&f.key, &request).await.unwrap();
            assert_eq!(page.has_more, number < 3);
            entries.extend(page.entries);
            request.after = page.through;
        }
        let end = store.item_source_children(&f.key, &request).await.unwrap();
        assert!(!end.has_more && end.entries.is_empty());
        assert_eq!(entries.len(), 7);
        if prefix_first {
            let files: Vec<_> = entries
                .iter()
                .filter_map(|entry| match entry {
                    ItemSourceChild::File {
                        identity,
                        component,
                        item,
                        edge,
                    } => {
                        assert_eq!(component, "leaf");
                        assert_eq!(identity.namespace_id, f.items["namespace"]);
                        assert_eq!(identity.path_id, f.items["path"]);
                        assert_eq!(identity.edge_id, edge.id);
                        assert_eq!(edge.child, item.id);
                        Some((identity.source_id.clone(), item.id.clone()))
                    }
                    _ => None,
                })
                .collect();
            let expected: BTreeSet<_> = ["source-a", "source-b"]
                .into_iter()
                .flat_map(|source| {
                    ["file-a", "file-b", "wrong-file"]
                        .map(|file| (f.items[source].clone(), f.items[file].clone()))
                })
                .collect();
            assert_eq!(files.len(), expected.len());
            assert_eq!(files.into_iter().collect::<BTreeSet<_>>(), expected);
            narrow = entries;
        } else {
            assert_eq!(entries, narrow);
        }
    }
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
        hydration_seeks(&hash_plan);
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
}

#[tokio::test]
async fn full_path_or_filters_use_indexes_and_preserve_source_witnesses() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    full_path_or_contract(&store).await;
    store.close().await.unwrap();
}

async fn full_path_or_contract(store: &Store) {
    let f = seed(store).await;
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
    for (_prefix, source_predicate) in super::plan_tests::full_path_candidates() {
        {
            let version = ItemReadVersion::from(&changed.state);
            let expected_sources = ["source-b"];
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
            let page = store.item_source_children(&f.key, &request).await.unwrap();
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
                    .item_source_children_explain(&f.key, &request)
                    .await
                    .unwrap();
                hydration_seeks(&plan);
                let probes = plan.iter().filter(|line| {
                    line.starts_with("SEARCH filename_value ")
                        && line.contains("path_id=?")
                        && line.contains("value_key")
                });
                let seeks: Vec<_> = probes.collect();
                assert!(
                    seeks.iter().any(|line| line.contains("USING PRIMARY KEY")),
                    "{plan:#?}"
                );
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
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_source_files_semantics_and_overflow() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    Store::migrate(&url).await.unwrap();
    let store = Store::open(&url).await.unwrap();
    source_prefix_pages(&store).await;
    bound_occurrences_contract(&store).await;
    full_path_or_contract(&store).await;
    overflow_contract(&store).await;
    store.close().await.unwrap();
}
