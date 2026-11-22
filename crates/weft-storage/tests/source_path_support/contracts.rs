use super::*;

pub async fn all(store: &Store) {
    let f = seed(store, "children").await;
    let current = ItemReadPoint::Current;
    let root = f.request(None);
    let namespaces = pages(store, &f.key, &current, root.clone()).await;
    let mut expected = vec![f.id("namespace-a"), f.id("namespace-b")];
    expected.sort();
    assert_eq!(
        namespaces
            .iter()
            .map(|entry| match entry {
                ItemSourceChild::Namespace { item } => item.id.as_str(),
                _ => panic!("expected namespaces"),
            })
            .collect::<Vec<_>>(),
        expected
    );
    assert!(
        !store
            .item_source_children_explain(&f.key, &root)
            .await
            .unwrap()
            .is_empty()
    );
    let base = f.request(Some(f.position("namespace-a", &[])));
    let roots = pages(store, &f.key, &current, base.clone()).await;
    let components: Vec<_> = roots
        .iter()
        .map(|entry| match entry {
            ItemSourceChild::Directory { position } => position.components.last().unwrap().clone(),
            ItemSourceChild::File { component, .. } => component.clone(),
            _ => panic!("unexpected namespace"),
        })
        .collect();
    assert_eq!(
        components,
        [
            "abc".into(),
            "abc".into(),
            "abcd".into(),
            "d000".into(),
            long_component("1"),
            long_component("2"),
            "猫".into()
        ]
    );
    assert!(matches!(&roots[0], ItemSourceChild::Directory { .. }));
    assert!(matches!(&roots[1], ItemSourceChild::File { .. }));
    assert_eq!(components.iter().filter(|p| p.as_str() == "abc").count(), 2);
    let abc = f.request(Some(f.position("namespace-a", &["abc"])));
    let files = pages(store, &f.key, &current, abc.clone()).await;
    let mut expected = vec![
        f.id("first-a").to_owned(),
        f.id("first-b").to_owned(),
        f.id("second").to_owned(),
    ];
    expected.sort();
    assert_eq!(source_ids(&files), expected);
    assert!(files.iter().all(|entry| matches!(entry, ItemSourceChild::File { item, .. } if item.id == f.id("shared-file"))));
    let shared: Vec<_> = files
        .iter()
        .filter_map(|entry| match entry {
            ItemSourceChild::File {
                identity,
                component,
                ..
            } if component == "first.txt" => Some(identity),
            _ => None,
        })
        .collect();
    assert_eq!(shared.len(), 2);
    assert_ne!(shared[0].source_id, shared[1].source_id);
    assert_eq!(shared[0].path_id, shared[1].path_id);
    assert_eq!(shared[0].edge_id, shared[1].edge_id);
    let other = f.request(Some(f.position("namespace-b", &["abc"])));
    let other_files = pages(store, &f.key, &current, other.clone()).await;
    assert_eq!(source_ids(&other_files), [f.id("other-namespace")]);

    for (request, entries) in [
        (&root, &namespaces),
        (&base, &roots),
        (&abc, &files),
        (&other, &other_files),
    ] {
        for entry in entries {
            let exact = ItemSourceChildrenRequest {
                identity: Some(identity(entry)),
                after: String::new(),
                limit: 128,
                ..request.clone()
            };
            let found = store.item_source_children(&f.key, &exact).await.unwrap();
            assert_eq!(found.entries, [entry.clone()]);
            assert!(!found.has_more);
        }
    }
    let mut wrong = abc.clone();
    wrong.identity = Some(identity(&other_files[0]));
    assert!(
        store
            .item_source_children(&f.key, &wrong)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    wrong.identity = Some(ItemSourceChildIdentity::Directory {
        position: f.position("namespace-a", &["abcd", "no-child"]),
    });
    assert!(
        store
            .item_source_children(&f.key, &wrong)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    let empty = f.request(Some(f.position("namespace-a", &["ab"])));
    assert!(pages(store, &f.key, &current, empty).await.is_empty());
    let unicode = f.request(Some(f.position("namespace-a", &["猫", "e\u{301}"])));
    assert!(
        matches!(&pages(store, &f.key, &current, unicode).await[0], ItemSourceChild::File { component, .. } if component == "🙂.jpg")
    );
    let precomposed = f.request(Some(f.position("namespace-a", &["猫", "é"])));
    assert!(pages(store, &f.key, &current, precomposed).await.is_empty());
    let deep = ItemSourcePathPosition {
        namespace_id: f.id("namespace-a").into(),
        components: deep_components(),
    };
    assert!(
        matches!(&pages(store, &f.key, &current, f.request(Some(deep))).await[0], ItemSourceChild::File { component, .. } if component == "leaf")
    );
    let long = ItemSourcePathPosition {
        namespace_id: f.id("namespace-a").into(),
        components: vec![long_component("2")],
    };
    assert_eq!(
        source_ids(&pages(store, &f.key, &current, f.request(Some(long))).await),
        [f.id("long-2")]
    );
    dated_and_grouped(store, &f, &abc).await;
    missing_source_group(store).await;
    source_group_suffix(store).await;
    qualified_sources(store).await;
    namespace_anchor_paging(store).await;
    directory_anchor_fallback(store).await;
    admission(store, &f, &base).await;
    liveness(store, &f, &abc).await;
}

fn edge_filter(stage: &str) -> ItemEdgePredicate {
    ItemFilter {
        types: vec![],
        properties: [
            property_filter("stage", stage),
            property_filter("permit", "yes"),
        ]
        .into(),
    }
    .into()
}

fn property_filter(path: &str, value: &str) -> ItemPropertyFilter {
    ItemPropertyFilter {
        path: vec![path.into()],
        operator: ItemPropertyOperator::Eq,
        value: ItemScalar::String(value.into()),
    }
}

fn qualified_link(
    name: &str,
    from: &str,
    to: &str,
    relation: &str,
    stage: &str,
    permit: &str,
) -> ItemMutation {
    let mut edge = link(name, from, to, relation);
    if let ItemMutation::Link { properties, .. } = &mut edge {
        *properties = serde_json::from_value(json!({"stage":stage,"permit":permit})).unwrap();
    }
    edge
}

/// Every rejected path violates one gate; the two accepted paths exercise both
/// arms of the query's OR. Original traversal targets differ from the unit.
pub(super) async fn qualification_fixture(
    store: &Store,
    label: &str,
) -> (Fixture, ItemSourceChildrenRequest) {
    let key = ItemSpaceKey {
        app_id: "source-path-qualification".into(),
        workspace_id: format!("{label}-{}", uuid::Uuid::now_v7()),
    };
    let mut mutations = vec![
        create("selection-root", "collection", json!({})),
        create("other-root", "collection", json!({})),
        create("namespace-a", "namespace", json!({})),
        create("namespace-rejected", "namespace", json!({})),
        create("shared-path", "path", json!({})),
        file("shared-file"),
        link("shared-binding", "shared-path", "shared-file", "bytes"),
        create(
            "index-directory_components",
            PROPERTY_SCHEMA_TYPE,
            json!({"definition": component_definition(true)}),
        ),
    ];
    for property in [
        "relative_path",
        "role",
        "choice",
        "status",
        "unit_state",
        "stage",
        "permit",
    ] {
        mutations.push(index(property, ItemSchemaValueType::String));
    }
    for case in [
        "accepted",
        "alternate",
        "query-scope",
        "query-type",
        "query-or",
        "query-not",
        "query-edge",
        "unit",
        "incoming-target",
        "incoming-edge",
        "outgoing-target",
        "outgoing-edge",
        "split-edge",
    ] {
        let unit = format!("unit-{case}");
        let bridge = format!("bridge-{case}");
        let source = format!("source-{case}");
        let namespace = if matches!(case, "accepted" | "alternate") {
            "namespace-a"
        } else {
            "namespace-rejected"
        };
        mutations.extend([
            create(&unit, if case == "query-type" { "other" } else { "work" }, json!({
                "role":"unit",
                "choice":match case { "alternate" => "fallback", "query-or" => "neither", _ => "primary" },
                "status":if case == "query-not" { "blocked" } else { "active" },
                "unit_state":if case == "unit" { "waiting" } else { "ready" },
            })),
            create(&bridge, "bridge", json!({"role":if case == "incoming-target" { "wrong" } else { "bridge" }})),
            create(&source, "source", json!({
                "role":if case == "outgoing-target" { "wrong" } else { "source" },
                "relative_path":format!("pick/{case}.txt"),"directory_components":["pick"],
            })),
            qualified_link(&format!("selected-{case}"), if case == "query-scope" { "other-root" } else { "selection-root" }, &unit, "selected", if case == "query-edge" { "wrong" } else { "selection" }, "yes"),
            qualified_link(&format!("incoming-{case}"), &bridge, &unit, "member", if case == "incoming-edge" { "wrong" } else { "incoming" }, if case == "split-edge" { "no" } else { "yes" }),
            qualified_link(&format!("outgoing-{case}"), &bridge, &source, "source", if case == "outgoing-edge" { "wrong" } else { "outgoing" }, "yes"),
            link(&format!("namespace-{case}"), &source, namespace, "namespace"),
            link(&format!("path-{case}"), &source, "shared-path", "owned-path"),
        ]);
        if case == "split-edge" {
            // Neither parallel assertion satisfies both incoming-edge filters.
            mutations.push(qualified_link(
                "incoming-split-other",
                &bridge,
                &unit,
                "member",
                "wrong",
                "yes",
            ));
        }
    }
    let made = store
        .item_mutate(&key, "qualification", None, &mutations)
        .await
        .unwrap();
    let f = Fixture {
        key,
        version: ItemReadVersion::from(&made.state),
        items: made.created_items,
        edges: made.created_edges,
    };
    let mut request = f.request(Some(f.position("namespace-a", &["pick"])));
    request.source_steps = vec![
        DateRelationStep {
            relation: "member".into(),
            direction: ItemRelationDirection::Incoming,
            edge_predicate: edge_filter("incoming"),
            target_predicate: equal("role", "bridge"),
        },
        DateRelationStep {
            relation: "source".into(),
            direction: ItemRelationDirection::Outgoing,
            edge_predicate: edge_filter("outgoing"),
            target_predicate: equal("role", "source"),
        },
    ];
    request.scope.selection = ItemSelection::Query {
        query: ItemQuery {
            scope: ItemQueryScope::Reachable {
                root: f.id("selection-root").into(),
                relation: "selected".into(),
                direction: ItemRelationDirection::Outgoing,
                depth: ItemQueryDepth::UpTo { hops: 1 },
                include_self: false,
            },
            predicate: ItemPredicate::And {
                predicates: vec![
                    ItemFilter {
                        types: vec!["work".into()],
                        properties: vec![],
                    }
                    .into(),
                    ItemPredicate::Or {
                        predicates: vec![equal("choice", "primary"), equal("choice", "fallback")],
                    },
                    ItemPredicate::Not {
                        predicate: Box::new(equal("status", "blocked")),
                    },
                    ItemPredicate::Exists {
                        relation: "selected".into(),
                        direction: ItemRelationDirection::Incoming,
                        edge_predicate: edge_filter("selection"),
                        target_predicate: Box::new(ItemPredicate::Ids {
                            ids: vec![f.id("selection-root").into()],
                        }),
                    },
                ],
            },
            order: vec![],
        },
    };
    request.scope.unit_predicate = ItemPredicate::And {
        predicates: vec![equal("role", "unit"), equal("unit_state", "ready")],
    };
    (f, request)
}

async fn qualified_sources(store: &Store) {
    let (f, request) = qualification_fixture(store, "current").await;
    let current = ItemReadPoint::Current;
    let files = pages(store, &f.key, &current, request.clone()).await;
    let mut expected = vec![
        f.id("source-accepted").to_owned(),
        f.id("source-alternate").to_owned(),
    ];
    expected.sort();
    assert_eq!(source_ids(&files), expected);
    let mut unit_group = request.clone();
    unit_group.scope.groups.push(ItemGroupConstraint {
        selector: ItemGroupSelector::Property {
            source: DateSourceSelector::Unit,
            path: vec!["choice".into()],
        },
        key: ItemGroupKey::Scalar {
            value: ItemScalar::String("primary".into()),
        },
    });
    assert_eq!(
        source_ids(&pages(store, &f.key, &current, unit_group.clone()).await),
        [f.id("source-accepted")]
    );
    unit_group.scope.groups[0].key = ItemGroupKey::Missing;
    assert!(pages(store, &f.key, &current, unit_group).await.is_empty());
    for entry in &files {
        let exact = ItemSourceChildrenRequest {
            identity: Some(identity(entry)),
            ..request.clone()
        };
        assert_eq!(
            store
                .item_source_children(&f.key, &exact)
                .await
                .unwrap()
                .entries,
            [entry.clone()]
        );
    }
    let namespaces = pages(
        store,
        &f.key,
        &current,
        ItemSourceChildrenRequest {
            position: None,
            ..request.clone()
        },
    )
    .await;
    assert!(
        matches!(namespaces.as_slice(), [ItemSourceChild::Namespace { item }] if item.id == f.id("namespace-a"))
    );
    for (namespace, accepted) in [("namespace-a", true), ("namespace-rejected", false)] {
        let known = ItemSourceChildrenRequest {
            position: Some(f.position(namespace, &["pick"])),
            ..request.clone()
        };
        let children = pages(store, &f.key, &current, known).await;
        assert_eq!(children, if accepted { files.clone() } else { vec![] });
        let exact = ItemSourceChildrenRequest {
            position: None,
            identity: Some(ItemSourceChildIdentity::Namespace {
                namespace_id: f.id(namespace).into(),
            }),
            ..request.clone()
        };
        assert_eq!(
            store
                .item_source_children(&f.key, &exact)
                .await
                .unwrap()
                .entries,
            if accepted { namespaces.clone() } else { vec![] }
        );
        for lookup in [
            directory_hash(&f, namespace, &[], "pick"),
            hash::directory_prefix(&f, namespace, &[], "pi"),
        ] {
            let lookup = ItemSourceChildrenRequest {
                scope: request.scope.clone(),
                source_steps: request.source_steps.clone(),
                ..lookup
            };
            let page = store.item_source_children(&f.key, &lookup).await.unwrap();
            assert_eq!(
                page.entries,
                if accepted {
                    vec![ItemSourceChild::Directory {
                        position: f.position(namespace, &["pick"]),
                    }]
                } else {
                    vec![]
                }
            );
            assert_eq!(page.version, f.version);
            assert!(!page.has_more);
            assert!(page.through.is_empty());
        }
    }
    projected_dated_units(store, &f, &request).await;
}

async fn projected_dated_units(store: &Store, f: &Fixture, base: &ItemSourceChildrenRequest) {
    let edge = |name: &str, parent: ItemRef, child: ItemRef, relation: &str, stage: &str| {
        ItemMutation::Link {
            temp_id: name.into(),
            parent,
            child,
            relation: relation.into(),
            types: vec![],
            name: name.into(),
            properties: serde_json::from_value(json!({"stage":stage,"permit":"yes"})).unwrap(),
            order: ItemOrderTarget::End,
        }
    };
    let mut mutations = vec![
        index("day", ItemSchemaValueType::Integer),
        index("unit_ref", ItemSchemaValueType::Ref),
        create(
            "projected-late",
            "source",
            json!({"role":"source","day":1000,"relative_path":"pick/projected.txt","directory_components":["pick"]}),
        ),
        edge(
            "projected-source",
            ItemRef::Id(f.id("bridge-accepted").into()),
            ItemRef::Temp("projected-late".into()),
            "source",
            "outgoing",
        ),
        edge(
            "projected-namespace",
            ItemRef::Temp("projected-late".into()),
            ItemRef::Id(f.id("namespace-a").into()),
            "namespace",
            "namespace",
        ),
        edge(
            "projected-path",
            ItemRef::Temp("projected-late".into()),
            ItemRef::Id(f.id("shared-path").into()),
            "owned-path",
            "path",
        ),
    ];
    for case in ["accepted", "alternate", "unit", "query-type"] {
        let origin = format!("origin-{case}");
        mutations.extend([
            create(&origin, "representation", json!({
                "role":"origin", "choice":if case == "alternate" { "rejected" } else { "selected" },
                "unit_ref":f.id(&format!("unit-{case}")),
            })),
            edge(&format!("projection-{case}"), ItemRef::Id(f.id(&format!("bridge-{case}")).into()), ItemRef::Temp(origin), "projection", "projection"),
            ItemMutation::SetProperty {
                item: ItemRef::Id(f.id(&format!("source-{case}")).into()), key: "day".into(),
                value: Some(json!(if case == "accepted" { 0 } else { 1000 })),
            },
        ]);
    }
    let made = store
        .item_mutate(&f.key, "projected-dates", None, &mutations)
        .await
        .unwrap();
    let origin_predicate = |choice| ItemPredicate::And {
        predicates: vec![equal("role", "origin"), equal("choice", choice)],
    };
    let mut request = base.clone();
    request.expected = ItemReadVersion::from(&made.state);
    request.scope.selection = ItemSelection::Query {
        query: ItemQuery {
            scope: ItemQueryScope::All,
            predicate: origin_predicate("selected"),
            order: vec![],
        },
    };
    let mut request = dated(
        &request,
        DateSourceSelector::Related {
            steps: request.source_steps.clone(),
            owner: DateSourceOwner::Target,
        },
        DateMemberFilter::All,
    );
    if let ItemSelection::Dated { selection, .. } = &mut request.scope.selection {
        selection.constraints.push(DateConstraint {
            field: selection.fields[0].clone(),
            reduce: DateSourceReduce::Earliest,
            filter: DateMemberFilter::CivilRange {
                start_day: 1000,
                end_day: 1001,
            },
        });
    }
    let target: ItemPredicate = ItemFilter {
        types: vec!["work".into()],
        properties: vec![],
    }
    .into();
    for unit in [
        DateUnitSelector::RelationPath {
            steps: vec![
                DateRelationStep {
                    relation: "projection".into(),
                    direction: ItemRelationDirection::Incoming,
                    edge_predicate: edge_filter("projection"),
                    target_predicate: equal("role", "bridge"),
                },
                DateRelationStep {
                    relation: "member".into(),
                    direction: ItemRelationDirection::Outgoing,
                    edge_predicate: edge_filter("incoming"),
                    target_predicate: target.clone(),
                },
            ],
        },
        DateUnitSelector::Ref {
            path: vec!["unit_ref".into()],
            target_predicate: target,
        },
    ] {
        let mut selected = request.clone();
        if let ItemSelection::Dated { selection, .. } = &mut selected.scope.selection {
            selection.unit = unit;
        }
        // Query predicates belong to origins, unit_predicate to projected units,
        // and the constraint to this Source, despite its day-zero sibling.
        assert_eq!(
            source_ids(&pages(store, &f.key, &ItemReadPoint::Current, selected.clone()).await),
            [made.created_items["projected-late"].clone()]
        );
        let rejected = ItemSourceChildrenRequest {
            position: Some(f.position("namespace-rejected", &["pick"])),
            ..selected.clone()
        };
        assert!(
            pages(store, &f.key, &ItemReadPoint::Current, rejected.clone())
                .await
                .is_empty()
        );
        for lookup in [
            directory_hash(f, "namespace-a", &[], "pick"),
            hash::directory_prefix(f, "namespace-a", &[], "pi"),
        ] {
            let lookup = ItemSourceChildrenRequest {
                scope: selected.scope.clone(),
                source_steps: selected.source_steps.clone(),
                expected: selected.expected.clone(),
                ..lookup
            };
            let page = store.item_source_children(&f.key, &lookup).await.unwrap();
            assert_eq!(
                page.entries,
                [ItemSourceChild::Directory {
                    position: f.position("namespace-a", &["pick"])
                }]
            );
            assert!(!page.has_more);
            assert!(page.through.is_empty());
        }
        // Each exclusion has a positive control, so projection cannot silently
        // discard origins, waiting units, or the wrong target type altogether.
        let mut other_origin = selected.clone();
        if let ItemSelection::Dated { selection, .. } = &mut other_origin.scope.selection {
            selection.query.predicate = origin_predicate("rejected");
        }
        assert_eq!(
            source_ids(&pages(store, &f.key, &ItemReadPoint::Current, other_origin).await),
            [f.id("source-alternate")]
        );
        let mut waiting = rejected.clone();
        waiting.scope.unit_predicate = equal("unit_state", "waiting");
        assert_eq!(
            source_ids(&pages(store, &f.key, &ItemReadPoint::Current, waiting).await),
            [f.id("source-unit")]
        );
        let mut untyped = rejected;
        if let ItemSelection::Dated { selection, .. } = &mut untyped.scope.selection {
            match &mut selection.unit {
                DateUnitSelector::RelationPath { steps } => {
                    steps.last_mut().unwrap().target_predicate = ItemPredicate::default()
                }
                DateUnitSelector::Ref {
                    target_predicate, ..
                } => *target_predicate = ItemPredicate::default(),
                DateUnitSelector::Identity => unreachable!(),
            }
        }
        assert_eq!(
            source_ids(&pages(store, &f.key, &ItemReadPoint::Current, untyped).await),
            [f.id("source-query-type")]
        );
        if let ItemSelection::Dated { selection, .. } = &selected.scope.selection {
            if matches!(selection.unit, DateUnitSelector::RelationPath { .. }) {
                for change_target in [false, true] {
                    let mut invalid_path = selected.clone();
                    if let ItemSelection::Dated { selection, .. } =
                        &mut invalid_path.scope.selection
                    {
                        if let DateUnitSelector::RelationPath { steps } = &mut selection.unit {
                            if change_target {
                                steps[0].target_predicate = equal("role", "unit");
                            } else {
                                steps[0].edge_predicate = edge_filter("other");
                            }
                        }
                    }
                    assert!(
                        pages(store, &f.key, &ItemReadPoint::Current, invalid_path)
                            .await
                            .is_empty()
                    );
                }
            }
        }
    }
}

async fn namespace_anchor_paging(store: &Store) {
    let key = ItemSpaceKey {
        app_id: "source-namespace-anchor".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    };
    let mut mutations = vec![
        index("relative_path", ItemSchemaValueType::String),
        create("work-a", "work", json!({})),
        create("namespace-a", "namespace", json!({})),
        create("namespace-b", "namespace", json!({})),
        create("namespace-invalid", "namespace", json!({})),
        create("path", "path", json!({})),
        file("file"),
        link("bytes", "path", "file", "bytes"),
    ];
    for source in ["source-0", "source-1", "source-2"] {
        mutations.extend([
            create(source, "source", json!({"relative_path":"dir/file"})),
            link(&format!("unit-{source}"), "work-a", source, "source"),
            link(&format!("path-{source}"), source, "path", "owned-path"),
            link(&format!("a-{source}"), source, "namespace-a", "namespace"),
            link(&format!("b-{source}"), source, "namespace-b", "namespace"),
            link(
                &format!("duplicate-{source}"),
                source,
                "namespace-a",
                "namespace",
            ),
        ]);
    }
    let made = store
        .item_mutate(&key, "anchors", None, &mutations)
        .await
        .unwrap();
    let mut f = Fixture {
        key,
        version: ItemReadVersion::from(&made.state),
        items: made.created_items,
        edges: made.created_edges,
    };
    let mut sources: Vec<_> = ["source-0", "source-1", "source-2"]
        .map(|s| f.id(s).to_owned())
        .into();
    sources.sort();
    // Force the smallest UUID to be invalid, independently of UUID allocation.
    let changed = store
        .item_mutate(
            &f.key,
            "invalidate-smallest",
            None,
            &[
                ItemMutation::SetProperty {
                    item: ItemRef::Id(sources[0].clone()),
                    key: "relative_path".into(),
                    value: Some(json!("dir/../file")),
                },
                ItemMutation::Link {
                    temp_id: "invalid-only".into(),
                    parent: ItemRef::Id(sources[0].clone()),
                    child: ItemRef::Id(f.id("namespace-invalid").into()),
                    relation: "namespace".into(),
                    types: vec![],
                    name: "invalid-only".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    f.version = ItemReadVersion::from(&changed.state);
    let request = f.request(None);
    let mut expected = vec![f.id("namespace-a"), f.id("namespace-b")];
    expected.sort();
    let mut next = request.clone();
    for (index, id) in expected.iter().enumerate() {
        let page = store.item_source_children(&f.key, &next).await.unwrap();
        assert!(
            matches!(page.entries.as_slice(), [ItemSourceChild::Namespace { item }] if item.id == *id)
        );
        assert_eq!(page.has_more, index == 0);
        let cursor: Value = serde_json::from_str(&page.through).unwrap();
        assert_eq!(cursor["position"]["anchor_source"], sources[1]);
        assert_eq!(cursor["position"]["namespace_id"], *id);
        // Resuming a namespace page resolves its component via that valid anchor.
        assert_eq!(
            store.item_source_children(&f.key, &next).await.unwrap(),
            page
        );
        next.after = page.through;
    }
    let done = store.item_source_children(&f.key, &next).await.unwrap();
    assert!(done.entries.is_empty());
    assert!(!done.has_more);
    assert_eq!(done.through, next.after);
    let wide = ItemSourceChildrenRequest {
        limit: 128,
        ..request.clone()
    };
    let wide = store.item_source_children(&f.key, &wide).await.unwrap();
    assert_eq!(
        wide.entries
            .iter()
            .map(|entry| match entry {
                ItemSourceChild::Namespace { item } => item.id.as_str(),
                _ => panic!("namespace"),
            })
            .collect::<Vec<_>>(),
        expected
    );
    for namespace in ["namespace-a", "namespace-b", "namespace-invalid"] {
        let exact = ItemSourceChildrenRequest {
            identity: Some(ItemSourceChildIdentity::Namespace {
                namespace_id: f.id(namespace).into(),
            }),
            ..request.clone()
        };
        let page = store.item_source_children(&f.key, &exact).await.unwrap();
        let expected: Vec<_> = wide.entries.iter().filter(|entry| matches!(entry, ItemSourceChild::Namespace { item } if item.id == f.id(namespace))).cloned().collect();
        assert_eq!(page.entries, expected);
        assert!(!page.has_more);
    }
}

async fn directory_anchor_fallback(store: &Store) {
    let key = ItemSpaceKey {
        app_id: "source-directory-anchor".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    };
    let mut mutations = vec![
        index("relative_path", ItemSchemaValueType::String),
        index("provider", ItemSchemaValueType::String),
        index("day", ItemSchemaValueType::Integer),
        create(
            "index-directory_components",
            PROPERTY_SCHEMA_TYPE,
            json!({"definition":component_definition(true)}),
        ),
        create("work-a", "work", json!({})),
        create("outside", "outside", json!({})),
        create("namespace-a", "namespace", json!({})),
        create("shared-path", "path", json!({})),
        create("dead-path", "path", json!({})),
        create("empty-path", "path", json!({})),
        file("shared-file"),
        link("bytes-a", "shared-path", "shared-file", "bytes"),
        link("bytes-b", "shared-path", "shared-file", "bytes"),
        link("dead-bytes", "dead-path", "shared-file", "bytes"),
    ];
    let mut candidates = BTreeMap::new();
    for (component, count) in [
        ("unselected", 3),
        ("dead-path", 3),
        ("no-file", 3),
        ("group", 3),
        ("date", 3),
        ("all-invalid", 3),
        ("sparse", 131),
    ] {
        let names: Vec<_> = (0..count).map(|n| format!("{component}-{n:03}")).collect();
        for source in &names {
            mutations.extend([
                create(source, "source", json!({"relative_path":format!("{component}/leaf"),"directory_components":[component],"provider":"keep","day":1000})),
                link(&format!("unit-{source}"), "work-a", source, "source"),
                link(&format!("namespace-{source}"), source, "namespace-a", "namespace"),
                link(&format!("path-{source}"), source, "shared-path", "owned-path"),
            ]);
        }
        candidates.insert(component, names);
    }
    // A file and a directory may have exactly the same visible component.
    mutations.extend([
        create("same-name-file", "source", json!({"relative_path":"dead-path","directory_components":[],"provider":"keep","day":1000})),
        link("unit-same-name", "work-a", "same-name-file", "source"),
        link("namespace-same-name", "same-name-file", "namespace-a", "namespace"),
        link("path-same-name", "same-name-file", "shared-path", "owned-path"),
    ]);
    let made = store
        .item_mutate(&key, "directory-candidates", None, &mutations)
        .await
        .unwrap();
    let mut f = Fixture {
        key,
        version: ItemReadVersion::from(&made.state),
        items: made.created_items,
        edges: made.created_edges,
    };
    for names in candidates.values_mut() {
        names.sort_by(|a, b| f.id(a).cmp(f.id(b)));
    }
    let id_link = |name: &str, from: &str, to: &str, relation: &str| ItemMutation::Link {
        temp_id: name.into(),
        parent: ItemRef::Id(f.id(from).into()),
        child: ItemRef::Id(f.id(to).into()),
        relation: relation.into(),
        types: vec![],
        name: name.into(),
        properties: Default::default(),
        order: ItemOrderTarget::End,
    };
    let mut changes = vec![];
    let mut anchors = BTreeMap::new();
    for (component, names) in &candidates {
        let rejected = match *component {
            "all-invalid" => 3,
            "sparse" => 129,
            _ => 1,
        };
        if *component != "all-invalid" {
            anchors.insert(*component, f.id(&names[rejected]).to_owned());
        }
        for (index, source) in names[..rejected].iter().enumerate() {
            let reason = match *component {
                "all-invalid" => ["unselected", "dead-path", "no-file"][index],
                "sparse" => "unselected",
                reason => reason,
            };
            match reason {
                "unselected" => changes.extend([
                    ItemMutation::Unlink {
                        edge_id: f.edges[&format!("unit-{source}")].clone(),
                    },
                    id_link(&format!("outside-{source}"), "outside", source, "source"),
                ]),
                "dead-path" | "no-file" => changes.extend([
                    ItemMutation::Unlink {
                        edge_id: f.edges[&format!("path-{source}")].clone(),
                    },
                    id_link(
                        &format!("invalid-path-{source}"),
                        source,
                        if reason == "dead-path" {
                            "dead-path"
                        } else {
                            "empty-path"
                        },
                        "owned-path",
                    ),
                ]),
                "group" => changes.push(ItemMutation::SetProperty {
                    item: ItemRef::Id(f.id(source).into()),
                    key: "provider".into(),
                    value: Some(json!("other")),
                }),
                "date" => changes.push(ItemMutation::SetProperty {
                    item: ItemRef::Id(f.id(source).into()),
                    key: "day".into(),
                    value: Some(json!(0)),
                }),
                _ => unreachable!(),
            }
        }
    }
    // These parallel traversals repeat the same Source/Path/File-edge tuple;
    // bytes-a and bytes-b are distinct occurrences and must both survive.
    for source in &candidates["unselected"][1..] {
        changes.extend([
            id_link(
                &format!("duplicate-unit-{source}"),
                "work-a",
                source,
                "source",
            ),
            id_link(
                &format!("duplicate-namespace-{source}"),
                source,
                "namespace-a",
                "namespace",
            ),
            id_link(
                &format!("duplicate-path-{source}"),
                source,
                "shared-path",
                "owned-path",
            ),
        ]);
    }
    changes.push(ItemMutation::Delete {
        item: ItemRef::Id(f.id("dead-path").into()),
    });
    let changed = store
        .item_mutate(&f.key, "reject-early-candidates", None, &changes)
        .await
        .unwrap();
    f.version = ItemReadVersion::from(&changed.state);
    let source = DateSourceSelector::Related {
        steps: vec![step("source")],
        owner: DateSourceOwner::Target,
    };
    let mut root = dated(
        &f.request(Some(f.position("namespace-a", &[]))),
        source.clone(),
        DateMemberFilter::CivilRange {
            start_day: 1000,
            end_day: 1001,
        },
    );
    root.scope.groups.push(ItemGroupConstraint {
        selector: ItemGroupSelector::Property {
            source,
            path: vec!["provider".into()],
        },
        key: ItemGroupKey::Scalar {
            value: ItemScalar::String("keep".into()),
        },
    });
    let expected = [
        ("date", 1),
        ("dead-path", 1),
        ("dead-path", 2),
        ("dead-path", 2),
        ("group", 1),
        ("no-file", 1),
        ("sparse", 1),
        ("unselected", 1),
    ];
    let mut next = root.clone();
    let mut entries = vec![];
    for (index, (component, kind)) in expected.iter().enumerate() {
        let page = store.item_source_children(&f.key, &next).await.unwrap();
        page.validate().unwrap();
        assert_eq!(page.version, f.version);
        assert_eq!(page.entries.len(), 1);
        assert_eq!(page.has_more, index + 1 < expected.len());
        let position = match &page.entries[0] {
            ItemSourceChild::Directory { position } => {
                assert_eq!(*kind, 1);
                assert_eq!(position, &f.position("namespace-a", &[component]));
                json!({"kind":1,"namespace_id":f.id("namespace-a"),"source_id":"","path_id":"","edge_id":"","anchor_source":anchors[component]})
            }
            ItemSourceChild::File {
                identity,
                component: name,
                item,
                ..
            } => {
                assert_eq!(*kind, 2);
                assert_eq!(name.as_str(), *component);
                assert_eq!(identity.source_id, f.id("same-name-file"));
                assert_eq!(identity.path_id, f.id("shared-path"));
                assert_eq!(item.id, f.id("shared-file"));
                json!({"kind":2,"namespace_id":identity.namespace_id,"source_id":identity.source_id,"path_id":identity.path_id,"edge_id":identity.edge_id,"anchor_source":identity.source_id})
            }
            _ => panic!("expected directory or file"),
        };
        let cursor: Value = serde_json::from_str(&page.through).unwrap();
        assert_eq!(cursor["position"], position);
        assert_eq!(
            store.item_source_children(&f.key, &next).await.unwrap(),
            page
        );
        next.after = page.through;
        entries.extend(page.entries);
    }
    let done = store.item_source_children(&f.key, &next).await.unwrap();
    assert!(done.entries.is_empty());
    assert!(!done.has_more);
    assert_eq!(done.through, next.after);
    let wide = store
        .item_source_children(
            &f.key,
            &ItemSourceChildrenRequest {
                limit: 128,
                ..root.clone()
            },
        )
        .await
        .unwrap();
    assert_eq!(wide.entries, entries);
    assert!(!wide.has_more);
    let mut bindings = vec![f.edges["bytes-a"].clone(), f.edges["bytes-b"].clone()];
    bindings.sort();
    assert_eq!(
        entries
            .iter()
            .filter_map(|entry| match entry {
                ItemSourceChild::File { identity, .. } => Some(identity.edge_id.clone()),
                _ => None,
            })
            .collect::<Vec<_>>(),
        bindings
    );
    for component in candidates.keys() {
        let expected = if anchors.contains_key(component) {
            vec![ItemSourceChild::Directory {
                position: f.position("namespace-a", &[component]),
            }]
        } else {
            vec![]
        };
        for lookup in [
            ItemSourceChildrenRequest {
                identity: Some(ItemSourceChildIdentity::Directory {
                    position: f.position("namespace-a", &[component]),
                }),
                ..root.clone()
            },
            directory_hash(&f, "namespace-a", &[], component),
            hash::directory_prefix(&f, "namespace-a", &[], component),
        ] {
            let lookup = ItemSourceChildrenRequest {
                scope: root.scope.clone(),
                ..lookup
            };
            let page = store.item_source_children(&f.key, &lookup).await.unwrap();
            assert_eq!(page.entries, expected);
            assert!(!page.has_more);
            if matches!(
                lookup.identity,
                Some(ItemSourceChildIdentity::Directory { .. })
            ) && !expected.is_empty()
            {
                let cursor: Value = serde_json::from_str(&page.through).unwrap();
                assert_eq!(cursor["position"]["anchor_source"], anchors[component]);
            }
        }
    }
    let files = pages(
        store,
        &f.key,
        &ItemReadPoint::Current,
        ItemSourceChildrenRequest {
            position: Some(f.position("namespace-a", &["unselected"])),
            ..root
        },
    )
    .await;
    let expected: Vec<_> = candidates["unselected"][1..]
        .iter()
        .flat_map(|source| {
            bindings
                .iter()
                .map(|edge| (f.id(source).to_owned(), edge.clone()))
        })
        .collect();
    let actual: Vec<_> = files
        .iter()
        .map(|entry| match entry {
            ItemSourceChild::File {
                identity,
                component,
                item,
                ..
            } => {
                assert_eq!(component, "leaf");
                assert_eq!(identity.path_id, f.id("shared-path"));
                assert_eq!(item.id, f.id("shared-file"));
                (identity.source_id.clone(), identity.edge_id.clone())
            }
            _ => panic!("expected file occurrence"),
        })
        .collect();
    assert_eq!(actual, expected);
}

pub(super) fn dated(
    request: &ItemSourceChildrenRequest,
    source: DateSourceSelector,
    filter: DateMemberFilter,
) -> ItemSourceChildrenRequest {
    let mut request = request.clone();
    let ItemSelection::Query { query } = &request.scope.selection else {
        panic!("query fixture")
    };
    request.scope.selection = ItemSelection::Dated {
        selection: DateQuery {
            query: query.clone(),
            unit: DateUnitSelector::Identity,
            fields: vec![DateField {
                name: "day".into(),
                source,
                instant_path: None,
                civil_path: Some(vec!["day".into()]),
            }],
            reduce: DateSourceReduce::Earliest,
            constraints: vec![],
            group_tz: DateTimeZone::Fixed { seconds: 0 },
            generation: "source-dates-1".into(),
        },
        filter,
    };
    request
}

async fn dated_and_grouped(store: &Store, f: &Fixture, abc: &ItemSourceChildrenRequest) {
    let source = DateSourceSelector::Related {
        steps: vec![step("source")],
        owner: DateSourceOwner::Target,
    };
    let dates = dated(
        abc,
        source.clone(),
        DateMemberFilter::CivilRange {
            start_day: 1000,
            end_day: 1001,
        },
    );
    // Earliest is reduced AFTER selecting this Source: the day-zero sibling
    // must neither hide day 1000 nor lend it to another source occurrence.
    assert_eq!(
        source_ids(&pages(store, &f.key, &ItemReadPoint::Current, dates.clone()).await),
        [f.id("first-b")]
    );
    let mut strict = dated(abc, source.clone(), DateMemberFilter::All);
    if let ItemSelection::Dated { selection, .. } = &mut strict.scope.selection {
        selection.constraints.push(DateConstraint {
            field: selection.fields[0].clone(),
            reduce: DateSourceReduce::Earliest,
            filter: DateMemberFilter::CivilRange {
                start_day: 1000,
                end_day: 1001,
            },
        });
    }
    assert_eq!(
        source_ids(&pages(store, &f.key, &ItemReadPoint::Current, strict).await),
        [f.id("first-b")]
    );
    let mut group = dates;
    group.scope.groups.push(ItemGroupConstraint {
        selector: ItemGroupSelector::Property {
            source: source.clone(),
            path: vec!["provider".into()],
        },
        key: ItemGroupKey::Scalar {
            value: ItemScalar::String("A".into()),
        },
    });
    assert!(
        pages(store, &f.key, &ItemReadPoint::Current, group)
            .await
            .is_empty()
    );
    let mut filtered = abc.clone();
    let mut group_step = step("source");
    group_step.target_predicate = equal("provider", "A");
    filtered.scope.groups.push(ItemGroupConstraint {
        selector: ItemGroupSelector::Property {
            source: DateSourceSelector::Related {
                steps: vec![group_step],
                owner: DateSourceOwner::Target,
            },
            path: vec!["provider".into()],
        },
        key: ItemGroupKey::Scalar {
            value: ItemScalar::String("A".into()),
        },
    });
    let mut expected = vec![f.id("first-a").to_owned(), f.id("second").to_owned()];
    expected.sort();
    assert_eq!(
        source_ids(&pages(store, &f.key, &ItemReadPoint::Current, filtered).await),
        expected
    );
    let sibling = DateSourceSelector::Related {
        steps: vec![step("sibling")],
        owner: DateSourceOwner::Target,
    };
    let bad = dated(
        abc,
        sibling.clone(),
        DateMemberFilter::CivilRange {
            start_day: 1000,
            end_day: 1001,
        },
    );
    assert!(
        pages(store, &f.key, &ItemReadPoint::Current, bad)
            .await
            .is_empty()
    );
    let unknown = dated(
        abc,
        sibling,
        DateMemberFilter::Group {
            key: DateGroupKey::Unknown,
        },
    );
    assert_eq!(
        pages(store, &f.key, &ItemReadPoint::Current, unknown)
            .await
            .len(),
        3
    );
}

async fn missing_source_group(store: &Store) {
    let f = seed(store, "missing-group").await;
    let changed = store
        .item_mutate(
            &f.key,
            "remove-provider",
            None,
            &[ItemMutation::SetProperty {
                item: ItemRef::Id(f.id("first-b").into()),
                key: "provider".into(),
                value: None,
            }],
        )
        .await
        .unwrap();
    let mut request = f.request(Some(f.position("namespace-a", &["abc"])));
    request.expected = ItemReadVersion::from(&changed.state);
    let source = DateSourceSelector::Related {
        steps: vec![step("source")],
        owner: DateSourceOwner::Target,
    };
    request.scope.groups.push(ItemGroupConstraint {
        selector: ItemGroupSelector::Property {
            source: source.clone(),
            path: vec!["provider".into()],
        },
        key: ItemGroupKey::Missing,
    });
    // The same unit's first-a has provider A. It cannot erase first-b's own
    // missing provider or lend first-a a date from first-b.
    assert_eq!(
        source_ids(&pages(store, &f.key, &ItemReadPoint::Current, request.clone()).await),
        [f.id("first-b")]
    );
    let date = dated(
        &request,
        source,
        DateMemberFilter::CivilRange {
            start_day: 1000,
            end_day: 1001,
        },
    );
    assert_eq!(
        source_ids(&pages(store, &f.key, &ItemReadPoint::Current, date).await),
        [f.id("first-b")]
    );
}

async fn source_group_suffix(store: &Store) {
    let f = seed(store, "source-group-suffix").await;
    let mut mutations = vec![
        create("suffix-a", "tag", json!({"provider":"A","day":0})),
        create("suffix-b", "tag", json!({"provider":"B","day":1000})),
    ];
    for tag in ["suffix-a", "suffix-b"] {
        mutations.push(ItemMutation::Link {
            temp_id: format!("link-{tag}"),
            parent: ItemRef::Id(f.id("first-a").into()),
            child: ItemRef::Temp(tag.into()),
            relation: "tag".into(),
            types: vec![],
            name: tag.into(),
            properties: Default::default(),
            order: ItemOrderTarget::End,
        });
    }
    let changed = store
        .item_mutate(&f.key, "source-tags", None, &mutations)
        .await
        .unwrap();
    let mut request = f.request(Some(f.position("namespace-a", &["abc"])));
    request.expected = ItemReadVersion::from(&changed.state);
    let group = |path: &str, value| ItemGroupConstraint {
        selector: ItemGroupSelector::Property {
            source: DateSourceSelector::Related {
                steps: vec![step("source"), step("tag")],
                owner: DateSourceOwner::Target,
            },
            path: vec![path.into()],
        },
        key: ItemGroupKey::Scalar { value },
    };
    request.scope.groups = vec![
        group("provider", ItemScalar::String("A".into())),
        group("day", ItemScalar::Integer(1000)),
    ];
    // Even under one Source, two tag witnesses cannot satisfy one common path.
    assert!(
        pages(store, &f.key, &ItemReadPoint::Current, request.clone())
            .await
            .is_empty()
    );
    request.scope.groups[1] = group("day", ItemScalar::Integer(0));
    assert_eq!(
        source_ids(&pages(store, &f.key, &ItemReadPoint::Current, request).await),
        [f.id("first-a")]
    );
}

async fn admission(store: &Store, f: &Fixture, base: &ItemSourceChildrenRequest) {
    for limit in [0, 129] {
        let request = ItemSourceChildrenRequest {
            limit,
            ..base.clone()
        };
        assert!(matches!(
            store.item_source_children(&f.key, &request).await,
            Err(ItemError::InvalidPage)
        ));
    }
    let mut too_deep = base.clone();
    too_deep.position.as_mut().unwrap().components = vec!["x".into(); 257];
    assert!(matches!(
        store.item_source_children(&f.key, &too_deep).await,
        Err(ItemError::InvalidPage)
    ));
    let mut invalid = base.clone();
    invalid.position.as_mut().unwrap().components = vec!["a/b".into()];
    assert!(matches!(
        store.item_source_children(&f.key, &invalid).await,
        Err(ItemError::InvalidPage)
    ));
    let mut unindexed = base.clone();
    unindexed.path = vec!["not-indexed".into()];
    assert!(matches!(
        store.item_source_children(&f.key, &unindexed).await,
        Err(ItemError::PropertyNotIndexed { .. })
    ));
    let first = store.item_source_children(&f.key, base).await.unwrap();
    let resume = ItemSourceChildrenRequest {
        after: first.through,
        ..base.clone()
    };
    for changed in ["generation", "relation", "position", "scope"] {
        let mut request = resume.clone();
        match changed {
            "generation" => request.scope.generation.push('2'),
            "relation" => request.file_relation = "other-bytes".into(),
            "position" => request.position = Some(f.position("namespace-a", &["abc"])),
            _ => {
                request.scope.unit_predicate = ItemPredicate::Ids {
                    ids: vec![f.id("work-b").into()],
                }
            }
        }
        assert!(matches!(
            store.item_source_children(&f.key, &request).await,
            Err(ItemError::StaleVersion)
        ));
    }
    // The public Item context explicitly rejects Composite assertion owners.
    for kind in ["assertion_owner", "assertion_related"] {
        let mut json =
            serde_json::to_value(dated(base, DateSourceSelector::Unit, DateMemberFilter::All))
                .unwrap();
        json["scope"]["selection"]["selection"]["fields"][0]["source"] =
            if kind == "assertion_owner" {
                json!({"kind":kind,"owner":"terminal_edge"})
            } else {
                json!({"kind":kind,"from":"anchor_item","steps":[step("source")],"owner":"target"})
            };
        if let Ok(request) = serde_json::from_value::<ItemSourceChildrenRequest>(json) {
            assert!(matches!(request.validate(), Err(ItemError::InvalidPage)));
        }
    }
}

async fn liveness(store: &Store, f: &Fixture, request: &ItemSourceChildrenRequest) {
    for (command, item, parent) in [
        (
            "remove-source",
            "adjacent",
            f.position("namespace-a", &["abcd"]),
        ),
        (
            "remove-namespace",
            "namespace-b",
            f.position("namespace-b", &["abc"]),
        ),
    ] {
        let result = store
            .item_mutate(
                &f.key,
                command,
                None,
                &[ItemMutation::Delete {
                    item: ItemRef::Id(f.id(item).into()),
                }],
            )
            .await
            .unwrap();
        let current = ItemSourceChildrenRequest {
            position: Some(parent),
            expected: ItemReadVersion::from(&result.state),
            ..request.clone()
        };
        assert!(
            pages(store, &f.key, &ItemReadPoint::Current, current)
                .await
                .is_empty()
        );
    }
    for (command, mutation, remaining) in [
        (
            "remove-owner",
            ItemMutation::Unlink {
                edge_id: f.edges["path-first-a"].clone(),
            },
            2,
        ),
        (
            "remove-path",
            ItemMutation::Delete {
                item: ItemRef::Id(f.id("path-second").into()),
            },
            1,
        ),
        (
            "remove-file",
            ItemMutation::Delete {
                item: ItemRef::Id(f.id("shared-file").into()),
            },
            0,
        ),
    ] {
        let result = store
            .item_mutate(&f.key, command, None, &[mutation])
            .await
            .unwrap();
        assert!(matches!(
            store.item_source_children(&f.key, request).await,
            Err(ItemError::StaleVersion)
        ));
        let current = ItemSourceChildrenRequest {
            expected: ItemReadVersion::from(&result.state),
            ..request.clone()
        };
        assert_eq!(
            pages(store, &f.key, &ItemReadPoint::Current, current)
                .await
                .len(),
            remaining
        );
    }
}
