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
    admission(store, &f, &base).await;
    liveness(store, &f, &abc).await;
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
