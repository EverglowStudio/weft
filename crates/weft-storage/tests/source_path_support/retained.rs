use super::*;

pub async fn retained_closure(store: &Store) {
    let f = seed(store, "retained").await;
    let input = store
        .item_retain_current(&f.key, "source-generation")
        .await
        .unwrap();
    let point = ItemReadPoint::Retained(input.clone());
    let request = f.request(Some(f.position("namespace-a", &["abc"])));
    let current_first = store.item_source_children(&f.key, &request).await.unwrap();
    let first = store
        .item_source_children_at(&f.key, &point, &request)
        .await
        .unwrap();
    assert_eq!(first.entries, current_first.entries);
    assert!(first.has_more);
    assert!(matches!(
        store
            .item_source_children_at(
                &f.key,
                &point,
                &ItemSourceChildrenRequest {
                    after: current_first.through,
                    ..request.clone()
                }
            )
            .await,
        Err(ItemError::StaleVersion)
    ));
    let changed = store
        .item_mutate(
            &f.key,
            "change-source-graph",
            None,
            &[
                ItemMutation::SetProperty {
                    item: ItemRef::Id(f.id("first-a").into()),
                    key: "relative_path".into(),
                    value: Some(json!("moved/first.txt")),
                },
                ItemMutation::SetProperty {
                    item: ItemRef::Id(f.id("first-a").into()),
                    key: "provider".into(),
                    value: Some(json!("changed")),
                },
                ItemMutation::SetProperty {
                    item: ItemRef::Id(f.id("first-b").into()),
                    key: "day".into(),
                    value: Some(json!(9999)),
                },
                ItemMutation::Unlink {
                    edge_id: f.edges["shared-binding"].clone(),
                },
                ItemMutation::Delete {
                    item: ItemRef::Id(f.id("first-b").into()),
                },
                ItemMutation::SetProperty {
                    item: ItemRef::Id(f.id("deep").into()),
                    key: "relative_path".into(),
                    value: Some(json!("moved/deep")),
                },
                ItemMutation::SetTitle {
                    item: ItemRef::Id(f.id("shared-file").into()),
                    title: "changed File title".into(),
                },
                ItemMutation::SetTitle {
                    item: ItemRef::Id(f.id("namespace-a").into()),
                    title: "changed namespace title".into(),
                },
            ],
        )
        .await
        .unwrap();
    assert!(matches!(
        store.item_source_children(&f.key, &request).await,
        Err(ItemError::StaleVersion)
    ));
    let mut all = first.entries;
    all.extend(
        pages(
            store,
            &f.key,
            &point,
            ItemSourceChildrenRequest {
                after: first.through,
                ..request.clone()
            },
        )
        .await,
    );
    let mut expected = vec![
        f.id("first-a").to_owned(),
        f.id("first-b").to_owned(),
        f.id("second").to_owned(),
    ];
    expected.sort();
    assert_eq!(source_ids(&all), expected);
    assert!(all.iter().all(|entry| matches!(entry, ItemSourceChild::File { item, edge, .. } if item.title == "shared-file" && edge.alive && edge.visible)));
    let current = ItemSourceChildrenRequest {
        expected: ItemReadVersion::from(&changed.state),
        ..request.clone()
    };
    assert_eq!(
        source_ids(&pages(store, &f.key, &ItemReadPoint::Current, current).await),
        [f.id("second")]
    );
    // This deep parent was never enumerated at the retained point before change.
    let deep = f.request(Some(ItemSourcePathPosition {
        namespace_id: f.id("namespace-a").into(),
        components: deep_components(),
    }));
    let late = pages(store, &f.key, &point, deep).await;
    assert!(
        matches!(&late[0], ItemSourceChild::File { component, item, .. } if component == "leaf" && item.title == "shared-file")
    );
    let namespace = store
        .item_source_children_at(
            &f.key,
            &point,
            &ItemSourceChildrenRequest {
                identity: Some(ItemSourceChildIdentity::Namespace {
                    namespace_id: f.id("namespace-a").into(),
                }),
                ..f.request(None)
            },
        )
        .await
        .unwrap();
    assert!(
        matches!(&namespace.entries[0], ItemSourceChild::Namespace { item } if item.title == "same namespace name")
    );
    let dates = contracts::dated(
        &request,
        DateSourceSelector::Related {
            steps: vec![step("source")],
            owner: DateSourceOwner::Target,
        },
        DateMemberFilter::CivilRange {
            start_day: 1000,
            end_day: 1001,
        },
    );
    assert_eq!(
        source_ids(&pages(store, &f.key, &point, dates).await),
        [f.id("first-b")]
    );
    let mut groups = request.clone();
    groups.scope.groups.push(ItemGroupConstraint {
        selector: ItemGroupSelector::Property {
            source: DateSourceSelector::Related {
                steps: vec![step("source")],
                owner: DateSourceOwner::Target,
            },
            path: vec!["provider".into()],
        },
        key: ItemGroupKey::Scalar {
            value: ItemScalar::String("A".into()),
        },
    });
    assert_eq!(pages(store, &f.key, &point, groups).await.len(), 2);
    let props = store
        .item_properties_at(
            &f.key,
            &point,
            &ItemPropertyReadRequest {
                owners: vec![ItemPropertyOwner::Item {
                    id: f.id("first-a").into(),
                }],
                paths: vec![vec!["provider".into()]],
                expected: f.version.clone(),
            },
        )
        .await
        .unwrap();
    assert_eq!(props.entries[0].values[0].value, Some(json!("A")));
    for entry in all {
        let exact = ItemSourceChildrenRequest {
            identity: Some(identity(&entry)),
            ..request.clone()
        };
        assert_eq!(
            store
                .item_source_children_at(&f.key, &point, &exact)
                .await
                .unwrap()
                .entries,
            [entry]
        );
    }
    assert!(
        !store
            .item_source_children_explain_at(&f.key, &point, &request)
            .await
            .unwrap()
            .is_empty()
    );
    store.item_release_retained(&input).await.unwrap();
    assert!(matches!(
        store
            .item_source_children_at(&f.key, &point, &request)
            .await,
        Err(ItemError::StaleVersion)
    ));
}
