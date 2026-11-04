use super::support::*;
use serde_json::json;
use weft_storage::{Store, items::*};

pub async fn shuffle_pages(store: &Store) {
    use md5::{Digest, Md5};

    let fixture = graph(store, "shuffle").await;
    let key = &fixture.key;
    let input = store.item_retain_current(key, "shuffle").await.unwrap();
    let sibling = store
        .item_retain_existing(&input, "shuffle-sibling")
        .await
        .unwrap();
    let point = ItemReadPoint::Retained(input.clone());
    let other = ItemReadPoint::Retained(sibling.clone());
    let base = query("work");
    let original = store.item_query(key, &base, "", 128).await.unwrap().entries;
    assert_eq!(original.len(), 3);
    let sort = |entries: &mut [ItemEntry], seed: u64| {
        entries.sort_by(|a, b| {
            // The original public ASCII preimage, independent of the SQLite UDF.
            let digest = |id: &str| Md5::digest(format!("weft-item-shuffle-v1:{seed:016x}:{id}"));
            digest(&a.item.id)
                .cmp(&digest(&b.item.id))
                .then_with(|| a.item.id.cmp(&b.item.id))
        });
    };
    let mut saved = Vec::new();
    for seed in [0, u64::MAX] {
        let query = ItemQuery {
            order: vec![ItemQueryOrder::Shuffle { seed }],
            ..base.clone()
        };
        let mut expected = original.clone();
        sort(&mut expected, seed);
        let current = store.item_query(key, &query, "", 1).await.unwrap();
        let first = store
            .item_query_at(key, &point, &query, "", 1)
            .await
            .unwrap();
        assert_eq!(first.entries, expected[..1]);
        assert_eq!(current.entries, first.entries);
        assert!(first.has_more && current.has_more);
        let rest = store
            .item_query_at(key, &point, &query, &first.through, 128)
            .await
            .unwrap();
        assert_eq!(rest.entries, expected[1..]);
        assert!(!rest.has_more);
        let current_rest = store
            .item_query(key, &query, &current.through, 128)
            .await
            .unwrap();
        assert_eq!(current_rest.entries, rest.entries);
        assert!(!current_rest.has_more);
        for wrong_point in [&other, &ItemReadPoint::Current] {
            assert_eq!(
                store
                    .item_query_at(key, wrong_point, &query, &first.through, 1)
                    .await,
                Err(ItemError::InvalidPage)
            );
        }
        let changed_seed = ItemQuery {
            order: vec![ItemQueryOrder::Shuffle { seed: seed ^ 1 }],
            ..query.clone()
        };
        assert_eq!(
            store
                .item_query_at(key, &point, &changed_seed, &first.through, 1)
                .await,
            Err(ItemError::InvalidPage)
        );
        saved.push((seed, query, first, rest));
    }

    // Exercise the same retained cursor after the source advances into history.
    change_graph(store, &fixture).await;
    let current = store.item_query(key, &base, "", 128).await.unwrap().entries;
    assert_eq!(current.len(), 2);
    for (seed, query, first, rest) in saved {
        assert_eq!(
            store
                .item_query_at(key, &point, &query, "", 1)
                .await
                .unwrap(),
            first
        );
        assert_eq!(
            store
                .item_query_at(key, &point, &query, &first.through, 128)
                .await
                .unwrap(),
            rest
        );
        let end = store
            .item_query_at(key, &point, &query, &rest.through, 1)
            .await
            .unwrap();
        assert!(end.entries.is_empty());
        assert!(!end.has_more);
        assert_eq!(end.through, rest.through);
        let mut expected = current.clone();
        sort(&mut expected, seed);
        let first = store.item_query(key, &query, "", 1).await.unwrap();
        assert_eq!(first.entries, expected[..1]);
        assert!(first.has_more);
        let rest = store
            .item_query(key, &query, &first.through, 128)
            .await
            .unwrap();
        assert_eq!(rest.entries, expected[1..]);
        assert!(!rest.has_more);
    }
    store.item_release_retained(&input).await.unwrap();
    store.item_release_retained(&sibling).await.unwrap();
}

pub async fn unvisited_members(store: &Store) {
    let fixture = graph(store, "unvisited").await;
    let key = &fixture.key;
    let input = store.item_retain_current(key, "published").await.unwrap();
    assert_eq!(input.version, fixture.version);
    let sibling = store
        .item_retain_existing(&input, "accepted-reader")
        .await
        .unwrap();
    assert_eq!(sibling.version, input.version);
    assert_ne!(sibling.retention_id, input.retention_id);
    let point = ItemReadPoint::Retained(input.clone());
    let other = ItemReadPoint::Retained(sibling.clone());
    let query = query("work");
    let absent = matching("work", "category", ItemScalar::String("delta".into()));
    assert!(
        store
            .item_query_at(key, &point, &absent, "", 1)
            .await
            .unwrap()
            .entries
            .is_empty()
    );

    // Only the first member is read before the source changes. The other two
    // cannot be supplied by a page cache or a list of previously visited IDs.
    let first = store
        .item_query_at(key, &point, &query, "", 1)
        .await
        .unwrap();
    assert_eq!(list_titles(&first), ["a"]);
    assert!(first.has_more);
    let first_child = store
        .item_children_at(key, &point, Some(fixture.id("root")), "", 1)
        .await
        .unwrap();
    assert_eq!(list_titles(&first_child), ["a"]);
    let changed = change_graph(store, &fixture).await;
    let inserted = &changed.created_items["d"];
    assert!(
        store
            .item_query_at(key, &point, &absent, "", 1)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    assert_eq!(
        list_titles(&store.item_query(key, &absent, "", 1).await.unwrap()),
        ["d"]
    );

    let second = store
        .item_query_at(key, &point, &query, &first.through, 1)
        .await
        .unwrap();
    assert_eq!(list_titles(&second), ["b"]);
    assert!(second.has_more);
    // Another committed change between page two and page three must not move H0.
    apply(store, key, "later", &[title(fixture.id("c"), "new-c")]).await;
    let third = store
        .item_query_at(key, &point, &query, &second.through, 1)
        .await
        .unwrap();
    assert_eq!(list_titles(&third), ["c"]);
    assert!(!third.has_more);
    let end = store
        .item_query_at(key, &point, &query, &third.through, 1)
        .await
        .unwrap();
    assert!(end.entries.is_empty());
    assert!(!end.has_more);
    assert_eq!(end.through, third.through);

    for wrong_point in [&other, &ItemReadPoint::Current] {
        assert_eq!(
            store
                .item_query_at(key, wrong_point, &query, &first.through, 1)
                .await,
            Err(ItemError::InvalidPage)
        );
        assert_eq!(
            store
                .item_children_at(
                    key,
                    wrong_point,
                    Some(fixture.id("root")),
                    &first_child.through,
                    1
                )
                .await,
            Err(ItemError::InvalidPage)
        );
    }
    let old = store
        .item_get_at(key, &point, fixture.id("b"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(old.summary.title, "b");
    assert!(old.summary.alive);
    assert_eq!(old.properties["raw"], json!({"text": "old-b"}));
    assert_eq!(
        store
            .item_summary_at(key, &point, fixture.id("b"))
            .await
            .unwrap(),
        Some(old.summary)
    );
    assert!(
        !store
            .item_get(key, fixture.id("b"))
            .await
            .unwrap()
            .unwrap()
            .summary
            .alive
    );
    assert!(
        store
            .item_get_at(key, &point, inserted)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .item_summary_at(key, &point, inserted)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store
            .item_get(key, inserted)
            .await
            .unwrap()
            .unwrap()
            .summary
            .title,
        "d"
    );

    let lookup = ItemQuery {
        predicate: ItemPredicate::Ids {
            ids: vec![inserted.clone()],
        },
        ..query.clone()
    };
    assert!(
        store
            .item_query_at(key, &point, &lookup, "", 1)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    assert_eq!(
        list_titles(&store.item_query(key, &lookup, "", 1).await.unwrap()),
        ["d"]
    );
    let old_children = store
        .item_children_at(
            key,
            &point,
            Some(fixture.id("root")),
            &first_child.through,
            128,
        )
        .await
        .unwrap();
    assert_eq!(list_titles(&old_children), ["b", "c"]);
    assert_eq!(
        old_children.entries[0].edge.as_ref().unwrap().id,
        fixture.edge("root-b")
    );
    assert_eq!(
        list_titles(
            &store
                .item_children(key, Some(fixture.id("root")), "", 128)
                .await
                .unwrap()
        ),
        ["z-a", "d"]
    );
    let parents = store
        .item_parents_at(key, &point, fixture.id("b"), "", 128)
        .await
        .unwrap();
    assert_eq!(list_titles(&parents), ["root"]);
    assert_eq!(parents.entries[0].edge.as_ref().unwrap().name, "root-b");
    assert!(
        store
            .item_parents(key, fixture.id("b"), "", 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    assert!(
        store
            .item_parents_at(key, &point, inserted, "", 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );

    let reachable = ItemQuery {
        scope: ItemQueryScope::Reachable {
            root: fixture.id("root").into(),
            relation: DIRECTORY_RELATION.into(),
            direction: ItemRelationDirection::Outgoing,
            depth: ItemQueryDepth::All,
            include_self: false,
        },
        ..query.clone()
    };
    let reached = all_query(store, key, &point, &reachable).await;
    assert_eq!(
        reached
            .iter()
            .map(|entry| entry.item.title.as_str())
            .collect::<Vec<_>>(),
        ["a", "b", "c"]
    );
    let current = store.item_query(key, &query, "", 128).await.unwrap();
    assert_eq!(list_titles(&current), ["d", "z-a"]);
    assert_eq!(
        store
            .item_query_at(key, &ItemReadPoint::Current, &query, "", 128)
            .await
            .unwrap(),
        current
    );
    assert!(
        !store
            .item_query_explain_at(key, &point, &reachable, "", 1)
            .await
            .unwrap()
            .is_empty()
    );

    // A later restore must not make the input retained during deletion live.
    let deleted = store
        .item_retain_current(key, "deleted-input")
        .await
        .unwrap();
    let deleted_point = ItemReadPoint::Retained(deleted.clone());
    apply(
        store,
        key,
        "restore-b",
        &[ItemMutation::Restore {
            item: ItemRef::Id(fixture.id("b").into()),
        }],
    )
    .await;
    let deleted_lookup = ItemQuery {
        predicate: ItemPredicate::Ids {
            ids: vec![fixture.id("b").into()],
        },
        ..query.clone()
    };
    assert!(
        store
            .item_query_at(key, &deleted_point, &deleted_lookup, "", 1)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    assert!(
        !store
            .item_get_at(key, &deleted_point, fixture.id("b"))
            .await
            .unwrap()
            .unwrap()
            .summary
            .alive
    );
    assert_eq!(
        list_titles(
            &store
                .item_query_at(key, &point, &deleted_lookup, "", 1)
                .await
                .unwrap()
        ),
        ["b"]
    );
    assert_eq!(
        list_titles(&store.item_query(key, &deleted_lookup, "", 1).await.unwrap()),
        ["b"]
    );
    store.item_release_retained(&deleted).await.unwrap();

    store.item_release_retained(&input).await.unwrap();
    assert_eq!(
        list_titles(
            &store
                .item_query_at(key, &other, &query, "", 128)
                .await
                .unwrap()
        ),
        ["a", "b", "c"]
    );
    store.item_release_retained(&sibling).await.unwrap();
    assert!(prune_all(store, key, 128).await > 0);
}

pub async fn derived_reads(store: &Store) {
    let fixture = graph(store, "derived").await;
    let key = &fixture.key;
    let input = store.item_retain_current(key, "published").await.unwrap();
    let sibling = store
        .item_retain_existing(&input, "another-generation")
        .await
        .unwrap();
    let point = ItemReadPoint::Retained(input.clone());
    let other = ItemReadPoint::Retained(sibling.clone());
    let selection = scope(query("work"));
    let group_request = groups(selection.clone(), "category", 1);
    let member_request = members(selection.clone(), 1);
    let date_selection = dates(query("work"));
    let date_group_request = date_groups(date_selection.clone(), 1);
    let date_member_request = date_members(date_selection.clone(), 1);
    let author = DateRelationStep {
        edge_predicate: ItemFilter {
            types: vec![],
            properties: vec![ItemPropertyFilter {
                path: vec!["role".into()],
                operator: ItemPropertyOperator::Eq,
                value: ItemScalar::String("author".into()),
            }],
        }
        .into(),
        ..step("source")
    };
    let assertion_request = ItemAssertionRequest {
        selection: ItemAssertionSelection {
            scope: selection.clone(),
            steps: vec![author.clone()],
            groups: vec![],
            dates: None,
            expected: input.version.clone(),
        },
        order: vec![],
        identity: None,
        after: String::new(),
        limit: 1,
    };
    let first_group = store
        .item_selection_groups_at(key, &point, &group_request)
        .await
        .unwrap();
    let first_member = store
        .item_selection_members_at(key, &point, &member_request)
        .await
        .unwrap();
    let first_date_group = store
        .item_date_groups_at(key, &point, &date_group_request)
        .await
        .unwrap();
    let first_date_member = store
        .item_date_members_at(key, &point, &date_member_request)
        .await
        .unwrap();
    let first_assertion = store
        .item_selection_assertions_at(key, &point, &assertion_request)
        .await
        .unwrap();
    assert_eq!(first_group.entries, [scalar("alpha")]);
    assert_eq!(first_member.entries[0].id, fixture.id("a"));
    assert_eq!(
        first_date_group.entries,
        [DateGroupKey::Year { year: 1970 }]
    );
    assert_eq!(first_date_member.entries[0].item.id, fixture.id("a"));
    assert_eq!(first_assertion.entries.len(), 1);
    assert!(
        first_group.has_more
            && first_member.has_more
            && first_date_group.has_more
            && first_date_member.has_more
            && first_assertion.has_more
    );
    let changed = change_graph(store, &fixture).await;

    let mut continued = ItemSelectionMemberRequest {
        after: first_member.through.clone(),
        ..member_request.clone()
    };
    let mut titles = vec!["a".to_owned()];
    for _ in 0..4 {
        let page = store
            .item_selection_members_at(key, &point, &continued)
            .await
            .unwrap();
        assert_eq!(page.version, input.version);
        titles.extend(page.entries.into_iter().map(|item| item.title));
        if !page.has_more {
            break;
        }
        assert_ne!(page.through, continued.after);
        continued.after = page.through;
    }
    assert_eq!(titles, ["a", "b", "c"]);
    let count_request = ItemSelectionCountRequest {
        scope: selection.clone(),
        mode: DateCountMode::Exact,
    };
    assert_eq!(
        store
            .item_selection_count_at(key, &point, &count_request)
            .await
            .unwrap(),
        DateCount {
            value: 3,
            exact: true
        }
    );
    assert_eq!(
        store
            .item_selection_count(key, &count_request)
            .await
            .unwrap(),
        DateCount {
            value: 2,
            exact: true
        }
    );
    assert_eq!(
        store
            .item_selection_count_at(
                key,
                &point,
                &ItemSelectionCountRequest {
                    mode: DateCountMode::Threshold { threshold: 1 },
                    ..count_request.clone()
                }
            )
            .await
            .unwrap(),
        DateCount {
            value: 2,
            exact: false
        }
    );
    let rest = store
        .item_selection_groups_at(
            key,
            &point,
            &ItemGroupRequest {
                after: first_group.through.clone(),
                limit: 128,
                ..group_request.clone()
            },
        )
        .await
        .unwrap();
    assert_eq!(rest.entries, [scalar("beta"), scalar("charlie")]);
    assert_eq!(rest.version, input.version);
    assert!(!rest.has_more);
    assert_eq!(
        store
            .item_selection_groups(
                key,
                &ItemGroupRequest {
                    limit: 128,
                    ..group_request.clone()
                }
            )
            .await
            .unwrap()
            .entries,
        [scalar("delta"), scalar("gamma")]
    );

    let mut selected = selection.clone();
    selected.groups.push(ItemGroupConstraint {
        selector: group_request.selector.clone(),
        key: scalar("beta"),
    });
    let exact_b = members(selected, 128);
    assert_eq!(
        store
            .item_selection_members_at(key, &point, &exact_b)
            .await
            .unwrap()
            .entries[0]
            .id,
        fixture.id("b")
    );
    assert!(
        store
            .item_selection_members(key, &exact_b)
            .await
            .unwrap()
            .entries
            .is_empty()
    );

    let mut all_dates = vec![DateGroupKey::Year { year: 1970 }];
    let mut continued_dates = DateGroupRequest {
        after: first_date_group.through.clone(),
        ..date_group_request.clone()
    };
    for _ in 0..16 {
        let page = store
            .item_date_groups_at(key, &point, &continued_dates)
            .await
            .unwrap();
        all_dates.extend(page.entries);
        if !page.has_more {
            break;
        }
        assert_ne!(page.through, continued_dates.after);
        continued_dates.after = page.through;
    }
    assert_eq!(
        all_dates,
        [
            DateGroupKey::Year { year: 1970 },
            DateGroupKey::Year { year: 1971 },
            DateGroupKey::Year { year: 1972 }
        ]
    );
    let date_rest = store
        .item_date_members_at(
            key,
            &point,
            &DateMemberRequest {
                after: first_date_member.through.clone(),
                limit: 128,
                ..date_member_request.clone()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        date_rest
            .entries
            .iter()
            .map(|entry| entry.item.title.as_str())
            .collect::<Vec<_>>(),
        ["b", "c"]
    );
    assert!(
        date_rest
            .entries
            .iter()
            .all(|entry| entry.family == Some(DateFamily::Civil)
                && entry.field_used.as_deref() == Some("published"))
    );
    let date_count_request = DateCountRequest {
        selection: date_selection,
        filter: DateMemberFilter::All,
        mode: DateCountMode::Exact,
    };
    assert_eq!(
        store
            .item_date_count_at(key, &point, &date_count_request)
            .await
            .unwrap(),
        DateCount {
            value: 3,
            exact: true
        }
    );
    assert_eq!(
        store
            .item_date_count(key, &date_count_request)
            .await
            .unwrap(),
        DateCount {
            value: 2,
            exact: true
        }
    );

    let old_assertions = store
        .item_selection_assertions_at(
            key,
            &point,
            &ItemAssertionRequest {
                limit: 128,
                ..assertion_request.clone()
            },
        )
        .await
        .unwrap();
    assert_eq!(old_assertions.version, input.version);
    let mut units = old_assertions
        .entries
        .iter()
        .map(|entry| entry.unit_id.as_str())
        .collect::<Vec<_>>();
    units.sort_unstable();
    let mut expected_units = [fixture.id("a"), fixture.id("b"), fixture.id("c")];
    expected_units.sort_unstable();
    assert_eq!(units, expected_units);
    for entry in &old_assertions.entries {
        assert_eq!(entry.item.id, fixture.id("source"));
        assert_eq!(entry.item.title, "source");
        assert_eq!(entry.edge.properties["role"], json!("author"));
        assert!(entry.edge.visible);
    }
    assert_eq!(
        store
            .item_selection_assertions(key, &assertion_request)
            .await,
        Err(ItemError::StaleVersion)
    );
    let mut current_assertions = assertion_request.clone();
    current_assertions.selection.expected = ItemReadVersion::from(&changed.state);
    assert!(
        store
            .item_selection_assertions(key, &current_assertions)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    let exact = ItemAssertionRequest {
        identity: Some(ItemAssertionIdentity {
            unit_id: fixture.id("b").into(),
            edge_id: fixture.edge("b-source").into(),
        }),
        ..assertion_request.clone()
    };
    assert_eq!(
        store
            .item_selection_assertions_at(key, &point, &exact)
            .await
            .unwrap()
            .entries
            .len(),
        1
    );
    assert_eq!(
        store.item_selection_assertions(key, &exact).await,
        Err(ItemError::StaleVersion)
    );
    let mut current_exact = exact.clone();
    current_exact.selection.expected = ItemReadVersion::from(&changed.state);
    assert!(
        store
            .item_selection_assertions(key, &current_exact)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    let targets = ItemGroupRequest {
        selector: ItemGroupSelector::Target {
            steps: vec![author],
        },
        limit: 128,
        ..group_request.clone()
    };
    assert_eq!(
        store
            .item_selection_groups_at(key, &point, &targets)
            .await
            .unwrap()
            .entries,
        [ItemGroupKey::Target {
            id: fixture.id("source").into()
        }]
    );
    assert_eq!(
        store
            .item_selection_groups(key, &targets)
            .await
            .unwrap()
            .entries,
        [ItemGroupKey::Missing]
    );

    // Hydrate a deleted, previously unvisited Item and its hidden assertion.
    let properties = ItemPropertyReadRequest {
        owners: vec![
            ItemPropertyOwner::Item {
                id: fixture.id("b").into(),
            },
            ItemPropertyOwner::Edge {
                id: fixture.edge("b-source").into(),
            },
        ],
        paths: vec![
            vec!["raw".into(), "text".into()],
            vec!["role".into()],
            vec!["absent".into()],
        ],
        expected: input.version.clone(),
    };
    let old = store
        .item_properties_at(key, &point, &properties)
        .await
        .unwrap();
    assert_eq!(old.version, input.version);
    assert_eq!(old.entries[0].values[0].value, Some(json!("old-b")));
    assert_eq!(old.entries[0].values[1].value, None);
    assert_eq!(old.entries[1].values[1].value, Some(json!("author")));
    assert_eq!(old.entries[1].values[2].value, None);
    let current_properties = ItemPropertyReadRequest {
        expected: (&changed.state).into(),
        ..properties.clone()
    };
    assert_eq!(
        store
            .item_properties_at(key, &point, &current_properties)
            .await,
        Err(ItemError::StaleVersion)
    );
    assert_eq!(
        store.item_properties(key, &current_properties).await,
        Err(ItemError::NotFound)
    );

    // Tokens with the same H0 still own distinct cursors.
    assert_eq!(
        store
            .item_selection_members_at(
                key,
                &other,
                &ItemSelectionMemberRequest {
                    after: first_member.through,
                    ..member_request.clone()
                }
            )
            .await,
        Err(ItemError::StaleVersion)
    );
    assert_eq!(
        store
            .item_selection_groups_at(
                key,
                &other,
                &ItemGroupRequest {
                    after: first_group.through,
                    ..group_request.clone()
                }
            )
            .await,
        Err(ItemError::StaleVersion)
    );
    assert_eq!(
        store
            .item_date_members_at(
                key,
                &other,
                &DateMemberRequest {
                    after: first_date_member.through,
                    ..date_member_request.clone()
                }
            )
            .await,
        Err(ItemError::StaleVersion)
    );
    assert_eq!(
        store
            .item_date_groups_at(
                key,
                &other,
                &DateGroupRequest {
                    after: first_date_group.through,
                    ..date_group_request.clone()
                }
            )
            .await,
        Err(ItemError::StaleVersion)
    );
    assert_eq!(
        store
            .item_selection_assertions_at(
                key,
                &other,
                &ItemAssertionRequest {
                    after: first_assertion.through.clone(),
                    ..assertion_request.clone()
                }
            )
            .await,
        Err(ItemError::StaleVersion)
    );
    let assertion_rest = store
        .item_selection_assertions_at(
            key,
            &point,
            &ItemAssertionRequest {
                after: first_assertion.through,
                limit: 128,
                ..assertion_request.clone()
            },
        )
        .await
        .unwrap();
    assert_eq!(assertion_rest.entries.len(), 2);

    for request in [
        ItemSelectionExplainRequest::Groups {
            request: group_request,
        },
        ItemSelectionExplainRequest::Members {
            request: member_request,
        },
        ItemSelectionExplainRequest::Count {
            request: count_request,
        },
        ItemSelectionExplainRequest::Assertions {
            request: assertion_request,
        },
    ] {
        assert!(
            !store
                .item_selection_explain_at(key, &point, &request)
                .await
                .unwrap()
                .is_empty()
        );
    }
    for request in [
        DateExplainRequest::Groups {
            request: date_group_request,
        },
        DateExplainRequest::Members {
            request: date_member_request,
        },
        DateExplainRequest::Count {
            request: date_count_request,
        },
    ] {
        assert!(
            !store
                .item_date_explain_at(key, &point, &request)
                .await
                .unwrap()
                .is_empty()
        );
    }
    store.item_release_retained(&input).await.unwrap();
    store.item_release_retained(&sibling).await.unwrap();
    assert!(prune_all(store, key, 128).await > 0);
}
