//! Shared-prefix and Missing-group contracts run on both storage backends.
use super::*;

fn bases() -> Vec<ItemSelectionScope> {
    let plain = scope("work");
    let mut dated = plain.clone();
    let ItemSelection::Query { query } = &plain.selection else {
        unreachable!()
    };
    dated.selection = ItemSelection::Dated {
        selection: DateQuery {
            query: query.clone(),
            unit: DateUnitSelector::Identity,
            fields: vec![field("day", DateSourceSelector::Unit)],
            reduce: DateSourceReduce::Earliest,
            constraints: vec![],
            group_tz: DateTimeZone::Fixed { seconds: 0 },
            generation: "r1-dates".into(),
        },
        filter: DateMemberFilter::Group {
            key: DateGroupKey::Year { year: 1970 },
        },
    };
    vec![plain, dated]
}

async fn members_and_count(
    store: &Store,
    key: &ItemSpaceKey,
    scope: &ItemSelectionScope,
    expected: &[&str],
) {
    let page = store
        .item_selection_members(key, &members(scope.clone(), 128))
        .await
        .unwrap();
    assert!(!page.has_more);
    assert_eq!(
        page.entries
            .iter()
            .map(|i| i.title.as_str())
            .collect::<Vec<_>>(),
        expected
    );
    let count = expected.len() as u64;
    for mode in [
        DateCountMode::Exact,
        DateCountMode::Threshold { threshold: 0 },
        DateCountMode::Threshold { threshold: 1 },
    ] {
        let (value, exact) = match mode {
            DateCountMode::Exact => (count, true),
            DateCountMode::Threshold { threshold } => (
                count.min(u64::from(threshold) + 1),
                count <= u64::from(threshold),
            ),
        };
        assert_eq!(
            store
                .item_selection_count(
                    key,
                    &ItemSelectionCountRequest {
                        scope: scope.clone(),
                        mode
                    }
                )
                .await
                .unwrap(),
            DateCount { value, exact }
        );
    }
}

async fn assertion_units(
    store: &Store,
    key: &ItemSpaceKey,
    scope: &ItemSelectionScope,
    steps: Vec<DateRelationStep>,
    expected: BTreeSet<String>,
) {
    let page = store
        .item_selection_assertions(
            key,
            &ItemAssertionRequest {
                selection: assertion_selection(store, key, scope.clone(), steps).await,
                order: vec![],
                identity: None,
                after: String::new(),
                limit: 128,
            },
        )
        .await
        .unwrap();
    assert!(!page.has_more);
    assert_eq!(
        page.entries
            .into_iter()
            .map(|a| a.unit_id)
            .collect::<BTreeSet<_>>(),
        expected
    );
}

pub async fn shared_prefix(store: &Store) {
    let key = space("r1-prefix");
    let made = store
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                index("day"),
                index("provider"),
                index("role"),
                create("bad", "work", json!({"day":0})),
                create("good", "work", json!({"day":0})),
                create("a-a", "artifact", json!({"provider":"A"})),
                create("a-b", "artifact", json!({"provider":"B"})),
                create("a-good", "artifact", json!({"provider":"A"})),
                file("file"),
                link("bad-a", "bad", "a-a", "artifact", json!({})),
                link("bad-b", "bad", "a-b", "artifact", json!({})),
                link("good-a", "good", "a-good", "artifact", json!({})),
                link("a-cover", "a-a", "file", "blob", json!({"role":"cover"})),
                link(
                    "b-primary",
                    "a-b",
                    "file",
                    "blob",
                    json!({"role":"primary"}),
                ),
                link(
                    "good-primary",
                    "a-good",
                    "file",
                    "blob",
                    json!({"role":"primary"}),
                ),
            ],
        )
        .await
        .unwrap();
    let steps = vec![step("artifact"), step("blob")];
    let role = property(
        DateSourceSelector::Related {
            steps: steps.clone(),
            owner: DateSourceOwner::Edge,
        },
        "role",
    );
    for mut scope in bases() {
        scope.groups.push(ItemGroupConstraint {
            selector: property(source("artifact"), "provider"),
            key: scalar("A"),
        });
        assert_eq!(
            group_pages(store, &key, groups(scope.clone(), role.clone(), 1)).await,
            [scalar("cover"), scalar("primary")]
        );
        scope.groups.push(ItemGroupConstraint {
            selector: role.clone(),
            key: scalar("primary"),
        });
        members_and_count(store, &key, &scope, &["good"]).await;
        assertion_units(
            store,
            &key,
            &scope,
            steps.clone(),
            [made.created_items["good"].clone()].into(),
        )
        .await;
        assert_eq!(
            group_pages(store, &key, groups(scope.clone(), role.clone(), 1)).await,
            [scalar("primary")]
        );
        scope.groups.reverse();
        members_and_count(store, &key, &scope, &["good"]).await;
        scope.unit_predicate = ItemPredicate::Ids {
            ids: vec![made.created_items["bad"].clone()],
        };
        members_and_count(store, &key, &scope, &[]).await;
        assert!(
            group_pages(store, &key, groups(scope.clone(), role.clone(), 1))
                .await
                .is_empty()
        );
        assertion_units(store, &key, &scope, steps.clone(), BTreeSet::new()).await;
    }
}

pub async fn positive_missing(store: &Store) {
    let key = space("r1-missing");
    let made = store
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                index("day"),
                index("provider"),
                index("key"),
                create("mixed", "work", json!({"day":0})),
                create("missing", "work", json!({"day":0})),
                create("none", "work", json!({"day":0})),
                create("null", "work", json!({"day":0})),
                create("foreign", "work", json!({"day":0})),
                create("known", "source", json!({"provider":"A","key":"x"})),
                create("absent-1", "source", json!({"provider":"A"})),
                create("absent-2", "source", json!({"provider":"A"})),
                create("null-key", "source", json!({"provider":"A","key":null})),
                create(
                    "other-provider",
                    "source",
                    json!({"provider":"B","key":"y"}),
                ),
                link("mixed-known", "mixed", "known", "source", json!({})),
                link("mixed-absent", "mixed", "absent-1", "source", json!({})),
                link("missing-1", "missing", "absent-1", "source", json!({})),
                link("missing-2", "missing", "absent-2", "source", json!({})),
                link("null-known", "null", "null-key", "source", json!({})),
                link("null-absent", "null", "absent-1", "source", json!({})),
                link(
                    "foreign-known",
                    "foreign",
                    "other-provider",
                    "source",
                    json!({}),
                ),
                link("foreign-absent", "foreign", "absent-1", "source", json!({})),
            ],
        )
        .await
        .unwrap();
    let value = property(source("source"), "key");
    let null = ItemGroupKey::Scalar {
        value: ItemScalar::Null,
    };
    for base in bases() {
        let mut selected = base.clone();
        selected.groups.push(ItemGroupConstraint {
            selector: property(source("source"), "provider"),
            key: scalar("A"),
        });
        assert_eq!(
            group_pages(store, &key, groups(selected.clone(), value.clone(), 1)).await,
            [null.clone(), scalar("x"), ItemGroupKey::Missing]
        );
        let mut mixed_only = selected.clone();
        mixed_only.unit_predicate = ItemPredicate::Ids {
            ids: vec![made.created_items["mixed"].clone()],
        };
        assert_eq!(
            group_pages(store, &key, groups(mixed_only.clone(), value.clone(), 1)).await,
            [scalar("x")]
        );
        mixed_only.groups.push(ItemGroupConstraint {
            selector: value.clone(),
            key: ItemGroupKey::Missing,
        });
        members_and_count(store, &key, &mixed_only, &[]).await;
        assertion_units(
            store,
            &key,
            &mixed_only,
            vec![step("source")],
            BTreeSet::new(),
        )
        .await;
        selected.groups.push(ItemGroupConstraint {
            selector: value.clone(),
            key: ItemGroupKey::Missing,
        });
        members_and_count(store, &key, &selected, &["foreign", "missing"]).await;
        assert_eq!(
            group_pages(store, &key, groups(selected.clone(), value.clone(), 1)).await,
            [ItemGroupKey::Missing]
        );
        assertion_units(
            store,
            &key,
            &selected,
            vec![step("source")],
            [
                made.created_items["foreign"].clone(),
                made.created_items["missing"].clone(),
            ]
            .into(),
        )
        .await;
        selected.groups.last_mut().unwrap().key = null.clone();
        members_and_count(store, &key, &selected, &["null"]).await;
        assertion_units(
            store,
            &key,
            &selected,
            vec![step("source")],
            [made.created_items["null"].clone()].into(),
        )
        .await;
        assert_eq!(
            group_pages(store, &key, groups(selected, value.clone(), 1)).await,
            std::slice::from_ref(&null)
        );
        let mut missing_only = base.clone();
        missing_only.groups.push(ItemGroupConstraint {
            selector: value.clone(),
            key: ItemGroupKey::Missing,
        });
        members_and_count(store, &key, &missing_only, &["missing", "none"]).await;
        assertion_units(
            store,
            &key,
            &missing_only,
            vec![step("source")],
            [made.created_items["missing"].clone()].into(),
        )
        .await;
        assert_eq!(
            group_pages(store, &key, groups(missing_only, value.clone(), 1)).await,
            [ItemGroupKey::Missing]
        );
        let target = ItemGroupSelector::Target {
            steps: vec![step("source")],
        };
        let mut no_source = base;
        no_source.groups.push(ItemGroupConstraint {
            selector: target.clone(),
            key: ItemGroupKey::Missing,
        });
        members_and_count(store, &key, &no_source, &["none"]).await;
        assert_eq!(
            group_pages(store, &key, groups(no_source.clone(), target, 1)).await,
            [ItemGroupKey::Missing]
        );
        assertion_units(
            store,
            &key,
            &no_source,
            vec![step("source")],
            BTreeSet::new(),
        )
        .await;
    }
}
