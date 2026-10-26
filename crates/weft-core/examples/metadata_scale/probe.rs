use super::{Options, Result, fixture::*, millis, require};
use serde_json::{Value, json};
use std::time::Instant;
use weft_storage::{Store, items::*};

pub(super) struct Case {
    pub name: &'static str,
    pub query: ItemQuery,
}

fn property(
    path: &[&str],
    operator: ItemPropertyOperator,
    value: ItemScalar,
) -> ItemPropertyFilter {
    ItemPropertyFilter {
        path: path.iter().map(|s| (*s).into()).collect(),
        operator,
        value,
    }
}

fn query(scope: ItemQueryScope, types: &[&str], properties: Vec<ItemPropertyFilter>) -> ItemQuery {
    ItemQuery {
        scope,
        filter: ItemFilter {
            types: types.iter().map(|s| (*s).into()).collect(),
            properties,
        },
        edge_filter: ItemFilter::default(),
    }
}

pub(super) fn cases(fixture: &mut Fixture) -> Result<Vec<Case>> {
    let mut author_tag = query(
        ItemQueryScope::Children {
            parent: fixture.id(AUTHOR_START + 17)?,
            relation: AUTHORED.into(),
        },
        &[WORK, "fixture:media-2"],
        vec![property(
            &["tag_ordinals"],
            ItemPropertyOperator::Eq,
            ItemScalar::Unsigned(131),
        )],
    );
    author_tag.edge_filter = ItemFilter {
        types: vec![ASSERTION.into()],
        properties: vec![property(
            &["role"],
            ItemPropertyOperator::Eq,
            ItemScalar::String("creator".into()),
        )],
    };
    Ok(vec![
        Case {
            name: "all",
            query: query(ItemQueryScope::All, &[ENTITY], vec![]),
        },
        Case {
            name: "type",
            query: query(ItemQueryScope::All, &[WORK, "fixture:media-2"], vec![]),
        },
        Case {
            name: "unique_property",
            query: query(
                ItemQueryScope::All,
                &[WORK],
                vec![property(
                    &["ordinal"],
                    ItemPropertyOperator::Eq,
                    ItemScalar::Unsigned(WORK_START + fixture.work_count() / 2),
                )],
            ),
        },
        Case {
            name: "range",
            query: query(
                ItemQueryScope::All,
                &[WORK],
                vec![
                    property(
                        &["rating"],
                        ItemPropertyOperator::Gte,
                        ItemScalar::Unsigned(50),
                    ),
                    property(
                        &["rating"],
                        ItemPropertyOperator::Lt,
                        ItemScalar::Unsigned(60),
                    ),
                ],
            ),
        },
        Case {
            name: "nested",
            query: query(
                ItemQueryScope::All,
                &[WORK],
                vec![property(
                    &["nested", "rank"],
                    ItemPropertyOperator::Eq,
                    ItemScalar::Unsigned(3),
                )],
            ),
        },
        Case {
            name: "author_type_tag",
            query: author_tag,
        },
        Case {
            name: "tag_reverse",
            query: query(
                ItemQueryScope::Parents {
                    child: fixture.id(TAG_START + 131)?,
                    relation: TAGGED.into(),
                },
                &[WORK],
                vec![],
            ),
        },
        Case {
            name: "directory_children",
            query: query(
                ItemQueryScope::Children {
                    parent: fixture.id(0)?,
                    relation: DIRECTORY_RELATION.into(),
                },
                &[],
                vec![],
            ),
        },
        Case {
            name: "directory_parents",
            query: query(
                ItemQueryScope::Parents {
                    child: fixture.id(WORK_START)?,
                    relation: DIRECTORY_RELATION.into(),
                },
                &[DIRECTORY_TYPE],
                vec![],
            ),
        },
        Case {
            name: "directory_roots",
            query: query(
                ItemQueryScope::Roots {
                    relation: DIRECTORY_RELATION.into(),
                },
                &[DIRECTORY_TYPE],
                vec![],
            ),
        },
        Case {
            name: "relation_roots",
            query: query(
                ItemQueryScope::Roots {
                    relation: DIRECTORY_RELATION.into(),
                },
                &[ENTITY],
                vec![],
            ),
        },
    ])
}

impl Case {
    pub fn matches(&self, index: u64) -> bool {
        let work = index.checked_sub(WORK_START);
        match self.name {
            "all" => true,
            "type" => work.is_some_and(|w| w % 3 == 2),
            "unique_property" => self.query.filter.properties.first().is_some_and(
                |filter| matches!(filter.value, ItemScalar::Unsigned(value) if value == index),
            ),
            "range" => work.is_some_and(|w| (50..60).contains(&(w % 101))),
            "nested" => work.is_some_and(|w| w % 13 == 3),
            "author_type_tag" => {
                work.is_some_and(|w| w % AUTHORS == 17 && w % 3 == 2 && tags(w).contains(&131))
            }
            "tag_reverse" => work.is_some_and(|w| tags(w).contains(&131)),
            "directory_children" => {
                (1..AUTHOR_START).contains(&index) || work.is_some_and(|w| w.is_multiple_of(2))
            }
            "directory_parents" | "directory_roots" => index == 0,
            "relation_roots" => index == 0 || (AUTHOR_START..WORK_START).contains(&index),
            _ => false,
        }
    }

    pub fn validate(&self, page: &ItemList, limit: u32, count: u64) -> Result<()> {
        require(
            page.entries.len() <= limit as usize,
            "query exceeded page limit",
        )?;
        require(
            !page.has_more || (!page.entries.is_empty() && !page.through.is_empty()),
            "nonprogressing query cursor",
        )?;
        for entry in &page.entries {
            let index = ordinal(&entry.item)?;
            require(
                index < count && self.matches(index),
                "database filter returned an unexpected item",
            )?;
            match &self.query.scope {
                ItemQueryScope::All | ItemQueryScope::Roots { .. } => require(
                    entry.edge.is_none(),
                    "root/all entry unexpectedly carries an edge",
                )?,
                ItemQueryScope::Children { parent, relation } => {
                    let edge = entry.edge.as_ref().ok_or("child entry has no edge")?;
                    require(
                        edge.parent == *parent
                            && edge.child == entry.item.id
                            && edge.relation == *relation
                            && edge.alive
                            && edge.visible,
                        "child relation projection differs",
                    )?;
                    if self.name == "author_type_tag" {
                        require(
                            edge.types.contains(&ASSERTION.into())
                                && edge.properties.get("role") == Some(&json!("creator")),
                            "edge filter did not run before pagination",
                        )?;
                    }
                }
                ItemQueryScope::Parents { child, relation } => {
                    let edge = entry.edge.as_ref().ok_or("parent entry has no edge")?;
                    require(
                        edge.child == *child
                            && edge.parent == entry.item.id
                            && edge.relation == *relation
                            && edge.alive
                            && edge.visible,
                        "reverse relation projection differs",
                    )?;
                }
            }
        }
        Ok(())
    }
}

pub(super) async fn local_edit(store: &Store, fixture: &mut Fixture, sync: bool) -> Result<Value> {
    let id = fixture.id(WORK_START)?;
    let before = store
        .item_get(&space(), &id)
        .await?
        .ok_or("sample item missing")?;
    let counter = if sync { 2 } else { 1 };
    let command = if sync {
        "metadata-v1-incremental-edit"
    } else {
        "metadata-v1-local-edit"
    };
    let prefix = if sync { "sync:" } else { "local:" };
    let path = vec![ItemPropertyPathSegment::Key("nested".into())];
    let mut labels = path.clone();
    labels.push(ItemPropertyPathSegment::Key("labels".into()));
    let mut note = path.clone();
    note.push(ItemPropertyPathSegment::Key("note".into()));
    let mutations = vec![ItemMutation::EditProperties {
        item: ItemRef::Id(id.clone()),
        mutations: vec![
            ItemPropertyMutation::MapSet {
                path,
                key: "counter".into(),
                value: ItemPropertyValue::Json(json!(counter)),
            },
            ItemPropertyMutation::ListInsert {
                path: labels,
                index: 0,
                values: vec![ItemPropertyValue::Json(json!(prefix))],
            },
            ItemPropertyMutation::TextInsert {
                path: note,
                index: 0,
                text: prefix.into(),
            },
        ],
    }];
    let started = Instant::now();
    let result = store
        .item_mutate(&space(), command, None, &mutations)
        .await?;
    let elapsed = millis(started);
    require(
        result.receipt.applied && result.receipt.durable,
        "local property update did not apply",
    )?;
    let after = store
        .item_get(&space(), &id)
        .await?
        .ok_or("updated item missing")?;
    require(
        after.summary == before.summary,
        "property edit changed item identity or types",
    )?;
    for key in [
        "ordinal",
        "rating",
        "published",
        "tag_ordinals",
        "author_ordinal",
        "featured",
    ] {
        require(
            after.properties.get(key) == before.properties.get(key),
            "local edit changed unrelated fields",
        )?;
    }
    let nested = after
        .properties
        .get("nested")
        .ok_or("nested properties missing")?;
    require(
        nested
            .get("counter")
            .and_then(Value::as_u64)
            .is_some_and(|n| n >= counter),
        "nested scalar update missing",
    )?;
    require(
        nested
            .get("labels")
            .and_then(Value::as_array)
            .is_some_and(|labels| labels.contains(&json!(prefix))),
        "nested list update missing",
    )?;
    require(
        nested
            .get("note")
            .and_then(Value::as_str)
            .is_some_and(|text| text.contains(prefix)),
        "LoroText update missing",
    )?;
    Ok(
        json!({"duration_ms": elapsed, "duplicate": result.receipt.duplicate, "durable": true, "map_list_text_verified": true}),
    )
}

pub(super) async fn run(store: &Store, fixture: &mut Fixture, options: &Options) -> Result<Value> {
    let state = fixture.state(store).await?;
    let mut results = Vec::new();
    for case in cases(fixture)? {
        let first = store
            .item_query(&space(), &case.query, "", options.page_size)
            .await?;
        case.validate(&first, options.page_size, fixture.manifest.count)?;
        let mut requests = vec![("first", String::new(), first.clone())];
        if first.has_more {
            let next = store
                .item_query(&space(), &case.query, &first.through, options.page_size)
                .await?;
            case.validate(&next, options.page_size, fixture.manifest.count)?;
            require(
                !next.entries.is_empty() && next.through != first.through,
                "continuation cursor did not advance",
            )?;
            requests.push(("continuation", first.through.clone(), next));
        }
        for (position, after, expected) in requests {
            let mut samples = Vec::with_capacity(options.samples);
            for sample in 0..options.warmup + options.samples {
                let started = Instant::now();
                let actual = store
                    .item_query(&space(), &case.query, &after, options.page_size)
                    .await?;
                let elapsed = millis(started);
                require(actual == expected, "stable repeated query changed")?;
                if sample >= options.warmup {
                    samples.push(elapsed);
                }
            }
            results.push(
                json!({"query": case.name, "position": position, "samples_ms": samples,
                "returned": expected.entries.len(), "has_more": expected.has_more,
                "warmup": options.warmup, "filter": case.query}),
            );
        }
    }
    let stable = fixture.state(store).await?;
    require(stable == state, "query phase modified the logical library")?;
    // A real cursor is bound to its filter and space; failed calls must not mutate state.
    let mut all_cases = cases(fixture)?;
    let all = all_cases.remove(0);
    let first = store.item_query(&space(), &all.query, "", 1).await?;
    require(first.has_more, "fixture too small for cursor checks")?;
    require(
        store
            .item_query(&space(), &all_cases[0].query, &first.through, 1)
            .await
            .is_err(),
        "query accepted another filter's cursor",
    )?;
    let wrong_space = ItemSpaceKey {
        app_id: "metadata-scale".into(),
        workspace_id: "another-library".into(),
    };
    require(
        store
            .item_query(&wrong_space, &all.query, &first.through, 1)
            .await
            .is_err(),
        "query accepted another space's cursor",
    )?;
    let edit = local_edit(store, fixture, false).await?;
    Ok(
        json!({"queries": results, "query_samples_per_position": options.samples,
        "local_update": edit, "cursor_scope_rejected": true,
        "percentiles": "external runner emits p50 only at n>=20 and p95 only at n>=100; repeated warm-cache queries in one process, not independent startup samples",
        "expected": fixture.expected(), "state": fixture.state(store).await?}),
    )
}

pub(super) async fn reopen(store: &Store, fixture: &mut Fixture, page_size: u32) -> Result<Value> {
    let started = Instant::now();
    let state = fixture.state(store).await?;
    let mut checked = 0;
    for index in [
        0,
        AUTHOR_START + 17,
        TAG_START + 131,
        WORK_START,
        fixture.manifest.count / 2,
        fixture.manifest.count - 1,
    ] {
        let item = store
            .item_get(&space(), &fixture.id(index)?)
            .await?
            .ok_or("reopened sample missing")?;
        require(
            ordinal(&item.summary)? == index
                && item.properties.get("ordinal").and_then(Value::as_u64) == Some(index),
            "reopened sample identity or property differs",
        )?;
        checked += 1;
    }
    for case in cases(fixture)? {
        let page = store
            .item_query(&space(), &case.query, "", page_size)
            .await?;
        case.validate(&page, page_size, fixture.manifest.count)?;
    }
    // The public directory wrapper excludes authors/tags, while generic Roots stays open.
    let roots = store.item_children(&space(), None, "", page_size).await?;
    require(
        roots.entries.len() == 1 && roots.entries[0].item.id == fixture.id(0)? && !roots.has_more,
        "catalog metadata polluted the directory roots",
    )?;
    let issues = store.item_schema_issues(&space(), "", 1).await?;
    require(
        issues.entries.is_empty() && !issues.has_more,
        "registered synthetic fixture has schema issues",
    )?;
    Ok(
        json!({"state": state, "sampled_items": checked, "reads_ms": millis(started),
        "directory_isolation": true, "schema_issues": 0,
        "cache_condition": "new Store in a new process; operating-system caches retained"}),
    )
}
