//! Shared real-Store contracts; projection edits below only simulate collisions.
use super::*;
use sea_orm::{
    ConnectionTrait,
    sea_query::{Alias, Expr, ExprTrait, Query},
};

pub fn directory_hash(
    f: &Fixture,
    namespace: &str,
    parent: &[&str],
    component: &str,
) -> ItemSourceChildrenRequest {
    ItemSourceChildrenRequest {
        identity: Some(ItemSourceChildIdentity::DirectoryHash {
            value_hash: blake3::hash(component.as_bytes()).to_hex().to_string(),
            component_path: vec!["directory_components".into()],
        }),
        limit: 128,
        ..f.request(Some(f.position(namespace, parent)))
    }
}

async fn lookup(
    store: &Store,
    f: &Fixture,
    namespace: &str,
    parent: &[&str],
    component: &str,
    exists: bool,
) {
    let request = directory_hash(f, namespace, parent, component);
    let page = store.item_source_children(&f.key, &request).await.unwrap();
    assert_eq!(page.version, f.version);
    assert!(!page.has_more);
    assert!(page.through.is_empty());
    let mut components = parent.to_vec();
    components.push(component);
    let expected = if exists {
        vec![ItemSourceChild::Directory {
            position: f.position(namespace, &components),
        }]
    } else {
        vec![]
    };
    assert_eq!(page.entries, expected);
}

fn source(f: &Fixture, name: &str, relative: &str, members: Value) -> Vec<ItemMutation> {
    let mut mutations = vec![create(
        name,
        "source",
        json!({
            "relative_path":relative, "directory_components":members
        }),
    )];
    for (suffix, parent, child, relation) in [
        (
            "unit",
            ItemRef::Id(f.id("work-a").into()),
            ItemRef::Temp(name.into()),
            "source",
        ),
        (
            "namespace",
            ItemRef::Temp(name.into()),
            ItemRef::Id(f.id("namespace-a").into()),
            "namespace",
        ),
        (
            "path",
            ItemRef::Temp(name.into()),
            ItemRef::Id(f.id("shared-path").into()),
            "owned-path",
        ),
    ] {
        mutations.push(ItemMutation::Link {
            temp_id: format!("{name}-{suffix}"),
            parent,
            child,
            relation: relation.into(),
            types: vec![],
            name: suffix.into(),
            properties: Default::default(),
            order: ItemOrderTarget::End,
        });
    }
    mutations
}

async fn mutate(store: &Store, f: &mut Fixture, name: &str, mutations: &[ItemMutation]) {
    let made = store
        .item_mutate(&f.key, name, None, mutations)
        .await
        .unwrap();
    f.version = ItemReadVersion::from(&made.state);
    f.items.extend(made.created_items);
    f.edges.extend(made.created_edges);
}

fn set(f: &Fixture, name: &str, key: &str, value: Value) -> ItemMutation {
    ItemMutation::SetProperty {
        item: ItemRef::Id(f.id(name).into()),
        key: key.into(),
        value: Some(value),
    }
}

pub async fn hash_lookup(store: &Store) {
    let mut f = seed(store, "hash").await;
    // Same V/S/P/File fixture as paging: three Sources still yield one directory.
    lookup(store, &f, "namespace-a", &[], "abc", true).await;
    lookup(store, &f, "namespace-b", &[], "abc", true).await;
    lookup(store, &f, "namespace-empty", &[], "invisible", false).await;
    lookup(store, &f, "namespace-a", &[], "invisible", false).await;
    lookup(store, &f, "namespace-a", &["猫"], "e\u{301}", true).await;
    lookup(store, &f, "namespace-a", &["猫"], "é", false).await;
    lookup(store, &f, "namespace-a", &[], &long_component("1"), true).await;
    lookup(store, &f, "namespace-a", &[], &long_component("2"), true).await;
    lookup(store, &f, "namespace-a", &["abc"], "first.txt", false).await;
    let deep = deep_components();
    let parent: Vec<_> = deep[..254].iter().map(String::as_str).collect();
    lookup(store, &f, "namespace-a", &parent, &deep[254], true).await;

    let mut mutations = vec![];
    for (name, relative, members) in [
        ("left", "left/repeat/leaf", json!(["left", "repeat"])),
        ("right", "right/repeat/leaf", json!(["right", "repeat"])),
        (
            "repeated",
            "repeat/repeat/leaf",
            json!(directory_components("repeat/repeat/leaf")),
        ),
        ("wrong-level", "other/leaf", json!(["repeat"])),
        ("extra", "real/child/file", json!(["fake", "real", "child"])),
        ("stale-array", "moved/leaf", json!(["old"])),
        ("missing-member", "left/unindexed/leaf", json!([])),
        ("other-owner", "else/leaf", json!(["unindexed"])),
        ("leaf-member", "just-file", json!(["just-file"])),
        ("escaped", "%2F\\ name/file", json!(["%2F\\ name"])),
    ] {
        mutations.extend(source(&f, name, relative, members));
    }
    mutate(store, &mut f, "hash-cases", &mutations).await;
    for (parent, component, exists) in [
        (vec!["left"], "repeat", true),
        (vec!["right"], "repeat", true),
        (vec![], "repeat", true),
        (vec!["repeat"], "repeat", true),
        (vec!["other"], "repeat", false),
        (vec!["left"], "right", false),
        (vec![], "fake", false),
        (vec!["real"], "fake", false),
        (vec![], "old", false),
        (vec![], "moved", false),
        (vec!["left"], "unindexed", false),
        (vec![], "just-file", false),
        (vec![], "%2F\\ name", true),
    ] {
        lookup(store, &f, "namespace-a", &parent, component, exists).await;
    }
    assert_eq!(directory_components("repeat/repeat/leaf"), ["repeat"]);

    // The indexed component still belongs to the Source selected by dates/groups.
    let base = directory_hash(&f, "namespace-a", &[], "abc");
    let dates = contracts::dated(
        &base,
        DateSourceSelector::Related {
            steps: vec![step("source")],
            owner: DateSourceOwner::Target,
        },
        DateMemberFilter::CivilRange {
            start_day: 1000,
            end_day: 1001,
        },
    );
    let selected = store.item_source_children(&f.key, &dates).await.unwrap();
    assert_eq!(selected.entries.len(), 1);
    let mut crossed = dates.clone();
    crossed.scope.groups.push(ItemGroupConstraint {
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
    assert!(
        store
            .item_source_children(&f.key, &crossed)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    assert!(
        !store
            .item_source_children_explain(&f.key, &base)
            .await
            .unwrap()
            .is_empty()
    );

    for invalid in 0..6 {
        let mut request = base.clone();
        match invalid {
            0 => request.position = None,
            1 => request.limit = 127,
            2 => request.after = "cursor".into(),
            3 => {
                if let Some(ItemSourceChildIdentity::DirectoryHash { value_hash, .. }) =
                    &mut request.identity
                {
                    *value_hash = "a".repeat(63);
                }
            }
            4 => {
                if let Some(ItemSourceChildIdentity::DirectoryHash { value_hash, .. }) =
                    &mut request.identity
                {
                    *value_hash = "A".repeat(64);
                }
            }
            _ => {
                if let Some(ItemSourceChildIdentity::DirectoryHash { component_path, .. }) =
                    &mut request.identity
                {
                    component_path.clear();
                }
            }
        }
        assert!(matches!(
            store.item_source_children(&f.key, &request).await,
            Err(ItemError::InvalidPage)
        ));
    }
}

fn indexing(f: &Fixture, enabled: bool) -> ItemMutation {
    ItemMutation::EditProperties {
        item: ItemRef::Id(f.id("index-directory_components").into()),
        mutations: vec![ItemPropertyMutation::MapSet {
            path: vec![],
            key: "definition".into(),
            value: ItemPropertyValue::Atomic(json!(component_definition(enabled))),
        }],
    }
}

pub async fn hash_retained(store: &Store) {
    let mut f = seed(store, "hash-retained").await;
    let enabled = store
        .item_retain_current(&f.key, "hash-enabled")
        .await
        .unwrap();
    let old = ItemReadPoint::Retained(enabled.clone());
    let request = directory_hash(&f, "namespace-a", &["猫"], "e\u{301}");
    let expected = store.item_source_children(&f.key, &request).await.unwrap();
    assert_eq!(expected.entries.len(), 1);
    let changes = [indexing(&f, false)];
    mutate(store, &mut f, "hash-disable-index", &changes).await;
    let disabled_request = ItemSourceChildrenRequest {
        expected: f.version.clone(),
        ..request.clone()
    };
    assert!(
        matches!(store.item_source_children(&f.key, &disabled_request).await,
        Err(ItemError::PropertyNotIndexed { property }) if property == "directory_components")
    );
    let disabled = store
        .item_retain_current(&f.key, "hash-disabled")
        .await
        .unwrap();
    assert_eq!(
        store
            .item_source_children_at(&f.key, &old, &request)
            .await
            .unwrap(),
        expected
    );
    let changes = [
        indexing(&f, true),
        set(&f, "unicode", "relative_path", json!("new/leaf")),
        set(&f, "unicode", "directory_components", json!(["new"])),
    ];
    mutate(store, &mut f, "hash-enable-and-move", &changes).await;
    assert!(
        matches!(store.item_source_children_at(&f.key, &ItemReadPoint::Retained(disabled.clone()), &disabled_request).await,
        Err(ItemError::PropertyNotIndexed { property }) if property == "directory_components")
    );
    lookup(store, &f, "namespace-a", &["猫"], "e\u{301}", false).await;
    lookup(store, &f, "namespace-a", &[], "new", true).await;
    assert_eq!(
        store
            .item_source_children_at(&f.key, &old, &request)
            .await
            .unwrap(),
        expected
    );
    assert!(
        !store
            .item_source_children_explain_at(&f.key, &old, &request)
            .await
            .unwrap()
            .is_empty()
    );
    let changes = [ItemMutation::Delete {
        item: ItemRef::Id(f.id("shared-file").into()),
    }];
    mutate(store, &mut f, "hash-delete-file", &changes).await;
    lookup(store, &f, "namespace-a", &[], "new", false).await;
    assert_eq!(
        store
            .item_source_children_at(&f.key, &old, &request)
            .await
            .unwrap(),
        expected
    );
    assert!(matches!(
        store.item_source_children(&f.key, &request).await,
        Err(ItemError::StaleVersion)
    ));
    store.item_release_retained(&enabled).await.unwrap();
    store.item_release_retained(&disabled).await.unwrap();
    assert!(matches!(
        store.item_source_children_at(&f.key, &old, &request).await,
        Err(ItemError::StaleVersion)
    ));
}

pub const COLLISION: &str = "forced-component-collision";

/// A test-only projection seam simulates full BLAKE3 collisions. The complete
/// member bytes, raw paths and live graph remain independent real Store data.
async fn force_collisions(store: &Store, f: &Fixture) {
    let update = Query::update()
        .table(Alias::new("weft_item_property"))
        .value(
            Alias::new("value_hash"),
            blake3::hash(COLLISION.as_bytes()).as_bytes().to_vec(),
        )
        .and_where(Expr::col(Alias::new("app_id")).eq(&f.key.app_id))
        .and_where(Expr::col(Alias::new("workspace_id")).eq(&f.key.workspace_id))
        .and_where(Expr::col(Alias::new("owner_kind")).eq("item"))
        .and_where(
            Expr::col(Alias::new("path"))
                .eq(serde_json::to_string(&["directory_components"]).unwrap()),
        )
        .and_where(Expr::col(Alias::new("value_kind")).eq("string"))
        .to_owned();
    let result = store.connection().execute(&update).await.unwrap();
    assert!(result.rows_affected() >= 128);
}

pub async fn hash_collisions(store: &Store, label: &str) -> Fixture {
    let key = ItemSpaceKey {
        app_id: "source-hash-collision".into(),
        workspace_id: format!("{label}-{}", uuid::Uuid::new_v4()),
    };
    let made = store
        .item_mutate(
            &key,
            "collision-base",
            None,
            &[
                index("relative_path", ItemSchemaValueType::String),
                create(
                    "index-directory_components",
                    PROPERTY_SCHEMA_TYPE,
                    json!({"definition": component_definition(true)}),
                ),
                create("work-a", "work", json!({})),
                create("namespace-a", "namespace", json!({})),
                create("shared-path", "path", json!({})),
                file("shared-file"),
                link("shared-binding", "shared-path", "shared-file", "bytes"),
            ],
        )
        .await
        .unwrap();
    let mut f = Fixture {
        key,
        version: ItemReadVersion::from(&made.state),
        items: made.created_items,
        edges: made.created_edges,
    };
    // Separate bounded commands avoid depending on a large multi-document write.
    for batch in 0..9 {
        let mut mutations = vec![];
        for n in (batch * 16)..std::cmp::min((batch + 1) * 16, 129) {
            let component = format!("collision-{n:03}");
            mutations.extend(source(
                &f,
                &component,
                &format!("{component}/leaf"),
                json!([component]),
            ));
        }
        mutate(store, &mut f, &format!("collision-{batch}"), &mutations).await;
    }
    force_collisions(store, &f).await;
    f
}

pub async fn hash_capacity(store: &Store) {
    let mut f = hash_collisions(store, "store").await;
    let request = directory_hash(&f, "namespace-a", &[], COLLISION);
    assert!(matches!(
        store.item_source_children(&f.key, &request).await,
        Err(ItemError::Capacity)
    ));
    // 129 live Sources now witness 128 directories. The limit applies after
    // complete-component deduplication, not to candidate rows or occurrences.
    let changes = [
        set(
            &f,
            "collision-128",
            "relative_path",
            json!("collision-000/leaf"),
        ),
        set(
            &f,
            "collision-128",
            "directory_components",
            json!(["collision-000"]),
        ),
    ];
    mutate(store, &mut f, "collapse-one-directory", &changes).await;
    force_collisions(store, &f).await;
    let page = store
        .item_source_children(&f.key, &directory_hash(&f, "namespace-a", &[], COLLISION))
        .await
        .unwrap();
    assert_eq!(page.entries.len(), 128);
    assert!(!page.has_more);
    assert!(page.through.is_empty());
    for (n, entry) in page.entries.iter().enumerate() {
        assert_eq!(
            entry,
            &ItemSourceChild::Directory {
                position: f.position("namespace-a", &[&format!("collision-{n:03}")])
            }
        );
    }
    let changes = [ItemMutation::Delete {
        item: ItemRef::Id(f.id("shared-file").into()),
    }];
    mutate(store, &mut f, "collision-delete-file", &changes).await;
    assert!(
        store
            .item_source_children(&f.key, &directory_hash(&f, "namespace-a", &[], COLLISION))
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    // Exact serialized envelope boundary, independent of Item property budgets.
    let mut bounded = ItemSourceChildrenPage {
        entries: vec![ItemSourceChild::Directory {
            position: f.position("namespace-a", &["x"]),
        }],
        through: String::new(),
        has_more: false,
        version: f.version,
    };
    let overhead = serde_json::to_vec(&bounded).unwrap().len() - 1;
    if let ItemSourceChild::Directory { position } = &mut bounded.entries[0] {
        position.components[0] = "x".repeat(MAX_ITEM_PAGE_BYTES - overhead);
    }
    assert_eq!(
        serde_json::to_vec(&bounded).unwrap().len(),
        MAX_ITEM_PAGE_BYTES
    );
    bounded.validate().unwrap();
    if let ItemSourceChild::Directory { position } = &mut bounded.entries[0] {
        position.components[0].push('x');
    }
    assert!(matches!(bounded.validate(), Err(ItemError::Capacity)));
}
