//! One real Store fixture for SQLite, PostgreSQL and Core transport consumers.
#![allow(dead_code)]
mod contracts;
mod hash;
mod retained;

pub use contracts::all;
pub use hash::{
    COLLISION_PREFIX, collision_capacity, directory_hash, directory_prefix, hash_capacity,
    hash_collisions, hash_lookup, hash_retained,
};
pub use retained::retained_closure;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use weft_storage::{Store, items::*};

pub struct Fixture {
    pub key: ItemSpaceKey,
    pub items: BTreeMap<String, String>,
    pub edges: BTreeMap<String, String>,
    pub version: ItemReadVersion,
}

pub fn create(name: &str, kind: &str, properties: Value) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        kind: ItemContentKind::Metadata,
        types: vec![kind.into()],
        title: if kind == "namespace" {
            "same namespace name".into()
        } else {
            name.into()
        },
        properties: serde_json::from_value(properties).unwrap(),
        file: None,
    }
}

pub fn index(name: &str, value_type: ItemSchemaValueType) -> ItemMutation {
    create(
        &format!("index-{name}"),
        PROPERTY_SCHEMA_TYPE,
        json!({"definition": ItemPropertyDefinition {
            name: name.into(), value_index: true, value_type, cardinality: ItemSchemaCardinality::One, ref_types: vec![],
        }}),
    )
}

pub fn component_definition(enabled: bool) -> ItemPropertyDefinition {
    ItemPropertyDefinition {
        name: "directory_components".into(),
        value_index: enabled,
        value_type: ItemSchemaValueType::String,
        cardinality: ItemSchemaCardinality::Many,
        ref_types: vec![],
    }
}

/// Only raw directory members, never repeated ancestor prefixes or the leaf.
pub fn directory_components(relative: &str) -> Vec<&str> {
    let Some((parent, _)) = relative.rsplit_once('/') else {
        return vec![];
    };
    let members: std::collections::BTreeSet<_> = parent.split('/').collect();
    assert!(members.iter().map(|c| c.len()).sum::<usize>() <= relative.len());
    members.into_iter().collect()
}

pub fn link(name: &str, from: &str, to: &str, relation: &str) -> ItemMutation {
    ItemMutation::Link {
        temp_id: name.into(),
        parent: ItemRef::Temp(from.into()),
        child: ItemRef::Temp(to.into()),
        relation: relation.into(),
        types: vec![],
        name: name.into(),
        properties: Default::default(),
        order: ItemOrderTarget::End,
    }
}

pub fn file(name: &str) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        kind: ItemContentKind::File,
        types: vec![],
        title: name.into(),
        properties: Default::default(),
        file: Some(ItemFile {
            hash: "a".repeat(64),
            size: 1,
            media_type: "application/octet-stream".into(),
        }),
    }
}

pub fn step(relation: &str) -> DateRelationStep {
    DateRelationStep {
        relation: relation.into(),
        direction: ItemRelationDirection::Outgoing,
        edge_predicate: ItemEdgePredicate::default(),
        target_predicate: ItemPredicate::default(),
    }
}

pub fn equal(path: &str, value: &str) -> ItemPredicate {
    ItemFilter {
        types: vec![],
        properties: vec![ItemPropertyFilter {
            path: vec![path.into()],
            operator: ItemPropertyOperator::Eq,
            value: ItemScalar::String(value.into()),
        }],
    }
    .into()
}

pub fn long_component(suffix: &str) -> String {
    format!("{}{suffix}", "é".repeat(2500))
}
pub fn deep_components() -> Vec<String> {
    (0..255).map(|n| format!("d{n:03}")).collect()
}

pub async fn seed(store: &Store, label: &str) -> Fixture {
    let key = ItemSpaceKey {
        app_id: "source-path-contract".into(),
        workspace_id: format!("{label}-{}", uuid::Uuid::now_v7()),
    };
    let mut mutations = vec![
        index("relative_path", ItemSchemaValueType::String),
        create(
            "index-directory_components",
            PROPERTY_SCHEMA_TYPE,
            json!({"definition": component_definition(true)}),
        ),
        index("provider", ItemSchemaValueType::String),
        index("day", ItemSchemaValueType::Integer),
        create("work-a", "work", json!({})),
        create("work-b", "work", json!({})),
        create("outside", "outside", json!({})),
        create("namespace-a", "namespace", json!({})),
        create("namespace-b", "namespace", json!({})),
        create("namespace-empty", "namespace", json!({})),
        file("shared-file"),
        create("not-file", "path", json!({})),
        create("shared-path", "path", json!({})),
        link("shared-binding", "shared-path", "shared-file", "bytes"),
        create("sibling-date", "source", json!({"day":1000})),
        link("sibling-date", "work-a", "sibling-date", "sibling"),
    ];
    for (source, work, namespace, relative, provider, day) in [
        (
            "first-a",
            "work-a",
            "namespace-a",
            "abc/first.txt".into(),
            "A",
            0,
        ),
        (
            "first-b",
            "work-a",
            "namespace-a",
            "abc/first.txt".into(),
            "B",
            1000,
        ),
        (
            "second",
            "work-b",
            "namespace-a",
            "abc/second.txt".into(),
            "A",
            2000,
        ),
        (
            "other-namespace",
            "work-a",
            "namespace-b",
            "abc/first.txt".into(),
            "A",
            0,
        ),
        (
            "adjacent",
            "work-a",
            "namespace-a",
            "abcd/adjacent.txt".into(),
            "A",
            0,
        ),
        (
            "same-name-file",
            "work-a",
            "namespace-a",
            "abc".into(),
            "A",
            0,
        ),
        (
            "unicode",
            "work-a",
            "namespace-a",
            "猫/e\u{301}/🙂.jpg".into(),
            "A",
            0,
        ),
        (
            "long-1",
            "work-a",
            "namespace-a",
            format!("{}/file", long_component("1")),
            "A",
            0,
        ),
        (
            "long-2",
            "work-a",
            "namespace-a",
            format!("{}/file", long_component("2")),
            "A",
            0,
        ),
        (
            "deep",
            "work-a",
            "namespace-a",
            format!("{}/leaf", deep_components().join("/")),
            "A",
            0,
        ),
        (
            "outside-source",
            "outside",
            "namespace-a",
            "invisible/outside".into(),
            "A",
            0,
        ),
    ] {
        let path = if source.starts_with("first-") {
            "shared-path".into()
        } else {
            format!("path-{source}")
        };
        mutations.push(create(
            source,
            "source",
            json!({"relative_path":relative,"directory_components":directory_components(&relative),"provider":provider,"day":day}),
        ));
        mutations.push(link(&format!("unit-{source}"), work, source, "source"));
        mutations.push(link(
            &format!("namespace-{source}"),
            source,
            namespace,
            "namespace",
        ));
        if !source.starts_with("first-") {
            mutations.push(create(&path, "path", json!({})));
            mutations.push(link(
                &format!("binding-{source}"),
                &path,
                "shared-file",
                "bytes",
            ));
        }
        mutations.push(link(&format!("path-{source}"), source, &path, "owned-path"));
    }
    // Parallel unit/source and namespace edges do not duplicate an occurrence.
    mutations.push(link("duplicate-source", "work-a", "first-a", "source"));
    mutations.push(link(
        "duplicate-namespace",
        "first-a",
        "namespace-a",
        "namespace",
    ));
    // A shared node/entry alone cannot prove Source -> Path ownership.
    mutations.extend([
        create("shared-node", "node", json!({})),
        create(
            "unowned",
            "source",
            json!({"relative_path":"invisible/unowned", "directory_components":["invisible"]}),
        ),
        link("unowned-unit", "work-a", "unowned", "source"),
        link(
            "unowned-namespace",
            "unowned",
            "namespace-empty",
            "namespace",
        ),
        link("path-node", "shared-path", "shared-node", "node"),
        link("node-source", "shared-node", "unowned", "entry-source"),
    ]);
    // Missing, malformed and non-File witnesses never invent directories.
    for (source, relative, target) in [
        ("missing-file", "invisible/missing", None),
        ("wrong-kind", "invisible/wrong-kind", Some("not-file")),
        ("empty-component", "invisible//empty", Some("shared-file")),
        ("dot-component", "invisible/../dot", Some("shared-file")),
        ("nul-component", "invisible/\0/nul", Some("shared-file")),
        ("trailing-slash", "invisible/trailing/", Some("shared-file")),
    ] {
        let path = format!("path-{source}");
        mutations.extend([
            create(source, "source", json!({"relative_path":relative,"directory_components":directory_components(relative)})),
            create(&path, "path", json!({})),
            link(&format!("unit-{source}"), "work-a", source, "source"),
            link(
                &format!("namespace-{source}"),
                source,
                "namespace-empty",
                "namespace",
            ),
            link(&format!("owned-{source}"), source, &path, "owned-path"),
        ]);
        if let Some(target) = target {
            mutations.push(link(&format!("binding-{source}"), &path, target, "bytes"));
        }
    }
    let made = store
        .item_mutate(&key, "seed", None, &mutations)
        .await
        .unwrap();
    Fixture {
        key,
        version: ItemReadVersion::from(&made.state),
        items: made.created_items,
        edges: made.created_edges,
    }
}

impl Fixture {
    pub fn id(&self, name: &str) -> &str {
        &self.items[name]
    }
    pub fn position(&self, namespace: &str, components: &[&str]) -> ItemSourcePathPosition {
        ItemSourcePathPosition {
            namespace_id: self.id(namespace).into(),
            components: components.iter().map(|s| (*s).into()).collect(),
        }
    }
    pub fn request(&self, position: Option<ItemSourcePathPosition>) -> ItemSourceChildrenRequest {
        ItemSourceChildrenRequest {
            scope: ItemSelectionScope {
                selection: ItemSelection::Query {
                    query: ItemQuery {
                        scope: ItemQueryScope::All,
                        predicate: ItemFilter {
                            types: vec!["work".into()],
                            properties: vec![],
                        }
                        .into(),
                        order: vec![],
                    },
                },
                groups: vec![],
                unit_predicate: ItemPredicate::default(),
                generation: "source-view-1".into(),
            },
            source_steps: vec![step("source")],
            namespace_relation: "namespace".into(),
            path_relation: "owned-path".into(),
            file_relation: "bytes".into(),
            path: vec!["relative_path".into()],
            position,
            identity: None,
            after: String::new(),
            limit: 1,
            expected: self.version.clone(),
        }
    }
}

pub async fn pages(
    store: &Store,
    key: &ItemSpaceKey,
    point: &ItemReadPoint,
    mut request: ItemSourceChildrenRequest,
) -> Vec<ItemSourceChild> {
    let mut entries = vec![];
    for _ in 0..256 {
        let page = store
            .item_source_children_at(key, point, &request)
            .await
            .unwrap();
        assert!(page.entries.len() <= request.limit as usize);
        assert!(page.through.len() <= 4096);
        assert_eq!(page.version, request.expected);
        page.validate().unwrap();
        entries.extend(page.entries);
        request.after = page.through;
        request.limit = 2; // A cursor does not bind page size.
        if !page.has_more {
            let done = store
                .item_source_children_at(key, point, &request)
                .await
                .unwrap();
            assert!(done.entries.is_empty());
            assert!(!done.has_more);
            assert_eq!(done.through, request.after);
            return entries;
        }
    }
    panic!("source child fixture did not terminate");
}

pub fn identity(entry: &ItemSourceChild) -> ItemSourceChildIdentity {
    match entry {
        ItemSourceChild::Namespace { item } => ItemSourceChildIdentity::Namespace {
            namespace_id: item.id.clone(),
        },
        ItemSourceChild::Directory { position } => ItemSourceChildIdentity::Directory {
            position: position.clone(),
        },
        ItemSourceChild::File { identity, .. } => ItemSourceChildIdentity::File {
            identity: identity.clone(),
        },
    }
}

pub fn source_ids(entries: &[ItemSourceChild]) -> Vec<String> {
    let mut result: Vec<_> = entries
        .iter()
        .filter_map(|entry| match entry {
            ItemSourceChild::File { identity, .. } => Some(identity.source_id.clone()),
            _ => None,
        })
        .collect();
    result.sort();
    result
}
