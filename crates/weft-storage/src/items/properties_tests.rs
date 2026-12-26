use super::*;
use loro::{ExportMode, LoroDoc};
use serde_json::json;

fn doc(peer: u64) -> LoroDoc {
    let doc = LoroDoc::new();
    doc.set_peer_id(peer).unwrap();
    doc
}

fn properties(value: Value) -> ItemProperties {
    let Value::Object(values) = value else {
        panic!("test properties must be an object");
    };
    values.into_iter().collect()
}

fn path(keys: &[&str]) -> ItemPropertyPath {
    keys.iter()
        .map(|key| ItemPropertyPathSegment::Key((*key).to_owned()))
        .collect()
}

fn map_set(path: ItemPropertyPath, key: &str, value: ItemPropertyValue) -> ItemPropertyMutation {
    ItemPropertyMutation::MapSet {
        path,
        key: key.to_owned(),
        value,
    }
}

fn sync(a: &LoroDoc, b: &LoroDoc) {
    a.commit();
    b.commit();
    a.import(&b.export(ExportMode::updates(&a.oplog_vv())).unwrap())
        .unwrap();
    b.import(&a.export(ExportMode::updates(&b.oplog_vv())).unwrap())
        .unwrap();
}

fn pair(value: Value) -> (LoroDoc, LoroDoc) {
    let a = doc(1);
    let b = doc(2);
    initialize(&a.get_map("meta"), &properties(value)).unwrap();
    sync(&a, &b);
    (a, b)
}

fn converge(a: &LoroDoc, b: &LoroDoc) -> ItemProperties {
    sync(a, b);
    let values = read(&a.get_map("meta")).unwrap();
    assert_eq!(values, read(&b.get_map("meta")).unwrap());
    assert_eq!(a.oplog_vv(), b.oplog_vv());
    values
}

fn container(meta: &LoroMap, path: &[ItemPropertyPathSegment]) -> Container {
    resolve(meta, path).unwrap()
}

#[test]
fn json_initialization_uses_real_containers_and_preserves_all_scalar_kinds() {
    let a = doc(1);
    let meta = a.get_map("meta");
    let expected = properties(json!({
        "null": null,
        "bool": false,
        "min": i64::MIN,
        "max": i64::MAX,
        "unsigned": u64::MAX,
        "above_signed": i64::MAX as u64 + 1,
        "above_float_integer": 9_007_199_254_740_993_u64,
        "fraction": 1.0000000000000002,
        "string": "\0\n\r\t\u{8}\u{c}\\\"🦀",
        "object": {"": [null, true, {"\0": "value"}]},
        "empty_array": [],
        "empty_object": {},
    }));
    initialize(&meta, &expected).unwrap();
    assert!(matches!(
        container(&meta, &path(&["object"])),
        Container::Map(_)
    ));
    assert!(matches!(
        container(&meta, &path(&["object", ""])),
        Container::List(_)
    ));
    let mut nested = path(&["object", ""]);
    nested.push(ItemPropertyPathSegment::Index(2));
    assert!(matches!(container(&meta, &nested), Container::Map(_)));
    assert!(matches!(
        meta.get(&prefixed("string")),
        Some(ValueOrContainer::Value(LoroValue::String(_)))
    ));
    let b = doc(2);
    assert_eq!(converge(&a, &b), expected);
}

#[test]
fn finite_float_bits_and_negative_zero_survive_register_updates_and_sync() {
    let (a, b) = pair(json!({}));
    let meta = a.get_map("meta");
    for bits in [
        0_u64,
        1,
        0x8000_0000_0000_0000,
        0x8000_0000_0000_0001,
        0x3ff0_0000_0000_0001,
        f64::MAX.to_bits(),
        f64::MIN.to_bits(),
        f64::MIN_POSITIVE.to_bits(),
    ] {
        let value = Value::Number(Number::from_f64(f64::from_bits(bits)).unwrap());
        set(&meta, "number", Some(&value)).unwrap();
        let values = converge(&a, &b);
        assert_eq!(values["number"].as_f64().unwrap().to_bits(), bits);
        edit(
            &meta,
            &[map_set(
                vec![],
                "atomic",
                ItemPropertyValue::Atomic(json!({"value": value})),
            )],
        )
        .unwrap();
        let values = converge(&a, &b);
        assert_eq!(values["atomic"]["value"].as_f64().unwrap().to_bits(), bits);
    }
    // Loro's native Double no-op comparison would incorrectly skip this update.
    for number in [-0.0_f64, 0.0, -0.0] {
        set(&meta, "number", Some(&json!(number))).unwrap();
        assert_eq!(
            converge(&a, &b)["number"].as_f64().unwrap().to_bits(),
            number.to_bits()
        );
    }
}

#[test]
fn concurrent_first_creation_merges_same_key_maps_at_every_level() {
    let a = doc(1);
    let b = doc(2);
    let id = uuid::Uuid::now_v7();
    let meta_a = crdt::create_entity(&a.get_map("items"), id).unwrap();
    sync(&a, &b);
    let meta_b = crdt::entity(&b.get_map("items"), id).unwrap();
    set(
        &meta_a,
        "profile",
        Some(&json!({"prefs": {"theme": "dark"}})),
    )
    .unwrap();
    set(
        &meta_b,
        "profile",
        Some(&json!({"prefs": {"language": "en"}})),
    )
    .unwrap();
    for location in [vec![], path(&["profile"]), path(&["profile", "prefs"])] {
        let left = container(&meta_a, &location);
        let right = container(&meta_b, &location);
        assert_eq!(left.id(), right.id());
        assert!(left.id().is_mergeable());
    }
    sync(&a, &b);
    let expected = properties(json!({"profile": {"prefs": {"theme": "dark", "language": "en"}}}));
    assert_eq!(read(&meta_a).unwrap(), expected);
    assert_eq!(read(&meta_b).unwrap(), expected);
}

#[test]
fn concurrent_nested_field_edits_survive_and_scalar_conflicts_converge() {
    let (a, b) = pair(json!({"profile": {"prefs": {"theme": "light", "language": "en"}}}));
    edit(
        &a.get_map("meta"),
        &[
            map_set(
                path(&["profile", "prefs"]),
                "theme",
                ItemPropertyValue::Json(json!("dark")),
            ),
            map_set(
                path(&["profile"]),
                "revision",
                ItemPropertyValue::Json(json!(1)),
            ),
        ],
    )
    .unwrap();
    edit(
        &b.get_map("meta"),
        &[
            map_set(
                path(&["profile", "prefs"]),
                "language",
                ItemPropertyValue::Json(json!("zh")),
            ),
            map_set(
                path(&["profile"]),
                "revision",
                ItemPropertyValue::Json(json!(2)),
            ),
        ],
    )
    .unwrap();
    let values = converge(&a, &b);
    assert_eq!(
        values["profile"]["prefs"],
        json!({"theme": "dark", "language": "zh"})
    );
    assert!(values["profile"]["revision"] == json!(1) || values["profile"]["revision"] == json!(2));
}

#[test]
fn concurrent_first_creation_merges_lists_and_text() {
    let (a, b) = pair(json!({}));
    for (doc, value) in [(&a, "A"), (&b, "B")] {
        edit(
            &doc.get_map("meta"),
            &[
                map_set(vec![], "list", ItemPropertyValue::Json(json!([value]))),
                map_set(vec![], "text", ItemPropertyValue::Text(value.to_owned())),
            ],
        )
        .unwrap();
    }
    for location in [path(&["list"]), path(&["text"])] {
        assert_eq!(
            container(&a.get_map("meta"), &location).id(),
            container(&b.get_map("meta"), &location).id()
        );
    }
    let values = converge(&a, &b);
    assert!(values["list"] == json!(["A", "B"]) || values["list"] == json!(["B", "A"]));
    assert!(values["text"] == json!("AB") || values["text"] == json!("BA"));
}

#[test]
fn concurrent_list_insertions_create_independent_editable_children() {
    let (a, b) = pair(json!({"list": []}));
    for doc in [&a, &b] {
        edit(
            &doc.get_map("meta"),
            &[ItemPropertyMutation::ListInsert {
                path: path(&["list"]),
                index: 0,
                values: vec![ItemPropertyValue::Json(
                    json!({"nested": {"initial": true}}),
                )],
            }],
        )
        .unwrap();
    }
    let mut first = path(&["list"]);
    first.push(ItemPropertyPathSegment::Index(0));
    assert_ne!(
        container(&a.get_map("meta"), &first).id(),
        container(&b.get_map("meta"), &first).id()
    );
    assert!(!container(&a.get_map("meta"), &first).id().is_mergeable());
    assert_eq!(converge(&a, &b)["list"].as_array().unwrap().len(), 2);
    let mut second = path(&["list"]);
    second.push(ItemPropertyPathSegment::Index(1));
    first.push(ItemPropertyPathSegment::Key("nested".into()));
    second.push(ItemPropertyPathSegment::Key("nested".into()));
    edit(
        &a.get_map("meta"),
        &[map_set(first, "left", ItemPropertyValue::Json(json!(1)))],
    )
    .unwrap();
    edit(
        &b.get_map("meta"),
        &[map_set(second, "right", ItemPropertyValue::Json(json!(2)))],
    )
    .unwrap();
    assert_eq!(
        converge(&a, &b)["list"],
        json!([
            {"nested": {"initial": true, "left": 1}},
            {"nested": {"initial": true, "right": 2}},
        ])
    );
}

#[test]
fn text_edits_use_unicode_scalars_and_concurrent_edits_merge() {
    let (a, b) = pair(json!({}));
    edit(
        &a.get_map("meta"),
        &[map_set(
            vec![],
            "text",
            ItemPropertyValue::Text("a🦀e\u{301}".into()),
        )],
    )
    .unwrap();
    sync(&a, &b);
    edit(
        &a.get_map("meta"),
        &[ItemPropertyMutation::TextInsert {
            path: path(&["text"]),
            index: 2,
            text: "L".into(),
        }],
    )
    .unwrap();
    edit(
        &b.get_map("meta"),
        &[
            ItemPropertyMutation::TextDelete {
                path: path(&["text"]),
                index: 0,
                len: 1,
            },
            ItemPropertyMutation::TextInsert {
                path: path(&["text"]),
                index: 3,
                text: "R".into(),
            },
        ],
    )
    .unwrap();
    assert_eq!(converge(&a, &b)["text"], json!("🦀Le\u{301}R"));
    edit(
        &a.get_map("meta"),
        &[ItemPropertyMutation::TextDelete {
            path: path(&["text"]),
            index: 0,
            len: 1,
        }],
    )
    .unwrap();
    assert_eq!(converge(&a, &b)["text"], json!("Le\u{301}R"));
}

#[test]
fn sequential_paths_follow_list_deletion_and_new_text_insertion() {
    let (a, b) = pair(json!({"list": ["remove", {"nested": []}]}));
    let meta = a.get_map("meta");
    let nested = vec![
        ItemPropertyPathSegment::Key("list".into()),
        ItemPropertyPathSegment::Index(0),
        ItemPropertyPathSegment::Key("nested".into()),
    ];
    let mut text = nested.clone();
    text.push(ItemPropertyPathSegment::Index(0));
    edit(
        &meta,
        &[
            ItemPropertyMutation::ListDelete {
                path: path(&["list"]),
                index: 0,
                len: 1,
            },
            ItemPropertyMutation::ListInsert {
                path: nested,
                index: 0,
                values: vec![ItemPropertyValue::Text("🦀".into())],
            },
            ItemPropertyMutation::TextInsert {
                path: text.clone(),
                index: 1,
                text: "ok".into(),
            },
            ItemPropertyMutation::TextDelete {
                path: text,
                index: 0,
                len: 1,
            },
            ItemPropertyMutation::ListDelete {
                path: path(&["list"]),
                index: 1,
                len: 0,
            },
        ],
    )
    .unwrap();
    assert_eq!(converge(&a, &b)["list"], json!([{"nested": ["ok"]}]));
}

#[test]
fn map_assignment_recursively_replaces_visible_content_and_keeps_identity() {
    let (a, b) = pair(json!({"profile": {"old": true, "nested": {"old": 1, "keep": 2}}}));
    let meta = a.get_map("meta");
    let profile = container(&meta, &path(&["profile"])).id();
    let nested = container(&meta, &path(&["profile", "nested"])).id();
    set(&meta, "profile", Some(&json!({"nested": {"keep": 3}}))).unwrap();
    assert_eq!(container(&meta, &path(&["profile"])).id(), profile);
    assert_eq!(container(&meta, &path(&["profile", "nested"])).id(), nested);
    assert_eq!(
        converge(&a, &b),
        properties(json!({"profile": {"nested": {"keep": 3}}}))
    );
    edit(
        &meta,
        &[
            ItemPropertyMutation::MapDelete {
                path: vec![],
                key: "profile".into(),
            },
            map_set(vec![], "replacement", ItemPropertyValue::Json(json!(true))),
        ],
    )
    .unwrap();
    assert_eq!(converge(&a, &b), properties(json!({"replacement": true})));
}

#[test]
fn deletion_hides_concurrent_child_edits_and_recreation_clears_observed_state() {
    let (a, b) = pair(json!({"profile": {"old": 1, "nested": {"old": 2}}}));
    let meta = a.get_map("meta");
    let identity = container(&meta, &path(&["profile"])).id();
    let nested = container(&meta, &path(&["profile", "nested"])).id();
    set(&meta, "profile", None).unwrap();
    edit(
        &b.get_map("meta"),
        &[map_set(
            path(&["profile"]),
            "concurrent",
            ItemPropertyValue::Json(json!(true)),
        )],
    )
    .unwrap();
    assert!(!converge(&a, &b).contains_key("profile"));
    set(&meta, "profile", Some(&json!({"nested": {"new": 3}}))).unwrap();
    assert_eq!(container(&meta, &path(&["profile"])).id(), identity);
    assert_eq!(container(&meta, &path(&["profile", "nested"])).id(), nested);
    assert_eq!(
        converge(&a, &b),
        properties(json!({"profile": {"nested": {"new": 3}}}))
    );
}

#[test]
fn recreation_preserves_unobserved_concurrent_edits_in_the_same_identity() {
    let (a, b) = pair(json!({"profile": {"old": true}}));
    let meta = a.get_map("meta");
    let identity = container(&meta, &path(&["profile"])).id();
    edit(
        &meta,
        &[
            ItemPropertyMutation::MapDelete {
                path: vec![],
                key: "profile".into(),
            },
            map_set(
                vec![],
                "profile",
                ItemPropertyValue::Json(json!({"new": true})),
            ),
        ],
    )
    .unwrap();
    edit(
        &b.get_map("meta"),
        &[map_set(
            path(&["profile"]),
            "remote",
            ItemPropertyValue::Json(json!(true)),
        )],
    )
    .unwrap();
    assert_eq!(container(&meta, &path(&["profile"])).id(), identity);
    assert_eq!(
        converge(&a, &b)["profile"],
        json!({"new": true, "remote": true})
    );
}

#[test]
fn deleted_lists_and_text_are_reinitialized_and_kind_changes_do_not_restore_old_content() {
    let (a, b) = pair(json!({"field": {"old": true}, "list": [{"old": true}]}));
    let meta = a.get_map("meta");
    edit(
        &meta,
        &[map_set(
            vec![],
            "text",
            ItemPropertyValue::Text("old".into()),
        )],
    )
    .unwrap();
    let field = container(&meta, &path(&["field"])).id();
    let list = container(&meta, &path(&["list"])).id();
    let text = container(&meta, &path(&["text"])).id();
    edit(
        &meta,
        &[
            ItemPropertyMutation::MapDelete {
                path: vec![],
                key: "list".into(),
            },
            ItemPropertyMutation::MapDelete {
                path: vec![],
                key: "text".into(),
            },
            map_set(
                vec![],
                "list",
                ItemPropertyValue::Json(json!([{"new": true}])),
            ),
            map_set(vec![], "text", ItemPropertyValue::Text("new".into())),
            map_set(vec![], "field", ItemPropertyValue::Json(json!([]))),
            map_set(vec![], "field", ItemPropertyValue::Text("temporary".into())),
            map_set(
                vec![],
                "field",
                ItemPropertyValue::Atomic(json!({"atomic": true})),
            ),
            map_set(
                vec![],
                "field",
                ItemPropertyValue::Json(json!({"new": true})),
            ),
        ],
    )
    .unwrap();
    assert_eq!(container(&meta, &path(&["field"])).id(), field);
    assert_eq!(container(&meta, &path(&["list"])).id(), list);
    assert_eq!(container(&meta, &path(&["text"])).id(), text);
    assert_eq!(
        converge(&a, &b),
        properties(json!({"field": {"new": true}, "list": [{"new": true}], "text": "new"}))
    );
}

#[test]
fn atomic_replacement_is_one_register_and_cannot_be_edited_internally() {
    let (a, b) = pair(json!({"value": {"old": true}, "list": []}));
    let left = json!({"left": u64::MAX, "nested": [1, {"x": true}]});
    let right = json!({"right": i64::MIN, "nested": [2, {"y": false}]});
    for (doc, value) in [(&a, &left), (&b, &right)] {
        edit(
            &doc.get_map("meta"),
            &[map_set(
                vec![],
                "value",
                ItemPropertyValue::Atomic(value.clone()),
            )],
        )
        .unwrap();
    }
    let values = converge(&a, &b);
    assert!(values["value"] == left || values["value"] == right);
    let meta = a.get_map("meta");
    assert!(matches!(
        meta.get(&prefixed("value")),
        Some(ValueOrContainer::Value(LoroValue::Map(_)))
    ));
    assert_eq!(
        edit(
            &meta,
            &[map_set(
                path(&["value"]),
                "bad",
                ItemPropertyValue::Json(json!(true))
            )]
        ),
        Err(ItemError::InvalidMutation)
    );
    edit(
        &meta,
        &[ItemPropertyMutation::ListInsert {
            path: path(&["list"]),
            index: 0,
            values: vec![ItemPropertyValue::Atomic(
                json!([u64::MAX, {"key": "value"}]),
            )],
        }],
    )
    .unwrap();
    let mut atomic_list = path(&["list"]);
    atomic_list.push(ItemPropertyPathSegment::Index(0));
    assert_eq!(
        edit(
            &meta,
            &[ItemPropertyMutation::ListInsert {
                path: atomic_list,
                index: 0,
                values: vec![ItemPropertyValue::Json(json!(null))],
            }]
        ),
        Err(ItemError::InvalidMutation)
    );
    assert_eq!(
        converge(&a, &b)["list"],
        json!([[u64::MAX, {"key": "value"}]])
    );
}

#[test]
fn invalid_paths_kinds_keys_and_ranges_are_rejected() {
    let (a, _) = pair(json!({"list": [1], "string": "plain", "object": {}}));
    let meta = a.get_map("meta");
    for key in ["", "nul\0key"] {
        assert_eq!(
            set(&meta, key, Some(&json!(1))),
            Err(ItemError::InvalidMutation)
        );
    }
    assert_eq!(
        set(&meta, &"k".repeat(129), None),
        Err(ItemError::InvalidMutation)
    );
    for mutation in [
        map_set(path(&["missing"]), "key", ItemPropertyValue::Json(json!(1))),
        map_set(
            vec![ItemPropertyPathSegment::Index(0)],
            "key",
            ItemPropertyValue::Json(json!(1)),
        ),
        ItemPropertyMutation::ListDelete {
            path: path(&["list"]),
            index: u32::MAX,
            len: u32::MAX,
        },
        ItemPropertyMutation::ListDelete {
            path: path(&["list"]),
            index: 2,
            len: 0,
        },
        ItemPropertyMutation::ListInsert {
            path: path(&["list"]),
            index: 2,
            values: vec![],
        },
        ItemPropertyMutation::TextInsert {
            path: path(&["string"]),
            index: 0,
            text: "x".into(),
        },
        ItemPropertyMutation::TextDelete {
            path: path(&["object"]),
            index: 0,
            len: 0,
        },
    ] {
        assert_eq!(edit(&meta, &[mutation]), Err(ItemError::InvalidMutation));
    }
    edit(
        &meta,
        &[map_set(
            vec![],
            "text",
            ItemPropertyValue::Text("🦀".into()),
        )],
    )
    .unwrap();
    for mutation in [
        ItemPropertyMutation::TextInsert {
            path: path(&["text"]),
            index: 2,
            text: "x".into(),
        },
        ItemPropertyMutation::TextDelete {
            path: path(&["text"]),
            index: 0,
            len: 2,
        },
    ] {
        assert_eq!(edit(&meta, &[mutation]), Err(ItemError::InvalidMutation));
    }
    assert_eq!(edit(&meta, &[]), Err(ItemError::InvalidMutation));
}

#[test]
fn exact_json_byte_budget_applies_to_local_writes_and_allows_concurrent_growth() {
    let a = doc(1);
    let meta = a.get_map("meta");
    let full = properties(json!({"x": "a".repeat(MAX_ITEM_PROPERTIES_BYTES - 8)}));
    assert_eq!(
        serde_json::to_vec(&full).unwrap().len(),
        MAX_ITEM_PROPERTIES_BYTES
    );
    initialize(&meta, &full).unwrap();
    assert_eq!(read(&meta).unwrap(), full);
    assert_eq!(
        set(&meta, "another", Some(&json!(null))),
        Err(ItemError::Capacity)
    );
    let (a, b) = pair(json!({}));
    let large = Value::String("a".repeat(9000));
    set(&a.get_map("meta"), "a", Some(&large)).unwrap();
    set(&b.get_map("meta"), "b", Some(&large)).unwrap();
    let merged = converge(&a, &b);
    assert_eq!(merged, properties(json!({"a": large, "b": large})));
    let smaller = Value::String("a".repeat(8999));
    set(&a.get_map("meta"), "a", Some(&smaller)).unwrap();
    edit(
        &b.get_map("meta"),
        &[ItemPropertyMutation::MapDelete {
            path: vec![],
            key: "b".into(),
        }],
    )
    .unwrap();
    assert_eq!(converge(&a, &b), properties(json!({"a": smaller})));
    let fresh = doc(3);
    let meta = fresh.get_map("meta");
    assert_eq!(
        initialize(
            &meta,
            &properties(json!({"x": "\0".repeat(MAX_ITEM_PROPERTIES_BYTES / 6)}))
        ),
        Err(ItemError::Capacity)
    );
    assert!(read(&meta).unwrap().is_empty());
    initialize(&meta, &properties(json!({}))).unwrap();
    assert_eq!(
        edit(
            &meta,
            &[map_set(
                vec![],
                "text",
                ItemPropertyValue::Text("\0".repeat(MAX_ITEM_PROPERTIES_BYTES / 6))
            )]
        ),
        Err(ItemError::Capacity)
    );
    let mut budget = Budget(8);
    assert_eq!(
        read_bounded(&a.get_map("meta"), &mut budget),
        Err(ItemError::Capacity)
    );
}

#[test]
fn depth_and_batch_bounds_are_checked_before_recursive_writes() {
    let a = doc(1);
    let meta = a.get_map("meta");
    let mut value = Value::Null;
    for _ in 1..MAX_PROPERTY_DEPTH {
        value = Value::Array(vec![value]);
    }
    initialize(&meta, &properties(json!({"nested": value.clone()}))).unwrap();
    assert_eq!(read(&meta).unwrap()["nested"], value);
    let too_deep = Value::Array(vec![value]);
    for value in [
        ItemPropertyValue::Json(too_deep.clone()),
        ItemPropertyValue::Atomic(too_deep),
    ] {
        assert_eq!(
            edit(&meta, &[map_set(vec![], "nested", value)]),
            Err(ItemError::Capacity)
        );
    }
    let too_many = vec![
        ItemPropertyMutation::MapDelete {
            path: vec![],
            key: "absent".into()
        };
        MAX_ITEM_MUTATIONS + 1
    ];
    assert_eq!(edit(&meta, &too_many), Err(ItemError::Capacity));
    let too_long = vec![ItemPropertyPathSegment::Index(0); MAX_PROPERTY_DEPTH + 1];
    assert_eq!(
        edit(
            &meta,
            &[ItemPropertyMutation::ListDelete {
                path: too_long,
                index: 0,
                len: 0
            }]
        ),
        Err(ItemError::Capacity)
    );
    let mut child = meta.ensure_mergeable_list(&prefixed("remote")).unwrap();
    for _ in 1..=MAX_PROPERTY_DEPTH {
        child = child.insert_container(0, LoroList::new()).unwrap();
    }
    assert_eq!(read(&meta), Err(ItemError::Capacity));
}

#[test]
fn projection_rejects_invalid_roots_and_malformed_number_registers() {
    let a = doc(1);
    let meta = a.get_map("meta");
    assert_eq!(read(&meta).unwrap(), ItemProperties::new());
    meta.insert(crdt::PROPERTY_PREFIX, "invalid").unwrap();
    assert_eq!(read(&meta), Err(ItemError::Schema));
    meta.delete(crdt::PROPERTY_PREFIX).unwrap();
    for bytes in [vec![], vec![b'u'; 8], vec![b'x'; 9], {
        let mut bytes = vec![b'f'];
        bytes.extend_from_slice(&f64::INFINITY.to_bits().to_be_bytes());
        bytes
    }] {
        meta.insert(&prefixed("number"), LoroValue::Binary(bytes.into()))
            .unwrap();
        assert_eq!(read(&meta), Err(ItemError::Schema));
    }
    meta.delete(&prefixed("number")).unwrap();
    meta.insert(crdt::PROPERTY_PREFIX, LoroValue::Null).unwrap();
    assert_eq!(read(&meta), Err(ItemError::Schema));
}

#[test]
fn byte_counter_matches_compact_json_for_escapes_and_nested_values() {
    let value = json!({"escaped\"\\\n": ["\0\u{1f}\t\u{8}\u{c}\r\n🦀", -0.0, u64::MAX, true, false, null, {}, []]});
    let mut budget = Budget::default();
    validate_json(&value, 0, &mut budget).unwrap();
    assert_eq!(
        MAX_ITEM_PROPERTIES_BYTES - budget.0,
        serde_json::to_vec(&value).unwrap().len()
    );
}

fn registered_meta(doc: &LoroDoc, kind: &str, value: &Value) -> LoroMap {
    let meta = doc.get_map("meta");
    let registration = graph_schema::registration(
        ItemContentKind::Metadata,
        &[kind.to_owned()],
        &[(SCHEMA_DEFINITION_PROPERTY.into(), value.clone())].into(),
    )
    .unwrap()
    .unwrap();
    meta.insert(crdt::SCHEMA_REGISTRATION, registration.as_str())
        .unwrap();
    meta
}

#[test]
fn schema_atomic_definitions_have_canonical_register_bytes() {
    for (kind, value, bytes) in [
        (
            PROPERTY_SCHEMA_TYPE,
            serde_json::to_value(ItemPropertyDefinition {
                name: "score".into(),
                value_type: ItemSchemaValueType::Unsigned,
                value_index: true,
                cardinality: ItemSchemaCardinality::One,
                ref_types: vec![],
            })
            .unwrap(),
            r#"d{"cardinality":"one","name":"score","ref_types":[],"value_index":true,"value_type":"unsigned"}"#,
        ),
        (
            RELATION_SCHEMA_TYPE,
            serde_json::to_value(ItemRelationDefinition {
                name: "authors".into(),
                source_types: vec!["person".into()],
                target_types: vec!["work".into()],
                cardinality: ItemSchemaCardinality::Many,
            })
            .unwrap(),
            r#"d{"cardinality":"many","name":"authors","source_types":["person"],"target_types":["work"]}"#,
        ),
        (
            TYPE_SCHEMA_TYPE,
            serde_json::to_value(ItemTypeDefinition {
                name: "person".into(),
            })
            .unwrap(),
            r#"d{"name":"person"}"#,
        ),
        (
            TYPE_SCHEMA_TYPE,
            json!({"name":"person","extra":[{"z":u64::MAX,"a":{"π":-0.0,"b":true}}]}),
            r#"d{"extra":[{"a":{"b":true,"π":-0.0},"z":18446744073709551615}],"name":"person"}"#,
        ),
    ] {
        let source = doc(1);
        let meta = registered_meta(&source, kind, &value);
        let expected = ItemProperties::from([(SCHEMA_DEFINITION_PROPERTY.into(), value.clone())]);
        initialize(&meta, &expected).unwrap();
        edit(
            &meta,
            &[map_set(
                vec![],
                SCHEMA_DEFINITION_PROPERTY,
                ItemPropertyValue::Atomic(value),
            )],
        )
        .unwrap();
        assert_eq!(
            meta.get(&prefixed(SCHEMA_DEFINITION_PROPERTY))
                .unwrap()
                .into_value()
                .unwrap(),
            LoroValue::Binary(bytes.as_bytes().to_vec().into())
        );
        assert_eq!(converge(&source, &doc(2)), expected);
    }
}

#[test]
fn only_registered_top_level_definition_objects_use_the_binary_register() {
    let value = json!({"name":"person"});
    let key = SCHEMA_DEFINITION_PROPERTY;
    let full = prefixed(key);
    let values = ItemProperties::from([(key.into(), value.clone())]);
    let keys = BTreeSet::from([key.to_owned()]);
    let source = doc(1);
    let meta = registered_meta(&source, TYPE_SCHEMA_TYPE, &value);
    initialize_validated(&meta, &values, Some(&keys)).unwrap();
    let register = meta.get(&full).unwrap().into_value().unwrap();
    assert!(matches!(register, LoroValue::Binary(_)));
    assert_eq!(read(&meta).unwrap(), values);

    let ordinary = source.get_map("ordinary");
    initialize_validated(&ordinary, &values, Some(&keys)).unwrap();
    assert!(matches!(
        ordinary.get(&full),
        Some(ValueOrContainer::Value(LoroValue::Map(_)))
    ));
    assert_eq!(read(&ordinary).unwrap(), values);
    ordinary.insert(&full, register.clone()).unwrap();
    assert_eq!(read(&ordinary), Err(ItemError::Schema));

    set(&meta, "other", Some(&json!({}))).unwrap();
    edit(
        &meta,
        &[map_set(
            path(&["other"]),
            key,
            ItemPropertyValue::Atomic(value.clone()),
        )],
    )
    .unwrap();
    let Container::Map(nested) = container(&meta, &path(&["other"])) else {
        unreachable!()
    };
    assert!(matches!(
        nested.get(key),
        Some(ValueOrContainer::Value(LoroValue::Map(_)))
    ));
    nested.insert(key, register).unwrap();
    assert_eq!(read(&meta), Err(ItemError::Schema));
}

#[test]
fn definition_register_rejects_malformed_noncanonical_and_oversized_payloads() {
    let source = doc(1);
    let value = json!({"name":"person"});
    let meta = registered_meta(&source, TYPE_SCHEMA_TYPE, &value);
    let full = prefixed(SCHEMA_DEFINITION_PROPERTY);
    meta.insert(&full, atomic(&value).unwrap()).unwrap();
    assert_eq!(read(&meta), Err(ItemError::Schema));
    for invalid in [
        "d",
        "d[]",
        "d{",
        "d{ }",
        r#"d{"b":1,"a":2}"#,
        r#"d{"a":1,"a":2}"#,
    ] {
        meta.insert(&full, LoroValue::Binary(invalid.as_bytes().to_vec().into()))
            .unwrap();
        assert_eq!(read(&meta), Err(ItemError::Schema));
    }
    for invalid in [
        format!("d{{\"a\":\"{}\"}}", "a".repeat(MAX_ITEM_PROPERTIES_BYTES)),
        format!(
            "d{{\"a\":{}1{}}}",
            "[".repeat(MAX_PROPERTY_DEPTH),
            "]".repeat(MAX_PROPERTY_DEPTH)
        ),
    ] {
        meta.insert(&full, LoroValue::Binary(invalid.into_bytes().into()))
            .unwrap();
        assert_eq!(read(&meta), Err(ItemError::Capacity));
    }
    meta.insert(
        &full,
        LoroValue::Binary(br#"d{"name":"person"}"#.to_vec().into()),
    )
    .unwrap();
    let exact = br#"{"definition":{"name":"person"}}"#.len();
    let mut budget = Budget(exact);
    read_bounded(&meta, &mut budget).unwrap();
    assert_eq!(budget.0, 0);
    assert_eq!(
        read_bounded(&meta, &mut Budget(exact - 1)),
        Err(ItemError::Capacity)
    );
}
