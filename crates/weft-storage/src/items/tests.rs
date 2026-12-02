use super::{
    cache::ItemCache,
    crdt::{EntityDiff, Watch},
    *,
};
use loro::{ContainerTrait, LoroDoc};
use std::collections::{BTreeMap, BTreeSet};

#[test]
fn streamed_command_hash_preserves_wire_bytes_and_admission_limit() {
    let key = ItemSpaceKey {
        app_id: "test".into(),
        workspace_id: "hash".into(),
    };
    let id = uuid::Uuid::now_v7().to_string();
    let edits = vec![
        ItemMutation::SetTitle {
            item: ItemRef::Id(id),
            title: "é\"\n".repeat(64),
        };
        64
    ];
    let context = "weft.items.command.v2";
    for commands in [&edits[..1], &edits[..]] {
        let payload = (&key, "command", None::<ItemVersion>, commands);
        let bytes = transport::bounded_json(&payload, MAX_ITEM_COMMAND_BYTES).unwrap();
        let digest = blake3::derive_key(context, &bytes);
        assert_eq!(
            transport::bounded_json_blake3(&payload, bytes.len(), context).unwrap(),
            digest
        );
        assert_eq!(
            transport::bounded_json_blake3(&payload, bytes.len() - 1, context),
            Err(ItemError::Capacity)
        );
    }
}

#[test]
fn managed_visibility_survives_a_concurrent_ordinary_restore() {
    let host = LoroDoc::new();
    let id = uuid::Uuid::now_v7();
    let tag = uuid::Uuid::now_v7().to_string();
    let item = crdt::create_entity(&host.get_map("items"), id).unwrap();
    crdt::delete(&item).unwrap();
    host.try_commit().unwrap();
    let replica = host.fork();
    let replica_item = crdt::entity(&replica.get_map("items"), id).unwrap();
    crdt::set_managed_hidden(&item, &tag, true).unwrap();
    crdt::restore(&replica_item).unwrap();
    host.try_commit().unwrap();
    replica.try_commit().unwrap();
    for (source, target) in [(&host, &replica), (&replica, &host)] {
        let delta = source
            .export(loro::ExportMode::updates(&target.oplog_vv()))
            .unwrap();
        target.import(&delta).unwrap();
    }
    for item in [&item, &replica_item] {
        crdt::restore(item).unwrap();
        assert!(!crdt::alive(item).unwrap());
    }
    crdt::delete(&item).unwrap();
    crdt::set_managed_hidden(&item, &tag, false).unwrap();
    assert!(
        !crdt::alive(&item).unwrap(),
        "the independent manual delete survives"
    );
    crdt::restore(&item).unwrap();
    assert!(crdt::alive(&item).unwrap());
}

#[test]
fn entry_watch_round_trips_uuid_bytes_and_rejects_noncanonical_keys() {
    let doc = LoroDoc::new();
    let kind = ItemShardKind::Entries;
    let root = doc.get_map(kind.name());
    let watch = Watch::new(&doc, kind);
    let id = uuid::Uuid::from_bytes([0xff; 16]);
    crdt::create_entity(&root, id).unwrap();
    doc.commit();
    assert_eq!(crdt::entity_key(id), "_____________________w");
    assert_eq!(
        watch.take().unwrap(),
        BTreeMap::from([(
            id,
            EntityDiff {
                full: true,
                types_changed: false,
                properties: BTreeSet::new(),
            },
        )])
    );
    // The last four bits in unpadded base64 must be zero for a 16-byte UUID.
    root.insert("_____________________x", true).unwrap();
    doc.commit();
    assert_eq!(watch.take(), Err(ItemError::Schema));
}

#[test]
fn nested_property_events_mark_only_the_owning_item() {
    let doc = LoroDoc::new();
    for kind in [ItemShardKind::Items, ItemShardKind::Entries] {
        let root = doc.get_map(kind.name());
        let id = uuid::Uuid::now_v7();
        let other = uuid::Uuid::now_v7();
        let entity = crdt::create_entity(&root, id).unwrap();
        let unrelated = crdt::create_entity(&root, other).unwrap();
        crdt::write_types(&unrelated, &[]).unwrap();
        crdt::initialize_properties(&unrelated, &Default::default()).unwrap();
        assert!(entity.id().is_mergeable());
        assert!(unrelated.get(crdt::DELETES).is_none());
        assert!(
            !unrelated
                .keys()
                .any(|key| key.starts_with(crdt::PROPERTY_PREFIX))
        );
        assert!(crdt::alive(&unrelated).unwrap());
        let nested = entity.ensure_mergeable_map("pnested").unwrap();
        assert!(nested.id().is_mergeable());
        doc.commit();
        let watch = Watch::new(&doc, kind);
        nested.insert("source", "text").unwrap();
        doc.commit();
        assert_eq!(
            watch.take().unwrap(),
            BTreeMap::from([(
                id,
                EntityDiff {
                    full: false,
                    types_changed: false,
                    properties: BTreeSet::from(["nested".to_owned()]),
                },
            )])
        );
        crdt::delete(&entity).unwrap();
        doc.commit();
        assert_eq!(
            watch.take().unwrap(),
            BTreeMap::from([(id, EntityDiff::default())])
        );
        assert!(!crdt::alive(&entity).unwrap());
        crdt::restore(&entity).unwrap();
        doc.commit();
        assert_eq!(
            watch.take().unwrap(),
            BTreeMap::from([(id, EntityDiff::default())])
        );
        assert!(crdt::alive(&entity).unwrap());
    }
}

#[test]
fn cache_eviction_obeys_document_and_encoded_byte_budgets() {
    let mut cache = ItemCache::default();
    let key = ItemSpaceKey {
        app_id: "cache".into(),
        workspace_id: "bounded".into(),
    };
    for n in 0..(MAX_ITEM_CACHE_DOCS + 8) {
        let doc = LoroDoc::new();
        doc.get_map("shard").insert("n", n as i64).unwrap();
        let bytes = doc.export(loro::ExportMode::Snapshot).unwrap();
        cache.insert(super::cache::Resident {
            key: key.clone(),
            id: uuid::Uuid::now_v7().to_string(),
            revision: 1,
            checkpoint_sequence: 1,
            tail_batches: 0,
            tail_bytes: 0,
            snapshot_hash: blake3::hash(&bytes).as_bytes().to_vec(),
            bytes: bytes.len(),
            doc,
        });
    }
    assert_eq!(cache.stats.resident_docs, MAX_ITEM_CACHE_DOCS);
    assert!(cache.stats.resident_encoded_bytes <= MAX_ITEM_CACHE_BYTES);
    assert!(cache.stats.peak_docs <= MAX_ITEM_CACHE_DOCS);
    // SQL revision/hash validation and rollback are exercised by Store contract tests.
}

#[test]
fn owner_and_field_identity_checks_keep_compact_births_and_delete_history() {
    let doc = LoroDoc::new();
    let owner = doc.peer_id();
    let root = doc.get_map("items");
    let uuid = uuid::Uuid::now_v7();
    let meta = crdt::create_entity(&root, uuid).unwrap();
    assert!(meta.id().is_mergeable());
    assert_eq!(
        meta.id(),
        loro::ContainerID::new_mergeable(
            &root.id(),
            &crdt::entity_key(uuid),
            loro::ContainerType::Map,
        )
    );
    crdt::set_item_header(&meta, ItemContentKind::Metadata, uuid).unwrap();
    doc.try_commit().unwrap();
    assert!(crdt::delete_tags(&meta, false).unwrap().is_none());
    assert!(matches!(
        crdt::delete_tags(&meta, true),
        Err(ItemError::Schema)
    ));
    assert!(meta.get(crdt::DELETES).is_none());
    crdt::verify_entity_owner(&root, uuid, &meta, owner).unwrap();
    assert_eq!(
        crdt::verify_entity_owner(&root, uuid, &meta, owner ^ 1),
        Err(ItemError::InvalidBatch)
    );
    let snapshot = doc.export(loro::ExportMode::Snapshot).unwrap();
    let reopened = LoroDoc::from_snapshot_bytes(snapshot.into()).unwrap();
    let root = reopened.get_map("items");
    let loaded = crdt::entity(&root, uuid).unwrap();
    crdt::verify_entity_owner(&root, uuid, &loaded, owner).unwrap();
    // Deleting and re-ensuring a mergeable entity reattaches the same container,
    // so delete tags survive and the entity cannot resurrect.
    crdt::delete(&loaded).unwrap();
    assert!(!crdt::alive(&loaded).unwrap());
    let key = crdt::entity_key(uuid);
    root.delete(&key).unwrap();
    assert_eq!(crdt::entity(&root, uuid).unwrap_err(), ItemError::Schema);
    let reattached = root.ensure_mergeable_map(&key).unwrap();
    assert_eq!(reattached.id(), loaded.id());
    assert!(!crdt::alive(&reattached).unwrap());
    // Replacing an entity slot or delete set with a regular container is rejected.
    let regular_root = doc.get_map("regular_items");
    let regular_meta = regular_root
        .insert_container(&key, loro::LoroMap::new())
        .unwrap();
    assert_eq!(
        crdt::entity(&regular_root, uuid).unwrap_err(),
        ItemError::Schema
    );
    assert_eq!(
        crdt::verify_entity_owner(&regular_root, uuid, &regular_meta, owner),
        Err(ItemError::Schema)
    );
    let regular = doc.get_map("scratch");
    regular
        .insert_container(crdt::DELETES, loro::LoroMap::new())
        .unwrap();
    assert!(matches!(
        crdt::mergeable_map(&regular, crdt::DELETES),
        Err(ItemError::Schema)
    ));
    // A removed mergeable reference keeps its editor, even when its map was
    // already empty and the state is reopened from a snapshot.
    for (name, cleared) in [("tagged", false), ("cleared", true)] {
        let scratch = doc.get_map(name);
        let tags = scratch.ensure_mergeable_map(crdt::DELETES).unwrap();
        tags.insert("observed", true).unwrap();
        if cleared {
            tags.clear().unwrap();
        }
        scratch.delete(crdt::DELETES).unwrap();
    }
    doc.try_commit().unwrap();
    let snapshot = doc.export(loro::ExportMode::Snapshot).unwrap();
    let reopened = LoroDoc::from_snapshot_bytes(snapshot.into()).unwrap();
    for name in ["tagged", "cleared"] {
        let scratch = reopened.get_map(name);
        assert!(scratch.get(crdt::DELETES).is_none());
        assert_eq!(scratch.get_last_editor(crdt::DELETES), Some(owner));
        assert!(matches!(
            crdt::delete_tags(&scratch, false),
            Err(ItemError::Schema)
        ));
    }
}

#[test]
fn compact_edge_birth_keeps_name_and_placement_edits_independent() {
    let a = LoroDoc::new();
    let id = uuid::Uuid::now_v7();
    let parent = uuid::Uuid::now_v7().to_string();
    let original = crdt::Placement {
        parent_id: parent.clone(),
        position: vec![0x80],
    };
    let root = a.get_map("entries");
    let meta = crdt::create_entity(&root, id).unwrap();
    crdt::set_edge_header(&meta, id, id, "related", &original, "initial").unwrap();
    a.try_commit().unwrap();
    let b = a.fork();
    let other = crdt::entity(&b.get_map("entries"), id).unwrap();
    assert!(meta.get(crdt::NAME).is_none() && meta.get(crdt::PLACEMENT).is_none());
    let moved = crdt::Placement {
        parent_id: uuid::Uuid::now_v7().to_string(),
        position: [&[7_u8; MAX_ITEM_POSITION_BYTES - 1][..], &[0x80]].concat(),
    };
    crdt::rename(&meta, "").unwrap();
    crdt::set_placement(&other, &moved).unwrap();
    a.try_commit().unwrap();
    b.try_commit().unwrap();
    for (source, target) in [(&a, &b), (&b, &a)] {
        let bytes = source
            .export(loro::ExportMode::updates(&target.oplog_vv()))
            .unwrap();
        target.import(&bytes).unwrap();
    }
    for entity in [meta, other] {
        let header = crdt::edge_header(&entity).unwrap();
        assert_eq!(
            crdt::current_name(&entity, header.initial_name).unwrap(),
            ""
        );
        let placement = crdt::placement(&entity, header.initial_placement).unwrap();
        assert_eq!(placement.parent_id, moved.parent_id);
        assert_eq!(placement.position, moved.position);
        crdt::rename(&entity, "initial").unwrap();
        crdt::set_placement(&entity, &original).unwrap();
        let header = crdt::edge_header(&entity).unwrap();
        assert_eq!(
            crdt::current_name(&entity, header.initial_name).unwrap(),
            "initial"
        );
        assert_eq!(
            crdt::placement(&entity, header.initial_placement)
                .unwrap()
                .parent_id,
            parent
        );
    }
}
