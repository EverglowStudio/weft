use super::{cache::ItemCache, crdt::Watch, *};
use loro::{ContainerTrait, LoroDoc};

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
    assert_eq!(watch.take().unwrap(), [id].into_iter().collect());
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
        let id = uuid::Uuid::new_v4();
        let other = uuid::Uuid::new_v4();
        let entity = crdt::create_entity(&root, id).unwrap();
        let unrelated = crdt::create_entity(&root, other).unwrap();
        crdt::write_types(&unrelated, &[]).unwrap();
        crdt::write_properties(&unrelated, &Default::default()).unwrap();
        for key in [crdt::PROPERTIES, crdt::DELETES] {
            assert!(unrelated.get(key).is_none());
        }
        assert!(crdt::alive(&unrelated).unwrap());
        let properties = entity.ensure_mergeable_map(crdt::PROPERTIES).unwrap();
        assert!(properties.id().is_mergeable());
        let nested = properties.ensure_mergeable_map("nested").unwrap();
        assert!(nested.id().is_mergeable());
        doc.commit();
        let watch = Watch::new(&doc, kind);
        nested.insert("source", "text").unwrap();
        doc.commit();
        assert_eq!(watch.take().unwrap(), [id].into_iter().collect());
        crdt::delete(&entity).unwrap();
        doc.commit();
        assert_eq!(watch.take().unwrap(), [id].into_iter().collect());
        assert!(!crdt::alive(&entity).unwrap());
        crdt::restore(&entity).unwrap();
        doc.commit();
        assert_eq!(watch.take().unwrap(), [id].into_iter().collect());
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
    for n in 0..16 {
        let doc = LoroDoc::new();
        doc.get_map("shard").insert("n", n).unwrap();
        let bytes = doc.export(loro::ExportMode::Snapshot).unwrap();
        cache.insert(
            key.clone(),
            uuid::Uuid::new_v4().to_string(),
            1,
            &bytes,
            doc,
        );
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
    let uuid = uuid::Uuid::new_v4();
    let meta = crdt::create_entity(&root, uuid).unwrap();
    crdt::set_item_header(&meta, ItemContentKind::Metadata, uuid).unwrap();
    doc.try_commit().unwrap();
    assert!(crdt::delete_tags(&meta, false).unwrap().is_none());
    assert!(matches!(
        crdt::delete_tags(&meta, true),
        Err(ItemError::Schema)
    ));
    assert!(meta.get(crdt::DELETES).is_none());
    let initial = crdt::birth_counter(&root, uuid, &meta, owner, None).unwrap();
    assert_eq!(
        crdt::birth_counter(&root, uuid, &meta, owner ^ 1, None),
        Err(ItemError::InvalidBatch)
    );
    assert_eq!(
        crdt::birth_counter(&root, uuid, &meta, owner, Some(initial + 1)),
        Err(ItemError::Conflict)
    );
    let snapshot = doc.export(loro::ExportMode::Snapshot).unwrap();
    let reopened = LoroDoc::from_snapshot_bytes(snapshot.into()).unwrap();
    let root = reopened.get_map("items");
    let loaded = crdt::entity(&root, uuid).unwrap();
    assert_eq!(
        crdt::birth_counter(&root, uuid, &loaded, owner, Some(initial)),
        Ok(initial)
    );
    for field in [crdt::DELETES, crdt::PROPERTIES] {
        let regular = doc.get_map("scratch");
        regular
            .insert_container(field, loro::LoroMap::new())
            .unwrap();
        assert!(matches!(
            crdt::mergeable_map(&regular, field),
            Err(ItemError::Schema)
        ));
    }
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
    let id = uuid::Uuid::new_v4();
    let parent = uuid::Uuid::new_v4().to_string();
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
        parent_id: uuid::Uuid::new_v4().to_string(),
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
