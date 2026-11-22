use super::{cache::ItemCache, crdt::Watch, *};
use loro::{ContainerTrait, LoroDoc, LoroMap};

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
        let properties = entity
            .insert_container(crdt::PROPERTIES, LoroMap::new())
            .unwrap();
        assert!(!properties.id().is_mergeable());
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
