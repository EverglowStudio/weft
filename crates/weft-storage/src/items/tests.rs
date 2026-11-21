use super::{cache::ItemCache, crdt::Watch, *};
use loro::LoroDoc;

#[test]
fn nested_property_events_mark_only_the_owning_item() {
    let doc = LoroDoc::new();
    for kind in [ItemShardKind::Items, ItemShardKind::Entries] {
        let root = doc.get_map(kind.name());
        let id = uuid::Uuid::new_v4();
        let other = uuid::Uuid::new_v4();
        let entity = root.ensure_mergeable_map(&id.to_string()).unwrap();
        let unrelated = root.ensure_mergeable_map(&other.to_string()).unwrap();
        crdt::write_types(&unrelated, &[]).unwrap();
        crdt::write_properties(&unrelated, &Default::default()).unwrap();
        for key in ["types", "properties", "deletes"] {
            assert!(unrelated.get(key).is_none());
        }
        assert!(crdt::alive(&unrelated).unwrap());
        let properties = entity.ensure_mergeable_map("properties").unwrap();
        let nested = properties.ensure_mergeable_map("nested").unwrap();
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
