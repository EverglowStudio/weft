use super::{cache::ItemCache, crdt::Watch, *};
use loro::LoroDoc;

#[test]
fn nested_property_events_mark_only_the_owning_item() {
    let doc = LoroDoc::new();
    let graph = doc.get_graph("items");
    let parent = graph.create_node().unwrap();
    let child = graph.create_node().unwrap();
    let unrelated = graph.create_node().unwrap();
    let edge = graph.create_edge(parent, child).unwrap();
    let other_edge = graph.create_edge(parent, unrelated).unwrap();
    let metadata = graph.node_meta(child).unwrap();
    let properties = metadata.ensure_mergeable_map("properties").unwrap();
    doc.commit();

    let watch = Watch::new(&doc, ItemShardKind::Items);
    properties.insert("source", "\"JSON string\"").unwrap();
    doc.commit();
    let dirty = watch.take(&graph).unwrap();
    assert_eq!(dirty.nodes, [child].into_iter().collect());
    assert!(dirty.edges.is_empty());

    graph.delete_node(child).unwrap();
    doc.commit();
    let dirty = watch.take(&graph).unwrap();
    assert_eq!(dirty.nodes, [child].into_iter().collect());
    assert_eq!(dirty.edges, [edge].into_iter().collect());
    assert!(!dirty.edges.contains(&other_edge));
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
