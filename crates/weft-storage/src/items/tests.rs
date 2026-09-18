use super::{cache::ItemCache, crdt::Watch, *};
use loro::{LoroDoc, LoroText};

#[test]
fn nested_body_and_property_events_mark_only_the_owning_item() {
    let doc = LoroDoc::new();
    let graph = doc.get_graph("items");
    let parent = graph.create_node().unwrap();
    let child = graph.create_node().unwrap();
    let unrelated = graph.create_node().unwrap();
    let edge = graph.create_edge(parent, child).unwrap();
    let other_edge = graph.create_edge(parent, unrelated).unwrap();
    let metadata = graph.node_meta(child).unwrap();
    let body = metadata.insert_container("body", LoroText::new()).unwrap();
    let properties = metadata.ensure_mergeable_map("properties").unwrap();
    doc.commit();

    let watch = Watch::new(&doc);
    body.insert(0, "incremental 🦀").unwrap();
    doc.commit();
    let dirty = watch.take(&graph).unwrap();
    assert_eq!(dirty.nodes, [child].into_iter().collect());
    assert!(dirty.edges.is_empty());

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
fn cache_eviction_obeys_count_charge_and_head() {
    let key = |n: usize| ItemSpaceKey {
        app_id: "cache".into(),
        workspace_id: n.to_string(),
    };
    let mut cache = ItemCache::default();
    for n in 0..=MAX_ITEM_CACHE_SPACES {
        cache.insert(key(n), 1, 1, LoroDoc::new());
    }
    assert!(cache.take(&key(0), 1).is_none());
    assert!(cache.take(&key(MAX_ITEM_CACHE_SPACES), 1).is_some());
    cache.insert(key(0), 2, MAX_ITEM_CACHE_BYTES, LoroDoc::new());
    assert!(cache.take(&key(1), 1).is_none());
    assert!(cache.take(&key(0), 1).is_none());
    assert!(cache.take(&key(0), 2).is_none());
    cache.insert(key(0), 3, MAX_ITEM_CACHE_BYTES + 1, LoroDoc::new());
    assert!(cache.take(&key(0), 3).is_none());
}
