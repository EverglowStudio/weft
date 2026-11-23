use super::*;

#[tokio::test]
async fn sequential_edge_batches_keep_all_allocation_buckets_warm() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = ItemSpaceKey {
        app_id: "cache".into(),
        workspace_id: "entries".into(),
    };
    let mut parents = BTreeMap::new();
    for page in 0..16 {
        let items = (0..128)
            .map(|i| ItemMutation::Create {
                temp_id: i.to_string(),
                kind: ItemContentKind::Metadata,
                types: vec![],
                title: format!("parent-{page}-{i}"),
                properties: ItemProperties::new(),
                file: None,
            })
            .collect::<Vec<_>>();
        let result = store
            .item_mutate(&key, &format!("parents-{page}"), None, &items)
            .await
            .unwrap();
        for id in result.created_items.into_values() {
            parents.entry(entry_bucket(&key, &id)).or_insert(id);
        }
        if parents.len() == 32 {
            break;
        }
    }
    assert_eq!(
        parents.len(),
        32,
        "fixture must cover every allocation bucket"
    );
    let parents = parents.into_values().collect::<Vec<_>>();
    for batch in 0..4 {
        let edges = (0..512)
            .map(|i| ItemMutation::Link {
                temp_id: i.to_string(),
                parent: ItemRef::Id(parents[i % 32].clone()),
                child: ItemRef::Id(parents[(i + 1 + i / 32) % 32].clone()),
                name: format!("edge-{batch}-{i}"),
                relation: "member".into(),
                types: vec![],
                properties: ItemProperties::new(),
                order: ItemOrderTarget::End,
            })
            .collect::<Vec<_>>();
        let result = store
            .item_mutate(&key, &format!("edges-{batch}"), None, &edges)
            .await
            .unwrap();
        assert_eq!(result.created_edges.len(), 512);
        let manifest = store
            .item_manifest(&key, &result.receipt.batch_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(manifest.parts.len(), 32);
        let stats = store.item_cache_stats();
        assert_eq!(stats.imports, 0);
        assert!(stats.resident_docs <= MAX_ITEM_CACHE_DOCS);
        assert!(stats.peak_encoded_bytes <= MAX_ITEM_CACHE_BYTES);
    }
    store.close().await.unwrap();
}

#[tokio::test]
async fn mixed_bulk_creates_reuse_one_shard_after_reaching_file_record_limits() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = ItemSpaceKey {
        app_id: "cache".into(),
        workspace_id: "files".into(),
    };
    let file = ItemFile {
        hash: blake3::hash(b"file").to_hex().to_string(),
        size: 4,
        media_type: "text/plain".into(),
    };
    let files = (0..1024)
        .map(|n| ItemMutation::Create {
            temp_id: n.to_string(),
            kind: ItemContentKind::File,
            types: vec![],
            title: n.to_string(),
            properties: ItemProperties::new(),
            file: Some(file.clone()),
        })
        .collect::<Vec<_>>();
    for batch in 0..3 {
        let made = store
            .item_mutate(&key, &format!("fill-files-{batch}"), None, &files)
            .await
            .unwrap();
        assert_eq!(made.created_items.len(), 1024);
        assert_eq!(store.item_cache_stats().resident_docs, 0);
    }
    assert_eq!(store.item_cache_stats().imports, 0);

    let metadata = (0..128)
        .map(|n| ItemMutation::Create {
            temp_id: n.to_string(),
            kind: ItemContentKind::Metadata,
            types: vec![],
            title: n.to_string(),
            properties: ItemProperties::new(),
            file: None,
        })
        .collect::<Vec<_>>();
    for batch in 0..3 {
        store
            .item_mutate(&key, &format!("metadata-{batch}"), None, &metadata)
            .await
            .unwrap();
        assert_eq!(store.item_cache_stats().resident_docs, 1);
        assert_eq!(store.item_cache_stats().imports, 1);
    }
    store.close().await.unwrap();
}
