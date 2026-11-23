use super::*;

fn key() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "budget".into(),
        workspace_id: "append".into(),
    }
}

#[test]
fn document_budget_admits_a_smaller_prefix() {
    let mut candidate = fresh(
        &key(),
        uuid::Uuid::now_v7().to_string(),
        ItemShardKind::Items,
        1,
        1,
        true,
    )
    .unwrap();
    candidate.doc.try_commit().unwrap();
    let first = uuid::Uuid::now_v7();
    let second = uuid::Uuid::now_v7();
    let limit = candidate.doc.memory_stats().total_bytes + 8192;
    candidate
        .doc
        .set_memory_budget(MemoryBudget::new().with_max_doc_bytes(limit));
    let accepted = candidate
        .append(2, &|root, count| {
            for (id, bytes) in [(first, 1), (second, 14000)].into_iter().take(count) {
                let meta = crdt::create_entity(root, id)?;
                crdt::set_item_header(&meta, ItemContentKind::Metadata, id)?;
                crdt::initialize_properties(
                    &meta,
                    &ItemProperties::from([("text".into(), "x".repeat(bytes).into())]),
                )?;
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(accepted, 1);
    assert!(crdt::entity(&candidate.root(), first).is_ok());
    assert!(candidate.root().get(&crdt::entity_key(second)).is_none());
    assert!(!candidate.allocation_full);
}

#[tokio::test]
async fn document_budget_spills_a_public_mutation_to_a_fresh_shard() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let create = |name: &str| ItemMutation::Create {
        temp_id: name.into(),
        kind: ItemContentKind::Metadata,
        title: name.into(),
        types: vec![],
        properties: ItemProperties::new(),
        file: None,
    };
    let key = key();
    let first = store
        .item_mutate(&key, "first", None, &[create("one")])
        .await
        .unwrap();
    let id = {
        let cache = store.item_cache.lock().unwrap();
        let entry = cache.entries.front().unwrap();
        entry
            .doc
            .set_memory_budget(MemoryBudget::new().with_max_doc_bytes(1));
        entry.id.clone()
    };
    let second = store
        .item_mutate(&key, "second", None, &[create("two")])
        .await
        .unwrap();
    let manifest = store
        .item_manifest(&key, &second.receipt.batch_id)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(manifest.parts[0].doc_id, id);
    assert_eq!(store.item_rebuild(&key).await.unwrap().item_count, 2);
    for made in [first, second] {
        let (name, id) = made.created_items.first_key_value().unwrap();
        assert_eq!(
            &store
                .item_get(&key, id)
                .await
                .unwrap()
                .unwrap()
                .summary
                .title,
            name
        );
    }
    store.close().await.unwrap();
}

#[test]
fn global_budget_aborts_append() {
    // The Loro global budget is process-wide; keep concurrent tests isolated.
    const CHILD: &str = "WEFT_TEST_APPEND_GLOBAL_BUDGET";
    if std::env::var_os(CHILD).is_none() {
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "items::cache::budget_tests::global_budget_aborts_append",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert!(
            child.status.success(),
            "{}",
            String::from_utf8_lossy(&child.stdout)
        );
        return;
    }
    let mut candidate = fresh(
        &key(),
        uuid::Uuid::now_v7().to_string(),
        ItemShardKind::Items,
        1,
        1,
        true,
    )
    .unwrap();
    candidate.doc.try_commit().unwrap();
    let result = candidate.append(1, &|root, _| {
        loro::set_global_memory_budget(GlobalMemoryBudget::new().with_max_heap_bytes(1));
        crdt::create_entity(root, uuid::Uuid::now_v7())?;
        Ok(())
    });
    assert_eq!(result, Err(ItemError::Capacity));
    assert!(!candidate.allocation_full);
}
