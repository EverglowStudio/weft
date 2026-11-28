use super::*;

fn key() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "offsets-contract".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    }
}

fn manifest(key: &ItemSpaceKey, index: usize, count: usize) -> ItemManifest {
    ItemManifest {
        schema_version: ITEM_ORGANIZATION_SCHEMA_VERSION,
        space: key.clone(),
        batch_id: format!("00000000-0000-0000-0000-{index:012x}"),
        writer: ItemPeerVersion {
            peer_id: 100 + index as u64,
            counter: 1,
        },
        base_version: vec![],
        dependencies: vec![],
        parts: (0..count)
            .map(|_| ItemFragmentMeta {
                doc_id: uuid::Uuid::now_v7().to_string(),
                kind: ItemShardKind::Items,
                allocation_owner: 99,
                bytes: MAX_ITEM_SHARD_BYTES as u32,
                hash: "a".repeat(64),
            })
            .collect(),
        command_id: format!("pending-{index}"),
        command_digest: vec![1; 32],
        command_outcome: vec![],
        created_items: Default::default(),
        created_edges: Default::default(),
    }
}

fn operation(m: &ItemManifest) -> operation::Model {
    let payload = serde_json::to_vec(m).unwrap();
    operation::Model {
        app_id: m.space.app_id.clone(),
        workspace_id: m.space.workspace_id.clone(),
        batch_id: m.batch_id.clone(),
        sequence: None,
        change_sequence: None,
        change_summary: None,
        writer: Some(m.writer.peer_id.to_string()),
        counter: Some(m.writer.counter as i32),
        command_id: Some(m.command_id.clone()),
        command_digest: Some(m.command_digest.clone()),
        noop_outcome: None,
        manifest_bytes: payload.len() as i32,
        doc_ids: vec![],
        durable: false,
        applied: false,
        manifest: Some(payload),
    }
}

#[tokio::test]
async fn selected_rows_keep_missing_duplicate_extra_and_wrap_order() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = key();
    let manifests: Vec<_> = (1..=5).map(|i| manifest(&key, i, 1)).collect();
    let ids: Vec<_> = [2, 0, 1, 3].map(|i| manifests[i].batch_id.clone()).into();
    let mut duplicate = operation(&manifests[0]);
    duplicate.manifest = Some(b"{".to_vec());
    duplicate.manifest_bytes = 1;
    // The unrelated row precedes the selected rows; the later duplicate is bad.
    let rows = vec![
        operation(&manifests[4]),
        operation(&manifests[0]),
        duplicate,
        operation(&manifests[3]),
        operation(&manifests[2]),
    ];
    let plan = RecoveryOffsets::new(&ids, &rows);
    assert_eq!(
        plan.parts.iter().map(|p| &p.batch).collect::<Vec<_>>(),
        [&ids[0], &ids[1], &ids[3]]
    );
    let tx = persistence::begin(&store).await.unwrap();
    let mut row = persistence::lock_space(&tx, &key).await.unwrap();
    let mut applied = AppliedShards::default();
    assert_eq!(
        store
            .recovery_batch(&tx, &key, &mut row, &ids, rows.clone(), &mut applied)
            .await,
        Err(ItemError::Schema)
    );
    // Missing selected row 2 is reported only after [3, 1] have been attempted.
    assert_eq!(row.recover_after, ids[1]);
    db!(tx.rollback()).unwrap();
    let tx = persistence::begin(&store).await.unwrap();
    let mut row = persistence::lock_space(&tx, &key).await.unwrap();
    let mut complete = rows;
    complete.push(operation(&manifests[1]));
    store
        .recovery_batch(&tx, &key, &mut row, &ids, complete, &mut applied)
        .await
        .unwrap();
    assert_eq!(row.recover_after, ids[3]);
    db!(tx.rollback()).unwrap();
    // swap_remove can move a duplicate ahead of its earlier occurrence. The
    // planner must not replace the actual row chosen by that existing rule.
    let mut moved_duplicate = operation(&manifests[0]);
    moved_duplicate.manifest = Some(b"{".to_vec());
    moved_duplicate.manifest_bytes = 1;
    let tx = persistence::begin(&store).await.unwrap();
    let mut row = persistence::lock_space(&tx, &key).await.unwrap();
    assert_eq!(
        store
            .recovery_batch(
                &tx,
                &key,
                &mut row,
                &ids[..2],
                vec![
                    operation(&manifests[2]),
                    operation(&manifests[0]),
                    moved_duplicate,
                ],
                &mut applied,
            )
            .await,
        Err(ItemError::Schema)
    );
    assert_eq!(row.recover_after, ids[0]);
    db!(tx.rollback()).unwrap();
    store.close().await.unwrap();
}

#[test]
fn planning_bounds_operations_and_manifest_parts_without_early_validation() {
    let key = key();
    let manifests: Vec<_> = (1..=5)
        .map(|i| manifest(&key, i, MAX_ITEM_MANIFEST_PARTS))
        .collect();
    let ids: Vec<_> = manifests.iter().map(|m| m.batch_id.clone()).collect();
    let mut rows: Vec<_> = manifests.iter().map(operation).collect();
    assert_eq!(
        RecoveryOffsets::new(&ids, &rows).parts.len(),
        4 * MAX_ITEM_MANIFEST_PARTS
    );
    rows[0].manifest = None;
    rows[1].manifest = Some(b"{".to_vec());
    rows[1].manifest_bytes = 1;
    let mut excessive = manifests[2].clone();
    excessive.parts.push(excessive.parts[0].clone());
    rows[2] = operation(&excessive);
    rows[3].applied = true;
    assert!(RecoveryOffsets::new(&ids, &rows).parts.is_empty());
    rows[3].applied = false;
    rows[3].durable = true;
    assert!(RecoveryOffsets::new(&ids, &rows).parts.is_empty());
}

async fn query_contract(store: &Store) {
    let key = key();
    const PARTS: usize = 9;
    let manifests: Vec<_> = (1..=4).map(|i| manifest(&key, i, PARTS)).collect();
    let ids: Vec<_> = manifests.iter().map(|m| m.batch_id.clone()).collect();
    let operations: Vec<_> = manifests.iter().map(operation).collect();
    let tx = persistence::begin(store).await.unwrap();
    let _space = persistence::lock_space(&tx, &key).await.unwrap();
    for (batch_index, m) in manifests.iter().enumerate() {
        for (part_index, part) in m.parts.iter().enumerate() {
            // One empty part, one overloaded part, otherwise 32 legal offsets.
            if batch_index == 0 && part_index == 1 {
                continue;
            }
            let mut offsets: Vec<i32> = (0..part.bytes)
                .step_by(MAX_ITEM_FRAGMENT_CHUNK_BYTES)
                .map(|v| v as i32)
                .rev()
                .collect();
            if batch_index == 0 && part_index == 0 {
                offsets.extend([-2, -1, MAX_ITEM_SHARD_BYTES as i32]);
            }
            let rows = offsets.into_iter().map(|offset| chunk::ActiveModel {
                app_id: Set(key.app_id.clone()),
                workspace_id: Set(key.workspace_id.clone()),
                batch_id: Set(m.batch_id.clone()),
                doc_id: Set(part.doc_id.clone()),
                offset: Set(offset),
                total_bytes: Set(part.bytes as i32),
                hash: Set(part.hash.clone()),
                raw: Set(vec![0]),
            });
            db!(chunk::Entity::insert_many(rows).exec_without_returning(&tx)).unwrap();
        }
    }
    let mut facts = RecoveryOffsets::new(&ids, &operations);
    assert!(!facts.loaded);
    for m in &manifests {
        for part in &m.parts {
            let original = offsets(&tx, &key, &m.batch_id, part).await.unwrap();
            assert_eq!(
                facts.missing(&tx, &key, &m.batch_id, part).await.unwrap(),
                original
            );
        }
    }
    assert!(facts.loaded);
    assert_eq!(facts.parts.len(), 4 * PARTS);
    assert!(facts.parts.iter().all(|p| p.rows.len() <= 33));
    assert!(facts.parts.iter().map(|p| p.rows.len()).sum::<usize>() <= 4 * PARTS * 33);
    assert_eq!(
        facts
            .missing(&tx, &key, &manifests[0].batch_id, &manifests[0].parts[0])
            .await
            .unwrap(),
        [31 * MAX_ITEM_FRAGMENT_CHUNK_BYTES as u32]
    );
    assert_eq!(facts.parts[0].rows.len(), 33);
    assert!(facts.parts[1].rows.is_empty());
    // Repeated offset facts have the original BTreeSet semantics, not a count heuristic.
    let complete = &manifests[1];
    facts.parts[PARTS].rows = vec![Ok(0), Ok(0)];
    assert_eq!(
        facts
            .missing(&tx, &key, &complete.batch_id, &complete.parts[0])
            .await
            .unwrap()
            .len(),
        31
    );
    db!(tx.rollback()).unwrap();
}

#[tokio::test]
async fn sqlite_bounded_rows_match_each_original_part_query() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    query_contract(&store).await;
    store.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an explicitly provisioned isolated PostgreSQL database"]
async fn postgres_bounded_rows_match_each_original_part_query() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL URL required");
    assert!(url.starts_with("postgres"));
    Store::migrate(&url).await.unwrap();
    let store = Store::open(&url).await.unwrap();
    query_contract(&store).await;
    store.close().await.unwrap();
}

#[tokio::test]
async fn missing_part_short_circuits_a_later_offset_decode_error() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = key();
    let m = manifest(&key, 1, 2);
    let tx = persistence::begin(&store).await.unwrap();
    db!(chunk::Entity::insert(chunk::ActiveModel {
        app_id: Set(key.app_id.clone()),
        workspace_id: Set(key.workspace_id.clone()),
        batch_id: Set(m.batch_id.clone()),
        doc_id: Set(m.parts[1].doc_id.clone()),
        offset: Set(0),
        total_bytes: Set(m.parts[1].bytes as i32),
        hash: Set(m.parts[1].hash.clone()),
        raw: Set(vec![0]),
    })
    .exec_without_returning(&tx))
    .unwrap();
    // SQLite permits a wrong storage class in an INTEGER column. Keep that
    // later row's actual driver decode error at the original part boundary.
    let corrupt = Query::update()
        .table(chunk::Entity)
        .value(chunk::Column::Offset, Expr::value("not-an-integer"))
        .and_where(chunk::Column::AppId.eq(&key.app_id))
        .and_where(chunk::Column::WorkspaceId.eq(&key.workspace_id))
        .to_owned();
    db!(tx.execute(&corrupt)).unwrap();
    let mut facts = RecoveryOffsets::new(std::slice::from_ref(&m.batch_id), &[operation(&m)]);
    assert!(assemble(&tx, &key, &m).await.unwrap().is_none());
    assert!(
        assemble_with_offsets(&tx, &key, &m, Some(&mut facts))
            .await
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        offsets(&tx, &key, &m.batch_id, &m.parts[1]).await,
        Err(ItemError::Database(_))
    ));
    assert!(matches!(
        facts.missing(&tx, &key, &m.batch_id, &m.parts[1]).await,
        Err(ItemError::Database(_))
    ));
    db!(tx.rollback()).unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn no_offsets_sql_before_manifest_error_or_durable_prefix_short_circuit() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = key();
    let first = manifest(&key, 1, 1);
    let second = manifest(&key, 2, 1);
    let ids = vec![first.batch_id.clone(), second.batch_id.clone()];
    let mut bad = operation(&first);
    bad.manifest = Some(b"{".to_vec());
    bad.manifest_bytes = 1;
    let tx = persistence::begin(&store).await.unwrap();
    let mut row = persistence::lock_space(&tx, &key).await.unwrap();
    db!(tx.execute(
        &sea_orm::sea_query::Table::drop()
            .table(chunk::Entity)
            .to_owned()
    ))
    .unwrap();
    let mut applied = AppliedShards::default();
    assert_eq!(
        store
            .recovery_batch(
                &tx,
                &key,
                &mut row,
                &ids,
                vec![bad, operation(&second)],
                &mut applied,
            )
            .await,
        Err(ItemError::Schema)
    );
    let mut blocked = first;
    blocked.writer.counter = 2;
    let mut durable = operation(&blocked);
    durable.durable = true;
    let mut absent = operation(&second);
    absent.manifest = None;
    store
        .recovery_batch(
            &tx,
            &key,
            &mut row,
            &ids,
            vec![durable, absent],
            &mut applied,
        )
        .await
        .unwrap();
    assert_eq!(row.recover_after, second.batch_id);
    db!(tx.rollback()).unwrap();
    store.close().await.unwrap();
}
