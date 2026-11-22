//! Real storage contracts for idle recovery and the next committed inbox.
use super::{entities::space, persistence, transport, *};
use crate::{Store, repository::db};
use sea_orm::{ActiveModelTrait, ConnectionTrait, EntityTrait, IntoActiveModel, sea_query::Table};

fn key() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "idle-state-contract".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    }
}

async fn stored(store: &Store, key: &ItemSpaceKey) -> Option<space::Model> {
    db!(
        space::Entity::find_by_id((key.app_id.clone(), key.workspace_id.clone()))
            .one(store.connection())
    )
    .unwrap()
}

async fn fresh_work_contract(reader: &Store, writer: &Store) -> (ItemSpaceKey, ItemSpaceState) {
    let key = key();
    assert!(stored(writer, &key).await.is_none());
    let empty = reader.item_recover(&key, 1).await.unwrap();
    assert_eq!((empty.head, empty.change_head, empty.pending), (0, 0, 0));
    assert_eq!((empty.item_count, empty.edge_count), (0, 0));
    assert!(empty.applied_version.is_empty());
    // A different connection sees the new identity only after the real commit.
    let initial = stored(writer, &key).await.unwrap();
    assert_eq!(persistence::state(&initial).unwrap(), empty);
    assert_eq!(reader.item_state(&key).await.unwrap(), empty);
    assert_eq!(stored(writer, &key).await.unwrap(), initial);

    let source = Store::open("sqlite::memory:").await.unwrap();
    let made = source
        .item_mutate(
            &key,
            "after-idle",
            None,
            &[ItemMutation::Create {
                temp_id: "new".into(),
                kind: ItemContentKind::Metadata,
                types: vec![DIRECTORY_TYPE.into()],
                title: "committed after idle".into(),
                properties: Default::default(),
                file: None,
            }],
        )
        .await
        .unwrap();
    let manifest = source
        .item_manifest(&key, &made.receipt.batch_id)
        .await
        .unwrap()
        .unwrap();
    // Commit a complete real inbox without applying it in the fixture writer.
    // The next public State must discover and recover this newly committed work.
    let tx = persistence::begin(writer).await.unwrap();
    let mut row = persistence::lock_space(&tx, &key).await.unwrap();
    transport::stage_manifest(&tx, &key, &mut row, &manifest)
        .await
        .unwrap();
    for part in &manifest.parts {
        for offset in (0..part.bytes).step_by(MAX_ITEM_FRAGMENT_CHUNK_BYTES) {
            let chunk = source
                .item_fragment(&key, &manifest.batch_id, &part.doc_id, offset)
                .await
                .unwrap()
                .unwrap();
            transport::put_chunk(&tx, &key, &mut row, &chunk)
                .await
                .unwrap();
        }
    }
    persistence::save(&tx, &row).await.unwrap();
    db!(tx.commit()).unwrap();
    source.close().await.unwrap();
    let staged = stored(reader, &key).await.unwrap();
    assert_eq!((staged.head, staged.change_head, staged.pending), (1, 0, 1));
    assert!(staged.recover_after.is_empty());

    let fresh = reader.item_state(&key).await.unwrap();
    assert_eq!((fresh.head, fresh.change_head, fresh.pending), (1, 1, 0));
    assert_eq!(fresh.item_count, 1);
    assert_eq!(fresh.applied_version, [manifest.writer]);
    assert_eq!(fresh.epoch, empty.epoch);
    assert_eq!(fresh.peer_id, empty.peer_id);
    assert_eq!(
        reader
            .item_get(&key, &made.created_items["new"])
            .await
            .unwrap()
            .unwrap()
            .summary
            .title,
        "committed after idle"
    );
    let applied = stored(writer, &key).await.unwrap();
    assert_eq!(applied.recover_after, manifest.batch_id);
    assert_eq!(persistence::state(&applied).unwrap(), fresh);
    assert_eq!(reader.item_recover(&key, 1).await.unwrap(), fresh);
    assert_eq!(reader.item_state(&key).await.unwrap(), fresh);
    assert_eq!(stored(writer, &key).await.unwrap(), applied);
    (key, fresh)
}

async fn errors_contract(store: &Store) {
    let key = key();
    let empty = store.item_state(&key).await.unwrap();
    let initial = stored(store, &key).await.unwrap();
    let mut corrupt = initial.clone();
    corrupt.head = -1;
    db!(
        space::Entity::update(corrupt.clone().into_active_model().reset_all())
            .exec_without_returning(store.connection())
    )
    .unwrap();
    assert_eq!(store.item_recover(&key, 1).await, Err(ItemError::Schema));
    assert_eq!(store.item_state(&key).await, Err(ItemError::Schema));
    assert_eq!(stored(store, &key).await.unwrap(), corrupt);
    db!(
        space::Entity::update(initial.into_active_model().reset_all())
            .exec_without_returning(store.connection())
    )
    .unwrap();
    assert_eq!(store.item_state(&key).await.unwrap(), empty);

    // Real SQL failure in this test's dedicated database, not a mock response.
    db!(store
        .connection()
        .execute(&Table::drop().table(space::Entity).to_owned()))
    .unwrap();
    assert!(matches!(
        store.item_recover(&key, 1).await,
        Err(ItemError::Database(_))
    ));
    assert!(matches!(
        store.item_state(&key).await,
        Err(ItemError::Database(_))
    ));
    assert_eq!(
        store.item_recover(&key, 0).await,
        Err(ItemError::InvalidPage)
    );
    let mut invalid = key.clone();
    invalid.app_id.clear();
    assert_eq!(
        store.item_recover(&invalid, 0).await,
        Err(ItemError::InvalidKey)
    );

    store.connection().close_by_ref().await.unwrap();
    assert!(matches!(
        store.item_recover(&key, 1).await,
        Err(ItemError::Database(_))
    ));
}

#[tokio::test]
async fn sqlite_idle_identity_commit_then_fresh_state_recovers_new_inbox() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("idle.db").display());
    let reader = Store::open(&url).await.unwrap();
    let writer = Store::open_existing(&url).await.unwrap();
    let (key, state) = fresh_work_contract(&reader, &writer).await;
    writer.close().await.unwrap();
    reader.close().await.unwrap();
    let reopened = Store::open_existing(&url).await.unwrap();
    assert_eq!(reopened.item_state(&key).await.unwrap(), state);
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_idle_keeps_schema_database_and_validation_errors() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    errors_contract(&store).await;
    store.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a dedicated isolated PostgreSQL database; drops its Item space table"]
async fn postgres_idle_identity_fresh_state_and_real_errors() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL URL required");
    assert!(url.starts_with("postgres"));
    Store::migrate(&url).await.unwrap();
    let reader = Store::open_existing(&url).await.unwrap();
    let writer = Store::open_existing(&url).await.unwrap();
    let (key, state) = fresh_work_contract(&reader, &writer).await;
    writer.close().await.unwrap();
    reader.close().await.unwrap();
    let reopened = Store::open_existing(&url).await.unwrap();
    assert_eq!(reopened.item_state(&key).await.unwrap(), state);
    errors_contract(&reopened).await;
    reopened.close().await.unwrap();
}
