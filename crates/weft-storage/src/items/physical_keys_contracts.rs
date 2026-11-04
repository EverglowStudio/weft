//! Executable physical-key contracts for both production database backends.
use super::*;
use crate::{
    Store,
    items::{ItemReadPoint, persistence, query_source::QuerySource},
};
use sea_orm::sea_query::{InsertStatement, JoinType, Order};

fn fresh_key() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "physical-key-contract".into(),
        workspace_id: uuid::Uuid::new_v4().to_string(),
    }
}

async fn count(tx: &DatabaseTransaction, table: &str, space_id: i64) -> i64 {
    let query = Query::select()
        .expr_as(Expr::val(1).count(), Alias::new("n"))
        .from(Alias::new(table))
        .and_where(col("space_id").eq(space_id))
        .to_owned();
    db!(tx.query_one(&query))
        .unwrap()
        .unwrap()
        .try_get("", "n")
        .unwrap()
}

// UUID storage checks belong to the real Item row; EAV stores only its local key.
fn item_insert(space_id: i64, identity: Expr, native_id: &str) -> InsertStatement {
    Query::insert()
        .into_table(Alias::new("weft_item"))
        .columns(
            [
                "space_id",
                "item_id",
                "doc_id",
                "native_id",
                "created_by",
                "kind",
                "types",
                "alive",
                "projected_bytes",
                "valid_from",
                "title",
                "title_sort",
                "properties",
            ]
            .map(Alias::new),
        )
        .values_panic([
            space_id.into(),
            identity,
            "physical-uuid-order".into(),
            native_id.into(),
            "physical-key-contract".into(),
            "metadata".into(),
            "[\"test:type\"]".into(),
            true.into(),
            0_i64.into(),
            0_i64.into(),
            "uuid-order".into(),
            b"uuid-order".to_vec().into(),
            "{}".into(),
        ])
        .returning_col(Alias::new("local_id"))
        .to_owned()
}

async fn contract(store: &Store) {
    let key = fresh_key();
    let tx = persistence::begin(store).await.unwrap();
    assert_eq!(find_space(&tx, &key).await.unwrap(), None);
    let source = QuerySource::resolve(&tx, &key, &ItemReadPoint::Current)
        .await
        .unwrap();
    let unknown = Query::select()
        .expr_as(source.space(&key), Alias::new("space"))
        .expr_as(name_expr(space_expr(&key), "absent"), Alias::new("name"))
        .expr_as(
            path_expr(space_expr(&key), &["absent".into()]).unwrap(),
            Alias::new("path"),
        )
        .to_owned();
    let row = db!(tx.query_one(&unknown)).unwrap().unwrap();
    for column in ["space", "name", "path"] {
        assert_eq!(row.try_get::<Option<i64>>("", column).unwrap(), None);
    }
    assert_eq!(find_space(&tx, &key).await.unwrap(), None);
    persistence::lock_space(&tx, &key).await.unwrap();
    let space_id = ensure_space(&tx, &key).await.unwrap();
    assert!(space_id > 0);
    assert_eq!(ensure_space(&tx, &key).await.unwrap(), space_id);
    let type_id = intern_name(&tx, space_id, "test:type").await.unwrap();
    assert_eq!(
        intern_name(&tx, space_id, "test:type").await.unwrap(),
        type_id
    );
    let mut dictionary = Dictionary::new(&tx, space_id);
    assert_eq!(dictionary.name_id("test:type").await.unwrap(), type_id);
    assert_eq!(dictionary.name_id("test:type").await.unwrap(), type_id);
    let composed = dictionary.name_id("é").await.unwrap();
    let decomposed = dictionary.name_id("e\u{301}").await.unwrap();
    assert_ne!(composed, decomposed);
    let path = vec!["é".to_owned(), "deep".repeat(2048)];
    let encoded = serde_json::to_string(&path).unwrap();
    // Inject a hash candidate with a different complete path. Full-path equality,
    // not the hash, decides identity; the candidate index must allow both rows.
    let collision = Query::insert()
        .into_table(Alias::new(PATHS))
        .columns(["space_id", "path_hash", "path", "root_name_id"].map(Alias::new))
        .values_panic([
            space_id.into(),
            blake3::hash(encoded.as_bytes()).as_bytes().to_vec().into(),
            serde_json::to_string(&["collision"]).unwrap().into(),
            composed.into(),
        ])
        .returning_col(Alias::new("path_id"))
        .to_owned();
    let collision_id: i64 = db!(tx.query_one(&collision))
        .unwrap()
        .unwrap()
        .try_get("", "path_id")
        .unwrap();
    let path_id = dictionary.path_id(&path).await.unwrap();
    assert_ne!(path_id, collision_id);
    assert_eq!(dictionary.path_id(&path).await.unwrap(), path_id);
    assert_eq!(intern_path(&tx, space_id, &path).await.unwrap(), path_id);
    let mut adjacent_path = path.clone();
    adjacent_path[1].push('x');
    let adjacent_id = dictionary.path_id(&adjacent_path).await.unwrap();
    assert_ne!(adjacent_id, path_id);
    assert_eq!(dictionary.path_id(&path).await.unwrap(), path_id);
    assert_eq!(
        dictionary.path_id(&adjacent_path).await.unwrap(),
        adjacent_id
    );
    assert_eq!(
        intern_path(&tx, space_id, &adjacent_path).await.unwrap(),
        adjacent_id
    );
    // A path larger than the cache budget still interns and resolves losslessly.
    let oversized_path = vec!["é".to_owned(), "deep".repeat(262_144)];
    let oversized_id = dictionary.path_id(&oversized_path).await.unwrap();
    assert_ne!(oversized_id, path_id);
    assert_eq!(
        dictionary.path_id(&oversized_path).await.unwrap(),
        oversized_id
    );
    assert_eq!(
        intern_path(&tx, space_id, &oversized_path).await.unwrap(),
        oversized_id
    );
    let known = Query::select()
        .expr_as(
            path_expr(space_id.into(), &path).unwrap(),
            Alias::new("path"),
        )
        .expr_as(name_value(composed.into()), Alias::new("name"))
        .to_owned();
    let row = db!(tx.query_one(&known)).unwrap().unwrap();
    assert_eq!(row.try_get::<i64>("", "path").unwrap(), path_id);
    assert_eq!(row.try_get::<String>("", "name").unwrap(), "é");
    let before = (
        count(&tx, NAMES, space_id).await,
        count(&tx, PATHS, space_id).await,
    );
    let absent = Query::select()
        .expr_as(
            name_expr(space_id.into(), "unknown-name"),
            Alias::new("name"),
        )
        .expr_as(
            path_expr(space_id.into(), &["unknown-path".into()]).unwrap(),
            Alias::new("path"),
        )
        .to_owned();
    let row = db!(tx.query_one(&absent)).unwrap().unwrap();
    assert_eq!(row.try_get::<Option<i64>>("", "name").unwrap(), None);
    assert_eq!(row.try_get::<Option<i64>>("", "path").unwrap(), None);
    assert_eq!(
        before,
        (
            count(&tx, NAMES, space_id).await,
            count(&tx, PATHS, space_id).await
        )
    );
    let other = ItemSpaceKey {
        workspace_id: uuid::Uuid::new_v4().to_string(),
        ..key.clone()
    };
    persistence::lock_space(&tx, &other).await.unwrap();
    let other_id = ensure_space(&tx, &other).await.unwrap();
    assert_ne!(space_id, other_id);
    let mut other_dictionary = Dictionary::new(&tx, other_id);
    let other_type_id = other_dictionary.name_id("test:type").await.unwrap();
    let other_path_id = other_dictionary.path_id(&path).await.unwrap();
    assert_ne!(type_id, other_type_id);
    assert_ne!(path_id, other_path_id);
    assert_eq!(dictionary.name_id("test:type").await.unwrap(), type_id);
    assert_eq!(dictionary.path_id(&path).await.unwrap(), path_id);
    assert_eq!(
        other_dictionary.name_id("test:type").await.unwrap(),
        other_type_id
    );
    assert_eq!(
        other_dictionary.path_id(&path).await.unwrap(),
        other_path_id
    );
    assert_eq!(
        intern_name(&tx, other_id, "test:type").await.unwrap(),
        other_type_id
    );
    assert_eq!(
        intern_path(&tx, other_id, &path).await.unwrap(),
        other_path_id
    );
    drop(other_dictionary);
    drop(dictionary);

    let ids = [
        "ffffffff-ffff-ffff-ffff-ffffffffffff",
        "00000000-0000-0000-0000-000000000000",
        "12345678-1234-5678-9abc-123456789abc",
        "7fffffff-ffff-ffff-ffff-ffffffffffff",
        "80000000-0000-0000-0000-000000000000",
    ];
    let mut insert = Query::insert();
    insert.into_table(Alias::new("weft_item_type")).columns(
        [
            "space_id",
            "owner_kind",
            "owner_key",
            "type_id",
            "valid_from",
        ]
        .map(Alias::new),
    );
    let mut owners = HashMap::new();
    for id in ids {
        let bytes = uuid_bytes(id).unwrap();
        assert_eq!(bytes.len(), 16);
        assert_eq!(uuid_string(&bytes).unwrap(), id);
        let owner = item_insert(space_id, bytes.into(), id);
        let local_id: i64 = db!(tx.query_one(&owner))
            .unwrap()
            .unwrap()
            .try_get("", "local_id")
            .unwrap();
        assert!(local_id > 0);
        owners.insert(id, local_id);
        insert.values_panic([
            space_id.into(),
            OwnerKind::Item.as_i64().into(),
            local_id.into(),
            type_id.into(),
            0_i64.into(),
        ]);
    }
    db!(tx.execute(&insert)).unwrap();
    let ordered = Query::select()
        .column((Alias::new("i"), Alias::new("item_id")))
        .column((Alias::new("t"), Alias::new("owner_key")))
        .expr_as(
            uuid_text(tx.get_database_backend(), field("i", "item_id")),
            Alias::new("text"),
        )
        .from_as(Alias::new("weft_item_type"), Alias::new("t"))
        .join_as(
            JoinType::InnerJoin,
            Alias::new("weft_item"),
            Alias::new("i"),
            Cond::all()
                .add(same_space("t", "i"))
                .add(field("t", "owner_key").eq(field("i", "local_id"))),
        )
        .and_where(field("t", "space_id").eq(space_id))
        .and_where(field("t", "owner_kind").eq(OwnerKind::Item.as_i64()))
        .order_by((Alias::new("i"), Alias::new("item_id")), Order::Asc)
        .to_owned();
    let rows = db!(tx.query_all(&ordered)).unwrap();
    let mut expected = ids.to_vec();
    expected.sort();
    let actual: Vec<_> = rows
        .iter()
        .map(|row| {
            let decoded = uuid_result(row, "", "item_id").unwrap();
            assert_eq!(
                row.try_get::<i64>("", "owner_key").unwrap(),
                owners[decoded.as_str()]
            );
            assert_eq!(row.try_get::<String>("", "text").unwrap(), decoded);
            decoded
        })
        .collect();
    assert_eq!(actual, expected);
    let null = Query::select()
        .expr_as(
            uuid_text(tx.get_database_backend(), Expr::val(None::<Vec<u8>>)),
            Alias::new("id"),
        )
        .to_owned();
    assert_eq!(
        db!(tx.query_one(&null))
            .unwrap()
            .unwrap()
            .try_get::<Option<String>>("", "id")
            .unwrap(),
        None
    );
    db!(tx.commit()).unwrap();

    // Invalid physical identities fail before a committed row exists. Each error
    // gets its own transaction because PostgreSQL aborts a failed transaction.
    for malformed in [Expr::val(vec![0_u8; 15]), Expr::val(vec![0_u8; 17])] {
        let tx = persistence::begin(store).await.unwrap();
        persistence::lock_space(&tx, &key).await.unwrap();
        let invalid = item_insert(space_id, malformed, "invalid-width");
        assert!(db!(tx.query_one(&invalid)).is_err());
        db!(tx.rollback()).unwrap();
    }
    if store.connection().get_database_backend() == DbBackend::Sqlite {
        let tx = persistence::begin(store).await.unwrap();
        persistence::lock_space(&tx, &key).await.unwrap();
        let text_identity = item_insert(space_id, "0123456789abcdef".into(), "invalid-text");
        assert!(db!(tx.query_one(&text_identity)).is_err());
        db!(tx.rollback()).unwrap();
    }
    let rollback_key = fresh_key();
    let tx = persistence::begin(store).await.unwrap();
    persistence::lock_space(&tx, &rollback_key).await.unwrap();
    let discarded = ensure_space(&tx, &rollback_key).await.unwrap();
    intern_name(&tx, discarded, "rollback-name").await.unwrap();
    intern_path(&tx, discarded, &["rollback-path".into()])
        .await
        .unwrap();
    db!(tx.rollback()).unwrap();
    let tx = persistence::begin(store).await.unwrap();
    assert_eq!(find_space(&tx, &rollback_key).await.unwrap(), None);
    assert_eq!(count(&tx, NAMES, discarded).await, 0);
    assert_eq!(count(&tx, PATHS, discarded).await, 0);
    assert_eq!(find_space(&tx, &key).await.unwrap(), Some(space_id));
    assert_eq!(count(&tx, "weft_item", space_id).await, ids.len() as i64);
    assert_eq!(
        count(&tx, "weft_item_type", space_id).await,
        ids.len() as i64
    );
    db!(tx.rollback()).unwrap();
    dictionary_rollback_contract(store, &key, space_id).await;
}

async fn dictionary_rollback_contract(store: &Store, key: &ItemSpaceKey, space_id: i64) {
    let name = "rollback-batch";
    let path = vec![name.to_owned(), "leaf".to_owned()];
    let tx = persistence::begin(store).await.unwrap();
    persistence::lock_space(&tx, key).await.unwrap();
    {
        let mut dictionary = Dictionary::new(&tx, space_id);
        let name_id = dictionary.name_id(name).await.unwrap();
        let path_id = dictionary.path_id(&path).await.unwrap();
        assert_eq!(dictionary.name_id(name).await.unwrap(), name_id);
        assert_eq!(dictionary.path_id(&path).await.unwrap(), path_id);
    }
    db!(tx.rollback()).unwrap();

    // Reuse the committed space, never the rolled-back batch's dictionary.
    // SQLite may reuse uncommitted IDs; PostgreSQL sequences need not do so.
    let tx = persistence::begin(store).await.unwrap();
    persistence::lock_space(&tx, key).await.unwrap();
    let lookup = Query::select()
        .expr_as(name_expr(space_id.into(), name), Alias::new("name"))
        .expr_as(
            path_expr(space_id.into(), &path).unwrap(),
            Alias::new("path"),
        )
        .to_owned();
    let absent = db!(tx.query_one(&lookup)).unwrap().unwrap();
    assert_eq!(absent.try_get::<Option<i64>>("", "name").unwrap(), None);
    assert_eq!(absent.try_get::<Option<i64>>("", "path").unwrap(), None);
    let (name_id, path_id) = {
        let mut dictionary = Dictionary::new(&tx, space_id);
        let name_id = dictionary.name_id(name).await.unwrap();
        let path_id = dictionary.path_id(&path).await.unwrap();
        assert_eq!(dictionary.name_id(name).await.unwrap(), name_id);
        assert_eq!(dictionary.path_id(&path).await.unwrap(), path_id);
        (name_id, path_id)
    };
    db!(tx.commit()).unwrap();

    let tx = persistence::begin(store).await.unwrap();
    let stored = db!(tx.query_one(&lookup)).unwrap().unwrap();
    assert_eq!(stored.try_get::<i64>("", "name").unwrap(), name_id);
    assert_eq!(stored.try_get::<i64>("", "path").unwrap(), path_id);
    db!(tx.rollback()).unwrap();
}

#[test]
fn uuid_codec_rejects_noncanonical_text_and_width() {
    assert!(uuid_bytes("12345678123456789abc123456789abc").is_err());
    assert!(uuid_bytes("12345678-1234-5678-9ABC-123456789ABC").is_err());
    assert!(uuid_string(&[0; 15]).is_err());
    assert!(uuid_string(&[0; 17]).is_err());
}

#[tokio::test]
async fn sqlite_dictionary_identity_rollback_collision_and_uuid_order() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    contract(&store).await;
    store.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_dictionary_identity_rollback_collision_and_uuid_order() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres"));
    Store::migrate(&url).await.unwrap();
    let store = Store::open_existing(&url).await.unwrap();
    contract(&store).await;
    store.close().await.unwrap();
}
