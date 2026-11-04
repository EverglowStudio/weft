use super::key;

// Independent hashlib.md5 ASCII vectors; no expected value uses the Rust helper.
const VECTORS: [(&str, &str, &str); 5] = [
    (
        "0000000000000000",
        "00000000-0000-0000-0000-000000000000",
        "21c0e584d93ca36b0e32f37f26a7612c",
    ),
    (
        "0000000000000001",
        "00000000-0000-0000-0000-000000000001",
        "68c89cc4b889d816018cf4d5cdded74d",
    ),
    (
        "8000000000000000",
        "01234567-89ab-cdef-0123-456789abcdef",
        "887c93a697365ab104bd8a3c6767fcac",
    ),
    (
        "ffffffffffffffff",
        "ffffffff-ffff-ffff-ffff-ffffffffffff",
        "3df225ecd21c738352025cb0b092c3c4",
    ),
    (
        "0123456789abcdef",
        "01234567-89ab-cdef-0123-456789abcdef",
        "bbd3aa2a2d2bd57de0cbf3733c0ea4cd",
    ),
];

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[test]
fn shuffle_key_matches_ascii_md5_vectors_including_full_u64_seeds() {
    for (seed, id, expected) in VECTORS {
        let id = uuid::Uuid::parse_str(id).unwrap();
        assert_eq!(hex(&key(seed.as_bytes(), id.as_bytes()).unwrap()), expected);
    }
}

#[test]
fn shuffle_key_rejects_noncanonical_seeds_and_invalid_uuid_lengths() {
    let (seed, id, _) = VECTORS[4];
    let id = uuid::Uuid::parse_str(id).unwrap();
    for invalid in [
        "",
        "0",
        "0123456789ABCDEF",
        "0123456789abcdef0",
        "0123456789abcdeg",
        "0123456789abcde\0",
        "０123456789abcde",
    ] {
        assert!(key(invalid.as_bytes(), id.as_bytes()).is_none());
    }
    for length in [0, 1, 15, 17, 36] {
        assert!(key(seed.as_bytes(), &vec![0xff; length]).is_none());
    }
    assert!(key(&[0xff; 16], id.as_bytes()).is_none());
}

#[cfg(not(target_arch = "wasm32"))]
mod native {
    use super::*;
    use crate::Store;
    use sea_orm::{ConnectOptions, Database};
    use sqlx::{Row, SqliteConnection};

    async fn assert_vectors(connection: &mut SqliteConnection) {
        for (seed, id, expected) in VECTORS {
            let id = uuid::Uuid::parse_str(id).unwrap();
            let result: Vec<u8> = sqlx::query_scalar("SELECT weft_item_shuffle(?, ?)")
                .bind(seed)
                .bind(id.as_bytes().as_slice())
                .fetch_one(&mut *connection)
                .await
                .unwrap();
            assert_eq!(result.len(), 16);
            assert_eq!(hex(&result), expected);
        }
    }

    #[tokio::test]
    async fn shuffle_is_a_deterministic_blob_on_every_new_and_replacement_pool_connection() {
        let mut options = ConnectOptions::new("sqlite::memory:");
        options
            .sqlx_logging(false)
            .max_connections(3)
            .min_connections(0);
        super::super::configure(&mut options);
        let database = Database::connect(options).await.unwrap();
        let pool = database.get_sqlite_connection_pool();
        let mut connections = Vec::new();
        // Keeping all checkouts alive forces three distinct physical connections.
        for _ in 0..3 {
            connections.push(pool.acquire().await.unwrap());
        }
        for connection in &mut connections {
            assert_vectors(connection).await;
            let metadata = sqlx::query(
                "SELECT narg, flags FROM pragma_function_list WHERE name = 'weft_item_shuffle'",
            )
            .fetch_one(&mut **connection)
            .await
            .unwrap();
            assert_eq!(metadata.get::<i32, _>("narg"), 2);
            let flags = metadata.get::<i32, _>("flags");
            assert_ne!(flags & libsqlite3_sys::SQLITE_DETERMINISTIC, 0);
            assert_ne!(flags & libsqlite3_sys::SQLITE_INNOCUOUS, 0);
            let id = uuid::Uuid::parse_str(VECTORS[0].1).unwrap();
            let row = sqlx::query(
                "SELECT typeof(weft_item_shuffle(?, ?)), length(weft_item_shuffle(?, ?))",
            )
            .bind(VECTORS[0].0)
            .bind(id.as_bytes().as_slice())
            .bind(VECTORS[0].0)
            .bind(id.as_bytes().as_slice())
            .fetch_one(&mut **connection)
            .await
            .unwrap();
            assert_eq!(row.get::<String, _>(0), "blob");
            assert_eq!(row.get::<i32, _>(1), 16);
        }
        for connection in connections {
            connection.close().await.unwrap();
        }
        let mut replacement = pool.acquire().await.unwrap();
        assert_vectors(&mut replacement).await;
        replacement.close().await.unwrap();
        database.close().await.unwrap();
    }

    #[tokio::test]
    async fn shuffle_rejects_sql_types_and_invalid_inputs_without_poisoning_the_connection() {
        let store = Store::connect("sqlite::memory:", true).await.unwrap();
        let mut connection = store
            .connection
            .get_sqlite_connection_pool()
            .acquire()
            .await
            .unwrap();
        let id = uuid::Uuid::parse_str(VECTORS[0].1).unwrap();
        for (invalid_seed_sql, invalid_id_sql) in [
            (
                "SELECT weft_item_shuffle(NULL, ?)",
                "SELECT weft_item_shuffle(?, NULL)",
            ),
            (
                "SELECT weft_item_shuffle(42, ?)",
                "SELECT weft_item_shuffle(?, 42)",
            ),
            (
                "SELECT weft_item_shuffle(1.25, ?)",
                "SELECT weft_item_shuffle(?, 1.25)",
            ),
            (
                "SELECT weft_item_shuffle(x'30303030303030303030303030303030', ?)",
                "SELECT weft_item_shuffle(?, '0000000000000000')",
            ),
            (
                "SELECT weft_item_shuffle(CAST(x'ffffffffffffffffffffffffffffffff' AS TEXT), ?)",
                "SELECT weft_item_shuffle(?, CAST(x'ffffffffffffffffffffffffffffffff' AS TEXT))",
            ),
        ] {
            for (sql, invalid_seed) in [(invalid_seed_sql, true), (invalid_id_sql, false)] {
                let query = sqlx::query_scalar::<_, Vec<u8>>(sql);
                let query = if invalid_seed {
                    query.bind(id.as_bytes().as_slice())
                } else {
                    query.bind(VECTORS[0].0)
                };
                let error = query.fetch_one(&mut *connection).await.unwrap_err();
                assert_eq!(
                    error.as_database_error().unwrap().code().as_deref(),
                    Some("20")
                );
            }
        }
        for seed in ["", "000000000000000\0", "FFFFFFFFFFFFFFFF"] {
            let error = sqlx::query_scalar::<_, Vec<u8>>("SELECT weft_item_shuffle(?, ?)")
                .bind(seed)
                .bind(id.as_bytes().as_slice())
                .fetch_one(&mut *connection)
                .await
                .unwrap_err();
            assert_eq!(
                error.as_database_error().unwrap().code().as_deref(),
                Some("20")
            );
        }
        for length in [0, 1, 15, 17, 36] {
            let error = sqlx::query_scalar::<_, Vec<u8>>("SELECT weft_item_shuffle(?, ?)")
                .bind(VECTORS[0].0)
                .bind(vec![0xff_u8; length])
                .fetch_one(&mut *connection)
                .await
                .unwrap_err();
            assert_eq!(
                error.as_database_error().unwrap().code().as_deref(),
                Some("20")
            );
        }
        // The new SQLite input contract does not accept the former TEXT UUID.
        let error = sqlx::query_scalar::<_, Vec<u8>>("SELECT weft_item_shuffle(?, ?)")
            .bind(VECTORS[0].0)
            .bind(VECTORS[0].1)
            .fetch_one(&mut *connection)
            .await
            .unwrap_err();
        assert_eq!(
            error.as_database_error().unwrap().code().as_deref(),
            Some("20")
        );
        assert_vectors(&mut connection).await;
        connection.close().await.unwrap();
        store.close().await.unwrap();
    }

    #[tokio::test]
    async fn shuffle_is_installed_by_store_open_migrate_and_open_existing() {
        let directory = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", directory.path().join("shuffle.db").display());
        Store::migrate(&url).await.unwrap();
        for existing in [false, true, true] {
            let store = if existing {
                Store::open_existing(&url).await.unwrap()
            } else {
                Store::open(&url).await.unwrap()
            };
            let mut connection = store
                .connection
                .get_sqlite_connection_pool()
                .acquire()
                .await
                .unwrap();
            assert_sqlite_settings(&mut connection).await;
            assert_vectors(&mut connection).await;
            connection.close().await.unwrap();
            // Store uses a one-connection pool; this query must use a fresh handle.
            let mut replacement = store
                .connection
                .get_sqlite_connection_pool()
                .acquire()
                .await
                .unwrap();
            assert_sqlite_settings(&mut replacement).await;
            assert_vectors(&mut replacement).await;
            replacement.close().await.unwrap();
            store.close().await.unwrap();
        }
    }

    async fn assert_sqlite_settings(connection: &mut sqlx::SqliteConnection) {
        let cache: i64 = sqlx::query_scalar("PRAGMA cache_size")
            .fetch_one(&mut *connection)
            .await
            .unwrap();
        assert_eq!(cache, -32768);
        let foreign_keys: i64 = sqlx::query_scalar("PRAGMA foreign_keys")
            .fetch_one(&mut *connection)
            .await
            .unwrap();
        assert_eq!(foreign_keys, 1);
    }
}
