//! The projection stores a uniform 64-bit key for each immutable public identity.
use sea_orm::{
    DbBackend,
    sea_query::{Alias, BinOper, Expr, ExprTrait},
};

pub(crate) fn base(uuid: &[u8]) -> i64 {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"weft-item-shuffle-v2:");
    hasher.update(uuid);
    i64::from_be_bytes(hasher.finalize().as_bytes()[..8].try_into().unwrap())
}

/// Derive the rotation and mask once per query. The two operations permute all
/// 64 bits. Unlike rehashing each UUID, the database only touches an integer.
pub(crate) fn order(backend: DbBackend, key: Expr, seed: u64) -> Expr {
    let material = blake3::hash(&seed.to_be_bytes());
    let bytes = material.as_bytes();
    let shift = 1 + i32::from(bytes[8] % 63);
    let mask = i64::from_be_bytes(bytes[..8].try_into().unwrap());
    let literal = |x: i64| Expr::Constant(x.into());
    let rotated = key.clone().left_shift(Expr::Constant(shift.into())).bit_or(
        key.right_shift(Expr::Constant((64 - shift).into()))
            .bit_and(literal(((1_u64 << shift) - 1) as i64)),
    );
    match backend {
        DbBackend::Postgres => rotated.binary(
            BinOper::Custom("#"),
            literal(mask).cast_as(Alias::new("bigint")),
        ),
        // AND contains only bits also in OR, hence their signed difference is
        // the exact XOR and cannot overflow even when the mask has its sign bit set.
        DbBackend::Sqlite => rotated
            .clone()
            .bit_or(literal(mask))
            .sub(rotated.bit_and(literal(mask))),
        _ => unreachable!("Item queries support SQLite and PostgreSQL"),
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use crate::Store;
    use sea_orm::{ConnectionTrait, sea_query::Query};
    use std::collections::BTreeSet;

    async fn boundary_contract(url: &str) {
        if url.starts_with("postgres") {
            Store::migrate(url).await.unwrap();
        }
        let store = Store::open(url).await.unwrap();
        let conn = store.connection();
        let backend = conn.get_database_backend();
        let values = [i64::MIN, i64::MIN + 1, -1, 0, 1, i64::MAX - 1, i64::MAX];
        for seed in [0, 1, u64::MAX, 1 << 63, u64::from_be_bytes(*b"shuffle!")] {
            let digest = blake3::hash(&seed.to_be_bytes());
            let mask = u64::from_be_bytes(digest.as_bytes()[..8].try_into().unwrap());
            let rotation = 1 + u32::from(digest.as_bytes()[8] % 63);
            let mut unique = BTreeSet::new();
            for key in values {
                let expected = ((key as u64).rotate_left(rotation) ^ mask) as i64;
                let select = Query::select()
                    .expr_as(
                        order(backend, Expr::val(key).cast_as("bigint"), seed),
                        Alias::new("k"),
                    )
                    .to_owned();
                let actual: i64 = conn
                    .query_one(&select)
                    .await
                    .unwrap()
                    .unwrap()
                    .try_get("", "k")
                    .unwrap();
                assert_eq!(actual, expected, "{backend:?} seed={seed} key={key}");
                assert!(unique.insert(actual));
            }
        }
        store.close().await.unwrap();
    }

    #[tokio::test]
    async fn sqlite_integer_shuffle_matches_rust_at_signed_boundaries() {
        boundary_contract("sqlite::memory:").await;
    }

    #[cfg(feature = "postgres")]
    #[tokio::test]
    #[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
    async fn postgres_integer_shuffle_matches_rust_at_signed_boundaries() {
        boundary_contract(&std::env::var("WEFT_TEST_DATABASE_URL").unwrap()).await;
    }
}
