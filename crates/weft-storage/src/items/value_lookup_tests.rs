//! A full digest collision cannot be generated on demand using BLAKE3. Only
//! this task's hasher changes; writes and reads still use the production SQL.
use super::*;
use crate::Store;
use serde_json::json;

#[allow(unused_imports)]
#[path = "../../tests/source_path_support/mod.rs"]
mod source;

const BUCKET: &str = "forced-complete-digest";

async fn collision_contract(url: &str) {
    if url.starts_with("postgres") {
        Store::migrate(url).await.unwrap();
    }
    let store = Store::open(url).await.unwrap();
    let collide = |v: &[u8]| {
        ((v.starts_with(source::COLLISION_PREFIX.as_bytes())
            && v.len() == source::COLLISION_PREFIX.len() + 4)
            || matches!(v, b"A" | b"B"))
        .then(|| blake3::hash(BUCKET.as_bytes()))
    };
    value_lookup::COLLISIONS
        .scope(collide, async {
            source::collision_capacity(&store, Some(BUCKET)).await;
            let f = source::seed(&store, "group-hash-collision").await;
            store
                .item_mutate(
                    &f.key,
                    "roles",
                    None,
                    &[
                        source::index("role", ItemSchemaValueType::String),
                        source::create("role-root", "work", json!({})),
                        source::create("role-target", "tag", json!({})),
                        role("a", "A"),
                        role("b", "B"),
                    ],
                )
                .await
                .unwrap();
            let req = ItemAssertionGroupLookupRequest {
                selection: ItemAssertionSelection {
                    scope: f.request(None).scope,
                    steps: vec![source::step("role")],
                    groups: vec![],
                    dates: None,
                    expected: ItemReadVersion::from(&store.item_state(&f.key).await.unwrap()),
                },
                selector: ItemGroupSelector::Property {
                    source: DateSourceSelector::AssertionOwner {
                        owner: AssertionOwner::TerminalEdge,
                    },
                    path: vec!["role".into()],
                },
                value_kind: "string".into(),
                value_hash: blake3::hash(BUCKET.as_bytes()).to_hex().to_string(),
            };
            let result = store
                .item_assertion_group_lookup(&f.key, &req)
                .await
                .unwrap();
            assert_eq!(
                result.entries,
                ["A", "B"].map(|v| ItemGroupKey::Scalar {
                    value: ItemScalar::String(v.into())
                })
            );
        })
        .await;
    store.close().await.unwrap();
}
fn role(id: &str, value: &str) -> ItemMutation {
    let mut link = source::link(id, "role-root", "role-target", "role");
    let ItemMutation::Link { properties, .. } = &mut link else {
        unreachable!()
    };
    *properties = serde_json::from_value(json!({"role":value})).unwrap();
    link
}

#[tokio::test]
async fn sqlite_full_digest_collision_qualifies_scoped_groups_and_directories() {
    collision_contract("sqlite::memory:").await;
}
#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated PostgreSQL database"]
async fn postgres_full_digest_collision_qualifies_scoped_groups_and_directories() {
    collision_contract(&std::env::var("WEFT_TEST_DATABASE_URL").unwrap()).await;
}
