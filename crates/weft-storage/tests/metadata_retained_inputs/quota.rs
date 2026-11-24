//! Fault-injected quota contracts on tiny isolated spaces. Budget counters are
//! simulated; these tests do not construct or validate a million-row/512 MiB store.
use super::support::*;
use serde_json::json;
use weft_storage::{
    Store,
    items::*,
    sea_orm::{
        ConnectionTrait, DatabaseTransaction, QueryResult,
        sea_query::{Alias, Cond, Expr, ExprTrait, Order, Query},
    },
};

const COMMAND: &str = "quota-retry";
const BUDGET: &str = "weft_item_retention_budget";
const HISTORY_TABLES: [&str; 10] = [
    "weft_item_history",
    "weft_item_edge_history",
    "weft_item_type_history",
    "weft_item_eav_int_history",
    "weft_item_eav_real_history",
    "weft_item_eav_str_history",
    "weft_item_presence_history",
    "weft_item_eav_ref_history",
    "weft_item_eav_date_history",
    "weft_item_definition_history",
];

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Usage {
    rows: u64,
    bytes: u64,
}

#[derive(Debug, PartialEq, Eq)]
struct ItemImage {
    id: String,
    title: String,
    properties: String,
    alive: bool,
    valid_from: i64,
    end: Option<(String, i64)>,
}

#[derive(Debug, PartialEq, Eq)]
struct Receipt {
    batch: String,
    command: Option<String>,
    digest: Option<Vec<u8>>,
    sequence: Option<i64>,
    change_sequence: Option<i64>,
    durable: bool,
    applied: bool,
}

#[derive(Debug, PartialEq, Eq)]
struct Persisted {
    state: ItemSpaceState,
    budget: Usage,
    history: Vec<Usage>,
    before_images: Vec<ItemImage>,
    current: Vec<ItemImage>,
    receipts: Vec<Receipt>,
}

fn namespace(key: &ItemSpaceKey) -> Cond {
    Cond::all()
        .add(Expr::col(Alias::new("app_id")).eq(&key.app_id))
        .add(Expr::col(Alias::new("workspace_id")).eq(&key.workspace_id))
}

fn usage(row: &QueryResult) -> Usage {
    Usage {
        rows: u64::try_from(row.try_get::<i64>("", "history_rows").unwrap()).unwrap(),
        bytes: u64::try_from(row.try_get::<i64>("", "history_bytes").unwrap()).unwrap(),
    }
}

async fn budget(tx: &DatabaseTransaction, key: &ItemSpaceKey) -> Usage {
    let query = Query::select()
        .columns(["history_rows", "history_bytes"].map(Alias::new))
        .from(Alias::new(BUDGET))
        .cond_where(namespace(key))
        .to_owned();
    usage(
        &tx.query_one(&query)
            .await
            .unwrap()
            .expect("real before-images created the budget row"),
    )
}

async fn images(tx: &DatabaseTransaction, key: &ItemSpaceKey, history: bool) -> Vec<ItemImage> {
    let mut query = Query::select();
    query
        .columns(["item_id", "title", "properties", "alive", "valid_from"].map(Alias::new))
        .from(Alias::new(if history {
            "weft_item_history"
        } else {
            "weft_item"
        }))
        .and_where(crate::item_support::physical::scope(key))
        .order_by(Alias::new("item_id"), Order::Asc)
        .order_by(Alias::new("valid_from"), Order::Asc);
    if history {
        query.columns(["input_epoch", "valid_to"].map(Alias::new));
    }
    tx.query_all(&query)
        .await
        .unwrap()
        .iter()
        .map(|row| ItemImage {
            id: uuid::Uuid::from_slice(&row.try_get::<Vec<u8>>("", "item_id").unwrap())
                .unwrap()
                .to_string(),
            title: row.try_get("", "title").unwrap(),
            properties: row.try_get("", "properties").unwrap(),
            alive: row.try_get("", "alive").unwrap(),
            valid_from: row.try_get("", "valid_from").unwrap(),
            end: history.then(|| {
                (
                    row.try_get("", "input_epoch").unwrap(),
                    row.try_get("", "valid_to").unwrap(),
                )
            }),
        })
        .collect()
}

async fn persisted(store: &Store, key: &ItemSpaceKey) -> Persisted {
    let tx = fenced(store).await;
    let mut history = Vec::new();
    for table in HISTORY_TABLES {
        // Read stored charges; never duplicate the production row-pricing formula.
        let query = Query::select()
            .expr_as(Expr::val(1_i64).count(), Alias::new("history_rows"))
            .expr_as(
                Expr::col(Alias::new("history_bytes"))
                    .sum()
                    .if_null(0_i64)
                    .cast_as(Alias::new("bigint")),
                Alias::new("history_bytes"),
            )
            .from(Alias::new(table))
            .and_where(crate::item_support::physical::scope(key))
            .to_owned();
        history.push(usage(&tx.query_one(&query).await.unwrap().unwrap()));
    }
    let query = Query::select()
        .columns(
            [
                "batch_id",
                "command_id",
                "command_digest",
                "sequence",
                "change_sequence",
                "durable",
                "applied",
            ]
            .map(Alias::new),
        )
        .from(Alias::new("weft_item_operation"))
        .cond_where(namespace(key))
        .order_by(Alias::new("batch_id"), Order::Asc)
        .to_owned();
    let receipts = tx
        .query_all(&query)
        .await
        .unwrap()
        .iter()
        .map(|row| Receipt {
            batch: row.try_get("", "batch_id").unwrap(),
            command: row.try_get("", "command_id").unwrap(),
            digest: row.try_get("", "command_digest").unwrap(),
            sequence: row.try_get("", "sequence").unwrap(),
            change_sequence: row.try_get("", "change_sequence").unwrap(),
            durable: row.try_get("", "durable").unwrap(),
            applied: row.try_get("", "applied").unwrap(),
        })
        .collect();
    let result = Persisted {
        state: Store::item_state_in_transaction(&tx, key).await.unwrap(),
        budget: budget(&tx, key).await,
        history,
        before_images: images(&tx, key, true).await,
        current: images(&tx, key, false).await,
        receipts,
    };
    tx.commit().await.unwrap();
    result
}

async fn inject_budget(store: &Store, key: &ItemSpaceKey, value: Usage) {
    let tx = fenced(store).await;
    let update = Query::update()
        .table(Alias::new(BUDGET))
        .value(
            Alias::new("history_rows"),
            i64::try_from(value.rows).unwrap(),
        )
        .value(
            Alias::new("history_bytes"),
            i64::try_from(value.bytes).unwrap(),
        )
        .cond_where(namespace(key))
        .to_owned();
    assert_eq!(tx.execute(&update).await.unwrap().rows_affected(), 1);
    tx.commit().await.unwrap();
}

fn actual_usage(snapshot: &Persisted) -> Usage {
    snapshot
        .history
        .iter()
        .fold(Usage::default(), |total, table| Usage {
            rows: total.rows + table.rows,
            bytes: total.bytes + table.bytes,
        })
}

pub async fn history_limits(store: &Store) {
    for dimension in ["rows", "bytes"] {
        let key = space(&format!("quota-{dimension}"));
        let seed = apply(
            store,
            &key,
            "seed",
            &[
                create("a", &["work"], json!({"raw": "original-a"})),
                create("b", &["work"], json!({"raw": "original-b"})),
            ],
        )
        .await;
        let a = &seed.created_items["a"];
        let b = &seed.created_items["b"];
        let original = store.item_retain_current(&key, "original").await.unwrap();
        apply(store, &key, "baseline", &[title(a, "baseline-a")]).await;
        let input = store.item_retain_current(&key, "published").await.unwrap();
        let point = ItemReadPoint::Retained(input.clone());
        let mut before = persisted(store, &key).await;
        let real_budget = before.budget;
        assert_eq!(real_budget, actual_usage(&before));
        assert!(real_budget.rows > 0 && real_budget.bytes > 0);
        assert!(
            before
                .receipts
                .iter()
                .all(|receipt| receipt.command.as_deref() != Some(COMMAND))
        );
        let old_a = store.item_get_at(&key, &point, a).await.unwrap().unwrap();
        let old_b = store.item_get_at(&key, &point, b).await.unwrap().unwrap();
        let changes = [
            create("must-rollback", &["work"], json!({})),
            title(a, "accepted-prefix"),
            title(b, "final-b"),
        ];

        // Measure one real prefix in a borrowed transaction, then roll it back.
        // The later injected allowance permits this capture but not the next one.
        let tx = fenced(store).await;
        let prefix = store
            .item_mutate_in_transaction(&tx, &key, COMMAND, None, &changes[..2])
            .await
            .unwrap();
        assert!(prefix.receipt.applied);
        let reserved = budget(&tx, &key).await;
        assert!(images(&tx, &key, true).await.len() > before.before_images.len());
        tx.rollback().await.unwrap();
        let delta = Usage {
            rows: reserved.rows.checked_sub(real_budget.rows).unwrap(),
            bytes: reserved.bytes.checked_sub(real_budget.bytes).unwrap(),
        };
        assert!(delta.rows > 0 && delta.bytes > 0);
        assert_eq!(persisted(store, &key).await, before);

        for allow_prefix in [false, true] {
            let injected = match dimension {
                "rows" => Usage {
                    rows: MAX_RETAINED_ITEM_ROWS
                        .checked_sub(if allow_prefix { delta.rows } else { 0 })
                        .unwrap(),
                    ..real_budget
                },
                "bytes" => Usage {
                    bytes: MAX_RETAINED_ITEM_BYTES
                        .checked_sub(if allow_prefix { delta.bytes } else { 0 })
                        .unwrap(),
                    ..real_budget
                },
                _ => unreachable!(),
            };
            inject_budget(store, &key, injected).await;
            before.budget = injected;
            assert_eq!(persisted(store, &key).await, before);
            assert_eq!(
                store.item_mutate(&key, COMMAND, None, &changes).await,
                Err(ItemError::Capacity),
                "{dimension}, allow_prefix={allow_prefix}"
            );
            // Includes all stored history charges, exact Item before-images,
            // current rows (including absence of the new Item), both heads and receipts.
            assert_eq!(
                persisted(store, &key).await,
                before,
                "{dimension}, allow_prefix={allow_prefix}"
            );
            assert_eq!(
                store.item_get_at(&key, &point, a).await.unwrap(),
                Some(old_a.clone())
            );
            assert_eq!(
                store.item_get_at(&key, &point, b).await.unwrap(),
                Some(old_b.clone())
            );
            assert_eq!(store.item_get(&key, a).await.unwrap(), Some(old_a.clone()));
            assert_eq!(store.item_get(&key, b).await.unwrap(), Some(old_b.clone()));
            inject_budget(store, &key, real_budget).await;
            before.budget = real_budget;
            assert_eq!(persisted(store, &key).await, before);
        }

        // Restore the measured real ledger and retry exactly the rejected command.
        let committed = apply(store, &key, COMMAND, &changes).await;
        assert!(committed.receipt.durable && committed.receipt.applied);
        assert!(!committed.receipt.duplicate);
        assert_eq!(committed.state.head, before.state.head + 1);
        assert_eq!(committed.state.change_head, before.state.change_head + 1);
        assert_eq!(committed.state.item_count, before.state.item_count + 1);
        assert_eq!(
            store
                .item_get(&key, a)
                .await
                .unwrap()
                .unwrap()
                .summary
                .title,
            "accepted-prefix"
        );
        assert_eq!(
            store
                .item_get(&key, b)
                .await
                .unwrap()
                .unwrap()
                .summary
                .title,
            "final-b"
        );
        assert!(
            store
                .item_get_at(&key, &point, &committed.created_items["must-rollback"])
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            store.item_get_at(&key, &point, a).await.unwrap(),
            Some(old_a)
        );
        assert_eq!(
            store.item_get_at(&key, &point, b).await.unwrap(),
            Some(old_b)
        );
        let after = persisted(store, &key).await;
        assert_eq!(after.budget, actual_usage(&after));
        assert!(after.budget.rows > real_budget.rows && after.budget.bytes > real_budget.bytes);
        assert_eq!(
            after
                .receipts
                .iter()
                .filter(|receipt| receipt.command.as_deref() == Some(COMMAND))
                .count(),
            1
        );
        assert_eq!(after.receipts.len(), before.receipts.len() + 1);
        let duplicate = apply(store, &key, COMMAND, &changes).await;
        assert!(duplicate.receipt.duplicate);
        assert_eq!(persisted(store, &key).await, after);
        store.item_release_retained(&input).await.unwrap();
        store.item_release_retained(&original).await.unwrap();
        assert!(prune_all(store, &key, 128).await > 0);
        let retired = persisted(store, &key).await;
        assert_eq!(retired.budget, Usage::default());
        assert_eq!(actual_usage(&retired), Usage::default());
    }
}
