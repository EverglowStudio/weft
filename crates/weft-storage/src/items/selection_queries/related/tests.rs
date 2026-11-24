//! FirstRelated chooses one incoming assertion independently for each selected Work.
#![cfg(not(target_arch = "wasm32"))]

use super::*;
use sea_orm::{
    Statement,
    sea_query::{ExplainStatement, SqliteQueryBuilder},
};
use serde_json::{Value, json};

const AUTHORED: &str = "trove:authored";
const ROLE: &str = "trove:role";

fn item(name: &str, kind: &str, properties: Value) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        kind: ItemContentKind::Metadata,
        types: vec![kind.into()],
        title: name.into(),
        properties: serde_json::from_value(properties).unwrap(),
        file: None,
    }
}

fn edge(name: &str, parent: &str, child: &str, role: &str) -> ItemMutation {
    ItemMutation::Link {
        temp_id: name.into(),
        parent: ItemRef::Temp(parent.into()),
        child: ItemRef::Temp(child.into()),
        relation: AUTHORED.into(),
        types: vec![],
        name: name.into(),
        properties: serde_json::from_value(json!({ROLE: role})).unwrap(),
        order: ItemOrderTarget::End,
    }
}

async fn fixture() -> (
    Store,
    ItemSpaceKey,
    ItemMutationResult,
    ItemFirstRelatedRequest,
) {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = ItemSpaceKey {
        app_id: "first-related".into(),
        workspace_id: "incoming".into(),
    };
    let mut seed = vec![
        item(
            "role-index",
            PROPERTY_SCHEMA_TYPE,
            json!({SCHEMA_DEFINITION_PROPERTY: ItemPropertyDefinition {
                name: ROLE.into(), value_index: true, value_type: ItemSchemaValueType::Any,
                cardinality: ItemSchemaCardinality::One, ref_types: vec![],
            }}),
        ),
        item("hit", "work", json!({})),
        item("missing", "work", json!({})),
        item("unselected", "work", json!({})),
        item("a", "creator", json!({})),
        item("b", "creator", json!({})),
        edge("a1", "a", "hit", "creator"),
        edge("a2", "a", "hit", "creator"),
        edge("b1", "b", "hit", "creator"),
        edge("b2", "b", "hit", "creator"),
        edge("wrong-role", "a", "missing", "uploader"),
        edge("wrong-direction", "missing", "b", "creator"),
    ];
    // Many valid parents in the same space and relation, none adjacent to a requested Work.
    for index in 0..48 {
        let parent = format!("unrelated-{index}");
        seed.push(item(&parent, "creator", json!({})));
        seed.push(edge(
            &format!("noise-{index}"),
            &parent,
            "unselected",
            "creator",
        ));
    }
    let made = store.item_mutate(&key, "seed", None, &seed).await.unwrap();
    let request = ItemFirstRelatedRequest {
        unit_ids: ["missing", "hit", "hit"]
            .map(|name| made.created_items[name].clone())
            .into(),
        steps: vec![DateRelationStep {
            relation: AUTHORED.into(),
            direction: ItemRelationDirection::Incoming,
            edge_predicate: ItemFilter {
                types: vec![],
                properties: vec![ItemPropertyFilter {
                    path: vec![ROLE.into()],
                    operator: ItemPropertyOperator::Eq,
                    value: ItemScalar::String("creator".into()),
                }],
            }
            .into(),
            target_predicate: ItemPredicate::default(),
        }],
        expected: ItemReadVersion::from(&made.state),
    };
    (store, key, made, request)
}

#[tokio::test]
async fn incoming_creator_first_related_preserves_missing_and_uuid_ties_at_both_read_points() {
    let (store, key, made, request) = fixture().await;
    let mut choices = [("a", "a1"), ("a", "a2"), ("b", "b1"), ("b", "b2")]
        .map(|(parent, edge)| (&made.created_items[parent], &made.created_edges[edge]));
    choices.sort_unstable(); // target UUID first, terminal edge UUID second
    let retained = store
        .item_retain_current(&key, &uuid::Uuid::now_v7().to_string())
        .await
        .unwrap();
    let change = store
        .item_mutate(
            &key,
            "unlink-first",
            None,
            &[ItemMutation::Unlink {
                edge_id: choices[0].1.clone(),
            }],
        )
        .await
        .unwrap();
    for (point, expected, (target, edge)) in [
        (
            ItemReadPoint::Retained(retained.clone()),
            request.expected.clone(),
            choices[0],
        ),
        (
            ItemReadPoint::Current,
            ItemReadVersion::from(&change.state),
            choices[1],
        ),
    ] {
        let request = ItemFirstRelatedRequest {
            expected,
            ..request.clone()
        };
        let page = store
            .item_first_related_at(&key, &point, &request)
            .await
            .unwrap();
        assert_eq!(page.version, request.expected);
        assert_eq!(
            page.entries
                .iter()
                .map(|entry| &entry.unit_id)
                .collect::<Vec<_>>(),
            request.unit_ids.iter().collect::<Vec<_>>()
        );
        let [missing, hit, duplicate] = page.entries.as_slice() else {
            panic!("expected three requested units")
        };
        assert!(missing.target.is_none() && missing.edge_id.is_none());
        assert_eq!(hit, duplicate);
        assert_eq!(hit.target.as_ref().map(|item| &item.id), Some(target));
        assert_eq!(hit.edge_id.as_ref(), Some(edge));
    }
    store.item_release_retained(&retained).await.unwrap();
    store.close().await.unwrap();
}

async fn explain_first_related(
    store: &Store,
    key: &ItemSpaceKey,
    point: &ItemReadPoint,
    request: &ItemFirstRelatedRequest,
) -> Vec<String> {
    let tx = store.item_query_snapshot().await.unwrap();
    let input = QuerySource::resolve(&tx, key, point).await.unwrap();
    assert_eq!(input.version(), &request.expected);
    let scope = ItemSelectionScope {
        selection: ItemSelection::Query {
            query: ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemPredicate::Ids {
                    ids: request.unit_ids.clone(),
                },
                order: vec![],
            },
        },
        groups: vec![],
        unit_predicate: ItemPredicate::default(),
        generation: "first-related".into(),
    };
    let steps = validate::steps(&request.steps).unwrap();
    let mut plan = plan::Plan::new(&input, key, &scope).unwrap();
    plan.add_steps(&steps).unwrap();
    plan.admit(&tx, key, &input).await.unwrap();
    let query = select(&input, key, &plan, &steps).unwrap();
    let (sql, values) = ExplainStatement::new()
        .statement(query)
        .query_plan()
        .build(SqliteQueryBuilder);
    let rows = tx
        .query_all_raw(Statement::from_sql_and_values(
            DbBackend::Sqlite,
            sql,
            values.0,
        ))
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    rows.iter()
        .map(|row| row.try_get("", "detail").unwrap())
        .collect()
}

#[tokio::test]
async fn incoming_creator_first_related_seeks_child_edges_before_target_uuid() {
    let (store, key, _, request) = fixture().await;
    let details = explain_first_related(&store, &key, &ItemReadPoint::Current, &request).await;
    let edge_pos = details
        .iter()
        .position(|line| {
            line.starts_with("SEARCH related_e0 ")
                && line.contains("weft_item_parents")
                && ["space_id=?", "child_key=?", "relation_id=?"]
                    .iter()
                    .all(|term| line.contains(term))
        })
        .unwrap_or_else(|| panic!("missing child-bound incoming edge search: {details:#?}"));
    // Inspect the witness itself, not the outer LEFT JOIN that hydrates its target.
    assert!(
        details[edge_pos + 1..]
            .iter()
            .any(|line| line.starts_with("SEARCH related_t0 ") && line.contains("rowid=?")),
        "expected a target local-key point lookup after the incoming edge: {details:#?}"
    );
    store.close().await.unwrap();
}

#[tokio::test]
async fn retained_first_related_seeks_both_edge_arms_by_child() {
    let (store, key, made, request) = fixture().await;
    let retained = store
        .item_retain_current(&key, &uuid::Uuid::now_v7().to_string())
        .await
        .unwrap();
    let change = store
        .item_mutate(
            &key,
            "unlink-candidate",
            None,
            &[ItemMutation::Unlink {
                edge_id: made.created_edges["a1"].clone(),
            }],
        )
        .await
        .unwrap();
    assert_ne!(ItemReadVersion::from(&change.state), request.expected);
    let details = explain_first_related(
        &store,
        &key,
        &ItemReadPoint::Retained(retained.clone()),
        &request,
    )
    .await;
    for cte in ["MATERIALIZE related_step_0", "MATERIALIZE related_winners"] {
        assert!(details.iter().any(|line| line == cte), "{details:#?}");
    }
    for index in ["weft_item_parents", "weft_item_edge_history_query_1"] {
        assert!(
            details
                .iter()
                .any(|line| line.starts_with("SEARCH related_e0 ")
                    && line.split_whitespace().any(|word| word == index)
                    && line.contains("child_key=?")),
            "missing child-bound {index} search: {details:#?}"
        );
    }
    // Check both physical Item inputs. A lookup on the final bounded LEFT JOIN alone
    // would not catch an earlier scan/materialization of every target in the space.
    for history in [false, true] {
        assert!(
            details.iter().any(|line| {
                line.starts_with("SEARCH target ")
                    && line.contains("space_id=?")
                    && line.contains("item_id=?")
                    && !line.contains("LEFT-JOIN")
                    && if history {
                        line.contains("weft_item_history_")
                    } else {
                        line.split_whitespace()
                            .any(|word| matches!(word, "weft_item_natural" | "weft_item_visible"))
                    }
            }),
            "missing target UUID lookup (history={history}): {details:#?}"
        );
    }
    for alias in ["chosen", "target"] {
        assert!(
            !details
                .iter()
                .any(|line| line.split_whitespace().take(2).eq(["MATERIALIZE", alias])),
            "global {alias} materialization: {details:#?}"
        );
    }
    store.item_release_retained(&retained).await.unwrap();
    store.close().await.unwrap();
}
