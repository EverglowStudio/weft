use super::*;
use std::collections::BTreeSet;

async fn edges(
    store: &Store,
    key: &ItemSpaceKey,
    endpoint: &str,
    relation: &str,
    outgoing: bool,
) -> Vec<ItemEdge> {
    let query = ItemQuery {
        scope: if outgoing {
            ItemQueryScope::Children {
                parent: endpoint.into(),
                relation: relation.into(),
            }
        } else {
            ItemQueryScope::Parents {
                child: endpoint.into(),
                relation: relation.into(),
            }
        },
        predicate: ItemPredicate::Filter {
            filter: ItemFilter::default(),
        },
        order: vec![],
    };
    let mut cursor = String::new();
    let mut result = vec![];
    loop {
        let page = store
            .item_query(key, &query, &cursor, MAX_ITEM_PAGE)
            .await
            .unwrap();
        result.extend(page.entries.into_iter().map(|entry| entry.edge.unwrap()));
        assert!(
            result.len() <= 132,
            "incident-edge pagination must terminate"
        );
        if !page.has_more {
            return result;
        }
        assert_ne!(page.through, cursor);
        cursor = page.through;
    }
}

async fn reject(store: &Store, key: &ItemSpaceKey, command: &str, mutation: ItemMutation) {
    let before = store.item_state(key).await.unwrap();
    assert_eq!(
        store.item_mutate(key, command, None, &[mutation]).await,
        Err(ItemError::SchemaViolation),
        "{command}"
    );
    assert_eq!(store.item_state(key).await.unwrap(), before, "{command}");
}

pub(super) async fn contract(store: &Store, key: &ItemSpaceKey) {
    let types = ["node", "tail-source", "tail-target"];
    let made = mutate(
        store,
        key,
        "seed-endpoint",
        &[
            schema(
                "wide",
                RELATION_SCHEMA_TYPE,
                json!({"name":"wide","source_types":["node"],"target_types":["node"],"cardinality":"many"}),
            ),
            create("hub", &types, json!({})),
            create("peer", &types, json!({})),
            create("untyped", &[], json!({})),
        ],
    )
    .await;
    let hub = &made.created_items["hub"];
    let peer = &made.created_items["peer"];
    let remote = Store::open("sqlite::memory:").await.unwrap();
    let tied = Store::open("sqlite::memory:").await.unwrap();
    item_support::forward(store, &remote, key).await;
    item_support::forward(store, &tied, key).await;
    // This branch has no edges yet, so removing the endpoint types is legal.
    let removals: Vec<_> = types
        .iter()
        .map(|type_id| ItemMutation::RemoveType {
            item: ItemRef::Id(hub.clone()),
            type_id: (*type_id).into(),
        })
        .collect();
    mutate(&remote, key, "offline-endpoint-types", &removals).await;

    // Equal-size concurrent append batches allocate equal positions through
    // the public API. Parallel assertions keep the fixture to two endpoints.
    let per_branch = MAX_ITEM_PAGE as usize / 2 + 1;
    let mut all_ids = BTreeSet::new();
    let mut tombstones = vec![];
    for (branch, source) in [("local", store), ("tied", &tied)] {
        let mut links = vec![];
        for i in 0..per_branch {
            links.push(link(&format!("out-{i}"), hub, peer, "wide"));
            links.push(link(&format!("in-{i}"), peer, hub, "wide"));
        }
        let linked = mutate(source, key, &format!("{branch}-edges"), &links).await;
        all_ids.extend(linked.created_edges.values().cloned());
        if branch == "local" {
            tombstones.extend(["out", "in"].map(|direction| {
                linked.created_edges[&format!("{direction}-{}", per_branch - 1)].clone()
            }));
        }
    }
    item_support::forward(&tied, store, key).await;
    tied.close().await.unwrap();
    // Register this relation only after wide has been used: its dictionary
    // key follows every wide row, independent of generated schema UUIDs.
    let late = mutate(
        store,
        key,
        "later-relation-and-tombstones",
        &[
            schema(
                "tail",
                RELATION_SCHEMA_TYPE,
                json!({"name":"tail","source_types":["tail-source"],"target_types":["tail-target"],"cardinality":"many"}),
            ),
            link("wide-loop", hub, hub, "wide"),
            link("tail-out", hub, peer, "tail"),
            link("tail-in", peer, hub, "tail"),
            link("tail-loop", hub, hub, "tail"),
            ItemMutation::Unlink {
                edge_id: tombstones[0].clone(),
            },
            ItemMutation::Unlink {
                edge_id: tombstones[1].clone(),
            },
        ],
    )
    .await;
    all_ids.extend(late.created_edges.values().cloned());
    for id in &tombstones {
        assert!(all_ids.remove(id));
    }
    let mut facts = vec![];
    let mut expected = vec![];
    let mut visible_ids = BTreeSet::new();
    for (relation, schema_id) in [
        ("wide", &made.created_items["wide"]),
        ("tail", &late.created_items["tail"]),
    ] {
        for outgoing in [true, false] {
            let rows = edges(store, key, hub, relation, outgoing).await;
            assert_eq!(rows.len(), if relation == "wide" { 130 } else { 2 });
            if relation == "wide" && outgoing {
                // One tombstone sorts before live rows. The 127th/128th live
                // rows straddle the internal 128-row page with identical keys
                // up to position; the UUID tie-breaker must retain both.
                assert_eq!(rows[126].position, rows[127].position);
                assert_ne!(rows[126].id, rows[127].id);
            }
            for edge in &rows {
                assert!(edge.alive && edge.visible);
                visible_ids.insert(edge.id.clone());
                expected.push(ItemSchemaIssue {
                    subject: ItemGraphRef::Edge(edge.id.clone()),
                    schema_id: schema_id.clone(),
                    code: if outgoing {
                        ItemSchemaIssueCode::SourceTypes
                    } else {
                        ItemSchemaIssueCode::TargetTypes
                    },
                });
            }
            facts.push((relation, outgoing, rows));
        }
    }
    assert_eq!(visible_ids, all_ids);
    assert_eq!(visible_ids.len(), 262);
    expected.sort_by_key(|issue| {
        let ItemGraphRef::Edge(id) = &issue.subject else {
            unreachable!()
        };
        (id.clone(), issue.schema_id.clone(), issue.code)
    });
    assert_eq!(expected.len(), 264); // Both self-loops have source AND target issues.
    assert!(
        issues_with_limit(store, key, MAX_ITEM_PAGE)
            .await
            .is_empty()
    );

    let original_hub = store.item_get(key, hub).await.unwrap();
    for (command, mutation) in [
        (
            "bad-new-out",
            link("bad-out", hub, &made.created_items["untyped"], "wide"),
        ),
        (
            "bad-new-in",
            link("bad-in", &made.created_items["untyped"], hub, "wide"),
        ),
        // Only tail depends on these types, beyond the first page in BOTH
        // directions. Rejecting a wide edge on page one cannot pass this test.
        (
            "bad-later-source",
            ItemMutation::RemoveType {
                item: ItemRef::Id(hub.clone()),
                type_id: "tail-source".into(),
            },
        ),
        (
            "bad-later-target",
            ItemMutation::RemoveType {
                item: ItemRef::Id(hub.clone()),
                type_id: "tail-target".into(),
            },
        ),
    ] {
        reject(store, key, command, mutation).await;
        assert_eq!(store.item_get(key, hub).await.unwrap(), original_hub);
        assert!(
            issues_with_limit(store, key, MAX_ITEM_PAGE)
                .await
                .is_empty()
        );
    }

    item_support::forward(&remote, store, key).await;
    assert_eq!(store.item_state(key).await.unwrap().pending, 0);
    assert_eq!(issues_with_limit(store, key, MAX_ITEM_PAGE).await, expected);
    for (relation, outgoing, rows) in &facts {
        assert_eq!(edges(store, key, hub, relation, *outgoing).await, *rows);
    }
    for (i, id) in tombstones.iter().enumerate() {
        reject(
            store,
            key,
            &format!("bad-restore-edge-{i}"),
            ItemMutation::RestoreEdge {
                edge_id: id.clone(),
            },
        )
        .await;
    }
    assert_eq!(issues_with_limit(store, key, MAX_ITEM_PAGE).await, expected);
    mutate(
        store,
        key,
        "hide-endpoint",
        &[ItemMutation::Delete {
            item: ItemRef::Id(hub.clone()),
        }],
    )
    .await;
    assert!(
        issues_with_limit(store, key, MAX_ITEM_PAGE)
            .await
            .is_empty()
    );
    for (relation, outgoing, _) in &facts {
        assert!(edges(store, key, hub, relation, *outgoing).await.is_empty());
    }
    reject(
        store,
        key,
        "bad-restore-endpoint",
        ItemMutation::Restore {
            item: ItemRef::Id(hub.clone()),
        },
    )
    .await;
    assert!(
        !store
            .item_get(key, hub)
            .await
            .unwrap()
            .unwrap()
            .summary
            .alive
    );
    assert!(
        issues_with_limit(store, key, MAX_ITEM_PAGE)
            .await
            .is_empty()
    );
    let mut repair: Vec<_> = types
        .iter()
        .map(|type_id| ItemMutation::AddType {
            item: ItemRef::Id(hub.clone()),
            type_id: (*type_id).into(),
        })
        .collect();
    repair.push(ItemMutation::Restore {
        item: ItemRef::Id(hub.clone()),
    });
    mutate(store, key, "repair-and-restore-endpoint", &repair).await;
    assert!(
        issues_with_limit(store, key, MAX_ITEM_PAGE)
            .await
            .is_empty()
    );
    assert_eq!(store.item_get(key, hub).await.unwrap(), original_hub);
    for (relation, outgoing, rows) in &facts {
        assert_eq!(edges(store, key, hub, relation, *outgoing).await, *rows);
    }
    remote.close().await.unwrap();
}

#[tokio::test]
async fn paged_endpoint_relations_reject_local_changes_and_reconcile_remote_conflicts() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    contract(&store, &space()).await;
    store.close().await.unwrap();
}
