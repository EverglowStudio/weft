//! Extend the disposable SQLite projection without timing CRDT history creation.
//! The seed has real schema declarations, parents and both date counterexamples.
use super::*;
use crate::items::{
    bulk_insert::owners::{EDGES, EdgeRow, ITEMS, ItemRow},
    entities::item,
    physical_keys::OwnerKey,
    query_source::QuerySource,
};
use sea_orm::{EntityTrait, TransactionTrait};
use std::collections::BTreeMap;
use uuid::Uuid;

pub(super) async fn extend(
    store: &Store,
    key: &ItemSpaceKey,
    range: std::ops::Range<usize>,
    expected: &mut Vec<Expected>,
) -> ItemResult<()> {
    let tx = store.connection().begin().await?;
    let source = QuerySource::resolve(&tx, key).await?;
    let head = source.version().change_head as i64;
    let space = physical_keys::ensure_space(&tx, key).await?;
    let policy = graph_schema::value_indexes(&tx, key, &source).await?;
    let mut indexes = graph_index::Batch::with_policy(&tx, key, policy).await?;
    let parents: BTreeMap<_, _> = item::Entity::find()
        .all(&tx)
        .await?
        .into_iter()
        .filter(|item| item.title.starts_with("parent-"))
        .map(|item| (item.title, (item.item_id, item.local_id)))
        .collect();
    let mut next_item = None;
    let mut next_edge = None;
    for start in range.clone().step_by(128) {
        let mut items = Vec::new();
        let mut links = Vec::new();
        for n in start..(start + 128).min(range.end) {
            let parent = &parents[&format!("parent-{}", n / PER_PARENT)];
            let [unit, file, member, binding] =
                file_member(&physical_keys::uuid_string(&parent.0)?, n);
            let [u, f, m, b] = [1, 2, 3, 4].map(|i| Uuid::from_u128(n as u128 * 4 + i));
            expected.push((n % 2, u.to_string(), b.to_string(), f.to_string()));
            for (id, create) in [(u, unit), (f, file)] {
                let ItemMutation::Create {
                    kind,
                    types,
                    title,
                    properties,
                    file,
                    ..
                } = create
                else {
                    unreachable!()
                };
                let row = ItemRow {
                    item_id: id.into_bytes(),
                    doc_id: "items".into(),
                    created_by: id.to_string(),
                    kind: crdt::kind_name(kind),
                    types_json: serde_json::to_string(&types).unwrap(),
                    alive: true,
                    file,
                    projected_bytes: 0,
                    title,
                    properties_json: serde_json::to_string(&properties).unwrap(),
                    body_ref: None,
                };
                items.push((row, types, properties));
            }
            links.push((parent, m, member, b, binding));
        }
        let keys = ITEMS
            .insert(
                &tx,
                &mut next_item,
                &items,
                |(row, ..)| row.item_id,
                |(row, ..)| row.values(space, head),
            )
            .await?;
        for (&id, (_, types, properties)) in keys.iter().zip(&items) {
            indexes
                .project(OwnerKey::Item(id), false, types, properties)
                .await?;
        }
        let mut edges = Vec::new();
        for (i, (parent, m, member, b, binding)) in links.into_iter().enumerate() {
            let unit = (items[2 * i].0.item_id, keys[2 * i]);
            let file = (items[2 * i + 1].0.item_id, keys[2 * i + 1]);
            let parent = (parent.0.as_slice().try_into().unwrap(), parent.1);
            for (id, from, to, link) in [(m, parent, unit, member), (b, unit, file, binding)] {
                let ItemMutation::Link {
                    properties,
                    name,
                    relation,
                    ..
                } = link
                else {
                    unreachable!()
                };
                let row = EdgeRow {
                    edge_id: id.into_bytes(),
                    doc_id: "entries".into(),
                    created_by: id.to_string(),
                    parent_id: from.0,
                    child_id: to.0,
                    parent_key: from.1,
                    child_key: to.1,
                    types_json: "[]".into(),
                    position: vec![(i % PER_PARENT) as u8, 0x80],
                    alive: true,
                    projected_bytes: 0,
                    name,
                    properties_json: serde_json::to_string(&properties).unwrap(),
                };
                edges.push((row, indexes.name_id(&relation).await?, properties));
            }
        }
        let keys = EDGES
            .insert(
                &tx,
                &mut next_edge,
                &edges,
                |(row, ..)| row.edge_id,
                |(row, relation, _)| row.values(space, head, *relation),
            )
            .await?;
        for (id, (_, _, properties)) in keys.into_iter().zip(&edges) {
            indexes
                .project(OwnerKey::Edge(id), false, &[], properties)
                .await?;
        }
    }
    indexes.flush().await?;
    tx.commit().await?;
    Ok(())
}
