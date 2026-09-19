use crate::{
    Error, Placement, Result,
    crdt::{self, Candidate},
    crdt_error,
    entities::{entry, item},
    types::*,
};
use sea_orm::{
    ColumnTrait, ConnectionTrait, EntityTrait, IntoActiveModel, QueryFilter, sea_query::OnConflict,
};
use std::collections::{BTreeMap, BTreeSet};

pub(crate) struct Projection {
    pub items: Vec<item::Model>,
    pub entries: Vec<entry::Model>,
}

pub(crate) fn read(candidate: &Candidate) -> Result<Projection> {
    let graph = candidate.graph();
    let nodes = graph.node_records();
    let edges = graph.edge_records();
    let mut result = Projection {
        items: Vec::new(),
        entries: Vec::new(),
    };
    let mut public_ids = BTreeSet::new();
    match candidate.kind {
        ShardKind::Items => {
            if nodes.len() > SHARD_RECORDS || !edges.is_empty() {
                return Err(Error::Budget("canonical shard records"));
            }
            for node in nodes {
                let meta = graph.node_meta(node.id).map_err(crdt_error)?;
                let id = crdt::text(&meta, "id")?;
                public_id(&id)?;
                if !public_ids.insert(id.clone()) {
                    return Err(Error::Conflict(id));
                }
                let input_key = crdt::text(&meta, "input_key")?;
                key(&input_key)?;
                let kind = crdt::text(&meta, "kind")?;
                let title = crdt::text(&meta, "title")?;
                let properties = crdt::text(&meta, "properties")?;
                if !matches!(kind.as_str(), "folder" | "file" | "document") || title.contains('\0')
                {
                    return Err(Error::Invalid("item metadata".into()));
                }
                if title.len() > 1024 || properties.len() > 8192 {
                    return Err(Error::Budget("item metadata"));
                }
                let _: serde_json::Value = serde_json::from_str(&properties)?;
                let created_by = crdt::text(&meta, "created_by")?;
                public_id(&created_by)?;
                result.items.push(item::Model {
                    id,
                    input_key,
                    doc_id: candidate.id.clone(),
                    native_id: node.id.to_string(),
                    created_by,
                    kind,
                    title,
                    properties,
                    alive: node.alive,
                });
            }
        }
        ShardKind::Entries => {
            if edges.len() > SHARD_RECORDS || nodes.len() != 2 * edges.len() {
                return Err(Error::Budget("association shard records"));
            }
            let mut used = BTreeSet::new();
            for edge in edges {
                if !used.insert(edge.source) || !used.insert(edge.target) {
                    return Err(Error::Invalid("shared association endpoint".into()));
                }
                let meta = graph.edge_meta(edge.id).map_err(crdt_error)?;
                let anchor = graph.node_meta(edge.source).map_err(crdt_error)?;
                let reference = graph.node_meta(edge.target).map_err(crdt_error)?;
                let id = crdt::text(&meta, "id")?;
                let child_id = crdt::text(&reference, "id")?;
                public_id(&id)?;
                public_id(&child_id)?;
                if !public_ids.insert(id.clone()) {
                    return Err(Error::Conflict(id));
                }
                if crdt::text(&anchor, "role")? != "entry_anchor"
                    || crdt::text(&reference, "role")? != "item_ref"
                    || crdt::text(&anchor, "id")? != id
                {
                    return Err(Error::Invalid("association endpoint metadata".into()));
                }
                if !graph.node_record(edge.source).is_some_and(|n| n.alive)
                    || !graph.node_record(edge.target).is_some_and(|n| n.alive)
                {
                    return Err(Error::Invalid(
                        "association endpoints must stay alive".into(),
                    ));
                }
                let placement: Placement = serde_json::from_str(&crdt::text(&meta, "placement")?)?;
                public_id(&placement.parent_id)?;
                position(&placement.position)?;
                let entry_name = crdt::text(&meta, "name")?;
                if name(&entry_name)? != entry_name {
                    return Err(Error::Invalid("non-NFC entry name".into()));
                }
                let input_key = crdt::text(&meta, "input_key")?;
                key(&input_key)?;
                let created_by = crdt::text(&meta, "created_by")?;
                public_id(&created_by)?;
                result.entries.push(entry::Model {
                    id,
                    input_key,
                    doc_id: candidate.id.clone(),
                    native_id: edge.id.to_string(),
                    anchor_id: edge.source.to_string(),
                    reference_id: edge.target.to_string(),
                    created_by,
                    parent_id: placement.parent_id,
                    child_id,
                    name: entry_name,
                    position: placement.position,
                    alive: edge.alive,
                });
            }
        }
    }
    Ok(result)
}

pub(crate) async fn persist(db: &impl ConnectionTrait, projection: Projection) -> Result<()> {
    for batch in projection.items.chunks(64) {
        let existing: BTreeMap<_, _> = item::Entity::find()
            .filter(item::Column::Id.is_in(batch.iter().map(|m| m.id.clone())))
            .all(db)
            .await?
            .into_iter()
            .map(|m| (m.id.clone(), m))
            .collect();
        for value in batch {
            if let Some(old) = existing.get(&value.id) {
                if old.doc_id != value.doc_id
                    || old.native_id != value.native_id
                    || old.input_key != value.input_key
                    || old.created_by != value.created_by
                    || old.kind != value.kind
                {
                    return Err(Error::Conflict(value.id.clone()));
                }
            }
        }
        item::Entity::insert_many(
            batch
                .iter()
                .cloned()
                .map(IntoActiveModel::into_active_model),
        )
        .on_conflict(
            OnConflict::column(item::Column::Id)
                .update_columns([
                    item::Column::Title,
                    item::Column::Properties,
                    item::Column::Alive,
                ])
                .to_owned(),
        )
        .exec(db)
        .await?;
    }
    for batch in projection.entries.chunks(64) {
        let existing: BTreeMap<_, _> = entry::Entity::find()
            .filter(entry::Column::Id.is_in(batch.iter().map(|m| m.id.clone())))
            .all(db)
            .await?
            .into_iter()
            .map(|m| (m.id.clone(), m))
            .collect();
        for value in batch {
            if let Some(old) = existing.get(&value.id) {
                if old.doc_id != value.doc_id
                    || old.native_id != value.native_id
                    || old.input_key != value.input_key
                    || old.child_id != value.child_id
                    || old.anchor_id != value.anchor_id
                    || old.reference_id != value.reference_id
                    || old.created_by != value.created_by
                {
                    return Err(Error::Conflict(value.id.clone()));
                }
            }
        }
        entry::Entity::insert_many(
            batch
                .iter()
                .cloned()
                .map(IntoActiveModel::into_active_model),
        )
        .on_conflict(
            OnConflict::column(entry::Column::Id)
                .update_columns([
                    entry::Column::ParentId,
                    entry::Column::Position,
                    entry::Column::Name,
                    entry::Column::Alive,
                ])
                .to_owned(),
        )
        .exec(db)
        .await?;
    }
    Ok(())
}
