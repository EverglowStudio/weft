//! Candidate adapter: organization Items and independently persisted body documents.
//! The baseline adapter is archived with its executable, not retained here.
mod storage;
mod sync;

#[cfg(feature = "postgres")]
pub use storage::initialize_empty_pg;
pub use storage::{footprint, journal};
pub use sync::{Cursor, sync_active, sync_organization};
pub use weft_core::items::{
    ItemList as DirectoryPage, ItemSpaceKey as Space, ItemSummary as Summary,
};
pub use weft_core::{client::Client, service::Owner};

use super::{Result, protocol, require};
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use weft_core::items::*;

pub const ADAPTER_ID: &str = "candidate_independent_item_body";

#[derive(Clone)]
pub struct NodeSpec {
    pub name: String,
    pub document: bool,
}

pub struct Created {
    pub nodes: BTreeMap<String, String>,
    pub edges: BTreeMap<String, String>,
}

#[derive(Serialize)]
pub struct Written {
    pub sequence: u64,
    pub head: u64,
}

pub struct BodyEdit(EditItemBody);

#[derive(Serialize)]
pub struct SqlItem {
    pub summary: Summary,
    pub properties: ItemProperties,
    /// Exact bytes of the body returned by item_get; not SQLite physical IO.
    pub returned_body_bytes: usize,
}

pub fn capabilities() -> Value {
    json!({
        "adapter": ADAPTER_ID, "reference_revision": protocol::BASELINE,
        "organization_contains_all_bodies": false, "independent_body_sync": true,
        "body_get": "item_body_get SQL projection", "body_edit": "EditItemBody(expected_version=None)",
        "organization_cache_key": "(ItemSpaceKey, shard UUID)", "organization_cache_entry_limit": MAX_ITEM_CACHE_DOCS,
        "organization_cache_budget_bytes": MAX_ITEM_CACHE_BYTES,
        "cache_key": "ItemBodyKey", "cache_entry_limit": 8,
        "cache_budget_bytes": 4 * MAX_ITEM_BODY_HISTORY_BYTES,
        "cache_operation_budget": 2 * MAX_ITEM_BODY_OPERATIONS,
        "cache_charge": "encoded body history budget plus a separate operation-count budget; policy accounting, not measured memory",
        "cache_hit_miss_counters": null,
        "cache_trace_interpretation": "nine distinct BodyKeys exceed the eight-entry LRU when eligible; actual eviction correctness belongs to storage tests, no invented hit/miss counters",
        "checkpoint_interval_batches": 32,
        "sql_item_get_includes_body": false, "raw_page_and_import": "ItemService organization and Body* methods over real authenticated loopback HTTP Connect"
    })
}

fn accepted(value: ItemMutationResult) -> Result<Written> {
    require(
        value.receipt.durable
            && value.receipt.applied
            && !value.receipt.duplicate
            && value.state.pending == 0
            && value.receipt.sequence == value.state.head,
        "body/organization write was not a fresh durable applied batch",
    )?;
    Ok(Written {
        sequence: value.receipt.sequence,
        head: value.state.head,
    })
}

pub async fn create(
    client: &Client,
    space: &Space,
    parent: Option<&str>,
    nodes: &[NodeSpec],
    command: String,
) -> Result<Created> {
    let mut mutations = Vec::with_capacity(nodes.len() * 2);
    for node in nodes {
        mutations.push(ItemMutation::Create {
            temp_id: node.name.clone(),
            kind: if node.document {
                ItemContentKind::Text
            } else {
                ItemContentKind::Metadata
            },
            types: if node.document {
                vec!["weft:document".into()]
            } else {
                vec![DIRECTORY_TYPE.into()]
            },
            title: node.name.clone(),
            properties: BTreeMap::new(),
            file: None,
        });
        if let Some(parent) = parent {
            mutations.push(ItemMutation::Link {
                relation: DIRECTORY_RELATION.into(),
                types: Vec::new(),
                name: node.name.clone(),
                temp_id: node.name.clone(),
                parent: ItemRef::Id(parent.into()),
                child: ItemRef::Temp(node.name.clone()),
                properties: BTreeMap::new(),
                order: ItemOrderTarget::End,
            });
        }
    }
    let result = client
        .item_apply(ApplyItems {
            space: space.clone(),
            command_id: command,
            expected_version: None,
            mutations,
        })
        .await?;
    require(
        result.created_items.len() == nodes.len()
            && result.created_edges.len() == if parent.is_some() { nodes.len() } else { 0 },
        "wrong created IDs",
    )?;
    let created = Created {
        nodes: result.created_items.clone(),
        edges: result.created_edges.clone(),
    };
    accepted(result)?;
    Ok(created)
}

pub fn prepare_edit(space: &Space, item_id: &str, command: String, text: String) -> BodyEdit {
    BodyEdit(EditItemBody {
        key: ItemBodyKey {
            space: space.clone(),
            item_id: item_id.into(),
        },
        command_id: command,
        expected_version: None,
        text,
    })
}

pub async fn edit(client: &Client, request: BodyEdit) -> Result<Written> {
    let result = client.item_body_edit(request.0).await?;
    require(
        result.receipt.durable
            && result.receipt.applied
            && !result.receipt.duplicate
            && result.snapshot.state.pending == 0
            && result.snapshot.state.availability == ItemBodyAvailability::Ready
            && result.receipt.sequence == result.snapshot.state.head,
        "body write was not a fresh durable applied batch",
    )?;
    Ok(Written {
        sequence: result.receipt.sequence,
        head: result.snapshot.state.head,
    })
}

pub async fn body_get(client: &Client, space: &Space, item_id: &str) -> Result<String> {
    let snapshot = client
        .item_body_get(ItemBodyKey {
            space: space.clone(),
            item_id: item_id.into(),
        })
        .await?;
    require(
        snapshot.state.key.space == *space
            && snapshot.state.key.item_id == item_id
            && snapshot.state.availability == ItemBodyAvailability::Ready
            && snapshot.state.pending == 0,
        "document body is not ready or has the wrong identity",
    )?;
    snapshot
        .text
        .ok_or_else(|| "ready document body missing text".into())
}

pub async fn sql_get(client: &Client, space: &Space, item_id: &str) -> Result<SqlItem> {
    let item = client
        .item_get(GetItem {
            space: space.clone(),
            item_id: item_id.into(),
        })
        .await?;
    require(
        item.body_ref.as_deref() == Some(item_id),
        "document body reference differs",
    )?;
    Ok(SqlItem {
        summary: item.summary,
        properties: item.properties,
        returned_body_bytes: 0,
    })
}

pub async fn children(
    client: &Client,
    space: &Space,
    parent: &str,
    after: String,
) -> Result<DirectoryPage> {
    Ok(client
        .item_children(ListItems {
            space: space.clone(),
            item_id: Some(parent.into()),
            after,
            limit: protocol::DIRECTORY_PAGE,
        })
        .await?)
}

pub async fn reorder_first(
    client: &Client,
    space: &Space,
    edge: &str,
    command: &str,
) -> Result<Written> {
    accepted(
        client
            .item_apply(ApplyItems {
                space: space.clone(),
                command_id: command.into(),
                expected_version: None,
                mutations: vec![ItemMutation::ReorderEdge {
                    edge_id: edge.into(),
                    order: ItemOrderTarget::Start,
                }],
            })
            .await?,
    )
}

pub async fn verify_counts(client: &Client, space: &Space, nodes: usize) -> Result<()> {
    let state = client.item_state(space.clone()).await?;
    require(
        state.item_count == nodes as u64
            && state.edge_count == nodes as u64 - 1
            && state.pending == 0,
        "wrong organization counts or pending batches",
    )
}

pub async fn verify_empty(client: &Client, space: &Space) -> Result<()> {
    let state = client.item_state(space.clone()).await?;
    require(
        state.head == 0
            && state.item_count == 0
            && state.edge_count == 0
            && state.pending == 0
            && state.applied_version.is_empty(),
        "sync destination was not empty",
    )
}

pub fn verify_summary(summary: &Summary, title: &str, document: bool) -> Result<()> {
    require(
        summary.title == title
            && summary.alive
            && summary.file.is_none()
            && summary.kind
                == if document {
                    ItemContentKind::Text
                } else {
                    ItemContentKind::Metadata
                }
            && if document {
                summary.types == ["weft:document"]
            } else {
                summary.types == [DIRECTORY_TYPE]
            },
        "unexpected item summary",
    )
}

pub async fn verify_versions(
    source: &Client,
    target: &Client,
    space: &Space,
    active_ids: &[String],
) -> Result<()> {
    let left = source.item_state(space.clone()).await?;
    let right = target.item_state(space.clone()).await?;
    require(
        left.applied_version == right.applied_version
            && left.pending == 0
            && right.pending == 0
            && left.item_count == right.item_count
            && left.edge_count == right.edge_count,
        "organization replicas did not causally converge",
    )?;
    for id in active_ids {
        let key = ItemBodyKey {
            space: space.clone(),
            item_id: id.clone(),
        };
        let a = source.item_body_get(key.clone()).await?;
        let b = target.item_body_get(key.clone()).await?;
        require(
            a.state.key == key
                && b.state.key == key
                && a.state.availability == ItemBodyAvailability::Ready
                && b.state.availability == ItemBodyAvailability::Ready
                && a.state.applied_version == b.state.applied_version
                && a.state.pending == 0
                && b.state.pending == 0
                && a.text == b.text,
            "active body replicas did not causally converge",
        )?;
    }
    Ok(())
}
