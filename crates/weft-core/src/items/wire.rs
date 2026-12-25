//! Protobuf conversion stays in Rust; hosts only transport bytes.
use super::*;
mod body;
mod change_summary;
mod date;
mod discovery;
mod graph;
mod organization;
mod property_reads;
mod query_page;
mod selection;
mod source_path;
pub use body::*;
pub use change_summary::*;
pub use date::*;
pub use discovery::*;
pub use graph::*;
pub use organization::*;
pub use property_reads::*;
pub use query_page::*;
pub use selection::*;
use serde::{Serialize, de::DeserializeOwned};
pub use source_path::*;

impl TryFrom<LocalFileState> for pb::LocalFileState {
    type Error = ConnectError;
    fn try_from(value: LocalFileState) -> Result<Self, Self::Error> {
        Ok(Self {
            item_id: value.item_id,
            hash: value.hash,
            source_pairing_id: value.source_pairing_id,
            selected: value.selected,
            status: match value.status {
                LocalFileStatus::Missing => "missing",
                LocalFileStatus::Downloading => "downloading",
                LocalFileStatus::Ready => "ready",
                LocalFileStatus::Failed => "failed",
            }
            .into(),
            verified_bytes: value.verified_bytes,
            ..Default::default()
        })
    }
}
impl TryFrom<pb::LocalFileState> for LocalFileState {
    type Error = ConnectError;
    fn try_from(value: pb::LocalFileState) -> Result<Self, Self::Error> {
        let status = match value.status.as_str() {
            "missing" => LocalFileStatus::Missing,
            "downloading" => LocalFileStatus::Downloading,
            "ready" => LocalFileStatus::Ready,
            "failed" => LocalFileStatus::Failed,
            _ => return Err(malformed()),
        };
        if value.verified_bytes > MAX_ITEM_FILE_BYTES {
            return Err(malformed());
        }
        Ok(Self {
            item_id: value.item_id,
            hash: value.hash,
            source_pairing_id: value.source_pairing_id,
            selected: value.selected,
            status,
            verified_bytes: value.verified_bytes,
        })
    }
}

fn missing() -> ConnectError {
    ConnectError::invalid_argument("required Item field is missing")
}
fn malformed() -> ConnectError {
    ConnectError::data_loss("invalid Item response")
}
fn json<T: Serialize>(value: &T) -> Result<String, ConnectError> {
    let encoded = serde_json::to_string(value)
        .map_err(|_| ConnectError::invalid_argument("invalid Item JSON"))?;
    if encoded.len() > MAX_ITEM_PAGE_BYTES {
        return Err(error(ItemError::Capacity));
    }
    Ok(encoded)
}
fn parse<T: DeserializeOwned>(value: &str) -> Result<T, ConnectError> {
    if value.len() > MAX_ITEM_PAGE_BYTES {
        return Err(error(ItemError::Capacity));
    }
    serde_json::from_str(value).map_err(|_| ConnectError::invalid_argument("invalid Item JSON"))
}
fn versions(value: ItemVersion) -> Vec<pb::PeerVersion> {
    value
        .into_iter()
        .map(|v| pb::PeerVersion {
            peer_id: v.peer_id,
            counter: v.counter,
            ..Default::default()
        })
        .collect()
}
fn from_versions(value: Vec<pb::PeerVersion>) -> ItemVersion {
    value
        .into_iter()
        .map(|v| ItemPeerVersion {
            peer_id: v.peer_id,
            counter: v.counter,
        })
        .collect()
}
pub fn space(value: ItemSpaceKey) -> Result<pb::ItemSpaceKey, ConnectError> {
    Ok(pb::ItemSpaceKey {
        app_id: value.app_id,
        workspace_id: value.workspace_id,
        ..Default::default()
    })
}
impl TryFrom<pb::ItemSpaceKey> for ItemSpaceKey {
    type Error = ConnectError;
    fn try_from(value: pb::ItemSpaceKey) -> Result<Self, Self::Error> {
        Ok(Self {
            app_id: value.app_id,
            workspace_id: value.workspace_id,
        })
    }
}
pub fn get(value: GetItem) -> Result<pb::ItemKey, ConnectError> {
    Ok(pb::ItemKey {
        space: Some(space(value.space)?).into(),
        id: value.item_id,
        ..Default::default()
    })
}
impl TryFrom<pb::ItemKey> for GetItem {
    type Error = ConnectError;
    fn try_from(value: pb::ItemKey) -> Result<Self, Self::Error> {
        Ok(Self {
            space: value.space.into_option().ok_or_else(missing)?.try_into()?,
            item_id: value.id,
        })
    }
}
pub fn children_window(value: ChildrenWindow) -> Result<pb::ChildrenWindowRequest, ConnectError> {
    use pb::children_window_request::Anchor;
    let anchor = match value.anchor {
        ItemChildrenAnchor::Root { item_id } => Anchor::RootItemId(item_id),
        ItemChildrenAnchor::Entry {
            parent_id,
            entry_id,
        } => Anchor::Entry(Box::new(pb::ChildrenWindowEntry {
            parent_id,
            entry_id,
            ..Default::default()
        })),
    };
    Ok(pb::ChildrenWindowRequest {
        space: Some(space(value.space)?).into(),
        anchor: Some(anchor),
        limit: value.limit,
        ..Default::default()
    })
}
impl TryFrom<pb::ChildrenWindowRequest> for ChildrenWindow {
    type Error = ConnectError;
    fn try_from(value: pb::ChildrenWindowRequest) -> Result<Self, Self::Error> {
        use pb::children_window_request::Anchor;
        let anchor = match value.anchor.ok_or_else(missing)? {
            Anchor::RootItemId(item_id) => ItemChildrenAnchor::Root { item_id },
            Anchor::Entry(entry) => ItemChildrenAnchor::Entry {
                parent_id: entry.parent_id,
                entry_id: entry.entry_id,
            },
        };
        Ok(Self {
            space: value.space.into_option().ok_or_else(missing)?.try_into()?,
            anchor,
            limit: value.limit,
        })
    }
}
pub fn list(value: ListItems) -> Result<pb::ListRequest, ConnectError> {
    Ok(pb::ListRequest {
        space: Some(space(value.space)?).into(),
        item_id: value.item_id.unwrap_or_default(),
        after: value.after,
        limit: value.limit,
        ..Default::default()
    })
}
impl TryFrom<pb::ListRequest> for ListItems {
    type Error = ConnectError;
    fn try_from(value: pb::ListRequest) -> Result<Self, Self::Error> {
        Ok(Self {
            space: value.space.into_option().ok_or_else(missing)?.try_into()?,
            item_id: (!value.item_id.is_empty()).then_some(value.item_id),
            after: value.after,
            limit: value.limit,
        })
    }
}
pub fn apply(value: ApplyItems) -> Result<pb::ApplyRequest, ConnectError> {
    encode_apply(value, None, Vec::new())
}
pub fn apply_intent(value: ApplyItemIntent) -> Result<pb::ApplyRequest, ConnectError> {
    encode_apply(value.command, Some(value.intent), value.outcome)
}
fn encode_apply(
    value: ApplyItems,
    intent: Option<ItemCommandIntent>,
    outcome: Vec<u8>,
) -> Result<pb::ApplyRequest, ConnectError> {
    if outcome.len() > MAX_ITEM_INTENT_OUTCOME_BYTES {
        return Err(error(ItemError::Capacity));
    }
    let mutations_json =
        serde_json::to_string(&value.mutations).map_err(|_| error(ItemError::InvalidMutation))?;
    if mutations_json.len() > MAX_ITEM_COMMAND_BYTES {
        return Err(error(ItemError::Capacity));
    }
    organization::checked(pb::ApplyRequest {
        space: Some(space(value.space)?).into(),
        command_id: value.command_id,
        has_expected_version: value.expected_version.is_some(),
        expected_version: versions(value.expected_version.unwrap_or_default()),
        mutations_json,
        intent: intent.map(Into::into).into(),
        outcome,
        ..Default::default()
    })
}
impl TryFrom<pb::ApplyRequest> for ApplyItems {
    type Error = ConnectError;
    fn try_from(value: pb::ApplyRequest) -> Result<Self, Self::Error> {
        if value.intent.is_set() || !value.outcome.is_empty() {
            return Err(error(ItemError::InvalidMutation));
        }
        if !value.has_expected_version && !value.expected_version.is_empty() {
            return Err(error(ItemError::InvalidVersion));
        }
        if value.mutations_json.len() > MAX_ITEM_COMMAND_BYTES {
            return Err(error(ItemError::Capacity));
        }
        Ok(Self {
            space: value.space.into_option().ok_or_else(missing)?.try_into()?,
            command_id: value.command_id,
            expected_version: value
                .has_expected_version
                .then(|| from_versions(value.expected_version)),
            mutations: serde_json::from_str(&value.mutations_json)
                .map_err(|_| error(ItemError::InvalidMutation))?,
        })
    }
}
impl From<ItemCommandIntent> for pb::CommandIntent {
    fn from(value: ItemCommandIntent) -> Self {
        Self {
            operation: value.operation,
            content_digest: value.content_digest.to_vec(),
            ..Default::default()
        }
    }
}
impl TryFrom<pb::CommandIntent> for ItemCommandIntent {
    type Error = ConnectError;
    fn try_from(value: pb::CommandIntent) -> Result<Self, Self::Error> {
        Ok(Self {
            operation: value.operation,
            content_digest: value
                .content_digest
                .try_into()
                .map_err(|_| error(ItemError::InvalidMutation))?,
        })
    }
}
impl TryFrom<pb::ApplyRequest> for ApplyItemIntent {
    type Error = ConnectError;
    fn try_from(mut value: pb::ApplyRequest) -> Result<Self, Self::Error> {
        if value.outcome.len() > MAX_ITEM_INTENT_OUTCOME_BYTES {
            return Err(error(ItemError::Capacity));
        }
        Ok(Self {
            intent: value.intent.take().ok_or_else(missing)?.try_into()?,
            outcome: std::mem::take(&mut value.outcome),
            command: value.try_into()?,
        })
    }
}
pub fn replay_intent(value: QueryItemIntent) -> Result<pb::ReplayIntentRequest, ConnectError> {
    organization::checked(pb::ReplayIntentRequest {
        space: Some(space(value.space)?).into(),
        command_id: value.command_id,
        intent: Some(value.intent.into()).into(),
        ..Default::default()
    })
}
impl TryFrom<pb::ReplayIntentRequest> for QueryItemIntent {
    type Error = ConnectError;
    fn try_from(value: pb::ReplayIntentRequest) -> Result<Self, Self::Error> {
        Ok(Self {
            space: value.space.into_option().ok_or_else(missing)?.try_into()?,
            command_id: value.command_id,
            intent: value.intent.into_option().ok_or_else(missing)?.try_into()?,
        })
    }
}
impl TryFrom<ItemSpaceState> for pb::SpaceState {
    type Error = ConnectError;
    fn try_from(value: ItemSpaceState) -> Result<Self, Self::Error> {
        Ok(Self {
            key: Some(space(value.key)?).into(),
            peer_id: value.peer_id,
            epoch: value.epoch,
            head: value.head,
            change_head: value.change_head,
            applied_version: versions(value.applied_version),
            pending: value.pending,
            item_count: value.item_count,
            edge_count: value.edge_count,
            ..Default::default()
        })
    }
}
impl TryFrom<pb::SpaceState> for ItemSpaceState {
    type Error = ConnectError;
    fn try_from(value: pb::SpaceState) -> Result<Self, Self::Error> {
        if !organization::valid_epoch(&value.epoch)
            || !organization::valid_versions(&from_versions(value.applied_version.clone()))
        {
            return Err(malformed());
        }
        Ok(Self {
            key: value.key.into_option().ok_or_else(malformed)?.try_into()?,
            peer_id: value.peer_id,
            epoch: value.epoch,
            head: value.head,
            change_head: value.change_head,
            applied_version: from_versions(value.applied_version),
            pending: value.pending,
            item_count: value.item_count,
            edge_count: value.edge_count,
        })
    }
}
fn file(value: ItemFile) -> pb::ItemFile {
    pb::ItemFile {
        hash: value.hash,
        size: value.size,
        media_type: value.media_type,
        ..Default::default()
    }
}
fn from_file(value: pb::ItemFile) -> ItemFile {
    ItemFile {
        hash: value.hash,
        size: value.size,
        media_type: value.media_type,
    }
}
fn summary(value: ItemSummary) -> pb::ItemSummary {
    pb::ItemSummary {
        id: value.id,
        kind: match value.kind {
            ItemContentKind::Metadata => "metadata",
            ItemContentKind::Text => "text",
            ItemContentKind::Structured => "structured",
            ItemContentKind::File => "file",
        }
        .into(),
        types: value.types,
        title: value.title,
        file: value.file.map(file).into(),
        alive: value.alive,
        ..Default::default()
    }
}
fn from_summary(value: pb::ItemSummary) -> Result<ItemSummary, ConnectError> {
    Ok(ItemSummary {
        id: value.id,
        kind: match value.kind.as_str() {
            "metadata" => ItemContentKind::Metadata,
            "text" => ItemContentKind::Text,
            "structured" => ItemContentKind::Structured,
            "file" => ItemContentKind::File,
            _ => return Err(malformed()),
        },
        types: value.types,
        title: value.title,
        file: value.file.into_option().map(from_file),
        alive: value.alive,
    })
}
impl TryFrom<Item> for pb::Item {
    type Error = ConnectError;
    fn try_from(value: Item) -> Result<Self, Self::Error> {
        Ok(Self {
            summary: Some(summary(value.summary)).into(),
            properties_json: json(&value.properties)?,
            body_ref: value.body_ref,
            ..Default::default()
        })
    }
}
impl TryFrom<pb::Item> for Item {
    type Error = ConnectError;
    fn try_from(value: pb::Item) -> Result<Self, Self::Error> {
        Ok(Self {
            summary: from_summary(value.summary.into_option().ok_or_else(malformed)?)?,
            properties: parse(&value.properties_json)?,
            body_ref: value.body_ref,
        })
    }
}
fn edge(value: ItemEdge) -> Result<pb::ItemEdge, ConnectError> {
    Ok(pb::ItemEdge {
        id: value.id,
        parent: value.parent,
        child: value.child,
        relation: value.relation,
        types: value.types,
        alive: value.alive,
        visible: value.visible,
        properties_json: json(&value.properties)?,
        position: value.position,
        name: value.name,
        ..Default::default()
    })
}
fn from_edge(value: pb::ItemEdge) -> Result<ItemEdge, ConnectError> {
    if value.relation.is_empty()
        || value.position.len() > MAX_ITEM_POSITION_BYTES * 2
        || !value.position.len().is_multiple_of(2)
        || !value.position.ends_with("80")
        || !value
            .position
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'A'..=b'F').contains(&b))
    {
        return Err(malformed());
    }
    Ok(ItemEdge {
        id: value.id,
        parent: value.parent,
        child: value.child,
        relation: value.relation,
        types: value.types,
        alive: value.alive,
        visible: value.visible,
        properties: parse(&value.properties_json)?,
        position: value.position,
        name: value.name,
    })
}
impl TryFrom<ItemList> for pb::ItemList {
    type Error = ConnectError;
    fn try_from(value: ItemList) -> Result<Self, Self::Error> {
        Ok(Self {
            entries: value
                .entries
                .into_iter()
                .map(|v| {
                    Ok(pb::ItemEntry {
                        item: Some(summary(v.item)).into(),
                        edge: v.edge.map(edge).transpose()?.into(),
                        ..Default::default()
                    })
                })
                .collect::<Result<_, ConnectError>>()?,
            through: value.through,
            has_more: value.has_more,
            ..Default::default()
        })
    }
}
impl TryFrom<pb::ItemList> for ItemList {
    type Error = ConnectError;
    fn try_from(value: pb::ItemList) -> Result<Self, Self::Error> {
        if value.entries.len() > MAX_ITEM_PAGE as usize {
            return Err(malformed());
        }
        Ok(Self {
            entries: value
                .entries
                .into_iter()
                .map(|v| {
                    Ok(ItemEntry {
                        item: from_summary(v.item.into_option().ok_or_else(malformed)?)?,
                        edge: v.edge.into_option().map(from_edge).transpose()?,
                    })
                })
                .collect::<Result<_, ConnectError>>()?,
            through: value.through,
            has_more: value.has_more,
        })
    }
}
fn receipt(value: ItemBatchReceipt) -> pb::BatchReceipt {
    pb::BatchReceipt {
        durable: value.durable,
        applied: value.applied,
        duplicate: value.duplicate,
        batch_id: value.batch_id,
        sequence: value.sequence,
        ..Default::default()
    }
}
fn from_receipt(value: pb::BatchReceipt) -> ItemBatchReceipt {
    ItemBatchReceipt {
        durable: value.durable,
        applied: value.applied,
        duplicate: value.duplicate,
        batch_id: value.batch_id,
        sequence: value.sequence,
    }
}
fn created(value: std::collections::BTreeMap<String, String>) -> Vec<pb::CreatedId> {
    value
        .into_iter()
        .map(|(temp_id, id)| pb::CreatedId {
            temp_id,
            id,
            ..Default::default()
        })
        .collect()
}
fn from_created(
    value: Vec<pb::CreatedId>,
) -> Result<std::collections::BTreeMap<String, String>, ConnectError> {
    if value.len() > MAX_ITEM_MUTATIONS {
        return Err(malformed());
    }
    let count = value.len();
    let result: std::collections::BTreeMap<_, _> =
        value.into_iter().map(|v| (v.temp_id, v.id)).collect();
    if result.len() != count {
        return Err(malformed());
    }
    Ok(result)
}
impl TryFrom<ItemMutationResult> for pb::MutationResult {
    type Error = ConnectError;
    fn try_from(value: ItemMutationResult) -> Result<Self, Self::Error> {
        Ok(Self {
            state: Some(value.state.try_into()?).into(),
            receipt: Some(receipt(value.receipt)).into(),
            created_items: created(value.created_items),
            created_edges: created(value.created_edges),
            ..Default::default()
        })
    }
}
impl TryFrom<pb::MutationResult> for ItemMutationResult {
    type Error = ConnectError;
    fn try_from(value: pb::MutationResult) -> Result<Self, Self::Error> {
        if value.intent_outcome.is_some() {
            return Err(malformed());
        }
        Ok(Self {
            state: value
                .state
                .into_option()
                .ok_or_else(malformed)?
                .try_into()?,
            receipt: from_receipt(value.receipt.into_option().ok_or_else(malformed)?),
            created_items: from_created(value.created_items)?,
            created_edges: from_created(value.created_edges)?,
        })
    }
}
impl TryFrom<ItemIntentResult> for pb::MutationResult {
    type Error = ConnectError;
    fn try_from(value: ItemIntentResult) -> Result<Self, Self::Error> {
        let mut result = Self::try_from(value.mutation)?;
        result.intent_outcome = Some(value.outcome);
        organization::checked(result)
    }
}
impl TryFrom<pb::MutationResult> for ItemIntentResult {
    type Error = ConnectError;
    fn try_from(mut value: pb::MutationResult) -> Result<Self, Self::Error> {
        let outcome = value.intent_outcome.take().ok_or_else(malformed)?;
        if outcome.len() > MAX_ITEM_INTENT_OUTCOME_BYTES {
            return Err(malformed());
        }
        Ok(Self {
            mutation: value.try_into()?,
            outcome,
        })
    }
}
impl TryFrom<Option<ItemIntentResult>> for pb::ReplayIntentResult {
    type Error = ConnectError;
    fn try_from(value: Option<ItemIntentResult>) -> Result<Self, Self::Error> {
        organization::checked(Self {
            result: value.map(TryInto::try_into).transpose()?.into(),
            ..Default::default()
        })
    }
}
impl TryFrom<pb::ReplayIntentResult> for Option<ItemIntentResult> {
    type Error = ConnectError;
    fn try_from(value: pb::ReplayIntentResult) -> Result<Self, Self::Error> {
        value
            .result
            .into_option()
            .map(TryInto::try_into)
            .transpose()
    }
}
impl TryFrom<ItemImportResult> for pb::ImportResult {
    type Error = ConnectError;
    fn try_from(value: ItemImportResult) -> Result<Self, Self::Error> {
        Ok(Self {
            state: Some(value.state.try_into()?).into(),
            receipts: value.receipts.into_iter().map(receipt).collect(),
            ..Default::default()
        })
    }
}
impl TryFrom<pb::ImportResult> for ItemImportResult {
    type Error = ConnectError;
    fn try_from(value: pb::ImportResult) -> Result<Self, Self::Error> {
        if value.receipts.len() != 1 {
            return Err(malformed());
        }
        Ok(Self {
            state: value
                .state
                .into_option()
                .ok_or_else(malformed)?
                .try_into()?,
            receipts: value.receipts.into_iter().map(from_receipt).collect(),
        })
    }
}
impl TryFrom<ItemSnapshot> for pb::ItemSnapshot {
    type Error = ConnectError;
    fn try_from(value: ItemSnapshot) -> Result<Self, Self::Error> {
        Ok(Self {
            item: Some(value.item.try_into()?).into(),
            state: Some(value.state.try_into()?).into(),
            ..Default::default()
        })
    }
}
impl TryFrom<pb::ItemSnapshot> for ItemSnapshot {
    type Error = ConnectError;
    fn try_from(value: pb::ItemSnapshot) -> Result<Self, Self::Error> {
        Ok(Self {
            item: value.item.into_option().ok_or_else(malformed)?.try_into()?,
            state: value
                .state
                .into_option()
                .ok_or_else(malformed)?
                .try_into()?,
        })
    }
}
