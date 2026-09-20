//! Protobuf conversion stays in Rust; hosts only transport bytes.
use super::*;
mod body;
mod discovery;
pub use body::*;
pub use discovery::*;
use serde::{Serialize, de::DeserializeOwned};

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
    if encoded.len() > MAX_ITEM_BATCH_BYTES {
        return Err(error(ItemError::Capacity));
    }
    Ok(encoded)
}
fn parse<T: DeserializeOwned>(value: &str) -> Result<T, ConnectError> {
    if value.len() > MAX_ITEM_BATCH_BYTES {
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
    Ok(pb::ApplyRequest {
        space: Some(space(value.space)?).into(),
        command_id: value.command_id,
        has_expected_version: value.expected_version.is_some(),
        expected_version: versions(value.expected_version.unwrap_or_default()),
        mutations_json: json(&value.mutations)?,
        ..Default::default()
    })
}
impl TryFrom<pb::ApplyRequest> for ApplyItems {
    type Error = ConnectError;
    fn try_from(value: pb::ApplyRequest) -> Result<Self, Self::Error> {
        if !value.has_expected_version && !value.expected_version.is_empty() {
            return Err(error(ItemError::InvalidVersion));
        }
        Ok(Self {
            space: value.space.into_option().ok_or_else(missing)?.try_into()?,
            command_id: value.command_id,
            expected_version: value
                .has_expected_version
                .then(|| from_versions(value.expected_version)),
            mutations: parse(&value.mutations_json)?,
        })
    }
}
pub fn page(value: PageItems) -> Result<pb::PageRequest, ConnectError> {
    Ok(pb::PageRequest {
        space: Some(space(value.space)?).into(),
        after: value.after,
        limit: value.limit,
        ..Default::default()
    })
}
impl TryFrom<pb::PageRequest> for PageItems {
    type Error = ConnectError;
    fn try_from(value: pb::PageRequest) -> Result<Self, Self::Error> {
        Ok(Self {
            space: value.space.into_option().ok_or_else(missing)?.try_into()?,
            after: value.after,
            limit: value.limit,
        })
    }
}
pub fn import(value: ImportItems) -> Result<pb::ImportRequest, ConnectError> {
    Ok(pb::ImportRequest {
        schema_version: 2,
        space: Some(space(value.space)?).into(),
        entries: value
            .entries
            .into_iter()
            .map(|v| pb::ImportEntry {
                batch_id: v.batch_id,
                update: v.bytes.into(),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    })
}
impl TryFrom<pb::ImportRequest> for ImportItems {
    type Error = ConnectError;
    fn try_from(value: pb::ImportRequest) -> Result<Self, Self::Error> {
        if value.schema_version != 2 {
            return Err(error(ItemError::Schema));
        }
        if value.entries.len() > MAX_ITEM_IMPORT_BATCHES
            || value.entries.iter().map(|v| v.update.len()).sum::<usize>() > MAX_ITEM_PAGE_BYTES
        {
            return Err(error(ItemError::Capacity));
        }
        Ok(Self {
            space: value.space.into_option().ok_or_else(missing)?.try_into()?,
            entries: value
                .entries
                .into_iter()
                .map(|v| ItemImport {
                    batch_id: v.batch_id,
                    bytes: v.update.to_vec(),
                })
                .collect(),
        })
    }
}

impl TryFrom<ItemSpaceState> for pb::SpaceState {
    type Error = ConnectError;
    fn try_from(value: ItemSpaceState) -> Result<Self, Self::Error> {
        Ok(Self {
            key: Some(space(value.key)?).into(),
            peer_id: value.peer_id,
            head: value.head,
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
        if value.applied_version.len() > MAX_SPACE_PEERS {
            return Err(malformed());
        }
        Ok(Self {
            key: value.key.into_option().ok_or_else(malformed)?.try_into()?,
            peer_id: value.peer_id,
            head: value.head,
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
            ItemKind::Folder => "folder",
            ItemKind::Document => "document",
            ItemKind::Message => "message",
            ItemKind::File => "file",
        }
        .into(),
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
            "folder" => ItemKind::Folder,
            "document" => ItemKind::Document,
            "message" => ItemKind::Message,
            "file" => ItemKind::File,
            _ => return Err(malformed()),
        },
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
        alive: value.alive,
        visible: value.visible,
        properties_json: json(&value.properties)?,
        position: value.position,
        ..Default::default()
    })
}
fn from_edge(value: pb::ItemEdge) -> Result<ItemEdge, ConnectError> {
    if value.position.len() > 8192
        || value.position.len() % 2 != 0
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
        alive: value.alive,
        visible: value.visible,
        properties: parse(&value.properties_json)?,
        position: value.position,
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
        if value.receipts.len() > MAX_ITEM_IMPORT_BATCHES {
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
impl TryFrom<ItemRawPage> for pb::RawPage {
    type Error = ConnectError;
    fn try_from(value: ItemRawPage) -> Result<Self, Self::Error> {
        Ok(Self {
            schema_version: 2,
            state: Some(value.state.try_into()?).into(),
            through: value.through,
            entries: value
                .entries
                .into_iter()
                .map(|v| pb::Batch {
                    sequence: v.sequence,
                    batch_id: v.batch_id,
                    update: v.bytes.into(),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        })
    }
}
impl TryFrom<pb::RawPage> for ItemRawPage {
    type Error = ConnectError;
    fn try_from(value: pb::RawPage) -> Result<Self, Self::Error> {
        if value.schema_version != 2 {
            return Err(malformed());
        }
        if value.entries.len() > MAX_ITEM_IMPORT_BATCHES
            || value.entries.iter().map(|v| v.update.len()).sum::<usize>() > MAX_ITEM_PAGE_BYTES
        {
            return Err(malformed());
        }
        Ok(Self {
            state: value
                .state
                .into_option()
                .ok_or_else(malformed)?
                .try_into()?,
            through: value.through,
            entries: value
                .entries
                .into_iter()
                .map(|v| ItemBatch {
                    sequence: v.sequence,
                    batch_id: v.batch_id,
                    bytes: v.update.to_vec(),
                })
                .collect(),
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn organization_raw_protocol_requires_schema_two() {
        let key = ItemSpaceKey {
            app_id: "platform".into(),
            workspace_id: "wire".into(),
        };
        let encoded = import(ImportItems {
            space: key.clone(),
            entries: vec![],
        })
        .unwrap();
        assert_eq!(encoded.schema_version, 2);
        assert!(ImportItems::try_from(encoded.clone()).is_ok());
        for version in [0, 1, 3] {
            let mut unsupported = encoded.clone();
            unsupported.schema_version = version;
            assert!(ImportItems::try_from(unsupported).is_err());
        }
        let page = pb::RawPage::try_from(ItemRawPage {
            state: ItemSpaceState {
                key,
                peer_id: 7,
                head: 0,
                applied_version: vec![],
                pending: 0,
                item_count: 0,
                edge_count: 0,
            },
            through: 0,
            entries: vec![],
        })
        .unwrap();
        assert_eq!(page.schema_version, 2);
        assert!(ItemRawPage::try_from(page.clone()).is_ok());
        for version in [0, 1, 3] {
            let mut unsupported = page.clone();
            unsupported.schema_version = version;
            assert_eq!(
                ItemRawPage::try_from(unsupported).unwrap_err().code,
                crate::ErrorCode::DataLoss
            );
        }
    }
}
