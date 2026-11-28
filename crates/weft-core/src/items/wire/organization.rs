//! Sharded organization wire format; body versions remain native document versions.
use super::*;
use buffa::Message;
use std::{collections::BTreeSet, io};

struct ByteCount {
    bytes: usize,
    limit: usize,
}
impl io::Write for ByteCount {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.limit.saturating_sub(self.bytes) {
            return Err(io::Error::other("organization encoding exceeds its budget"));
        }
        self.bytes += bytes.len();
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn json_fits(value: &impl Serialize, limit: usize) -> bool {
    serde_json::to_writer(ByteCount { bytes: 0, limit }, value).is_ok()
}

/// Count actual JSON (including base64 and escaping) without allocating another page.
fn fits(value: &(impl Message + Serialize)) -> bool {
    value.encoded_len() as usize <= MAX_ITEM_MESSAGE && json_fits(value, MAX_ITEM_MESSAGE)
}

pub(super) fn checked<T: Message + Serialize>(value: T) -> Result<T, ConnectError> {
    if !fits(&value) {
        return Err(error(ItemError::Capacity));
    }
    Ok(value)
}

pub(super) fn valid_epoch(value: &str) -> bool {
    uuid::Uuid::parse_str(value).is_ok_and(|id| id.to_string() == value)
}

pub(super) fn valid_versions(value: &ItemVersion) -> bool {
    value.len() <= MAX_SPACE_PEERS
        && value
            .iter()
            .all(|v| v.counter > 0 && v.counter <= i32::MAX as u32)
        && value.windows(2).all(|v| v[0].peer_id < v[1].peer_id)
}

fn valid_hash(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|v| v.is_ascii_digit() || (b'a'..=b'f').contains(&v))
}

fn validate_manifest(value: &ItemManifest) -> Result<(), ConnectError> {
    let mut docs = BTreeSet::new();
    let mut deps = BTreeSet::new();
    let previous = value
        .base_version
        .iter()
        .find(|v| v.peer_id == value.writer.peer_id)
        .map_or(0, |v| v.counter);
    if value.schema_version != ITEM_ORGANIZATION_SCHEMA_VERSION
        || !valid_epoch(&value.batch_id)
        || !valid_versions(&value.base_version)
        || value.writer.counter != previous.saturating_add(1)
        || value.writer.counter > i32::MAX as u32
        || value.command_digest.len() != 32
        || value.command_outcome.len() > MAX_ITEM_INTENT_OUTCOME_BYTES
        || value.parts.is_empty()
        || value.parts.len() > MAX_ITEM_MANIFEST_PARTS
        || value.dependencies.len() > MAX_ITEM_DEPENDENCIES
        || value
            .dependencies
            .iter()
            .any(|id| !valid_epoch(id) || id == &value.batch_id || !deps.insert(id))
        || value.parts.iter().any(|part| {
            !valid_epoch(&part.doc_id)
                || !docs.insert(&part.doc_id)
                || part.bytes == 0
                || part.bytes as usize > MAX_ITEM_SHARD_BYTES
                || !valid_hash(&part.hash)
        })
        || value.parts.iter().map(|v| v.bytes as usize).sum::<usize>() > MAX_ITEM_ASSEMBLY_BYTES
        || !json_fits(value, MAX_ITEM_MANIFEST_BYTES)
    {
        return Err(error(ItemError::InvalidBatch));
    }
    Ok(())
}

fn validate_chunk(value: &ItemFragmentChunk) -> Result<(), ConnectError> {
    let offset = value.offset as usize;
    let total = value.total_bytes as usize;
    if !valid_epoch(&value.batch_id)
        || !valid_epoch(&value.doc_id)
        || !valid_hash(&value.hash)
        || total == 0
        || total > MAX_ITEM_SHARD_BYTES
        || offset >= total
        || !offset.is_multiple_of(MAX_ITEM_FRAGMENT_CHUNK_BYTES)
        || value.bytes.len() != MAX_ITEM_FRAGMENT_CHUNK_BYTES.min(total - offset)
    {
        return Err(error(ItemError::InvalidBatch));
    }
    Ok(())
}

fn schema(version: u32) -> Result<(), ConnectError> {
    if version != ITEM_ORGANIZATION_SCHEMA_VERSION {
        return Err(malformed());
    }
    Ok(())
}

pub fn page(value: PageItems) -> Result<pb::PageRequest, ConnectError> {
    checked(pb::PageRequest {
        space: Some(space(value.space)?).into(),
        epoch: value.epoch,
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
            epoch: value.epoch,
            after: value.after,
            limit: value.limit,
        })
    }
}

impl TryFrom<ItemManifest> for pb::OrganizationManifest {
    type Error = ConnectError;
    fn try_from(value: ItemManifest) -> Result<Self, Self::Error> {
        validate_manifest(&value)?;
        checked(Self {
            schema_version: value.schema_version,
            space: Some(space(value.space)?).into(),
            batch_id: value.batch_id,
            writer: Some(pb::PeerVersion {
                peer_id: value.writer.peer_id,
                counter: value.writer.counter,
                ..Default::default()
            })
            .into(),
            base_version: versions(value.base_version),
            dependencies: value.dependencies,
            parts: value
                .parts
                .into_iter()
                .map(|v| pb::FragmentMeta {
                    doc_id: v.doc_id,
                    kind: match v.kind {
                        ItemShardKind::Items => "items",
                        ItemShardKind::Entries => "entries",
                    }
                    .into(),
                    allocation_owner: v.allocation_owner,
                    bytes: v.bytes,
                    hash: v.hash,
                    ..Default::default()
                })
                .collect(),
            command_id: value.command_id,
            command_digest: value.command_digest,
            command_outcome: value.command_outcome,
            created_items: created(value.created_items),
            created_edges: created(value.created_edges),
            ..Default::default()
        })
    }
}
impl TryFrom<pb::OrganizationManifest> for ItemManifest {
    type Error = ConnectError;
    fn try_from(value: pb::OrganizationManifest) -> Result<Self, Self::Error> {
        schema(value.schema_version)?;
        let writer = value.writer.into_option().ok_or_else(missing)?;
        let value = Self {
            schema_version: value.schema_version,
            space: value.space.into_option().ok_or_else(missing)?.try_into()?,
            batch_id: value.batch_id,
            writer: ItemPeerVersion {
                peer_id: writer.peer_id,
                counter: writer.counter,
            },
            base_version: from_versions(value.base_version),
            dependencies: value.dependencies,
            parts: value
                .parts
                .into_iter()
                .map(|v| {
                    Ok(ItemFragmentMeta {
                        doc_id: v.doc_id,
                        kind: match v.kind.as_str() {
                            "items" => ItemShardKind::Items,
                            "entries" => ItemShardKind::Entries,
                            _ => return Err(malformed()),
                        },
                        allocation_owner: v.allocation_owner,
                        bytes: v.bytes,
                        hash: v.hash,
                    })
                })
                .collect::<Result<_, ConnectError>>()?,
            command_id: value.command_id,
            command_digest: value.command_digest.to_vec(),
            command_outcome: value.command_outcome,
            created_items: from_created(value.created_items)?,
            created_edges: from_created(value.created_edges)?,
        };
        validate_manifest(&value)?;
        Ok(value)
    }
}

impl TryFrom<ItemFragmentChunk> for pb::FragmentChunk {
    type Error = ConnectError;
    fn try_from(value: ItemFragmentChunk) -> Result<Self, Self::Error> {
        validate_chunk(&value)?;
        checked(Self {
            batch_id: value.batch_id,
            doc_id: value.doc_id,
            offset: value.offset,
            total_bytes: value.total_bytes,
            hash: value.hash,
            data: value.bytes,
            ..Default::default()
        })
    }
}
impl TryFrom<pb::FragmentChunk> for ItemFragmentChunk {
    type Error = ConnectError;
    fn try_from(value: pb::FragmentChunk) -> Result<Self, Self::Error> {
        let value = Self {
            batch_id: value.batch_id,
            doc_id: value.doc_id,
            offset: value.offset,
            total_bytes: value.total_bytes,
            hash: value.hash,
            bytes: value.data.to_vec(),
        };
        validate_chunk(&value)?;
        Ok(value)
    }
}

pub fn manifest_request(value: GetItemManifest) -> Result<pb::ManifestRequest, ConnectError> {
    checked(pb::ManifestRequest {
        space: Some(space(value.space)?).into(),
        batch_id: value.batch_id,
        ..Default::default()
    })
}
impl TryFrom<pb::ManifestRequest> for GetItemManifest {
    type Error = ConnectError;
    fn try_from(value: pb::ManifestRequest) -> Result<Self, Self::Error> {
        Ok(Self {
            space: value.space.into_option().ok_or_else(missing)?.try_into()?,
            batch_id: value.batch_id,
        })
    }
}
impl TryFrom<Option<ItemManifest>> for pb::ManifestResult {
    type Error = ConnectError;
    fn try_from(value: Option<ItemManifest>) -> Result<Self, Self::Error> {
        checked(Self {
            manifest: value.map(TryInto::try_into).transpose()?.into(),
            schema_version: ITEM_ORGANIZATION_SCHEMA_VERSION,
            ..Default::default()
        })
    }
}
impl TryFrom<pb::ManifestResult> for Option<ItemManifest> {
    type Error = ConnectError;
    fn try_from(value: pb::ManifestResult) -> Result<Self, Self::Error> {
        schema(value.schema_version)?;
        value
            .manifest
            .into_option()
            .map(TryInto::try_into)
            .transpose()
    }
}
pub fn fragment_request(value: GetItemFragment) -> Result<pb::FragmentRequest, ConnectError> {
    checked(pb::FragmentRequest {
        space: Some(space(value.space)?).into(),
        batch_id: value.batch_id,
        doc_id: value.doc_id,
        offset: value.offset,
        ..Default::default()
    })
}
impl TryFrom<pb::FragmentRequest> for GetItemFragment {
    type Error = ConnectError;
    fn try_from(value: pb::FragmentRequest) -> Result<Self, Self::Error> {
        Ok(Self {
            space: value.space.into_option().ok_or_else(missing)?.try_into()?,
            batch_id: value.batch_id,
            doc_id: value.doc_id,
            offset: value.offset,
        })
    }
}
impl TryFrom<Option<ItemFragmentChunk>> for pb::FragmentResult {
    type Error = ConnectError;
    fn try_from(value: Option<ItemFragmentChunk>) -> Result<Self, Self::Error> {
        checked(Self {
            chunk: value.map(TryInto::try_into).transpose()?.into(),
            schema_version: ITEM_ORGANIZATION_SCHEMA_VERSION,
            ..Default::default()
        })
    }
}
impl TryFrom<pb::FragmentResult> for Option<ItemFragmentChunk> {
    type Error = ConnectError;
    fn try_from(value: pb::FragmentResult) -> Result<Self, Self::Error> {
        schema(value.schema_version)?;
        value.chunk.into_option().map(TryInto::try_into).transpose()
    }
}

pub fn receive_manifest(
    value: ReceiveItemManifest,
) -> Result<pb::ReceiveManifestRequest, ConnectError> {
    checked(pb::ReceiveManifestRequest {
        space: Some(space(value.space)?).into(),
        manifest: Some(value.manifest.try_into()?).into(),
        schema_version: ITEM_ORGANIZATION_SCHEMA_VERSION,
        ..Default::default()
    })
}
impl TryFrom<pb::ReceiveManifestRequest> for ReceiveItemManifest {
    type Error = ConnectError;
    fn try_from(value: pb::ReceiveManifestRequest) -> Result<Self, Self::Error> {
        schema(value.schema_version)?;
        Ok(Self {
            space: value.space.into_option().ok_or_else(missing)?.try_into()?,
            manifest: value
                .manifest
                .into_option()
                .ok_or_else(missing)?
                .try_into()?,
        })
    }
}
pub fn receive_fragment(
    value: ReceiveItemFragment,
) -> Result<pb::ReceiveFragmentRequest, ConnectError> {
    checked(pb::ReceiveFragmentRequest {
        space: Some(space(value.space)?).into(),
        chunk: Some(value.chunk.try_into()?).into(),
        schema_version: ITEM_ORGANIZATION_SCHEMA_VERSION,
        ..Default::default()
    })
}
impl TryFrom<pb::ReceiveFragmentRequest> for ReceiveItemFragment {
    type Error = ConnectError;
    fn try_from(value: pb::ReceiveFragmentRequest) -> Result<Self, Self::Error> {
        schema(value.schema_version)?;
        Ok(Self {
            space: value.space.into_option().ok_or_else(missing)?.try_into()?,
            chunk: value.chunk.into_option().ok_or_else(missing)?.try_into()?,
        })
    }
}
impl TryFrom<ItemFragmentReceipt> for pb::FragmentReceipt {
    type Error = ConnectError;
    fn try_from(value: ItemFragmentReceipt) -> Result<Self, Self::Error> {
        checked(Self {
            state: Some(value.state.try_into()?).into(),
            batch_id: value.batch_id,
            doc_id: value.doc_id,
            offset: value.offset,
            durable: value.durable,
            duplicate: value.duplicate,
            operation: value.operation.map(receipt).into(),
            ..Default::default()
        })
    }
}
impl TryFrom<pb::FragmentReceipt> for ItemFragmentReceipt {
    type Error = ConnectError;
    fn try_from(value: pb::FragmentReceipt) -> Result<Self, Self::Error> {
        Ok(Self {
            state: value
                .state
                .into_option()
                .ok_or_else(malformed)?
                .try_into()?,
            batch_id: value.batch_id,
            doc_id: value.doc_id,
            offset: value.offset,
            durable: value.durable,
            duplicate: value.duplicate,
            operation: value.operation.into_option().map(from_receipt),
        })
    }
}

impl TryFrom<ItemRawPage> for pb::RawPage {
    type Error = ConnectError;
    fn try_from(value: ItemRawPage) -> Result<Self, Self::Error> {
        if value.entries.len() > MAX_ITEM_PAGE as usize {
            return Err(malformed());
        }
        let has_more = value.has_more;
        let mut page = Self {
            state: Some(value.state.try_into()?).into(),
            through: value.through,
            // Reserve the non-default truncation flag while counting entries.
            has_more: true,
            schema_version: ITEM_ORGANIZATION_SCHEMA_VERSION,
            ..Default::default()
        };
        for entry in value.entries {
            page.entries.push(pb::Batch {
                sequence: entry.sequence,
                batch_id: entry.batch_id,
                manifest: Some(entry.manifest.try_into()?).into(),
                ..Default::default()
            });
            if !fits(&page) {
                page.entries.pop();
                page.through = page
                    .entries
                    .last()
                    .ok_or_else(|| error(ItemError::Capacity))?
                    .sequence;
                page.has_more = true;
                return checked(page);
            }
        }
        page.has_more = has_more;
        checked(page)
    }
}
impl TryFrom<pb::RawPage> for ItemRawPage {
    type Error = ConnectError;
    fn try_from(value: pb::RawPage) -> Result<Self, Self::Error> {
        schema(value.schema_version)?;
        if value.entries.len() > MAX_ITEM_PAGE as usize || !fits(&value) {
            return Err(malformed());
        }
        Ok(Self {
            state: value
                .state
                .into_option()
                .ok_or_else(malformed)?
                .try_into()?,
            through: value.through,
            has_more: value.has_more,
            entries: value
                .entries
                .into_iter()
                .map(|v| {
                    Ok(ItemBatch {
                        sequence: v.sequence,
                        batch_id: v.batch_id,
                        manifest: v.manifest.into_option().ok_or_else(malformed)?.try_into()?,
                    })
                })
                .collect::<Result<_, ConnectError>>()?,
        })
    }
}

pub fn pending_request(value: PendingItems) -> Result<pb::PendingRequest, ConnectError> {
    checked(pb::PendingRequest {
        space: Some(space(value.space)?).into(),
        after: value.after,
        limit: value.limit,
        ..Default::default()
    })
}
impl TryFrom<pb::PendingRequest> for PendingItems {
    type Error = ConnectError;
    fn try_from(value: pb::PendingRequest) -> Result<Self, Self::Error> {
        Ok(Self {
            space: value.space.into_option().ok_or_else(missing)?.try_into()?,
            after: value.after,
            limit: value.limit,
        })
    }
}
impl TryFrom<ItemPendingPage> for pb::PendingPage {
    type Error = ConnectError;
    fn try_from(value: ItemPendingPage) -> Result<Self, Self::Error> {
        if value.entries.len() > MAX_ITEM_PAGE as usize {
            return Err(malformed());
        }
        let has_more = value.has_more;
        let mut page = Self {
            through: value.through,
            has_more: true,
            ..Default::default()
        };
        for v in value.entries {
            page.entries.push(pb::PendingOperation {
                batch_id: v.batch_id,
                missing_manifest: v.missing_manifest,
                durable: v.durable,
                missing_fragments: v
                    .missing_fragments
                    .into_iter()
                    .map(|v| pb::MissingFragment {
                        doc_id: v.doc_id,
                        offsets: v.offsets,
                        ..Default::default()
                    })
                    .collect(),
                missing_dependencies: v.missing_dependencies,
                missing_version: versions(v.missing_version),
                ..Default::default()
            });
            if !fits(&page) {
                page.entries.pop();
                page.through = page
                    .entries
                    .last()
                    .ok_or_else(|| error(ItemError::Capacity))?
                    .batch_id
                    .clone();
                page.has_more = true;
                return checked(page);
            }
        }
        page.has_more = has_more;
        checked(page)
    }
}
impl TryFrom<pb::PendingPage> for ItemPendingPage {
    type Error = ConnectError;
    fn try_from(value: pb::PendingPage) -> Result<Self, Self::Error> {
        if value.entries.len() > MAX_ITEM_PAGE as usize || !fits(&value) {
            return Err(malformed());
        }
        let entries = value
            .entries
            .into_iter()
            .map(|v| {
                let version = from_versions(v.missing_version);
                if !valid_epoch(&v.batch_id)
                    || !valid_versions(&version)
                    || v.missing_dependencies.len() > MAX_ITEM_DEPENDENCIES
                    || v.missing_dependencies.iter().any(|id| !valid_epoch(id))
                    || v.missing_fragments.len() > MAX_ITEM_MANIFEST_PARTS
                    || v.missing_fragments.iter().any(|part| {
                        !valid_epoch(&part.doc_id)
                            || part.offsets.len()
                                > MAX_ITEM_SHARD_BYTES / MAX_ITEM_FRAGMENT_CHUNK_BYTES
                            || part.offsets.iter().any(|v| {
                                *v as usize >= MAX_ITEM_SHARD_BYTES
                                    || !(*v as usize).is_multiple_of(MAX_ITEM_FRAGMENT_CHUNK_BYTES)
                            })
                    })
                {
                    return Err(malformed());
                }
                Ok(ItemPendingOperation {
                    batch_id: v.batch_id,
                    missing_manifest: v.missing_manifest,
                    durable: v.durable,
                    missing_dependencies: v.missing_dependencies,
                    missing_version: version,
                    missing_fragments: v
                        .missing_fragments
                        .into_iter()
                        .map(|v| ItemMissingFragment {
                            doc_id: v.doc_id,
                            offsets: v.offsets,
                        })
                        .collect(),
                })
            })
            .collect::<Result<_, ConnectError>>()?;
        Ok(Self {
            entries,
            through: value.through,
            has_more: value.has_more,
        })
    }
}

pub fn recover_request(value: RecoverItems) -> Result<pb::RecoverRequest, ConnectError> {
    checked(pb::RecoverRequest {
        space: Some(space(value.space)?).into(),
        limit: value.limit,
        ..Default::default()
    })
}
impl TryFrom<pb::RecoverRequest> for RecoverItems {
    type Error = ConnectError;
    fn try_from(value: pb::RecoverRequest) -> Result<Self, Self::Error> {
        Ok(Self {
            space: value.space.into_option().ok_or_else(missing)?.try_into()?,
            limit: value.limit,
        })
    }
}
impl TryFrom<ItemChangePage> for pb::ChangePage {
    type Error = ConnectError;
    fn try_from(value: ItemChangePage) -> Result<Self, Self::Error> {
        checked(Self {
            state: Some(value.state.try_into()?).into(),
            through: value.through,
            has_more: value.has_more,
            entries: value
                .entries
                .into_iter()
                .map(|v| pb::AppliedChange {
                    sequence: v.sequence,
                    batch_id: v.batch_id,
                    doc_ids: v.doc_ids,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        })
    }
}
impl TryFrom<pb::ChangePage> for ItemChangePage {
    type Error = ConnectError;
    fn try_from(value: pb::ChangePage) -> Result<Self, Self::Error> {
        if value.entries.len() > MAX_ITEM_PAGE as usize
            || value.entries.iter().any(|v| {
                !valid_epoch(&v.batch_id)
                    || v.doc_ids.len() > MAX_ITEM_MANIFEST_PARTS
                    || v.doc_ids.iter().any(|id| !valid_epoch(id))
            })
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
            has_more: value.has_more,
            entries: value
                .entries
                .into_iter()
                .map(|v| ItemAppliedChange {
                    sequence: v.sequence,
                    batch_id: v.batch_id,
                    doc_ids: v.doc_ids,
                })
                .collect(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn noop_command_receipt_preserves_zero_sequence_over_protobuf_and_json() {
        let state = ItemSpaceState {
            key: ItemSpaceKey {
                app_id: "platform".into(),
                workspace_id: "noop".into(),
            },
            epoch: uuid::Uuid::now_v7().to_string(),
            peer_id: 7,
            head: 1,
            change_head: 1,
            applied_version: vec![ItemPeerVersion {
                peer_id: 7,
                counter: 1,
            }],
            pending: 0,
            item_count: 3,
            edge_count: 1,
        };
        let batch_id = uuid::Uuid::now_v7().to_string();
        for duplicate in [false, true] {
            let result = ItemMutationResult {
                state: state.clone(),
                receipt: ItemBatchReceipt {
                    batch_id: batch_id.clone(),
                    durable: true,
                    applied: true,
                    duplicate,
                    sequence: 0,
                },
                created_items: Default::default(),
                created_edges: Default::default(),
            };
            let wire = pb::MutationResult::try_from(result.clone()).unwrap();
            let proto = pb::MutationResult::decode_from_slice(&wire.encode_to_vec()).unwrap();
            assert_eq!(ItemMutationResult::try_from(proto).unwrap(), result);
            let json: pb::MutationResult =
                serde_json::from_slice(&serde_json::to_vec(&wire).unwrap()).unwrap();
            assert_eq!(ItemMutationResult::try_from(json).unwrap(), result);
        }
    }

    #[test]
    fn json_base64_budget_is_checked_separately_from_protobuf() {
        let value = pb::FragmentChunk {
            data: vec![255; MAX_ITEM_MESSAGE * 3 / 4],
            ..Default::default()
        };
        assert!((value.encoded_len() as usize) < MAX_ITEM_MESSAGE);
        assert!(serde_json::to_vec(&value).unwrap().len() > MAX_ITEM_MESSAGE);
        assert_eq!(
            checked(value).unwrap_err().code,
            crate::ErrorCode::ResourceExhausted
        );
    }

    #[test]
    fn chunk_alignment_remainder_and_eight_megabyte_ceiling_are_explicit() {
        let mut chunk = ItemFragmentChunk {
            batch_id: uuid::Uuid::now_v7().to_string(),
            doc_id: uuid::Uuid::now_v7().to_string(),
            offset: (MAX_ITEM_SHARD_BYTES - MAX_ITEM_FRAGMENT_CHUNK_BYTES) as u32,
            total_bytes: MAX_ITEM_SHARD_BYTES as u32,
            hash: "a".repeat(64),
            bytes: vec![0; MAX_ITEM_FRAGMENT_CHUNK_BYTES],
        };
        let wire = pb::FragmentChunk::try_from(chunk.clone()).unwrap();
        assert_eq!(ItemFragmentChunk::try_from(wire).unwrap(), chunk);
        chunk.total_bytes += 1;
        assert!(pb::FragmentChunk::try_from(chunk.clone()).is_err());
        chunk.total_bytes -= 1;
        chunk.offset -= 1;
        assert!(pb::FragmentChunk::try_from(chunk.clone()).is_err());
        chunk.offset = 0;
        chunk.total_bytes = 17;
        chunk.bytes = vec![0; 17];
        assert!(pb::FragmentChunk::try_from(chunk.clone()).is_ok());
        chunk.bytes.pop();
        assert!(pb::FragmentChunk::try_from(chunk).is_err());
    }

    #[test]
    fn obsolete_organization_wire_schema_is_rejected() {
        for schema_version in 0..ITEM_ORGANIZATION_SCHEMA_VERSION {
            assert!(
                Option::<ItemManifest>::try_from(pb::ManifestResult {
                    schema_version,
                    ..Default::default()
                })
                .is_err(),
                "ManifestResult accepted obsolete organization schema {schema_version}"
            );
            assert!(
                ItemRawPage::try_from(pb::RawPage {
                    schema_version,
                    ..Default::default()
                })
                .is_err(),
                "RawPage accepted obsolete organization schema {schema_version}"
            );
            assert!(
                ReceiveItemManifest::try_from(pb::ReceiveManifestRequest {
                    schema_version,
                    ..Default::default()
                })
                .is_err(),
                "ReceiveManifestRequest accepted obsolete organization schema {schema_version}"
            );
        }
        assert!(
            Option::<ItemManifest>::try_from(pb::ManifestResult {
                schema_version: ITEM_ORGANIZATION_SCHEMA_VERSION,
                ..Default::default()
            })
            .unwrap()
            .is_none()
        );
    }

    #[test]
    fn organization_prefixes_are_sorted_positive_operation_counts() {
        assert!(valid_versions(&vec![]));
        assert!(valid_versions(&vec![
            ItemPeerVersion {
                peer_id: 1,
                counter: 1
            },
            ItemPeerVersion {
                peer_id: 2,
                counter: 3
            }
        ]));
        for version in [
            vec![ItemPeerVersion {
                peer_id: 1,
                counter: 0,
            }],
            vec![ItemPeerVersion {
                peer_id: 1,
                counter: i32::MAX as u32 + 1,
            }],
            vec![
                ItemPeerVersion {
                    peer_id: 1,
                    counter: 1,
                },
                ItemPeerVersion {
                    peer_id: 1,
                    counter: 2,
                },
            ],
        ] {
            assert!(!valid_versions(&version));
        }
    }
}
