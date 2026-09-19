//! Body context is carried by every raw batch, including pending deltas.
use super::*;

pub fn body_mutate(value: MutateItemBody) -> Result<pb::BodyMutateRequest, ConnectError> {
    ItemBodyMutation::validate_batch(&value.mutations).map_err(error)?;
    Ok(pb::BodyMutateRequest {
        key: Some(body_key(value.key)?).into(),
        command_id: value.command_id,
        has_expected_version: value.expected_version.is_some(),
        expected_version: versions(value.expected_version.unwrap_or_default()),
        mutations_json: serde_json::to_string(&value.mutations).map_err(|_| missing())?,
        ..Default::default()
    })
}
impl TryFrom<pb::BodyMutateRequest> for MutateItemBody {
    type Error = ConnectError;
    fn try_from(value: pb::BodyMutateRequest) -> Result<Self, Self::Error> {
        if !value.has_expected_version && !value.expected_version.is_empty() {
            return Err(error(ItemError::InvalidVersion));
        }
        if value.mutations_json.len() > MAX_ITEM_BODY_PROJECTION_BYTES {
            return Err(error(ItemError::Capacity));
        }
        let mutations = serde_json::from_str::<Vec<ItemBodyMutation>>(&value.mutations_json)
            .map_err(|_| error(ItemError::InvalidMutation))?;
        ItemBodyMutation::validate_batch(&mutations).map_err(error)?;
        Ok(Self {
            key: value.key.into_option().ok_or_else(missing)?.try_into()?,
            command_id: value.command_id,
            expected_version: value
                .has_expected_version
                .then(|| from_versions(value.expected_version)),
            mutations,
        })
    }
}

pub fn body_key(value: ItemBodyKey) -> Result<pb::BodyKey, ConnectError> {
    Ok(pb::BodyKey {
        space: Some(space(value.space)?).into(),
        item_id: value.item_id,
        ..Default::default()
    })
}
impl TryFrom<pb::BodyKey> for ItemBodyKey {
    type Error = ConnectError;
    fn try_from(value: pb::BodyKey) -> Result<Self, Self::Error> {
        Ok(Self {
            space: value.space.into_option().ok_or_else(missing)?.try_into()?,
            item_id: value.item_id,
        })
    }
}
pub fn body_edit(value: EditItemBody) -> Result<pb::BodyEditRequest, ConnectError> {
    Ok(pb::BodyEditRequest {
        key: Some(body_key(value.key)?).into(),
        command_id: value.command_id,
        has_expected_version: value.expected_version.is_some(),
        expected_version: versions(value.expected_version.unwrap_or_default()),
        text: value.text,
        ..Default::default()
    })
}
impl TryFrom<pb::BodyEditRequest> for EditItemBody {
    type Error = ConnectError;
    fn try_from(value: pb::BodyEditRequest) -> Result<Self, Self::Error> {
        if !value.has_expected_version && !value.expected_version.is_empty() {
            return Err(error(ItemError::InvalidVersion));
        }
        Ok(Self {
            key: value.key.into_option().ok_or_else(missing)?.try_into()?,
            command_id: value.command_id,
            expected_version: value
                .has_expected_version
                .then(|| from_versions(value.expected_version)),
            text: value.text,
        })
    }
}
pub fn body_select(value: SelectItemBody) -> Result<pb::BodySelectRequest, ConnectError> {
    Ok(pb::BodySelectRequest {
        key: Some(body_key(value.key)?).into(),
        selected: value.selected,
        ..Default::default()
    })
}
impl TryFrom<pb::BodySelectRequest> for SelectItemBody {
    type Error = ConnectError;
    fn try_from(value: pb::BodySelectRequest) -> Result<Self, Self::Error> {
        Ok(Self {
            key: value.key.into_option().ok_or_else(missing)?.try_into()?,
            selected: value.selected,
        })
    }
}
pub fn body_page(value: PageItemBody) -> Result<pb::BodyPageRequest, ConnectError> {
    Ok(pb::BodyPageRequest {
        key: Some(body_key(value.key)?).into(),
        after: value.after,
        limit: value.limit,
        ..Default::default()
    })
}
impl TryFrom<pb::BodyPageRequest> for PageItemBody {
    type Error = ConnectError;
    fn try_from(value: pb::BodyPageRequest) -> Result<Self, Self::Error> {
        Ok(Self {
            key: value.key.into_option().ok_or_else(missing)?.try_into()?,
            after: value.after,
            limit: value.limit,
        })
    }
}
pub fn body_list(value: ListItemBodies) -> Result<pb::BodyListRequest, ConnectError> {
    Ok(pb::BodyListRequest {
        space: Some(space(value.space)?).into(),
        after: value.after,
        limit: value.limit,
        ..Default::default()
    })
}
impl TryFrom<pb::BodyListRequest> for ListItemBodies {
    type Error = ConnectError;
    fn try_from(value: pb::BodyListRequest) -> Result<Self, Self::Error> {
        Ok(Self {
            space: value.space.into_option().ok_or_else(missing)?.try_into()?,
            after: value.after,
            limit: value.limit,
        })
    }
}
pub fn body_import(value: ImportItemBody) -> Result<pb::BodyImportRequest, ConnectError> {
    Ok(pb::BodyImportRequest {
        key: Some(body_key(value.key)?).into(),
        entries: value
            .entries
            .into_iter()
            .map(|entry| {
                Ok(pb::BodyImportEntry {
                    key: Some(body_key(entry.key)?).into(),
                    schema_version: entry.schema_version,
                    batch_id: entry.batch_id,
                    update: entry.bytes.into(),
                    ..Default::default()
                })
            })
            .collect::<Result<_, ConnectError>>()?,
        ..Default::default()
    })
}
impl TryFrom<pb::BodyImportRequest> for ImportItemBody {
    type Error = ConnectError;
    fn try_from(value: pb::BodyImportRequest) -> Result<Self, Self::Error> {
        if value.entries.len() > MAX_ITEM_IMPORT_BATCHES
            || value.entries.iter().map(|v| v.update.len()).sum::<usize>()
                > MAX_ITEM_BODY_PAGE_BYTES
        {
            return Err(error(ItemError::Capacity));
        }
        Ok(Self {
            key: value.key.into_option().ok_or_else(missing)?.try_into()?,
            entries: value
                .entries
                .into_iter()
                .map(|entry| {
                    Ok(ItemBodyImport {
                        key: entry.key.into_option().ok_or_else(missing)?.try_into()?,
                        schema_version: entry.schema_version,
                        batch_id: entry.batch_id,
                        bytes: entry.update.to_vec(),
                    })
                })
                .collect::<Result<_, ConnectError>>()?,
        })
    }
}
impl TryFrom<ItemBodyState> for pb::BodyState {
    type Error = ConnectError;
    fn try_from(value: ItemBodyState) -> Result<Self, Self::Error> {
        Ok(Self {
            key: Some(body_key(value.key)?).into(),
            peer_id: value.peer_id,
            head: value.head,
            applied_version: versions(value.applied_version),
            pending: value.pending,
            selected: value.selected,
            availability: match value.availability {
                ItemBodyAvailability::NotLoaded => "not_loaded",
                ItemBodyAvailability::AwaitingInitialization => "awaiting_initialization",
                ItemBodyAvailability::Ready => "ready",
            }
            .into(),
            ..Default::default()
        })
    }
}
impl TryFrom<pb::BodyState> for ItemBodyState {
    type Error = ConnectError;
    fn try_from(value: pb::BodyState) -> Result<Self, Self::Error> {
        let availability = match value.availability.as_str() {
            "not_loaded" => ItemBodyAvailability::NotLoaded,
            "awaiting_initialization" => ItemBodyAvailability::AwaitingInitialization,
            "ready" => ItemBodyAvailability::Ready,
            _ => return Err(malformed()),
        };
        if value.applied_version.len() > MAX_ITEM_BODY_PEERS
            || value.pending as u64 > value.head
            || (availability == ItemBodyAvailability::NotLoaded) != value.peer_id.is_none()
            || (value.peer_id.is_none()
                && (value.head != 0 || !value.applied_version.is_empty() || value.selected))
        {
            return Err(malformed());
        }
        Ok(Self {
            key: value.key.into_option().ok_or_else(malformed)?.try_into()?,
            peer_id: value.peer_id,
            head: value.head,
            applied_version: from_versions(value.applied_version),
            pending: value.pending,
            availability,
            selected: value.selected,
        })
    }
}
impl TryFrom<ItemBodySnapshot> for pb::BodySnapshot {
    type Error = ConnectError;
    fn try_from(value: ItemBodySnapshot) -> Result<Self, Self::Error> {
        Ok(Self {
            state: Some(value.state.try_into()?).into(),
            text: value.text,
            structured_json: value
                .structured
                .map(|tree| serde_json::to_string(&tree).map_err(|_| malformed()))
                .transpose()?,
            ..Default::default()
        })
    }
}
impl TryFrom<pb::BodySnapshot> for ItemBodySnapshot {
    type Error = ConnectError;
    fn try_from(value: pb::BodySnapshot) -> Result<Self, Self::Error> {
        let state: ItemBodyState = value
            .state
            .into_option()
            .ok_or_else(malformed)?
            .try_into()?;
        let structured = value
            .structured_json
            .map(|json| {
                if json.len() > MAX_ITEM_BODY_PROJECTION_BYTES {
                    return Err(malformed());
                }
                let tree: ItemBodyValue = serde_json::from_str(&json).map_err(|_| malformed())?;
                if !matches!(tree, ItemBodyValue::Map(_)) {
                    return Err(malformed());
                }
                tree.validate().map_err(error)?;
                Ok(tree)
            })
            .transpose()?;
        if (state.availability == ItemBodyAvailability::Ready)
            != (value.text.is_some() || structured.is_some())
            || (value.text.is_some() && structured.is_some())
            || value
                .text
                .as_ref()
                .is_some_and(|text| text.len() > MAX_ITEM_BODY_BYTES || text.contains('\0'))
        {
            return Err(malformed());
        }
        Ok(Self {
            state,
            text: value.text,
            structured,
        })
    }
}
impl TryFrom<ItemBodyMutationResult> for pb::BodyMutationResult {
    type Error = ConnectError;
    fn try_from(value: ItemBodyMutationResult) -> Result<Self, Self::Error> {
        Ok(Self {
            snapshot: Some(value.snapshot.try_into()?).into(),
            receipt: Some(receipt(value.receipt)).into(),
            ..Default::default()
        })
    }
}
impl TryFrom<pb::BodyMutationResult> for ItemBodyMutationResult {
    type Error = ConnectError;
    fn try_from(value: pb::BodyMutationResult) -> Result<Self, Self::Error> {
        Ok(Self {
            snapshot: value
                .snapshot
                .into_option()
                .ok_or_else(malformed)?
                .try_into()?,
            receipt: from_receipt(value.receipt.into_option().ok_or_else(malformed)?),
        })
    }
}
impl TryFrom<ItemBodyImportResult> for pb::BodyImportResult {
    type Error = ConnectError;
    fn try_from(value: ItemBodyImportResult) -> Result<Self, Self::Error> {
        Ok(Self {
            state: Some(value.state.try_into()?).into(),
            receipts: value.receipts.into_iter().map(receipt).collect(),
            ..Default::default()
        })
    }
}
impl TryFrom<pb::BodyImportResult> for ItemBodyImportResult {
    type Error = ConnectError;
    fn try_from(value: pb::BodyImportResult) -> Result<Self, Self::Error> {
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
impl TryFrom<ItemBodyRawPage> for pb::BodyRawPage {
    type Error = ConnectError;
    fn try_from(value: ItemBodyRawPage) -> Result<Self, Self::Error> {
        Ok(Self {
            state: Some(value.state.try_into()?).into(),
            through: value.through,
            entries: value
                .entries
                .into_iter()
                .map(|entry| {
                    Ok(pb::BodyBatch {
                        key: Some(body_key(entry.key)?).into(),
                        schema_version: entry.schema_version,
                        batch_id: entry.batch_id,
                        update: entry.bytes.into(),
                        sequence: entry.sequence,
                        ..Default::default()
                    })
                })
                .collect::<Result<_, ConnectError>>()?,
            ..Default::default()
        })
    }
}
impl TryFrom<pb::BodyRawPage> for ItemBodyRawPage {
    type Error = ConnectError;
    fn try_from(value: pb::BodyRawPage) -> Result<Self, Self::Error> {
        if value.entries.len() > MAX_ITEM_IMPORT_BATCHES
            || value.entries.iter().map(|v| v.update.len()).sum::<usize>()
                > MAX_ITEM_BODY_PAGE_BYTES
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
                .map(|entry| {
                    Ok(ItemBodyBatch {
                        key: entry.key.into_option().ok_or_else(malformed)?.try_into()?,
                        schema_version: entry.schema_version,
                        batch_id: entry.batch_id,
                        bytes: entry.update.to_vec(),
                        sequence: entry.sequence,
                    })
                })
                .collect::<Result<_, ConnectError>>()?,
        })
    }
}
impl TryFrom<ItemBodyList> for pb::BodyList {
    type Error = ConnectError;
    fn try_from(value: ItemBodyList) -> Result<Self, Self::Error> {
        Ok(Self {
            entries: value
                .entries
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, ConnectError>>()?,
            through: value.through,
            has_more: value.has_more,
            ..Default::default()
        })
    }
}
impl TryFrom<pb::BodyList> for ItemBodyList {
    type Error = ConnectError;
    fn try_from(value: pb::BodyList) -> Result<Self, Self::Error> {
        if value.entries.len() > MAX_ITEM_PAGE as usize {
            return Err(malformed());
        }
        Ok(Self {
            entries: value
                .entries
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, ConnectError>>()?,
            through: value.through,
            has_more: value.has_more,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key() -> ItemBodyKey {
        ItemBodyKey {
            space: ItemSpaceKey {
                app_id: "platform".into(),
                workspace_id: "wire".into(),
            },
            item_id: "0@1".into(),
        }
    }

    #[test]
    fn expected_body_version_preserves_none_empty_and_nonempty_frontiers() {
        for expected in [
            None,
            Some(vec![]),
            Some(vec![ItemPeerVersion {
                peer_id: 7,
                counter: 2,
            }]),
        ] {
            let encoded = body_edit(EditItemBody {
                key: key(),
                command_id: "edit".into(),
                expected_version: expected.clone(),
                text: "body".into(),
            })
            .unwrap();
            assert_eq!(encoded.has_expected_version, expected.is_some());
            assert_eq!(
                EditItemBody::try_from(encoded).unwrap().expected_version,
                expected
            );
        }
        let mut malformed = body_edit(EditItemBody {
            key: key(),
            command_id: "edit".into(),
            expected_version: Some(vec![ItemPeerVersion {
                peer_id: 7,
                counter: 2,
            }]),
            text: "body".into(),
        })
        .unwrap();
        malformed.has_expected_version = false;
        assert_eq!(
            EditItemBody::try_from(malformed).unwrap_err().code,
            crate::ErrorCode::InvalidArgument
        );
    }

    #[test]
    fn missing_and_initialized_empty_body_are_distinct_on_the_wire() {
        let missing = ItemBodySnapshot {
            state: ItemBodyState {
                key: key(),
                peer_id: None,
                head: 0,
                applied_version: vec![],
                pending: 0,
                availability: ItemBodyAvailability::NotLoaded,
                selected: false,
            },
            text: None,
            structured: None,
        };
        let ready = ItemBodySnapshot {
            state: ItemBodyState {
                peer_id: Some(7),
                head: 1,
                availability: ItemBodyAvailability::Ready,
                ..missing.state.clone()
            },
            text: Some(String::new()),
            structured: None,
        };
        for snapshot in [missing.clone(), ready.clone()] {
            assert_eq!(
                ItemBodySnapshot::try_from(pb::BodySnapshot::try_from(snapshot.clone()).unwrap())
                    .unwrap(),
                snapshot
            );
        }
        let mut malformed = pb::BodySnapshot::try_from(missing).unwrap();
        malformed.text = Some(String::new());
        assert_eq!(
            ItemBodySnapshot::try_from(malformed).unwrap_err().code,
            crate::ErrorCode::DataLoss
        );
        let mut malformed = pb::BodySnapshot::try_from(ready).unwrap();
        malformed.text = None;
        assert_eq!(
            ItemBodySnapshot::try_from(malformed).unwrap_err().code,
            crate::ErrorCode::DataLoss
        );
    }

    #[test]
    fn structured_projection_and_mutations_roundtrip_both_codecs_and_reject_ambiguous_ready() {
        use buffa::Message;
        let mutations = vec![ItemBodyMutation::MapSet {
            path: vec![],
            key: "entries".into(),
            value: ItemBodyValue::List(vec![
                ItemBodyValue::Text("多字节🦀\n".into()),
                ItemBodyValue::Null,
            ]),
        }];
        for expected_version in [
            None,
            Some(vec![]),
            Some(vec![ItemPeerVersion {
                peer_id: 17,
                counter: 4,
            }]),
        ] {
            let wire = body_mutate(MutateItemBody {
                key: key(),
                command_id: "typed".into(),
                expected_version: expected_version.clone(),
                mutations: mutations.clone(),
            })
            .unwrap();
            let proto = pb::BodyMutateRequest::decode_from_slice(&wire.encode_to_vec()).unwrap();
            let json: pb::BodyMutateRequest =
                serde_json::from_slice(&serde_json::to_vec(&wire).unwrap()).unwrap();
            for message in [proto, json] {
                let command = MutateItemBody::try_from(message).unwrap();
                assert_eq!(command.expected_version, expected_version);
                assert_eq!(command.mutations, mutations);
            }
        }
        let snapshot = ItemBodySnapshot {
            state: ItemBodyState {
                key: key(),
                peer_id: Some(7),
                head: 1,
                applied_version: vec![],
                pending: 0,
                availability: ItemBodyAvailability::Ready,
                selected: false,
            },
            text: None,
            structured: Some(ItemBodyValue::Map(Default::default())),
        };
        let wire = pb::BodySnapshot::try_from(snapshot.clone()).unwrap();
        let proto = pb::BodySnapshot::decode_from_slice(&wire.encode_to_vec()).unwrap();
        let json: pb::BodySnapshot =
            serde_json::from_slice(&serde_json::to_vec(&wire).unwrap()).unwrap();
        for message in [proto, json] {
            assert_eq!(ItemBodySnapshot::try_from(message).unwrap(), snapshot);
        }
        let mut ambiguous = wire;
        ambiguous.text = Some(String::new());
        assert_eq!(
            ItemBodySnapshot::try_from(ambiguous).unwrap_err().code,
            crate::ErrorCode::DataLoss
        );
    }
}
