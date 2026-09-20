use super::*;

pub fn body_states(value: ReadItemBodyStates) -> Result<pb::BodyStatesRequest, ConnectError> {
    if value.item_ids.len() > MAX_ITEM_BODY_HEADS as usize {
        return Err(error(ItemError::Capacity));
    }
    Ok(pb::BodyStatesRequest {
        space: Some(space(value.space)?).into(),
        item_ids: value.item_ids,
        ..Default::default()
    })
}
impl TryFrom<pb::BodyStatesRequest> for ReadItemBodyStates {
    type Error = ConnectError;
    fn try_from(value: pb::BodyStatesRequest) -> Result<Self, Self::Error> {
        if value.item_ids.len() > MAX_ITEM_BODY_HEADS as usize {
            return Err(error(ItemError::Capacity));
        }
        Ok(Self {
            space: value.space.into_option().ok_or_else(missing)?.try_into()?,
            item_ids: value.item_ids,
        })
    }
}
impl TryFrom<ItemBodyStates> for pb::BodyStates {
    type Error = ConnectError;
    fn try_from(value: ItemBodyStates) -> Result<Self, Self::Error> {
        Ok(Self {
            entries: value
                .entries
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
            ..Default::default()
        })
    }
}
impl TryFrom<pb::BodyStates> for ItemBodyStates {
    type Error = ConnectError;
    fn try_from(value: pb::BodyStates) -> Result<Self, Self::Error> {
        if value.entries.len() > MAX_ITEM_BODY_HEADS as usize {
            return Err(malformed());
        }
        Ok(Self {
            entries: value
                .entries
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
        })
    }
}
fn cursor(value: ItemBodyChangeCursor) -> pb::BodyChangeCursor {
    pb::BodyChangeCursor {
        epoch: value.epoch,
        position: value.position,
        ..Default::default()
    }
}
fn from_cursor(value: pb::BodyChangeCursor) -> Result<ItemBodyChangeCursor, ConnectError> {
    if value.epoch.len() > 64
        || value.position > i64::MAX as u64
        || (value.epoch.is_empty() && value.position != 0)
    {
        return Err(malformed());
    }
    Ok(ItemBodyChangeCursor {
        epoch: value.epoch,
        position: value.position,
    })
}
pub fn body_changes(value: PageItemBodyChanges) -> Result<pb::BodyChangesRequest, ConnectError> {
    Ok(pb::BodyChangesRequest {
        space: Some(space(value.space)?).into(),
        after: value.after.map(cursor).into(),
        limit: value.limit,
        ..Default::default()
    })
}
impl TryFrom<pb::BodyChangesRequest> for PageItemBodyChanges {
    type Error = ConnectError;
    fn try_from(value: pb::BodyChangesRequest) -> Result<Self, Self::Error> {
        Ok(Self {
            space: value.space.into_option().ok_or_else(missing)?.try_into()?,
            after: value
                .after
                .into_option()
                .map(from_cursor)
                .transpose()
                .map_err(|_| error(ItemError::InvalidPage))?,
            limit: value.limit,
        })
    }
}
impl TryFrom<ItemBodyChanges> for pb::BodyChanges {
    type Error = ConnectError;
    fn try_from(value: ItemBodyChanges) -> Result<Self, Self::Error> {
        Ok(Self {
            entries: value
                .entries
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
            through: Some(cursor(value.through)).into(),
            has_more: value.has_more,
            reset: value.reset,
            ..Default::default()
        })
    }
}
impl TryFrom<pb::BodyChanges> for ItemBodyChanges {
    type Error = ConnectError;
    fn try_from(value: pb::BodyChanges) -> Result<Self, Self::Error> {
        if value.entries.len() > MAX_ITEM_BODY_HEADS as usize
            || (value.has_more && value.entries.is_empty())
        {
            return Err(malformed());
        }
        Ok(Self {
            entries: value
                .entries
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
            through: from_cursor(value.through.into_option().ok_or_else(malformed)?)?,
            has_more: value.has_more,
            reset: value.reset,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use buffa::Message;

    #[test]
    fn header_discovery_roundtrips_both_codecs_and_bounds_pages() {
        let key = ItemBodyKey {
            space: ItemSpaceKey {
                app_id: "platform".into(),
                workspace_id: "heads".into(),
            },
            item_id: "0@1".into(),
        };
        let state = ItemBodyState {
            key: key.clone(),
            peer_id: None,
            head: 0,
            applied_version: vec![],
            pending: 0,
            availability: ItemBodyAvailability::NotLoaded,
            selected: false,
        };
        let value = ItemBodyChanges {
            entries: vec![state.clone()],
            through: ItemBodyChangeCursor {
                epoch: "instance".into(),
                position: 41,
            },
            has_more: false,
            reset: true,
        };
        let wire = pb::BodyChanges::try_from(value.clone()).unwrap();
        for decoded in [
            pb::BodyChanges::decode_from_slice(&wire.encode_to_vec()).unwrap(),
            serde_json::from_slice(&serde_json::to_vec(&wire).unwrap()).unwrap(),
        ] {
            assert_eq!(ItemBodyChanges::try_from(decoded).unwrap(), value);
        }
        let batch = pb::BodyStates::try_from(ItemBodyStates {
            entries: vec![state],
        })
        .unwrap();
        for decoded in [
            pb::BodyStates::decode_from_slice(&batch.encode_to_vec()).unwrap(),
            serde_json::from_slice(&serde_json::to_vec(&batch).unwrap()).unwrap(),
        ] {
            assert_eq!(ItemBodyStates::try_from(decoded).unwrap().entries.len(), 1);
        }
        for after in [None, Some(value.through)] {
            let request = body_changes(PageItemBodyChanges {
                space: key.space.clone(),
                after: after.clone(),
                limit: 128,
            })
            .unwrap();
            let decoded: pb::BodyChangesRequest =
                serde_json::from_slice(&serde_json::to_vec(&request).unwrap()).unwrap();
            assert_eq!(PageItemBodyChanges::try_from(decoded).unwrap().after, after);
        }
        let mut invalid = wire.clone();
        invalid.entries = vec![wire.entries[0].clone(); 129];
        assert!(ItemBodyChanges::try_from(invalid).is_err());
        let mut invalid = wire;
        invalid.entries.clear();
        invalid.has_more = true;
        assert!(ItemBodyChanges::try_from(invalid).is_err());
        assert!(
            body_states(ReadItemBodyStates {
                space: key.space,
                item_ids: vec![key.item_id; 129]
            })
            .is_err()
        );
        assert!(
            from_cursor(pb::BodyChangeCursor {
                epoch: "a".repeat(65),
                position: 1,
                ..Default::default()
            })
            .is_err()
        );
    }
}
