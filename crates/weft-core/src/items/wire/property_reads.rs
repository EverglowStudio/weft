//! Byte-encoded typed JSON preserves null and lossless numbers in both codecs.
use super::*;

pub fn properties(value: ReadItemProperties) -> Result<pb::PropertiesRequest, ConnectError> {
    value.request.validate().map_err(error)?;
    organization::checked(pb::PropertiesRequest {
        space: Some(space(value.space)?).into(),
        request_json: serde_json::to_vec(&value.request)
            .map_err(|_| error(ItemError::InvalidPage))?,
        ..Default::default()
    })
}

impl TryFrom<pb::PropertiesRequest> for ReadItemProperties {
    type Error = ConnectError;
    fn try_from(value: pb::PropertiesRequest) -> Result<Self, Self::Error> {
        if value.request_json.len() > MAX_ITEM_COMMAND_BYTES {
            return Err(error(ItemError::Capacity));
        }
        let request: ItemPropertyReadRequest = serde_json::from_slice(&value.request_json)
            .map_err(|_| error(ItemError::InvalidPage))?;
        request.validate().map_err(error)?;
        Ok(Self {
            space: value.space.into_option().ok_or_else(missing)?.try_into()?,
            request,
        })
    }
}

impl TryFrom<ItemPropertiesPage> for pb::PropertiesPage {
    type Error = ConnectError;
    fn try_from(value: ItemPropertiesPage) -> Result<Self, Self::Error> {
        value.validate().map_err(error)?;
        organization::checked(Self {
            result_json: serde_json::to_vec(&value).map_err(|_| malformed())?,
            ..Default::default()
        })
    }
}

impl TryFrom<pb::PropertiesPage> for ItemPropertiesPage {
    type Error = ConnectError;
    fn try_from(value: pb::PropertiesPage) -> Result<Self, Self::Error> {
        if value.result_json.len() > MAX_ITEM_PROPERTY_READ_BYTES {
            return Err(error(ItemError::Capacity));
        }
        let page: Self = serde_json::from_slice(&value.result_json).map_err(|_| malformed())?;
        page.validate().map_err(|_| malformed())?;
        Ok(page)
    }
}
