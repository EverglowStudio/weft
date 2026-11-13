//! Byte-encoded typed JSON preserves the explicit read point and complete page.
use super::*;

pub fn query_page(value: QueryItemPage) -> Result<pb::QueryPageRequest, ConnectError> {
    value.request.validate().map_err(error)?;
    organization::checked(pb::QueryPageRequest {
        space: Some(space(value.space)?).into(),
        request_json: serde_json::to_vec(&value.request)
            .map_err(|_| error(ItemError::InvalidPage))?,
        point_json: serde_json::to_vec(&value.point).map_err(|_| error(ItemError::InvalidPage))?,
        ..Default::default()
    })
}

impl TryFrom<pb::QueryPageRequest> for QueryItemPage {
    type Error = ConnectError;
    fn try_from(value: pb::QueryPageRequest) -> Result<Self, Self::Error> {
        if value.request_json.len() > MAX_ITEM_COMMAND_BYTES
            || value.point_json.len() > MAX_ITEM_COMMAND_BYTES
        {
            return Err(error(ItemError::Capacity));
        }
        let request: ItemQueryPageRequest = serde_json::from_slice(&value.request_json)
            .map_err(|_| error(ItemError::InvalidPage))?;
        request.validate().map_err(error)?;
        let point =
            serde_json::from_slice(&value.point_json).map_err(|_| error(ItemError::InvalidPage))?;
        Ok(Self {
            space: value.space.into_option().ok_or_else(missing)?.try_into()?,
            point,
            request,
        })
    }
}

impl TryFrom<ItemQueryPage> for pb::QueryPageResult {
    type Error = ConnectError;
    fn try_from(value: ItemQueryPage) -> Result<Self, Self::Error> {
        value.validate().map_err(error)?;
        organization::checked(Self {
            result_json: serde_json::to_vec(&value).map_err(|_| malformed())?,
            ..Default::default()
        })
    }
}

impl TryFrom<pb::QueryPageResult> for ItemQueryPage {
    type Error = ConnectError;
    fn try_from(value: pb::QueryPageResult) -> Result<Self, Self::Error> {
        if value.result_json.len() > MAX_ITEM_QUERY_PAGE_BYTES {
            return Err(error(ItemError::Capacity));
        }
        let page: Self = serde_json::from_slice(&value.result_json).map_err(|_| malformed())?;
        page.validate().map_err(|_| malformed())?;
        Ok(page)
    }
}
