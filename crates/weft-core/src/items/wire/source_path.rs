//! Typed bounded envelopes for both protobuf and Connect JSON.
use super::*;

fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>, ConnectError> {
    let bytes = serde_json::to_vec(value).map_err(|_| error(ItemError::InvalidPage))?;
    if bytes.len() > MAX_ITEM_PAGE_BYTES {
        return Err(error(ItemError::Capacity));
    }
    Ok(bytes)
}

fn decode<T: DeserializeOwned>(value: &[u8], response: bool) -> Result<T, ConnectError> {
    if value.len() > MAX_ITEM_PAGE_BYTES {
        return Err(error(ItemError::Capacity));
    }
    serde_json::from_slice(value).map_err(|_| {
        if response {
            malformed()
        } else {
            error(ItemError::InvalidPage)
        }
    })
}

macro_rules! source_request {
    ($encode:ident, $request:ty, $wire:ty) => {
        pub fn $encode(value: $request) -> Result<$wire, ConnectError> {
            value.request.validate().map_err(error)?;
            let mut request = <$wire>::default();
            request.space = Some(space(value.space)?).into();
            request.request_json = encode(&value.request)?;
            organization::checked(request)
        }
        impl TryFrom<$wire> for $request {
            type Error = ConnectError;
            fn try_from(value: $wire) -> Result<Self, Self::Error> {
                let result = Self {
                    space: value.space.into_option().ok_or_else(missing)?.try_into()?,
                    request: decode(&value.request_json, false)?,
                };
                result.request.validate().map_err(error)?;
                Ok(result)
            }
        }
    };
}

source_request!(source_children, SourceChildren, pb::SourceChildrenRequest);
source_request!(
    source_children_explain,
    ExplainSourceChildren,
    pb::SourceChildrenExplainRequest
);

impl TryFrom<ItemSourceChildrenPage> for pb::SourceChildrenPage {
    type Error = ConnectError;
    fn try_from(value: ItemSourceChildrenPage) -> Result<Self, Self::Error> {
        value.validate().map_err(|_| malformed())?;
        organization::checked(Self {
            result_json: encode(&value)?,
            ..Default::default()
        })
    }
}

impl TryFrom<pb::SourceChildrenPage> for ItemSourceChildrenPage {
    type Error = ConnectError;
    fn try_from(value: pb::SourceChildrenPage) -> Result<Self, Self::Error> {
        let result: Self = decode(&value.result_json, true)?;
        result.validate().map_err(|_| malformed())?;
        Ok(result)
    }
}

impl TryFrom<Vec<String>> for pb::SourceChildrenExplainResult {
    type Error = ConnectError;
    fn try_from(value: Vec<String>) -> Result<Self, Self::Error> {
        organization::checked(Self {
            result_json: encode(&value)?,
            ..Default::default()
        })
    }
}

impl TryFrom<pb::SourceChildrenExplainResult> for Vec<String> {
    type Error = ConnectError;
    fn try_from(value: pb::SourceChildrenExplainResult) -> Result<Self, Self::Error> {
        decode(&value.result_json, true)
    }
}
