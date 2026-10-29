//! Bounded JSON envelopes encode the public Rust date unions losslessly.
use super::*;

fn encode_request<T: Serialize>(value: &T) -> Result<String, ConnectError> {
    let value = serde_json::to_string(value).map_err(|_| error(ItemError::InvalidPage))?;
    if value.len() > MAX_ITEM_COMMAND_BYTES {
        return Err(error(ItemError::Capacity));
    }
    Ok(value)
}
fn decode_request<T: DeserializeOwned>(value: &str) -> Result<T, ConnectError> {
    if value.len() > MAX_ITEM_COMMAND_BYTES {
        return Err(error(ItemError::Capacity));
    }
    serde_json::from_str(value).map_err(|_| error(ItemError::InvalidPage))
}
fn encode_response<T: Serialize>(value: &T) -> Result<String, ConnectError> {
    let value = serde_json::to_string(value).map_err(|_| malformed())?;
    if value.len() > MAX_ITEM_COMMAND_BYTES {
        return Err(error(ItemError::Capacity));
    }
    Ok(value)
}
fn decode_response<T: DeserializeOwned>(value: &str) -> Result<T, ConnectError> {
    if value.len() > MAX_ITEM_COMMAND_BYTES {
        return Err(error(ItemError::Capacity));
    }
    serde_json::from_str(value).map_err(|_| malformed())
}

macro_rules! date_request {
    ($encode:ident, $request:ty, $wire:ty) => {
        pub fn $encode(value: $request) -> Result<$wire, ConnectError> {
            let mut request = <$wire>::default();
            request.space = Some(space(value.space)?).into();
            request.request_json = encode_request(&value.request)?;
            organization::checked(request)
        }
        impl TryFrom<$wire> for $request {
            type Error = ConnectError;
            fn try_from(value: $wire) -> Result<Self, Self::Error> {
                Ok(Self {
                    space: value.space.into_option().ok_or_else(missing)?.try_into()?,
                    request: decode_request(&value.request_json)?,
                })
            }
        }
    };
}
date_request!(date_groups, DateGroups, pb::DateGroupsRequest);
date_request!(date_members, DateMembers, pb::DateMembersRequest);
date_request!(date_count, CountDateMembers, pb::DateCountRequest);
date_request!(date_explain, ExplainDateQuery, pb::DateExplainRequest);

macro_rules! date_response {
    ($response:ty, $wire:ty, $validate:expr) => {
        impl TryFrom<$response> for $wire {
            type Error = ConnectError;
            fn try_from(value: $response) -> Result<Self, Self::Error> {
                ($validate)(&value)?;
                organization::checked(Self {
                    result_json: encode_response(&value)?,
                    ..Default::default()
                })
            }
        }
        impl TryFrom<$wire> for $response {
            type Error = ConnectError;
            fn try_from(value: $wire) -> Result<Self, Self::Error> {
                let value: Self = decode_response(&value.result_json)?;
                ($validate)(&value)?;
                Ok(value)
            }
        }
    };
}
fn group_page(value: &DateGroupPage) -> Result<(), ConnectError> {
    if value.entries.len() > MAX_ITEM_PAGE as usize || value.through.len() > 4096 {
        return Err(malformed());
    }
    Ok(())
}
fn member_page(value: &DateMemberPage) -> Result<(), ConnectError> {
    if value.entries.len() > MAX_ITEM_PAGE as usize || value.through.len() > 4096 {
        return Err(malformed());
    }
    Ok(())
}
date_response!(DateGroupPage, pb::DateGroupPage, group_page);
date_response!(DateMemberPage, pb::DateMemberPage, member_page);
date_response!(DateCount, pb::DateCountResult, |_: &DateCount| Ok::<
    (),
    ConnectError,
>(()));
date_response!(Vec<String>, pb::DateExplainResult, |_: &Vec<String>| Ok::<
    (),
    ConnectError,
>(()));
