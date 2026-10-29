//! Typed JSON bytes avoid double escaping inside the Connect JSON envelope.
use super::*;

fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>, ConnectError> {
    let bytes = serde_json::to_vec(value).map_err(|_| error(ItemError::InvalidPage))?;
    if bytes.len() > MAX_ITEM_COMMAND_BYTES {
        return Err(error(ItemError::Capacity));
    }
    Ok(bytes)
}
fn decode<T: DeserializeOwned>(bytes: &[u8], response: bool) -> Result<T, ConnectError> {
    if bytes.len() > MAX_ITEM_COMMAND_BYTES {
        return Err(error(ItemError::Capacity));
    }
    serde_json::from_slice(bytes).map_err(|_| {
        if response {
            malformed()
        } else {
            error(ItemError::InvalidPage)
        }
    })
}

macro_rules! selection_request {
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
                let request = Self {
                    space: value.space.into_option().ok_or_else(missing)?.try_into()?,
                    request: decode(&value.request_json, false)?,
                };
                request.request.validate().map_err(error)?;
                Ok(request)
            }
        }
    };
}
selection_request!(
    selection_groups,
    SelectionGroups,
    pb::SelectionGroupsRequest
);
selection_request!(
    selection_members,
    SelectionMembers,
    pb::SelectionMembersRequest
);
selection_request!(
    selection_count,
    CountSelectionMembers,
    pb::SelectionCountRequest
);
selection_request!(
    selection_assertions,
    SelectionAssertions,
    pb::SelectionAssertionsRequest
);
selection_request!(
    selection_explain,
    ExplainSelectionQuery,
    pb::SelectionExplainRequest
);

fn page(len: usize, through: &str, version: &ItemReadVersion) -> Result<(), ConnectError> {
    if len > MAX_ITEM_PAGE as usize || through.len() > 4096 {
        return Err(malformed());
    }
    version.validate().map_err(|_| malformed())
}
macro_rules! selection_response {
    ($response:ty, $wire:ty, $validate:expr) => {
        impl TryFrom<$response> for $wire {
            type Error = ConnectError;
            fn try_from(value: $response) -> Result<Self, Self::Error> {
                ($validate)(&value)?;
                organization::checked(Self {
                    result_json: encode(&value)?,
                    ..Default::default()
                })
            }
        }
        impl TryFrom<$wire> for $response {
            type Error = ConnectError;
            fn try_from(value: $wire) -> Result<Self, Self::Error> {
                let result: Self = decode(&value.result_json, true)?;
                ($validate)(&result)?;
                Ok(result)
            }
        }
    };
}
selection_response!(
    ItemGroupPage,
    pb::SelectionGroupPage,
    |v: &ItemGroupPage| page(v.entries.len(), &v.through, &v.version)
);
selection_response!(
    ItemSelectionMemberPage,
    pb::SelectionMemberPage,
    |v: &ItemSelectionMemberPage| page(v.entries.len(), &v.through, &v.version)
);
selection_response!(
    ItemAssertionPage,
    pb::SelectionAssertionPage,
    |v: &ItemAssertionPage| page(v.entries.len(), &v.through, &v.version)
);
selection_response!(DateCount, pb::SelectionCountResult, |_: &DateCount| Ok::<
    (),
    ConnectError,
>(()));
selection_response!(Vec<String>, pb::SelectionExplainResult, |_: &Vec<
    String,
>| Ok::<
    (),
    ConnectError,
>(()));

selection_request!(first_related, FirstRelated, pb::FirstRelatedRequest);
selection_response!(
    ItemFirstRelatedPage,
    pb::FirstRelatedPage,
    |v: &ItemFirstRelatedPage| page(v.entries.len(), "", &v.version)
);

selection_request!(
    selection_group_lookup,
    LookupSelectionGroup,
    pb::SelectionGroupLookupRequest
);
selection_response!(
    ItemGroupLookupResult,
    pb::SelectionGroupLookupResult,
    |v: &ItemGroupLookupResult| page(v.entries.len(), "", &v.version)
);

selection_request!(
    selection_date_groups,
    SelectionDateGroups,
    pb::SelectionDateGroupsRequest
);
selection_response!(
    ItemSelectionDateGroupPage,
    pb::SelectionDateGroupPage,
    |v: &ItemSelectionDateGroupPage| page(v.entries.len(), &v.through, &v.version)
);

selection_request!(
    selection_assertion_count,
    CountSelectionAssertions,
    pb::SelectionAssertionCountRequest
);

selection_request!(
    assertion_groups,
    AssertionGroups,
    pb::AssertionGroupsRequest
);

selection_request!(
    assertion_group_lookup,
    LookupAssertionGroup,
    pb::AssertionGroupLookupRequest
);

selection_request!(
    assertion_date_groups,
    AssertionDateGroups,
    pb::AssertionDateGroupsRequest
);
