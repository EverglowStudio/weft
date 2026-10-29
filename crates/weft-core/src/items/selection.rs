//! Selected-unit operations use the Item actor and accepted-work lifetime.
use super::*;

#[derive(Clone, Debug)]
pub struct SelectionGroups {
    pub space: ItemSpaceKey,
    pub request: ItemGroupRequest,
}
#[derive(Clone, Debug)]
pub struct SelectionMembers {
    pub space: ItemSpaceKey,
    pub request: ItemSelectionMemberRequest,
}
#[derive(Clone, Debug)]
pub struct CountSelectionMembers {
    pub space: ItemSpaceKey,
    pub request: ItemSelectionCountRequest,
}
#[derive(Clone, Debug)]
pub struct SelectionAssertions {
    pub space: ItemSpaceKey,
    pub request: ItemAssertionRequest,
}
#[derive(Clone, Debug)]
pub struct ExplainSelectionQuery {
    pub space: ItemSpaceKey,
    pub request: ItemSelectionExplainRequest,
}

macro_rules! selection_access {
    ($name:ident, $request:ty, $response:ty) => {
        impl ItemAccess {
            pub(crate) async fn $name(&self, request: $request) -> Result<$response, ConnectError> {
                self.submit(false, move |store| {
                    Box::pin(async move {
                        store
                            .$name(&request.space, &request.request)
                            .await
                            .map_err(error)
                    })
                })
                .await
            }
        }
    };
}
selection_access!(item_selection_groups, SelectionGroups, ItemGroupPage);
selection_access!(
    item_selection_members,
    SelectionMembers,
    ItemSelectionMemberPage
);
selection_access!(item_selection_count, CountSelectionMembers, DateCount);
selection_access!(
    item_selection_assertions,
    SelectionAssertions,
    ItemAssertionPage
);
selection_access!(item_selection_explain, ExplainSelectionQuery, Vec<String>);

#[derive(Clone, Debug)]
pub struct FirstRelated {
    pub space: ItemSpaceKey,
    pub request: ItemFirstRelatedRequest,
}
selection_access!(item_first_related, FirstRelated, ItemFirstRelatedPage);

#[derive(Clone, Debug)]
pub struct LookupSelectionGroup {
    pub space: ItemSpaceKey,
    pub request: ItemGroupLookupRequest,
}
selection_access!(
    item_selection_group_lookup,
    LookupSelectionGroup,
    ItemGroupLookupResult
);

#[derive(Clone, Debug)]
pub struct SelectionDateGroups {
    pub space: ItemSpaceKey,
    pub request: ItemSelectionDateGroupRequest,
}
selection_access!(
    item_selection_date_groups,
    SelectionDateGroups,
    ItemSelectionDateGroupPage
);

#[derive(Clone, Debug)]
pub struct CountSelectionAssertions {
    pub space: ItemSpaceKey,
    pub request: ItemAssertionCountRequest,
}
selection_access!(
    item_selection_assertion_count,
    CountSelectionAssertions,
    DateCount
);

#[derive(Clone, Debug)]
pub struct AssertionGroups {
    pub space: ItemSpaceKey,
    pub request: ItemAssertionGroupRequest,
}
selection_access!(item_assertion_groups, AssertionGroups, ItemGroupPage);

#[derive(Clone, Debug)]
pub struct LookupAssertionGroup {
    pub space: ItemSpaceKey,
    pub request: ItemAssertionGroupLookupRequest,
}
selection_access!(
    item_assertion_group_lookup,
    LookupAssertionGroup,
    ItemGroupLookupResult
);

#[derive(Clone, Debug)]
pub struct AssertionDateGroups {
    pub space: ItemSpaceKey,
    pub request: ItemAssertionDateGroupRequest,
}
selection_access!(
    item_assertion_date_groups,
    AssertionDateGroups,
    ItemSelectionDateGroupPage
);
