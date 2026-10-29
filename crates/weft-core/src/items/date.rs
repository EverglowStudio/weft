//! Typed date requests share the Item actor and its accepted-work lifetime.
use super::*;

#[derive(Clone, Debug)]
pub struct DateGroups {
    pub space: ItemSpaceKey,
    pub request: DateGroupRequest,
}
#[derive(Clone, Debug)]
pub struct DateMembers {
    pub space: ItemSpaceKey,
    pub request: DateMemberRequest,
}
#[derive(Clone, Debug)]
pub struct CountDateMembers {
    pub space: ItemSpaceKey,
    pub request: DateCountRequest,
}
#[derive(Clone, Debug)]
pub struct ExplainDateQuery {
    pub space: ItemSpaceKey,
    pub request: DateExplainRequest,
}

macro_rules! date_access {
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
date_access!(item_date_groups, DateGroups, DateGroupPage);
date_access!(item_date_members, DateMembers, DateMemberPage);
date_access!(item_date_count, CountDateMembers, DateCount);
date_access!(item_date_explain, ExplainDateQuery, Vec<String>);
