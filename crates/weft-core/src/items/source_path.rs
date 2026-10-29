//! Source-path operations share the Item actor's accepted-work lifetime.
use super::*;

#[derive(Clone, Debug)]
pub struct SourceChildren {
    pub space: ItemSpaceKey,
    pub request: ItemSourceChildrenRequest,
}

#[derive(Clone, Debug)]
pub struct ExplainSourceChildren {
    pub space: ItemSpaceKey,
    pub request: ItemSourceChildrenRequest,
}

impl ItemAccess {
    pub(crate) async fn item_source_children(
        &self,
        request: SourceChildren,
    ) -> Result<ItemSourceChildrenPage, ConnectError> {
        self.submit(false, move |store| {
            Box::pin(async move {
                store
                    .item_source_children(&request.space, &request.request)
                    .await
                    .map_err(error)
            })
        })
        .await
    }

    pub(crate) async fn item_source_children_explain(
        &self,
        request: ExplainSourceChildren,
    ) -> Result<Vec<String>, ConnectError> {
        self.submit(false, move |store| {
            Box::pin(async move {
                store
                    .item_source_children_explain(&request.space, &request.request)
                    .await
                    .map_err(error)
            })
        })
        .await
    }
}
