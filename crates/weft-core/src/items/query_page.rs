//! Combined graph reads share one Item actor operation and one storage snapshot.
use super::*;

#[derive(Clone, Debug)]
pub struct QueryItemPage {
    pub space: ItemSpaceKey,
    pub point: ItemReadPoint,
    pub request: ItemQueryPageRequest,
}

impl ItemAccess {
    pub(crate) async fn item_query_page(
        &self,
        request: QueryItemPage,
    ) -> Result<ItemQueryPage, ConnectError> {
        self.submit(false, move |store| {
            Box::pin(async move {
                store
                    .item_query_page_at(&request.space, &request.point, &request.request)
                    .await
                    .map_err(error)
            })
        })
        .await
    }
}
