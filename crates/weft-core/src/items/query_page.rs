//! Combined graph reads share one Item actor operation and one storage snapshot.
use super::*;

#[derive(Clone, Debug)]
pub struct QueryItemPage {
    pub space: ItemSpaceKey,
    pub request: ItemQueryPageRequest,
}

impl ItemAccess {
    pub(crate) async fn item_query_page(
        &self,
        request: QueryItemPage,
    ) -> Result<ItemQueryPage, ConnectError> {
        self.run_item_read(move |reads| {
            Box::pin(async move {
                reads
                    .item_query_page(&request.space, &request.request)
                    .await
                    .map_err(error)
            })
        })
        .await
    }
}
