//! Property hydration shares the Item actor and its accepted-work lifetime.
use super::*;

#[derive(Clone, Debug)]
pub struct ReadItemProperties {
    pub space: ItemSpaceKey,
    pub request: ItemPropertyReadRequest,
}

impl ItemAccess {
    pub(crate) async fn item_properties(
        &self,
        request: ReadItemProperties,
    ) -> Result<ItemPropertiesPage, ConnectError> {
        self.submit(false, move |store| {
            Box::pin(async move {
                store
                    .item_properties(&request.space, &request.request)
                    .await
                    .map_err(error)
            })
        })
        .await
    }
}
