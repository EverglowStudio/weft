use super::{
    entities::placement::{Column as C, Entity as E},
    store::placement_key,
    *,
};
use sea_orm::{ColumnTrait, EntityTrait, QueryFilter, QueryOrder};
impl JobStore {
    pub async fn next_placement(&self, key: &JobKey) -> JobResult<Option<PlacementSnapshot>> {
        key.validate()?;
        E::find()
            .filter(placement_key(key))
            .filter(C::EdgeId.is_null())
            .order_by_asc(C::ParentItemId)
            .order_by_asc(C::TargetKey)
            .one(&self.connection)
            .await?
            .map(super::records::placement)
            .transpose()
    }
}
