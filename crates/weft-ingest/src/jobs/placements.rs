use super::{
    entities::placement::{Column as C, Entity as E},
    store::placement_key,
    *,
};
use sea_orm::{
    ColumnTrait, EntityTrait, QueryFilter, QueryOrder, QuerySelect, QueryTrait,
    sea_query::{Expr, ExprTrait},
};
impl JobStore {
    pub async fn next_placement(&self, key: &JobKey) -> JobResult<Option<PlacementSnapshot>> {
        key.validate()?;
        use super::entities::target;
        let published = target::Entity::find()
            .select_only()
            .column(target::Column::TargetKey)
            .filter(super::store::target_key(key))
            .filter(target::Column::ItemId.is_not_null());
        E::find()
            .filter(placement_key(key))
            .filter(C::EdgeId.is_null())
            .filter(C::Publication.is_null())
            .filter(Expr::col(C::TargetKey).in_subquery(published.into_query()))
            .order_by_asc(C::ParentItemId)
            .order_by_asc(C::TargetKey)
            .one(&self.connection)
            .await?
            .map(super::records::placement)
            .transpose()
    }
}
