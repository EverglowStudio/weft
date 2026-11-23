//! Read-only admission of persisted route catalog and attempt receipts.
use sea_orm::{
    ConnectionTrait,
    sea_query::{Alias, Expr, ExprTrait, Query},
};
use weft_storage::{StoreError, db};

pub async fn check(connection: &impl ConnectionTrait) -> Result<(), StoreError> {
    crate::validate_schema(connection).await?;
    // Normal route open checks the receipt count; offline format admission also checks
    // every receipt column even when that table has no rows.
    db!(connection.query_all(
        Query::select()
            .columns([
                Alias::new("plugin_id"),
                Alias::new("request_id"),
                Alias::new("attempt")
            ])
            .from(Alias::new("weft_route_attempt"))
            .limit(0)
    ))
    .map_err(|_| StoreError::Schema)?;
    for (table, invalid) in [
        ("weft_route_catalog", Expr::col(Alias::new("id")).ne(1)),
        ("weft_route_attempt", Expr::col(Alias::new("attempt")).lt(1)),
    ] {
        let query = Query::select()
            .expr(Expr::val(1))
            .from(Alias::new(table))
            .and_where(invalid)
            .limit(1)
            .to_owned();
        if db!(connection.query_one(&query))?.is_some() {
            return Err(StoreError::Schema);
        }
    }
    Ok(())
}
