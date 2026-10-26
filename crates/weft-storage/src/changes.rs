//! PostgreSQL commit notifications only invalidate snapshots; data is still read through SeaORM.
//! SQLite is written by the sole Owner, with no idle polling or extra notification connection.

use crate::{DatabaseError, StoreError};

#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use sea_orm::sqlx::{PgPool, postgres::PgListener};

#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
pub(crate) const CHANNEL: &str = "weft_storage_changed";

pub struct Changes {
    #[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
    postgres: Option<PostgresChanges>,
}

#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
struct PostgresChanges {
    pool: PgPool,
    listener: Option<PgListener>,
}

impl Changes {
    /// Share the platform pool without creating another storage owner. Local
    /// callers pair this invalidation source with their own committed wakeups.
    pub async fn from_connection(
        connection: &sea_orm::DatabaseConnection,
    ) -> Result<Self, StoreError> {
        #[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
        {
            if connection.get_database_backend() == sea_orm::DbBackend::Postgres {
                return Self::postgres(connection.get_postgres_connection_pool()).await;
            }
        }
        let _ = connection;
        Ok(Self::local())
    }

    pub(crate) fn local() -> Self {
        Self {
            #[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
            postgres: None,
        }
    }

    #[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
    pub(crate) async fn postgres(pool: &PgPool) -> Result<Self, StoreError> {
        Ok(Self {
            postgres: Some(PostgresChanges {
                pool: pool.clone(),
                listener: Some(listen(pool).await?),
            }),
        })
    }

    /// The Owner reads the initial snapshot only after listening succeeds; notifications and successful re-LISTEN both require a reread.
    /// Disconnect errors are visible to callers; later calls retry listening at fixed intervals without falling back to polling.
    pub async fn changed(&mut self) -> Result<(), StoreError> {
        #[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
        if let Some(pg) = &mut self.postgres {
            let Some(listener) = &mut pg.listener else {
                tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                pg.listener = Some(listen(&pg.pool).await?);
                return Ok(());
            };
            match listener.try_recv().await {
                // eager_reconnect resubscribes before returning None, avoiding a gap between the snapshot and LISTEN.
                Ok(_) => return Ok(()),
                Err(error) => {
                    pg.listener = None;
                    return Err(listener_error(error));
                }
            }
        }
        std::future::pending().await
    }
}

#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
async fn listen(pool: &PgPool) -> Result<PgListener, StoreError> {
    let mut listener = PgListener::connect_with(pool)
        .await
        .map_err(listener_error)?;
    listener.eager_reconnect(true);
    listener.listen(CHANNEL).await.map_err(listener_error)?;
    Ok(listener)
}

#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
fn listener_error(error: sea_orm::SqlxError) -> StoreError {
    sea_orm::DbErr::Conn(sea_orm::RuntimeErr::SqlxError(std::sync::Arc::new(error))).into()
}

/// Notify through the caller's transaction; PostgreSQL publishes only on commit.
/// SQLite uses its sole database actor's local notifications.
pub async fn notify_changed(
    connection: &impl sea_orm::ConnectionTrait,
) -> Result<(), DatabaseError> {
    #[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
    if connection.get_database_backend() == sea_orm::DbBackend::Postgres {
        use sea_orm::sea_query::{Alias, Expr, Func, Query};
        connection
            .execute(Query::select().expr(
                Func::cust(Alias::new("pg_notify")).args([Expr::val(CHANNEL), Expr::val("")]),
            ))
            .await?;
    }
    #[cfg(not(all(feature = "postgres", not(target_arch = "wasm32"))))]
    let _ = connection;
    Ok(())
}

#[cfg(all(test, feature = "postgres", not(target_arch = "wasm32")))]
mod tests;
