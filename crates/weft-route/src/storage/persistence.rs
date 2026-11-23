use super::{
    entities::{attempt, catalog},
    *,
};
use sea_orm::{
    ActiveModelTrait, ConnectionTrait, EntityTrait, IntoActiveModel, PaginatorTrait, Schema, Set,
    TransactionTrait, sea_query::OnConflict,
};
use weft_storage::{Store, StoreError, db};

pub async fn ensure_schema(connection: &impl ConnectionTrait) -> Result<(), StoreError> {
    let schema = Schema::new(connection.get_database_backend());
    db!(connection.execute(
        schema
            .create_table_from_entity(catalog::Entity)
            .if_not_exists()
    ))?;
    db!(connection.execute(
        schema
            .create_table_from_entity(attempt::Entity)
            .if_not_exists()
    ))?;
    db!(catalog::Entity::insert(catalog::ActiveModel {
        id: Set(1),
        schema_version: Set(1),
        generation: Set(0),
        active_json: Set(
            serde_json::to_string(&RouteCatalog::default()).map_err(|_| StoreError::Schema)?
        ),
        candidate_json: Set(None),
    })
    .on_conflict(
        OnConflict::column(catalog::Column::Id)
            .do_nothing()
            .to_owned()
    )
    .exec_without_returning(connection))?;
    Ok(())
}

pub async fn validate_schema(connection: &impl ConnectionTrait) -> Result<(), StoreError> {
    let row = db!(catalog::Entity::find_by_id(1).one(connection))
        .map_err(|_| StoreError::Schema)?
        .ok_or(StoreError::Schema)?;
    decode(row).map_err(|_| StoreError::Schema)?;
    db!(attempt::Entity::find().count(connection)).map_err(|_| StoreError::Schema)?;
    Ok(())
}

fn encode(catalog: &RouteCatalog) -> Result<String, RouteStoreError> {
    catalog.validate()?;
    let json = serde_json::to_string(catalog).map_err(|_| RouteStoreError::Invalid)?;
    if json.len() > MAX_CATALOG_BYTES {
        return Err(RouteStoreError::Capacity);
    }
    Ok(json)
}
fn decode_catalog(json: &str) -> Result<RouteCatalog, RouteStoreError> {
    if json.len() > MAX_CATALOG_BYTES {
        return Err(RouteStoreError::Schema);
    }
    let value: RouteCatalog = serde_json::from_str(json).map_err(|_| RouteStoreError::Schema)?;
    value.validate().map_err(|_| RouteStoreError::Schema)?;
    Ok(value)
}
fn decode(row: catalog::Model) -> Result<RouteCatalogState, RouteStoreError> {
    if row.schema_version != 1 || row.generation < 0 {
        return Err(RouteStoreError::Schema);
    }
    Ok(RouteCatalogState {
        active: decode_catalog(&row.active_json)?,
        candidate: row
            .candidate_json
            .as_deref()
            .map(decode_catalog)
            .transpose()?,
        generation: row.generation as u64,
    })
}

pub trait RouteStore {
    fn route_catalog(
        &self,
    ) -> impl std::future::Future<Output = Result<RouteCatalogState, RouteStoreError>> + Send;
    fn route_stage_catalog(
        &self,
        candidate: RouteCatalog,
    ) -> impl std::future::Future<Output = Result<(), RouteStoreError>> + Send;
    fn route_reserve_generation(
        &self,
    ) -> impl std::future::Future<Output = Result<RouteCatalogState, RouteStoreError>> + Send;
    fn route_activate_catalog(
        &self,
        ready: &RouteCatalogState,
    ) -> impl std::future::Future<Output = Result<RouteCatalogState, RouteStoreError>> + Send;
    fn route_set_enabled(
        &self,
        node_id: &str,
        enabled: bool,
    ) -> impl std::future::Future<Output = Result<RouteCatalogState, RouteStoreError>> + Send;
    fn route_claim_attempt(
        &self,
        plugin_id: &str,
        request_id: &str,
        next: u64,
    ) -> impl std::future::Future<Output = Result<(), RouteStoreError>> + Send;
}
impl RouteStore for Store {
    async fn route_catalog(&self) -> Result<RouteCatalogState, RouteStoreError> {
        decode(
            db!(catalog::Entity::find_by_id(1).one(self.connection()))?
                .ok_or(RouteStoreError::Schema)?,
        )
    }

    /// The candidate is durable before a supervisor drains the current generation.
    async fn route_stage_catalog(&self, candidate: RouteCatalog) -> Result<(), RouteStoreError> {
        let json = encode(&candidate)?;
        let mut row = db!(catalog::Entity::find_by_id(1).one(self.connection()))?
            .ok_or(RouteStoreError::Schema)?
            .into_active_model();
        row.candidate_json = Set(Some(json));
        db!(row.update(self.connection()))?;
        Ok(())
    }

    /// Reserve an identity before a supervisor starts a new process or direct epoch.
    /// Failed starts consume the identity but cannot replace either configuration.
    async fn route_reserve_generation(&self) -> Result<RouteCatalogState, RouteStoreError> {
        // Reserve SQLite's writer before reading; other pools may write this database.
        let transaction = db!(self
            .connection()
            .begin_with_options(sea_orm::TransactionOptions {
                sqlite_transaction_mode: (self.connection().get_database_backend()
                    == sea_orm::DbBackend::Sqlite)
                    .then_some(sea_orm::SqliteTransactionMode::Immediate),
                ..Default::default()
            }))?;
        let row = db!(catalog::Entity::find_by_id(1).one(&transaction))?
            .ok_or(RouteStoreError::Schema)?;
        #[cfg(all(test, not(target_arch = "wasm32")))]
        super::tests::catalog_read_checkpoint().await;
        let mut state = decode(row.clone())?;
        state.generation = state
            .generation
            .checked_add(1)
            .filter(|n| *n <= i64::MAX as u64)
            .ok_or(RouteStoreError::Capacity)?;
        let mut row = row.into_active_model();
        row.generation = Set(state.generation as i64);
        db!(row.update(&transaction))?;
        db!(transaction.commit())?;
        Ok(state)
    }

    /// Commit exactly the snapshot that passed readiness, after reserving its generation.
    async fn route_activate_catalog(
        &self,
        ready: &RouteCatalogState,
    ) -> Result<RouteCatalogState, RouteStoreError> {
        // Readiness is checked under the same SQLite writer reservation as its commit.
        let transaction = db!(self
            .connection()
            .begin_with_options(sea_orm::TransactionOptions {
                sqlite_transaction_mode: (self.connection().get_database_backend()
                    == sea_orm::DbBackend::Sqlite)
                    .then_some(sea_orm::SqliteTransactionMode::Immediate),
                ..Default::default()
            }))?;
        let row = db!(catalog::Entity::find_by_id(1).one(&transaction))?
            .ok_or(RouteStoreError::Schema)?;
        #[cfg(all(test, not(target_arch = "wasm32")))]
        super::tests::catalog_read_checkpoint().await;
        let mut state = decode(row.clone())?;
        if state != *ready {
            return Err(RouteStoreError::Invalid);
        }
        if state.generation == 0 {
            return Err(RouteStoreError::Invalid);
        }
        if let Some(candidate) = state.candidate.take() {
            state.active = candidate;
        }
        let mut row = row.into_active_model();
        row.active_json = Set(encode(&state.active)?);
        row.candidate_json = Set(None);
        row.generation = Set(state.generation as i64);
        db!(row.update(&transaction))?;
        db!(transaction.commit())?;
        Ok(state)
    }

    /// Disable persists before controller I/O; a failed controller cannot re-enable on restart.
    async fn route_set_enabled(
        &self,
        node_id: &str,
        enabled: bool,
    ) -> Result<RouteCatalogState, RouteStoreError> {
        // Reserve SQLite's writer before reading; revocation can concurrently
        // wake a `weft-ingest` writer on another pool for this same database file.
        let transaction = db!(self
            .connection()
            .begin_with_options(sea_orm::TransactionOptions {
                sqlite_transaction_mode: (self.connection().get_database_backend()
                    == sea_orm::DbBackend::Sqlite)
                    .then_some(sea_orm::SqliteTransactionMode::Immediate),
                ..Default::default()
            }))?;
        let row = db!(catalog::Entity::find_by_id(1).one(&transaction))?
            .ok_or(RouteStoreError::Schema)?;
        let mut state = decode(row.clone())?;
        if node_id == "direct" {
            state.active.direct_enabled = enabled;
            if let Some(candidate) = &mut state.candidate {
                candidate.direct_enabled = enabled;
            }
        } else {
            let node = state
                .active
                .nodes
                .iter_mut()
                .find(|node| node.id == node_id)
                .ok_or(RouteStoreError::NotFound)?;
            node.enabled = enabled;
            if let Some(candidate) = &mut state.candidate
                && let Some(node) = candidate.nodes.iter_mut().find(|node| node.id == node_id)
            {
                node.enabled = enabled;
            }
        }
        let mut row = row.into_active_model();
        row.active_json = Set(encode(&state.active)?);
        row.candidate_json = Set(state.candidate.as_ref().map(encode).transpose()?);
        db!(row.update(&transaction))?;
        db!(transaction.commit())?;
        Ok(state)
    }

    /// Receipts are retained. A different node always needs a strictly newer attempt.
    async fn route_claim_attempt(
        &self,
        plugin_id: &str,
        request_id: &str,
        next: u64,
    ) -> Result<(), RouteStoreError> {
        validate_route_id(plugin_id)?;
        validate_route_id(request_id)?;
        if next == 0 || next > i64::MAX as u64 {
            return Err(RouteStoreError::Invalid);
        }
        // Take SQLite's writer reservation before reading the attempt fence. A deferred
        // read cannot upgrade while another pool owns a `weft-ingest` write transaction.
        let transaction = db!(self
            .connection()
            .begin_with_options(sea_orm::TransactionOptions {
                sqlite_transaction_mode: (self.connection().get_database_backend()
                    == sea_orm::DbBackend::Sqlite)
                    .then_some(sea_orm::SqliteTransactionMode::Immediate),
                ..Default::default()
            }))?;
        let key = (plugin_id.to_owned(), request_id.to_owned());
        match db!(attempt::Entity::find_by_id(key).one(&transaction))? {
            Some(row) => {
                if next <= row.attempt as u64 {
                    return Err(RouteStoreError::StaleAttempt);
                }
                let mut row = row.into_active_model();
                row.attempt = Set(next as i64);
                db!(row.update(&transaction))?;
            }
            None => {
                if db!(attempt::Entity::find().count(&transaction))? >= MAX_ROUTE_REQUESTS {
                    return Err(RouteStoreError::Capacity);
                }
                db!(attempt::Entity::insert(attempt::ActiveModel {
                    plugin_id: Set(plugin_id.to_owned()),
                    request_id: Set(request_id.to_owned()),
                    attempt: Set(next as i64),
                })
                .exec_without_returning(&transaction))?;
            }
        }
        db!(transaction.commit())?;
        Ok(())
    }
}
