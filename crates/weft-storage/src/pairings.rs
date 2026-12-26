//! Single-user pairing persistence. Credentials are stored in plaintext by user agreement; only PairingState is exposed to the UI.
use crate::{Store, StoreError, WriterFence, repository::db};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait, PaginatorTrait, QueryFilter,
    QueryOrder, QuerySelect, Schema, Set,
    sea_query::{Expr, OnConflict},
};
use std::{fmt, net::IpAddr};

pub const MAX_PAIRINGS: u64 = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PairingRoute {
    Https,
    SshLoopback,
}
impl PairingRoute {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Https => "https",
            Self::SshLoopback => "ssh_loopback",
        }
    }
}
impl TryFrom<&str> for PairingRoute {
    type Error = PairingError;
    fn try_from(value: &str) -> Result<Self, Self::Error> {
        match value {
            "https" => Ok(Self::Https),
            "ssh_loopback" => Ok(Self::SshLoopback),
            _ => Err(PairingError::InvalidRoute),
        }
    }
}

/// Contains credentials for trusted local Rust callers only; Debug omits tokens and certificates.
#[derive(Clone, PartialEq, Eq)]
pub struct PairingRecord {
    pub id: String,
    pub app_id: String,
    pub workspace_id: String,
    pub base_url: String,
    /// HTTPS: an empty string uses the native built-in Mozilla CA roots or browser trust store; otherwise, an explicit PEM.
    /// Does not change HTTPS routing or disable TLS verification; must be empty for SSH loopback.
    pub trusted_cert_pem: String,
    pub bearer_token: String,
    pub route: PairingRoute,
    pub enabled: bool,
}
impl fmt::Debug for PairingRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Do not echo even unvalidated URLs or namespaces: malicious input could embed credentials in them.
        f.debug_struct("PairingRecord").finish_non_exhaustive()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PairingState {
    pub id: String,
    pub app_id: String,
    pub workspace_id: String,
    pub base_url: String,
    pub route: PairingRoute,
    pub enabled: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum PairingError {
    #[error(
        "pairing namespace and id require 1..128 ASCII letters, digits, dots, hyphens or underscores"
    )]
    InvalidNamespace,
    #[error("pairing requires an HTTPS origin or a numeric HTTP loopback origin for ssh_loopback")]
    InvalidUrl,
    #[error("pairing certificate PEM format is invalid for this route")]
    InvalidCertificate,
    #[error("pairing token requires 32..512 bearer-token characters")]
    InvalidToken,
    #[error("pairing route must be https or ssh_loopback")]
    InvalidRoute,
    #[error("pairing already exists")]
    AlreadyExists,
    #[error("pairing capacity reached (64 records including disabled)")]
    Capacity,
    #[error("pairing database writer epoch is fenced")]
    Fenced,
    #[error("pairing database operation failed")]
    Database,
}
impl From<sea_orm::DbErr> for PairingError {
    fn from(_: sea_orm::DbErr) -> Self {
        // Do not retain the database error source; driver errors may contain URLs, SQL parameters, and credentials.
        Self::Database
    }
}

impl PairingRecord {
    pub fn validate(&self) -> Result<(), PairingError> {
        self.validate_endpoint()?;
        if !(32..=512).contains(&self.bearer_token.len())
            || !self
                .bearer_token
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-._~+/=".contains(&b))
        {
            return Err(PairingError::InvalidToken);
        }
        Ok(())
    }

    /// Validate the public endpoint before a user decides whether to provide credentials.
    pub fn validate_endpoint(&self) -> Result<(), PairingError> {
        validate_key(&self.app_id, &self.workspace_id, &self.id)?;
        validate_origin(&self.base_url, self.route)?;
        match self.route {
            PairingRoute::Https => {
                // Only an exactly empty string selects default trust; invalid nonempty PEM never falls back to public roots or plaintext.
                if !self.trusted_cert_pem.is_empty() {
                    validate_pem(&self.trusted_cert_pem)?;
                }
            }
            PairingRoute::SshLoopback if !self.trusted_cert_pem.is_empty() => {
                return Err(PairingError::InvalidCertificate);
            }
            PairingRoute::SshLoopback => {}
        }
        Ok(())
    }

    /// Use only with validated records; UI lists use pairing_list rather than serializing credential records directly.
    pub fn state(&self) -> PairingState {
        PairingState {
            id: self.id.clone(),
            app_id: self.app_id.clone(),
            workspace_id: self.workspace_id.clone(),
            base_url: self.base_url.clone(),
            route: self.route,
            enabled: self.enabled,
        }
    }
}

impl Store {
    /// Atomically replace the same namespace/id. enabled=false retains credentials, but callers must not connect automatically.
    pub async fn pairing_save(&self, record: PairingRecord) -> Result<PairingState, PairingError> {
        self.write_pairing(record, true).await
    }

    /// A first pairing must not replace an existing record, even if disabled.
    pub async fn pairing_create(
        &self,
        record: PairingRecord,
    ) -> Result<PairingState, PairingError> {
        self.write_pairing(record, false).await
    }

    async fn write_pairing(
        &self,
        record: PairingRecord,
        replace: bool,
    ) -> Result<PairingState, PairingError> {
        record.validate()?;
        if matches!(self.writer_fence(), WriterFence::ReadOnly) {
            return Err(PairingError::Fenced);
        }
        let state = record.state();
        let transaction = crate::ledger::begin(&self.connection).await?;
        let result = async {
            self.verify_writer_fence(&transaction)
                .await
                .map_err(pairing_fence_error)?;
            lock_capacity(&transaction).await?;
            let exists = db!(entity::Entity::find_by_id((
                record.app_id.clone(),
                record.workspace_id.clone(),
                record.id.clone()
            ))
            .one(&transaction))?
            .is_some();
            if exists && !replace {
                return Err(PairingError::AlreadyExists);
            }
            if !exists && db!(entity::Entity::find().count(&transaction))? >= MAX_PAIRINGS {
                return Err(PairingError::Capacity);
            }
            db!(entity::Entity::insert(entity::ActiveModel {
                app_id: Set(record.app_id),
                workspace_id: Set(record.workspace_id),
                id: Set(record.id),
                base_url: Set(record.base_url),
                trusted_cert_pem: Set(record.trusted_cert_pem),
                bearer_token: Set(record.bearer_token),
                route: Set(record.route.as_str().to_owned()),
                enabled: Set(record.enabled),
            })
            .on_conflict(
                OnConflict::columns([
                    entity::Column::AppId,
                    entity::Column::WorkspaceId,
                    entity::Column::Id,
                ])
                .update_columns([
                    entity::Column::BaseUrl,
                    entity::Column::TrustedCertPem,
                    entity::Column::BearerToken,
                    entity::Column::Route,
                    entity::Column::Enabled,
                ])
                .to_owned()
            )
            .exec_without_returning(&transaction))?;
            Ok(state)
        }
        .await;
        finish(transaction, result).await
    }

    /// For startup recovery by trusted Rust code only. Returns enabled credentials across namespaces; never expose through RPC/FFI/UI.
    pub async fn pairing_restore(&self) -> Result<Vec<PairingRecord>, PairingError> {
        let rows = db!(entity::Entity::find()
            .filter(entity::Column::Enabled.eq(true))
            .order_by_asc(entity::Column::AppId)
            .order_by_asc(entity::Column::WorkspaceId)
            .order_by_asc(entity::Column::Id)
            .limit(MAX_PAIRINGS + 1)
            .all(&self.connection))?;
        if rows.len() as u64 > MAX_PAIRINGS {
            return Err(PairingError::Capacity);
        }
        rows.into_iter().map(from_row).collect()
    }

    pub async fn pairing_list(
        &self,
        app_id: &str,
        workspace_id: &str,
    ) -> Result<Vec<PairingState>, PairingError> {
        validate_namespace(app_id)?;
        validate_namespace(workspace_id)?;
        let rows = db!(entity::Entity::find()
            .filter(entity::Column::AppId.eq(app_id))
            .filter(entity::Column::WorkspaceId.eq(workspace_id))
            .order_by_asc(entity::Column::Id)
            .all(&self.connection))?;
        rows.into_iter()
            .map(|row| from_row(row).map(|record| record.state()))
            .collect()
    }

    /// For credential access by trusted local Rust code only; never map directly to remote RPC or UI state.
    pub async fn pairing_get(
        &self,
        app_id: &str,
        workspace_id: &str,
        id: &str,
    ) -> Result<Option<PairingRecord>, PairingError> {
        validate_key(app_id, workspace_id, id)?;
        db!(entity::Entity::find_by_id((
            app_id.to_owned(),
            workspace_id.to_owned(),
            id.to_owned()
        ))
        .one(&self.connection))?
        .map(from_row)
        .transpose()
    }

    /// Return whether a record was deleted; return false if absent and never delete across namespaces.
    pub async fn pairing_delete(
        &self,
        app_id: &str,
        workspace_id: &str,
        id: &str,
    ) -> Result<bool, PairingError> {
        validate_key(app_id, workspace_id, id)?;
        if matches!(self.writer_fence(), WriterFence::ReadOnly) {
            return Err(PairingError::Fenced);
        }
        let transaction = crate::ledger::begin(&self.connection).await?;
        let result = async {
            self.verify_writer_fence(&transaction)
                .await
                .map_err(pairing_fence_error)?;
            lock_capacity(&transaction).await?;
            Ok(db!(entity::Entity::delete_by_id((
                app_id.to_owned(),
                workspace_id.to_owned(),
                id.to_owned()
            ))
            .exec(&transaction))?
            .rows_affected
                != 0)
        }
        .await;
        finish(transaction, result).await
    }
}

fn pairing_fence_error(error: StoreError) -> PairingError {
    match error {
        StoreError::Fenced => PairingError::Fenced,
        _ => PairingError::Database,
    }
}

async fn lock_capacity(transaction: &DatabaseTransaction) -> Result<(), PairingError> {
    // UPDATE acquires the PG row lock or SQLite write lock before reading capacity, serializing creation and deletion across connections.
    // The separate guard row leaves document state unchanged and requires neither an in-process Mutex nor raw SQL.
    let result = db!(guard::Entity::update_many()
        .col_expr(guard::Column::Id, Expr::value(1))
        .filter(guard::Column::Id.eq(1))
        .exec(transaction))?;
    if result.rows_affected != 1 {
        return Err(PairingError::Database);
    }
    Ok(())
}
async fn finish<T>(
    transaction: DatabaseTransaction,
    result: Result<T, PairingError>,
) -> Result<T, PairingError> {
    match result {
        Ok(value) => {
            db!(transaction.commit())?;
            Ok(value)
        }
        Err(error) => {
            db!(transaction.rollback())?;
            Err(error)
        }
    }
}

/// Called within the existing Store bootstrap transaction, not during a normal PG open.
pub(crate) async fn create_schema(
    connection: &impl ConnectionTrait,
) -> Result<(), crate::StoreError> {
    let schema = Schema::new(connection.get_database_backend());
    db!(connection.execute(
        schema
            .create_table_from_entity(guard::Entity)
            .if_not_exists()
    ))?;
    db!(guard::Entity::insert(guard::ActiveModel { id: Set(1) })
        .on_conflict(
            OnConflict::column(guard::Column::Id)
                .do_nothing()
                .to_owned()
        )
        .exec_without_returning(connection))?;
    db!(connection.execute(
        schema
            .create_table_from_entity(entity::Entity)
            .if_not_exists()
    ))?;
    Ok(())
}

/// A normal open only checks that the tables and all columns exist; it does not create tables.
pub(crate) async fn check_schema(
    connection: &impl ConnectionTrait,
) -> Result<(), crate::StoreError> {
    db!(guard::Entity::find_by_id(1).one(connection))
        .map_err(|_| crate::StoreError::Schema)?
        .ok_or(crate::StoreError::Schema)?;
    db!(entity::Entity::find().limit(1).all(connection)).map_err(|_| crate::StoreError::Schema)?;
    Ok(())
}

fn from_row(row: entity::Model) -> Result<PairingRecord, PairingError> {
    let record = PairingRecord {
        id: row.id,
        app_id: row.app_id,
        workspace_id: row.workspace_id,
        base_url: row.base_url,
        trusted_cert_pem: row.trusted_cert_pem,
        bearer_token: row.bearer_token,
        route: PairingRoute::try_from(row.route.as_str())?,
        enabled: row.enabled,
    };
    record.validate()?;
    Ok(record)
}

fn validate_key(app_id: &str, workspace_id: &str, id: &str) -> Result<(), PairingError> {
    validate_namespace(app_id)?;
    validate_namespace(workspace_id)?;
    validate_namespace(id)
}
fn validate_namespace(value: &str) -> Result<(), PairingError> {
    if value.is_empty()
        || value.len() > 128
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
    {
        return Err(PairingError::InvalidNamespace);
    }
    Ok(())
}

// Storage adds no URL/crypto dependency; accept a strict subset of origins, excluding paths, escapes, and credentials.
// The actual HTTPS transport must still use rustls to validate certificate DER, the trust chain, and the URL hostname.
fn validate_origin(value: &str, route: PairingRoute) -> Result<(), PairingError> {
    let scheme = match route {
        PairingRoute::Https => "https://",
        PairingRoute::SshLoopback => "http://",
    };
    let authority = value.strip_prefix(scheme).ok_or(PairingError::InvalidUrl)?;
    let authority = authority.strip_suffix('/').unwrap_or(authority);
    if authority.is_empty()
        || value.len() > 2048
        || !authority.is_ascii()
        || authority
            .bytes()
            .any(|b| b.is_ascii_control() || b.is_ascii_whitespace() || b"/@?#\\%".contains(&b))
    {
        return Err(PairingError::InvalidUrl);
    }
    let (host, port) = if let Some(bracketed) = authority.strip_prefix('[') {
        let (host, suffix) = bracketed.split_once(']').ok_or(PairingError::InvalidUrl)?;
        if host.parse::<std::net::Ipv6Addr>().is_err() {
            return Err(PairingError::InvalidUrl);
        }
        let port = if suffix.is_empty() {
            None
        } else {
            Some(suffix.strip_prefix(':').ok_or(PairingError::InvalidUrl)?)
        };
        (host, port)
    } else {
        match authority.split_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (authority, None),
        }
    };
    if let Some(port) = port
        && (port.is_empty()
            || !port.bytes().all(|b| b.is_ascii_digit())
            || port.parse::<u16>().ok().filter(|p| *p > 0).is_none())
    {
        return Err(PairingError::InvalidUrl);
    }
    if let Ok(ip) = host.parse::<IpAddr>() {
        if route == PairingRoute::SshLoopback && !ip.is_loopback() {
            return Err(PairingError::InvalidUrl);
        }
        return Ok(());
    }
    if route == PairingRoute::SshLoopback
        || host.is_empty()
        || host.len() > 253
        || host.bytes().all(|b| b.is_ascii_digit() || b == b'.')
        || host.split('.').any(|label| {
            label.is_empty()
                || label.len() > 63
                || label.starts_with('-')
                || label.ends_with('-')
                || !label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
    {
        return Err(PairingError::InvalidUrl);
    }
    Ok(())
}

/// Checks only the bounded PEM envelope and base64 format; does not replace rustls X.509 or trust validation.
fn validate_pem(value: &str) -> Result<(), PairingError> {
    if value.is_empty() || value.len() > 65_536 || !value.is_ascii() {
        return Err(PairingError::InvalidCertificate);
    }
    let mut rest = value.trim_matches(['\r', '\n']);
    let mut count = 0;
    while !rest.is_empty() {
        rest = rest
            .strip_prefix("-----BEGIN CERTIFICATE-----")
            .ok_or(PairingError::InvalidCertificate)?;
        let (body, tail) = rest
            .split_once("-----END CERTIFICATE-----")
            .ok_or(PairingError::InvalidCertificate)?;
        let encoded: Vec<u8> = body
            .bytes()
            .filter(|b| !matches!(*b, b'\r' | b'\n'))
            .collect();
        let padding = encoded.iter().rev().take_while(|b| **b == b'=').count();
        if encoded.is_empty()
            || !encoded.len().is_multiple_of(4)
            || padding > 2
            || !encoded[..encoded.len() - padding]
                .iter()
                .all(|b| b.is_ascii_alphanumeric() || b"+/".contains(b))
        {
            return Err(PairingError::InvalidCertificate);
        }
        count += 1;
        if count > 16 {
            return Err(PairingError::InvalidCertificate);
        }
        rest = tail.trim_start_matches(['\r', '\n']);
    }
    if count == 0 {
        return Err(PairingError::InvalidCertificate);
    }
    Ok(())
}

mod guard {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_pairing_guard")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: i32,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(crate) mod entity {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_pairing")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub app_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub workspace_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: String,
        pub base_url: String,
        #[sea_orm(column_type = "Text")]
        pub trusted_cert_pem: String,
        #[sea_orm(column_type = "Text")]
        pub bearer_token: String,
        pub route: String,
        pub enabled: bool,
    }
    impl std::fmt::Debug for Model {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("PairingModel").finish_non_exhaustive()
        }
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;

    fn record() -> PairingRecord {
        PairingRecord {
            id: "cloud".into(),
            app_id: "trove".into(),
            workspace_id: "personal".into(),
            base_url: "http://127.0.0.1:8787".into(),
            trusted_cert_pem: String::new(),
            bearer_token: "test-only-pairing-token-0123456789abcdef".into(),
            route: PairingRoute::SshLoopback,
            enabled: true,
        }
    }

    #[test]
    fn route_and_credential_boundaries_are_checked_without_echoing_input() {
        let mut value = record();
        value.validate().unwrap();
        for token in [
            "x".repeat(31),
            "x".repeat(513),
            "x".repeat(32) + "\n",
            "x".repeat(32) + " secret",
        ] {
            value.bearer_token = token;
            let error = value.validate().unwrap_err();
            assert_eq!(error, PairingError::InvalidToken);
            assert!(!format!("{error:?} {error} {value:?}").contains(&value.bearer_token));
        }
        for len in [32, 512] {
            value.bearer_token = "x".repeat(len);
            value.validate().unwrap();
        }
        value.trusted_cert_pem = "SECRET CERT MATERIAL".into();
        assert_eq!(value.validate(), Err(PairingError::InvalidCertificate));
        assert!(!format!("{value:?}").contains("SECRET"));
        value = record();
        for id in ["", "trove/aster", "a?token=secret", "a\n", "工作区"] {
            value.app_id = id.into();
            assert_eq!(value.validate(), Err(PairingError::InvalidNamespace));
        }
        assert_eq!(
            PairingRoute::try_from("ssh_loopback"),
            Ok(PairingRoute::SshLoopback)
        );
        assert_eq!(
            PairingRoute::try_from("http"),
            Err(PairingError::InvalidRoute)
        );
    }

    #[test]
    fn ssh_requires_numeric_loopback_and_explicit_pem_requires_valid_format() {
        for url in [
            "http://127.0.0.1:8787",
            "http://[::1]:8787/",
            "http://127.3.2.1",
        ] {
            validate_origin(url, PairingRoute::SshLoopback).unwrap();
        }
        for url in [
            "http://localhost:8787",
            "http://0.0.0.0:8787",
            "http://[::]:8787",
            "http://[::ffff:127.0.0.1]:8787",
            "http://192.0.2.21:8787",
            "https://127.0.0.1:8787",
            "http://127.0.0.1.evil:8787",
            "http://127.1:8787",
            "http://2130706433:8787",
            "http://user:secret@127.0.0.1:8787",
            "http://127.0.0.1:8787/?secret",
            "http://127.0.0.1:8787/#secret",
            "http://127.0.0.1:8787/path",
            "http://127.0.0.1:0",
            "http://127.0.0.1:65536",
            "http://127.0.0.1:8787\\evil",
            "http://127.0.0.1%00:8787",
            "http://127.0.0.1:\n8787",
        ] {
            assert_eq!(
                validate_origin(url, PairingRoute::SshLoopback),
                Err(PairingError::InvalidUrl)
            );
        }
        for url in [
            "https://nas.example:8787",
            "https://192.0.2.21:8787/",
            "https://[::1]",
        ] {
            validate_origin(url, PairingRoute::Https).unwrap();
        }
        for pem in [
            "",
            "not a certificate",
            "-----BEGIN PUBLIC KEY-----\nAAAA\n-----END PUBLIC KEY-----",
            "-----BEGIN CERTIFICATE-----\n!===\n-----END CERTIFICATE-----",
        ] {
            assert_eq!(validate_pem(pem), Err(PairingError::InvalidCertificate));
        }
        // Valid formatting does not imply valid X.509; the transport validates certificate semantics with rustls.
        validate_pem("-----BEGIN CERTIFICATE-----\nAQID\n-----END CERTIFICATE-----\n").unwrap();
    }

    #[test]
    fn https_default_trust_is_explicit_empty_pem_and_never_plaintext() {
        let mut value = record();
        value.route = PairingRoute::Https;
        value.base_url = "https://pair.example.org".into();
        value.validate().unwrap();
        assert_eq!(value.state().route, PairingRoute::Https);
        for pem in [
            " ",
            "\n",
            "\r\n",
            "not a certificate",
            "-----BEGIN CERTIFICATE-----\n!===\n-----END CERTIFICATE-----",
        ] {
            value.trusted_cert_pem = pem.into();
            assert_eq!(value.validate(), Err(PairingError::InvalidCertificate));
        }
        // Storage checks PEM formatting; the transport must still validate X.509, the hostname, and trust.
        value.trusted_cert_pem =
            "-----BEGIN CERTIFICATE-----\nAQID\n-----END CERTIFICATE-----\n".into();
        value.validate().unwrap();
        value.trusted_cert_pem.clear();
        for url in [
            "http://pair.example.org",
            "http://127.0.0.1:8787",
            "http://[::1]:8787",
        ] {
            value.base_url = url.into();
            assert_eq!(value.validate(), Err(PairingError::InvalidUrl));
        }
    }

    #[tokio::test]
    async fn https_default_trust_survives_save_and_restore_without_route_downgrade() {
        let directory = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite://{}",
            directory.path().join("default-trust.db").display()
        );
        let mut value = record();
        value.route = PairingRoute::Https;
        value.base_url = "https://pair.example.org".into();
        let store = Store::open(&url).await.unwrap();
        assert_eq!(
            store.pairing_save(value.clone()).await.unwrap(),
            value.state()
        );
        let mut invalid = value.clone();
        invalid.trusted_cert_pem = "bad explicit certificate".into();
        assert_eq!(
            store.pairing_save(invalid).await,
            Err(PairingError::InvalidCertificate)
        );
        store.close().await.unwrap();
        let store = Store::open(&url).await.unwrap();
        assert_eq!(
            store
                .pairing_get(&value.app_id, &value.workspace_id, &value.id)
                .await
                .unwrap(),
            Some(value.clone())
        );
        assert_eq!(
            store
                .pairing_list(&value.app_id, &value.workspace_id)
                .await
                .unwrap(),
            vec![value.state()]
        );
        assert_eq!(store.pairing_restore().await.unwrap(), vec![value]);
        store.close().await.unwrap();
    }

    async fn persistence_and_namespace(url: &str) {
        let mut value = record();
        value.workspace_id = uuid::Uuid::now_v7().to_string();
        let store = Store::open(url).await.unwrap();
        let state = store.pairing_save(value.clone()).await.unwrap();
        let mut collision = value.clone();
        collision.bearer_token = "enrollment-test-token-0123456789abcdef".into();
        assert_eq!(
            store.pairing_create(collision).await,
            Err(PairingError::AlreadyExists)
        );
        assert!(!format!("{state:?}").contains(&value.bearer_token));
        assert_eq!(
            store
                .pairing_get("trove", &value.workspace_id, "cloud")
                .await
                .unwrap(),
            Some(value.clone())
        );
        let mut aster = value.clone();
        aster.app_id = "aster".into();
        aster.bearer_token = "different-test-only-token-0123456789abcdef".into();
        store.pairing_save(aster.clone()).await.unwrap();
        let restored = store.pairing_restore().await.unwrap();
        assert!(restored.contains(&value));
        assert!(restored.contains(&aster));
        assert!(
            store
                .pairing_get("trove", "another-workspace", "cloud")
                .await
                .unwrap()
                .is_none()
        );
        value.enabled = false;
        value.bearer_token = "rotated-test-only-token-0123456789abcdef".into();
        store.pairing_save(value.clone()).await.unwrap();
        let mut invalid = value.clone();
        invalid.bearer_token = "bad".into();
        assert_eq!(
            store.pairing_save(invalid).await,
            Err(PairingError::InvalidToken)
        );
        assert_eq!(
            store
                .pairing_list("trove", &value.workspace_id)
                .await
                .unwrap(),
            vec![value.state()]
        );
        store.close().await.unwrap();
        let store = Store::open(url).await.unwrap();
        let restored = store.pairing_restore().await.unwrap();
        assert!(
            !restored
                .iter()
                .any(|r| r.app_id == "trove" && r.workspace_id == value.workspace_id)
        );
        assert!(restored.contains(&aster));
        assert_eq!(
            store
                .pairing_get("trove", &value.workspace_id, "cloud")
                .await
                .unwrap(),
            Some(value.clone())
        );
        assert_eq!(
            store
                .pairing_get("aster", &value.workspace_id, "cloud")
                .await
                .unwrap(),
            Some(aster)
        );
        assert!(
            !store
                .pairing_delete("trove", "another-workspace", "cloud")
                .await
                .unwrap()
        );
        assert!(
            store
                .pairing_delete("trove", &value.workspace_id, "cloud")
                .await
                .unwrap()
        );
        assert!(
            !store
                .pairing_delete("trove", &value.workspace_id, "cloud")
                .await
                .unwrap()
        );
        assert_eq!(
            store
                .pairing_list("aster", &value.workspace_id)
                .await
                .unwrap()
                .len(),
            1
        );
        assert!(
            store
                .pairing_delete("aster", &value.workspace_id, "cloud")
                .await
                .unwrap()
        );
        store.close().await.unwrap();
    }

    #[tokio::test]
    async fn sqlite_pairing_survives_restart_and_preserves_namespaces() {
        let directory = tempfile::tempdir().unwrap();
        persistence_and_namespace(&format!(
            "sqlite://{}",
            directory.path().join("pairings.db").display()
        ))
        .await;
    }

    #[tokio::test]
    async fn concurrent_first_pairs_cannot_replace_the_winner_or_reenable_a_disabled_peer() {
        let directory = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", directory.path().join("create.db").display());
        let a = Store::open(&url).await.unwrap();
        let b = Store::open(&url).await.unwrap();
        let left = record();
        let mut right = left.clone();
        right.bearer_token = "second-enrollment-test-0123456789abcdef".into();
        let (one, two) = tokio::join!(
            a.pairing_create(left.clone()),
            b.pairing_create(right.clone())
        );
        let winner = match (one, two) {
            (Ok(_), Err(PairingError::AlreadyExists)) => left,
            (Err(PairingError::AlreadyExists), Ok(_)) => right,
            other => panic!("expected exactly one writer, got {other:?}"),
        };
        let read = || a.pairing_get("trove", &winner.workspace_id, &winner.id);
        assert_eq!(read().await.unwrap(), Some(winner.clone()));
        let mut disabled = winner.clone();
        disabled.enabled = false;
        a.pairing_save(disabled.clone()).await.unwrap();
        assert_eq!(
            b.pairing_create(winner.clone()).await,
            Err(PairingError::AlreadyExists)
        );
        assert_eq!(read().await.unwrap(), Some(disabled));
        b.close().await.unwrap();
        a.close().await.unwrap();
    }

    async fn capacity_race(url: &str) {
        let a = Store::open(url).await.unwrap();
        let b = Store::open(url).await.unwrap();
        assert_eq!(
            entity::Entity::find().count(&a.connection).await.unwrap(),
            0,
            "capacity fixture must start empty"
        );
        let mut value = record();
        value.workspace_id = uuid::Uuid::now_v7().to_string();
        // Disabled pairings also consume capacity, and all namespaces share the limit.
        value.enabled = false;
        for index in 0..MAX_PAIRINGS - 1 {
            value.id = format!("slot-{index}");
            a.pairing_save(value.clone()).await.unwrap();
        }
        let mut left = value.clone();
        left.id = "contender".into();
        left.app_id = "left".into();
        let mut right = left.clone();
        right.app_id = "right".into();
        let (one, two) = tokio::join!(a.pairing_save(left), b.pairing_save(right));
        assert_eq!(usize::from(one.is_ok()) + usize::from(two.is_ok()), 1);
        assert_eq!(one.err().or(two.err()), Some(PairingError::Capacity));
        assert_eq!(
            entity::Entity::find().count(&a.connection).await.unwrap(),
            MAX_PAIRINGS
        );
        // Existing pairings can still be updated at capacity; reject new ones without overwriting other entries.
        value.enabled = true;
        a.pairing_save(value.clone()).await.unwrap();
        assert_eq!(a.pairing_restore().await.unwrap(), vec![value.clone()]);
        assert!(
            a.pairing_delete(&value.app_id, &value.workspace_id, &value.id)
                .await
                .unwrap()
        );
        value.id = "replacement".into();
        a.pairing_save(value.clone()).await.unwrap();
        assert_eq!(
            entity::Entity::find().count(&a.connection).await.unwrap(),
            MAX_PAIRINGS
        );
        // Clean up only this fixture's namespace, leaving other test data intact.
        for app in ["trove", "left", "right"] {
            for state in a.pairing_list(app, &value.workspace_id).await.unwrap() {
                a.pairing_delete(app, &value.workspace_id, &state.id)
                    .await
                    .unwrap();
            }
        }
        a.close().await.unwrap();
        b.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn sqlite_capacity_is_global_and_transactional_across_connections() {
        let directory = tempfile::tempdir().unwrap();
        capacity_race(&format!(
            "sqlite://{}",
            directory.path().join("capacity.db").display()
        ))
        .await;
    }

    #[cfg(feature = "postgres")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires an empty isolated WEFT_TEST_DATABASE_URL; run without concurrent fixture tests"]
    async fn postgres_capacity_is_global_and_transactional_across_pools() {
        let url =
            std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL test database");
        Store::migrate(&url).await.unwrap();
        capacity_race(&url).await;
    }

    #[cfg(feature = "postgres")]
    #[tokio::test]
    #[ignore = "requires an isolated WEFT_TEST_DATABASE_URL; runs explicit migration"]
    async fn postgres_pairing_uses_the_same_persistence_contract() {
        let url =
            std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL test database");
        Store::migrate(&url).await.unwrap();
        persistence_and_namespace(&url).await;
    }
}

/// Return whether an existing pairing is enabled, on the caller's transaction.
pub async fn require_enabled_in(
    tx: &sea_orm::DatabaseTransaction,
    space: &crate::items::ItemSpaceKey,
    pairing_id: &str,
) -> Result<Option<bool>, sea_orm::DbErr> {
    Ok(db!(entity::Entity::find_by_id((
        space.app_id.clone(),
        space.workspace_id.clone(),
        pairing_id.to_owned()
    ))
    .one(tx))?
    .map(|row| row.enabled))
}
