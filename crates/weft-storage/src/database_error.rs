//! Bounded database diagnostics with an explicitly private raw cause boundary.
use sea_orm::{ConnAcquireErr, DbErr, RuntimeErr};
use serde::{Deserialize, Serialize};
use std::{fmt, sync::Arc};

/// The ORM operation that failed; no SQL, parameters, or driver messages.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DatabaseCategory {
    PoolTimeout,
    PoolClosed,
    Connection,
    Execution,
    Query,
    Conversion,
    RecordNotFound,
    RecordNotInserted,
    RecordNotUpdated,
    Migration,
    Internal,
}

impl DatabaseCategory {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::PoolTimeout => "pool_timeout",
            Self::PoolClosed => "pool_closed",
            Self::Connection => "connection",
            Self::Execution => "execution",
            Self::Query => "query",
            Self::Conversion => "conversion",
            Self::RecordNotFound => "record_not_found",
            Self::RecordNotInserted => "record_not_inserted",
            Self::RecordNotUpdated => "record_not_updated",
            Self::Migration => "migration",
            Self::Internal => "internal",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DatabaseBackend {
    Sqlite,
    Postgres,
}

impl DatabaseBackend {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Sqlite => "sqlite",
            Self::Postgres => "postgres",
        }
    }
}

/// An actual driver code, labelled by its known backend. The value is bounded
/// and validated even when decoded from a remote Item error.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "CodeFields")]
pub struct DatabaseCode {
    backend: DatabaseBackend,
    value: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CodeFields {
    backend: DatabaseBackend,
    value: String,
}

impl TryFrom<CodeFields> for DatabaseCode {
    type Error = &'static str;

    fn try_from(fields: CodeFields) -> Result<Self, Self::Error> {
        let valid = match fields.backend {
            DatabaseBackend::Sqlite => fields
                .value
                .parse::<i32>()
                .is_ok_and(|code| code > 0 && code.to_string() == fields.value),
            DatabaseBackend::Postgres => {
                fields.value.len() == 5
                    && fields
                        .value
                        .bytes()
                        .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
            }
        };
        if !valid {
            return Err("invalid database diagnostic code");
        }
        Ok(Self {
            backend: fields.backend,
            value: fields.value,
        })
    }
}

impl DatabaseCode {
    pub fn backend(&self) -> DatabaseBackend {
        self.backend
    }

    /// SQLite's extended numeric result code or PostgreSQL's SQLSTATE.
    pub fn value(&self) -> &str {
        &self.value
    }
}

/// A safe error-chain boundary. Formatting and serialization expose only the
/// category and validated driver code; `source()` deliberately stops here.
///
/// The original DbErr remains available for explicit in-process inspection via
/// `private_cause()`. It must never be passed to ordinary logging or RPC output.
/// Deserialized errors contain diagnostics only, without a fabricated cause.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DatabaseError {
    category: DatabaseCategory,
    code: Option<DatabaseCode>,
    #[serde(skip)]
    cause: Option<Arc<DbErr>>,
}

impl DatabaseError {
    pub fn category(&self) -> DatabaseCategory {
        self.category
    }

    pub fn code(&self) -> Option<&DatabaseCode> {
        self.code.as_ref()
    }

    /// Explicit access to sensitive driver data. Do not format, serialize, or
    /// attach this value as a source to a public error or tracing event.
    pub fn private_cause(&self) -> Option<&DbErr> {
        self.cause.as_deref()
    }
}

impl From<DbErr> for DatabaseError {
    fn from(cause: DbErr) -> Self {
        let category = match &cause {
            DbErr::ConnectionAcquire(ConnAcquireErr::Timeout) => DatabaseCategory::PoolTimeout,
            DbErr::ConnectionAcquire(ConnAcquireErr::ConnectionClosed) => {
                DatabaseCategory::PoolClosed
            }
            DbErr::Conn(_) => DatabaseCategory::Connection,
            DbErr::Exec(_) => DatabaseCategory::Execution,
            DbErr::Query(_) => DatabaseCategory::Query,
            DbErr::TryIntoErr { .. }
            | DbErr::ConvertFromU64(_)
            | DbErr::Type(_)
            | DbErr::Json(_) => DatabaseCategory::Conversion,
            DbErr::RecordNotFound(_) => DatabaseCategory::RecordNotFound,
            DbErr::RecordNotInserted => DatabaseCategory::RecordNotInserted,
            DbErr::RecordNotUpdated => DatabaseCategory::RecordNotUpdated,
            DbErr::Migration(_) => DatabaseCategory::Migration,
            _ => DatabaseCategory::Internal,
        };
        #[cfg(not(target_arch = "wasm32"))]
        let category = match &cause {
            DbErr::Conn(RuntimeErr::SqlxError(error))
            | DbErr::Exec(RuntimeErr::SqlxError(error))
            | DbErr::Query(RuntimeErr::SqlxError(error)) => match error.as_ref() {
                sea_orm::SqlxError::PoolTimedOut => DatabaseCategory::PoolTimeout,
                sea_orm::SqlxError::PoolClosed => DatabaseCategory::PoolClosed,
                _ => category,
            },
            _ => category,
        };
        Self {
            category,
            code: driver_code(&cause),
            cause: Some(Arc::new(cause)),
        }
    }
}

// Equality describes the transportable diagnostic, not sensitive driver text or
// process-local identity. This keeps ItemError's serialized contract comparable.
impl PartialEq for DatabaseError {
    fn eq(&self, other: &Self) -> bool {
        self.category == other.category && self.code == other.code
    }
}
impl Eq for DatabaseError {}

impl fmt::Debug for DatabaseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DatabaseError")
            .field("category", &self.category)
            .field("code", &self.code)
            .finish_non_exhaustive()
    }
}

impl fmt::Display for DatabaseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "database {} failed", self.category.as_str())?;
        if let Some(code) = &self.code {
            write!(f, " ({} {})", code.backend.as_str(), code.value)?;
        }
        Ok(())
    }
}

impl std::error::Error for DatabaseError {}

fn driver_code(cause: &DbErr) -> Option<DatabaseCode> {
    let runtime = match cause {
        DbErr::Conn(error) | DbErr::Exec(error) | DbErr::Query(error) => error,
        _ => return None,
    };
    #[cfg(not(target_arch = "wasm32"))]
    if let RuntimeErr::SqlxError(error) = runtime {
        let driver = error.as_database_error()?;
        let backend = if driver
            .try_downcast_ref::<sea_orm::SqlxSqliteError>()
            .is_some()
        {
            DatabaseBackend::Sqlite
        } else {
            #[cfg(feature = "postgres")]
            if driver
                .try_downcast_ref::<sea_orm::SqlxPostgresError>()
                .is_some()
            {
                return DatabaseCode::try_from(CodeFields {
                    backend: DatabaseBackend::Postgres,
                    value: driver.code()?.into_owned(),
                })
                .ok();
            }
            return None;
        };
        return DatabaseCode::try_from(CodeFields {
            backend,
            value: driver.code()?.into_owned(),
        })
        .ok();
    }
    #[cfg(target_arch = "wasm32")]
    if let RuntimeErr::Rusqlite(error) = runtime {
        return DatabaseCode::try_from(CodeFields {
            backend: DatabaseBackend::Sqlite,
            value: error.sqlite_error()?.extended_code.to_string(),
        })
        .ok();
    }
    None
}

#[cfg(test)]
mod tests;
