//! Read-only admission checks for an externally stopped, exclusively owned database.
//! SQL projections and durable status are checked without restoring any Loro document.
mod checks;

use crate::{Store, StoreError, entities::metadata, items::physical_keys, repository::db};
use sea_orm::{
    ConnectionTrait, EntityTrait,
    sea_query::{Alias, Cond, Expr, ExprTrait, JoinType, Order, Query},
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OfflineCheck {
    pub node_id: String,
}

/// Exclusive keyset position in the Ready-reference scan, including tombstoned Items.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OfflineFileCursor {
    pub app_id: String,
    pub workspace_id: String,
    pub item_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OfflineReadyFile {
    pub hash: String,
    pub size: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OfflineReadyPage {
    pub files: Vec<OfflineReadyFile>,
    /// The last admitted key when more rows exist. None means this is the final page.
    pub next: Option<OfflineFileCursor>,
}

impl Store {
    /// Check current schemas, SQL references and offline state on a borrowed connection.
    /// No connection, transaction, DDL, recovery, CRDT rebuild or lock is started here.
    /// The host must stop writers and keep the same stable read-only database through all
    /// Ready pages and CAS checks. This does not attest to unreferenced CAS or raw CRDT data.
    pub async fn check_offline(
        connection: &impl ConnectionTrait,
    ) -> Result<OfflineCheck, StoreError> {
        Self::offline_admission(connection, false).await
    }

    /// Admit format-valid Running claims and interrupted Compacting commands
    /// owned by this database's node. Retained terminal receipts and every
    /// remaining detail row are checked; ordinary check still rejects both.
    /// This does not establish that an owner died; the caller must hold all host
    /// exclusion and verify Ready CAS and product proofs before explicit maintenance.
    pub async fn check_offline_for_job_recovery(
        connection: &impl ConnectionTrait,
    ) -> Result<OfflineCheck, StoreError> {
        Self::offline_admission(connection, true).await
    }

    async fn offline_admission(
        connection: &impl ConnectionTrait,
        recovery: bool,
    ) -> Result<OfflineCheck, StoreError> {
        Self::validate_connection(connection).await?;
        let metadata =
            db!(metadata::Entity::find_by_id(1).one(connection))?.ok_or(StoreError::Schema)?;
        let id = metadata
            .owner_id
            .strip_prefix("owner-")
            .ok_or(StoreError::Schema)?;
        if uuid::Uuid::parse_str(id)
            .map_err(|_| StoreError::Schema)?
            .to_string()
            != id
        {
            return Err(StoreError::Schema);
        }
        checks::check(connection, recovery.then_some(metadata.owner_id.as_str())).await?;
        Ok(OfflineCheck {
            node_id: metadata.owner_id,
        })
    }

    /// Read at most 128 Ready references plus one SQL lookahead row, using a strict keyset.
    /// Call check_offline first and retain host-owned offline exclusion until verification ends.
    /// Repeated hashes are retained because the cursor identifies references, not CAS objects.
    pub async fn offline_ready_files(
        connection: &impl ConnectionTrait,
        after: Option<OfflineFileCursor>,
        limit: u32,
    ) -> Result<OfflineReadyPage, StoreError> {
        if !(1..=128).contains(&limit) || after.as_ref().is_some_and(|key| !key.valid()) {
            return Err(StoreError::Schema);
        }
        let mut query = Query::select();
        query
            .from_as(Alias::new("weft_item_local_file"), Alias::new("f"))
            .join_as(
                JoinType::LeftJoin,
                Alias::new("weft_item_space_key"),
                Alias::new("k"),
                Cond::all()
                    .add(col("k", "app_id").eq(col("f", "app_id")))
                    .add(col("k", "workspace_id").eq(col("f", "workspace_id"))),
            )
            .join_as(
                JoinType::LeftJoin,
                Alias::new("weft_item"),
                Alias::new("i"),
                Cond::all()
                    .add(col("i", "space_id").eq(col("k", "space_id")))
                    .add(
                        physical_keys::uuid_text(
                            connection.get_database_backend(),
                            col("i", "item_id"),
                        )
                        .eq(col("f", "item_id")),
                    ),
            )
            .and_where(col("f", "status").eq("ready"))
            .limit(u64::from(limit) + 1);
        for name in [
            "app_id",
            "workspace_id",
            "item_id",
            "hash",
            "verified_bytes",
        ] {
            query.expr_as(col("f", name), Alias::new(name));
        }
        for name in ["file_hash", "file_size", "kind"] {
            query.expr_as(col("i", name), Alias::new(name));
        }
        for name in ["app_id", "workspace_id", "item_id"] {
            query.order_by((Alias::new("f"), Alias::new(name)), Order::Asc);
        }
        if let Some(after) = after {
            query.cond_where(
                Cond::any()
                    .add(col("f", "app_id").gt(&after.app_id))
                    .add(
                        Cond::all()
                            .add(col("f", "app_id").eq(&after.app_id))
                            .add(col("f", "workspace_id").gt(&after.workspace_id)),
                    )
                    .add(
                        Cond::all()
                            .add(col("f", "app_id").eq(&after.app_id))
                            .add(col("f", "workspace_id").eq(&after.workspace_id))
                            .add(col("f", "item_id").gt(&after.item_id)),
                    ),
            );
        }
        let rows = db!(connection.query_all(&query))?;
        let more = rows.len() > limit as usize;
        let mut files = Vec::with_capacity(limit as usize);
        let mut next = None;
        for row in rows.into_iter().take(limit as usize) {
            let hash: String = row.try_get("", "hash")?;
            let size: Option<i64> = row.try_get("", "file_size")?;
            let size = size.filter(|size| *size >= 0).ok_or(StoreError::Schema)?;
            if row.try_get::<Option<String>>("", "kind")?.as_deref() != Some("file")
                || row.try_get::<Option<String>>("", "file_hash")?.as_deref() != Some(hash.as_str())
                || row.try_get::<i64>("", "verified_bytes")? != size
                || !valid_hash(&hash)
            {
                return Err(StoreError::Schema);
            }
            let key = OfflineFileCursor {
                app_id: row.try_get("", "app_id")?,
                workspace_id: row.try_get("", "workspace_id")?,
                item_id: row.try_get("", "item_id")?,
            };
            if !key.valid() {
                return Err(StoreError::Schema);
            }
            files.push(OfflineReadyFile {
                hash,
                size: size as u64,
            });
            next = Some(key);
        }
        Ok(OfflineReadyPage {
            files,
            next: if more { next } else { None },
        })
    }
}

impl OfflineFileCursor {
    fn valid(&self) -> bool {
        [&self.app_id, &self.workspace_id]
            .into_iter()
            .all(|id| !id.is_empty() && id.len() <= 128 && !id.contains('\0'))
            && uuid::Uuid::parse_str(&self.item_id).is_ok_and(|id| id.to_string() == self.item_id)
    }
}

fn col(table: &str, column: &str) -> Expr {
    Expr::col((Alias::new(table), Alias::new(column)))
}

fn valid_hash(hash: &str) -> bool {
    hash.len() == 64
        && hash
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}
