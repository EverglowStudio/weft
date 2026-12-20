//! Bounded keyset validation of jobs2. No mutation, recovery or CRDT restoration.
use super::{
    entities::{job, object, placement, publication_placement, quota, scope, target},
    records,
    types::validate_text,
    *,
};
use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, EntityTrait, QueryFilter, QueryOrder, QuerySelect,
    sea_query::{Alias, Expr, ExprTrait, Query},
};
use weft_storage::{
    StoreError, db,
    items::{ItemSpaceKey, space_exists_in, validate_uuid_bytes},
};

pub async fn check(
    connection: &impl ConnectionTrait,
    recovery_node: Option<&str>,
) -> Result<(), StoreError> {
    JobStore::validate_schema(connection).await?;
    check_references(connection).await?;
    inspect(connection, recovery_node)
        .await
        .map_err(|_| StoreError::Schema)
}
async fn inspect(connection: &impl ConnectionTrait, recovery_node: Option<&str>) -> JobResult<()> {
    let mut after: Option<JobKey> = None;
    let mut retained = 0_i32;
    let mut archived_rows = 0_i64;
    loop {
        use job::{Column as C, Entity as E};
        let mut query = E::find()
            .order_by_asc(C::Namespace)
            .order_by_asc(C::CommandId)
            .limit(1);
        if let Some(key) = &after {
            query = query.filter(
                Condition::any().add(C::Namespace.gt(&key.namespace)).add(
                    Condition::all()
                        .add(C::Namespace.eq(&key.namespace))
                        .add(C::CommandId.gt(&key.command_id)),
                ),
            );
        }
        let Some(row) = db!(query.one(connection))? else {
            break;
        };
        let record = records::record(row.clone())?;
        let compacting = matches!(
            row.details.as_str(),
            "compacting"
                | super::compact::COMPACTING_SETTLED_FULL
                | super::compact::COMPACTING_ARCHIVED
        );
        if (compacting || row.state == "running") && recovery_node != Some(row.target_node.as_str())
        {
            return Err(JobError::Schema);
        }
        let scope = db!(scope::Entity::find_by_id((
            row.namespace.clone(),
            row.publication_scope.clone()
        ))
        .one(connection))?
        .ok_or(JobError::Schema)?;
        if scope.plugin_id != row.plugin_id
            || scope.target_node != row.target_node
            || scope.app_id != row.app_id
            || scope.workspace_id != row.workspace_id
        {
            return Err(JobError::Schema);
        }
        match row.details.as_str() {
            super::compact::ARCHIVED | super::compact::COMPACTING_ARCHIVED => {
                archived_rows = archived_rows
                    .checked_add(1 + row.targets + row.placements)
                    .ok_or(JobError::Schema)?;
                if archived_rows > i64::from(MAX_ARCHIVE_ROWS) {
                    return Err(JobError::Schema);
                }
            }
            "compacted" | super::compact::COMPACTED_UNSUCCESSFUL => {}
            "full"
            | super::compact::RETAINED
            | "compacting"
            | super::compact::SETTLED_FULL
            | super::compact::COMPACTING_SETTLED_FULL => {
                retained = retained.checked_add(1).ok_or(JobError::Schema)?;
            }
            _ => return Err(JobError::Schema),
        }
        let key = record.key().clone();
        if row.pending_metadata_projections < 0 {
            return Err(JobError::Schema);
        }
        let mut cursor = String::new();
        let mut count = 0_u64;
        let mut unprojected_metadata = 0_u64;
        loop {
            use target::Column as T;
            let Some(raw) = db!(target::Entity::find()
                .filter(T::Namespace.eq(&key.namespace))
                .filter(T::CommandId.eq(&key.command_id))
                .filter(T::TargetKey.gt(&cursor))
                .order_by_asc(T::TargetKey)
                .limit(1)
                .one(connection))?
            else {
                break;
            };
            cursor = raw.target_key.clone();
            count += 1;
            if let Some(id) = &raw.item_id {
                item_reference(connection, &scope, "weft_item", "item_id", id).await?;
            }
            if let Some(id) = &raw.edge_id {
                item_reference(connection, &scope, "weft_item_edge", "edge_id", id).await?;
            }
            let has_unreclaimed_obligation = (raw.file_hash.is_some()
                && (raw.item_id.is_none() || raw.publication.is_none()))
                || (raw.intent.is_some() && raw.item_id.is_none());
            let value = records::target(raw)?;
            if value.source.directory
                && value.source.is_projectable()
                && value.publication.is_some()
                && !value.projected
            {
                unprojected_metadata += 1;
            }
            if matches!(
                row.details.as_str(),
                super::compact::ARCHIVED
                    | super::compact::SETTLED_FULL
                    | super::compact::COMPACTING_SETTLED_FULL
                    | super::compact::COMPACTING_ARCHIVED
            ) && value.source.is_projectable()
                && value.publication.is_some()
                && !value.projected
            {
                return Err(JobError::Schema);
            }
            if matches!(
                row.details.as_str(),
                super::compact::COMPACTING_SETTLED_FULL | super::compact::COMPACTING_ARCHIVED
            ) && has_unreclaimed_obligation
            {
                return Err(JobError::Schema);
            }
            if row.candidate_checkpoint.is_some()
                && row.root_target.as_ref() == Some(&value.key)
                && (!value.source.directory || !value.enumerated)
            {
                return Err(JobError::Schema);
            }
            if let Some(p) = &value.publication
                && (p.object.reference.namespace != row.namespace
                    || p.object.reference.publication_scope != row.publication_scope)
            {
                return Err(JobError::Schema);
            }
            if row.state == "completed"
                && !value.excluded
                && (value.publication.is_none() || (value.source.directory && !value.enumerated))
            {
                return Err(JobError::Schema);
            }
        }
        let targets_valid = match row.details.as_str() {
            "compacting"
            | super::compact::COMPACTING_SETTLED_FULL
            | super::compact::COMPACTING_ARCHIVED => {
                count <= row.targets as u64 && row.pending_metadata_projections == 0
            }
            "compacted" | super::compact::COMPACTED_UNSUCCESSFUL => {
                count == 0 && row.pending_metadata_projections == 0
            }
            _ => {
                count == row.targets as u64
                    && row.pending_metadata_projections as u64 == unprojected_metadata
            }
        };
        if !targets_valid {
            return Err(JobError::Schema);
        }
        let retained_targets = count;
        let mut cursor: Option<(String, String)> = None;
        let mut count = 0_u64;
        loop {
            use placement::Column as P;
            let mut query = placement::Entity::find()
                .filter(P::Namespace.eq(&key.namespace))
                .filter(P::CommandId.eq(&key.command_id))
                .order_by_asc(P::ParentItemId)
                .order_by_asc(P::TargetKey)
                .limit(1);
            if let Some((parent, target)) = &cursor {
                query = query.filter(
                    Condition::any().add(P::ParentItemId.gt(parent)).add(
                        Condition::all()
                            .add(P::ParentItemId.eq(parent))
                            .add(P::TargetKey.gt(target)),
                    ),
                );
            }
            let Some(raw) = db!(query.one(connection))? else {
                break;
            };
            cursor = Some((raw.parent_item_id.clone(), raw.target_key.clone()));
            count += 1;
            item_reference(
                connection,
                &scope,
                "weft_item",
                "item_id",
                &raw.parent_item_id,
            )
            .await?;
            if let Some(id) = &raw.edge_id {
                item_reference(connection, &scope, "weft_item_edge", "edge_id", id).await?;
            }
            let value = records::placement(raw)?;
            if let Some(p) = &value.publication
                && (p.object.namespace != row.namespace
                    || p.object.publication_scope != row.publication_scope)
            {
                return Err(JobError::Schema);
            }
            if row.state == "completed" && value.publication.is_none() {
                let target = super::targets::read(connection, &key, &value.target_key).await?;
                if target.source.directory
                    || if value.excluded {
                        target.publication.is_none()
                    } else {
                        !target.excluded
                    }
                {
                    return Err(JobError::Schema);
                }
            }
        }
        // Compaction removes placements before targets, in committed pages.
        // Every remaining row still passed its original decoder/reference checks.
        let placements_valid = match row.details.as_str() {
            "compacting"
            | super::compact::COMPACTING_SETTLED_FULL
            | super::compact::COMPACTING_ARCHIVED => {
                count <= row.placements as u64
                    && (count == 0 || retained_targets == row.targets as u64)
            }
            "compacted" | super::compact::COMPACTED_UNSUCCESSFUL => count == 0,
            _ => count == row.placements as u64,
        };
        if !placements_valid {
            return Err(JobError::Schema);
        }
        if let Some(receipt) = records::completion(&row)? {
            let object = db!(object::Entity::find_by_id((
                receipt.root.namespace.clone(),
                receipt.root.publication_scope.clone(),
                receipt.root.target_key.clone()
            ))
            .one(connection))?
            .ok_or(JobError::Schema)?;
            if object.item_id != receipt.root_item_id
                || object.revision < receipt.root_object_revision as i64
            {
                return Err(JobError::Schema);
            }
        }
        after = Some(key);
    }
    let quota = db!(quota::Entity::find_by_id(1).one(connection))?.ok_or(JobError::Schema)?;
    if quota.accepted != retained || i64::from(quota.archived_rows) != archived_rows {
        return Err(JobError::Schema);
    }
    check_ledgers(connection).await
}
async fn check_ledgers(connection: &impl ConnectionTrait) -> JobResult<()> {
    use scope::Column as S;
    let mut cursor: Option<(String, String)> = None;
    loop {
        let mut query = scope::Entity::find()
            .order_by_asc(S::Namespace)
            .order_by_asc(S::PublicationScope)
            .limit(1);
        if let Some((ns, id)) = &cursor {
            query = query.filter(
                Condition::any().add(S::Namespace.gt(ns)).add(
                    Condition::all()
                        .add(S::Namespace.eq(ns))
                        .add(S::PublicationScope.gt(id)),
                ),
            );
        }
        let Some(scope) = db!(query.one(connection))? else {
            break;
        };
        for value in [&scope.namespace, &scope.publication_scope] {
            validate_text(value, 128)?;
        }
        for value in [
            &scope.plugin_id,
            &scope.target_node,
            &scope.app_id,
            &scope.workspace_id,
        ] {
            validate_text(value, 256)?;
        }
        let mut after = String::new();
        loop {
            use object::Column as O;
            let Some(row) = db!(object::Entity::find()
                .filter(O::Namespace.eq(&scope.namespace))
                .filter(O::PublicationScope.eq(&scope.publication_scope))
                .filter(O::TargetKey.gt(&after))
                .order_by_asc(O::TargetKey)
                .limit(1)
                .one(connection))?
            else {
                break;
            };
            after = row.target_key.clone();
            let (object, _) = records::object(&row)?;
            item_reference(connection, &scope, "weft_item", "item_id", &object.item_id).await?;
        }
        let mut after: Option<(String, String)> = None;
        loop {
            use publication_placement::Column as P;
            let mut query = publication_placement::Entity::find()
                .filter(P::Namespace.eq(&scope.namespace))
                .filter(P::PublicationScope.eq(&scope.publication_scope))
                .order_by_asc(P::ParentItemId)
                .order_by_asc(P::TargetKey)
                .limit(1);
            if let Some((parent, target)) = &after {
                query = query.filter(
                    Condition::any().add(P::ParentItemId.gt(parent)).add(
                        Condition::all()
                            .add(P::ParentItemId.eq(parent))
                            .add(P::TargetKey.gt(target)),
                    ),
                );
            }
            let Some(row) = db!(query.one(connection))? else {
                break;
            };
            after = Some((row.parent_item_id.clone(), row.target_key.clone()));
            let baseline = records::edge_baseline(&row.baseline)?;
            let object = db!(object::Entity::find_by_id((
                row.namespace,
                row.publication_scope,
                row.target_key
            ))
            .one(connection))?
            .ok_or(JobError::Schema)?;
            if baseline.id != row.edge_id
                || baseline.parent != row.parent_item_id
                || baseline.child != object.item_id
            {
                return Err(JobError::Schema);
            }
            item_reference(
                connection,
                &scope,
                "weft_item_edge",
                "edge_id",
                &row.edge_id,
            )
            .await?;
            item_reference(
                connection,
                &scope,
                "weft_item",
                "item_id",
                &row.parent_item_id,
            )
            .await?;
        }
        cursor = Some((scope.namespace, scope.publication_scope));
    }
    // Anti-joins include orphan ledger rows, even when their scope no longer exists.
    for table in ["weft_publication_object", "weft_publication_placement"] {
        let parent = Query::select()
            .expr(Expr::val(1))
            .from_as(Alias::new("weft_publication_scope"), Alias::new("p"))
            .and_where(
                Expr::col((Alias::new("p"), Alias::new("namespace")))
                    .eq(Expr::col((Alias::new("r"), Alias::new("namespace")))),
            )
            .and_where(
                Expr::col((Alias::new("p"), Alias::new("publication_scope"))).eq(Expr::col((
                    Alias::new("r"),
                    Alias::new("publication_scope"),
                ))),
            )
            .to_owned();
        let query = Query::select()
            .expr(Expr::val(1))
            .from_as(Alias::new(table), Alias::new("r"))
            .and_where(Expr::exists(parent).not())
            .limit(1)
            .to_owned();
        if db!(connection.query_one(&query))?.is_some() {
            return Err(JobError::Schema);
        }
    }
    Ok(())
}
async fn item_reference(
    connection: &impl ConnectionTrait,
    scope: &scope::Model,
    table: &str,
    column: &str,
    id: &str,
) -> JobResult<()> {
    let space = space_exists_in(
        connection,
        &ItemSpaceKey {
            app_id: scope.app_id.clone(),
            workspace_id: scope.workspace_id.clone(),
        },
    )
    .await?
    .ok_or(JobError::Schema)?;
    let query = Query::select()
        .expr(Expr::val(1))
        .from(Alias::new(table))
        .and_where(Expr::col(Alias::new("space_id")).eq(space))
        .and_where(
            Expr::col(Alias::new(column))
                .eq(validate_uuid_bytes(id).map_err(|_| JobError::Schema)?),
        )
        .limit(1)
        .to_owned();
    if db!(connection.query_one(&query))?.is_none() {
        return Err(JobError::Schema);
    }
    Ok(())
}

const JOB: &str = "weft_ingest_job";
const TARGET: &str = "weft_ingest_target";
const PLACEMENT: &str = "weft_ingest_placement";
const JOB_KEY: &[(&str, &str)] = &[("namespace", "namespace"), ("command_id", "command_id")];

async fn check_references(connection: &impl ConnectionTrait) -> Result<(), StoreError> {
    const DELIVERY: &str = "weft_ingest_delivery";
    reject(connection, "weft_ingest_quota", col("r", "id").ne(1)).await?;
    reject(
        connection,
        DELIVERY,
        missing(
            JOB,
            &[("namespace", "namespace"), ("job_command_id", "command_id")],
            &[],
        ),
    )
    .await?;
    reject(
        connection,
        TARGET,
        col("r", "delivery_command").is_not_null().and(missing(
            DELIVERY,
            &[
                ("namespace", "namespace"),
                ("command_id", "job_command_id"),
                ("target_key", "target_key"),
                ("delivery_command", "command_id"),
                ("publication", "receipt"),
            ],
            &[],
        )),
    )
    .await?;
    for table in [TARGET, PLACEMENT] {
        reject(connection, table, missing(JOB, JOB_KEY, &[])).await?;
    }
    reject(
        connection,
        PLACEMENT,
        missing(TARGET, JOB_KEY, &[("target_key", "target_key")]),
    )
    .await?;
    reject(
        connection,
        JOB,
        col("r", "details")
            .is_in([
                "full",
                super::compact::RETAINED,
                super::compact::ARCHIVED,
                super::compact::SETTLED_FULL,
            ])
            .and(col("r", "root_target").is_not_null())
            .and(missing(TARGET, JOB_KEY, &[("root_target", "target_key")])),
    )
    .await?;
    reject(
        connection,
        JOB,
        col("r", "state")
            .is_not_in([
                "pending",
                "running",
                "paused",
                "completed",
                "cancelled",
                "failed",
            ])
            .or(col("r", "attempt").lt(0))
            .or(col("r", "revision").lt(1))
            .or(col("r", "targets").lt(0))
            .or(col("r", "placements").lt(0))
            .or(col("r", "published_files").lt(0))
            .or(col("r", "published_bytes").lt(0)),
    )
    .await?;
    Ok(())
}
fn col(table: &str, column: &str) -> Expr {
    Expr::col((Alias::new(table), Alias::new(column)))
}
fn exists(
    table: &str,
    keys: &[(&str, &str)],
    extra: &[(&str, &str)],
) -> sea_orm::sea_query::SelectStatement {
    let mut query = Query::select();
    query
        .expr(Expr::val(1))
        .from_as(Alias::new(table), Alias::new("p"));
    for (child, parent) in keys.iter().chain(extra) {
        query.and_where(col("p", parent).eq(col("r", child)));
    }
    query
}

fn missing(table: &str, keys: &[(&str, &str)], extra: &[(&str, &str)]) -> Expr {
    Expr::exists(exists(table, keys, extra)).not()
}

async fn reject(
    connection: &impl ConnectionTrait,
    table: &str,
    condition: impl sea_orm::sea_query::IntoCondition,
) -> Result<(), StoreError> {
    let query = Query::select()
        .expr(Expr::val(1))
        .from_as(Alias::new(table), Alias::new("r"))
        .cond_where(condition)
        .limit(1)
        .to_owned();
    if db!(connection.query_one(&query))?.is_some() {
        Err(StoreError::Schema)
    } else {
        Ok(())
    }
}
