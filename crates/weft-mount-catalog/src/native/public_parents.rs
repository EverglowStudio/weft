//! Native views of physical parent occurrences. The catalog tree is never reparented.
use crate::{
    CatalogError, CatalogResult, Entry, FileId, OccurrenceId,
    entities::{entry, generation},
    sql,
};
use sea_orm::{
    ConnectionTrait, DatabaseTransaction, FromQueryResult,
    sea_query::{Alias, Asterisk, Expr, ExprTrait, JoinType, Query},
};
use std::collections::{BTreeSet, HashMap};

pub(crate) struct Parents(HashMap<OccurrenceId, (OccurrenceId, FileId)>);

impl Parents {
    pub(crate) fn project(&self, child: &mut Entry) -> CatalogResult<FileId> {
        let &(occurrence, file) = self.0.get(&child.parent).ok_or(CatalogError::NotFound)?;
        child.parent = occurrence;
        Ok(file)
    }
}

pub(crate) async fn project(
    tx: &DatabaseTransaction,
    mount: &str,
    child: &mut Entry,
) -> CatalogResult<FileId> {
    batch(tx, mount, [sql::number(child.parent.0)?].into())
        .await?
        .project(child)
}

pub(crate) async fn batch(
    tx: &DatabaseTransaction,
    mount: &str,
    parents: BTreeSet<i64>,
) -> CatalogResult<Parents> {
    // Frozen occurrences have their final physical parent. Only derived
    // members use the immutable backing root. Each derived input has exactly
    // one installation receipt (even after pruning); never select the most
    // recent publication of a reusable input.
    let published = Expr::cust_with_values(
        r#"CASE WHEN p.kind = 'directory' AND p.generation_id IS NOT NULL
                 AND p.bound_entry_id IS NULL AND (g.root IS NULL OR g.root = p.occurrence_id) THEN (
             SELECT d.occurrence_id
             FROM weft_mount_generation_publication AS pub
             JOIN weft_mount_entry AS d
               ON d.mount_id = pub.mount_id
              AND d.occurrence_id = json_extract(pub.state, '$.receipt.occurrence_id')
             WHERE pub.mount_id = p.mount_id AND pub.generation_id = p.generation_id
               AND json_extract(pub.state, '$.request.next.root.occurrence_id') = p.occurrence_id
               AND pub.phase IN ('installed', 'settled')
               AND d.kind = ? AND d.generation_id = pub.generation_id
               AND d.canonical_item_id = pub.generation_id AND d.file_id = d.occurrence_id
             GROUP BY pub.mount_id, pub.generation_id HAVING COUNT(*) = 1
         ) END"#,
        [crate::generation::DIRECTORY],
    );
    let query = Query::select()
        .column((Alias::new("p"), Asterisk))
        .expr_as(published, Alias::new("public_occurrence"))
        .from_as(entry::Entity, Alias::new("p"))
        .join_as(
            JoinType::LeftJoin,
            generation::Entity,
            Alias::new("g"),
            sql::col("g", "mount_id")
                .eq(sql::col("p", "mount_id"))
                .and(sql::col("g", "generation_id").eq(sql::col("p", "generation_id"))),
        )
        .and_where(sql::col("p", "mount_id").eq(mount))
        .and_where(sql::col("p", "occurrence_id").is_in(parents))
        .to_owned();
    let mut resolved = HashMap::new();
    for row in tx.query_all(&query).await? {
        let raw = sql::snapshot(&entry::Model::from_query_result(&row, "")?)?;
        let parent = match row.try_get::<Option<i64>>("", "public_occurrence")? {
            Some(id) if id >= 2 => (OccurrenceId(id as u64), FileId(id as u64)),
            Some(_) => return Err(CatalogError::Schema),
            None => (raw.occurrence_id, raw.file_id),
        };
        resolved.insert(raw.occurrence_id, parent);
    }
    Ok(Parents(resolved))
}
