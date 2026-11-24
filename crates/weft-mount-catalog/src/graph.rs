use crate::{
    CatalogError, CatalogResult, DesiredEntry, EntryKind, MAX_DEPTH, MAX_NAME_BYTES, OccurrenceId,
    entities::{entry, mount},
    name_bindings, names,
    sql::{self, col},
};
use sea_orm::{
    ConnectionTrait, DbBackend, QueryResult,
    sea_query::{
        Alias, Cond, Expr, ExprTrait, JoinType, Order, Query, SelectStatement, SimpleExpr,
    },
};
use weft_storage::items::{DIRECTORY_RELATION, DIRECTORY_TYPE, ItemFile, ItemSpaceKey};

#[derive(Clone, Debug)]
pub(crate) struct GraphEntry {
    pub edge_id: String,
    pub parent_id: String,
    pub item_id: String,
    pub name: String,
    pub directory: bool,
    pub file: Option<ItemFile>,
}

fn scope(query: &mut SelectStatement, key: &ItemSpaceKey, table: &str) {
    query.and_where(col(table, "space_id").eq(sql::item_space(key)));
}

fn join(from: &str, column: &str, to: &str) -> Cond {
    Cond::all()
        .add(col(from, "space_id").eq(col(to, "space_id")))
        .add(col(from, column).eq(col(to, "local_id")))
}

/// Content-less entities become filesystem directories only through this explicit role.
fn directory(table: &str) -> SimpleExpr {
    let role = Query::select()
        .expr(Expr::val(1))
        .from_as(Alias::new("weft_item_type"), Alias::new("directory_type"))
        .and_where(col("directory_type", "space_id").eq(col(table, "space_id")))
        // SQL13 type projections use the Item owner kind and database-local key.
        .and_where(col("directory_type", "owner_kind").eq(0_i64))
        .and_where(col("directory_type", "owner_key").eq(col(table, "local_id")))
        .and_where(
            col("directory_type", "type_id")
                .eq(sql::item_name(col(table, "space_id"), DIRECTORY_TYPE)),
        )
        .to_owned();
    col(table, "kind").eq("metadata").and(Expr::exists(role))
}

pub(crate) fn edges(key: &ItemSpaceKey, parent: &str) -> CatalogResult<SelectStatement> {
    let parent_key = Query::select()
        .column(Alias::new("local_id"))
        .from_as(Alias::new("weft_item"), Alias::new("anchor"))
        .and_where(col("anchor", "space_id").eq(sql::item_space(key)))
        .and_where(col("anchor", "item_id").eq(sql::uuid_bytes(parent)?))
        .to_owned();
    let mut query = Query::select();
    query
        .from_as(Alias::new("weft_item_edge"), Alias::new("e"))
        .join_as(
            JoinType::InnerJoin,
            Alias::new("weft_item"),
            Alias::new("i"),
            join("e", "child_key", "i"),
        )
        .join_as(
            JoinType::InnerJoin,
            Alias::new("weft_item"),
            Alias::new("p"),
            join("e", "parent_key", "p"),
        )
        .and_where(col("e", "parent_key").eq(Expr::from(parent_key)))
        .and_where(
            // Resolve once for this request's space so SQLite can constrain the
            // parent/relation index before visiting any candidate edges.
            col("e", "relation_id").eq(sql::item_name(sql::item_space(key), DIRECTORY_RELATION)),
        )
        .and_where(col("e", "alive").eq(true))
        .and_where(col("i", "alive").eq(true))
        .and_where(col("p", "alive").eq(true))
        .and_where(directory("p"))
        .cond_where(
            Cond::any()
                .add(directory("i"))
                .add(col("i", "kind").eq("file")),
        );
    scope(&mut query, key, "e");
    Ok(query)
}

fn columns(query: &mut SelectStatement) {
    for column in ["edge_id", "parent_id", "name"] {
        query.expr_as(col("e", column), Alias::new(column));
    }
    for column in ["item_id", "kind", "file_hash", "file_size", "media_type"] {
        query.expr_as(col("i", column), Alias::new(column));
    }
}

fn read_file(row: &QueryResult) -> CatalogResult<Option<ItemFile>> {
    let hash: Option<String> = row.try_get("", "file_hash")?;
    let size: Option<i64> = row.try_get("", "file_size")?;
    let media: Option<String> = row.try_get("", "media_type")?;
    match (hash, size, media) {
        (None, None, None) => Ok(None),
        (Some(hash), Some(size), Some(media_type)) if size >= 0 => {
            let file = ItemFile {
                hash,
                size: size as u64,
                media_type,
            };
            sql::file(&file).map_err(|_| CatalogError::Schema)?;
            Ok(Some(file))
        }
        _ => Err(CatalogError::Schema),
    }
}

fn row(row: QueryResult) -> CatalogResult<GraphEntry> {
    let directory = row.try_get::<String>("", "kind")? == "metadata";
    let file = read_file(&row)?;
    if directory == file.is_some() {
        return Err(CatalogError::Schema);
    }
    Ok(GraphEntry {
        edge_id: sql::uuid_result(&row, "edge_id")?,
        parent_id: sql::uuid_result(&row, "parent_id")?,
        item_id: sql::uuid_result(&row, "item_id")?,
        name: row.try_get("", "name")?,
        directory,
        file,
    })
}

pub(crate) async fn edge(
    db: &impl ConnectionTrait,
    key: &ItemSpaceKey,
    parent: &str,
    edge: &str,
) -> CatalogResult<Option<GraphEntry>> {
    sql::uuid(edge)?;
    let mut query = edges(key, parent)?;
    columns(&mut query);
    query.and_where(col("e", "edge_id").eq(sql::uuid_bytes(edge)?));
    db.query_one(&query).await?.map(row).transpose()
}

pub(crate) async fn current_file(
    db: &impl ConnectionTrait,
    key: &ItemSpaceKey,
    id: &str,
) -> CatalogResult<ItemFile> {
    sql::key(key)?;
    sql::uuid(id)?;
    let mut query = Query::select();
    query
        .from_as(Alias::new("weft_item"), Alias::new("i"))
        .columns([
            Alias::new("file_hash"),
            Alias::new("file_size"),
            Alias::new("media_type"),
        ])
        .and_where(col("i", "item_id").eq(sql::uuid_bytes(id)?))
        .and_where(col("i", "kind").eq("file"))
        .and_where(col("i", "alive").eq(true));
    scope(&mut query, key, "i");
    let value = db.query_one(&query).await?.ok_or(CatalogError::Conflict)?;
    read_file(&value)?.ok_or(CatalogError::Conflict)
}

pub(crate) async fn cursor(
    db: &impl ConnectionTrait,
    key: &ItemSpaceKey,
) -> CatalogResult<crate::CatalogCursor> {
    let mut query = Query::select();
    query
        .columns([Alias::new("epoch"), Alias::new("change_head")])
        .from_as(Alias::new("weft_item_space"), Alias::new("s"));
    query
        .and_where(col("s", "app_id").eq(&key.app_id))
        .and_where(col("s", "workspace_id").eq(&key.workspace_id));
    let row = db.query_one(&query).await?.ok_or(CatalogError::NotFound)?;
    let head: i64 = row.try_get("", "change_head")?;
    if head < 0 {
        return Err(CatalogError::Schema);
    }
    Ok(crate::CatalogCursor {
        epoch: row.try_get("", "epoch")?,
        through: head as u64,
    })
}

pub(crate) async fn root(
    db: &impl ConnectionTrait,
    key: &ItemSpaceKey,
    id: &str,
) -> CatalogResult<String> {
    sql::key(key)?;
    sql::uuid(id)?;
    let mut query = Query::select();
    query
        .column((Alias::new("s"), Alias::new("epoch")))
        .from_as(Alias::new("weft_item"), Alias::new("i"))
        .join_as(
            JoinType::InnerJoin,
            Alias::new("weft_item_space_key"),
            Alias::new("k"),
            col("k", "space_id").eq(col("i", "space_id")),
        )
        .join_as(
            JoinType::InnerJoin,
            Alias::new("weft_item_space"),
            Alias::new("s"),
            Cond::all()
                .add(col("s", "app_id").eq(col("k", "app_id")))
                .add(col("s", "workspace_id").eq(col("k", "workspace_id"))),
        )
        .and_where(col("i", "item_id").eq(sql::uuid_bytes(id)?))
        .and_where(directory("i"))
        .and_where(col("i", "alive").eq(true));
    scope(&mut query, key, "i");
    Ok(db
        .query_one(&query)
        .await?
        .ok_or(CatalogError::NotDirectory)?
        .try_get("", "epoch")?)
}

pub(crate) async fn unseen(
    db: &impl ConnectionTrait,
    mount: &mount::Model,
    parent: &entry::Model,
    after: &str,
    limit: u32,
) -> CatalogResult<Vec<GraphEntry>> {
    let query = unseen_query(db.get_database_backend(), mount, parent, after, limit)?;
    db.query_all(&query).await?.into_iter().map(row).collect()
}

pub(crate) fn unseen_query(
    backend: DbBackend,
    mount: &mount::Model,
    parent: &entry::Model,
    after: &str,
    limit: u32,
) -> CatalogResult<SelectStatement> {
    let existing = Query::select()
        .expr(Expr::val(1))
        .from_as(Alias::new("weft_mount_entry"), Alias::new("c"))
        .and_where(col("c", "mount_id").eq(&mount.mount_id))
        .and_where(col("c", "parent").eq(parent.occurrence_id))
        .and_where(col("c", "bound_entry_id").eq(sql::uuid_text(backend, col("e", "edge_id"))))
        .to_owned();
    let mut query = edges(&sql::space(mount), &parent.canonical_item_id)?;
    columns(&mut query);
    let staged = Query::select()
        .expr(Expr::val(1))
        .from_as(Alias::new("weft_mount_stage"), Alias::new("t"))
        .and_where(col("t", "mount_id").eq(&mount.mount_id))
        .and_where(col("t", "active").eq(true))
        .and_where(col("t", "target_parent").eq(parent.occurrence_id))
        .and_where(col("t", "target_edge").eq(sql::uuid_text(backend, col("e", "edge_id"))))
        .to_owned();
    query
        .and_where(Expr::exists(existing).not())
        .and_where(Expr::exists(staged).not())
        .order_by((Alias::new("e"), Alias::new("edge_id")), Order::Asc)
        .limit(u64::from(limit));
    if !after.is_empty() {
        query.and_where(col("e", "edge_id").gt(sql::uuid_bytes(after)?));
    }
    Ok(query)
}

/// A moved edge's applied source must reach its new parent through publication,
/// not a fresh lazy identity. Parent occurrence IDs alone cannot distinguish a
/// move from legal aliases of the same canonical directory.
pub(crate) async fn has_moved_source(
    db: &impl ConnectionTrait,
    mount: &str,
    edge: &GraphEntry,
) -> CatalogResult<bool> {
    // Use the existing (mount, edge, occurrence) index and exact parent join.
    // Return at most one match without loading the edge's aliases or graph.
    let query = Query::select()
        .expr(Expr::val(1))
        .from_as(Alias::new("weft_mount_entry"), Alias::new("c"))
        .join_as(
            JoinType::InnerJoin,
            Alias::new("weft_mount_entry"),
            Alias::new("p"),
            Cond::all()
                .add(col("p", "mount_id").eq(col("c", "mount_id")))
                .add(col("p", "occurrence_id").eq(col("c", "parent"))),
        )
        .and_where(col("c", "mount_id").eq(mount))
        .and_where(col("c", "entry_id").eq(&edge.edge_id))
        .and_where(col("c", "bound_entry_id").eq(&edge.edge_id))
        .and_where(col("c", "live_name").is_not_null())
        .and_where(col("c", "reserved").eq(false))
        .and_where(col("p", "canonical_item_id").ne(&edge.parent_id))
        .limit(1)
        .to_owned();
    Ok(db.query_one(&query).await?.is_some())
}

pub(crate) async fn lookup(
    db: &impl ConnectionTrait,
    mount: &mount::Model,
    parent: &entry::Model,
    name: &str,
) -> CatalogResult<Vec<GraphEntry>> {
    let mut bound = name_bindings::at(
        db.get_database_backend(),
        mount,
        &parent.canonical_item_id,
        name,
    )?;
    columns(&mut bound);
    bound.limit(2);
    let bound = db.query_all(&bound).await?;
    if bound.len() > 1 {
        return Err(CatalogError::Conflict);
    }
    if !bound.is_empty() {
        return bound.into_iter().map(row).collect();
    }
    let (base, suffix) = names::lookup(name)?;
    let mut query = edges(&sql::space(mount), &parent.canonical_item_id)?;
    columns(&mut query);
    if let Some(suffix) = suffix {
        uuid_prefix(&mut query, &suffix)?;
    } else {
        query.and_where(col("e", "name").eq(base));
    }
    query.limit(2);
    db.query_all(&query).await?.into_iter().map(row).collect()
}

pub(crate) async fn display_name(
    db: &impl ConnectionTrait,
    mount: &mount::Model,
    value: &GraphEntry,
) -> CatalogResult<String> {
    if let Some(name) = name_bindings::name(db, mount, value).await? {
        return Ok(name);
    }
    let key = sql::space(mount);
    let escaped = names::escaped(&value.name, usize::MAX);
    let mut other = edges(&key, &value.parent_id)?;
    other
        .expr(Expr::val(1))
        .and_where(col("e", "name").eq(&value.name))
        .and_where(col("e", "edge_id").ne(sql::uuid_bytes(&value.edge_id)?))
        .limit(1);
    if escaped.len() <= MAX_NAME_BYTES
        && db.query_one(&other).await?.is_none()
        && !name_bindings::reserved(db, mount, value, &escaped).await?
    {
        return Ok(escaped);
    }
    let simple = value.edge_id.replace('-', "");
    for length in (8..=32).step_by(4) {
        let suffix = &simple[..length];
        let mut collision = edges(&key, &value.parent_id)?;
        collision
            .expr(Expr::val(1))
            .and_where(col("e", "edge_id").ne(sql::uuid_bytes(&value.edge_id)?))
            .limit(1);
        uuid_prefix(&mut collision, suffix)?;
        let name = names::with_suffix(&value.name, suffix);
        if db.query_one(&collision).await?.is_none()
            && !name_bindings::reserved(db, mount, value, &name).await?
        {
            return Ok(name);
        }
    }
    Err(CatalogError::Conflict)
}

/// Walk only this already-realized ancestor chain. No transitive graph closure.
pub(crate) async fn ancestors(
    db: &impl ConnectionTrait,
    mount: &str,
    parent: OccurrenceId,
) -> CatalogResult<Vec<entry::Model>> {
    ancestors_from_row(db, mount, sql::entry(db, mount, parent).await?).await
}

/// Reuse the first row already read in the caller's transaction.
pub(crate) async fn ancestors_from_row(
    db: &impl ConnectionTrait,
    mount: &str,
    mut value: entry::Model,
) -> CatalogResult<Vec<entry::Model>> {
    let mut chain = Vec::new();
    loop {
        if value.live_name.is_none() {
            return Err(CatalogError::NotFound);
        }
        if !matches!(
            value.kind.as_str(),
            "directory" | crate::generation::DIRECTORY
        ) {
            return Err(CatalogError::NotDirectory);
        }
        if chain
            .iter()
            .any(|row: &entry::Model| row.occurrence_id == value.occurrence_id)
        {
            return Err(CatalogError::Schema);
        }
        let cursor = OccurrenceId(value.parent as u64);
        let root = value.occurrence_id == OccurrenceId::ROOT.0 as i64;
        chain.push(value);
        if root {
            return Ok(chain);
        }
        if chain.len() == MAX_DEPTH {
            return Err(CatalogError::Capacity);
        }
        value = sql::entry(db, mount, cursor).await?;
    }
}

pub(crate) async fn desired(
    db: &impl ConnectionTrait,
    mount: &mount::Model,
    parent: &entry::Model,
    value: &GraphEntry,
) -> CatalogResult<DesiredEntry> {
    let mut kind = if value.directory {
        EntryKind::Directory
    } else {
        EntryKind::File
    };
    let mut link_target = None;
    if value.directory {
        let chain = ancestors(
            db,
            &mount.mount_id,
            OccurrenceId(parent.occurrence_id as u64),
        )
        .await?;
        if let Some(depth) = chain
            .iter()
            .position(|a| a.canonical_item_id == value.item_id)
        {
            kind = EntryKind::CycleLink;
            link_target = Some(if depth == 0 {
                ".".into()
            } else {
                vec![".."; depth].join("/")
            });
        }
    }
    Ok(DesiredEntry {
        parent: OccurrenceId(parent.occurrence_id as u64),
        entry_id: value.edge_id.clone(),
        canonical_item_id: value.item_id.clone(),
        name: display_name(db, mount, value).await?,
        kind,
        file: value.file.clone(),
        link_target,
    })
}

pub(crate) async fn empty(
    db: &impl ConnectionTrait,
    mount: &mount::Model,
    id: &str,
) -> CatalogResult<bool> {
    let mut query = edges(&sql::space(mount), id)?;
    query.expr(Expr::val(1)).limit(1);
    Ok(db.query_one(&query).await?.is_none())
}

fn uuid_prefix(query: &mut SelectStatement, prefix: &str) -> CatalogResult<()> {
    if prefix.is_empty() || prefix.len() > 32 || !prefix.len().is_multiple_of(2) {
        return Err(CatalogError::Invalid);
    }
    let lower = uuid::Uuid::parse_str(&format!("{prefix:0<32}"))
        .map_err(|_| CatalogError::Invalid)?
        .as_bytes()
        .to_vec();
    query.and_where(col("e", "edge_id").gte(lower.clone()));
    let mut upper = lower;
    for index in (0..prefix.len() / 2).rev() {
        let (next, overflow) = upper[index].overflowing_add(1);
        upper[index] = next;
        if !overflow {
            query.and_where(col("e", "edge_id").lt(upper));
            break;
        }
    }
    Ok(())
}
