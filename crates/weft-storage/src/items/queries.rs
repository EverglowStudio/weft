mod window;

use super::{
    crdt,
    entities::{item, local_file},
    persistence,
    query_source::{OwnerRef, QuerySource, QueryTable},
    *,
};
use crate::{Store, repository::db};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait, FromQueryResult, QueryFilter,
    QueryOrder, QueryResult, QuerySelect, Set,
    sea_query::{
        Alias, Cond, Expr, ExprTrait, IntoIden, JoinType, OnConflict, Order, Query,
        SelectStatement, SimpleExpr, TableRef,
    },
};

fn col(table: &str, column: &str) -> Expr {
    Expr::col((Alias::new(table), Alias::new(column)))
}
fn eq_col(left_table: &str, left: &str, right_table: &str, right: &str) -> SimpleExpr {
    col(left_table, left).eq(col(right_table, right))
}

/// Query identity binds the explicit read point, including the durable owner token.
/// Current cursors retain live keyset semantics rather than binding a moving head.
pub(super) fn read_point_binding(
    point: &ItemReadPoint,
    context: &impl serde::Serialize,
) -> ItemResult<String> {
    let bytes = serde_json::to_vec(&("weft-item-read-point-v2", point, context))
        .map_err(|_| ItemError::InvalidPage)?;
    Ok(blake3::hash(&bytes).to_hex().to_string())
}

/// Close every owned short read explicitly, including validation failures on OPFS.
pub(super) async fn finish_read<T>(
    tx: DatabaseTransaction,
    result: ItemResult<T>,
) -> ItemResult<T> {
    match result {
        Ok(value) => {
            db!(tx.commit())?;
            Ok(value)
        }
        Err(error) => {
            db!(tx.rollback())?;
            Err(error)
        }
    }
}

fn encode_cursor(
    key: &ItemSpaceKey,
    direction: &str,
    anchor: Option<&str>,
    id: &str,
) -> ItemResult<String> {
    serde_json::to_string(&(2_u8, key, direction, anchor, id)).map_err(|_| ItemError::InvalidPage)
}

fn encode_cursor_at(
    point: &ItemReadPoint,
    key: &ItemSpaceKey,
    direction: &str,
    anchor: Option<&str>,
    id: &str,
) -> ItemResult<String> {
    serde_json::to_string(&(read_point_binding(point, &())?, key, direction, anchor, id))
        .map_err(|_| ItemError::InvalidPage)
}
fn decode_cursor(
    key: &ItemSpaceKey,
    direction: &str,
    anchor: Option<&str>,
    after: &str,
) -> ItemResult<String> {
    if after.is_empty() {
        return Ok(String::new());
    }
    // Allow JSON escaping of both bounded scope strings plus the anchor and row ID.
    if after.len() > 2048 {
        return Err(ItemError::InvalidPage);
    }
    let (version, scope, saved_direction, saved_anchor, id): (
        u8,
        ItemSpaceKey,
        String,
        Option<String>,
        String,
    ) = serde_json::from_str(after).map_err(|_| ItemError::InvalidPage)?;
    if version != 2
        || &scope != key
        || saved_direction != direction
        || saved_anchor.as_deref() != anchor
    {
        return Err(ItemError::InvalidPage);
    }
    if anchor.is_some() && direction != "local" {
        crdt::edge_id(&id).map_err(|_| ItemError::InvalidPage)?;
    } else {
        crdt::node_id(&id).map_err(|_| ItemError::InvalidPage)?;
    }
    Ok(id)
}

fn decode_cursor_at(
    point: &ItemReadPoint,
    key: &ItemSpaceKey,
    direction: &str,
    anchor: Option<&str>,
    after: &str,
) -> ItemResult<String> {
    if after.is_empty() {
        return Ok(String::new());
    }
    // Allow JSON escaping of both bounded scope strings plus the anchor and row ID.
    if after.len() > 2048 {
        return Err(ItemError::InvalidPage);
    }
    let (binding, scope, saved_direction, saved_anchor, id): (
        String,
        ItemSpaceKey,
        String,
        Option<String>,
        String,
    ) = serde_json::from_str(after).map_err(|_| ItemError::InvalidPage)?;
    if binding != read_point_binding(point, &())?
        || &scope != key
        || saved_direction != direction
        || saved_anchor.as_deref() != anchor
    {
        return Err(ItemError::InvalidPage);
    }
    if anchor.is_some() && direction != "local" {
        crdt::edge_id(&id).map_err(|_| ItemError::InvalidPage)?;
    } else {
        crdt::node_id(&id).map_err(|_| ItemError::InvalidPage)?;
    }
    Ok(id)
}
fn validate_page(key: &ItemSpaceKey, limit: u32) -> ItemResult<()> {
    crdt::validate_key(key)?;
    if !(1..=MAX_ITEM_PAGE).contains(&limit) {
        Err(ItemError::InvalidPage)
    } else {
        Ok(())
    }
}

fn ordered_cursor_at(
    point: &ItemReadPoint,
    key: &ItemSpaceKey,
    parent: &str,
    position: &str,
    id: &str,
) -> ItemResult<String> {
    serde_json::to_string(&(
        read_point_binding(point, &())?,
        key,
        "ordered_children",
        parent,
        position,
        id,
    ))
    .map_err(|_| ItemError::InvalidPage)
}

fn decode_ordered_cursor_at(
    point: &ItemReadPoint,
    key: &ItemSpaceKey,
    parent: &str,
    after: &str,
) -> ItemResult<Option<(Vec<u8>, Vec<u8>)>> {
    if after.is_empty() {
        return Ok(None);
    }
    // A position has at most 512 hex bytes, plus escaped bounded scope/anchor fields.
    if after.len() > 4 * 1024 {
        return Err(ItemError::InvalidPage);
    }
    let (binding, scope, direction, saved_parent, position, id): (
        String,
        ItemSpaceKey,
        String,
        String,
        String,
        String,
    ) = serde_json::from_str(after).map_err(|_| ItemError::InvalidPage)?;
    if binding != read_point_binding(point, &())?
        || &scope != key
        || direction != "ordered_children"
        || saved_parent != parent
    {
        return Err(ItemError::InvalidPage);
    }
    let position = crdt::position(&position)?.as_bytes().to_vec();
    let id = physical_keys::uuid_bytes(&id).map_err(|_| ItemError::InvalidPage)?;
    Ok(Some((position, id)))
}
fn file(
    hash: Option<String>,
    size: Option<i64>,
    media: Option<String>,
) -> ItemResult<Option<ItemFile>> {
    match (hash, size, media) {
        (None, None, None) => Ok(None),
        (Some(hash), Some(size), Some(media_type)) if size >= 0 => {
            let f = ItemFile {
                hash,
                size: size as u64,
                media_type,
            };
            crdt::validate_file(&f).map_err(|_| ItemError::Schema)?;
            Ok(Some(f))
        }
        _ => Err(ItemError::Schema),
    }
}
pub(super) fn summary(row: &QueryResult) -> ItemResult<ItemSummary> {
    let kind = crdt::parse_kind(&row.try_get::<String>("", "kind")?)?;
    let file = file(
        row.try_get("", "file_hash")?,
        row.try_get("", "file_size")?,
        row.try_get("", "media_type")?,
    )?;
    if (kind == ItemContentKind::File) != file.is_some() {
        return Err(ItemError::Schema);
    }
    let title = row.try_get::<String>("", "title")?;
    crdt::validate_text(&title, MAX_ITEM_TITLE_BYTES).map_err(|_| ItemError::Schema)?;
    Ok(ItemSummary {
        id: physical_keys::uuid_result(row, "", "item_id")?,
        kind,
        types: projected_types(&row.try_get::<String>("", "types")?)?,
        title,
        file,
        alive: row.try_get("", "alive")?,
    })
}

// A root has no alive incoming edge whose canonical parent is alive.
fn root_visible(alias: &str, relation: &str) -> SimpleExpr {
    root_visible_at(&QuerySource::current(), alias, relation)
}

fn root_visible_at(input: &QuerySource, alias: &str, relation: &str) -> SimpleExpr {
    let incoming = Query::select()
        .expr(Expr::val(1))
        .from(input.table_as(QueryTable::Edge, "e"))
        .and_where(physical_keys::same_space("e", alias))
        .and_where(eq_col("e", "child_key", alias, "local_id"))
        .and_where(col("e", "alive").eq(true))
        .and_where(
            col("e", "relation_id").eq(physical_keys::name_expr(col(alias, "space_id"), relation)),
        )
        .join(
            JoinType::InnerJoin,
            input.table_as(QueryTable::Item, "p"),
            Cond::all()
                .add(physical_keys::same_space("p", "e"))
                .add(eq_col("p", "local_id", "e", "parent_key")),
        )
        .and_where(col("p", "alive").eq(true))
        .to_owned();
    Expr::exists(incoming).not()
}

// Shared visibility, explicit projection and ordering for ordinary pages and point windows.
fn list_query(
    key: &ItemSpaceKey,
    direction: &str,
    anchor: Option<&str>,
    limit: u32,
) -> ItemResult<SelectStatement> {
    list_query_at(&QuerySource::current(), key, direction, anchor, limit)
}

fn list_query_at(
    input: &QuerySource,
    key: &ItemSpaceKey,
    direction: &str,
    anchor: Option<&str>,
    limit: u32,
) -> ItemResult<SelectStatement> {
    let scope = match (direction, anchor) {
        ("parents", Some(child)) => ItemQueryScope::Parents {
            child: child.to_owned(),
            relation: DIRECTORY_RELATION.to_owned(),
        },
        (_, Some(parent)) => ItemQueryScope::Children {
            parent: parent.to_owned(),
            relation: DIRECTORY_RELATION.to_owned(),
        },
        (_, None) => ItemQueryScope::Roots {
            relation: DIRECTORY_RELATION.to_owned(),
        },
    };
    let mut query = select_query(input, key, &scope, limit)?;
    query.and_where(directory_visible_at(input, "i"));
    Ok(query)
}

pub(super) fn list_page_query(
    input: &QuerySource,
    key: &ItemSpaceKey,
    point: &ItemReadPoint,
    direction: &str,
    anchor: Option<&str>,
    after: &str,
    limit: u32,
) -> ItemResult<SelectStatement> {
    let ordered = direction == "children" && anchor.is_some();
    let (after_id, after_order) = if let Some(parent) = anchor.filter(|_| ordered) {
        (
            String::new(),
            decode_ordered_cursor_at(point, key, parent, after)?,
        )
    } else {
        (
            decode_cursor_at(point, key, direction, anchor, after)?,
            None,
        )
    };
    let mut query = list_query_at(input, key, direction, anchor, limit)?;
    if ordered {
        if let Some((position, edge_id)) = after_order {
            query
                .and_where(col("e", "position").gte(position.clone()))
                .cond_where(
                    Cond::any()
                        .add(col("e", "position").gt(position.clone()))
                        .add(
                            Cond::all()
                                .add(col("e", "position").eq(position))
                                .add(col("e", "edge_id").gt(edge_id)),
                        ),
                );
        }
    } else if !after_id.is_empty() {
        let (alias, id) = if anchor.is_some() {
            ("e", "edge_id")
        } else {
            ("i", "item_id")
        };
        query.and_where(col(alias, id).gt(physical_keys::uuid_bytes(&after_id)?));
    }
    Ok(query)
}

fn directory_visible(alias: &str) -> SimpleExpr {
    directory_visible_at(&QuerySource::current(), alias)
}

fn directory_visible_at(input: &QuerySource, alias: &str) -> SimpleExpr {
    let typed = Query::select()
        .expr(Expr::val(1))
        .from(input.table_as(QueryTable::Type, "dt"))
        .cond_where(input.owner_match("dt", &OwnerRef::item(alias)))
        .and_where(col("dt", "type_id").eq(physical_keys::name_expr(
            col(alias, "space_id"),
            DIRECTORY_TYPE,
        )))
        .to_owned();
    col(alias, "kind").ne("metadata").or(Expr::exists(typed))
}

/// Scope visibility only, without projection, order or pagination.
/// Reachable membership is applied by the graph query compiler.
pub(super) fn scope_query(
    input: &QuerySource,
    key: &ItemSpaceKey,
    scope: &ItemQueryScope,
) -> ItemResult<SelectStatement> {
    let neighbor = match scope {
        ItemQueryScope::Children { parent, relation } => {
            Some((parent, relation, "parent_key", "child_key"))
        }
        ItemQueryScope::Parents { child, relation } => {
            Some((child, relation, "child_key", "parent_key"))
        }
        _ => None,
    };
    let mut query = Query::select();
    query
        .from(input.table_as(QueryTable::Item, "i"))
        .cond_where(input.scope(key, "i"))
        .and_where(col("i", "alive").eq(true));
    if let Some((anchor, relation, anchor_column, neighbor_column)) = neighbor {
        let edge_scope = Cond::all()
            .add(col("e", anchor_column).eq(physical_keys::item_key(
                input.dictionary_space(key),
                physical_keys::uuid_bytes(anchor)?,
            )))
            .add(col("e", "relation_id").eq(physical_keys::name_expr(
                input.space(key),
                relation.as_str(),
            )))
            .add(col("e", "alive").eq(true));
        let edges = if input.uses_history() {
            // Seek the endpoint in both arms before checking version validity. Using
            // the retirement range as the access path can visit unrelated edges.
            let candidates = Query::select()
                .columns(QueryTable::Edge.columns().iter().copied().map(Alias::new))
                .cond_where(input.scope(key, "e"))
                .cond_where(edge_scope)
                .to_owned();
            TableRef::SubQuery(
                Box::new(input.indexed_select(QueryTable::Edge, "e", candidates)),
                Alias::new("e").into_iden(),
            )
        } else {
            query.cond_where(edge_scope);
            input.table_as(QueryTable::Edge, "e")
        };
        query
            .join(
                JoinType::InnerJoin,
                edges,
                Cond::all()
                    .add(physical_keys::same_space("e", "i"))
                    .add(eq_col("e", neighbor_column, "i", "local_id")),
            )
            .join(
                JoinType::InnerJoin,
                input.table_as(QueryTable::Item, "a"),
                Cond::all()
                    .add(physical_keys::same_space("a", "e"))
                    .add(eq_col("a", "local_id", "e", anchor_column)),
            )
            .and_where(col("a", "alive").eq(true));
    } else if let ItemQueryScope::Roots { relation } = scope {
        query.and_where(root_visible_at(input, "i", relation));
    }
    Ok(query)
}

/// Resolve the public child once, then hydrate only parents reached by its
/// integer adjacency. Distinct public IDs collapse parallel live edges.
pub(super) fn parent_ids_query(
    input: &QuerySource,
    key: &ItemSpaceKey,
    child: &str,
    relation: Option<&str>,
    after: Option<&str>,
    limit: u32,
) -> ItemResult<SelectStatement> {
    let child_key = Query::select()
        .expr(col("child", "local_id"))
        .from(input.table_as(QueryTable::Item, "child"))
        .cond_where(input.scope(key, "child"))
        .and_where(col("child", "item_id").eq(physical_keys::uuid_bytes(child)?))
        .and_where(col("child", "alive").eq(true))
        .to_owned();
    let mut query = Query::select();
    query
        .distinct()
        .expr(col("parent", "item_id"))
        .from(input.table_as(QueryTable::Edge, "e"))
        .cond_where(input.scope(key, "e"))
        .and_where(col("e", "child_key").eq(Expr::from(child_key)))
        .and_where(col("e", "alive").eq(true))
        .cross_join(input.table_as(QueryTable::Item, "parent"))
        .and_where(physical_keys::same_space("parent", "e"))
        .and_where(eq_col("parent", "local_id", "e", "parent_key"))
        .and_where(col("parent", "alive").eq(true))
        .order_by((Alias::new("parent"), Alias::new("item_id")), Order::Asc)
        .limit(limit as u64);
    if let Some(relation) = relation {
        query.and_where(col("e", "relation_id").eq(physical_keys::name_expr(
            input.dictionary_space(key),
            crdt::identifier(relation)?,
        )));
    }
    if let Some(after) = after {
        query.and_where(col("parent", "item_id").gt(physical_keys::uuid_bytes(after)?));
    }
    Ok(query)
}

pub(super) fn select_query(
    input: &QuerySource,
    key: &ItemSpaceKey,
    scope: &ItemQueryScope,
    limit: u32,
) -> ItemResult<SelectStatement> {
    let mut query = scope_query(input, key, scope)?;
    query.column((Alias::new("i"), Alias::new("local_id")));
    // Explicit columns exclude Item properties, bodies and CRDT checkpoints from listings.
    for column in [
        "item_id",
        "kind",
        "types",
        "title",
        "file_hash",
        "file_size",
        "media_type",
        "alive",
    ] {
        query.expr_as(col("i", column), Alias::new(column));
    }
    query.limit(u64::from(limit) + 1);
    if matches!(
        scope,
        ItemQueryScope::Children { .. } | ItemQueryScope::Parents { .. }
    ) {
        if matches!(scope, ItemQueryScope::Children { .. }) {
            // Full bounded positions and UUID byte keys share the covering index.
            for column in ["position", "edge_id"] {
                query.order_by((Alias::new("e"), Alias::new(column)), Order::Asc);
            }
        } else {
            query.order_by((Alias::new("e"), Alias::new("edge_id")), Order::Asc);
        }
        for column in [
            "edge_id",
            "parent_id",
            "child_id",
            "types",
            "name",
            "properties",
            "position",
        ] {
            query.expr_as(col("e", column), Alias::new(format!("edge_{column}")));
        }
        query.expr_as(
            physical_keys::name_value(col("e", "relation_id")),
            Alias::new("edge_relation"),
        );
    } else {
        query.order_by((Alias::new("i"), Alias::new("item_id")), Order::Asc);
    }
    Ok(query)
}

fn decode_list(
    rows: Vec<QueryResult>,
    key: &ItemSpaceKey,
    direction: &str,
    anchor: Option<&str>,
    after: &str,
    limit: u32,
) -> ItemResult<ItemList> {
    decode_list_at(
        &ItemReadPoint::Current,
        rows,
        key,
        direction,
        anchor,
        after,
        limit,
    )
}

fn decode_list_at(
    point: &ItemReadPoint,
    mut rows: Vec<QueryResult>,
    key: &ItemSpaceKey,
    direction: &str,
    anchor: Option<&str>,
    after: &str,
    limit: u32,
) -> ItemResult<ItemList> {
    let ordered = direction == "children" && anchor.is_some();
    let has_more = rows.len() > limit as usize;
    rows.truncate(limit as usize);
    let mut through = after.to_owned();
    let mut entries = Vec::with_capacity(rows.len());
    for row in rows {
        let item = summary(&row)?;
        let edge = if anchor.is_some() {
            let id = physical_keys::uuid_result(&row, "", "edge_edge_id")?;
            let position = crdt::position_bytes(row.try_get("", "edge_position")?)
                .map_err(|_| ItemError::Schema)?
                .to_string();
            through = if ordered {
                ordered_cursor_at(
                    point,
                    key,
                    anchor.ok_or(ItemError::InvalidPage)?,
                    &position,
                    &id,
                )?
            } else {
                encode_cursor_at(point, key, direction, anchor, &id)?
            };
            Some(edge_value(&row)?)
        } else {
            through = encode_cursor_at(point, key, direction, anchor, &item.id)?;
            None
        };
        entries.push(ItemEntry { item, edge });
    }
    Ok(ItemList {
        entries,
        through,
        has_more,
    })
}

/// Decode only the edge columns selected by the shared listing query.
pub(super) fn edge_value(row: &QueryResult) -> ItemResult<ItemEdge> {
    let properties: ItemProperties =
        serde_json::from_str(&row.try_get::<String>("", "edge_properties")?)
            .map_err(|_| ItemError::Schema)?;
    crdt::properties_json(&properties, MAX_ITEM_SHARD_BYTES)?;
    let relation: String = row.try_get("", "edge_relation")?;
    if crdt::identifier(&relation).map_err(|_| ItemError::Schema)? != relation {
        return Err(ItemError::Schema);
    }
    Ok(ItemEdge {
        id: physical_keys::uuid_result(row, "", "edge_edge_id")?,
        parent: physical_keys::uuid_result(row, "", "edge_parent_id")?,
        child: physical_keys::uuid_result(row, "", "edge_child_id")?,
        relation,
        types: projected_types(&row.try_get::<String>("", "edge_types")?)?,
        name: row.try_get("", "edge_name")?,
        position: crdt::position_bytes(row.try_get("", "edge_position")?)
            .map_err(|_| ItemError::Schema)?
            .to_string(),
        alive: true,
        visible: true,
        properties,
    })
}

fn projected_types(json: &str) -> ItemResult<Vec<String>> {
    let values: Vec<String> = serde_json::from_str(json).map_err(|_| ItemError::Schema)?;
    if crdt::canonical_types(&values).map_err(|_| ItemError::Schema)? != values {
        return Err(ItemError::Schema);
    }
    Ok(values)
}

impl Store {
    /// Bounded discovery of local selections; no Item body or CRDT state is loaded.
    pub async fn item_selected_spaces(&self) -> ItemResult<Vec<ItemSpaceKey>> {
        let rows = db!(local_file::Entity::find()
            .select_only()
            .columns([local_file::Column::AppId, local_file::Column::WorkspaceId])
            .filter(local_file::Column::Selected.eq(true))
            .distinct()
            .order_by_asc(local_file::Column::AppId)
            .order_by_asc(local_file::Column::WorkspaceId)
            .limit(MAX_SELECTED_ITEM_SPACES as u64 + 1)
            .into_tuple::<(String, String)>()
            .all(&self.connection))?;
        if rows.len() > MAX_SELECTED_ITEM_SPACES {
            return Err(ItemError::Capacity);
        }
        Ok(rows
            .into_iter()
            .map(|(app_id, workspace_id)| ItemSpaceKey {
                app_id,
                workspace_id,
            })
            .collect())
    }

    pub async fn item_get(&self, key: &ItemSpaceKey, item_id: &str) -> ItemResult<Option<Item>> {
        self.item_get_at(key, &ItemReadPoint::Current, item_id)
            .await
    }

    pub async fn item_get_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        item_id: &str,
    ) -> ItemResult<Option<Item>> {
        crdt::validate_key(key)?;
        crdt::node_id(item_id)?;
        let tx = self.item_query_snapshot().await?;
        let result = async {
            let input = QuerySource::resolve(&tx, key, point).await?;
            let query = Query::select()
                .columns(
                    QueryTable::Item
                        .columns()
                        .iter()
                        .map(|column| Alias::new(*column)),
                )
                .from(input.table(QueryTable::Item))
                .cond_where(input.scope(key, QueryTable::Item.name()))
                .and_where(Expr::col(Alias::new("item_id")).eq(physical_keys::uuid_bytes(item_id)?))
                .to_owned();
            let row = db!(tx.query_one(&query))?;
            row.map(|row| item_value(item::Model::from_query_result(&row, "")?))
                .transpose()
        }
        .await;
        finish_read(tx, result).await
    }

    /// Read only the metadata header, including the retained file identity.
    pub async fn item_summary(
        &self,
        key: &ItemSpaceKey,
        item_id: &str,
    ) -> ItemResult<Option<ItemSummary>> {
        self.item_summary_at(key, &ItemReadPoint::Current, item_id)
            .await
    }

    pub async fn item_summary_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        item_id: &str,
    ) -> ItemResult<Option<ItemSummary>> {
        crdt::validate_key(key)?;
        crdt::node_id(item_id)?;
        let tx = self.item_query_snapshot().await?;
        let result = async {
            let input = QuerySource::resolve(&tx, key, point).await?;
            let query = Query::select()
                .columns(
                    [
                        "item_id",
                        "kind",
                        "types",
                        "title",
                        "file_hash",
                        "file_size",
                        "media_type",
                        "alive",
                    ]
                    .map(Alias::new),
                )
                .from(input.table(QueryTable::Item))
                .cond_where(input.scope(key, QueryTable::Item.name()))
                .and_where(Expr::col(Alias::new("item_id")).eq(physical_keys::uuid_bytes(item_id)?))
                .to_owned();
            let row = db!(tx.query_one(&query))?;
            row.as_ref().map(summary).transpose()
        }
        .await;
        finish_read(tx, result).await
    }

    pub async fn item_snapshot(
        &self,
        key: &ItemSpaceKey,
        item_id: &str,
    ) -> ItemResult<ItemSnapshot> {
        use sea_orm::FromQueryResult;
        crdt::validate_key(key)?;
        crdt::node_id(item_id)?;
        let mut query = Query::select();
        for column in [
            "local_id",
            "space_id",
            "item_id",
            "doc_id",
            "created_by",
            "kind",
            "types",
            "title",
            "title_sort",
            "properties",
            "body_ref",
            "file_hash",
            "file_size",
            "media_type",
            "alive",
            "projected_bytes",
            "valid_from",
        ] {
            query.column((Alias::new("weft_item"), Alias::new(column)));
        }
        for column in [
            "app_id",
            "workspace_id",
            "schema_version",
            "epoch",
            "change_head",
            "recover_after",
            "peer_id",
            "head",
            "applied_version",
            "pending",
            "raw_bytes",
            "projection_bytes",
            "item_records",
            "edge_records",
            "item_count",
            "edge_count",
            "rebuild_required",
        ] {
            query.expr_as(
                col("weft_item_space", column),
                Alias::new(format!("space_{column}")),
            );
        }
        query
            .from(Alias::new("weft_item"))
            .join(
                JoinType::InnerJoin,
                Alias::new("weft_item_space"),
                Cond::all()
                    .add(col("weft_item_space", "app_id").eq(&key.app_id))
                    .add(col("weft_item_space", "workspace_id").eq(&key.workspace_id)),
            )
            .cond_where(physical_keys::scope(key, "weft_item"))
            .and_where(col("weft_item", "item_id").eq(physical_keys::uuid_bytes(item_id)?));
        let row = db!(self.connection.query_one(&query))?.ok_or(ItemError::NotFound)?;
        Ok(ItemSnapshot {
            item: item_value(item::Model::from_query_result(&row, "")?)?,
            state: persistence::state(&super::entities::space::Model::from_query_result(
                &row, "space_",
            )?)?,
        })
    }

    pub async fn item_children(
        &self,
        key: &ItemSpaceKey,
        parent: Option<&str>,
        after: &str,
        limit: u32,
    ) -> ItemResult<ItemList> {
        self.item_children_at(key, &ItemReadPoint::Current, parent, after, limit)
            .await
    }

    pub async fn item_children_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        parent: Option<&str>,
        after: &str,
        limit: u32,
    ) -> ItemResult<ItemList> {
        self.item_list_at(key, point, "children", parent, after, limit)
            .await
    }

    /// List distinct visible parents in public UUID order. Pass the last returned
    /// UUID as the exclusive next-page boundary. An omitted relation spans all relations.
    pub async fn item_parent_ids(
        &self,
        key: &ItemSpaceKey,
        child: &str,
        relation: Option<&str>,
        after: Option<&str>,
        limit: u32,
    ) -> ItemResult<Vec<String>> {
        validate_page(key, limit)?;
        let tx = self.item_query_snapshot().await?;
        let result = async {
            let input = QuerySource::resolve(&tx, key, &ItemReadPoint::Current).await?;
            let query = parent_ids_query(&input, key, child, relation, after, limit)?;
            db!(tx.query_all(&query))?
                .iter()
                .map(|row| physical_keys::uuid_result(row, "", "item_id"))
                .collect()
        }
        .await;
        finish_read(tx, result).await
    }

    pub async fn item_parents(
        &self,
        key: &ItemSpaceKey,
        child: &str,
        after: &str,
        limit: u32,
    ) -> ItemResult<ItemList> {
        self.item_parents_at(key, &ItemReadPoint::Current, child, after, limit)
            .await
    }

    pub async fn item_parents_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        child: &str,
        after: &str,
        limit: u32,
    ) -> ItemResult<ItemList> {
        self.item_list_at(key, point, "parents", Some(child), after, limit)
            .await
    }

    async fn item_list_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        direction: &str,
        anchor: Option<&str>,
        after: &str,
        limit: u32,
    ) -> ItemResult<ItemList> {
        validate_page(key, limit)?;
        if let Some(id) = anchor {
            crdt::node_id(id)?;
        }
        let tx = self.item_query_snapshot().await?;
        let result = async {
            let input = QuerySource::resolve(&tx, key, point).await?;
            let query = list_page_query(&input, key, point, direction, anchor, after, limit)?;
            let rows = db!(tx.query_all(&query))?;
            decode_list_at(point, rows, key, direction, anchor, after, limit)
        }
        .await;
        finish_read(tx, result).await
    }

    pub async fn item_local_file(
        &self,
        key: &ItemSpaceKey,
        item_id: &str,
    ) -> ItemResult<Option<LocalFileState>> {
        crdt::validate_key(key)?;
        crdt::node_id(item_id)?;
        db!(local_file::Entity::find_by_id((
            key.app_id.clone(),
            key.workspace_id.clone(),
            item_id.to_owned()
        ))
        .one(&self.connection))?
        .map(local_state)
        .transpose()
    }
    pub async fn item_local_files(
        &self,
        key: &ItemSpaceKey,
        after: &str,
        limit: u32,
    ) -> ItemResult<LocalFileList> {
        validate_page(key, limit)?;
        let id = decode_cursor(key, "local", None, after)?;
        let mut rows = db!(local_file::Entity::find()
            .filter(local_file::Column::AppId.eq(&key.app_id))
            .filter(local_file::Column::WorkspaceId.eq(&key.workspace_id))
            .filter(local_file::Column::ItemId.gt(id))
            .order_by_asc(local_file::Column::ItemId)
            .limit(u64::from(limit) + 1)
            .all(&self.connection))?;
        let has_more = rows.len() > limit as usize;
        rows.truncate(limit as usize);
        let entries = rows
            .into_iter()
            .map(local_state)
            .collect::<ItemResult<Vec<_>>>()?;
        let through = match entries.last() {
            Some(e) => encode_cursor(key, "local", None, &e.item_id)?,
            None => after.to_owned(),
        };
        Ok(LocalFileList {
            entries,
            through,
            has_more,
        })
    }
    /// Merge availability under the same space lock as Item mutations and local choice writes.
    /// Returns (None, false) for removed/replaced content, and never overwrites selected/source.
    /// The boolean reports a committed change, so no-op observations need not wake subscribers.
    pub async fn item_record_file_fact(
        &self,
        key: &ItemSpaceKey,
        item_id: &str,
        fact: &LocalFileFact,
        preserve_ready: bool,
    ) -> ItemResult<(Option<LocalFileState>, bool)> {
        let tx = persistence::begin(self).await?;
        match self
            .item_record_file_fact_in_transaction(&tx, key, item_id, fact, preserve_ready)
            .await
        {
            Ok(value) => {
                db!(tx.commit())?;
                Ok(value)
            }
            Err(error) => {
                db!(tx.rollback())?;
                Err(error)
            }
        }
    }

    /// Caller owns the transaction and must roll it back on any error. The returned
    /// change is durable only after that transaction commits; selection/source are preserved.
    /// The caller acquires lock_file_lifecycle before any domain SQL lock and
    /// owns rollback on error. This borrowed path only takes the Item-space lock;
    /// it must not acquire the lifecycle fence after an external job/catalog lock.
    pub async fn item_record_file_fact_in_transaction(
        &self,
        tx: &DatabaseTransaction,
        key: &ItemSpaceKey,
        item_id: &str,
        fact: &LocalFileFact,
        preserve_ready: bool,
    ) -> ItemResult<(Option<LocalFileState>, bool)> {
        crdt::validate_key(key)?;
        crdt::node_id(item_id)?;
        if fact.size > MAX_ITEM_FILE_BYTES
            || fact.verified_bytes > fact.size
            || (fact.status == LocalFileStatus::Ready && fact.verified_bytes != fact.size)
            || (fact.status == LocalFileStatus::Missing && fact.verified_bytes != 0)
        {
            return Err(ItemError::InvalidMutation);
        }
        let _ = persistence::lock_space(tx, key).await?;
        let row = db!(item::Entity::find()
            .filter(Expr::col(item::Column::SpaceId).eq(physical_keys::space_expr(key)))
            .filter(item::Column::ItemId.eq(physical_keys::uuid_bytes(item_id)?))
            .one(tx))?;
        let Some(row) = row else {
            return Ok((None, false));
        };
        if !row.alive
            || row.kind != "file"
            || row.file_hash.as_deref() != Some(fact.hash.as_str())
            || row.file_size != Some(fact.size as i64)
        {
            return Ok((None, false));
        }
        let mut state = local_file_in_transaction(tx, key, item_id, &fact.hash).await?;
        let previous = state.clone();
        // Only a Ready fact for the current complete content can suppress later progress.
        if preserve_ready
            && state.hash == fact.hash
            && state.status == LocalFileStatus::Ready
            && state.verified_bytes == fact.size
        {
            return Ok((Some(state), false));
        }
        state.hash = fact.hash.clone();
        state.status = if fact.status == LocalFileStatus::Downloading && !state.selected {
            if fact.verified_bytes == 0 {
                LocalFileStatus::Missing
            } else {
                LocalFileStatus::Failed
            }
        } else {
            fact.status
        };
        state.verified_bytes = fact.verified_bytes;
        if state == previous {
            return Ok((Some(state), false));
        }
        db!(local_file::Entity::insert(local_file_model(key, &state))
            .on_conflict(
                OnConflict::columns([
                    local_file::Column::AppId,
                    local_file::Column::WorkspaceId,
                    local_file::Column::ItemId,
                ])
                .update_columns([
                    local_file::Column::Hash,
                    local_file::Column::Status,
                    local_file::Column::VerifiedBytes,
                ])
                .to_owned()
            )
            .exec_without_returning(tx))?;
        crate::notify_changed(tx).await.map_err(ItemError::from)?;
        Ok((Some(state), true))
    }

    /// Change only selection/source, preserving the current availability under the space lock.
    /// None retains the latest source, not a source captured by an earlier caller snapshot.
    /// Pairing authorization remains the caller's responsibility, as with other local storage APIs.
    pub async fn item_set_file_choice(
        &self,
        key: &ItemSpaceKey,
        item_id: &str,
        source_pairing_id: Option<&str>,
        selected: bool,
    ) -> ItemResult<LocalFileState> {
        crdt::validate_key(key)?;
        crdt::node_id(item_id)?;
        if source_pairing_id.is_some_and(|id| !crdt::valid_id(id)) {
            return Err(ItemError::InvalidMutation);
        }
        let tx = persistence::begin(self).await?;
        let result = async {
            let _ = persistence::lock_space(&tx, key).await?;
            let row = db!(item::Entity::find()
                .filter(Expr::col(item::Column::SpaceId).eq(physical_keys::space_expr(key)))
                .filter(item::Column::ItemId.eq(physical_keys::uuid_bytes(item_id)?))
                .one(&tx))?
            .ok_or(ItemError::NotFound)?;
            if !row.alive {
                return Err(ItemError::NotFound);
            }
            if row.kind != "file" {
                return Err(ItemError::InvalidMutation);
            }
            let hash = row.file_hash.ok_or(ItemError::Schema)?;
            let mut state = local_file_in_transaction(&tx, key, item_id, &hash).await?;
            let previous = state.clone();
            if let Some(source) = source_pairing_id {
                state.source_pairing_id = Some(source.to_owned());
            }
            if selected && state.source_pairing_id.is_none() {
                return Err(ItemError::InvalidMutation);
            }
            state.selected = selected;
            if state == previous {
                return Ok(state);
            }
            db!(local_file::Entity::insert(local_file_model(key, &state))
                .on_conflict(
                    OnConflict::columns([
                        local_file::Column::AppId,
                        local_file::Column::WorkspaceId,
                        local_file::Column::ItemId,
                    ])
                    .update_columns([
                        local_file::Column::SourcePairingId,
                        local_file::Column::Selected,
                    ])
                    .to_owned()
                )
                .exec_without_returning(&tx))?;
            crate::notify_changed(&tx).await.map_err(ItemError::from)?;
            Ok(state)
        }
        .await;
        match result {
            Ok(value) => {
                db!(tx.commit())?;
                Ok(value)
            }
            Err(error) => {
                db!(tx.rollback())?;
                Err(error)
            }
        }
    }

    /// Replace a complete trusted state. Concurrent runtime facts and choices use the narrow
    /// methods above so an earlier caller snapshot cannot overwrite another writer's fields.
    pub async fn item_set_local_file(
        &self,
        key: &ItemSpaceKey,
        state: &LocalFileState,
    ) -> ItemResult<LocalFileState> {
        crdt::validate_key(key)?;
        crdt::node_id(&state.item_id)?;
        if state
            .source_pairing_id
            .as_ref()
            .is_some_and(|id| !crdt::valid_id(id))
        {
            return Err(ItemError::InvalidMutation);
        }
        let tx = persistence::begin(self).await?;
        let result = async {
            let _ = persistence::lock_space(&tx, key).await?;
            let row = db!(item::Entity::find()
                .filter(Expr::col(item::Column::SpaceId).eq(physical_keys::space_expr(key)))
                .filter(item::Column::ItemId.eq(physical_keys::uuid_bytes(&state.item_id)?))
                .one(&tx))?
            .ok_or(ItemError::NotFound)?;
            if row.kind != "file" || row.file_hash.as_deref() != Some(state.hash.as_str()) {
                return Err(ItemError::StaleVersion);
            }
            let size = row.file_size.ok_or(ItemError::Schema)?;
            if size < 0
                || state.verified_bytes > size as u64
                || (state.status == LocalFileStatus::Ready && state.verified_bytes != size as u64)
                || (state.status == LocalFileStatus::Missing && state.verified_bytes != 0)
            {
                return Err(ItemError::InvalidMutation);
            }
            db!(local_file::Entity::insert(local_file::ActiveModel {
                app_id: Set(key.app_id.clone()),
                workspace_id: Set(key.workspace_id.clone()),
                item_id: Set(state.item_id.clone()),
                hash: Set(state.hash.clone()),
                source_pairing_id: Set(state.source_pairing_id.clone()),
                selected: Set(state.selected),
                status: Set(status_name(state.status).into()),
                verified_bytes: Set(state.verified_bytes as i64),
            })
            .on_conflict(
                OnConflict::columns([
                    local_file::Column::AppId,
                    local_file::Column::WorkspaceId,
                    local_file::Column::ItemId
                ])
                .update_columns([
                    local_file::Column::Hash,
                    local_file::Column::SourcePairingId,
                    local_file::Column::Selected,
                    local_file::Column::Status,
                    local_file::Column::VerifiedBytes
                ])
                .to_owned()
            )
            .exec_without_returning(&tx))?;
            crate::notify_changed(&tx).await.map_err(ItemError::from)?;
            Ok(state.clone())
        }
        .await;
        match result {
            Ok(value) => {
                db!(tx.commit())?;
                Ok(value)
            }
            Err(error) => {
                db!(tx.rollback())?;
                Err(error)
            }
        }
    }
}

async fn local_file_in_transaction(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    item_id: &str,
    hash: &str,
) -> ItemResult<LocalFileState> {
    let row = db!(local_file::Entity::find_by_id((
        key.app_id.clone(),
        key.workspace_id.clone(),
        item_id.to_owned()
    ))
    .one(tx))?;
    match row {
        Some(row) => local_state(row),
        None => Ok(LocalFileState {
            item_id: item_id.to_owned(),
            hash: hash.to_owned(),
            source_pairing_id: None,
            selected: false,
            status: LocalFileStatus::Missing,
            verified_bytes: 0,
        }),
    }
}

fn local_file_model(key: &ItemSpaceKey, state: &LocalFileState) -> local_file::ActiveModel {
    local_file::ActiveModel {
        app_id: Set(key.app_id.clone()),
        workspace_id: Set(key.workspace_id.clone()),
        item_id: Set(state.item_id.clone()),
        hash: Set(state.hash.clone()),
        source_pairing_id: Set(state.source_pairing_id.clone()),
        selected: Set(state.selected),
        status: Set(status_name(state.status).into()),
        verified_bytes: Set(state.verified_bytes as i64),
    }
}

fn status_name(status: LocalFileStatus) -> &'static str {
    match status {
        LocalFileStatus::Missing => "missing",
        LocalFileStatus::Downloading => "downloading",
        LocalFileStatus::Ready => "ready",
        LocalFileStatus::Failed => "failed",
    }
}
pub(super) fn local_state(row: local_file::Model) -> ItemResult<LocalFileState> {
    let status = match row.status.as_str() {
        "missing" => LocalFileStatus::Missing,
        "downloading" => LocalFileStatus::Downloading,
        "ready" => LocalFileStatus::Ready,
        "failed" => LocalFileStatus::Failed,
        _ => return Err(ItemError::Schema),
    };
    if row.verified_bytes < 0 || row.verified_bytes as u64 > MAX_ITEM_FILE_BYTES {
        return Err(ItemError::Schema);
    }
    Ok(LocalFileState {
        item_id: row.item_id,
        hash: row.hash,
        source_pairing_id: row.source_pairing_id,
        selected: row.selected,
        status,
        verified_bytes: row.verified_bytes as u64,
    })
}

pub(super) fn item_value(row: item::Model) -> ItemResult<Item> {
    let kind = crdt::parse_kind(&row.kind)?;
    let file = file(row.file_hash, row.file_size, row.media_type)?;
    if (kind == ItemContentKind::File) != file.is_some()
        || kind.has_body() != row.body_ref.is_some()
    {
        return Err(ItemError::Schema);
    }
    crdt::validate_text(&row.title, MAX_ITEM_TITLE_BYTES)?;
    let item_id = physical_keys::uuid_string(&row.item_id)?;
    if row.body_ref.as_ref().is_some_and(|id| id != &item_id) {
        return Err(ItemError::Schema);
    }
    let properties: ItemProperties =
        serde_json::from_str(&row.properties).map_err(|_| ItemError::Schema)?;
    crdt::properties_json(&properties, MAX_ITEM_SHARD_BYTES)?;
    Ok(Item {
        summary: ItemSummary {
            id: item_id,
            kind,
            types: projected_types(&row.types)?,
            title: row.title,
            file,
            alive: row.alive,
        },
        properties,
        body_ref: row.body_ref,
    })
}

#[cfg(test)]
mod read_point_cursor_tests {
    use super::*;

    #[test]
    fn directory_pages_reject_other_read_points_and_retained_owners() {
        let key = ItemSpaceKey {
            app_id: "cursor-test".into(),
            workspace_id: "space".into(),
        };
        let parent = "00000000-0000-4000-8000-000000000001";
        let id = "00000000-0000-4000-8000-000000000002";
        let retained = |owner: &str| {
            ItemReadPoint::Retained(RetainedItemInput {
                database_id: "00000000-0000-4000-8000-000000000003".into(),
                space: key.clone(),
                version: ItemReadVersion {
                    epoch: "00000000-0000-4000-8000-000000000004".into(),
                    change_head: 7,
                },
                retention_id: owner.into(),
            })
        };
        // Two owners may retain the same revision, but a page belongs to its owner.
        let points = [
            ItemReadPoint::Current,
            retained("00000000-0000-4000-8000-000000000005"),
            retained("00000000-0000-4000-8000-000000000006"),
        ];
        let position = crdt::position_bytes(vec![0x80]).unwrap().to_string();
        for point in &points {
            let ordered = ordered_cursor_at(point, &key, parent, &position, id).unwrap();
            for other in &points {
                assert_eq!(
                    decode_ordered_cursor_at(other, &key, parent, &ordered).is_ok(),
                    point == other,
                );
            }
            for (direction, anchor) in [("children", None), ("parents", Some(parent))] {
                let cursor = encode_cursor_at(point, &key, direction, anchor, id).unwrap();
                for other in &points {
                    assert_eq!(
                        decode_cursor_at(other, &key, direction, anchor, &cursor).is_ok(),
                        point == other,
                    );
                }
            }
        }
    }
}
