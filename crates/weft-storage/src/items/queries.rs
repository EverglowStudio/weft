mod window;

use super::{
    crdt,
    entities::{item, local_file},
    persistence,
    query_dsl::col,
    query_source::{OwnerRef, QuerySource, QueryTable},
    *,
};
use crate::{Store, repository::db};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait, FromQueryResult, QueryFilter,
    QueryOrder, QueryResult, QuerySelect, Set,
    sea_query::{
        Alias, Cond, Expr, ExprTrait, JoinType, OnConflict, Order, Query, SelectStatement,
        SimpleExpr,
    },
};

fn eq_col(left_table: &str, left: &str, right_table: &str, right: &str) -> SimpleExpr {
    col(left_table, left).eq(col(right_table, right))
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

fn validate_page(key: &ItemSpaceKey, limit: u32) -> ItemResult<()> {
    crdt::validate_key(key)?;
    if !(1..=MAX_ITEM_PAGE).contains(&limit) {
        Err(ItemError::InvalidPage)
    } else {
        Ok(())
    }
}

fn ordered_cursor(
    key: &ItemSpaceKey,
    parent: &str,
    position: &str,
    id: &str,
) -> ItemResult<String> {
    serde_json::to_string(&(3_u8, key, "ordered_children", parent, position, id))
        .map_err(|_| ItemError::InvalidPage)
}

fn decode_ordered_cursor(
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
        u8,
        ItemSpaceKey,
        String,
        String,
        String,
        String,
    ) = serde_json::from_str(after).map_err(|_| ItemError::InvalidPage)?;
    if binding != 3_u8 || &scope != key || direction != "ordered_children" || saved_parent != parent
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
        .and_where(col("e", "relation_id").eq(input.name_expr_in(col(alias, "space_id"), relation)))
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

    direction: &str,
    anchor: Option<&str>,
    after: &str,
    limit: u32,
) -> ItemResult<SelectStatement> {
    let ordered = direction == "children" && anchor.is_some();
    let (after_id, after_order) = if let Some(parent) = anchor.filter(|_| ordered) {
        (String::new(), decode_ordered_cursor(key, parent, after)?)
    } else {
        (decode_cursor(key, direction, anchor, after)?, None)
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
        .and_where(
            col("dt", "type_id").eq(input.name_expr_in(col(alias, "space_id"), DIRECTORY_TYPE)),
        )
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
        .and_where(col("i", "alive").eq(Expr::Constant(true.into())));
    if let Some((anchor, relation, anchor_column, neighbor_column)) = neighbor {
        let edge_scope = Cond::all()
            .add(col("e", anchor_column).eq(physical_keys::item_key(
                input.dictionary_space(key),
                physical_keys::uuid_bytes(anchor)?,
            )))
            .add(
                col("e", "relation_id").eq(input.name_expr_in(input.space(key), relation.as_str())),
            )
            .add(col("e", "alive").eq(true));
        query.cond_where(edge_scope);
        let edges = input.table_as(QueryTable::Edge, "e");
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
        query.and_where(
            col("e", "relation_id").eq(input.name_expr(key, &crdt::identifier(relation)?)),
        );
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
    query_dsl::item_summary(&mut query, "i");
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
        query_dsl::edge_summary(&mut query, "e");
    } else {
        query.order_by((Alias::new("i"), Alias::new("item_id")), Order::Asc);
    }
    Ok(query)
}

fn decode_list(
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
                ordered_cursor(key, anchor.ok_or(ItemError::InvalidPage)?, &position, &id)?
            } else {
                encode_cursor(key, direction, anchor, &id)?
            };
            Some(edge_value(&row)?)
        } else {
            through = encode_cursor(key, direction, anchor, &item.id)?;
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

pub(super) fn projected_types(json: &str) -> ItemResult<Vec<String>> {
    let values: Vec<String> = serde_json::from_str(json).map_err(|_| ItemError::Schema)?;
    if crdt::canonical_types(&values).map_err(|_| ItemError::Schema)? != values {
        return Err(ItemError::Schema);
    }
    Ok(values)
}

async fn item_get_tx(
    tx: DatabaseTransaction,
    key: &ItemSpaceKey,
    item_id: &str,
) -> ItemResult<Option<Item>> {
    let result = async {
        let input = QuerySource::resolve(&tx, key).await?;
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

async fn file_binding_tx(
    tx: DatabaseTransaction,
    publication_objects_present: &std::sync::atomic::AtomicBool,
    key: &ItemSpaceKey,
    hash: &str,
    missing: bool,
) -> ItemResult<Option<(u64, FileHashAuthorization)>> {
    let result = async {
        let input = QuerySource::resolve(&tx, key).await?;
        let Some(space_id) = input.resolved_space_id() else {
            return Ok(None);
        };
        let has_pub = has_publication_objects(&tx, publication_objects_present).await?;
        let Some((size, lineage_hashes)) =
            find_authorized_lineage(&tx, &input, space_id, key, has_pub, hash, missing).await?
        else {
            return Ok(None);
        };
        let epochs = read_file_revocation_epochs(&tx, key, &lineage_hashes).await?;
        let lineage = lineage_hashes
            .into_iter()
            .map(|h| {
                let epoch = epochs.get(&h).copied().unwrap_or(0);
                (h, epoch)
            })
            .collect();
        Ok(Some((
            size,
            FileHashAuthorization {
                space_epoch: input.space_epoch().to_owned(),
                lineage,
            },
        )))
    }
    .await;
    finish_read(tx, result).await
}

fn valid_expected_file_auth(hash: &str, expected: &FileHashAuthorization) -> bool {
    !expected.space_epoch.is_empty()
        && !expected.lineage.is_empty()
        && expected.lineage.len() <= MAX_DERIVED_LINEAGE_DEPTH + 1
        && expected.lineage[0].0 == hash
        && expected.lineage.iter().all(|(h, _)| valid_file_hash(h))
}

async fn verify_file_hash_authorization_tx(
    tx: DatabaseTransaction,
    publication_objects_present: &std::sync::atomic::AtomicBool,
    key: &ItemSpaceKey,
    hash: &str,
    expected: &FileHashAuthorization,
) -> ItemResult<bool> {
    let result = async {
        let input = QuerySource::resolve(&tx, key).await?;
        let Some(space_id) = input.resolved_space_id() else {
            return Ok(false);
        };
        if input.space_epoch() != expected.space_epoch {
            return Ok(false);
        }
        let expected_hashes: Vec<String> =
            expected.lineage.iter().map(|(h, _)| h.clone()).collect();
        let epochs = read_file_revocation_epochs(&tx, key, &expected_hashes).await?;
        for (h, bound_epoch) in &expected.lineage {
            if epochs.get(h).copied().unwrap_or(0) != *bound_epoch {
                return Ok(false);
            }
        }
        let has_pub = has_publication_objects(&tx, publication_objects_present).await?;
        Ok(
            find_authorized_lineage(&tx, &input, space_id, key, has_pub, hash, false)
                .await?
                .is_some(),
        )
    }
    .await;
    finish_read(tx, result).await
}

async fn item_snapshot_in(
    conn: &impl ConnectionTrait,
    key: &ItemSpaceKey,
    item_id: &str,
) -> ItemResult<ItemSnapshot> {
    use sea_orm::FromQueryResult;
    crdt::validate_key(key)?;
    crdt::node_id(item_id)?;
    let mut query = Query::select();
    for &column in QueryTable::Item.columns() {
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
    let row = db!(conn.query_one(&query))?.ok_or(ItemError::NotFound)?;
    Ok(ItemSnapshot {
        item: item_value(item::Model::from_query_result(&row, "")?)?,
        state: persistence::state(&super::entities::space::Model::from_query_result(
            &row, "space_",
        )?)?,
    })
}

impl crate::ItemReadHandle {
    pub async fn item_get(&self, key: &ItemSpaceKey, item_id: &str) -> ItemResult<Option<Item>> {
        crdt::validate_key(key)?;
        crdt::node_id(item_id)?;
        let tx = self.item_query_snapshot().await?;
        item_get_tx(tx, key, item_id).await
    }

    pub async fn item_snapshot(
        &self,
        key: &ItemSpaceKey,
        item_id: &str,
    ) -> ItemResult<ItemSnapshot> {
        item_snapshot_in(&self.connection, key, item_id).await
    }

    pub async fn item_has_ready_file_hash(
        &self,
        key: &ItemSpaceKey,
        hash: &str,
    ) -> ItemResult<bool> {
        Ok(self.authorize_ready_file_hash(key, hash).await?.is_some())
    }

    pub async fn authorize_ready_file_hash(
        &self,
        key: &ItemSpaceKey,
        hash: &str,
    ) -> ItemResult<Option<FileHashAuthorization>> {
        crdt::validate_key(key)?;
        if !valid_file_hash(hash) {
            return Err(ItemError::InvalidMutation);
        }
        let tx = self.item_query_snapshot().await?;
        Ok(
            file_binding_tx(tx, &self.publication_objects_present, key, hash, false)
                .await?
                .map(|(_, auth)| auth),
        )
    }

    pub async fn missing_file_binding(
        &self,
        key: &ItemSpaceKey,
        hash: &str,
    ) -> ItemResult<Option<(u64, FileHashAuthorization)>> {
        crdt::validate_key(key)?;
        if !valid_file_hash(hash) {
            return Err(ItemError::InvalidMutation);
        }
        let tx = self.item_query_snapshot().await?;
        file_binding_tx(tx, &self.publication_objects_present, key, hash, true).await
    }

    pub async fn verify_file_hash_authorization(
        &self,
        key: &ItemSpaceKey,
        hash: &str,
        expected: &FileHashAuthorization,
    ) -> ItemResult<bool> {
        crdt::validate_key(key)?;
        if !valid_file_hash(hash) {
            return Err(ItemError::InvalidMutation);
        }
        if !valid_expected_file_auth(hash, expected) {
            return Ok(false);
        }
        let tx = self.item_query_snapshot().await?;
        verify_file_hash_authorization_tx(
            tx,
            &self.publication_objects_present,
            key,
            hash,
            expected,
        )
        .await
    }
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
        crdt::validate_key(key)?;
        crdt::node_id(item_id)?;
        let tx = self.item_query_snapshot().await?;
        item_get_tx(tx, key, item_id).await
    }

    /// Read only the metadata header, including the retained file identity.
    pub async fn item_summary(
        &self,
        key: &ItemSpaceKey,

        item_id: &str,
    ) -> ItemResult<Option<ItemSummary>> {
        crdt::validate_key(key)?;
        crdt::node_id(item_id)?;
        let tx = self.item_query_snapshot().await?;
        let result = async {
            let input = QuerySource::resolve(&tx, key).await?;
            let query = Query::select()
                .columns(query_dsl::ITEM_SUMMARY)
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

    /// Return whether `key` currently contains at least one live authorized Ready `File`
    /// Item binding for `hash` (including live source-lineage verification for derived
    /// media outputs).
    pub async fn item_has_ready_file_hash(
        &self,
        key: &ItemSpaceKey,
        hash: &str,
    ) -> ItemResult<bool> {
        Ok(self.authorize_ready_file_hash(key, hash).await?.is_some())
    }

    /// Resolve a live workspace-scoped authorization witness for `hash`, including
    /// the space's projection epoch and monotonic per-hash revocation epochs across the
    /// full verified lineage (for derived media outputs, back to a live non-derived
    /// Ready `File` Item in the same workspace).
    pub async fn authorize_ready_file_hash(
        &self,
        key: &ItemSpaceKey,
        hash: &str,
    ) -> ItemResult<Option<FileHashAuthorization>> {
        Ok(self
            .file_binding(key, hash, false)
            .await?
            .map(|(_, auth)| auth))
    }

    /// A live metadata binding for a missing file. This never authorizes local CAS
    /// access. The scoped peer must independently authorize the exact hash and size.
    pub async fn missing_file_binding(
        &self,
        key: &ItemSpaceKey,
        hash: &str,
    ) -> ItemResult<Option<(u64, FileHashAuthorization)>> {
        self.file_binding(key, hash, true).await
    }

    async fn file_binding(
        &self,
        key: &ItemSpaceKey,
        hash: &str,
        missing: bool,
    ) -> ItemResult<Option<(u64, FileHashAuthorization)>> {
        crdt::validate_key(key)?;
        if !valid_file_hash(hash) {
            return Err(ItemError::InvalidMutation);
        }
        let tx = self.item_query_snapshot().await?;
        file_binding_tx(tx, &self.publication_objects_present, key, hash, missing).await
    }

    /// Revalidate a previously issued `FileHashAuthorization` against live storage state.
    /// Returns `false` if the space epoch changed, any hash in `expected.lineage` experienced
    /// a revocation epoch bump (preventing revival of unused tickets after revoke+rebind), or
    /// `hash` no longer has a live authorized Ready `File` Item lineage in `key`.
    pub async fn verify_file_hash_authorization(
        &self,
        key: &ItemSpaceKey,
        hash: &str,
        expected: &FileHashAuthorization,
    ) -> ItemResult<bool> {
        crdt::validate_key(key)?;
        if !valid_file_hash(hash) {
            return Err(ItemError::InvalidMutation);
        }
        if !valid_expected_file_auth(hash, expected) {
            return Ok(false);
        }
        let tx = self.item_query_snapshot().await?;
        verify_file_hash_authorization_tx(
            tx,
            &self.publication_objects_present,
            key,
            hash,
            expected,
        )
        .await
    }

    pub async fn item_snapshot(
        &self,
        key: &ItemSpaceKey,
        item_id: &str,
    ) -> ItemResult<ItemSnapshot> {
        item_snapshot_in(&self.connection, key, item_id).await
    }

    pub async fn item_children(
        &self,
        key: &ItemSpaceKey,

        parent: Option<&str>,
        after: &str,
        limit: u32,
    ) -> ItemResult<ItemList> {
        self.item_list(key, "children", parent, after, limit).await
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
            let input = QuerySource::resolve(&tx, key).await?;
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
        self.item_list(key, "parents", Some(child), after, limit)
            .await
    }

    async fn item_list(
        &self,
        key: &ItemSpaceKey,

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
            let input = QuerySource::resolve(&tx, key).await?;
            let query = list_page_query(&input, key, direction, anchor, after, limit)?;
            let rows = db!(tx.query_all(&query))?;
            decode_list(rows, key, direction, anchor, after, limit)
        }
        .await;
        finish_read(tx, result).await
    }

    pub async fn item_local_file(
        &self,
        key: &ItemSpaceKey,
        item_id: &str,
    ) -> ItemResult<Option<LocalFileState>> {
        Self::item_local_file_in(&self.connection, key, item_id).await
    }

    /// Observe the exact File selection and verified progress in the caller's snapshot.
    pub async fn item_local_file_in(
        connection: &impl ConnectionTrait,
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
        .one(connection))?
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
        if previous.status == LocalFileStatus::Ready
            && (state.status != LocalFileStatus::Ready
                || state.hash != previous.hash
                || state.verified_bytes != previous.verified_bytes)
        {
            bump_file_revocation(tx, key, &previous.hash).await?;
        }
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
            let previous = local_file_in_transaction(&tx, key, &state.item_id, &state.hash).await?;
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
            if previous.status == LocalFileStatus::Ready
                && (state.status != LocalFileStatus::Ready
                    || state.hash != previous.hash
                    || state.verified_bytes != previous.verified_bytes)
            {
                bump_file_revocation(&tx, key, &previous.hash).await?;
            }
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

const FILE_HASH_AUTH_BATCH: u64 = 128;
const MAX_DERIVED_LINEAGE_DEPTH: usize = 8;
const MAX_LINEAGE_STEPS: usize = 64;
const DERIVED_NAMESPACES: [&str; 2] = ["weft.media-derive", "weft.media.derive"];

fn valid_file_hash(hash: &str) -> bool {
    hash.len() == 64
        && hash
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

#[derive(serde::Deserialize)]
struct DerivedCanonicalId {
    source: DerivedSource,
}

#[derive(serde::Deserialize)]
struct DerivedSource {
    hash: String,
    size: u64,
}

fn parse_derived_source(canonical_id: &str) -> Option<(String, i64)> {
    let parsed: DerivedCanonicalId = serde_json::from_str(canonical_id).ok()?;
    if !valid_file_hash(&parsed.source.hash) || parsed.source.size == 0 {
        return None;
    }
    let size = i64::try_from(parsed.source.size).ok()?;
    Some((parsed.source.hash, size))
}

pub(super) async fn bump_file_revocation(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    hash: &str,
) -> ItemResult<()> {
    if !valid_file_hash(hash) {
        return Ok(());
    }
    let query = Query::insert()
        .into_table(Alias::new("weft_item_file_revocation"))
        .columns([
            Alias::new("app_id"),
            Alias::new("workspace_id"),
            Alias::new("hash"),
            Alias::new("epoch"),
        ])
        .values_panic([
            key.app_id.as_str().into(),
            key.workspace_id.as_str().into(),
            hash.into(),
            1_i64.into(),
        ])
        .on_conflict(
            OnConflict::columns([
                Alias::new("app_id"),
                Alias::new("workspace_id"),
                Alias::new("hash"),
            ])
            .value(
                Alias::new("epoch"),
                Expr::col((Alias::new("weft_item_file_revocation"), Alias::new("epoch")))
                    .add(1_i64),
            )
            .to_owned(),
        )
        .to_owned();
    db!(tx.execute(&query))?;
    Ok(())
}

async fn read_file_revocation_epochs(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    hashes: &[String],
) -> ItemResult<std::collections::HashMap<String, u64>> {
    if hashes.is_empty() {
        return Ok(std::collections::HashMap::new());
    }
    let query = Query::select()
        .column(Alias::new("hash"))
        .column(Alias::new("epoch"))
        .from(Alias::new("weft_item_file_revocation"))
        .and_where(Expr::col(Alias::new("app_id")).eq(&key.app_id))
        .and_where(Expr::col(Alias::new("workspace_id")).eq(&key.workspace_id))
        .and_where(Expr::col(Alias::new("hash")).is_in(hashes.iter().map(String::as_str)))
        .to_owned();
    let rows = db!(tx.query_all(&query))?;
    let mut epochs = std::collections::HashMap::with_capacity(rows.len());
    for row in rows {
        let hash: String = row.try_get("", "hash")?;
        let epoch: i64 = row.try_get("", "epoch")?;
        if epoch < 0 {
            return Err(ItemError::Schema);
        }
        epochs.insert(hash, epoch as u64);
    }
    Ok(epochs)
}

async fn has_publication_objects(
    tx: &DatabaseTransaction,
    present: &std::sync::atomic::AtomicBool,
) -> ItemResult<bool> {
    if present.load(std::sync::atomic::Ordering::Acquire) {
        return Ok(true);
    }
    let mut query = Query::select();
    match tx.get_database_backend() {
        sea_orm::DbBackend::Sqlite => {
            query
                .column(Alias::new("name"))
                .from(Alias::new("sqlite_schema"))
                .and_where(Expr::col(Alias::new("type")).eq("table"))
                .and_where(Expr::col(Alias::new("name")).eq("weft_publication_object"))
                .limit(1);
        }
        sea_orm::DbBackend::Postgres => {
            query
                .column(Alias::new("table_name"))
                .from((Alias::new("information_schema"), Alias::new("tables")))
                .and_where(
                    Expr::col(Alias::new("table_schema"))
                        .eq(sea_orm::sea_query::Func::cust(Alias::new("current_schema"))),
                )
                .and_where(Expr::col(Alias::new("table_name")).eq("weft_publication_object"))
                .limit(1);
        }
        _ => return Err(ItemError::Schema),
    }
    let found = db!(tx.query_one(&query))?.is_some();
    if found {
        // Publication tables are never dropped at runtime; cache only presence.
        present.store(true, std::sync::atomic::Ordering::Release);
    }
    Ok(found)
}

async fn find_authorized_lineage(
    tx: &DatabaseTransaction,
    input: &QuerySource,
    space_id: i64,
    key: &ItemSpaceKey,
    has_publication_table: bool,
    root_hash: &str,
    missing: bool,
) -> ItemResult<Option<(u64, Vec<String>)>> {
    struct LineageStep {
        hash: String,
        expected_size: Option<i64>,
        root_size: Option<u64>,
        lineage: Vec<String>,
        visited_items: std::collections::HashSet<String>,
        visited_hashes: std::collections::HashSet<String>,
    }

    let mut stack = vec![LineageStep {
        hash: root_hash.to_owned(),
        expected_size: None,
        root_size: None,
        lineage: vec![root_hash.to_owned()],
        visited_items: std::collections::HashSet::new(),
        visited_hashes: std::collections::HashSet::from([root_hash.to_owned()]),
    }];
    let mut steps_explored = 0usize;

    while let Some(step) = stack.pop() {
        steps_explored += 1;
        if steps_explored > MAX_LINEAGE_STEPS {
            return Ok(None);
        }
        let mut cursor: Option<Vec<u8>> = None;
        let mut deferred: Vec<LineageStep> = Vec::new();
        loop {
            let mut item_query = Query::select();
            item_query
                .column(Alias::new("item_id"))
                .column(Alias::new("file_size"))
                .from(input.table(QueryTable::Item))
                .and_where(Expr::col(Alias::new("file_hash")).eq(&step.hash))
                .and_where(Expr::col(Alias::new("space_id")).eq(space_id))
                .and_where(Expr::col(Alias::new("alive")).eq(true))
                .and_where(Expr::col(Alias::new("kind")).eq("file"))
                .and_where(Expr::col(Alias::new("file_size")).is_not_null())
                .and_where(Expr::col(Alias::new("file_size")).gte(0_i64))
                .order_by(Alias::new("item_id"), Order::Asc)
                .limit(FILE_HASH_AUTH_BATCH);
            if let Some(size) = step.expected_size {
                item_query.and_where(Expr::col(Alias::new("file_size")).eq(size));
            }
            if let Some(after) = cursor.as_ref() {
                item_query.and_where(Expr::col(Alias::new("item_id")).gt(after.clone()));
            }
            let rows = db!(tx.query_all(&item_query))?;
            if rows.is_empty() {
                break;
            }
            let batch_len = rows.len();
            let mut candidates = std::collections::HashMap::with_capacity(batch_len);
            let mut item_ids = Vec::with_capacity(batch_len);
            let mut last_id: Option<Vec<u8>> = None;
            for row in rows {
                let raw_id: Vec<u8> = row.try_get("", "item_id")?;
                let file_size: i64 = row.try_get("", "file_size")?;
                let item_id = physical_keys::uuid_string(&raw_id)?;
                last_id = Some(raw_id);
                if step.visited_items.contains(&item_id) {
                    continue;
                }
                candidates.insert(item_id.clone(), file_size);
                item_ids.push(item_id);
            }
            if !item_ids.is_empty() {
                let local_query = Query::select()
                    .column(Alias::new("item_id"))
                    .column(Alias::new("verified_bytes"))
                    .column(Alias::new("status"))
                    .column(Alias::new("hash"))
                    .from(Alias::new("weft_item_local_file"))
                    .and_where(Expr::col(Alias::new("app_id")).eq(&key.app_id))
                    .and_where(Expr::col(Alias::new("workspace_id")).eq(&key.workspace_id))
                    .and_where(Expr::col(Alias::new("item_id")).is_in(item_ids.clone()))
                    .to_owned();
                let local_rows = db!(tx.query_all(&local_query))?;
                // Missing facts are normally implicit. Never use a failed or
                // partially verified local transfer as a missing-file binding.
                let mut eligible = if missing {
                    item_ids
                        .into_iter()
                        .collect::<std::collections::BTreeSet<_>>()
                } else {
                    Default::default()
                };
                for row in local_rows {
                    let item_id: String = row.try_get("", "item_id")?;
                    let verified_bytes: i64 = row.try_get("", "verified_bytes")?;
                    let status: String = row.try_get("", "status")?;
                    let hash: String = row.try_get("", "hash")?;
                    let ready =
                        status == "ready" && candidates.get(&item_id) == Some(&verified_bytes);
                    if missing {
                        if hash != step.hash
                            || !(status == "missing" || (step.root_size.is_some() && ready))
                        {
                            eligible.remove(&item_id);
                        }
                    } else if hash == step.hash && ready {
                        eligible.insert(item_id);
                    }
                }
                let root_size = |id: &String| step.root_size.unwrap_or(candidates[id] as u64);
                if let Some(first) = eligible.first() {
                    if !has_publication_table {
                        return Ok(Some((root_size(first), step.lineage)));
                    }
                    let mut pub_query = Query::select();
                    pub_query
                        .expr_as(col("o", "item_id"), Alias::new("item_id"))
                        .expr_as(col("o", "canonical_id"), Alias::new("canonical_id"))
                        .expr_as(col("s", "app_id"), Alias::new("scope_app_id"))
                        .expr_as(col("s", "workspace_id"), Alias::new("scope_workspace_id"))
                        .from_as(Alias::new("weft_publication_object"), Alias::new("o"))
                        .join_as(
                            JoinType::LeftJoin,
                            Alias::new("weft_publication_scope"),
                            Alias::new("s"),
                            Cond::all()
                                .add(col("s", "namespace").eq(col("o", "namespace")))
                                .add(
                                    col("s", "publication_scope").eq(col("o", "publication_scope")),
                                ),
                        )
                        .and_where(col("o", "item_id").is_in(eligible.clone()))
                        .cond_where(
                            Cond::any()
                                .add(col("o", "namespace").is_in(DERIVED_NAMESPACES))
                                .add(col("s", "plugin_id").is_in(DERIVED_NAMESPACES)),
                        )
                        .order_by((Alias::new("o"), Alias::new("item_id")), Order::Asc)
                        .order_by((Alias::new("o"), Alias::new("canonical_id")), Order::Asc);
                    let pub_rows = db!(tx.query_all(&pub_query))?;
                    let mut derived_sources: std::collections::HashMap<
                        String,
                        Vec<Option<(String, i64)>>,
                    > = std::collections::HashMap::new();
                    for row in pub_rows {
                        let item_id: String = row.try_get("", "item_id")?;
                        let canonical_id: String = row.try_get("", "canonical_id")?;
                        let scope_app: Option<String> = row.try_get("", "scope_app_id")?;
                        let scope_ws: Option<String> = row.try_get("", "scope_workspace_id")?;
                        match (scope_app.as_deref(), scope_ws.as_deref()) {
                            (Some(app), Some(ws))
                                if app == key.app_id && ws == key.workspace_id =>
                            {
                                derived_sources
                                    .entry(item_id)
                                    .or_default()
                                    .push(parse_derived_source(&canonical_id));
                            }
                            (None, _) | (_, None) => {
                                // Dangling derived publication row without scope fails closed.
                                derived_sources.entry(item_id).or_default().push(None);
                            }
                            _ => {}
                        }
                    }
                    for sources in derived_sources.values_mut() {
                        sources.sort();
                    }
                    // Prefer any independent non-derived eligible File Item in this workspace.
                    for item_id in &eligible {
                        if !derived_sources.contains_key(item_id) {
                            return Ok(Some((root_size(item_id), step.lineage)));
                        }
                    }
                    if step.lineage.len() <= MAX_DERIVED_LINEAGE_DEPTH {
                        for item_id in eligible {
                            let Some(sources) = derived_sources.get(&item_id) else {
                                continue;
                            };
                            for source in sources.iter().flatten() {
                                let (source_hash, source_size) = source;
                                if source_hash != &step.hash
                                    && step.visited_hashes.contains(source_hash)
                                {
                                    continue;
                                }
                                let mut next_lineage = step.lineage.clone();
                                if !next_lineage.contains(source_hash) {
                                    next_lineage.push(source_hash.clone());
                                }
                                let mut next_visited_items = step.visited_items.clone();
                                next_visited_items.insert(item_id.clone());
                                let mut next_visited_hashes = step.visited_hashes.clone();
                                next_visited_hashes.insert(source_hash.clone());
                                deferred.push(LineageStep {
                                    hash: source_hash.clone(),
                                    expected_size: Some(*source_size),
                                    root_size: Some(root_size(&item_id)),
                                    lineage: next_lineage,
                                    visited_items: next_visited_items,
                                    visited_hashes: next_visited_hashes,
                                });
                            }
                        }
                    }
                }
            }
            if (batch_len as u64) < FILE_HASH_AUTH_BATCH {
                break;
            }
            cursor = last_id;
        }
        // Only explore derived-source candidates if no batch of this step yielded a direct item.
        for next_step in deferred.into_iter().rev() {
            if stack.len() < MAX_LINEAGE_STEPS {
                stack.push(next_step);
            }
        }
    }
    Ok(None)
}
