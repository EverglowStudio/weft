//! Incremental projection of native graph events. No whole-space graph or adjacency rewrite.
use super::{
    apply_timing::{Phase, Timer, timed},
    bulk_insert::{InsertLadder, OWNER_LADDER, build_insert, build_insert_returning_local_id},
    cache::{Candidate, Candidates},
    crdt,
    entities::{edge, item, local_file, space},
    physical_keys::OwnerKey,
    query_source::QueryTable,
    *,
};
use crate::repository::db;
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait,
    QueryFilter, QuerySelect, Set,
    sea_query::{Alias, Cond, Expr, ExprTrait, Func, OnConflict, Query},
};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

mod rebuild_reads;
use rebuild_reads::{EdgeOwner, READ_ROWS, RebuildReadChunk};

const MAX_REBUILD_ENDPOINTS: usize = 4096;
const BULK_INSERT_ROWS: usize = 500;
const BATCH_IN_LIMIT: usize = 4096;

const ITEM_COLUMNS_SQLITE: [&str; 17] = [
    "local_id",
    "space_id",
    "item_id",
    "doc_id",
    "created_by",
    "kind",
    "types",
    "alive",
    "file_hash",
    "file_size",
    "media_type",
    "projected_bytes",
    "valid_from",
    "title",
    "title_sort",
    "properties",
    "body_ref",
];

const ITEM_COLUMNS_PG: [&str; 16] = [
    "space_id",
    "item_id",
    "doc_id",
    "created_by",
    "kind",
    "types",
    "alive",
    "file_hash",
    "file_size",
    "media_type",
    "projected_bytes",
    "valid_from",
    "title",
    "title_sort",
    "properties",
    "body_ref",
];

const EDGE_COLUMNS_SQLITE: [&str; 15] = [
    "local_id",
    "space_id",
    "edge_id",
    "doc_id",
    "created_by",
    "parent_id",
    "child_id",
    "relation_id",
    "types",
    "position",
    "alive",
    "projected_bytes",
    "valid_from",
    "name",
    "properties",
];

const EDGE_COLUMNS_PG: [&str; 14] = [
    "space_id",
    "edge_id",
    "doc_id",
    "created_by",
    "parent_id",
    "child_id",
    "relation_id",
    "types",
    "position",
    "alive",
    "projected_bytes",
    "valid_from",
    "name",
    "properties",
];

static ITEM_INSERT_SQLITE: InsertLadder<5> = InsertLadder::new(OWNER_LADDER, |rows| {
    build_insert("weft_item", ITEM_COLUMNS_SQLITE, rows)
});
static ITEM_INSERT_PG: InsertLadder<5> = InsertLadder::new(OWNER_LADDER, |rows| {
    build_insert_returning_local_id("weft_item", ITEM_COLUMNS_PG, rows)
});
static EDGE_INSERT_SQLITE: InsertLadder<5> = InsertLadder::new(OWNER_LADDER, |rows| {
    build_insert("weft_item_edge", EDGE_COLUMNS_SQLITE, rows)
});
static EDGE_INSERT_PG: InsertLadder<5> = InsertLadder::new(OWNER_LADDER, |rows| {
    build_insert_returning_local_id("weft_item_edge", EDGE_COLUMNS_PG, rows)
});

/// Transaction-scoped projection state shared across all shard candidates in one apply.
pub(super) struct ProjectionContext {
    space_id: Option<i64>,
    has_retainers: bool,
    known_present_items: HashSet<uuid::Uuid>,
    local_item_alive: HashMap<uuid::Uuid, Option<bool>>,
    local_item_meta: HashMap<uuid::Uuid, Option<(String, String)>>,
    known_endpoints: HashMap<uuid::Uuid, super::graph_schema::Endpoint>,
    projected_items: BTreeMap<String, super::graph_schema::Owner>,
    projected_edges: BTreeMap<String, super::graph_schema::Owner>,
    dict_cache: physical_keys::DictionaryCache,
    registry: Option<super::graph_schema::Registry>,
    indexed_properties: Option<BTreeSet<String>>,
    next_item_local_id: Option<i64>,
    next_edge_local_id: Option<i64>,
}

impl ProjectionContext {
    pub(super) async fn new(tx: &DatabaseTransaction, key: &ItemSpaceKey) -> ItemResult<Self> {
        let has_retainers = retained_inputs::has_active_retainers(tx, key).await?;
        Ok(Self {
            space_id: None,
            has_retainers,
            known_present_items: HashSet::new(),
            local_item_alive: HashMap::new(),
            local_item_meta: HashMap::new(),
            known_endpoints: HashMap::new(),
            projected_items: BTreeMap::new(),
            projected_edges: BTreeMap::new(),
            dict_cache: physical_keys::DictionaryCache::default(),
            registry: None,
            indexed_properties: None,
            next_item_local_id: None,
            next_edge_local_id: None,
        })
    }

    fn invalidate_registry(&mut self) {
        self.registry = None;
        self.indexed_properties = None;
    }

    async fn indexed_properties(
        &mut self,
        tx: &DatabaseTransaction,
        key: &ItemSpaceKey,
    ) -> ItemResult<BTreeSet<String>> {
        if let Some(indexed) = &self.indexed_properties {
            return Ok(indexed.clone());
        }
        let reg = super::graph_schema::load_registry(tx, key).await?;
        let indexed = super::graph_schema::indexed_properties(&reg);
        self.registry = Some(reg);
        self.indexed_properties = Some(indexed.clone());
        Ok(indexed)
    }

    #[allow(clippy::too_many_arguments)]
    fn record_projected_item(
        &mut self,
        uuid: uuid::Uuid,
        id: String,
        key: OwnerKey,
        alive: bool,
        types: Vec<String>,
        properties: ItemProperties,
        was_new: bool,
    ) {
        self.known_endpoints.insert(
            uuid,
            super::graph_schema::Endpoint {
                alive,
                types: types.clone(),
            },
        );
        let is_new = self
            .projected_items
            .get(&id)
            .map_or(was_new, |prev| prev.is_new);
        self.projected_items.insert(
            id.clone(),
            super::graph_schema::Owner {
                id,
                key,
                alive,
                types,
                properties,
                relation: None,
                is_new,
            },
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn record_projected_edge(
        &mut self,
        id: String,
        key: OwnerKey,
        alive: bool,
        types: Vec<String>,
        properties: ItemProperties,
        relation: String,
        source: String,
        target: String,
        was_new: bool,
    ) {
        let is_new = self
            .projected_edges
            .get(&id)
            .map_or(was_new, |prev| prev.is_new);
        self.projected_edges.insert(
            id.clone(),
            super::graph_schema::Owner {
                id,
                key,
                alive,
                types,
                properties,
                relation: Some(super::graph_schema::Relation {
                    name: relation,
                    source,
                    target,
                }),
                is_new,
            },
        );
    }

    pub(super) fn reconcile_input(&mut self) -> super::graph_schema::ReconcileInput<'_> {
        super::graph_schema::ReconcileInput {
            space_id: self.space_id,
            registry: self.registry.as_ref(),
            projected_items: &self.projected_items,
            projected_edges: &self.projected_edges,
            known_endpoints: &self.known_endpoints,
            dict_cache: &mut self.dict_cache,
        }
    }

    async fn ensure_space(
        &mut self,
        tx: &DatabaseTransaction,
        key: &ItemSpaceKey,
    ) -> ItemResult<i64> {
        if let Some(space_id) = self.space_id {
            return Ok(space_id);
        }
        let space_id = physical_keys::ensure_space(tx, key).await?;
        self.space_id = Some(space_id);
        Ok(space_id)
    }

    async fn find_space(
        &mut self,
        tx: &DatabaseTransaction,
        key: &ItemSpaceKey,
    ) -> ItemResult<Option<i64>> {
        if let Some(space_id) = self.space_id {
            return Ok(Some(space_id));
        }
        let space_id = physical_keys::find_space(tx, key).await?;
        self.space_id = space_id;
        Ok(space_id)
    }

    pub(super) fn note_local_item_alive(&mut self, id: uuid::Uuid, alive: bool) {
        self.known_present_items.insert(id);
        self.local_item_alive.insert(id, Some(alive));
    }

    pub(super) async fn prefetch_local_endpoints(
        &mut self,
        tx: &DatabaseTransaction,
        key: &ItemSpaceKey,
        ids: &[uuid::Uuid],
    ) -> ItemResult<()> {
        let mut missing: Vec<uuid::Uuid> = Vec::new();
        let mut seen = HashSet::new();
        for &id in ids {
            if !self.local_item_alive.contains_key(&id) && seen.insert(id) {
                missing.push(id);
            }
        }
        if missing.is_empty() {
            return Ok(());
        }
        let Some(space_id) = self.find_space(tx, key).await? else {
            for id in missing {
                self.local_item_alive.insert(id, None);
            }
            return Ok(());
        };
        for chunk in missing.chunks(BATCH_IN_LIMIT) {
            for &id in chunk {
                self.local_item_alive.insert(id, None);
            }
            let rows = timed!(
                EndpointRead,
                db!(item::Entity::find()
                    .filter(item::Column::SpaceId.eq(space_id))
                    .filter(
                        item::Column::ItemId.is_in(chunk.iter().map(|id| id.as_bytes().to_vec()))
                    )
                    .select_only()
                    .column(item::Column::ItemId)
                    .column(item::Column::Alive)
                    .column(item::Column::Types)
                    .into_tuple::<(Vec<u8>, bool, String)>()
                    .all(tx))
            )?;
            for (bytes, alive, types_raw) in rows {
                let id = uuid::Uuid::from_slice(&bytes).map_err(|_| ItemError::Schema)?;
                let types: Vec<String> =
                    serde_json::from_str(&types_raw).map_err(|_| ItemError::Schema)?;
                self.known_present_items.insert(id);
                self.local_item_alive.insert(id, Some(alive));
                self.known_endpoints
                    .insert(id, super::graph_schema::Endpoint { alive, types });
            }
        }
        Ok(())
    }

    pub(super) async fn require_local_alive_endpoint(
        &mut self,
        tx: &DatabaseTransaction,
        key: &ItemSpaceKey,
        id: &str,
    ) -> ItemResult<()> {
        let uuid = crdt::node_id(id)?;
        if !self.local_item_alive.contains_key(&uuid) {
            self.prefetch_local_endpoints(tx, key, &[uuid]).await?;
        }
        match self.local_item_alive.get(&uuid).copied().flatten() {
            Some(true) => Ok(()),
            Some(false) | None => Err(ItemError::NotFound),
        }
    }

    pub(super) async fn prefetch_local_item_meta(
        &mut self,
        tx: &DatabaseTransaction,
        key: &ItemSpaceKey,
        ids: &[uuid::Uuid],
    ) -> ItemResult<()> {
        let mut missing: Vec<uuid::Uuid> = Vec::new();
        let mut seen = HashSet::new();
        for &id in ids {
            if !self.local_item_meta.contains_key(&id) && seen.insert(id) {
                missing.push(id);
            }
        }
        if missing.is_empty() {
            return Ok(());
        }
        let Some(space_id) = self.find_space(tx, key).await? else {
            for id in missing {
                self.local_item_meta.insert(id, None);
            }
            return Ok(());
        };
        for chunk in missing.chunks(BATCH_IN_LIMIT) {
            for &id in chunk {
                self.local_item_meta.insert(id, None);
            }
            let rows = timed!(
                OwnerRead,
                db!(item::Entity::find()
                    .filter(item::Column::SpaceId.eq(space_id))
                    .filter(
                        item::Column::ItemId.is_in(chunk.iter().map(|id| id.as_bytes().to_vec()))
                    )
                    .select_only()
                    .column(item::Column::ItemId)
                    .column(item::Column::DocId)
                    .column(item::Column::Kind)
                    .into_tuple::<(Vec<u8>, String, String)>()
                    .all(tx))
            )?;
            for (bytes, doc_id, kind) in rows {
                let id = uuid::Uuid::from_slice(&bytes).map_err(|_| ItemError::Schema)?;
                self.known_present_items.insert(id);
                self.local_item_meta.insert(id, Some((doc_id, kind)));
            }
        }
        Ok(())
    }

    pub(super) async fn require_local_item_meta(
        &mut self,
        tx: &DatabaseTransaction,
        key: &ItemSpaceKey,
        id: &str,
    ) -> ItemResult<(String, String)> {
        let uuid = crdt::node_id(id)?;
        if !self.local_item_meta.contains_key(&uuid) {
            self.prefetch_local_item_meta(tx, key, &[uuid]).await?;
        }
        self.local_item_meta
            .get(&uuid)
            .cloned()
            .flatten()
            .ok_or(ItemError::NotFound)
    }

    async fn prefetch_present_endpoints(
        &mut self,
        tx: &DatabaseTransaction,
        space_id: i64,
        ids: &[uuid::Uuid],
    ) -> ItemResult<()> {
        let mut missing: Vec<uuid::Uuid> = Vec::new();
        let mut seen = HashSet::new();
        for &id in ids {
            if !self.known_present_items.contains(&id) && seen.insert(id) {
                missing.push(id);
            }
        }
        if missing.is_empty() {
            return Ok(());
        }
        for chunk in missing.chunks(BATCH_IN_LIMIT) {
            let rows = timed!(
                EndpointRead,
                db!(item::Entity::find()
                    .filter(item::Column::SpaceId.eq(space_id))
                    .filter(
                        item::Column::ItemId.is_in(chunk.iter().map(|id| id.as_bytes().to_vec()))
                    )
                    .select_only()
                    .column(item::Column::ItemId)
                    .column(item::Column::Alive)
                    .column(item::Column::Types)
                    .into_tuple::<(Vec<u8>, bool, String)>()
                    .all(tx))
            )?;
            for (bytes, alive, types_raw) in rows {
                let id = uuid::Uuid::from_slice(&bytes).map_err(|_| ItemError::Schema)?;
                let types: Vec<String> =
                    serde_json::from_str(&types_raw).map_err(|_| ItemError::Schema)?;
                self.known_present_items.insert(id);
                self.known_endpoints
                    .insert(id, super::graph_schema::Endpoint { alive, types });
            }
        }
        Ok(())
    }

    async fn next_item_local_id(&mut self, tx: &DatabaseTransaction) -> ItemResult<i64> {
        if self.next_item_local_id.is_none() {
            self.next_item_local_id = Some(max_local_id(tx, "weft_item").await? + 1);
        }
        let next = self.next_item_local_id.ok_or(ItemError::Schema)?;
        self.next_item_local_id = Some(next.checked_add(1).ok_or(ItemError::Capacity)?);
        Ok(next)
    }

    async fn next_edge_local_id(&mut self, tx: &DatabaseTransaction) -> ItemResult<i64> {
        if self.next_edge_local_id.is_none() {
            self.next_edge_local_id = Some(max_local_id(tx, "weft_item_edge").await? + 1);
        }
        let next = self.next_edge_local_id.ok_or(ItemError::Schema)?;
        self.next_edge_local_id = Some(next.checked_add(1).ok_or(ItemError::Capacity)?);
        Ok(next)
    }
}

async fn max_local_id(tx: &DatabaseTransaction, table: &str) -> ItemResult<i64> {
    let query = Query::select()
        .expr_as(
            Func::coalesce([
                Expr::from(Func::max(Expr::col(Alias::new("local_id")))),
                Expr::val(0_i64),
            ]),
            Alias::new("max_id"),
        )
        .from(Alias::new(table))
        .to_owned();
    let row = db!(tx.query_one(&query))?.ok_or(ItemError::Schema)?;
    Ok(row.try_get::<i64>("", "max_id")?)
}

struct PendingNewItem {
    item_id: [u8; 16],
    public_id: String,
    doc_id: String,
    created_by: String,
    kind: &'static str,
    types_json: String,
    types: Vec<String>,
    alive: bool,
    file: Option<ItemFile>,
    projected_bytes: i64,
    title: String,
    title_sort: Vec<u8>,
    properties_json: String,
    properties: ItemProperties,
    body_ref: Option<String>,
}

struct PendingNewEdge {
    edge_id: [u8; 16],
    public_id: String,
    doc_id: String,
    created_by: String,
    parent_id: [u8; 16],
    parent_public_id: String,
    child_id: [u8; 16],
    child_public_id: String,
    relation: String,
    relation_id: i64,
    types_json: String,
    types: Vec<String>,
    position: Vec<u8>,
    alive: bool,
    projected_bytes: i64,
    name: String,
    properties_json: String,
    properties: ItemProperties,
}

async fn flush_new_items(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    space_id: i64,
    next: i64,
    ctx: &mut ProjectionContext,
    indexes: &mut super::graph_index::Batch<'_>,
    pending: &mut Vec<PendingNewItem>,
) -> ItemResult<()> {
    if pending.is_empty() {
        return Ok(());
    }
    let batch = std::mem::take(pending);
    let backend = tx.get_database_backend();
    let local_ids = if backend == DbBackend::Sqlite {
        let mut ids = Vec::with_capacity(batch.len());
        for _ in 0..batch.len() {
            ids.push(ctx.next_item_local_id(tx).await?);
        }
        let mut index = 0usize;
        ITEM_INSERT_SQLITE
            .execute(
                tx,
                &batch,
                ITEM_COLUMNS_SQLITE.len(),
                Phase::OwnerWrite,
                |item, values| {
                    let local_id = ids[index];
                    index += 1;
                    let file = item.file.as_ref();
                    values.extend([
                        local_id.into(),
                        space_id.into(),
                        item.item_id.to_vec().into(),
                        item.doc_id.clone().into(),
                        item.created_by.clone().into(),
                        item.kind.into(),
                        item.types_json.clone().into(),
                        item.alive.into(),
                        file.map(|f| f.hash.clone()).into(),
                        file.map(|f| f.size as i64).into(),
                        file.map(|f| f.media_type.clone()).into(),
                        item.projected_bytes.into(),
                        next.into(),
                        item.title.clone().into(),
                        item.title_sort.clone().into(),
                        item.properties_json.clone().into(),
                        item.body_ref.clone().into(),
                    ]);
                },
            )
            .await?;
        ids
    } else {
        let rows = ITEM_INSERT_PG
            .query_all(
                tx,
                &batch,
                ITEM_COLUMNS_PG.len(),
                Phase::OwnerWrite,
                |item, values| {
                    let file = item.file.as_ref();
                    values.extend([
                        space_id.into(),
                        item.item_id.to_vec().into(),
                        item.doc_id.clone().into(),
                        item.created_by.clone().into(),
                        item.kind.into(),
                        item.types_json.clone().into(),
                        item.alive.into(),
                        file.map(|f| f.hash.clone()).into(),
                        file.map(|f| f.size as i64).into(),
                        file.map(|f| f.media_type.clone()).into(),
                        item.projected_bytes.into(),
                        next.into(),
                        item.title.clone().into(),
                        item.title_sort.clone().into(),
                        item.properties_json.clone().into(),
                        item.body_ref.clone().into(),
                    ]);
                },
            )
            .await?;
        if rows.len() != batch.len() {
            return Err(ItemError::Schema);
        }
        let mut ids = Vec::with_capacity(rows.len());
        for row in rows {
            let local_id = row.try_get::<i64>("", "local_id")?;
            if local_id <= 0 {
                return Err(ItemError::Schema);
            }
            ids.push(local_id);
        }
        ids
    };
    let mut file_items: HashMap<&str, &ItemFile> = HashMap::new();
    for (item, &local_id) in batch.iter().zip(&local_ids) {
        indexes
            .project(
                OwnerKey::Item(local_id),
                false,
                &item.types,
                &item.properties,
            )
            .await?;
        if let Some(ref file) = item.file {
            file_items.insert(item.public_id.as_str(), file);
        }
    }
    if !file_items.is_empty() {
        let locals = db!(local_file::Entity::find()
            .filter(local_file::Column::AppId.eq(&key.app_id))
            .filter(local_file::Column::WorkspaceId.eq(&key.workspace_id))
            .filter(local_file::Column::ItemId.is_in(file_items.keys().map(|id| (*id).to_owned())))
            .all(tx))?;
        for local in locals {
            if let Some(file) = file_items.get(local.item_id.as_str())
                && local.hash != file.hash
            {
                let mut active: local_file::ActiveModel = local.into();
                active.hash = Set(file.hash.clone());
                active.status = Set("missing".into());
                active.verified_bytes = Set(0);
                db!(active.update(tx))?;
            }
        }
    }
    drop(file_items);
    for (item, local_id) in batch.into_iter().zip(local_ids) {
        ctx.record_projected_item(
            uuid::Uuid::from_bytes(item.item_id),
            item.public_id,
            OwnerKey::Item(local_id),
            item.alive,
            item.types,
            item.properties,
            true,
        );
    }
    Ok(())
}

async fn flush_new_edges(
    tx: &DatabaseTransaction,
    space_id: i64,
    next: i64,
    ctx: &mut ProjectionContext,
    indexes: &mut super::graph_index::Batch<'_>,
    pending: &mut Vec<PendingNewEdge>,
) -> ItemResult<()> {
    if pending.is_empty() {
        return Ok(());
    }
    let batch = std::mem::take(pending);
    let backend = tx.get_database_backend();
    let local_ids = if backend == DbBackend::Sqlite {
        let mut ids = Vec::with_capacity(batch.len());
        for _ in 0..batch.len() {
            ids.push(ctx.next_edge_local_id(tx).await?);
        }
        let mut index = 0usize;
        EDGE_INSERT_SQLITE
            .execute(
                tx,
                &batch,
                EDGE_COLUMNS_SQLITE.len(),
                Phase::OwnerWrite,
                |edge, values| {
                    let local_id = ids[index];
                    index += 1;
                    values.extend([
                        local_id.into(),
                        space_id.into(),
                        edge.edge_id.to_vec().into(),
                        edge.doc_id.clone().into(),
                        edge.created_by.clone().into(),
                        edge.parent_id.to_vec().into(),
                        edge.child_id.to_vec().into(),
                        edge.relation_id.into(),
                        edge.types_json.clone().into(),
                        edge.position.clone().into(),
                        edge.alive.into(),
                        edge.projected_bytes.into(),
                        next.into(),
                        edge.name.clone().into(),
                        edge.properties_json.clone().into(),
                    ]);
                },
            )
            .await?;
        ids
    } else {
        let rows = EDGE_INSERT_PG
            .query_all(
                tx,
                &batch,
                EDGE_COLUMNS_PG.len(),
                Phase::OwnerWrite,
                |edge, values| {
                    values.extend([
                        space_id.into(),
                        edge.edge_id.to_vec().into(),
                        edge.doc_id.clone().into(),
                        edge.created_by.clone().into(),
                        edge.parent_id.to_vec().into(),
                        edge.child_id.to_vec().into(),
                        edge.relation_id.into(),
                        edge.types_json.clone().into(),
                        edge.position.clone().into(),
                        edge.alive.into(),
                        edge.projected_bytes.into(),
                        next.into(),
                        edge.name.clone().into(),
                        edge.properties_json.clone().into(),
                    ]);
                },
            )
            .await?;
        if rows.len() != batch.len() {
            return Err(ItemError::Schema);
        }
        let mut ids = Vec::with_capacity(rows.len());
        for row in rows {
            let local_id = row.try_get::<i64>("", "local_id")?;
            if local_id <= 0 {
                return Err(ItemError::Schema);
            }
            ids.push(local_id);
        }
        ids
    };
    for (edge, &local_id) in batch.iter().zip(&local_ids) {
        indexes
            .project(
                OwnerKey::Edge(local_id),
                false,
                &edge.types,
                &edge.properties,
            )
            .await?;
    }
    for (edge, local_id) in batch.into_iter().zip(local_ids) {
        ctx.record_projected_edge(
            edge.public_id,
            OwnerKey::Edge(local_id),
            edge.alive,
            edge.types,
            edge.properties,
            edge.relation,
            edge.parent_public_id,
            edge.child_public_id,
            true,
        );
    }
    Ok(())
}

async fn batch_load_items(
    tx: &DatabaseTransaction,
    space_id: i64,
    ids: &[uuid::Uuid],
) -> ItemResult<HashMap<[u8; 16], item::Model>> {
    let mut out = HashMap::new();
    if ids.is_empty() {
        return Ok(out);
    }
    for chunk in ids.chunks(BATCH_IN_LIMIT) {
        let rows = timed!(
            OwnerRead,
            db!(item::Entity::find()
                .filter(item::Column::SpaceId.eq(space_id))
                .filter(item::Column::ItemId.is_in(chunk.iter().map(|id| id.as_bytes().to_vec())))
                .all(tx))
        )?;
        for row in rows {
            let key: [u8; 16] = row
                .item_id
                .as_slice()
                .try_into()
                .map_err(|_| ItemError::Schema)?;
            out.insert(key, row);
        }
    }
    Ok(out)
}

async fn batch_load_edges(
    tx: &DatabaseTransaction,
    space_id: i64,
    ids: &[uuid::Uuid],
) -> ItemResult<HashMap<[u8; 16], edge::Model>> {
    let mut out = HashMap::new();
    if ids.is_empty() {
        return Ok(out);
    }
    for chunk in ids.chunks(BATCH_IN_LIMIT) {
        let rows = timed!(
            OwnerRead,
            db!(edge::Entity::find()
                .filter(edge::Column::SpaceId.eq(space_id))
                .filter(edge::Column::EdgeId.is_in(chunk.iter().map(|id| id.as_bytes().to_vec())))
                .all(tx))
        )?;
        for row in rows {
            let key: [u8; 16] = row
                .edge_id
                .as_slice()
                .try_into()
                .map_err(|_| ItemError::Schema)?;
            out.insert(key, row);
        }
    }
    Ok(out)
}

/// Positive canonical Item identities for one locked, single-space rebuild.
/// The caller completes every Items shard before projecting Entries, which do
/// not change canonical Items. Never reuse this set across transactions/spaces.
/// Its current Entry read chunk is replaced every 80 edges and cleared per shard.
#[derive(Default)]
pub(super) struct RebuildEndpoints {
    present: BTreeSet<uuid::Uuid>,
    reads: Option<RebuildReadChunk>,
}

impl RebuildEndpoints {
    async fn require(
        &mut self,
        tx: &DatabaseTransaction,
        space_id: i64,
        endpoint: &str,
    ) -> ItemResult<()> {
        let id = crdt::node_id(endpoint)?;
        if self.present.contains(&id) {
            return Ok(());
        }
        let exists = if let Some(reads) = self.reads.as_mut() {
            reads.endpoint(tx, space_id, &id).await?
        } else {
            timed!(
                EndpointRead,
                db!(item::Entity::find()
                    .filter(item::Column::SpaceId.eq(space_id))
                    .filter(item::Column::ItemId.eq(id.as_bytes().to_vec()))
                    .select_only()
                    .column(item::Column::ItemId)
                    .into_tuple::<Vec<u8>>()
                    .one(tx))
            )?
            .is_some()
        };
        if !exists {
            return Err(ItemError::InvalidBatch);
        }
        // Only positive existence is cached, including canonical tombstones.
        // At capacity, keep checking new endpoints without retaining them.
        if self.present.len() < MAX_REBUILD_ENDPOINTS {
            self.present.insert(id);
        }
        Ok(())
    }
}

pub(super) async fn project_one(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    row: &mut space::Model,
    candidate: &mut Candidate,
    next: i64,
    ctx: &mut ProjectionContext,
) -> ItemResult<()> {
    let _timer = Timer::start(Phase::Projection);
    if !candidate.has_pending_projection() {
        return Ok(());
    }
    candidate.ensure_committed()?;
    if candidate.has_watch() {
        candidate.validate_header()?;
    }
    let dirty = candidate.take_dirty()?;
    if dirty.is_empty() {
        return Ok(());
    }
    match candidate.kind {
        ItemShardKind::Items => {
            Box::pin(project_items_batch(
                tx,
                key,
                row,
                &mut [(candidate, dirty)],
                next,
                ctx,
            ))
            .await
        }
        ItemShardKind::Entries => {
            Box::pin(project_entries_batch(
                tx,
                key,
                row,
                &mut [(candidate, dirty)],
                next,
                ctx,
            ))
            .await
        }
    }
}

/// Project all dirty shard candidates in one apply transaction: Items first,
/// then Entries, sharing batched OwnerRead, EndpointRead (<= 1 SELECT/batch),
/// 500-row multi-value INSERTs, and active-retainer bypass.
pub(super) async fn project_candidates(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    row: &mut space::Model,
    candidates: &mut Candidates,
    next: i64,
    ctx: &mut ProjectionContext,
) -> ItemResult<()> {
    let _timer = Timer::start(Phase::Projection);
    {
        let mut items: Vec<(&mut Candidate, BTreeMap<uuid::Uuid, crdt::EntityDiff>)> = Vec::new();
        for candidate in candidates
            .values_mut()
            .filter(|c| c.kind == ItemShardKind::Items)
        {
            if !candidate.has_pending_projection() {
                continue;
            }
            candidate.ensure_committed()?;
            if candidate.has_watch() {
                candidate.validate_header()?;
            }
            let dirty = candidate.take_dirty()?;
            if !dirty.is_empty() {
                items.push((candidate, dirty));
            }
        }
        if !items.is_empty() {
            Box::pin(project_items_batch(tx, key, row, &mut items, next, ctx)).await?;
        }
    }
    {
        let mut entries: Vec<(&mut Candidate, BTreeMap<uuid::Uuid, crdt::EntityDiff>)> = Vec::new();
        for candidate in candidates
            .values_mut()
            .filter(|c| c.kind == ItemShardKind::Entries)
        {
            if !candidate.has_pending_projection() {
                continue;
            }
            candidate.ensure_committed()?;
            if candidate.has_watch() {
                candidate.validate_header()?;
            }
            let dirty = candidate.take_dirty()?;
            if !dirty.is_empty() {
                entries.push((candidate, dirty));
            }
        }
        if !entries.is_empty() {
            Box::pin(project_entries_batch(tx, key, row, &mut entries, next, ctx)).await?;
        }
    }
    Ok(())
}

async fn project_items_batch(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    row: &mut space::Model,
    batch_candidates: &mut [(&mut Candidate, BTreeMap<uuid::Uuid, crdt::EntityDiff>)],
    next: i64,
    ctx: &mut ProjectionContext,
) -> ItemResult<()> {
    let _timer = Timer::start(Phase::ProjectionItems);
    let space_id = ctx.ensure_space(tx, key).await?;
    let indexed = ctx.indexed_properties(tx, key).await?;
    let dict_cache = std::mem::take(&mut ctx.dict_cache);
    let mut indexes = super::graph_index::Batch::with_policy_retainers_cached(
        tx,
        key,
        space_id,
        next,
        indexed,
        ctx.has_retainers,
        dict_cache,
    );
    let mut to_load = Vec::new();
    let mut seen_load = HashSet::new();
    for (candidate, dirty) in batch_candidates.iter() {
        for &id in dirty.keys() {
            if !candidate.new_items.contains_key(&id) && seen_load.insert(id) {
                to_load.push(id);
            }
        }
    }
    let mut existing = batch_load_items(tx, space_id, &to_load).await?;
    let mut seen_new = HashSet::<[u8; 16]>::new();
    let mut pending_new = Vec::<PendingNewItem>::with_capacity(BULK_INSERT_ROWS);

    for (candidate, dirty) in batch_candidates.iter_mut() {
        let root = candidate.root();
        let owner = super::cache::writer(candidate.owner, &candidate.id);
        for (&id, diff) in dirty.iter() {
            let _timer = Timer::start(Phase::OwnerProjection);
            let pk_bytes = *id.as_bytes();
            let (value, batch, registration, meta) =
                if let Some((value, batch, raw)) = candidate.new_items.remove(&id) {
                    (value, batch, raw, None)
                } else {
                    let meta = crdt::entity(&root, id)?;
                    let (value, batch) = crdt::read_item(&meta, id)?;
                    let raw = crdt::scalar_string(&meta, crdt::SCHEMA_REGISTRATION)?;
                    (value, batch, raw, Some(meta))
                };
            let created_by = batch.to_string();
            let old = existing.remove(&pk_bytes);
            if let Some(old) = &old
                && (old.doc_id != candidate.id
                    || old.created_by != created_by
                    || old.kind != crdt::kind_name(value.summary.kind)
                    || old.body_ref != value.body_ref)
            {
                return Err(ItemError::Conflict);
            }
            if let Some(meta) = meta {
                crdt::verify_entity_owner(&root, id, &meta, owner)?;
            }
            if old.is_none() {
                if !seen_new.insert(pk_bytes) {
                    return Err(ItemError::Conflict);
                }
                candidate
                    .created_items
                    .insert(value.summary.id.clone(), created_by.clone());
                candidate.records += 1;
                row.item_records += 1;
            }
            row.item_count +=
                i64::from(value.summary.alive) - i64::from(old.as_ref().is_some_and(|v| v.alive));
            let types_json =
                serde_json::to_string(&value.summary.types).map_err(|_| ItemError::Schema)?;
            let def_changed = super::graph_schema::project_item(
                tx,
                key,
                Some(space_id),
                registration,
                &value,
                &types_json,
                old.as_ref(),
                &mut candidate.changes,
                next,
                ctx.has_retainers,
            )
            .await?;
            if def_changed {
                ctx.invalidate_registry();
            }
            let properties_json = timed!(
                ProjectionPropertiesJson,
                crdt::properties_json(&value.properties, MAX_ITEM_SHARD_BYTES)
            )?;
            let file = value.summary.file.as_ref();
            let size = (properties_json.len()
                + types_json.len()
                + value.summary.title.len()
                + 256
                + file.map_or(0, |f| f.media_type.len() + f.hash.len()))
                as i64;
            row.projection_bytes += size - old.as_ref().map_or(0, |v| v.projected_bytes);
            ctx.known_present_items.insert(id);
            if let Some(old_row) = old {
                if ctx.has_retainers {
                    retained_inputs::capture(
                        tx,
                        key,
                        QueryTable::Item,
                        Cond::all().add(item::Column::ItemId.eq(pk_bytes.to_vec())),
                        next,
                    )
                    .await?;
                }
                let update = Query::update()
                    .table(Alias::new("weft_item"))
                    .values([
                        (Alias::new("title"), value.summary.title.clone().into()),
                        (
                            Alias::new("title_sort"),
                            value.summary.title.as_bytes().to_vec().into(),
                        ),
                        (Alias::new("types"), types_json.into()),
                        (Alias::new("properties"), properties_json.into()),
                        (Alias::new("alive"), value.summary.alive.into()),
                        (Alias::new("file_hash"), file.map(|f| f.hash.clone()).into()),
                        (Alias::new("file_size"), file.map(|f| f.size as i64).into()),
                        (
                            Alias::new("media_type"),
                            file.map(|f| f.media_type.clone()).into(),
                        ),
                        (Alias::new("projected_bytes"), size.into()),
                        (Alias::new("valid_from"), next.into()),
                    ])
                    .and_where(Expr::col(Alias::new("local_id")).eq(old_row.local_id))
                    .to_owned();
                let res = timed!(OwnerWrite, db!(tx.execute(&update)))?;
                if res.rows_affected() != 1 {
                    return Err(ItemError::Schema);
                }
                indexes
                    .project_partial(
                        OwnerKey::Item(old_row.local_id),
                        diff,
                        &old_row.types,
                        &value.summary.types,
                        &old_row.properties,
                        &value.properties,
                    )
                    .await?;
                if let Some(file) = file
                    && let Some(local) = db!(local_file::Entity::find_by_id((
                        key.app_id.clone(),
                        key.workspace_id.clone(),
                        value.summary.id.clone()
                    ))
                    .one(tx))?
                    && (local.hash != file.hash || old_row.file_size != Some(file.size as i64))
                {
                    let mut active: local_file::ActiveModel = local.into();
                    active.hash = Set(file.hash.clone());
                    active.status = Set("missing".into());
                    active.verified_bytes = Set(0);
                    db!(active.update(tx))?;
                }
                ctx.record_projected_item(
                    id,
                    value.summary.id,
                    OwnerKey::Item(old_row.local_id),
                    value.summary.alive,
                    value.summary.types,
                    value.properties,
                    false,
                );
            } else {
                let title_sort = value.summary.title.as_bytes().to_vec();
                pending_new.push(PendingNewItem {
                    item_id: pk_bytes,
                    public_id: value.summary.id,
                    doc_id: candidate.id.clone(),
                    created_by,
                    kind: crdt::kind_name(value.summary.kind),
                    types_json,
                    types: value.summary.types,
                    alive: value.summary.alive,
                    file: value.summary.file,
                    projected_bytes: size,
                    title: value.summary.title,
                    title_sort,
                    properties_json,
                    properties: value.properties,
                    body_ref: value.body_ref,
                });
                if pending_new.len() >= BULK_INSERT_ROWS {
                    flush_new_items(tx, key, space_id, next, ctx, &mut indexes, &mut pending_new)
                        .await?;
                }
            }
            candidate.projected_items += 1;
        }
        if candidate.records > candidate.kind.record_limit() {
            return Err(ItemError::Capacity);
        }
    }
    flush_new_items(tx, key, space_id, next, ctx, &mut indexes, &mut pending_new).await?;
    ctx.dict_cache = indexes.flush_returning_cache().await?;
    Ok(())
}

async fn project_entries_batch(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    row: &mut space::Model,
    batch_candidates: &mut [(&mut Candidate, BTreeMap<uuid::Uuid, crdt::EntityDiff>)],
    next: i64,
    ctx: &mut ProjectionContext,
) -> ItemResult<()> {
    let _timer = Timer::start(Phase::ProjectionEdges);
    let space_id = ctx.ensure_space(tx, key).await?;
    let indexed = ctx.indexed_properties(tx, key).await?;
    let dict_cache = std::mem::take(&mut ctx.dict_cache);
    let mut indexes = super::graph_index::Batch::with_policy_retainers_cached(
        tx,
        key,
        space_id,
        next,
        indexed,
        ctx.has_retainers,
        dict_cache,
    );
    let mut to_load = Vec::new();
    let mut seen_load = HashSet::new();
    let mut candidate_endpoints = Vec::new();
    for (candidate, dirty) in batch_candidates.iter() {
        let root = candidate.root();
        for &id in dirty.keys() {
            if candidate.new_edges.contains_key(&id) {
                // Local mutations already required both endpoints in this transaction.
                continue;
            }
            if seen_load.insert(id) {
                to_load.push(id);
            }
            // Best-effort read-only prefetch of endpoints across the entire batch so
            // validation errors still surface at their exact original edge order below.
            if let Ok(meta) = crdt::entity(&root, id)
                && let Ok(header) = crdt::edge_header(&meta)
            {
                candidate_endpoints.push(header.child);
                if let Ok(placement) = crdt::placement(&meta, header.initial_placement)
                    && let Ok(parent_uuid) = crdt::node_id(&placement.parent_id)
                {
                    candidate_endpoints.push(parent_uuid);
                }
            }
        }
    }
    let mut existing = batch_load_edges(tx, space_id, &to_load).await?;
    ctx.prefetch_present_endpoints(tx, space_id, &candidate_endpoints)
        .await?;

    let mut seen_new = HashSet::<[u8; 16]>::new();
    let mut pending_new = Vec::<PendingNewEdge>::with_capacity(BULK_INSERT_ROWS);

    for (candidate, dirty) in batch_candidates.iter_mut() {
        let root = candidate.root();
        let owner = super::cache::writer(candidate.owner, &candidate.id);
        for (&id, diff) in dirty.iter() {
            let _timer = Timer::start(Phase::OwnerProjection);
            let public_id = id.to_string();
            let pk_bytes = *id.as_bytes();
            let (value, meta) = if let Some(value) = candidate.new_edges.remove(&id) {
                (value, None)
            } else {
                let meta = crdt::entity(&root, id)?;
                let value = crdt::EdgeProjection::read(&meta)?;
                (value, Some(meta))
            };
            let crdt::EdgeProjection {
                child: child_uuid,
                created_by,
                relation,
                placement,
                name,
                types,
                properties: property_values,
                alive,
            } = value;
            let created_by = created_by.to_string();
            let properties_json = timed!(
                ProjectionPropertiesJson,
                crdt::properties_json(&property_values, MAX_ITEM_SHARD_BYTES)
            )?;
            let relation_id = indexes.name_id(&relation).await?;
            let child_id_bytes = *child_uuid.as_bytes();
            let parent_uuid = crdt::node_id(&placement.parent_id)?;
            let parent_id_bytes = *parent_uuid.as_bytes();
            let old = existing.remove(&pk_bytes);
            if let Some(old) = &old
                && (old.doc_id != candidate.id
                    || old.created_by != created_by
                    || old.relation_id != relation_id
                    || old.child_id.as_slice() != child_id_bytes.as_slice())
            {
                return Err(ItemError::Conflict);
            }
            if let Some(meta) = meta {
                crdt::verify_entity_owner(&root, id, &meta, owner)?;
            }
            if old.is_none() {
                if !seen_new.insert(pk_bytes) {
                    return Err(ItemError::Conflict);
                }
                candidate
                    .created_edges
                    .insert(public_id.clone(), created_by.clone());
                candidate.records += 1;
                row.edge_records += 1;
            }
            if !ctx.known_present_items.contains(&parent_uuid)
                || !ctx.known_present_items.contains(&child_uuid)
            {
                return Err(ItemError::InvalidBatch);
            }
            candidate.changes.edges.insert(public_id.clone());
            candidate
                .changes
                .relation_sources
                .insert((relation.clone(), placement.parent_id.clone()));
            if let Some(old) = &old {
                candidate.changes.relation_sources.insert((
                    relation.clone(),
                    physical_keys::uuid_string(&old.parent_id)?,
                ));
            }
            let types_json = serde_json::to_string(&types).map_err(|_| ItemError::Schema)?;
            row.edge_count += i64::from(alive) - i64::from(old.as_ref().is_some_and(|v| v.alive));
            let size = (properties_json.len()
                + types_json.len()
                + relation.len()
                + name.len()
                + placement.position.len()
                + 384) as i64;
            row.projection_bytes += size - old.as_ref().map_or(0, |v| v.projected_bytes);
            if let Some(old_row) = old {
                if ctx.has_retainers {
                    retained_inputs::capture(
                        tx,
                        key,
                        QueryTable::Edge,
                        Cond::all().add(edge::Column::EdgeId.eq(pk_bytes.to_vec())),
                        next,
                    )
                    .await?;
                }
                let update = Query::update()
                    .table(Alias::new("weft_item_edge"))
                    .values([
                        (Alias::new("parent_id"), parent_id_bytes.to_vec().into()),
                        (Alias::new("name"), name.into()),
                        (Alias::new("types"), types_json.into()),
                        (Alias::new("position"), placement.position.into()),
                        (Alias::new("alive"), alive.into()),
                        (Alias::new("properties"), properties_json.into()),
                        (Alias::new("projected_bytes"), size.into()),
                        (Alias::new("valid_from"), next.into()),
                    ])
                    .and_where(Expr::col(Alias::new("local_id")).eq(old_row.local_id))
                    .to_owned();
                let res = timed!(OwnerWrite, db!(tx.execute(&update)))?;
                if res.rows_affected() != 1 {
                    return Err(ItemError::Schema);
                }
                indexes
                    .project_partial(
                        OwnerKey::Edge(old_row.local_id),
                        diff,
                        &old_row.types,
                        &types,
                        &old_row.properties,
                        &property_values,
                    )
                    .await?;
                ctx.record_projected_edge(
                    public_id,
                    OwnerKey::Edge(old_row.local_id),
                    alive,
                    types,
                    property_values,
                    relation,
                    placement.parent_id,
                    child_uuid.to_string(),
                    false,
                );
            } else {
                pending_new.push(PendingNewEdge {
                    edge_id: pk_bytes,
                    public_id,
                    doc_id: candidate.id.clone(),
                    created_by,
                    parent_id: parent_id_bytes,
                    parent_public_id: placement.parent_id,
                    child_id: child_id_bytes,
                    child_public_id: child_uuid.to_string(),
                    relation,
                    relation_id,
                    types_json,
                    types,
                    position: placement.position,
                    alive,
                    projected_bytes: size,
                    name,
                    properties_json,
                    properties: property_values,
                });
                if pending_new.len() >= BULK_INSERT_ROWS {
                    flush_new_edges(tx, space_id, next, ctx, &mut indexes, &mut pending_new)
                        .await?;
                }
            }
            candidate.projected_edges += 1;
        }
        if candidate.records > candidate.kind.record_limit() {
            return Err(ItemError::Capacity);
        }
    }
    flush_new_edges(tx, space_id, next, ctx, &mut indexes, &mut pending_new).await?;
    ctx.dict_cache = indexes.flush_returning_cache().await?;
    Ok(())
}

#[allow(dead_code)]
pub(super) async fn project_for_rebuild(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    row: &mut space::Model,
    candidate: &mut Candidate,
    next: i64,
    endpoints: &mut RebuildEndpoints,
) -> ItemResult<()> {
    project_inner(tx, key, row, candidate, next, true, Some(endpoints)).await
}

async fn project_inner(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    row: &mut space::Model,
    candidate: &mut Candidate,
    next: i64,
    defer_values: bool,
    mut rebuild_endpoints: Option<&mut RebuildEndpoints>,
) -> ItemResult<()> {
    candidate.doc.try_commit().map_err(crdt::loro_error)?;
    candidate.validate_header()?;
    let dirty = candidate.take_dirty()?;
    if dirty.is_empty() {
        return Ok(());
    }
    let root = candidate.root();
    let owner = super::cache::writer(candidate.owner, &candidate.id);
    let space_id = physical_keys::ensure_space(tx, key).await?;
    // Only canonical rows and schema registrations are read inside this loop.
    // Generic index users (including schema reconciliation) run after we return.
    // Keep INSERT buffers local to this projection and flush its tail below.
    let mut indexes = if defer_values {
        // Definitions can occur in any shard. Keep Types/Presence/Ref now, but
        // leave Property/Time empty until rebuild_cleared sees the final registry.
        super::graph_index::Batch::with_policy(tx, key, next, BTreeSet::new()).await?
    } else {
        super::graph_index::Batch::new(tx, key, next).await?
    };
    match candidate.kind {
        ItemShardKind::Items => {
            for id in dirty.keys().copied() {
                let _timer = Timer::start(Phase::OwnerProjection);
                let meta = crdt::entity(&root, id)?;
                let (value, batch) = crdt::read_item(&meta, id)?;
                let created_by = batch.to_string();
                let pk = (space_id, physical_keys::uuid_bytes(&value.summary.id)?);
                let old = timed!(
                    OwnerRead,
                    db!(item::Entity::find()
                        .filter(item::Column::SpaceId.eq(pk.0))
                        .filter(item::Column::ItemId.eq(pk.1.clone()))
                        .one(tx))
                )?;
                if let Some(old) = &old
                    && (old.doc_id != candidate.id
                        || old.created_by != created_by
                        || old.kind != crdt::kind_name(value.summary.kind)
                        || old.body_ref != value.body_ref)
                {
                    return Err(ItemError::Conflict);
                }
                crdt::verify_entity_owner(&root, id, &meta, owner)?;
                if old.is_none() {
                    candidate
                        .created_items
                        .insert(value.summary.id.clone(), created_by.clone());
                    candidate.records += 1;
                    row.item_records += 1;
                }
                row.item_count += i64::from(value.summary.alive)
                    - i64::from(old.as_ref().is_some_and(|v| v.alive));
                let types =
                    serde_json::to_string(&value.summary.types).map_err(|_| ItemError::Schema)?;
                super::graph_schema::project_item(
                    tx,
                    key,
                    None,
                    crdt::scalar_string(&meta, crdt::SCHEMA_REGISTRATION)?,
                    &value,
                    &types,
                    old.as_ref(),
                    &mut candidate.changes,
                    next,
                    false,
                )
                .await?;
                let properties = timed!(
                    ProjectionPropertiesJson,
                    crdt::properties_json(&value.properties, MAX_ITEM_SHARD_BYTES)
                )?;
                let file = value.summary.file.as_ref();
                if old.is_some() {
                    retained_inputs::capture(
                        tx,
                        key,
                        QueryTable::Item,
                        Cond::all().add(item::Column::ItemId.eq(pk.1.clone())),
                        next,
                    )
                    .await?;
                }
                let size = (properties.len()
                    + types.len()
                    + value.summary.title.len()
                    + 256
                    + file.map_or(0, |f| f.media_type.len() + f.hash.len()))
                    as i64;
                row.projection_bytes += size - old.as_ref().map_or(0, |v| v.projected_bytes);
                let model = item::ActiveModel {
                    space_id: Set(space_id),
                    item_id: Set(pk.1.clone()),
                    doc_id: Set(candidate.id.clone()),
                    created_by: Set(created_by),
                    kind: Set(crdt::kind_name(value.summary.kind).into()),
                    types: Set(types),
                    alive: Set(value.summary.alive),
                    title_sort: Set(value.summary.title.as_bytes().to_vec()),
                    title: Set(value.summary.title),
                    properties: Set(properties),
                    body_ref: Set(value.body_ref),
                    file_hash: Set(file.map(|f| f.hash.clone())),
                    file_size: Set(file.map(|f| f.size as i64)),
                    media_type: Set(file.map(|f| f.media_type.clone())),
                    projected_bytes: Set(size),
                    valid_from: Set(next),
                    ..Default::default()
                };
                let keys = timed!(
                    OwnerWrite,
                    db!(item::Entity::insert(model)
                        .on_conflict(
                            OnConflict::columns([item::Column::SpaceId, item::Column::ItemId])
                                .update_columns([
                                    item::Column::Title,
                                    item::Column::TitleSort,
                                    item::Column::Types,
                                    item::Column::Properties,
                                    item::Column::Alive,
                                    item::Column::FileHash,
                                    item::Column::FileSize,
                                    item::Column::MediaType,
                                    item::Column::ProjectedBytes,
                                    item::Column::ValidFrom
                                ])
                                .to_owned()
                        )
                        .exec_with_returning_keys(tx))
                )?;
                let local_id = returned_owner_key(&keys, old.as_ref().map(|row| row.local_id))?;
                indexes
                    .project(
                        OwnerKey::Item(local_id),
                        old.is_some(),
                        &value.summary.types,
                        &value.properties,
                    )
                    .await?;
                if let Some(file) = file
                    && let Some(local) = db!(local_file::Entity::find_by_id((
                        key.app_id.clone(),
                        key.workspace_id.clone(),
                        value.summary.id.clone()
                    ))
                    .one(tx))?
                    && (local.hash != file.hash
                        || old
                            .as_ref()
                            .is_some_and(|v| v.file_size != Some(file.size as i64)))
                {
                    let mut active: local_file::ActiveModel = local.into();
                    active.hash = sea_orm::Set(file.hash.clone());
                    active.status = sea_orm::Set("missing".into());
                    active.verified_bytes = sea_orm::Set(0);
                    db!(active.update(tx))?;
                }
                candidate.projected_items += 1;
            }
        }
        ItemShardKind::Entries => {
            for (ordinal, id) in dirty.keys().copied().enumerate() {
                if let Some(endpoints) = rebuild_endpoints.as_deref_mut()
                    && ordinal.is_multiple_of(READ_ROWS)
                {
                    // Discover keys only. Every validation/error stays at the
                    // original edge position; SQL loads at its original read site.
                    // Release the preceding chunk before collecting new keys.
                    endpoints.reads = None;
                    endpoints.reads = Some(RebuildReadChunk::new(
                        &root,
                        dirty.range(id..).map(|(&key, _)| key),
                    ));
                }
                let _timer = Timer::start(Phase::OwnerProjection);
                let public_id = id.to_string();
                let meta = crdt::entity(&root, id)?;
                let types = crdt::entity_types(
                    &meta,
                    &[crdt::HEADER, crdt::NAME, crdt::PLACEMENT, crdt::DELETES],
                )?;
                let header = crdt::edge_header(&meta)?;
                let created_by = header.created_by.to_string();
                let child_id = header.child.to_string();
                let placement = crdt::placement(&meta, header.initial_placement)?;
                let alive = crdt::alive(&meta)?;
                let relation = header.relation;
                if crdt::identifier(&relation)? != relation {
                    return Err(ItemError::InvalidBatch);
                }
                let name = crdt::current_name(&meta, header.initial_name)?;
                if crdt::edge_name(&relation, &name)? != name {
                    return Err(ItemError::InvalidBatch);
                }
                let property_values = crdt::read_properties(&meta)?;
                let properties = timed!(
                    ProjectionPropertiesJson,
                    crdt::properties_json(&property_values, MAX_ITEM_SHARD_BYTES)
                )?;
                let relation_id = indexes.name_id(&relation).await?;
                let edge_id = physical_keys::uuid_bytes(&public_id)?;
                let child_id_bytes = physical_keys::uuid_bytes(&child_id)?;
                let old = if let Some(endpoints) = rebuild_endpoints.as_deref_mut() {
                    endpoints
                        .reads
                        .as_mut()
                        .ok_or(ItemError::Schema)?
                        .owner(tx, space_id, &edge_id)
                        .await?
                } else {
                    timed!(
                        OwnerRead,
                        db!(edge::Entity::find()
                            .filter(edge::Column::SpaceId.eq(space_id))
                            .filter(edge::Column::EdgeId.eq(edge_id.clone()))
                            .one(tx))
                    )?
                    .map(EdgeOwner::from)
                };
                if let Some(old) = &old
                    && (old.doc_id != candidate.id
                        || old.created_by != created_by
                        || old.relation_id != relation_id
                        || old.child_id != child_id_bytes)
                {
                    return Err(ItemError::Conflict);
                }
                crdt::verify_entity_owner(&root, id, &meta, owner)?;
                if old.is_none() {
                    candidate
                        .created_edges
                        .insert(public_id.clone(), created_by.clone());
                    candidate.records += 1;
                    row.edge_records += 1;
                }
                // Both UUID endpoints must exist; their liveness is evaluated at query time.
                for endpoint in [&placement.parent_id, &child_id] {
                    if let Some(endpoints) = rebuild_endpoints.as_deref_mut() {
                        endpoints.require(tx, space_id, endpoint).await?;
                    } else if timed!(
                        EndpointRead,
                        db!(item::Entity::find()
                            .filter(item::Column::SpaceId.eq(space_id))
                            .filter(item::Column::ItemId.eq(physical_keys::uuid_bytes(endpoint)?))
                            .select_only()
                            .column(item::Column::ItemId)
                            .into_tuple::<Vec<u8>>()
                            .one(tx))
                    )?
                    .is_none()
                    {
                        return Err(ItemError::InvalidBatch);
                    }
                }
                candidate.changes.edges.insert(public_id.clone());
                candidate
                    .changes
                    .relation_sources
                    .insert((relation.clone(), placement.parent_id.clone()));
                if let Some(old) = &old {
                    candidate.changes.relation_sources.insert((
                        relation.clone(),
                        physical_keys::uuid_string(&old.parent_id)?,
                    ));
                }
                let types_json = serde_json::to_string(&types).map_err(|_| ItemError::Schema)?;
                row.edge_count +=
                    i64::from(alive) - i64::from(old.as_ref().is_some_and(|v| v.alive));
                let size = (properties.len()
                    + types_json.len()
                    + relation.len()
                    + name.len()
                    + placement.position.len()
                    + 384) as i64;
                row.projection_bytes += size - old.as_ref().map_or(0, |v| v.projected_bytes);
                if old.is_some() {
                    retained_inputs::capture(
                        tx,
                        key,
                        QueryTable::Edge,
                        Cond::all().add(edge::Column::EdgeId.eq(edge_id.clone())),
                        next,
                    )
                    .await?;
                }
                let model = edge::ActiveModel {
                    space_id: Set(space_id),
                    edge_id: Set(edge_id.clone()),
                    doc_id: Set(candidate.id.clone()),
                    created_by: Set(created_by.clone()),
                    parent_id: Set(physical_keys::uuid_bytes(&placement.parent_id)?),
                    child_id: Set(child_id_bytes.clone()),
                    relation_id: Set(relation_id),
                    types: Set(types_json),
                    name: Set(name),
                    position: Set(placement.position),
                    alive: Set(alive),
                    properties: Set(properties),
                    projected_bytes: Set(size),
                    valid_from: Set(next),
                    ..Default::default()
                };
                let keys = timed!(
                    OwnerWrite,
                    db!(edge::Entity::insert(model)
                        .on_conflict(
                            OnConflict::columns([edge::Column::SpaceId, edge::Column::EdgeId])
                                .update_columns([
                                    edge::Column::ParentId,
                                    edge::Column::Name,
                                    edge::Column::Types,
                                    edge::Column::Position,
                                    edge::Column::Alive,
                                    edge::Column::Properties,
                                    edge::Column::ProjectedBytes,
                                    edge::Column::ValidFrom
                                ])
                                .to_owned()
                        )
                        .exec_with_returning_keys(tx))
                )?;
                let local_id = returned_owner_key(&keys, old.as_ref().map(|row| row.local_id))?;
                indexes
                    .project(
                        OwnerKey::Edge(local_id),
                        old.is_some(),
                        &types,
                        &property_values,
                    )
                    .await?;
                if rebuild_endpoints.is_some() {
                    let written = EdgeOwner {
                        local_id,
                        edge_id,
                        doc_id: candidate.id.clone(),
                        created_by,
                        relation_id,
                        child_id: child_id_bytes,
                        parent_id: physical_keys::uuid_bytes(&placement.parent_id)?,
                        alive,
                        projected_bytes: size,
                    };
                    rebuild_endpoints
                        .as_deref_mut()
                        .and_then(|endpoints| endpoints.reads.as_mut())
                        .ok_or(ItemError::Schema)?
                        .written(written)?;
                }
                candidate.projected_edges += 1;
            }
            if let Some(endpoints) = rebuild_endpoints {
                endpoints.reads = None;
            }
        }
    }
    if candidate.records > candidate.kind.record_limit() {
        return Err(ItemError::Capacity);
    }
    indexes.flush().await
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "projection/rebuild_endpoints_tests.rs"]
mod rebuild_endpoints_tests;

/// INSERT/ON CONFLICT must return exactly one positive key, preserving existing identity.
fn returned_owner_key(keys: &[i64], previous: Option<i64>) -> ItemResult<i64> {
    let [key] = keys else {
        return Err(ItemError::Schema);
    };
    if *key <= 0 || previous.is_some_and(|old| old != *key) {
        return Err(ItemError::Schema);
    }
    Ok(*key)
}

#[cfg(test)]
mod owner_key_tests {
    use super::*;

    #[test]
    fn returned_keys_are_positive_single_and_stable() {
        assert_eq!(returned_owner_key(&[7], None), Ok(7));
        assert_eq!(returned_owner_key(&[7], Some(7)), Ok(7));
        for keys in [&[][..], &[0], &[-1], &[7, 8]] {
            assert_eq!(returned_owner_key(keys, None), Err(ItemError::Schema));
        }
        assert_eq!(returned_owner_key(&[8], Some(7)), Err(ItemError::Schema));
    }
}
