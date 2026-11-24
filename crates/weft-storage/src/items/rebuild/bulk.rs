//! Single-writer 500-row multi-value bulk SQL projection writer and in-memory directories.
use super::decode::{DecodedEdge, DecodedItem, DecodedItemRegistry};
use crate::{
    items::{
        ItemError, ItemResult,
        apply_timing::{Phase, timed},
        bulk_insert::returned_local_ids,
        entities::local_file,
        graph_index::{self, EncodedPropertyRow},
        graph_schema::{EndpointLookup, EndpointView, Registry},
        physical_keys::{self, OwnerKey},
    },
    repository::db,
};
use sea_orm::{
    ActiveModelTrait, ConnectionTrait, DatabaseTransaction, DbBackend, Set,
    sea_query::{Alias, Expr, ExprTrait, Func, Query},
};
use std::collections::{BTreeMap, HashMap, HashSet};

const BULK_ROWS: usize = 500;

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

const EDGE_COLUMNS_SQLITE: [&str; 17] = [
    "local_id",
    "space_id",
    "edge_id",
    "doc_id",
    "created_by",
    "parent_id",
    "child_id",
    "parent_key",
    "child_key",
    "relation_id",
    "types",
    "position",
    "alive",
    "projected_bytes",
    "valid_from",
    "name",
    "properties",
];

const EDGE_COLUMNS_PG: [&str; 16] = [
    "space_id",
    "edge_id",
    "doc_id",
    "created_by",
    "parent_id",
    "child_id",
    "parent_key",
    "child_key",
    "relation_id",
    "types",
    "position",
    "alive",
    "projected_bytes",
    "valid_from",
    "name",
    "properties",
];

const DEFINITION_COLUMNS: [&str; 7] = [
    "space_id",
    "item_id",
    "kind",
    "name_id",
    "active",
    "definition",
    "valid_from",
];

const ISSUE_COLUMNS: [&str; 5] = ["space_id", "owner_kind", "owner_id", "schema_id", "code"];

#[derive(Clone, Copy)]
struct ItemInfo {
    local_id: i64,
    alive: bool,
    types_idx: u32,
}

#[derive(Default)]
pub(super) struct ItemDirectory {
    type_sets: Vec<Vec<String>>,
    type_set_intern: HashMap<Vec<String>, u32>,
    items: HashMap<[u8; 16], ItemInfo>,
}

impl ItemDirectory {
    pub(super) fn insert(
        &mut self,
        item_id: [u8; 16],
        local_id: i64,
        alive: bool,
        types: Vec<String>,
    ) -> ItemResult<()> {
        if self.items.contains_key(&item_id) {
            return Err(ItemError::Conflict);
        }
        let types_idx = if let Some(&idx) = self.type_set_intern.get(&types) {
            idx
        } else {
            let idx = u32::try_from(self.type_sets.len()).map_err(|_| ItemError::Capacity)?;
            self.type_set_intern.insert(types.clone(), idx);
            self.type_sets.push(types);
            idx
        };
        self.items.insert(
            item_id,
            ItemInfo {
                local_id,
                alive,
                types_idx,
            },
        );
        Ok(())
    }

    pub(super) fn local_id(&self, id: &[u8; 16]) -> ItemResult<i64> {
        self.items
            .get(id)
            .map(|item| item.local_id)
            .ok_or(ItemError::InvalidBatch)
    }

    pub(super) fn is_alive(&self, id: &[u8; 16]) -> bool {
        self.items.get(id).is_some_and(|info| info.alive)
    }
}

impl EndpointLookup for ItemDirectory {
    fn lookup_endpoint(&self, id: &str) -> Option<EndpointView<'_>> {
        let parsed = uuid::Uuid::parse_str(id).ok()?;
        let info = self.items.get(parsed.as_bytes())?;
        Some(EndpointView {
            alive: info.alive,
            types: self.type_sets[info.types_idx as usize].as_slice(),
        })
    }
}

enum OneSlot {
    First([u8; 16]),
    Multi,
}

pub(super) struct CardinalityOneTracker {
    slots: HashMap<([u8; 16], String), OneSlot>,
}

impl CardinalityOneTracker {
    pub(super) fn new() -> Self {
        Self {
            slots: HashMap::new(),
        }
    }

    pub(super) fn record(
        &mut self,
        parent_id: [u8; 16],
        relation: &str,
        edge_id: [u8; 16],
        reg: &Registry,
        emitted: &mut Vec<([u8; 16], Vec<u8>)>,
    ) -> ItemResult<()> {
        let Some(schema_id_str) = reg.cardinality_one_schema(relation) else {
            return Ok(());
        };
        let key = (parent_id, relation.to_owned());
        match self.slots.get_mut(&key) {
            None => {
                self.slots.insert(key, OneSlot::First(edge_id));
            }
            Some(slot) => match *slot {
                OneSlot::First(first_edge) => {
                    let schema_bytes = physical_keys::uuid_bytes(schema_id_str)?;
                    emitted.push((first_edge, schema_bytes.clone()));
                    emitted.push((edge_id, schema_bytes));
                    *slot = OneSlot::Multi;
                }
                OneSlot::Multi => {
                    let schema_bytes = physical_keys::uuid_bytes(schema_id_str)?;
                    emitted.push((edge_id, schema_bytes));
                }
            },
        }
        Ok(())
    }
}

pub(super) struct RebuildDictionary {
    space_id: i64,
    names: HashMap<String, i64>,
    paths: HashMap<String, i64>,
}

impl RebuildDictionary {
    pub(super) async fn load(tx: &DatabaseTransaction, space_id: i64) -> ItemResult<Self> {
        let name_query = Query::select()
            .columns([Alias::new("name"), Alias::new("name_id")])
            .from(Alias::new("weft_item_name"))
            .and_where(Expr::col(Alias::new("space_id")).eq(space_id))
            .to_owned();
        let mut names = HashMap::new();
        for row in db!(tx.query_all(&name_query))? {
            let name: String = row.try_get("", "name")?;
            let id: i64 = row.try_get("", "name_id")?;
            names.insert(name, id);
        }
        let path_query = Query::select()
            .columns([Alias::new("path"), Alias::new("path_id")])
            .from(Alias::new("weft_item_path"))
            .and_where(Expr::col(Alias::new("space_id")).eq(space_id))
            .to_owned();
        let mut paths = HashMap::new();
        for row in db!(tx.query_all(&path_query))? {
            let path: String = row.try_get("", "path")?;
            let id: i64 = row.try_get("", "path_id")?;
            paths.insert(path, id);
        }
        Ok(Self {
            space_id,
            names,
            paths,
        })
    }

    pub(super) async fn name_id(
        &mut self,
        tx: &DatabaseTransaction,
        name: &str,
    ) -> ItemResult<i64> {
        if let Some(&id) = self.names.get(name) {
            return Ok(id);
        }
        let id = physical_keys::intern_name(tx, self.space_id, name).await?;
        self.names.insert(name.to_owned(), id);
        Ok(id)
    }

    pub(super) async fn path_id_json(
        &mut self,
        tx: &DatabaseTransaction,
        encoded: &str,
    ) -> ItemResult<i64> {
        if let Some(&id) = self.paths.get(encoded) {
            return Ok(id);
        }
        let segments: Vec<String> = serde_json::from_str(encoded).map_err(|_| ItemError::Schema)?;
        let id = physical_keys::intern_path(tx, self.space_id, &segments).await?;
        self.paths.insert(encoded.to_owned(), id);
        Ok(id)
    }
}

pub(super) struct BulkWriter {
    backend: DbBackend,
    space_id: i64,
    next: i64,
    next_item_local_id: i64,
    next_edge_local_id: i64,
    dictionary: RebuildDictionary,
    pending_items: Vec<DecodedItem>,
    pending_edges: Vec<DecodedEdge>,
    seen_edges: HashSet<[u8; 16]>,
    types: Vec<[Expr; 5]>,
    properties: Vec<[Expr; 10]>,
    presence: Vec<[Expr; 5]>,
    references: Vec<[Expr; 6]>,
    times: Vec<[Expr; 6]>,
    definitions: Vec<[Expr; 7]>,
    issues: Vec<[Expr; 5]>,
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

impl BulkWriter {
    pub(super) async fn new(
        tx: &DatabaseTransaction,
        space_id: i64,
        next: i64,
        all_cleared: bool,
    ) -> ItemResult<Self> {
        let backend = tx.get_database_backend();
        let (next_item_local_id, next_edge_local_id) = if backend == DbBackend::Sqlite {
            if all_cleared {
                (1, 1)
            } else {
                (
                    max_local_id(tx, "weft_item").await? + 1,
                    max_local_id(tx, "weft_item_edge").await? + 1,
                )
            }
        } else {
            (1, 1)
        };
        let dictionary = RebuildDictionary::load(tx, space_id).await?;
        Ok(Self {
            backend,
            space_id,
            next,
            next_item_local_id,
            next_edge_local_id,
            dictionary,
            pending_items: Vec::with_capacity(BULK_ROWS),
            pending_edges: Vec::with_capacity(BULK_ROWS),
            seen_edges: HashSet::new(),
            types: Vec::with_capacity(BULK_ROWS),
            properties: Vec::with_capacity(BULK_ROWS),
            presence: Vec::with_capacity(BULK_ROWS),
            references: Vec::with_capacity(BULK_ROWS),
            times: Vec::with_capacity(BULK_ROWS),
            definitions: Vec::with_capacity(BULK_ROWS),
            issues: Vec::with_capacity(BULK_ROWS),
        })
    }

    pub(super) fn space_id(&self) -> i64 {
        self.space_id
    }

    pub(super) async fn push_item(
        &mut self,
        tx: &DatabaseTransaction,
        item: DecodedItem,
        directory: &mut ItemDirectory,
        local_files: &mut HashMap<String, local_file::Model>,
    ) -> ItemResult<()> {
        if let Some(ref file_hash) = item.file_hash
            && let Some(local) = local_files.remove(&item.public_id)
            && local.hash != *file_hash
        {
            let mut active: local_file::ActiveModel = local.into();
            active.hash = Set(file_hash.clone());
            active.status = Set("missing".into());
            active.verified_bytes = Set(0);
            db!(active.update(tx))?;
        }
        self.pending_items.push(item);
        if self.pending_items.len() >= BULK_ROWS {
            self.flush_items(tx, directory).await?;
        }
        Ok(())
    }

    pub(super) async fn flush_items(
        &mut self,
        tx: &DatabaseTransaction,
        directory: &mut ItemDirectory,
    ) -> ItemResult<()> {
        if self.pending_items.is_empty() {
            return Ok(());
        }
        let batch = std::mem::take(&mut self.pending_items);
        let local_ids = if self.backend == DbBackend::Sqlite {
            let mut insert = Query::insert();
            insert
                .into_table(Alias::new("weft_item"))
                .columns(ITEM_COLUMNS_SQLITE.map(Alias::new));
            let mut ids = Vec::with_capacity(batch.len());
            for item in &batch {
                let local_id = self.next_item_local_id;
                self.next_item_local_id += 1;
                ids.push(local_id);
                insert
                    .values([
                        local_id.into(),
                        self.space_id.into(),
                        item.item_id.to_vec().into(),
                        item.doc_id.clone().into(),
                        item.created_by.clone().into(),
                        item.kind.into(),
                        item.types_json.clone().into(),
                        item.alive.into(),
                        item.file_hash.clone().into(),
                        item.file_size.into(),
                        item.media_type.clone().into(),
                        item.projected_bytes.into(),
                        self.next.into(),
                        item.title.clone().into(),
                        item.title_sort.clone().into(),
                        item.properties_json.clone().into(),
                        item.body_ref.clone().into(),
                    ])
                    .map_err(|_| ItemError::Schema)?;
            }
            timed!(OwnerWrite, db!(tx.execute(&insert)))?;
            ids
        } else {
            let mut insert = Query::insert();
            insert
                .into_table(Alias::new("weft_item"))
                .columns(ITEM_COLUMNS_PG.map(Alias::new));
            for item in &batch {
                insert
                    .values([
                        self.space_id.into(),
                        item.item_id.to_vec().into(),
                        item.doc_id.clone().into(),
                        item.created_by.clone().into(),
                        item.kind.into(),
                        item.types_json.clone().into(),
                        item.alive.into(),
                        item.file_hash.clone().into(),
                        item.file_size.into(),
                        item.media_type.clone().into(),
                        item.projected_bytes.into(),
                        self.next.into(),
                        item.title.clone().into(),
                        item.title_sort.clone().into(),
                        item.properties_json.clone().into(),
                        item.body_ref.clone().into(),
                    ])
                    .map_err(|_| ItemError::Schema)?;
            }
            insert.returning(Query::returning().columns(["item_id", "local_id"].map(Alias::new)));
            let rows = timed!(OwnerWrite, db!(tx.query_all(&insert)))?;
            returned_local_ids(rows, "item_id", batch.iter().map(|item| item.item_id))?
        };

        for (item, local_id) in batch.into_iter().zip(local_ids) {
            directory.insert(item.item_id, local_id, item.alive, item.types.clone())?;
            let owner = OwnerKey::Item(local_id);
            self.push_owner_types(tx, owner, &item.types).await?;
            self.push_owner_dependencies(tx, owner, &item.presence_names, &item.reference_targets)
                .await?;
            if let Some(def) = item.definition {
                let name_id = self.dictionary.name_id(tx, &def.name).await?;
                self.definitions.push([
                    self.space_id.into(),
                    def.item_id.into(),
                    def.kind.into(),
                    name_id.into(),
                    def.active.into(),
                    def.definition.into(),
                    self.next.into(),
                ]);
                if self.definitions.len() >= BULK_ROWS {
                    self.flush_definitions(tx).await?;
                }
            }
        }
        Ok(())
    }

    pub(super) async fn push_edge(
        &mut self,
        tx: &DatabaseTransaction,
        edge: DecodedEdge,
        directory: &ItemDirectory,
        reg: &Registry,
        cardinality_one: &mut CardinalityOneTracker,
        cardinality_issues: &mut Vec<([u8; 16], Vec<u8>)>,
    ) -> ItemResult<()> {
        if !self.seen_edges.insert(edge.edge_id) {
            return Err(ItemError::Conflict);
        }
        if edge.alive && directory.is_alive(&edge.parent_id) && directory.is_alive(&edge.child_id) {
            cardinality_one.record(
                edge.parent_id,
                &edge.relation,
                edge.edge_id,
                reg,
                cardinality_issues,
            )?;
        }
        self.pending_edges.push(edge);
        if self.pending_edges.len() >= BULK_ROWS {
            self.flush_edges(tx).await?;
        }
        Ok(())
    }

    pub(super) async fn flush_edges(&mut self, tx: &DatabaseTransaction) -> ItemResult<()> {
        if self.pending_edges.is_empty() {
            return Ok(());
        }
        let batch = std::mem::take(&mut self.pending_edges);
        let mut relation_ids = Vec::with_capacity(batch.len());
        for edge in &batch {
            relation_ids.push(self.dictionary.name_id(tx, &edge.relation).await?);
        }
        let local_ids = if self.backend == DbBackend::Sqlite {
            let mut insert = Query::insert();
            insert
                .into_table(Alias::new("weft_item_edge"))
                .columns(EDGE_COLUMNS_SQLITE.map(Alias::new));
            let mut ids = Vec::with_capacity(batch.len());
            for (edge, &relation_id) in batch.iter().zip(&relation_ids) {
                let local_id = self.next_edge_local_id;
                self.next_edge_local_id += 1;
                ids.push(local_id);
                insert
                    .values([
                        local_id.into(),
                        self.space_id.into(),
                        edge.edge_id.to_vec().into(),
                        edge.doc_id.clone().into(),
                        edge.created_by.clone().into(),
                        edge.parent_id.to_vec().into(),
                        edge.child_id.to_vec().into(),
                        edge.parent_key.into(),
                        edge.child_key.into(),
                        relation_id.into(),
                        edge.types_json.clone().into(),
                        edge.position.clone().into(),
                        edge.alive.into(),
                        edge.projected_bytes.into(),
                        self.next.into(),
                        edge.name.clone().into(),
                        edge.properties_json.clone().into(),
                    ])
                    .map_err(|_| ItemError::Schema)?;
            }
            timed!(OwnerWrite, db!(tx.execute(&insert)))?;
            ids
        } else {
            let mut insert = Query::insert();
            insert
                .into_table(Alias::new("weft_item_edge"))
                .columns(EDGE_COLUMNS_PG.map(Alias::new));
            for (edge, &relation_id) in batch.iter().zip(&relation_ids) {
                insert
                    .values([
                        self.space_id.into(),
                        edge.edge_id.to_vec().into(),
                        edge.doc_id.clone().into(),
                        edge.created_by.clone().into(),
                        edge.parent_id.to_vec().into(),
                        edge.child_id.to_vec().into(),
                        edge.parent_key.into(),
                        edge.child_key.into(),
                        relation_id.into(),
                        edge.types_json.clone().into(),
                        edge.position.clone().into(),
                        edge.alive.into(),
                        edge.projected_bytes.into(),
                        self.next.into(),
                        edge.name.clone().into(),
                        edge.properties_json.clone().into(),
                    ])
                    .map_err(|_| ItemError::Schema)?;
            }
            insert.returning(Query::returning().columns(["edge_id", "local_id"].map(Alias::new)));
            let rows = timed!(OwnerWrite, db!(tx.query_all(&insert)))?;
            returned_local_ids(rows, "edge_id", batch.iter().map(|edge| edge.edge_id))?
        };

        for (edge, local_id) in batch.into_iter().zip(local_ids) {
            let owner = OwnerKey::Edge(local_id);
            self.push_owner_types(tx, owner, &edge.types).await?;
            self.push_owner_dependencies(tx, owner, &edge.presence_names, &edge.reference_targets)
                .await?;
            self.push_owner_values(tx, owner, edge.indexed_properties, edge.times)
                .await?;
            for (schema_id, code) in edge.issues {
                self.push_issue(tx, "edge", edge.edge_id.to_vec(), schema_id, code)
                    .await?;
            }
        }
        Ok(())
    }

    pub(super) async fn push_item_registry(
        &mut self,
        tx: &DatabaseTransaction,
        entry: DecodedItemRegistry,
    ) -> ItemResult<()> {
        let owner = OwnerKey::Item(entry.local_id);
        self.push_owner_values(tx, owner, entry.indexed_properties, entry.times)
            .await?;
        for (schema_id, code) in entry.issues {
            self.push_issue(tx, "item", entry.item_id.clone(), schema_id, code)
                .await?;
        }
        Ok(())
    }

    pub(super) async fn push_issue(
        &mut self,
        tx: &DatabaseTransaction,
        owner_kind: &'static str,
        owner_id: Vec<u8>,
        schema_id: Vec<u8>,
        code: String,
    ) -> ItemResult<()> {
        self.issues.push([
            self.space_id.into(),
            owner_kind.into(),
            owner_id.into(),
            schema_id.into(),
            code.into(),
        ]);
        if self.issues.len() >= BULK_ROWS {
            self.flush_issues(tx).await?;
        }
        Ok(())
    }

    async fn push_owner_types(
        &mut self,
        tx: &DatabaseTransaction,
        owner: OwnerKey,
        types: &[String],
    ) -> ItemResult<()> {
        for name in types {
            let type_id = self.dictionary.name_id(tx, name).await?;
            self.types.push([
                self.space_id.into(),
                owner.kind().as_i64().into(),
                owner.key().into(),
                type_id.into(),
                self.next.into(),
            ]);
            if self.types.len() >= BULK_ROWS {
                self.flush_types(tx).await?;
            }
        }
        Ok(())
    }

    async fn push_owner_dependencies(
        &mut self,
        tx: &DatabaseTransaction,
        owner: OwnerKey,
        presence_names: &[String],
        reference_targets: &[(String, Vec<[u8; 16]>)],
    ) -> ItemResult<()> {
        for name in presence_names {
            let property_id = self.dictionary.name_id(tx, name).await?;
            self.presence.push([
                self.space_id.into(),
                owner.kind().as_i64().into(),
                owner.key().into(),
                property_id.into(),
                self.next.into(),
            ]);
            if self.presence.len() >= BULK_ROWS {
                self.flush_presence(tx).await?;
            }
        }
        for (name, targets) in reference_targets {
            let property_id = self.dictionary.name_id(tx, name).await?;
            for target in targets {
                self.references.push([
                    self.space_id.into(),
                    owner.kind().as_i64().into(),
                    owner.key().into(),
                    property_id.into(),
                    target.to_vec().into(),
                    self.next.into(),
                ]);
                if self.references.len() >= BULK_ROWS {
                    self.flush_references(tx).await?;
                }
            }
        }
        Ok(())
    }

    async fn push_owner_values(
        &mut self,
        tx: &DatabaseTransaction,
        owner: OwnerKey,
        encoded: Vec<EncodedPropertyRow>,
        times: BTreeMap<String, i64>,
    ) -> ItemResult<()> {
        for (path_json, value) in times {
            let path_id = self.dictionary.path_id_json(tx, &path_json).await?;
            self.times.push([
                self.space_id.into(),
                owner.kind().as_i64().into(),
                owner.key().into(),
                path_id.into(),
                value.into(),
                self.next.into(),
            ]);
            if self.times.len() >= BULK_ROWS {
                self.flush_times(tx).await?;
            }
        }
        for prop in encoded {
            let path_id = self.dictionary.path_id_json(tx, &prop.path).await?;
            self.properties.push([
                self.space_id.into(),
                owner.kind().as_i64().into(),
                owner.key().into(),
                prop.entry_id.into(),
                path_id.into(),
                prop.value_kind.into(),
                prop.value_key.into(),
                prop.value_hash.into(),
                prop.value_data.into(),
                self.next.into(),
            ]);
            if self.properties.len() >= BULK_ROWS {
                self.flush_properties(tx).await?;
            }
        }
        Ok(())
    }

    pub(super) async fn flush_definitions(&mut self, tx: &DatabaseTransaction) -> ItemResult<()> {
        flush_rows(
            tx,
            "weft_item_definition",
            DEFINITION_COLUMNS,
            &mut self.definitions,
            None,
        )
        .await
    }

    async fn flush_types(&mut self, tx: &DatabaseTransaction) -> ItemResult<()> {
        flush_rows(
            tx,
            "weft_item_type",
            graph_index::TYPE_COLUMNS,
            &mut self.types,
            Some(Phase::IndexTypeInsert),
        )
        .await
    }

    async fn flush_properties(&mut self, tx: &DatabaseTransaction) -> ItemResult<()> {
        flush_rows(
            tx,
            "weft_item_property",
            graph_index::PROPERTY_COLUMNS,
            &mut self.properties,
            Some(Phase::IndexPropertyInsert),
        )
        .await
    }

    async fn flush_presence(&mut self, tx: &DatabaseTransaction) -> ItemResult<()> {
        flush_rows(
            tx,
            "weft_item_presence",
            graph_index::auxiliary::PRESENCE,
            &mut self.presence,
            Some(Phase::IndexPropertyInsert),
        )
        .await
    }

    async fn flush_references(&mut self, tx: &DatabaseTransaction) -> ItemResult<()> {
        flush_rows(
            tx,
            "weft_item_reference",
            graph_index::auxiliary::REFERENCES,
            &mut self.references,
            Some(Phase::IndexPropertyInsert),
        )
        .await
    }

    async fn flush_times(&mut self, tx: &DatabaseTransaction) -> ItemResult<()> {
        flush_rows(
            tx,
            "weft_item_time",
            graph_index::auxiliary::TIMES,
            &mut self.times,
            Some(Phase::IndexPropertyInsert),
        )
        .await
    }

    pub(super) async fn flush_issues(&mut self, tx: &DatabaseTransaction) -> ItemResult<()> {
        flush_rows(
            tx,
            "weft_item_schema_issue",
            ISSUE_COLUMNS,
            &mut self.issues,
            None,
        )
        .await
    }

    pub(super) async fn flush_all(&mut self, tx: &DatabaseTransaction) -> ItemResult<()> {
        self.flush_edges(tx).await?;
        self.flush_definitions(tx).await?;
        self.flush_types(tx).await?;
        self.flush_properties(tx).await?;
        self.flush_presence(tx).await?;
        self.flush_references(tx).await?;
        self.flush_times(tx).await?;
        self.flush_issues(tx).await
    }
}

async fn flush_rows<const N: usize>(
    tx: &DatabaseTransaction,
    table: &str,
    columns: [&str; N],
    rows: &mut Vec<[Expr; N]>,
    phase: Option<Phase>,
) -> ItemResult<()> {
    if rows.is_empty() {
        return Ok(());
    }
    let mut insert = Query::insert();
    insert
        .into_table(Alias::new(table))
        .columns(columns.map(Alias::new));
    for values in rows.drain(..) {
        insert.values(values).map_err(|_| ItemError::Schema)?;
    }
    let _timer = phase.map(crate::items::apply_timing::Timer::start);
    db!(tx.execute(&insert))?;
    Ok(())
}
