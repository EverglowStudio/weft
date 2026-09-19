use crate::{
    Error, Receipt, Result,
    cache::Cache,
    crdt::Candidate,
    entities::{doc, metadata, operation},
    projection, schema,
    types::*,
    wire::*,
};
use sea_orm::{
    ColumnTrait, ConnectOptions, ConnectionTrait, Database, DatabaseConnection,
    DatabaseTransaction, EntityTrait, IntoActiveModel, QueryFilter, QueryOrder, TransactionTrait,
    sea_query::{Expr, ExprTrait, OnConflict},
};
use std::{collections::BTreeMap, time::Duration};

pub struct Store {
    pub(crate) db: DatabaseConnection,
    pub(crate) replica: String,
    pub(crate) cache: Cache,
}

impl Store {
    pub async fn open(url: &str) -> Result<Self> {
        let mut options = ConnectOptions::new(url);
        options
            .max_connections(2)
            .min_connections(1)
            .connect_timeout(Duration::from_secs(20))
            .sqlx_logging(false);
        Self::open_options(options).await
    }

    /// The caller supplies an isolated database/schema, never a production database.
    pub async fn open_options(options: ConnectOptions) -> Result<Self> {
        let db = Database::connect(options).await?;
        let replica = schema::initialize(&db).await?;
        let mut result = Self {
            db,
            replica,
            cache: Cache::default(),
        };
        result.recover().await?;
        Ok(result)
    }

    pub async fn close(self) -> Result<()> {
        self.db.close().await?;
        Ok(())
    }
    pub fn cache_stats(&self) -> CacheStats {
        self.cache.stats.clone()
    }

    /// A row update serializes writers in SQLite and PostgreSQL. Readers use committed projections.
    pub(crate) async fn write_tx(&self) -> Result<DatabaseTransaction> {
        let tx = self.db.begin().await?;
        metadata::Entity::update_many()
            .col_expr(
                metadata::Column::Generation,
                Expr::col(metadata::Column::Generation).add(1),
            )
            .filter(metadata::Column::Id.eq(1))
            .exec(&tx)
            .await?;
        Ok(tx)
    }

    pub(crate) async fn load(
        &mut self,
        tx: &DatabaseTransaction,
        candidates: &mut BTreeMap<String, Candidate>,
        id: &str,
    ) -> Result<()> {
        if candidates.contains_key(id) {
            return Ok(());
        }
        if candidates.len() >= CANDIDATE_DOCS {
            return Err(Error::Budget("candidate documents"));
        }
        let model = doc::Entity::find_by_id(id)
            .one(tx)
            .await?
            .ok_or_else(|| Error::NotFound(id.into()))?;
        candidates.insert(id.into(), self.cache.candidate(&model, &self.replica)?);
        Ok(())
    }

    pub(crate) async fn allocate(
        &mut self,
        tx: &DatabaseTransaction,
        candidates: &mut BTreeMap<String, Candidate>,
        kind: ShardKind,
    ) -> Result<String> {
        if let Some(candidate) = candidates.values().find(|c| {
            c.kind == kind
                && c.records < SHARD_RECORDS
                && crate::crdt::text(&c.doc.get_map("shard"), "owner")
                    .is_ok_and(|owner| owner == self.replica)
        }) {
            return Ok(candidate.id.clone());
        }
        if candidates.len() >= CANDIDATE_DOCS {
            return Err(Error::Budget("candidate documents"));
        }
        let mut query = doc::Entity::find()
            .filter(doc::Column::AllocationOwner.eq(&self.replica))
            .filter(doc::Column::Kind.eq(kind.name()))
            .filter(doc::Column::Records.lt(SHARD_RECORDS as i32))
            .order_by_asc(doc::Column::Id);
        if !candidates.is_empty() {
            query = query.filter(doc::Column::Id.is_not_in(candidates.keys().cloned()));
        }
        if let Some(model) = query.one(tx).await? {
            let id = model.id.clone();
            candidates.insert(id.clone(), self.cache.candidate(&model, &self.replica)?);
            return Ok(id);
        }
        let id = uuid::Uuid::new_v4().to_string();
        let candidate = self.cache.fresh(id.clone(), kind, &self.replica)?;
        let header = candidate.doc.get_map("shard");
        header
            .insert("id", id.as_str())
            .map_err(crate::crdt_error)?;
        header
            .insert("owner", self.replica.as_str())
            .map_err(crate::crdt_error)?;
        header
            .insert("kind", kind.name())
            .map_err(crate::crdt_error)?;
        candidates.insert(id.clone(), candidate);
        Ok(id)
    }

    /// Rebuild only touched shards and atomically write raw snapshots plus their projections.
    pub(crate) async fn persist_candidates(
        &mut self,
        tx: &DatabaseTransaction,
        candidates: &mut BTreeMap<String, Candidate>,
        manifest: &Manifest,
    ) -> Result<BTreeMap<String, usize>> {
        let mut sizes = BTreeMap::new();
        let mut total = 0;
        for candidate in candidates.values_mut() {
            candidate.doc.commit();
            let header = candidate.doc.get_map("shard");
            if crate::crdt::text(&header, "id")? != candidate.id
                || crate::crdt::text(&header, "kind")? != candidate.kind.name()
            {
                return Err(Error::Conflict("shard header".into()));
            }
            let allocation_owner = crate::crdt::text(&header, "owner")?;
            public_id(&allocation_owner)?;
            let projection = projection::read(candidate)?;
            candidate.records = projection.items.len() + projection.entries.len();
            let snapshot = candidate.snapshot()?;
            if snapshot.len() > FRAGMENT_BYTES {
                return Err(Error::Budget("one shard snapshot"));
            }
            total += snapshot.len();
            if total > CANDIDATE_BYTES {
                return Err(Error::Budget("candidate snapshot bytes"));
            }
            sizes.insert(candidate.id.clone(), snapshot.len());
            for dependency in &manifest.dependencies {
                candidate.heads.remove(dependency);
            }
            candidate.heads.insert(manifest.operation_id.clone());
            if candidate.heads.len() > MAX_HEADS {
                return Err(Error::Budget("document operation heads"));
            }
            candidate.revision += 1;
            doc::Entity::insert(
                doc::Model {
                    id: candidate.id.clone(),
                    kind: candidate.kind.name().into(),
                    allocation_owner,
                    records: candidate.records as i32,
                    revision: candidate.revision,
                    snapshot,
                    heads: serde_json::to_string(&candidate.heads)?,
                }
                .into_active_model(),
            )
            .on_conflict(
                OnConflict::column(doc::Column::Id)
                    .update_columns([
                        doc::Column::Records,
                        doc::Column::Revision,
                        doc::Column::Snapshot,
                        doc::Column::Heads,
                    ])
                    .to_owned(),
            )
            .exec(tx)
            .await?;
            projection::persist(tx, projection).await?;
        }
        // Resolve references after every shard has been projected, inside this same transaction.
        for candidate in candidates.values().filter(|c| c.kind == ShardKind::Entries) {
            let rows = crate::entities::entry::Entity::find()
                .filter(crate::entities::entry::Column::DocId.eq(&candidate.id))
                .all(tx)
                .await?;
            for chunk in rows.chunks(64) {
                let ids: Vec<_> = chunk
                    .iter()
                    .flat_map(|row| [row.parent_id.clone(), row.child_id.clone()])
                    .collect();
                let found: BTreeMap<_, _> = crate::entities::item::Entity::find()
                    .filter(crate::entities::item::Column::Id.is_in(ids))
                    .all(tx)
                    .await?
                    .into_iter()
                    .map(|row| (row.id.clone(), row))
                    .collect();
                for row in chunk {
                    if !found.contains_key(&row.child_id)
                        || !found
                            .get(&row.parent_id)
                            .is_some_and(|item| item.kind == "folder")
                    {
                        return Err(Error::Invalid(
                            "missing canonical reference or nonfolder parent".into(),
                        ));
                    }
                }
            }
        }
        self.cache.stats.candidate_peak_docs =
            self.cache.stats.candidate_peak_docs.max(candidates.len());
        self.cache.stats.candidate_peak_encoded_bytes =
            self.cache.stats.candidate_peak_encoded_bytes.max(total);
        Ok(sizes)
    }

    pub(crate) fn publish(
        &mut self,
        candidates: BTreeMap<String, Candidate>,
        sizes: BTreeMap<String, usize>,
    ) {
        for (_, candidate) in candidates {
            self.cache.insert(
                candidate.id.clone(),
                candidate.revision,
                sizes[&candidate.id],
                candidate.doc,
            );
        }
    }

    pub(crate) async fn saved_receipt(
        db: &impl ConnectionTrait,
        id: &str,
    ) -> Result<Option<Receipt>> {
        let Some(row) = operation::Entity::find_by_id(id).one(db).await? else {
            return Ok(None);
        };
        let manifest: Manifest = serde_json::from_str(&row.manifest)?;
        let complete = Self::complete(db, &manifest).await?;
        Ok(Some(Receipt {
            operation_id: id.into(),
            durable: complete,
            applied: row.applied,
            result_ids: manifest.result_ids,
        }))
    }

    pub async fn receipt(&self, id: &str) -> Result<Option<Receipt>> {
        Self::saved_receipt(&self.db, id).await
    }

    pub async fn export_operation(&self, id: &str) -> Result<Envelope> {
        let row = operation::Entity::find_by_id(id)
            .one(&self.db)
            .await?
            .ok_or_else(|| Error::NotFound(id.into()))?;
        let manifest: Manifest = serde_json::from_str(&row.manifest)?;
        let fragments = Self::fragments(&self.db, &manifest)
            .await?
            .ok_or_else(|| Error::NotFound("operation fragments".into()))?;
        Ok(Envelope {
            manifest,
            fragments,
        })
    }
}
