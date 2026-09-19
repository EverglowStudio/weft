use crate::{
    Error, Receipt, Result, Store, crdt_error,
    entities::{doc, fragment, operation},
    types::*,
    wire::*,
};
use sea_orm::{
    ColumnTrait, ConnectionTrait, EntityTrait, PaginatorTrait, QueryFilter, QueryOrder,
    QuerySelect, Set,
};
use std::collections::BTreeMap;

impl Store {
    pub(crate) async fn stage_manifest(
        db: &impl ConnectionTrait,
        manifest: &Manifest,
    ) -> Result<()> {
        manifest.validate()?;
        let encoded = serde_json::to_string(manifest)?;
        if encoded.len() > 1024 * 1024 {
            return Err(Error::Budget("manifest bytes"));
        }
        if let Some(old) = operation::Entity::find_by_id(&manifest.operation_id)
            .one(db)
            .await?
        {
            if old.manifest != encoded {
                return Err(Error::Conflict(manifest.operation_id.clone()));
            }
            return Ok(());
        }
        let orphan_ids: Vec<String> = fragment::Entity::find()
            .select_only()
            .column(fragment::Column::DocId)
            .filter(fragment::Column::OperationId.eq(&manifest.operation_id))
            .into_tuple()
            .all(db)
            .await?;
        if orphan_ids
            .iter()
            .any(|id| !manifest.parts.iter().any(|part| &part.doc_id == id))
        {
            return Err(Error::Conflict("orphan fragment not in manifest".into()));
        }
        operation::Entity::insert(operation::ActiveModel {
            id: Set(manifest.operation_id.clone()),
            digest: Set(manifest.digest.clone()),
            manifest: Set(encoded),
            applied: Set(false),
        })
        .exec(db)
        .await?;
        // Check previously durable fragments before accepting their manifest.
        for part in &manifest.parts {
            if let Some(stored) =
                fragment::Entity::find_by_id((manifest.operation_id.clone(), part.doc_id.clone()))
                    .one(db)
                    .await?
            {
                if stored.hash != part.hash || stored.bytes.len() != part.bytes {
                    return Err(Error::Conflict("fragment digest".into()));
                }
            }
        }
        Ok(())
    }

    pub(crate) async fn stage_fragment(
        db: &impl ConnectionTrait,
        incoming: &Fragment,
    ) -> Result<()> {
        public_id(&incoming.operation_id)?;
        public_id(&incoming.doc_id)?;
        if incoming.bytes.is_empty() || incoming.bytes.len() > FRAGMENT_BYTES {
            return Err(Error::Budget("fragment bytes"));
        }
        let hash = blake3::hash(&incoming.bytes).to_hex().to_string();
        if let Some(old) =
            fragment::Entity::find_by_id((incoming.operation_id.clone(), incoming.doc_id.clone()))
                .select_only()
                .column(fragment::Column::Hash)
                .into_tuple::<String>()
                .one(db)
                .await?
        {
            if old != hash {
                return Err(Error::Conflict("fragment reuse".into()));
            }
            return Ok(());
        }
        if let Some(operation) = operation::Entity::find_by_id(&incoming.operation_id)
            .one(db)
            .await?
        {
            let manifest: Manifest = serde_json::from_str(&operation.manifest)?;
            let part = manifest
                .parts
                .iter()
                .find(|part| part.doc_id == incoming.doc_id)
                .ok_or_else(|| Error::Conflict("unlisted fragment".into()))?;
            if part.hash != hash || part.bytes != incoming.bytes.len() {
                return Err(Error::Conflict("fragment digest/length".into()));
            }
        }
        let count = fragment::Entity::find()
            .filter(fragment::Column::OperationId.eq(&incoming.operation_id))
            .count(db)
            .await?;
        if count >= CANDIDATE_DOCS as u64 {
            return Err(Error::Budget("assembly fragment count"));
        }
        let meta =
            loro::LoroDoc::decode_import_blob_meta(&incoming.bytes, true).map_err(crdt_error)?;
        if meta.mode != loro::EncodedBlobMode::Updates {
            return Err(Error::Invalid(
                "wire fragments must contain full-history updates".into(),
            ));
        }
        fragment::Entity::insert(fragment::ActiveModel {
            operation_id: Set(incoming.operation_id.clone()),
            doc_id: Set(incoming.doc_id.clone()),
            hash: Set(hash),
            bytes: Set(incoming.bytes.clone()),
        })
        .exec(db)
        .await?;
        Ok(())
    }

    pub(crate) async fn complete(db: &impl ConnectionTrait, manifest: &Manifest) -> Result<bool> {
        for part in &manifest.parts {
            let hash =
                fragment::Entity::find_by_id((manifest.operation_id.clone(), part.doc_id.clone()))
                    .select_only()
                    .column(fragment::Column::Hash)
                    .into_tuple::<String>()
                    .one(db)
                    .await?;
            match hash {
                None => return Ok(false),
                Some(hash) if hash == part.hash => {}
                _ => return Err(Error::Conflict("stored fragment hash".into())),
            }
        }
        Ok(true)
    }

    pub(crate) async fn fragments(
        db: &impl ConnectionTrait,
        manifest: &Manifest,
    ) -> Result<Option<Vec<Fragment>>> {
        manifest.validate()?;
        let mut result = Vec::new();
        let mut total = 0;
        for part in &manifest.parts {
            let Some(row) =
                fragment::Entity::find_by_id((manifest.operation_id.clone(), part.doc_id.clone()))
                    .one(db)
                    .await?
            else {
                return Ok(None);
            };
            if row.bytes.len() != part.bytes
                || blake3::hash(&row.bytes).to_hex().as_str() != part.hash
            {
                return Err(Error::Conflict("stored fragment integrity".into()));
            }
            total += row.bytes.len();
            if total > ASSEMBLY_BYTES {
                return Err(Error::Budget("assembly bytes"));
            }
            result.push(Fragment {
                operation_id: row.operation_id,
                doc_id: row.doc_id,
                bytes: row.bytes,
            });
        }
        Ok(Some(result))
    }

    /// Acceptance persists the manifest; a durable operation receipt requires every fragment.
    pub async fn receive_manifest(&mut self, manifest: &Manifest) -> Result<Receipt> {
        let tx = self.write_tx().await?;
        Self::stage_manifest(&tx, manifest).await?;
        tx.commit().await?;
        self.recover().await?;
        self.receipt(&manifest.operation_id)
            .await?
            .ok_or_else(|| Error::NotFound("manifest".into()))
    }

    /// Fragments may arrive before their manifest. Success means this fragment is durable.
    pub async fn receive_fragment(&mut self, fragment: &Fragment) -> Result<Option<Receipt>> {
        let tx = self.write_tx().await?;
        Self::stage_fragment(&tx, fragment).await?;
        tx.commit().await?;
        self.recover().await?;
        self.receipt(&fragment.operation_id).await
    }

    pub async fn receive(&mut self, envelope: &Envelope) -> Result<Receipt> {
        envelope.manifest.validate()?;
        if envelope.fragments.len() > CANDIDATE_DOCS
            || envelope
                .fragments
                .iter()
                .map(|f| f.bytes.len())
                .sum::<usize>()
                > ASSEMBLY_BYTES
        {
            return Err(Error::Budget("assembly"));
        }
        if envelope
            .fragments
            .iter()
            .any(|fragment| fragment.operation_id != envelope.manifest.operation_id)
        {
            return Err(Error::Invalid("envelope operation id".into()));
        }
        let tx = self.write_tx().await?;
        Self::stage_manifest(&tx, &envelope.manifest).await?;
        for fragment in &envelope.fragments {
            Self::stage_fragment(&tx, fragment).await?;
        }
        tx.commit().await?;
        self.recover().await?;
        self.receipt(&envelope.manifest.operation_id)
            .await?
            .ok_or_else(|| Error::NotFound("manifest".into()))
    }

    /// Scan pending IDs in bounded pages. Missing pieces remain durable across restarts.
    pub async fn recover(&mut self) -> Result<usize> {
        let mut applied = 0;
        loop {
            let before = applied;
            let mut after = String::new();
            loop {
                let ids: Vec<String> = operation::Entity::find()
                    .select_only()
                    .column(operation::Column::Id)
                    .filter(operation::Column::Applied.eq(false))
                    .filter(operation::Column::Id.gt(&after))
                    .order_by_asc(operation::Column::Id)
                    .limit(PAGE_SIZE as u64)
                    .into_tuple()
                    .all(&self.db)
                    .await?;
                if ids.is_empty() {
                    break;
                }
                after = ids.last().expect("nonempty page").clone();
                for id in ids {
                    if self.try_apply(&id).await? {
                        applied += 1;
                    }
                }
            }
            if before == applied {
                break;
            }
        }
        Ok(applied)
    }

    async fn try_apply(&mut self, id: &str) -> Result<bool> {
        let tx = self.write_tx().await?;
        let row = operation::Entity::find_by_id(id)
            .one(&tx)
            .await?
            .ok_or_else(|| Error::NotFound(id.into()))?;
        if row.applied {
            tx.rollback().await?;
            return Ok(false);
        }
        let manifest: Manifest = serde_json::from_str(&row.manifest)?;
        for dependency in &manifest.dependencies {
            if !operation::Entity::find_by_id(dependency)
                .one(&tx)
                .await?
                .is_some_and(|row| row.applied)
            {
                tx.rollback().await?;
                return Ok(false);
            }
        }
        let Some(fragments) = Self::fragments(&tx, &manifest).await? else {
            tx.rollback().await?;
            return Ok(false);
        };
        let mut candidates = BTreeMap::new();
        for (part, fragment) in manifest.parts.iter().zip(fragments) {
            let candidate =
                if let Some(model) = doc::Entity::find_by_id(&part.doc_id).one(&tx).await? {
                    if model.kind != part.kind.name() {
                        return Err(Error::Conflict("document kind".into()));
                    }
                    self.cache.candidate(&model, &self.replica)?
                } else {
                    self.cache
                        .fresh(part.doc_id.clone(), part.kind, &self.replica)?
                };
            let status = candidate.doc.import(&fragment.bytes).map_err(crdt_error)?;
            if status.pending.is_some() {
                tx.rollback().await?;
                return Ok(false);
            }
            // A causally incomplete raw update must never advance the applied receipt.
            candidate.doc.commit();
            candidates.insert(part.doc_id.clone(), candidate);
        }
        let sizes = self
            .persist_candidates(&tx, &mut candidates, &manifest)
            .await?;
        operation::Entity::update_many()
            .col_expr(operation::Column::Applied, true.into())
            .filter(operation::Column::Id.eq(id))
            .exec(&tx)
            .await?;
        tx.commit().await?;
        self.publish(candidates, sizes);
        Ok(true)
    }
}
