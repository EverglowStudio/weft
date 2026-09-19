use crate::{
    Command, Entry, Error, Manifest, OrderTarget, Part, Placement, Receipt, Result, Store,
    crdt::{self, Candidate},
    crdt_error,
    entities::{entry, item, operation},
    queries,
    types::*,
    wire::{Envelope, Fragment},
};
use fractional_index::FractionalIndex;
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait, QueryFilter,
    sea_query::ExprTrait,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
};

impl Store {
    pub async fn apply(&mut self, operation_id: &str, command: Command) -> Result<Receipt> {
        self.apply_with_hook(operation_id, command, || async { Ok(()) })
            .await
    }

    /// The hook runs after all writes and before COMMIT. An error rolls everything back.
    /// Integration tests use it to observe isolation and to stop a child process mid-transaction.
    pub async fn apply_with_hook<F, Fut>(
        &mut self,
        operation_id: &str,
        command: Command,
        hook: F,
    ) -> Result<Receipt>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        public_id(operation_id)?;
        let encoded = serde_json::to_vec(&command)?;
        if encoded.len() > COMMAND_BYTES {
            return Err(Error::Budget("command bytes"));
        }
        let digest = blake3::hash(&encoded).to_hex().to_string();
        let restoring = matches!(&command, Command::RestoreItem(_) | Command::RestoreEntry(_));
        let tx = self.write_tx().await?;
        if let Some(row) = operation::Entity::find_by_id(operation_id).one(&tx).await? {
            if row.digest != digest || !row.applied {
                return Err(Error::Conflict(operation_id.into()));
            }
            let receipt = Self::saved_receipt(&tx, operation_id)
                .await?
                .expect("operation exists");
            tx.rollback().await?;
            return Ok(receipt);
        }
        let mut candidates = BTreeMap::new();
        let mut dependencies = BTreeSet::new();
        let mut result_ids = Vec::new();
        match command {
            Command::CreateItems(inputs) => {
                if inputs.is_empty() || inputs.len() > SHARD_RECORDS {
                    return Err(Error::Budget("create items records"));
                }
                for input in inputs {
                    let doc_id = self
                        .allocate(&tx, &mut candidates, ShardKind::Items)
                        .await?;
                    let id = uuid::Uuid::new_v4().to_string();
                    crdt::create_item(
                        candidates.get_mut(&doc_id).expect("allocated"),
                        &id,
                        &input,
                        operation_id,
                    )?;
                    result_ids.push(id);
                }
            }
            Command::CreateEntries(inputs) => {
                if inputs.is_empty() || inputs.len() > SHARD_RECORDS {
                    return Err(Error::Budget("create entries records"));
                }
                if inputs.len() > 1 && inputs.iter().any(|i| !matches!(i.order, OrderTarget::End)) {
                    return Err(Error::Invalid("batched creation requires End order".into()));
                }
                let mut groups: BTreeMap<String, Vec<usize>> = BTreeMap::new();
                let mut endpoints = BTreeSet::new();
                for (index, input) in inputs.iter().enumerate() {
                    public_id(&input.parent_id)?;
                    public_id(&input.child_id)?;
                    groups
                        .entry(input.parent_id.clone())
                        .or_default()
                        .push(index);
                    endpoints.insert(input.parent_id.clone());
                    endpoints.insert(input.child_id.clone());
                }
                let endpoint_ids: Vec<_> = endpoints.into_iter().collect();
                let mut existing = BTreeMap::new();
                for batch in endpoint_ids.chunks(128) {
                    for value in item::Entity::find()
                        .filter(item::Column::Id.is_in(batch.to_vec()))
                        .all(&tx)
                        .await?
                    {
                        dependencies.insert(value.created_by.clone());
                        existing.insert(value.id.clone(), value);
                    }
                }
                for input in &inputs {
                    if !existing
                        .get(&input.parent_id)
                        .is_some_and(|v| v.alive && v.kind == "folder")
                        || !existing.get(&input.child_id).is_some_and(|v| v.alive)
                    {
                        return Err(Error::NotFound("live canonical endpoints".into()));
                    }
                }
                let mut positions = vec![Vec::new(); inputs.len()];
                let tails =
                    queries::tails(&tx, &groups.keys().cloned().collect::<Vec<_>>()).await?;
                for (parent, indexes) in groups {
                    let lower = tails.get(&parent).cloned().map(FractionalIndex::from_bytes);
                    let generated =
                        FractionalIndex::generate_n_evenly(lower.as_ref(), None, indexes.len())
                            .ok_or_else(|| Error::Invalid("append position gap".into()))?;
                    for (index, value) in indexes.into_iter().zip(generated) {
                        positions[index] = value.as_bytes().to_vec();
                    }
                }
                for (input, mut position) in inputs.into_iter().zip(positions) {
                    let id = uuid::Uuid::new_v4().to_string();
                    if !matches!(input.order, OrderTarget::End) {
                        position = self
                            .order_position(
                                &tx,
                                &mut candidates,
                                &input.parent_id,
                                &id,
                                &input.order,
                            )
                            .await?;
                    }
                    let doc_id = self
                        .allocate(&tx, &mut candidates, ShardKind::Entries)
                        .await?;
                    crdt::create_entry(
                        candidates.get_mut(&doc_id).expect("allocated"),
                        &id,
                        &input,
                        &Placement {
                            parent_id: input.parent_id.clone(),
                            position,
                        },
                        operation_id,
                    )?;
                    result_ids.push(id);
                }
            }
            Command::Move {
                entry_id,
                parent_id,
                order,
            } => {
                public_id(&entry_id)?;
                public_id(&parent_id)?;
                let parent = item::Entity::find_by_id(&parent_id)
                    .one(&tx)
                    .await?
                    .ok_or_else(|| Error::NotFound(parent_id.clone()))?;
                if !parent.alive || parent.kind != "folder" {
                    return Err(Error::Invalid("move parent".into()));
                }
                dependencies.insert(parent.created_by);
                let row = entry::Entity::find_by_id(&entry_id)
                    .one(&tx)
                    .await?
                    .ok_or_else(|| Error::NotFound(entry_id.clone()))?;
                if !row.alive {
                    return Err(Error::NotFound(entry_id));
                }
                if matches!(&order, OrderTarget::Before(id) | OrderTarget::After(id) if id == &entry_id)
                {
                    return Err(Error::Invalid("self order anchor".into()));
                }
                let position = self
                    .order_position(&tx, &mut candidates, &parent_id, &entry_id, &order)
                    .await?;
                self.load(&tx, &mut candidates, &row.doc_id).await?;
                crdt::set_placement(
                    &candidates[&row.doc_id].graph(),
                    crdt::edge(&row.native_id)?,
                    &Placement {
                        parent_id,
                        position,
                    },
                )?;
                result_ids.push(entry_id);
            }
            Command::DeleteItem(id) | Command::RestoreItem(id) => {
                public_id(&id)?;
                let row = item::Entity::find_by_id(&id)
                    .one(&tx)
                    .await?
                    .ok_or_else(|| Error::NotFound(id.clone()))?;
                self.load(&tx, &mut candidates, &row.doc_id).await?;
                let graph = candidates[&row.doc_id].graph();
                if restoring {
                    graph
                        .restore_node(crdt::node(&row.native_id)?)
                        .map_err(crdt_error)?;
                } else {
                    graph
                        .delete_node(crdt::node(&row.native_id)?)
                        .map_err(crdt_error)?;
                }
                result_ids.push(id);
            }
            Command::DeleteEntry(id) | Command::RestoreEntry(id) => {
                public_id(&id)?;
                let row = entry::Entity::find_by_id(&id)
                    .one(&tx)
                    .await?
                    .ok_or_else(|| Error::NotFound(id.clone()))?;
                self.load(&tx, &mut candidates, &row.doc_id).await?;
                let graph = candidates[&row.doc_id].graph();
                if restoring {
                    graph
                        .restore_edge(crdt::edge(&row.native_id)?)
                        .map_err(crdt_error)?;
                } else {
                    graph
                        .delete_edge(crdt::edge(&row.native_id)?)
                        .map_err(crdt_error)?;
                }
                result_ids.push(id);
            }
        }
        let mut fragments = Vec::new();
        let mut parts = Vec::new();
        for candidate in candidates.values() {
            dependencies.extend(candidate.heads.iter().cloned());
            candidate.doc.commit();
            let bytes = candidate.updates()?;
            parts.push(Part {
                doc_id: candidate.id.clone(),
                kind: candidate.kind,
                bytes: bytes.len(),
                hash: blake3::hash(&bytes).to_hex().to_string(),
            });
            fragments.push(Fragment {
                operation_id: operation_id.into(),
                doc_id: candidate.id.clone(),
                bytes,
            });
        }
        let manifest = Manifest {
            operation_id: operation_id.into(),
            digest,
            dependencies: dependencies.into_iter().collect(),
            parts,
            result_ids: result_ids.clone(),
        };
        manifest.validate()?;
        let envelope = Envelope {
            manifest,
            fragments,
        };
        Self::stage_manifest(&tx, &envelope.manifest).await?;
        for fragment in &envelope.fragments {
            Self::stage_fragment(&tx, fragment).await?;
        }
        let sizes = self
            .persist_candidates(&tx, &mut candidates, &envelope.manifest)
            .await?;
        operation::Entity::update_many()
            .col_expr(operation::Column::Applied, true.into())
            .filter(operation::Column::Id.eq(operation_id))
            .exec(&tx)
            .await?;
        hook().await?;
        tx.commit().await?;
        self.publish(candidates, sizes);
        Ok(Receipt {
            operation_id: operation_id.into(),
            durable: true,
            applied: true,
            result_ids,
        })
    }

    async fn order_position(
        &mut self,
        tx: &DatabaseTransaction,
        candidates: &mut BTreeMap<String, Candidate>,
        parent: &str,
        moved: &str,
        order: &OrderTarget,
    ) -> Result<Vec<u8>> {
        let (lower, upper) = match order {
            OrderTarget::Start => (
                None,
                queries::neighbor(tx, parent, Some(moved), None, true).await?,
            ),
            OrderTarget::End => (
                queries::neighbor(tx, parent, Some(moved), None, false).await?,
                None,
            ),
            OrderTarget::Before(id) | OrderTarget::After(id) => {
                public_id(id)?;
                let mut query = queries::visible(Some(parent), Some(moved));
                query.and_where(queries::col("e", "id").eq(id));
                let anchor = tx
                    .query_one(&query)
                    .await?
                    .map(queries::decode)
                    .transpose()?
                    .ok_or_else(|| Error::NotFound(id.clone()))?;
                let before = matches!(order, OrderTarget::Before(_));
                let other = queries::neighbor(
                    tx,
                    parent,
                    Some(moved),
                    Some((&anchor.position, &anchor.id)),
                    !before,
                )
                .await?;
                if before {
                    (other, Some(anchor))
                } else {
                    (Some(anchor), other)
                }
            }
        };
        let lo = lower
            .as_ref()
            .map(|e| FractionalIndex::from_bytes(e.position.clone()));
        let hi = upper
            .as_ref()
            .map(|e| FractionalIndex::from_bytes(e.position.clone()));
        if let Some(value) = FractionalIndex::new(lo.as_ref(), hi.as_ref()) {
            position(value.as_bytes())?;
            return Ok(value.as_bytes().to_vec());
        }
        let lower = lower.ok_or_else(|| Error::Invalid("position gap".into()))?;
        let upper = upper.ok_or_else(|| Error::Invalid("position gap".into()))?;
        if lower.position != upper.position {
            return Err(Error::Invalid("position order".into()));
        }
        self.repair_tie(tx, candidates, parent, moved, &lower, &upper)
            .await
    }

    async fn repair_tie(
        &mut self,
        tx: &DatabaseTransaction,
        candidates: &mut BTreeMap<String, Candidate>,
        parent: &str,
        moved: &str,
        lower: &Entry,
        upper: &Entry,
    ) -> Result<Vec<u8>> {
        let mut query = queries::visible(Some(parent), Some(moved));
        query.and_where(queries::col("e", "position").eq(lower.position.clone()));
        queries::ordered(&mut query, true);
        query.limit((MAX_TIE_REPAIR + 1) as u64);
        let group = tx
            .query_all(&query)
            .await?
            .into_iter()
            .map(queries::decode)
            .collect::<Result<Vec<_>>>()?;
        if group.len() > MAX_TIE_REPAIR {
            return Err(Error::Budget("equal-position repair records"));
        }
        let mut next_query = queries::visible(Some(parent), Some(moved));
        next_query.and_where(queries::col("e", "position").gt(lower.position.clone()));
        queries::ordered(&mut next_query, true);
        next_query.limit(1);
        let next = tx
            .query_one(&next_query)
            .await?
            .map(queries::decode)
            .transpose()?;
        let lower_index = FractionalIndex::from_bytes(lower.position.clone());
        let upper_index = next.map(|entry| FractionalIndex::from_bytes(entry.position));
        let indexes = FractionalIndex::generate_n_evenly(
            Some(&lower_index),
            upper_index.as_ref(),
            group.len() + 1,
        )
        .ok_or_else(|| Error::Invalid("tie repair gap".into()))?;
        let mut values = indexes.into_iter();
        let mut result = None;
        for entry in group {
            if entry.id == upper.id {
                result = values.next().map(|p| p.as_bytes().to_vec());
            }
            let value = values
                .next()
                .ok_or_else(|| Error::Invalid("tie allocation".into()))?;
            self.load(tx, candidates, &entry.doc_id).await?;
            crdt::set_placement(
                &candidates[&entry.doc_id].graph(),
                crdt::edge(&entry.native_id)?,
                &Placement {
                    parent_id: parent.into(),
                    position: value.as_bytes().to_vec(),
                },
            )?;
        }
        let result = result.ok_or_else(|| Error::Invalid("tie anchor".into()))?;
        position(&result)?;
        Ok(result)
    }
}
