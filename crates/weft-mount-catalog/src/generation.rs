//! Bounded immutable namespaces and their atomic public directory boundary.
//! The frozen input is explicit. This is not a historical graph query engine.
pub(crate) mod frozen;
use crate::{
    CatalogError, CatalogResult, CatalogStore, DesiredEntry, Entry, EntryKind, EntryStamp,
    OccurrenceId, PublicationCallback, PublicationChange, PublicationIntent, PublicationReceipt,
    catalog,
    entities::{entry, generation, generation_publication},
    graph, names, sql, staging,
};
pub(crate) use frozen::detach as detach_frozen_members;
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait, IntoActiveModel,
    PaginatorTrait, QueryFilter, QueryOrder, QuerySelect, Set,
    sea_query::{Alias, Expr, ExprTrait, Query},
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use weft_storage::items::ItemFile;

const MAX_GENERATIONS: u64 = 8;
pub const MAX_GENERATION_NODES: usize = 4096;
const PREFIX: &str = ".weft-publish-generation-";
pub(crate) const DIRECTORY: &str = "generation_directory";

/// A component, never an arbitrary relative or absolute path.
pub fn generation_target(target: &str) -> Option<String> {
    let id = target.strip_prefix(PREFIX)?;
    sql::uuid(id).ok()?;
    Some(id.to_owned())
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FrozenNodeKind {
    Directory,
    /// The caller must have durably imported and pinned these bytes first.
    File(ItemFile),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrozenNode {
    /// Zero is the generation root; N refers to nodes[N - 1]. Parents precede children.
    pub parent: u32,
    /// Unique member identity. The frozen catalog owns this UUID, not a graph edge.
    pub id: String,
    pub name: String,
    pub kind: FrozenNodeKind,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrozenGeneration {
    pub mount_id: String,
    pub boundary_id: String,
    pub generation_id: String,
    pub parent: OccurrenceId,
    pub name: String,
    pub nodes: Vec<FrozenNode>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GenerationRootRef {
    pub mount_id: String,
    pub boundary_id: String,
    pub generation_id: String,
    pub root: Entry,
    pub parent: OccurrenceId,
    pub name: String,
    pub nodes: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GenerationSwitch {
    pub operation_id: String,
    pub next: GenerationRootRef,
    pub expected: Option<EntryStamp>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum GenerationPublicationPhase {
    Prepared,
    Issued,
    Installed,
    Settled,
}

/// The real publisher session/step and exact expected callback, not an os_done flag.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GenerationStep {
    pub session_id: String,
    pub step: u64,
    pub callback: PublicationCallback,
}

/// Durable fingerprint of the derived plan published by a generation switch,
/// retained on the publication receipt even after the generation header is pruned.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DerivedPlanIdentity {
    pub format: u32,
    pub digest: String,
    pub root: crate::DerivedDirectory,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GenerationPublication {
    pub request: GenerationSwitch,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub derived_plan: Option<DerivedPlanIdentity>,
    pub previous: Option<Entry>,
    pub intent: PublicationIntent,
    pub phase: GenerationPublicationPhase,
    pub issued: Option<GenerationStep>,
    pub receipt: Option<PublicationReceipt>,
    /// Set only after the actual syscall, callbacks and native replies drain.
    /// On recovery it names the new attached session that verified the exact namespace.
    pub settled_session: Option<String>,
    pub recovered: bool,
    /// Wall-clock observations, never used to authorize a state transition.
    pub callback_transaction_ns: Option<u64>,
    pub execution: Option<GenerationExecution>,
    pub settled_ns: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GenerationExecution {
    pub session_id: String,
    pub step: u64,
    pub syscall_started_ns: u64,
    pub syscall_returned_ns: u64,
    pub callbacks_drained_ns: u64,
}

fn now_ns() -> CatalogResult<u64> {
    u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| CatalogError::Invalid)?
            .as_nanos(),
    )
    .map_err(|_| CatalogError::Capacity)
}

pub(crate) async fn root_ref(
    db: &impl ConnectionTrait,
    row: generation::Model,
) -> CatalogResult<GenerationRootRef> {
    Ok(GenerationRootRef {
        root: sql::snapshot(&sql::entry(db, &row.mount_id, OccurrenceId(row.root as u64)).await?)?,
        mount_id: row.mount_id,
        boundary_id: row.boundary_id,
        generation_id: row.generation_id,
        parent: OccurrenceId(row.parent as u64),
        name: row.name,
        nodes: row.nodes as u32,
    })
}

async fn load(
    db: &impl ConnectionTrait,
    mount: &str,
    operation: &str,
) -> CatalogResult<GenerationPublication> {
    let row = generation_publication::Entity::find_by_id((mount.to_owned(), operation.to_owned()))
        .one(db)
        .await?
        .ok_or(CatalogError::NotFound)?;
    sql::decode(&row.state)
}

async fn save(tx: &DatabaseTransaction, value: &GenerationPublication) -> CatalogResult<()> {
    let phase = match value.phase {
        GenerationPublicationPhase::Prepared => "prepared",
        GenerationPublicationPhase::Issued => "issued",
        GenerationPublicationPhase::Installed => "installed",
        GenerationPublicationPhase::Settled => "settled",
    };
    generation_publication::Entity::update_many()
        .col_expr(generation_publication::Column::Phase, Expr::val(phase))
        .col_expr(
            generation_publication::Column::State,
            Expr::val(sql::encode(value)?),
        )
        .filter(generation_publication::Column::MountId.eq(&value.intent.mount_id))
        .filter(generation_publication::Column::OperationId.eq(&value.intent.operation_id))
        .exec(tx)
        .await?;
    Ok(())
}

pub(crate) async fn desired_current(
    tx: &DatabaseTransaction,
    mount: &str,
    desired: &DesiredEntry,
) -> CatalogResult<DesiredEntry> {
    if desired.kind != EntryKind::GenerationLink || desired.file.is_some() {
        return Err(CatalogError::Invalid);
    }
    let id = generation_target(
        desired
            .link_target
            .as_deref()
            .ok_or(CatalogError::Invalid)?,
    )
    .ok_or(CatalogError::Invalid)?;
    let row = generation::Entity::find_by_id((mount.to_owned(), id.clone()))
        .one(tx)
        .await?
        .ok_or(CatalogError::Conflict)?;
    let root = sql::entry(tx, mount, OccurrenceId(row.root as u64)).await?;
    if row.boundary_id != desired.entry_id
        || id != desired.canonical_item_id
        || row.parent as u64 != desired.parent.0
        || row.name != desired.name
        || root.live_name.as_deref() != desired.link_target.as_deref()
        || root.generation_id.as_deref() != Some(id.as_str())
        || root.reserved
        || root.kind != "directory"
    {
        return Err(CatalogError::Conflict);
    }
    Ok(desired.clone())
}

pub(crate) async fn load_for_callback(
    tx: &DatabaseTransaction,
    mount: &str,
    operation: &str,
) -> CatalogResult<GenerationStep> {
    load(tx, mount, operation)
        .await?
        .issued
        .ok_or(CatalogError::Conflict)
}

pub(crate) async fn validate_intent(
    tx: &DatabaseTransaction,
    intent: &PublicationIntent,
) -> CatalogResult<()> {
    let publication = load(tx, &intent.mount_id, &intent.operation_id).await?;
    if publication.intent != *intent {
        return Err(CatalogError::Conflict);
    }
    Ok(())
}

pub(crate) async fn installed(
    tx: &DatabaseTransaction,
    mount: &str,
    operation: &str,
    receipt: &PublicationReceipt,
) -> CatalogResult<()> {
    let mut publication = load(tx, mount, operation).await?;
    if publication.phase != GenerationPublicationPhase::Issued {
        return Err(CatalogError::Conflict);
    }
    publication.phase = GenerationPublicationPhase::Installed;
    publication.receipt = Some(receipt.clone());
    publication.callback_transaction_ns = Some(now_ns()?);
    crate::entities::derived::Entity::update_many()
        .col_expr(
            crate::entities::derived::Column::PublicInode,
            Expr::val(sql::number(receipt.occurrence_id.0)?),
        )
        .filter(crate::entities::derived::Column::MountId.eq(mount))
        .filter(
            crate::entities::derived::Column::GenerationId
                .eq(&publication.request.next.generation_id),
        )
        .filter(crate::entities::derived::Column::Phase.eq("ready"))
        .exec(tx)
        .await?;
    crate::derived::read::project_public_anchor(tx, mount, receipt.occurrence_id).await?;
    if let Some(old) = &publication.previous {
        crate::derived::read::project_public_anchor(tx, mount, old.occurrence_id).await?;
    }
    save(tx, &publication).await
}

pub(crate) fn writable(row: &entry::Model) -> CatalogResult<()> {
    if row.generation_id.is_some() {
        Err(CatalogError::PermissionDenied)
    } else {
        Ok(())
    }
}

pub(crate) async fn writable_native(
    tx: &DatabaseTransaction,
    mount: &str,
    value: &Entry,
) -> CatalogResult<()> {
    if let Some(row) =
        entry::Entity::find_by_id((mount.to_owned(), sql::number(value.occurrence_id.0)?))
            .one(tx)
            .await?
    {
        return writable(&row);
    }
    if crate::derived::read::resolve_inode(tx, mount, value.occurrence_id)
        .await?
        .is_some()
    {
        return Err(CatalogError::PermissionDenied);
    }
    // An installed ordinary temporary has no namespace row, but its exact
    // native incarnation remains writable while canonical current. The caller
    // has already validated that incarnation. Frozen nodes have no graph edge.
    if value.kind == EntryKind::File && !value.present && value.entry_id.is_some() {
        Ok(())
    } else {
        Err(CatalogError::NotFound)
    }
}

impl CatalogStore {
    /// Materialize a bounded, explicit immutable input in one transaction. Each
    /// root has a distinct native identity; its logical boundary UUID is stable.
    /// Capacity is permanent and bounded. This API does not retain arbitrary old trees.
    pub async fn prepare_generation(
        &self,
        input: &FrozenGeneration,
    ) -> CatalogResult<GenerationRootRef> {
        sql::uuid(&input.mount_id)?;
        sql::uuid(&input.boundary_id)?;
        sql::uuid(&input.generation_id)?;
        if names::normalize_name(&input.name)? != input.name
            || input.boundary_id == input.generation_id
        {
            return Err(CatalogError::Invalid);
        }
        if input.nodes.len() > MAX_GENERATION_NODES {
            return Err(CatalogError::Capacity);
        }
        let mut ids = BTreeSet::from([input.generation_id.clone(), input.boundary_id.clone()]);
        let mut names = BTreeSet::new();
        for (index, node) in input.nodes.iter().enumerate() {
            sql::uuid(&node.id)?;
            if node.parent as usize > index
                || names::normalize_name(&node.name)? != node.name
                || !ids.insert(node.id.clone())
                || !names.insert((node.parent, node.name.clone()))
            {
                return Err(CatalogError::Invalid);
            }
            if node.parent > 0
                && !matches!(
                    input.nodes[node.parent as usize - 1].kind,
                    FrozenNodeKind::Directory
                )
            {
                return Err(CatalogError::NotDirectory);
            }
        }
        let tx = self.begin().await?;
        let result = async {
            let mount = sql::mount(&tx, &input.mount_id).await?;
            let parent = sql::entry(&tx, &input.mount_id, input.parent).await?;
            writable(&parent)?;
            let ancestors = graph::ancestors(&tx, &input.mount_id, input.parent).await?;
            if generation::Entity::find_by_id((input.mount_id.clone(), input.generation_id.clone()))
                .one(&tx)
                .await?
                .is_some()
            {
                // Use generation_root for reopen; never silently accept changed frozen input.
                return Err(CatalogError::AlreadyExists);
            }
            // Frozen object IDs must not alias mutable catalog or graph objects.
            // The stable boundary itself is intentionally shared by generations.
            ids.remove(&input.boundary_id);
            if entry::Entity::find()
                .filter(entry::Column::MountId.eq(&input.mount_id))
                .filter(entry::Column::CanonicalItemId.is_in(ids.iter().cloned()))
                .one(&tx)
                .await?
                .is_some()
            {
                return Err(CatalogError::Conflict);
            }
            let query = Query::select()
                .expr(Expr::val(1))
                .from(Alias::new("weft_item"))
                .and_where(
                    sql::col("weft_item", "space_id").eq(sql::item_space(&sql::space(&mount))),
                )
                .and_where(
                    sql::col("weft_item", "item_id").is_in(
                        ids.iter()
                            .map(|id| sql::uuid_bytes(id))
                            .collect::<CatalogResult<Vec<_>>>()?,
                    ),
                )
                .limit(1)
                .to_owned();
            if tx.query_one(&query).await?.is_some() {
                return Err(CatalogError::Conflict);
            }
            if generation::Entity::find()
                .filter(generation::Column::MountId.eq(&input.mount_id))
                .count(&tx)
                .await?
                >= MAX_GENERATIONS
            {
                return Err(CatalogError::Capacity);
            }
            if mount.max_realized_entries - mount.realized_entries < input.nodes.len() as i64 + 1 {
                return Err(CatalogError::Capacity);
            }
            let root_name = format!("{PREFIX}{}", input.generation_id);
            if sql::named(&tx, &input.mount_id, input.parent, &root_name)
                .await?
                .is_some()
            {
                return Err(CatalogError::Conflict);
            }
            let root = catalog::put(
                &tx,
                &input.mount_id,
                None,
                &DesiredEntry {
                    parent: input.parent,
                    entry_id: input.generation_id.clone(),
                    canonical_item_id: input.generation_id.clone(),
                    name: root_name,
                    kind: EntryKind::Directory,
                    file: None,
                    link_target: None,
                },
                false,
            )
            .await?;
            let mut entries = vec![root.clone()];
            let mut depths = vec![0usize];
            for node in &input.nodes {
                let depth = depths[node.parent as usize] + 1;
                if ancestors.len() + depth + 1 >= crate::MAX_DEPTH {
                    return Err(CatalogError::Capacity);
                }
                let (kind, file) = match &node.kind {
                    FrozenNodeKind::Directory => (EntryKind::Directory, None),
                    FrozenNodeKind::File(file) => (EntryKind::File, Some(file.clone())),
                };
                let value = catalog::put(
                    &tx,
                    &input.mount_id,
                    None,
                    &DesiredEntry {
                        parent: entries[node.parent as usize].occurrence_id,
                        entry_id: node.id.clone(),
                        canonical_item_id: node.id.clone(),
                        name: node.name.clone(),
                        kind,
                        file,
                        link_target: None,
                    },
                    false,
                )
                .await?;
                depths.push(depth);
                entries.push(value);
            }
            // All allocations belong to this transaction and this frozen input.
            entry::Entity::update_many()
                .col_expr(
                    entry::Column::GenerationId,
                    Expr::val(input.generation_id.clone()),
                )
                .filter(entry::Column::MountId.eq(&input.mount_id))
                .filter(entry::Column::OccurrenceId.gte(sql::number(root.occurrence_id.0)?))
                .filter(entry::Column::OccurrenceId.lte(sql::number(
                    entries.last().ok_or(CatalogError::Schema)?.occurrence_id.0,
                )?))
                .exec(&tx)
                .await?;
            let row = generation::Model {
                mount_id: input.mount_id.clone(),
                boundary_id: input.boundary_id.clone(),
                generation_id: input.generation_id.clone(),
                root: sql::number(root.occurrence_id.0)?,
                parent: sql::number(input.parent.0)?,
                name: input.name.clone(),
                nodes: input.nodes.len() as i64,
            };
            generation::Entity::insert(row.clone().into_active_model())
                .exec(&tx)
                .await?;
            root_ref(&tx, row).await
        }
        .await;
        sql::finish(tx, result).await
    }

    pub async fn generation_root(&self, mount: &str, id: &str) -> CatalogResult<GenerationRootRef> {
        let db = self.read_connection()?;
        let row = generation::Entity::find_by_id((mount.to_owned(), id.to_owned()))
            .one(db)
            .await?
            .ok_or(CatalogError::NotFound)?;
        root_ref(db, row).await
    }

    pub async fn prepare_generation_switch(
        &self,
        request: &GenerationSwitch,
    ) -> CatalogResult<GenerationPublication> {
        sql::uuid(&request.operation_id)?;
        let mount_id = &request.next.mount_id;
        let tx = self.begin().await?;
        let result = async {
            if let Some(old) = generation_publication::Entity::find_by_id((
                mount_id.clone(),
                request.operation_id.clone(),
            ))
            .one(&tx)
            .await?
            {
                let value: GenerationPublication = sql::decode(&old.state)?;
                return if value.request == *request {
                    Ok(value)
                } else {
                    Err(CatalogError::Conflict)
                };
            }
            let row = generation::Entity::find_by_id((
                mount_id.clone(),
                request.next.generation_id.clone(),
            ))
            .one(&tx)
            .await?
            .ok_or(CatalogError::NotFound)?;
            if root_ref(&tx, row).await? != request.next {
                return Err(CatalogError::Conflict);
            }
            let next_derived = crate::entities::derived::Entity::find_by_id((
                mount_id.clone(),
                request.next.generation_id.clone(),
            ))
            .one(&tx)
            .await?;
            if let Some(derived) = &next_derived
                && derived.phase != "ready"
            {
                return Err(CatalogError::Conflict);
            }
            if generation_publication::Entity::find()
                .filter(generation_publication::Column::MountId.eq(mount_id))
                .filter(generation_publication::Column::BoundaryId.eq(&request.next.boundary_id))
                .filter(generation_publication::Column::Phase.ne("settled"))
                .one(&tx)
                .await?
                .is_some()
            {
                return Err(CatalogError::Conflict);
            }
            let previous =
                sql::named(&tx, mount_id, request.next.parent, &request.next.name).await?;
            if previous.as_ref().is_some_and(|row| {
                row.kind != DIRECTORY || row.entry_id.as_ref() != Some(&request.next.boundary_id)
            }) {
                return Err(CatalogError::Conflict);
            }
            let previous = previous.as_ref().map(sql::snapshot).transpose()?;
            if next_derived.is_none()
                && let Some(previous) = &previous
                && crate::entities::derived::Entity::find_by_id((
                    mount_id.clone(),
                    previous.canonical_item_id.clone(),
                ))
                .one(&tx)
                .await?
                .is_some()
            {
                // Frozen capability inputs cannot replace a retained
                // production owner without its retirement protocol.
                return Err(CatalogError::Unsupported);
            }
            if previous.as_ref().map(Entry::stamp) != request.expected {
                return Err(CatalogError::Conflict);
            }
            let mount = sql::mount(&tx, mount_id).await?;
            // Reject a currently unseen authoritative graph occupant too.
            let parent = sql::entry(&tx, mount_id, request.next.parent).await?;
            if !graph::lookup(&tx, &mount, &parent, &request.next.name)
                .await?
                .is_empty()
            {
                return Err(CatalogError::Conflict);
            }
            let intent = PublicationIntent {
                operation_id: request.operation_id.clone(),
                mount_id: mount_id.clone(),
                cursor: graph::cursor(&tx, &sql::space(&mount)).await?,
                change: PublicationChange::Put {
                    expected: None,
                    replace: request.expected,
                    desired: DesiredEntry {
                        parent: request.next.parent,
                        entry_id: request.next.boundary_id.clone(),
                        canonical_item_id: request.next.generation_id.clone(),
                        name: request.next.name.clone(),
                        kind: EntryKind::GenerationLink,
                        file: None,
                        link_target: Some(request.next.root.name.clone()),
                    },
                },
            };
            let derived_plan = next_derived
                .as_ref()
                .map(crate::derived::plan_identity)
                .transpose()?;
            let value = GenerationPublication {
                request: request.clone(),
                derived_plan,
                previous,
                intent,
                phase: GenerationPublicationPhase::Prepared,
                issued: None,
                receipt: None,
                settled_session: None,
                recovered: false,
                callback_transaction_ns: None,
                execution: None,
                settled_ns: None,
            };
            generation_publication::Entity::insert(generation_publication::ActiveModel {
                mount_id: Set(mount_id.clone()),
                operation_id: Set(request.operation_id.clone()),
                boundary_id: Set(request.next.boundary_id.clone()),
                generation_id: Set(request.next.generation_id.clone()),
                phase: Set("prepared".into()),
                state: Set(sql::encode(&value)?),
            })
            .exec(&tx)
            .await?;
            staging::prepare_in_transaction(&tx, &value.intent).await?;
            Ok(value)
        }
        .await;
        sql::finish(tx, result).await
    }

    pub async fn generation_publication(
        &self,
        mount: &str,
        operation: &str,
    ) -> CatalogResult<GenerationPublication> {
        load(self.read_connection()?, mount, operation).await
    }

    /// Persist the ticket before issuing rename. A callback must match it exactly.
    pub async fn generation_issued(
        &self,
        mount: &str,
        operation: &str,
        step: &GenerationStep,
    ) -> CatalogResult<()> {
        sql::uuid(&step.session_id)?;
        if step.step == 0 || !matches!(step.callback, PublicationCallback::Rename { .. }) {
            return Err(CatalogError::Invalid);
        }
        let tx = self.begin().await?;
        let result = async {
            let mut value = load(&tx, mount, operation).await?;
            if !matches!(
                value.phase,
                GenerationPublicationPhase::Prepared | GenerationPublicationPhase::Issued
            ) {
                return Err(CatalogError::Conflict);
            }
            value.phase = GenerationPublicationPhase::Issued;
            value.issued = Some(step.clone());
            save(&tx, &value).await
        }
        .await;
        sql::finish(tx, result).await
    }

    /// Publisher-only: the owned executor has joined every reply and verified
    /// the public directory inode and absence of the private staging name.
    pub async fn settle_generation(
        &self,
        mount: &str,
        operation: &str,
        session: &str,
        step: u64,
    ) -> CatalogResult<GenerationPublication> {
        sql::uuid(session)?;
        let tx = self.begin().await?;
        let result = async {
            let mut value = load(&tx, mount, operation).await?;
            if value.phase == GenerationPublicationPhase::Settled {
                return Ok(value);
            }
            if value.phase != GenerationPublicationPhase::Installed {
                return Err(CatalogError::Conflict);
            }
            let issued = value.issued.as_ref().ok_or(CatalogError::Schema)?;
            let stage = crate::entities::stage::Entity::find_by_id((
                mount.to_owned(),
                operation.to_owned(),
            ))
            .one(&tx)
            .await?
            .ok_or(CatalogError::Schema)?;
            if stage.phase != "applied" || stage.active {
                return Err(CatalogError::Conflict);
            }
            let parked = matches!((&issued.callback, &value.previous),
                (PublicationCallback::Rename { file_id, native_incarnation, .. }, Some(old))
                    if *file_id == old.file_id && *native_incarnation == old.native_incarnation);
            let last_step = issued
                .step
                .checked_add(u64::from(parked))
                .ok_or(CatalogError::Capacity)?;
            if issued.session_id == session && last_step != step {
                return Err(CatalogError::Conflict);
            }
            if issued.session_id == session
                && value
                    .execution
                    .as_ref()
                    .is_none_or(|e| e.step != issued.step || e.session_id != session)
            {
                return Err(CatalogError::Conflict);
            }
            value.recovered = issued.session_id != session;
            value.settled_ns = Some(now_ns()?);
            value.phase = GenerationPublicationPhase::Settled;
            value.settled_session = Some(session.into());
            crate::derived::settled(&tx, &value).await?;
            save(&tx, &value).await?;
            Ok(value)
        }
        .await;
        sql::finish(tx, result).await
    }

    /// Admission stamp for one callback. A held lease may finish reading its
    /// immutable tree; the next callback must recheck this current activation.
    pub async fn directory_generation(
        &self,
        mount: &str,
        id: OccurrenceId,
    ) -> CatalogResult<String> {
        let tx = self.attribute_read_snapshot().await?;
        let result = directory_generation(&tx, mount, id).await;
        sql::finish(tx, result).await
    }
}

impl CatalogStore {
    /// Enumerate only unsettled group headers, including Installed after a lost
    /// observer. Reopen must verify/settle forward, never revert that visible link.
    pub async fn pending_generations(
        &self,
        mount: &str,
    ) -> CatalogResult<Vec<GenerationPublication>> {
        generation_publication::Entity::find()
            .filter(generation_publication::Column::MountId.eq(mount))
            .filter(generation_publication::Column::Phase.ne("settled"))
            .order_by_asc(generation_publication::Column::OperationId)
            .limit(crate::MAX_PAGE as u64)
            .all(self.read_connection()?)
            .await?
            .iter()
            .map(|row| sql::decode(&row.state))
            .collect()
    }

    pub async fn generation_executed(
        &self,
        mount: &str,
        operation: &str,
        execution: &GenerationExecution,
    ) -> CatalogResult<()> {
        let tx = self.begin().await?;
        let result = async {
            let mut value = load(&tx, mount, operation).await?;
            let issued = value.issued.as_ref().ok_or(CatalogError::Conflict)?;
            if value.phase != GenerationPublicationPhase::Installed
                || issued.session_id != execution.session_id
                || issued.step != execution.step
            {
                return Err(CatalogError::Conflict);
            }
            value.execution = Some(execution.clone());
            save(&tx, &value).await
        }
        .await;
        sql::finish(tx, result).await
    }
}

pub(crate) async fn directory_generation(
    tx: &DatabaseTransaction,
    mount: &str,
    id: OccurrenceId,
) -> CatalogResult<String> {
    if let Some((row, header)) = crate::derived::read::resolve_inode(tx, mount, id).await? {
        if row.native.entry.kind != 1 {
            return Err(CatalogError::NotDirectory);
        }
        return header.activation(tx, mount, None).await;
    }
    if let Some(header) = crate::derived::read::public_header(tx, mount, id).await? {
        return header.activation(tx, mount, None).await;
    }
    let row = sql::entry(tx, mount, id).await?;
    row_generation(tx, mount, &row).await
}

pub(crate) async fn row_generation(
    tx: &DatabaseTransaction,
    mount: &str,
    row: &entry::Model,
) -> CatalogResult<String> {
    if !matches!(
        row.kind.as_str(),
        "directory" | DIRECTORY | frozen::DIRECTORY
    ) || row.reserved
    {
        return Err(CatalogError::NotDirectory);
    }
    if row.kind == DIRECTORY && row.bound_entry_id.is_none() && row.live_name.is_some() {
        // The new materialized slot is empty. A parked old inode has a durable
        // receipt and needs an existing native hold to reopen its old view.
        if installed_activation(tx, mount, row).await?.is_some() {
            return Err(CatalogError::StaleDirectory);
        }
        return Ok(String::new());
    }
    let public_root = match row.kind.as_str() {
        DIRECTORY => Some(row.occurrence_id),
        frozen::DIRECTORY => Some(frozen::root(tx, mount, row).await?.occurrence_id),
        _ => None,
    };
    let Some(generation_id) = &row.generation_id else {
        return Ok(String::new());
    };
    let root = generation::Entity::find_by_id((mount.to_owned(), generation_id.clone()))
        .one(tx)
        .await?
        .ok_or(CatalogError::StaleDirectory)?;
    let current = sql::named(tx, mount, OccurrenceId(root.parent as u64), &root.name)
        .await?
        .ok_or(CatalogError::StaleDirectory)?;
    if current.kind != DIRECTORY
        || current.canonical_item_id != *generation_id
        || public_root.is_some_and(|root| root != current.occurrence_id)
    {
        return Err(CatalogError::StaleDirectory);
    }
    if generation_publication::Entity::find()
        .filter(generation_publication::Column::MountId.eq(mount))
        .filter(generation_publication::Column::BoundaryId.eq(&root.boundary_id))
        .filter(generation_publication::Column::Phase.is_in(["issued", "installed"]))
        .one(tx)
        .await?
        .is_some()
    {
        return Err(CatalogError::StaleDirectory);
    }
    Ok(current.occurrence_id.to_string())
}

/// Public identity and storage identity intentionally differ. A new activation
/// gets its own inode. Immutable membership stays keyed to the generation's private root.
pub(crate) async fn contents(
    db: &impl ConnectionTrait,
    mount: &str,
    row: &entry::Model,
    activation: Option<&str>,
) -> CatalogResult<OccurrenceId> {
    let id = OccurrenceId(row.occurrence_id as u64);
    if !row.reserved && row.kind == frozen::DIRECTORY {
        return frozen::contents(db, mount, row, activation).await;
    }
    if row.reserved || !matches!(row.kind.as_str(), DIRECTORY | "directory") {
        return Err(CatalogError::NotDirectory);
    }
    if row.kind != DIRECTORY {
        return Ok(id);
    }
    let exact = row.occurrence_id.to_string();
    if activation.is_some_and(|token| !token.is_empty() && token != exact) {
        return Err(CatalogError::StaleDirectory);
    }
    if row.bound_entry_id.is_none() && activation != Some(exact.as_str()) {
        return if row.live_name.is_some() {
            Ok(id)
        } else {
            Err(CatalogError::StaleDirectory)
        };
    }
    let root = generation::Entity::find_by_id((mount.to_owned(), row.canonical_item_id.clone()))
        .one(db)
        .await?
        .ok_or(CatalogError::StaleDirectory)?;
    if Some(&root.boundary_id) != row.entry_id.as_ref() || root.parent != row.parent {
        return Err(CatalogError::Schema);
    }
    Ok(OccurrenceId(root.root as u64))
}

pub(crate) async fn installed_activation(
    tx: &DatabaseTransaction,
    mount: &str,
    row: &entry::Model,
) -> CatalogResult<Option<String>> {
    use sea_orm::{DbBackend, Statement};
    let Some(gen_id) = &row.generation_id else {
        return Ok(None);
    };
    if row.reserved {
        return Err(CatalogError::NotDirectory);
    }
    let exact = match row.kind.as_str() {
        DIRECTORY => Some(row.occurrence_id),
        frozen::DIRECTORY => Some(frozen::root(tx, mount, row).await?.occurrence_id),
        // A derived generation can settle only once (ready -> current ->
        // retiring). Its original native member is already activation-specific.
        "directory" if row.bound_entry_id.is_none() => None,
        // Private immutable input occurrences were never issued as public
        // frozen directory entries. A held native item cannot prove which
        // activation published those bytes.
        "directory" => return Ok(None),
        _ => return Err(CatalogError::NotDirectory),
    };
    let result = tx
        .query_one_raw(Statement::from_sql_and_values(
            DbBackend::Sqlite,
            "SELECT s.occurrence_id FROM weft_mount_generation_publication p
          JOIN weft_mount_stage s ON s.mount_id=p.mount_id AND s.operation_id=p.operation_id
         WHERE p.mount_id=?1 AND p.generation_id=?2 AND p.phase IN ('installed','settled')
           AND s.occurrence_id=json_extract(p.state, '$.receipt.occurrence_id')
           AND (?3 IS NULL OR s.occurrence_id=?3)
         GROUP BY p.mount_id,p.generation_id HAVING COUNT(*)=1",
            [mount.into(), gen_id.as_str().into(), exact.into()],
        ))
        .await?;
    result
        .map(|r| Ok(r.try_get::<i64>("", "occurrence_id")?.to_string()))
        .transpose()
}

impl CatalogStore {
    /// Host-only admission for an exact native directory that the same session
    /// still holds. A temporary which never installed has no publication proof.
    pub async fn held_directory_generation(
        &self,
        mount: &str,
        id: OccurrenceId,
    ) -> CatalogResult<Option<String>> {
        let tx = self.attribute_read_snapshot().await?;
        let result = async {
            if let Some((row, header)) = crate::derived::read::resolve_inode(&tx, mount, id).await?
            {
                if row.native.entry.kind != 1 {
                    return Err(CatalogError::NotDirectory);
                }
                return header.held_activation();
            }
            if let Some(header) = crate::derived::read::public_header(&tx, mount, id).await? {
                return header.held_activation();
            }
            let row = sql::entry(&tx, mount, id).await?;
            installed_activation(&tx, mount, &row).await
        }
        .await;
        sql::finish(tx, result).await
    }

    /// Resolve retained native occurrences in bounded sets. No count, path
    /// string or graph lookup proves that an OS client holds a generation.
    pub async fn held_derived_inputs(
        &self,
        mount: &str,
        ids: &[OccurrenceId],
    ) -> CatalogResult<BTreeSet<String>> {
        Ok(self
            .held_derived_witnesses(mount, ids)
            .await?
            .into_keys()
            .collect())
    }

    /// A positive witness can defer reclamation while it remains retained.
    /// Its absence never proves that other references have drained.
    pub async fn held_derived_witnesses(
        &self,
        mount: &str,
        ids: &[OccurrenceId],
    ) -> CatalogResult<BTreeMap<String, OccurrenceId>> {
        use crate::entities::{derived, vfs_entry};
        use derived::Column as D;
        use vfs_entry::Column as V;

        let db = self.read_connection()?;
        let mut generations = BTreeMap::new();
        for chunk in ids.chunks(crate::MAX_PAGE as usize) {
            let mut raw_ids = Vec::new();
            let mut shared_by_ordinal: BTreeMap<i64, OccurrenceId> = BTreeMap::new();
            for &id in chunk {
                if let Some((ordinal, _)) = crate::derived::shared::decode_shared_occurrence(id) {
                    shared_by_ordinal.insert(ordinal, id);
                } else {
                    raw_ids.push(sql::number(id.0)?);
                }
            }
            if !shared_by_ordinal.is_empty() {
                let ordinals: Vec<i64> = shared_by_ordinal.keys().copied().collect();
                let rows: Vec<(String, i64)> = derived::Entity::find()
                    .select_only()
                    .columns([D::GenerationId, D::GenOrdinal])
                    .filter(D::MountId.eq(mount))
                    .filter(D::GenOrdinal.is_in(ordinals))
                    .into_tuple()
                    .all(db)
                    .await?;
                for (gen_id, ordinal) in rows {
                    if let Some(&witness) = shared_by_ordinal.get(&ordinal) {
                        generations.insert(gen_id, witness);
                    }
                }
            }
            if raw_ids.is_empty() {
                continue;
            }
            // Drive SQLite from the bounded inode list, through the mount/inode
            // primary key, then resolve the matching generation exactly once.
            let query = Query::select()
                .column(D::GenerationId.as_column_ref())
                .column(V::ChildInode.as_column_ref())
                .from_values(raw_ids.iter().copied(), "held")
                .cross_join(vfs_entry::Entity)
                .cross_join(derived::Entity)
                .and_where(Expr::col(V::MountId.as_column_ref()).eq(mount))
                .and_where(Expr::col(V::ChildInode.as_column_ref()).eq(sql::col("held", "column1")))
                .and_where(Expr::col(D::MountId.as_column_ref()).eq(mount))
                .and_where(
                    Expr::col(D::GenSeq.as_column_ref())
                        .eq(Expr::col(V::GenerationSequence.as_column_ref())),
                )
                .to_owned();
            for row in db.query_all(&query).await? {
                let inode: i64 = row.try_get_by_index(1)?;
                generations.insert(row.try_get_by_index(0)?, OccurrenceId(inode as u64));
            }
            let rows: Vec<(String, i64)> = entry::Entity::find()
                .select_only()
                .columns([entry::Column::GenerationId, entry::Column::OccurrenceId])
                .filter(entry::Column::MountId.eq(mount))
                .filter(entry::Column::OccurrenceId.is_in(raw_ids))
                .filter(entry::Column::Kind.is_in(["directory", DIRECTORY, frozen::DIRECTORY]))
                .filter(entry::Column::GenerationId.is_not_null())
                .into_tuple()
                .all(db)
                .await?;
            for (id, inode) in rows {
                generations.insert(id, OccurrenceId(inode as u64));
            }
        }
        Ok(generations)
    }
}

impl CatalogStore {
    /// Bounded startup pin discovery. These are frozen local objects, not a scan
    /// of the live graph or every possible derived path.
    pub async fn generation_files(
        &self,
        mount: &str,
        after: OccurrenceId,
    ) -> CatalogResult<Vec<Entry>> {
        entry::Entity::find()
            .filter(entry::Column::MountId.eq(mount))
            .filter(entry::Column::GenerationId.is_not_null())
            .filter(entry::Column::Kind.eq("file"))
            .filter(
                Expr::col(entry::Column::GenerationId).in_subquery(
                    Query::select()
                        .column(generation::Column::GenerationId)
                        .from(generation::Entity)
                        .and_where(Expr::col(generation::Column::MountId).eq(mount))
                        .to_owned(),
                ),
            )
            .filter(
                Expr::col(entry::Column::GenerationId).not_in_subquery(
                    Query::select()
                        .column(crate::entities::derived::Column::GenerationId)
                        .from(crate::entities::derived::Entity)
                        .and_where(Expr::col(crate::entities::derived::Column::MountId).eq(mount))
                        .to_owned(),
                ),
            )
            .filter(entry::Column::OccurrenceId.gt(sql::number(after.0)?))
            .order_by_asc(entry::Column::OccurrenceId)
            .limit(crate::MAX_PAGE as u64)
            .all(self.read_connection()?)
            .await?
            .iter()
            .map(sql::snapshot)
            .collect()
    }
}
