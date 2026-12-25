//! Bounded projection differences attached to the committed Item change sequence.
use super::{
    entities::{edge, item, operation, space},
    persistence, physical_keys, queries, *,
};
use crate::{Store, repository::db};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait, QueryFilter, QueryOrder,
    QuerySelect,
    sea_query::{Alias, Expr, ExprTrait, Func, Query, WithClause},
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

mod pages;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod read_tests;
pub(super) use pages::CommitSummary;
pub(crate) use pages::check_paged_summaries;

pub const MAX_CHANGE_SUMMARY_IDS: usize = 256;
pub const MAX_CHANGE_SUMMARY_NAMES: usize = 256;
pub const MAX_CHANGE_SUMMARY_BYTES: usize = 16 * 1024;
const MAX_CHANGE_SUMMARY_BATCHES: u64 = 256;
// One extra row detects overflow when 32 commits exactly fill the page.
const SQLITE_SUMMARY_PREFIX: u64 = 32 + 1;

/// Edges added since the retained input. A changed or removed existing edge always
/// invalidates an addition-only proof, including moves that leave the old parent.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct AddedItemRelation {
    pub relation: String,
    pub parent: String,
    pub child: String,
}

fn default_true() -> bool {
    true
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemChangeSummary {
    pub definitions_changed: bool,
    pub items_overflow: bool,
    pub edges_overflow: bool,
    pub sets_overflow: bool,
    pub touched_types: BTreeSet<String>,
    pub membership_types: BTreeSet<String>,
    /// Types removed from an existing item (present in old types, absent in new
    /// types). Exact only when `removed_membership_types_unknown` is `false`.
    #[serde(default)]
    pub removed_membership_types: BTreeSet<String>,
    /// True when `removed_membership_types` was not recorded (such as pre-existing
    /// summaries deserialized without this field), so consumers must fall back
    /// conservatively to `membership_types`.
    #[serde(default = "default_true")]
    pub removed_membership_types_unknown: bool,
    pub untyped_membership: bool,
    /// True when `membership_item_ids` may include an item creation, deletion,
    /// revival, `kind` change, or typed/untyped transition. When `false`,
    /// every entry in `membership_item_ids` only added or removed types listed
    /// in `membership_types` on an existing item with unchanged `alive`,
    /// `kind`, and typedness. Defaults to `true` when deserializing pre-existing
    /// summaries that omitted this field so older rows fail closed.
    #[serde(default = "default_true")]
    pub lifecycle_membership: bool,
    pub title_types: BTreeSet<String>,
    pub untyped_titles: bool,
    /// Changed top-level keys, including changes to nested values.
    pub properties: BTreeSet<String>,
    /// All changed object paths. Arrays are compared as values at their paths.
    pub property_paths: BTreeSet<Vec<String>>,
    pub relations: BTreeSet<String>,
    pub files_changed: bool,
    pub touched_item_ids: BTreeSet<String>,
    pub created_item_ids: BTreeSet<String>,
    pub membership_item_ids: BTreeSet<String>,
    pub title_item_ids: BTreeSet<String>,
    pub untyped_item_ids: BTreeSet<String>,
    pub file_item_ids: BTreeSet<String>,
    pub edge_endpoint_ids: BTreeSet<String>,
    pub existing_edges_changed: bool,
    /// True when an existing edge's `parent_id` changed in place (for example
    /// `MoveEdge`), so its previous parent can no longer be recovered from
    /// retained edge rows. Defaults to `true` when deserializing pre-existing
    /// summaries that omitted this field so older rows fail closed.
    #[serde(default = "default_true")]
    pub edge_reparented: bool,
    pub added_edges: BTreeSet<AddedItemRelation>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ItemChangeDelta {
    Unchanged,
    EpochChanged,
    Overflow,
    Summary(Box<ItemChangeSummary>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ItemChangeSummaryPage {
    pub through: ItemReadVersion,
    pub summary: Box<ItemChangeSummary>,
}

fn add<T: Ord>(set: &mut BTreeSet<T>, value: T, bound: usize, overflow: &mut bool) {
    if set.len() < bound {
        set.insert(value);
    } else if !set.contains(&value) {
        *overflow = true;
    }
}

impl ItemChangeSummary {
    fn property_diff(
        &mut self,
        path: &mut Vec<String>,
        old: Option<&serde_json::Value>,
        new: Option<&serde_json::Value>,
    ) {
        if self.sets_overflow || old == new {
            return;
        }
        add(
            &mut self.property_paths,
            path.clone(),
            MAX_CHANGE_SUMMARY_NAMES,
            &mut self.sets_overflow,
        );
        let left = old.and_then(serde_json::Value::as_object);
        let right = new.and_then(serde_json::Value::as_object);
        for key in left.into_iter().flat_map(|m| m.keys()).chain(
            right
                .into_iter()
                .flat_map(|m| m.keys())
                .filter(|k| left.is_none_or(|m| !m.contains_key(*k))),
        ) {
            if self.sets_overflow {
                break;
            }
            path.push(key.clone());
            self.property_diff(
                path,
                left.and_then(|m| m.get(key)),
                right.and_then(|m| m.get(key)),
            );
            path.pop();
        }
    }

    fn record_properties(&mut self, old: Option<&str>, new: &ItemProperties) -> ItemResult<()> {
        if self.sets_overflow {
            return Ok(());
        }
        let old: ItemProperties = old
            .map(serde_json::from_str)
            .transpose()
            .map_err(|_| ItemError::Schema)?
            .unwrap_or_default();
        for key in old
            .keys()
            .chain(new.keys().filter(|k| !old.contains_key(*k)))
        {
            if self.sets_overflow {
                break;
            }
            if old.get(key) != new.get(key) {
                add(
                    &mut self.properties,
                    key.clone(),
                    MAX_CHANGE_SUMMARY_NAMES,
                    &mut self.sets_overflow,
                );
                self.property_diff(&mut vec![key.clone()], old.get(key), new.get(key));
            }
        }
        Ok(())
    }

    pub(super) fn record_item(
        &mut self,
        old: Option<&item::Model>,
        new: &Item,
        definitions_changed: bool,
    ) -> ItemResult<()> {
        self.definitions_changed |= definitions_changed;
        let item = &new.summary;
        let id = &item.id;
        let old_types: Vec<String> = old
            .map(|r| serde_json::from_str(&r.types))
            .transpose()
            .map_err(|_| ItemError::Schema)?
            .unwrap_or_default();
        let untyped = item.types.is_empty() || old.is_some() && old_types.is_empty();
        add(
            &mut self.touched_item_ids,
            id.clone(),
            MAX_CHANGE_SUMMARY_IDS,
            &mut self.items_overflow,
        );
        if self.items_overflow {
            return Ok(());
        }
        for ty in old_types.iter().chain(&item.types) {
            add(
                &mut self.touched_types,
                ty.clone(),
                MAX_CHANGE_SUMMARY_NAMES,
                &mut self.sets_overflow,
            );
        }
        if untyped {
            self.untyped_item_ids.insert(id.clone());
        }
        if old.is_none() {
            self.created_item_ids.insert(id.clone());
        }
        let lifecycle_changed =
            old.is_none_or(|r| r.alive != item.alive || r.kind != crdt::kind_name(item.kind));
        let untyped_changed = old.is_some() && (old_types.is_empty() != item.types.is_empty());
        let old_type_set: BTreeSet<&str> = old_types.iter().map(String::as_str).collect();
        let new_type_set: BTreeSet<&str> = item.types.iter().map(String::as_str).collect();
        if lifecycle_changed || old_type_set != new_type_set {
            self.membership_item_ids.insert(id.clone());
            if old.is_some() {
                for ty in old_type_set.difference(&new_type_set) {
                    add(
                        &mut self.removed_membership_types,
                        (*ty).to_owned(),
                        MAX_CHANGE_SUMMARY_NAMES,
                        &mut self.sets_overflow,
                    );
                }
            }
            if lifecycle_changed || untyped_changed {
                self.lifecycle_membership = true;
                self.untyped_membership |= untyped;
                for ty in old_type_set.iter().chain(&new_type_set) {
                    add(
                        &mut self.membership_types,
                        (*ty).to_owned(),
                        MAX_CHANGE_SUMMARY_NAMES,
                        &mut self.sets_overflow,
                    );
                }
            } else {
                for ty in old_type_set.symmetric_difference(&new_type_set) {
                    add(
                        &mut self.membership_types,
                        (*ty).to_owned(),
                        MAX_CHANGE_SUMMARY_NAMES,
                        &mut self.sets_overflow,
                    );
                }
            }
        }
        if old.is_none_or(|r| r.title != item.title) {
            self.title_item_ids.insert(id.clone());
            self.untyped_titles |= untyped;
            for ty in old_types.iter().chain(&item.types) {
                add(
                    &mut self.title_types,
                    ty.clone(),
                    MAX_CHANGE_SUMMARY_NAMES,
                    &mut self.sets_overflow,
                );
            }
        }
        if (item.kind == ItemContentKind::File || old.is_some_and(|r| r.kind == "file"))
            && old.is_none_or(|r| {
                r.kind != crdt::kind_name(item.kind)
                    || r.alive != item.alive
                    || r.file_hash.as_deref() != item.file.as_ref().map(|f| f.hash.as_str())
                    || r.file_size != item.file.as_ref().map(|f| f.size as i64)
                    || r.media_type.as_deref() != item.file.as_ref().map(|f| f.media_type.as_str())
            })
        {
            self.files_changed = true;
            self.file_item_ids.insert(id.clone());
        }
        self.record_properties(old.map(|r| r.properties.as_str()), &new.properties)
    }

    pub(super) fn record_edge(
        &mut self,
        old: Option<&edge::Model>,
        relation: &str,
        parent: &str,
        child: &str,
        properties: &ItemProperties,
    ) -> ItemResult<()> {
        add(
            &mut self.relations,
            relation.into(),
            MAX_CHANGE_SUMMARY_NAMES,
            &mut self.sets_overflow,
        );
        for id in [parent, child] {
            add(
                &mut self.edge_endpoint_ids,
                id.into(),
                MAX_CHANGE_SUMMARY_IDS,
                &mut self.edges_overflow,
            );
        }
        if let Some(row) = old {
            self.existing_edges_changed = true;
            let old_parent = uuid::Uuid::from_slice(&row.parent_id)
                .map_err(|_| ItemError::Schema)?
                .to_string();
            if old_parent != parent {
                self.edge_reparented = true;
            }
            add(
                &mut self.edge_endpoint_ids,
                old_parent,
                MAX_CHANGE_SUMMARY_IDS,
                &mut self.edges_overflow,
            );
        } else {
            add(
                &mut self.added_edges,
                AddedItemRelation {
                    relation: relation.into(),
                    parent: parent.into(),
                    child: child.into(),
                },
                MAX_CHANGE_SUMMARY_IDS,
                &mut self.edges_overflow,
            );
        }
        self.record_properties(old.map(|r| r.properties.as_str()), properties)
    }

    // Check the actual set sizes on read as well as the writer's overflow
    // flags. Complete multi-page unions never go through a single-page API.
    fn exceeds_page(&self) -> bool {
        self.items_overflow
            || self.edges_overflow
            || self.sets_overflow
            || self.touched_item_ids.len() > MAX_CHANGE_SUMMARY_IDS
            || self.created_item_ids.len() > MAX_CHANGE_SUMMARY_IDS
            || self.membership_item_ids.len() > MAX_CHANGE_SUMMARY_IDS
            || self.title_item_ids.len() > MAX_CHANGE_SUMMARY_IDS
            || self.untyped_item_ids.len() > MAX_CHANGE_SUMMARY_IDS
            || self.file_item_ids.len() > MAX_CHANGE_SUMMARY_IDS
            || self.edge_endpoint_ids.len() > MAX_CHANGE_SUMMARY_IDS
            || self.added_edges.len() > MAX_CHANGE_SUMMARY_IDS
            || self.touched_types.len() > MAX_CHANGE_SUMMARY_NAMES
            || self.membership_types.len() > MAX_CHANGE_SUMMARY_NAMES
            || self.removed_membership_types.len() > MAX_CHANGE_SUMMARY_NAMES
            || self.title_types.len() > MAX_CHANGE_SUMMARY_NAMES
            || self.properties.len() > MAX_CHANGE_SUMMARY_NAMES
            || self.property_paths.len() > MAX_CHANGE_SUMMARY_NAMES
            || self.relations.len() > MAX_CHANGE_SUMMARY_NAMES
    }

    // Only called on complete, individual summaries. Any edge edit also
    // records a relation, even when only its properties changed.
    fn existing_item_properties_only(&self) -> bool {
        !self.properties.is_empty()
            && !self.touched_item_ids.is_empty()
            && !self.definitions_changed
            && !self.files_changed
            && self.created_item_ids.is_empty()
            && self.membership_item_ids.is_empty()
            && self.title_item_ids.is_empty()
            && self.relations.is_empty()
            && !self.lifecycle_membership
            && !self.removed_membership_types_unknown
            && !self.edge_reparented
    }

    fn encoded(&self) -> ItemResult<Option<Vec<u8>>> {
        if self.exceeds_page() {
            return Ok(None);
        }
        match transport::bounded_json(self, MAX_CHANGE_SUMMARY_BYTES) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(ItemError::Capacity) => Ok(None),
            Err(error) => Err(error),
        }
    }

    fn merge(&mut self, other: Self) {
        self.definitions_changed |= other.definitions_changed;
        self.removed_membership_types_unknown |= other.removed_membership_types_unknown;
        self.untyped_membership |= other.untyped_membership;
        self.lifecycle_membership |= other.lifecycle_membership;
        self.untyped_titles |= other.untyped_titles;
        self.files_changed |= other.files_changed;
        self.existing_edges_changed |= other.existing_edges_changed;
        self.edge_reparented |= other.edge_reparented;
        self.items_overflow |= other.items_overflow;
        self.edges_overflow |= other.edges_overflow;
        self.sets_overflow |= other.sets_overflow;
        self.touched_item_ids.extend(other.touched_item_ids);
        self.created_item_ids.extend(other.created_item_ids);
        self.membership_item_ids.extend(other.membership_item_ids);
        self.title_item_ids.extend(other.title_item_ids);
        self.untyped_item_ids.extend(other.untyped_item_ids);
        self.file_item_ids.extend(other.file_item_ids);
        self.edge_endpoint_ids.extend(other.edge_endpoint_ids);
        self.added_edges.extend(other.added_edges);
        self.touched_types.extend(other.touched_types);
        self.membership_types.extend(other.membership_types);
        self.removed_membership_types
            .extend(other.removed_membership_types);
        self.title_types.extend(other.title_types);
        self.properties.extend(other.properties);
        self.property_paths.extend(other.property_paths);
        self.relations.extend(other.relations);
    }
}

async fn check_version(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    expected: &ItemReadVersion,
) -> ItemResult<()> {
    crdt::validate_key(key)?;
    let (epoch, head, rebuild) = db!(space::Entity::find_by_id((
        key.app_id.clone(),
        key.workspace_id.clone()
    ))
    .select_only()
    .columns([
        space::Column::Epoch,
        space::Column::ChangeHead,
        space::Column::RebuildRequired
    ])
    .into_tuple::<(String, i64, bool)>()
    .one(tx))?
    .ok_or(ItemError::NotFound)?;
    if rebuild {
        return Err(ItemError::RebuildRequired);
    }
    if u64::try_from(head).ok() != Some(expected.change_head) || epoch != expected.epoch {
        return Err(ItemError::StaleVersion);
    }
    Ok(())
}

async fn checked_summary_page_tx(
    tx: DatabaseTransaction,
    key: &ItemSpaceKey,
    from: &ItemReadVersion,
    expected: &ItemReadVersion,
    end: u64,
    include_multi: bool,
    properties_relevant: impl Fn(&ItemChangeSummary) -> bool,
) -> ItemResult<Option<ItemChangeSummaryPage>> {
    let result = async {
        check_version(&tx, key, expected).await?;
        if from.epoch != expected.epoch || end < from.change_head || end > expected.change_head {
            return Ok(None);
        }
        let count = std::cmp::min(end - from.change_head, MAX_CHANGE_SUMMARY_BATCHES);
        if count == 0 {
            return Ok(Some(ItemChangeSummaryPage {
                through: from.clone(),
                summary: Box::new(ItemChangeSummary::default()),
            }));
        }
        read_summary_page(&tx, key, from, count, include_multi, properties_relevant).await
    }
    .await;
    queries::finish_read(tx, result).await
}

impl crate::ItemReadHandle {
    pub async fn item_change_summary_page(
        &self,
        key: &ItemSpaceKey,
        from: &ItemReadVersion,
        expected: &ItemReadVersion,
    ) -> ItemResult<Option<ItemChangeSummaryPage>> {
        self.item_change_summary_page_through_filtered(
            key,
            from,
            expected,
            expected.change_head,
            |_| true,
        )
        .await
    }

    pub async fn item_change_summary_page_through_filtered(
        &self,
        key: &ItemSpaceKey,
        from: &ItemReadVersion,
        expected: &ItemReadVersion,
        end: u64,
        properties_relevant: impl Fn(&ItemChangeSummary) -> bool,
    ) -> ItemResult<Option<ItemChangeSummaryPage>> {
        let tx = self.item_query_snapshot().await?;
        checked_summary_page_tx(tx, key, from, expected, end, false, properties_relevant).await
    }

    pub async fn item_change_summary_window_through_filtered(
        &self,
        key: &ItemSpaceKey,
        from: &ItemReadVersion,
        expected: &ItemReadVersion,
        end: u64,
        properties_relevant: impl Fn(&ItemChangeSummary) -> bool,
    ) -> ItemResult<Option<ItemChangeSummaryPage>> {
        let tx = self.item_query_snapshot().await?;
        checked_summary_page_tx(tx, key, from, expected, end, true, properties_relevant).await
    }
}

impl Store {
    /// Check whether a pinned projection can be published after intervening
    /// additions. A missing witness or an edit to an existing record invalidates
    /// that projection. Use the caller's publication transaction.
    pub async fn item_can_publish_pinned(
        tx: &DatabaseTransaction,
        key: &ItemSpaceKey,
        from: &ItemReadVersion,
        live: &ItemReadVersion,
    ) -> ItemResult<bool> {
        if from == live {
            return Ok(true);
        }
        if from.epoch != live.epoch || from.change_head >= live.change_head {
            return Ok(false);
        }
        let count = live.change_head - from.change_head;
        if count > MAX_CHANGE_SUMMARY_BATCHES {
            return Ok(false);
        }
        let rows = summary_rows(tx, key, from.change_head, count, MAX_CHANGE_SUMMARY_BYTES).await?;
        if rows.len() as u64 != count {
            return Ok(false);
        }
        let mut budget = MAX_ITEM_PAGE_BYTES;
        for (offset, (sequence, bytes)) in rows.into_iter().enumerate() {
            let Some(bytes) = bytes else {
                return Ok(false);
            };
            if sequence as u64 != from.change_head + offset as u64 + 1 {
                return Ok(false);
            }
            let bytes = load_commit(tx, key, sequence, bytes).await?;
            let Some(remaining) = budget.checked_sub(bytes.len()) else {
                return Ok(false);
            };
            budget = remaining;
            let Some(change) = pages::decode(&bytes)? else {
                return Ok(false);
            };
            if change.definitions_changed
                || change.existing_edges_changed
                || change.touched_item_ids != change.created_item_ids
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub async fn item_change_summary(
        &self,
        key: &ItemSpaceKey,
        from: &ItemReadVersion,
        expected: &ItemReadVersion,
    ) -> ItemResult<ItemChangeDelta> {
        let tx = self.item_query_snapshot().await?;
        let result = async {
            check_version(&tx, key, expected).await?;
            if from == expected {
                return Ok(ItemChangeDelta::Unchanged);
            }
            if from.epoch != expected.epoch || from.change_head > expected.change_head {
                return Ok(ItemChangeDelta::EpochChanged);
            }
            let count = expected.change_head - from.change_head;
            if count > MAX_CHANGE_SUMMARY_BATCHES {
                return Ok(ItemChangeDelta::Overflow);
            }
            Ok(
                match read_summary_page(&tx, key, from, count, false, |_| true).await? {
                    Some(page) if page.through == *expected => {
                        ItemChangeDelta::Summary(page.summary)
                    }
                    _ => ItemChangeDelta::Overflow,
                },
            )
        }
        .await;
        queries::finish_read(tx, result).await
    }

    /// Read a bounded prefix of committed summaries in the checked live snapshot.
    /// Continue from the returned version if it is earlier than `expected`.
    /// Returns `None` if the next summary cannot be used or the epochs differ.
    pub async fn item_change_summary_page(
        &self,
        key: &ItemSpaceKey,
        from: &ItemReadVersion,
        expected: &ItemReadVersion,
    ) -> ItemResult<Option<ItemChangeSummaryPage>> {
        self.item_change_summary_page_through(key, from, expected, expected.change_head)
            .await
    }

    /// Read a bounded committed prefix ending no later than `end`, as seen
    /// at the exact checked `expected` version.
    pub async fn item_change_summary_page_through(
        &self,
        key: &ItemSpaceKey,
        from: &ItemReadVersion,
        expected: &ItemReadVersion,
        end: u64,
    ) -> ItemResult<Option<ItemChangeSummaryPage>> {
        self.item_change_summary_page_through_filtered(key, from, expected, end, |_| true)
            .await
    }

    /// Like `item_change_summary_page_through`, with a relevance check only for
    /// commits that exclusively changed properties on existing Items. Return
    /// false only when the entire commit is irrelevant to the projection.
    /// The unfiltered prefix determines capacity and `through`, even if every
    /// commit is skipped and the returned summary is empty.
    pub async fn item_change_summary_page_through_filtered(
        &self,
        key: &ItemSpaceKey,
        from: &ItemReadVersion,
        expected: &ItemReadVersion,
        end: u64,
        properties_relevant: impl Fn(&ItemChangeSummary) -> bool,
    ) -> ItemResult<Option<ItemChangeSummaryPage>> {
        self.checked_summary_page(key, from, expected, end, false, properties_relevant)
            .await
    }

    /// A checked prefix for consumers that can process a whole multi-page
    /// commit. Such a commit occupies its own window: only after validation
    /// are its pages unioned, filtered once, and acknowledged by `through`.
    /// The union can exceed one page's set limits. Bound subsequent probes
    /// independently, including calls to `item_relations_checked`.
    pub async fn item_change_summary_window_through_filtered(
        &self,
        key: &ItemSpaceKey,
        from: &ItemReadVersion,
        expected: &ItemReadVersion,
        end: u64,
        properties_relevant: impl Fn(&ItemChangeSummary) -> bool,
    ) -> ItemResult<Option<ItemChangeSummaryPage>> {
        self.checked_summary_page(key, from, expected, end, true, properties_relevant)
            .await
    }

    async fn checked_summary_page(
        &self,
        key: &ItemSpaceKey,
        from: &ItemReadVersion,
        expected: &ItemReadVersion,
        end: u64,
        include_multi: bool,
        properties_relevant: impl Fn(&ItemChangeSummary) -> bool,
    ) -> ItemResult<Option<ItemChangeSummaryPage>> {
        let tx = self.item_query_snapshot().await?;
        checked_summary_page_tx(
            tx,
            key,
            from,
            expected,
            end,
            include_multi,
            properties_relevant,
        )
        .await
    }

    /// The version and both indexed directions are returned by a single read
    /// statement, so PostgreSQL and SQLite certify exactly the same snapshot.
    pub async fn item_incident_relations_checked(
        &self,
        key: &ItemSpaceKey,
        expected: &ItemReadVersion,
        item_ids: &[String],
        relations: &[String],
    ) -> ItemResult<bool> {
        self.item_relations_checked(key, expected, item_ids, relations, None)
            .await
    }

    /// A directed probe distinguishes anchors from representation children shared
    /// by other anchors when narrowing the directories to rebuild.
    pub async fn item_relations_checked(
        &self,
        key: &ItemSpaceKey,
        expected: &ItemReadVersion,
        item_ids: &[String],
        relations: &[String],
        direction: Option<ItemRelationDirection>,
    ) -> ItemResult<bool> {
        use super::query_dsl::{cte, field};
        crdt::validate_key(key)?;
        if item_ids.len() > MAX_CHANGE_SUMMARY_IDS || relations.len() > MAX_CHANGE_SUMMARY_NAMES {
            return Err(ItemError::Capacity);
        }
        let bytes = item_ids
            .iter()
            .map(|id| physical_keys::uuid_bytes(id))
            .collect::<ItemResult<Vec<_>>>()?;
        let physical = physical_keys::space_expr(key);
        let ids = Query::select()
            .column(item::Column::LocalId)
            .from(item::Entity)
            .and_where(Expr::col(item::Column::SpaceId).eq(physical.clone()))
            .and_where(item::Column::ItemId.is_in(bytes))
            .to_owned();
        let names = Query::select()
            .column(Alias::new("name_id"))
            .from(Alias::new("weft_item_name"))
            .and_where(Expr::col(Alias::new("space_id")).eq(physical.clone()))
            .and_where(Expr::col(Alias::new("name")).is_in(relations))
            .to_owned();
        let probe = |col| {
            Expr::exists(
                Query::select()
                    .expr(1)
                    .from(edge::Entity)
                    .and_where(Expr::col(edge::Column::SpaceId).eq(physical.clone()))
                    .and_where(Expr::col(col).in_subquery(field("endpoints", "local_id")))
                    .and_where(edge::Column::Alive.eq(true))
                    .and_where(
                        Expr::col(edge::Column::RelationId)
                            .in_subquery(field("relations", "name_id")),
                    )
                    .to_owned(),
            )
        };
        let query = Query::select()
            .columns([
                space::Column::Epoch,
                space::Column::ChangeHead,
                space::Column::RebuildRequired,
            ])
            .expr_as(
                match direction {
                    Some(ItemRelationDirection::Incoming) => probe(edge::Column::ChildKey),
                    Some(ItemRelationDirection::Outgoing) => probe(edge::Column::ParentKey),
                    None => probe(edge::Column::ParentKey).or(probe(edge::Column::ChildKey)),
                },
                Alias::new("incident"),
            )
            .from(space::Entity)
            .and_where(space::Column::AppId.eq(&key.app_id))
            .and_where(space::Column::WorkspaceId.eq(&key.workspace_id))
            .with_cte(
                WithClause::new()
                    .cte(cte("endpoints", ids))
                    .cte(cte("relations", names))
                    .to_owned(),
            )
            .to_owned();
        #[cfg(not(target_arch = "wasm32"))]
        let row = if let Some(snapshot) = &self.item_read_snapshot {
            snapshot.tx.query_one(&query).await?
        } else {
            self.connection.query_one(&query).await?
        };
        #[cfg(target_arch = "wasm32")]
        let row = self.connection.query_one(&query)?;
        let row = row.ok_or(ItemError::NotFound)?;
        if row.try_get::<bool>("", "rebuild_required")? {
            return Err(ItemError::RebuildRequired);
        }
        let head = row.try_get::<i64>("", "change_head")?;
        if row.try_get::<String>("", "epoch")? != expected.epoch
            || u64::try_from(head).ok() != Some(expected.change_head)
        {
            return Err(ItemError::StaleVersion);
        }
        Ok(row.try_get("", "incident")?)
    }
}

fn summarize(
    changes: impl IntoIterator<Item = ItemChangeSummary>,
) -> Option<Box<ItemChangeSummary>> {
    let mut merged = ItemChangeSummary::default();
    for change in changes {
        merged.merge(change);
        if merged.exceeds_page() {
            return None;
        }
    }
    // The encoding limit applies to one persisted summary. The in-memory
    // union is bounded by the selected batch and set limits.
    Some(Box::new(merged))
}

// Never fetch 256 full multi-page blobs to decide where one window ends.
// SQLite BLOB and PostgreSQL bytea substrings use the same byte offsets.
async fn summary_rows(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    after: u64,
    count: u64,
    limit: usize,
) -> ItemResult<Vec<(i64, Option<Vec<u8>>)>> {
    let bytes = Func::cust("substr").args([
        Expr::col(operation::Column::ChangeSummary),
        Expr::val(1_i32),
        Expr::val((limit + 1) as i32),
    ]);
    Ok(db!(persistence::operations(key)
        .select_only()
        .column(operation::Column::ChangeSequence)
        .expr_as(bytes, "summary")
        .filter(operation::Column::ChangeSequence.gt(after as i64))
        .filter(operation::Column::ChangeSequence.lte((after + count) as i64))
        .order_by_asc(operation::Column::ChangeSequence)
        .limit(count)
        .into_tuple::<(i64, Option<Vec<u8>>)>()
        .all(tx))?)
}

async fn load_commit(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    sequence: i64,
    prefix: Vec<u8>,
) -> ItemResult<Vec<u8>> {
    if prefix.len() <= MAX_CHANGE_SUMMARY_BYTES || !pages::multiple(&prefix) {
        return Ok(prefix);
    }
    let Some((_, Some(bytes))) = summary_rows(tx, key, sequence as u64 - 1, 1, MAX_ITEM_PAGE_BYTES)
        .await?
        .pop()
    else {
        return Err(ItemError::Schema);
    };
    if !bytes.starts_with(&prefix) {
        return Err(ItemError::Schema);
    }
    Ok(bytes)
}

async fn read_summary_page(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    from: &ItemReadVersion,
    count: u64,
    include_multi: bool,
    properties_relevant: impl Fn(&ItemChangeSummary) -> bool,
) -> ItemResult<Option<ItemChangeSummaryPage>> {
    // Capacity or a multi-page commit can end a large window early.
    // A dense window needs at most one refill. Halving any returned
    // span keeps the retry in a single batch.
    let first = if count > MAX_CHANGE_SUMMARY_BATCHES / 2
        && cfg!(not(target_arch = "wasm32"))
        && tx.get_database_backend() == sea_orm::DbBackend::Sqlite
    {
        SQLITE_SUMMARY_PREFIX
    } else {
        count
    };
    let read = |offset, len| {
        let after = from.change_head + offset;
        #[cfg(all(test, not(target_arch = "wasm32")))]
        read_tests::record(after, len);
        summary_rows(tx, key, after, len, MAX_CHANGE_SUMMARY_BYTES)
    };
    let mut rows = read(0, first).await?.into_iter();
    let mut raw = ItemChangeSummary::default();
    let mut summary = ItemChangeSummary::default();
    let mut advanced: u64 = 0;
    while advanced < count {
        if advanced == first {
            rows = read(advanced, count - advanced).await?.into_iter();
        }
        let Some((sequence, Some(bytes))) = rows.next() else {
            break;
        };
        if sequence as u64 != from.change_head + advanced + 1 {
            break;
        }
        if pages::multiple(&bytes) {
            if !include_multi || advanced != 0 {
                break;
            }
            let bytes = load_commit(tx, key, sequence, bytes).await?;
            let Some(change) = pages::decode(&bytes)? else {
                return Ok(None);
            };
            if !change.existing_item_properties_only() || properties_relevant(&change) {
                summary = change;
            }
            advanced = 1;
            break;
        }
        let Some(change) = pages::decode(&bytes)? else {
            break;
        };
        // Check capacity before filtering. An overflowing row ends the page
        // without changing the previously accepted projection.
        raw.merge(change.clone());
        if raw.exceeds_page() {
            break;
        }
        if !change.existing_item_properties_only() || properties_relevant(&change) {
            summary.merge(change);
        }
        advanced += 1;
    }
    Ok((advanced != 0).then(|| ItemChangeSummaryPage {
        through: ItemReadVersion {
            epoch: from.epoch.clone(),
            change_head: from.change_head + advanced,
        },
        summary: Box::new(summary),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn old_row(alive: bool, kind: &str, types: &[&str]) -> item::Model {
        item::Model {
            local_id: 1,
            space_id: 1,
            item_id: vec![0; 16],
            doc_id: "doc-1".into(),
            created_by: "author".into(),
            kind: kind.into(),
            types: serde_json::to_string(&types).unwrap(),
            alive,
            file_hash: None,
            file_size: None,
            media_type: None,
            projected_bytes: 0,
            valid_from: 1,
            title: "Creator".into(),
            title_sort: Vec::new(),
            shuffle_key: 0,
            properties: "{}".into(),
            body_ref: None,
        }
    }

    fn new_item(alive: bool, kind: ItemContentKind, types: &[&str]) -> Item {
        Item {
            summary: ItemSummary {
                id: "01a254ca-af84-7189-b3e6-1c30be86a683".into(),
                kind,
                types: types.iter().map(|t| (*t).to_owned()).collect(),
                title: "Creator".into(),
                alive,
                file: None,
            },
            properties: ItemProperties::new(),
            body_ref: None,
        }
    }

    #[test]
    fn adding_auxiliary_type_tag_records_only_symmetric_diff_without_lifecycle_flag() {
        let mut summary = ItemChangeSummary::default();
        let old = old_row(true, "metadata", &["alpha:author", "alpha:catalog"]);
        let new = new_item(
            true,
            ItemContentKind::Metadata,
            &["alpha:author", "alpha:catalog", "alpha:subscription"],
        );
        summary.record_item(Some(&old), &new, false).unwrap();
        assert!(!summary.lifecycle_membership);
        assert!(!summary.untyped_membership);
        assert_eq!(
            summary.membership_types,
            BTreeSet::from(["alpha:subscription".to_owned()])
        );
        assert_eq!(
            summary.membership_item_ids,
            BTreeSet::from([new.summary.id.clone()])
        );
    }

    #[test]
    fn delete_revive_kind_and_untyped_transitions_set_lifecycle_membership() {
        let old = old_row(true, "metadata", &["alpha:author"]);
        let deleted = new_item(false, ItemContentKind::Metadata, &["alpha:author"]);
        let mut del_summary = ItemChangeSummary::default();
        del_summary
            .record_item(Some(&old), &deleted, false)
            .unwrap();
        assert!(del_summary.lifecycle_membership);
        assert_eq!(
            del_summary.membership_types,
            BTreeSet::from(["alpha:author".to_owned()])
        );

        let old_untyped = old_row(true, "file", &[]);
        let now_typed = new_item(true, ItemContentKind::File, &["alpha:file"]);
        let mut untyped_summary = ItemChangeSummary::default();
        untyped_summary
            .record_item(Some(&old_untyped), &now_typed, false)
            .unwrap();
        assert!(untyped_summary.lifecycle_membership);
        assert!(untyped_summary.untyped_membership);
        assert_eq!(
            untyped_summary.membership_types,
            BTreeSet::from(["alpha:file".to_owned()])
        );

        let mut merged = ItemChangeSummary::default();
        merged.merge(del_summary);
        assert!(merged.lifecycle_membership);
    }

    #[test]
    fn legacy_json_without_lifecycle_membership_fails_closed_to_true() {
        let legacy = serde_json::json!({
            "definitions_changed": false,
            "items_overflow": false,
            "edges_overflow": false,
            "sets_overflow": false,
            "touched_types": ["alpha:author"],
            "membership_types": ["alpha:author"],
            "untyped_membership": false,
            "title_types": [],
            "untyped_titles": false,
            "properties": [],
            "property_paths": [],
            "relations": [],
            "files_changed": false,
            "touched_item_ids": ["01a254ca-af84-7189-b3e6-1c30be86a683"],
            "created_item_ids": [],
            "membership_item_ids": ["01a254ca-af84-7189-b3e6-1c30be86a683"],
            "title_item_ids": [],
            "untyped_item_ids": [],
            "file_item_ids": [],
            "edge_endpoint_ids": [],
            "existing_edges_changed": false,
            "added_edges": []
        });
        let parsed: ItemChangeSummary = serde_json::from_value(legacy).unwrap();
        assert!(parsed.lifecycle_membership);
        assert!(parsed.edge_reparented);
    }

    #[test]
    fn edge_reparented_distinguishes_in_place_parent_move_from_same_parent_edge_edits() {
        let old_parent = uuid::Uuid::now_v7();
        let new_parent = uuid::Uuid::now_v7();
        let child = uuid::Uuid::now_v7();
        let old_edge = edge::Model {
            local_id: 1,
            space_id: 1,
            edge_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
            doc_id: String::new(),
            created_by: String::new(),
            parent_id: old_parent.into_bytes().to_vec(),
            child_id: child.into_bytes().to_vec(),
            parent_key: 1,
            child_key: 2,
            relation_id: 1,
            types: "[]".into(),
            position: Vec::new(),
            alive: true,
            projected_bytes: 0,
            valid_from: 0,
            name: String::new(),
            properties: "{}".into(),
        };

        let mut same_parent = ItemChangeSummary::default();
        same_parent
            .record_edge(
                Some(&old_edge),
                "alpha:authored",
                &old_parent.to_string(),
                &child.to_string(),
                &ItemProperties::new(),
            )
            .unwrap();
        assert!(same_parent.existing_edges_changed);
        assert!(!same_parent.edge_reparented);

        let mut reparented = ItemChangeSummary::default();
        reparented
            .record_edge(
                Some(&old_edge),
                "alpha:authored",
                &new_parent.to_string(),
                &child.to_string(),
                &ItemProperties::new(),
            )
            .unwrap();
        assert!(reparented.existing_edges_changed);
        assert!(reparented.edge_reparented);
        assert!(
            reparented
                .edge_endpoint_ids
                .contains(&old_parent.to_string())
        );

        let mut merged = same_parent.clone();
        merged.merge(reparented);
        assert!(merged.edge_reparented);
    }

    #[test]
    fn removed_membership_types_distinguishes_type_drop_from_add_and_fails_closed_on_legacy() {
        let existing_id = uuid::Uuid::now_v7();
        let make_model = |types: &str| item::Model {
            local_id: 1,
            space_id: 1,
            item_id: existing_id.into_bytes().to_vec(),
            shuffle_key: 0,
            doc_id: String::new(),
            created_by: String::new(),
            kind: "file".into(),
            types: types.into(),
            alive: true,
            file_hash: None,
            file_size: None,
            media_type: None,
            projected_bytes: 0,
            valid_from: 0,
            title: String::new(),
            title_sort: Vec::new(),
            properties: "{}".into(),
            body_ref: None,
        };
        let make_item = |types: Vec<&str>| Item {
            summary: ItemSummary {
                id: existing_id.to_string(),
                kind: ItemContentKind::File,
                types: types.into_iter().map(str::to_owned).collect(),
                title: String::new(),
                file: None,
                alive: true,
            },
            properties: ItemProperties::new(),
            body_ref: None,
        };

        // Promoting an untyped file to `trove:file` while creating a `trove:work` must NOT mark `trove:work` as removed.
        let mut promote = ItemChangeSummary::default();
        promote
            .record_item(
                Some(&make_model("[]")),
                &make_item(vec!["trove:file"]),
                false,
            )
            .unwrap();
        let new_work = Item {
            summary: ItemSummary {
                id: uuid::Uuid::now_v7().to_string(),
                kind: ItemContentKind::Metadata,
                types: vec!["trove:work".into()],
                title: String::new(),
                file: None,
                alive: true,
            },
            properties: ItemProperties::new(),
            body_ref: None,
        };
        promote.record_item(None, &new_work, false).unwrap();
        assert!(!promote.removed_membership_types_unknown);
        assert!(promote.membership_types.contains("trove:work"));
        assert!(promote.removed_membership_types.is_empty());

        // Removing `trove:work` from an existing item records `trove:work` in `removed_membership_types`.
        let mut dropped = ItemChangeSummary::default();
        dropped
            .record_item(
                Some(&make_model(r#"["trove:work"]"#)),
                &make_item(vec!["trove:catalog"]),
                false,
            )
            .unwrap();
        assert!(!dropped.removed_membership_types_unknown);
        assert!(dropped.removed_membership_types.contains("trove:work"));

        // Legacy persisted JSON omitting the new fields deserializes fail-closed.
        let legacy_json = r#"{"definitions_changed":false,"items_overflow":false,"edges_overflow":false,"sets_overflow":false,"touched_types":[],"membership_types":["trove:work"],"untyped_membership":false,"title_types":[],"untyped_titles":false,"properties":[],"property_paths":[],"relations":[],"files_changed":false,"touched_item_ids":[],"created_item_ids":[],"membership_item_ids":[],"title_item_ids":[],"untyped_item_ids":[],"file_item_ids":[],"edge_endpoint_ids":[],"existing_edges_changed":false,"added_edges":[]}"#;
        let legacy: ItemChangeSummary = serde_json::from_str(legacy_json).unwrap();
        assert!(legacy.removed_membership_types_unknown);
        let mut merged = promote.clone();
        merged.merge(legacy);
        assert!(merged.removed_membership_types_unknown);
    }
}
