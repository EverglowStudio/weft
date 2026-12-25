//! Table bindings for a live metadata query snapshot.
use super::{
    ItemEdgePredicate, ItemError, ItemFilter, ItemPredicate, ItemQuery, ItemQueryOrder,
    ItemQueryScope, ItemReadVersion, ItemResult, ItemSpaceKey, physical_keys::OwnerKind,
};
use sea_orm::{
    ConnectionTrait, DatabaseTransaction, DbBackend,
    sea_query::{Alias, Cond, Expr, ExprTrait, Func, IntoTableRef, SelectStatement, TableRef},
};
use std::collections::{BTreeSet, HashMap};

/// A query-local owner carries both its physical key and public identity.
#[derive(Clone)]
pub(super) struct OwnerRef {
    kind: OwnerKind,
    space: Expr,
    key: Expr,
    uuid: Expr,
}

impl OwnerRef {
    pub(super) fn item(alias: &str) -> Self {
        Self::projected(
            OwnerKind::Item,
            Expr::col((Alias::new(alias), Alias::new("space_id"))),
            Expr::col((Alias::new(alias), Alias::new("local_id"))),
            Expr::col((Alias::new(alias), Alias::new("item_id"))),
        )
    }

    pub(super) fn edge(alias: &str) -> Self {
        Self::projected(
            OwnerKind::Edge,
            Expr::col((Alias::new(alias), Alias::new("space_id"))),
            Expr::col((Alias::new(alias), Alias::new("local_id"))),
            Expr::col((Alias::new(alias), Alias::new("edge_id"))),
        )
    }

    pub(super) fn projected(kind: OwnerKind, space: Expr, key: Expr, uuid: Expr) -> Self {
        Self {
            kind,
            space,
            key,
            uuid,
        }
    }

    pub(super) fn kind(&self) -> OwnerKind {
        self.kind
    }

    pub(super) fn space(&self) -> Expr {
        self.space.clone()
    }

    pub(super) fn key(&self) -> Expr {
        self.key.clone()
    }

    pub(super) fn uuid(&self) -> Expr {
        self.uuid.clone()
    }

    fn matches(&self, alias: &str, selective_key: bool) -> Cond {
        let column = |name: &str| Expr::col((Alias::new(alias), Alias::new(name)));
        let key = column("owner_key").eq(self.key());
        let key = if selective_key {
            Func::cust(Alias::new("unlikely")).arg(key).into()
        } else {
            key
        };
        Cond::all()
            .add(column("space_id").eq(self.space()))
            .add(column("owner_kind").eq(Expr::Constant(self.kind().as_i64().into())))
            .add(key)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum QueryTable {
    Item,
    Edge,
    Type,
    ValueRoute,
    Integer,
    Real,
    String,
    Presence,
    Reference,
    Time,
    Definition,
}

impl QueryTable {
    pub(super) const ALL: [Self; 11] = [
        Self::Item,
        Self::Edge,
        Self::Type,
        Self::ValueRoute,
        Self::Integer,
        Self::Real,
        Self::String,
        Self::Presence,
        Self::Reference,
        Self::Time,
        Self::Definition,
    ];

    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Item => "weft_item",
            Self::Edge => "weft_item_edge",
            Self::Type => "weft_item_type",
            Self::ValueRoute => super::value_lookup::NAME,
            Self::Integer => "weft_item_eav_int",
            Self::Real => "weft_item_eav_real",
            Self::String => "weft_item_eav_str",
            Self::Presence => "weft_item_presence",
            Self::Reference => "weft_item_eav_ref",
            Self::Time => "weft_item_eav_date",
            Self::Definition => "weft_item_definition",
        }
    }

    pub(super) fn columns(self) -> &'static [&'static str] {
        match self {
            Self::Item => &[
                "local_id",
                "space_id",
                "item_id",
                "shuffle_key",
                "doc_id",
                "created_by",
                "kind",
                "types",
                "alive",
                "file_hash",
                "file_size",
                "media_type",
                "projected_bytes",
                "title",
                "title_sort",
                "properties",
                "body_ref",
                "valid_from",
            ],
            Self::Edge => &[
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
                "name",
                "properties",
                "valid_from",
            ],
            Self::Type => &["space_id", "owner_kind", "owner_key", "type_id"],
            Self::ValueRoute => &super::value_lookup::COLUMNS,
            Self::Integer => &super::eav::INT,
            Self::Real => &super::eav::REAL,
            Self::String => &super::eav::STR,
            Self::Presence => &["space_id", "owner_kind", "owner_key", "property_id"],
            Self::Reference => &[
                "space_id",
                "owner_kind",
                "owner_key",
                "property_id",
                "target_id",
            ],
            Self::Time => &["space_id", "owner_kind", "owner_key", "path_id", "time_key"],
            Self::Definition => &[
                "space_id",
                "item_id",
                "kind",
                "name_id",
                "active",
                "definition",
                "valid_from",
            ],
        }
    }

    pub(super) fn primary(self) -> &'static [&'static str] {
        match self {
            Self::Item | Self::Edge => &["local_id"],
            Self::Definition => &["space_id", "item_id"],
            Self::Type => &["space_id", "owner_kind", "owner_key", "type_id"],
            Self::ValueRoute => &super::value_lookup::KEYS,
            Self::Integer => &[
                "space_id",
                "path_id",
                "value_hi",
                "value_int",
                "owner_kind",
                "owner_key",
            ],
            Self::Real => &[
                "space_id",
                "path_id",
                "value_real",
                "owner_kind",
                "owner_key",
            ],
            Self::String => &[
                "space_id",
                "path_id",
                "value_key",
                "owner_kind",
                "owner_key",
                "slot",
            ],
            Self::Presence => &["space_id", "owner_kind", "owner_key", "property_id"],
            Self::Reference => &[
                "space_id",
                "owner_kind",
                "owner_key",
                "property_id",
                "target_id",
            ],
            Self::Time => &["space_id", "owner_kind", "owner_key", "path_id"],
        }
    }

    pub(super) fn indexes(self) -> &'static [&'static [&'static str]] {
        match self {
            Self::Item => &[
                &["space_id", "alive", "title_sort", "item_id"],
                &["space_id", "alive", "item_id", "local_id", "shuffle_key"],
                &["file_hash", "space_id", "item_id"],
                &["space_id", "local_id"],
                &["space_id", "alive", "local_id", "shuffle_key", "item_id"],
            ],
            Self::Edge => &[
                super::schema::CHILDREN_KEYS,
                super::schema::PARENTS_KEYS,
                super::schema::RELATION_CHILDREN_KEYS,
                &["space_id", "local_id"],
            ],
            Self::Type => &[&["space_id", "type_id", "owner_kind", "owner_key"]],
            Self::ValueRoute => &[],
            Self::Integer => &[super::eav::OWNER, super::eav::INT_ADDRESS],
            Self::Real => &[super::eav::OWNER, super::eav::REAL_ADDRESS],
            Self::String => &[super::eav::OWNER],
            Self::Presence => &[&["space_id", "property_id", "owner_kind", "owner_key"]],
            Self::Reference => &[&[
                "space_id",
                "property_id",
                "target_id",
                "owner_kind",
                "owner_key",
            ]],
            Self::Time => &[&["space_id", "owner_kind", "path_id", "time_key", "owner_key"]],
            Self::Definition => &[&["space_id", "kind", "name_id", "item_id"]],
        }
    }
}

/// Validated inside the same short snapshot as every query, admission and probe.
#[derive(Clone, Debug)]
pub(super) struct QuerySource {
    backend: DbBackend,
    version: ItemReadVersion,
    pub(super) covering_points: bool,
    // On PostgreSQL, pulling up more than ~join_collapse_limit EXISTS sublinks
    // into a single query block pushes the planner past geqo_threshold and into
    // combinatorial join search. Fence high-fanout witness queries with
    // `EXISTS(...) = TRUE` while keeping normal queries eligible for Semi/Anti
    // Join pullup.
    pg_fence_sublinks: bool,
    // None is a pure builder; Some(None) is an already-resolved absent space.
    space_id: Option<Option<i64>>,
    // Dictionary IDs pre-resolved in the same read snapshot so planners can
    // match concrete bound integers against table statistics instead of opaque
    // scalar subqueries. Absent keys store `None` and bind typed NULL.
    resolved_names: HashMap<String, Option<i64>>,
    resolved_paths: HashMap<Vec<String>, Option<i64>>,
}

const PG_MAX_PULLUP_WITNESSES: usize = 8;

fn count_edge_witnesses(predicate: &ItemEdgePredicate) -> usize {
    match predicate {
        ItemEdgePredicate::And { predicates } | ItemEdgePredicate::Or { predicates } => {
            predicates.iter().map(count_edge_witnesses).sum()
        }
        ItemEdgePredicate::Not { predicate } => count_edge_witnesses(predicate),
        ItemEdgePredicate::Filter { filter } => filter.types.len() + filter.properties.len(),
        ItemEdgePredicate::PropertyState { .. } => 1,
    }
}

fn count_item_witnesses(predicate: &ItemPredicate) -> usize {
    match predicate {
        ItemPredicate::And { predicates } | ItemPredicate::Or { predicates } => {
            predicates.iter().map(count_item_witnesses).sum()
        }
        ItemPredicate::Not { predicate } => count_item_witnesses(predicate),
        ItemPredicate::Filter { filter } => filter.types.len() + filter.properties.len(),
        ItemPredicate::PathLeaf { .. } | ItemPredicate::PropertyState { .. } => 1,
        ItemPredicate::ScopeEdge { predicate } => count_edge_witnesses(predicate),
        ItemPredicate::Relation { filter } => 1 + count_edge_witnesses(&filter.edge_predicate),
        ItemPredicate::Exists {
            edge_predicate,
            target_predicate,
            ..
        } => 1 + count_edge_witnesses(edge_predicate) + count_item_witnesses(target_predicate),
        ItemPredicate::Scope { scope } => usize::from(!matches!(
            scope,
            ItemQueryScope::All | ItemQueryScope::Reachable { .. }
        )),
        ItemPredicate::Ids { .. }
        | ItemPredicate::Title { .. }
        | ItemPredicate::FileHash { .. } => 0,
    }
}

fn collect_filter_refs<'a>(
    filter: &'a ItemFilter,
    names: &mut BTreeSet<&'a str>,
    paths: &mut BTreeSet<&'a [String]>,
) {
    for type_id in &filter.types {
        names.insert(type_id.as_str());
    }
    for property in &filter.properties {
        if !property.path.is_empty() {
            paths.insert(property.path.as_slice());
        }
    }
}

fn collect_edge_refs<'a>(
    predicate: &'a ItemEdgePredicate,
    names: &mut BTreeSet<&'a str>,
    paths: &mut BTreeSet<&'a [String]>,
) {
    match predicate {
        ItemEdgePredicate::And { predicates } | ItemEdgePredicate::Or { predicates } => {
            for p in predicates {
                collect_edge_refs(p, names, paths);
            }
        }
        ItemEdgePredicate::Not { predicate } => collect_edge_refs(predicate, names, paths),
        ItemEdgePredicate::Filter { filter } => collect_filter_refs(filter, names, paths),
        ItemEdgePredicate::PropertyState { property, .. } => {
            names.insert(property.as_str());
        }
    }
}

fn collect_scope_refs<'a>(scope: &'a ItemQueryScope, names: &mut BTreeSet<&'a str>) {
    match scope {
        ItemQueryScope::All => {}
        ItemQueryScope::Roots { relation }
        | ItemQueryScope::Children { relation, .. }
        | ItemQueryScope::Parents { relation, .. }
        | ItemQueryScope::Reachable { relation, .. } => {
            names.insert(relation.as_str());
        }
    }
}

fn collect_predicate_refs<'a>(
    predicate: &'a ItemPredicate,
    names: &mut BTreeSet<&'a str>,
    paths: &mut BTreeSet<&'a [String]>,
) {
    match predicate {
        ItemPredicate::And { predicates } | ItemPredicate::Or { predicates } => {
            for p in predicates {
                collect_predicate_refs(p, names, paths);
            }
        }
        ItemPredicate::Not { predicate } => collect_predicate_refs(predicate, names, paths),
        ItemPredicate::Filter { filter } => collect_filter_refs(filter, names, paths),
        ItemPredicate::PathLeaf { path, .. } => {
            if !path.is_empty() {
                paths.insert(path.as_slice());
            }
        }
        ItemPredicate::PropertyState { property, .. } => {
            names.insert(property.as_str());
        }
        ItemPredicate::Scope { scope } => collect_scope_refs(scope, names),
        ItemPredicate::ScopeEdge { predicate } => collect_edge_refs(predicate, names, paths),
        ItemPredicate::Relation { filter } => {
            names.insert(filter.relation.as_str());
            collect_edge_refs(&filter.edge_predicate, names, paths);
        }
        ItemPredicate::Exists {
            relation,
            edge_predicate,
            target_predicate,
            ..
        } => {
            names.insert(relation.as_str());
            collect_edge_refs(edge_predicate, names, paths);
            collect_predicate_refs(target_predicate, names, paths);
        }
        ItemPredicate::Ids { .. }
        | ItemPredicate::Title { .. }
        | ItemPredicate::FileHash { .. } => {}
    }
}

impl QuerySource {
    /// Pure current builders do not require a database or a historical context.
    pub(super) fn current() -> Self {
        Self::current_for_backend(DbBackend::Sqlite)
    }

    pub(super) fn current_for_backend(backend: DbBackend) -> Self {
        Self {
            backend,
            covering_points: false,
            pg_fence_sublinks: false,
            space_id: None,
            version: ItemReadVersion {
                epoch: String::new(),
                change_head: 0,
            },
            resolved_names: HashMap::new(),
            resolved_paths: HashMap::new(),
        }
    }

    #[cfg(test)]
    pub(super) fn current_for_query(backend: DbBackend, query: &ItemQuery) -> Self {
        let mut source = Self::current_for_backend(backend);
        source.pg_fence_sublinks = backend == DbBackend::Postgres
            && count_item_witnesses(&query.predicate) > PG_MAX_PULLUP_WITNESSES;
        source
    }

    pub(super) async fn resolve(tx: &DatabaseTransaction, key: &ItemSpaceKey) -> ItemResult<Self> {
        let version = match crate::Store::item_state_in_transaction(tx, key).await {
            Ok(state) => ItemReadVersion::from(&state),
            Err(ItemError::NotFound) => ItemReadVersion {
                epoch: String::new(),
                change_head: 0,
            },
            Err(error) => return Err(error),
        };
        Ok(Self {
            backend: tx.get_database_backend(),
            version,
            covering_points: false,
            pg_fence_sublinks: false,
            space_id: Some(super::physical_keys::find_space(tx, key).await?),
            resolved_names: HashMap::new(),
            resolved_paths: HashMap::new(),
        })
    }

    /// Resolve the space and every dictionary name/path referenced by `query`
    /// inside the same read snapshot.
    pub(super) async fn resolve_for_query(
        tx: &DatabaseTransaction,
        key: &ItemSpaceKey,
        query: &ItemQuery,
    ) -> ItemResult<Self> {
        let mut source = Self::resolve(tx, key).await?;
        source.pg_fence_sublinks = source.backend == DbBackend::Postgres
            && count_item_witnesses(&query.predicate) > PG_MAX_PULLUP_WITNESSES;
        let Some(space_id) = source.resolved_space_id() else {
            return Ok(source);
        };
        let mut names = BTreeSet::new();
        let mut paths = BTreeSet::new();
        collect_scope_refs(&query.scope, &mut names);
        collect_predicate_refs(&query.predicate, &mut names, &mut paths);
        for order in &query.order {
            if let ItemQueryOrder::Time { path, .. } = order
                && !path.is_empty()
            {
                paths.insert(path.as_slice());
            }
        }
        if !names.is_empty() {
            let names: Vec<&str> = names.into_iter().collect();
            source.resolved_names = super::physical_keys::find_names(tx, space_id, &names).await?;
        }
        if !paths.is_empty() {
            let paths: Vec<&[String]> = paths.into_iter().collect();
            source.resolved_paths = super::physical_keys::find_paths(tx, space_id, &paths).await?;
        }
        Ok(source)
    }

    /// Resolve a relation once in the caller's snapshot so the planner sees
    /// the native dictionary key (including a known miss in an empty space).
    pub(super) async fn name_id(
        &self,
        tx: &DatabaseTransaction,
        name: &str,
    ) -> ItemResult<Option<i64>> {
        match self.space_id.ok_or(ItemError::Schema)? {
            Some(space) => super::physical_keys::find_name(tx, space, name).await,
            None => Ok(None),
        }
    }

    pub(super) fn name_expr(&self, key: &ItemSpaceKey, name: &str) -> Expr {
        self.name_expr_in(self.dictionary_space(key), name)
    }

    pub(super) fn name_expr_in(&self, fallback_space: Expr, name: &str) -> Expr {
        if self.space_id.is_some() {
            if let Some(resolved) = self.resolved_names.get(name) {
                return Expr::val(*resolved);
            }
            if self.space_id == Some(None) {
                return Expr::val(None::<i64>);
            }
        }
        super::physical_keys::name_expr(fallback_space, name)
    }

    pub(super) fn path_expr(&self, key: &ItemSpaceKey, path: &[String]) -> ItemResult<Expr> {
        self.path_expr_in(self.dictionary_space(key), path)
    }

    pub(super) fn path_expr_in(&self, fallback_space: Expr, path: &[String]) -> ItemResult<Expr> {
        if path.is_empty() {
            return Err(ItemError::InvalidPage);
        }
        if self.space_id.is_some() {
            if let Some(resolved) = self.resolved_paths.get(path) {
                return Ok(Expr::val(*resolved));
            }
            if self.space_id == Some(None) {
                return Ok(Expr::val(None::<i64>));
            }
        }
        super::physical_keys::path_expr(fallback_space, path)
    }

    #[cfg(test)]
    pub(super) fn is_resolved(&self) -> bool {
        self.space_id.is_some()
    }

    pub(super) fn resolved_space_id(&self) -> Option<i64> {
        self.space_id.flatten()
    }

    pub(super) fn space_epoch(&self) -> &str {
        &self.version.epoch
    }

    pub(super) fn for_rank(&self, ranking: bool) -> std::borrow::Cow<'_, Self> {
        let mut result = std::borrow::Cow::Borrowed(self);
        if ranking && self.backend == DbBackend::Sqlite {
            result.to_mut().covering_points = true;
        }
        result
    }

    /// A singleton range makes SQLite cost a covering composite seek alongside
    /// its preferred rowid/unique equality probe into the full Item payload.
    pub(super) fn item_point(&self, column: Expr, value: Expr) -> Expr {
        if self.covering_points {
            column.between(value.clone(), value)
        } else {
            column.eq(value)
        }
    }

    pub(super) fn backend(&self) -> DbBackend {
        self.backend
    }

    pub(super) fn fence_value_witness(&self) -> bool {
        self.backend == DbBackend::Sqlite || self.pg_fence_sublinks
    }

    pub(super) fn fence_sublink(&self) -> bool {
        self.backend == DbBackend::Postgres && self.pg_fence_sublinks
    }

    pub(super) fn space(&self, key: &ItemSpaceKey) -> Expr {
        match self.space_id {
            Some(space_id) => Expr::val(space_id),
            None => super::physical_keys::space_expr(key),
        }
    }

    /// Dictionary predicates use the resolved internal key without adding binds.
    /// Pure current builders retain their existing logical space lookup.
    pub(super) fn dictionary_space(&self, key: &ItemSpaceKey) -> Expr {
        match self.space_id {
            Some(space_id) => Expr::Constant(space_id.into()),
            None => super::physical_keys::space_expr(key),
        }
    }

    pub(super) fn scope(&self, key: &ItemSpaceKey, alias: &str) -> Cond {
        Cond::all().add(Expr::col((Alias::new(alias), Alias::new("space_id"))).eq(self.space(key)))
    }

    pub(super) fn owner_match(&self, eav_alias: &str, owner: &OwnerRef) -> Cond {
        owner.matches(eav_alias, false)
    }

    /// A known owner's scalar lookup should probe its owner index even when a
    /// string suffix needs the table and SQLite has no per-path statistics.
    pub(super) fn scalar_owner_match(&self, alias: &str, owner: &OwnerRef) -> Cond {
        owner.matches(alias, self.backend == DbBackend::Sqlite)
    }

    pub(super) fn version(&self) -> &ItemReadVersion {
        &self.version
    }

    pub(super) fn table(&self, table: QueryTable) -> TableRef {
        Alias::new(table.name()).into_table_ref()
    }

    pub(super) fn table_as(&self, table: QueryTable, alias: &str) -> TableRef {
        self.table(table).alias(Alias::new(alias))
    }

    pub(super) fn indexed_select(
        &self,
        table: QueryTable,
        alias: &str,
        mut select: SelectStatement,
    ) -> SelectStatement {
        select.from(self.table_as(table, alias));
        select
    }
}
