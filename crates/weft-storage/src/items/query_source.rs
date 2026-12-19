//! Table bindings for a live metadata query snapshot.
use super::{ItemError, ItemReadVersion, ItemResult, ItemSpaceKey, physical_keys::OwnerKind};
use sea_orm::{
    ConnectionTrait, DatabaseTransaction, DbBackend,
    sea_query::{Alias, Cond, Expr, ExprTrait, Func, IntoTableRef, SelectStatement, TableRef},
};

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
    // None is a pure builder; Some(None) is an already-resolved absent space.
    space_id: Option<Option<i64>>,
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
            space_id: None,
            version: ItemReadVersion {
                epoch: String::new(),
                change_head: 0,
            },
        }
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
            space_id: Some(super::physical_keys::find_space(tx, key).await?),
        })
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
