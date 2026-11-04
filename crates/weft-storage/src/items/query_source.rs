//! A finite mapping of metadata query inputs; current queries retain their SQL shape.
#[cfg(all(test, not(target_arch = "wasm32")))]
mod retained_tests;

use super::{
    ItemReadPoint, ItemReadVersion, ItemResult, ItemSpaceKey, RetainedItemInput,
    physical_keys::OwnerKind, retained_inputs,
};
use sea_orm::{
    DatabaseTransaction,
    sea_query::{
        Alias, Cond, Expr, ExprTrait, IntoIden, IntoTableRef, JoinType, Query, TableRef, UnionType,
    },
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
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum QueryTable {
    Item,
    Edge,
    Type,
    Property,
    Presence,
    Reference,
    Time,
    Definition,
}

impl QueryTable {
    pub(super) const ALL: [Self; 8] = [
        Self::Item,
        Self::Edge,
        Self::Type,
        Self::Property,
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
            Self::Property => "weft_item_property",
            Self::Presence => "weft_item_presence",
            Self::Reference => "weft_item_reference",
            Self::Time => "weft_item_time",
            Self::Definition => "weft_item_definition",
        }
    }

    pub(super) fn history(self) -> String {
        format!("{}_history", self.name())
    }

    /// Projection columns plus the current validity start. History adds three columns.
    pub(super) fn columns(self) -> &'static [&'static str] {
        match self {
            Self::Item => &[
                "local_id",
                "space_id",
                "item_id",
                "doc_id",
                "native_id",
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
                "native_id",
                "anchor_id",
                "reference_id",
                "created_by",
                "parent_id",
                "child_id",
                "relation_id",
                "types",
                "position",
                "alive",
                "projected_bytes",
                "name",
                "properties",
                "valid_from",
            ],
            Self::Type => &[
                "space_id",
                "owner_kind",
                "owner_key",
                "type_id",
                "valid_from",
            ],
            Self::Property => &[
                "space_id",
                "owner_kind",
                "owner_key",
                "entry_id",
                "path_id",
                "value_kind",
                "value_key",
                "value_hash",
                "value_data",
                "valid_from",
            ],
            Self::Presence => &[
                "space_id",
                "owner_kind",
                "owner_key",
                "property_id",
                "valid_from",
            ],
            Self::Reference => &[
                "space_id",
                "owner_kind",
                "owner_key",
                "property_id",
                "target_id",
                "valid_from",
            ],
            Self::Time => &[
                "space_id",
                "owner_kind",
                "owner_key",
                "path_id",
                "time_key",
                "valid_from",
            ],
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
            // History identity stays on the public natural key, independently
            // of the current Item and Edge tables' local primary keys.
            Self::Item | Self::Definition => &["space_id", "item_id"],
            Self::Edge => &["space_id", "edge_id"],
            Self::Type => &["space_id", "owner_kind", "owner_key", "type_id"],
            Self::Property => &["space_id", "owner_kind", "owner_key", "entry_id"],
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

    /// History lookups preserve UUID ordering and add direct local-key joins.
    pub(super) fn indexes(self) -> &'static [&'static [&'static str]] {
        match self {
            Self::Item => &[
                &["space_id", "alive", "title_sort", "item_id"],
                &["space_id", "alive", "item_id"],
                &["file_hash", "space_id", "item_id"],
                &["space_id", "local_id"],
            ],
            Self::Edge => &[
                &[
                    "space_id",
                    "parent_id",
                    "relation_id",
                    "alive",
                    "position",
                    "edge_id",
                ],
                &["space_id", "child_id", "relation_id", "alive", "edge_id"],
                &["space_id", "relation_id", "edge_id"],
                &["space_id", "local_id"],
            ],
            Self::Type => &[&["space_id", "type_id", "owner_kind", "owner_key"]],
            Self::Property => &[&[
                "space_id",
                "path_id",
                "value_kind",
                "value_hash",
                "owner_kind",
                "owner_key",
            ]],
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
    input: Option<RetainedItemInput>,
    version: ItemReadVersion,
    // Snapshot-local physical choice; the retained input keeps its owner identity.
    uses_history: bool,
    // None is a pure builder; Some(None) is an already-resolved absent space.
    space_id: Option<Option<i64>>,
}

impl QuerySource {
    /// Pure current builders do not require a database or a historical context.
    pub(super) fn current() -> Self {
        Self {
            input: None,
            uses_history: false,
            space_id: None,
            version: ItemReadVersion {
                epoch: String::new(),
                change_head: 0,
            },
        }
    }

    pub(super) async fn resolve(
        tx: &DatabaseTransaction,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
    ) -> ItemResult<Self> {
        let (version, uses_history) = match point {
            ItemReadPoint::Current => (retained_inputs::current_version(tx, key).await?, false),
            ItemReadPoint::Retained(input) => {
                let version = retained_inputs::validate(tx, key, input).await?;
                let current = retained_inputs::current_version(tx, key).await?;
                let uses_history = version != current;
                (version, uses_history)
            }
        };
        Ok(Self {
            input: match point {
                ItemReadPoint::Current => None,
                ItemReadPoint::Retained(input) => Some(input.clone()),
            },
            version,
            uses_history,
            space_id: Some(super::physical_keys::find_space(tx, key).await?),
        })
    }

    pub(super) fn is_resolved(&self) -> bool {
        self.space_id.is_some()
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
        let column = |name: &str| Expr::col((Alias::new(eav_alias), Alias::new(name)));
        Cond::all()
            .add(column("space_id").eq(owner.space()))
            .add(column("owner_kind").eq(Expr::Constant(owner.kind().as_i64().into())))
            .add(column("owner_key").eq(owner.key()))
    }

    pub(super) fn version(&self) -> &ItemReadVersion {
        &self.version
    }

    pub(super) fn uses_history(&self) -> bool {
        self.uses_history
    }

    pub(super) fn table(&self, table: QueryTable) -> TableRef {
        if !self.uses_history() {
            return Alias::new(table.name()).into_table_ref();
        }
        self.table_as(table, table.name())
    }

    pub(super) fn table_as(&self, table: QueryTable, alias: &str) -> TableRef {
        let Some(input) = self.input.as_ref().filter(|_| self.uses_history()) else {
            return Alias::new(table.name())
                .into_table_ref()
                .alias(Alias::new(alias));
        };
        let head = input.version.change_head as i64;
        if table == QueryTable::Item {
            // Item upserts retain the UUID identity and local key, including tombstones.
            // Rebuild rejects retained owners before physically deleting rows.
            let current =
                |column: &str| Expr::col((Alias::new("retained_current"), Alias::new(column)));
            let history =
                |column: &str| Expr::col((Alias::new("retained_history"), Alias::new(column)));
            let visible_current = current("valid_from").lte(head);
            let mut matching_history = Cond::all()
                .add(history("input_epoch").eq(&input.version.epoch))
                .add(history("valid_from").lte(head))
                .add(history("valid_to").gt(head));
            for column in table.primary() {
                matching_history = matching_history.add(history(column).eq(current(column)));
            }
            let mut select = Query::select();
            for column in table.columns() {
                // The local key is stable across upserts and tombstones too.
                // Expose the current PK directly so owner joins remain point lookups.
                let value = if table.primary().contains(column) || *column == "local_id" {
                    current(column)
                } else {
                    // Choose the row, not the first non-null field: historical
                    // nullable summary fields must remain null.
                    Expr::case(visible_current.clone(), current(column))
                        .finally(history(column))
                        .into()
                };
                select.expr_as(value, Alias::new(*column));
            }
            select
                .from_as(Alias::new(table.name()), Alias::new("retained_current"))
                .join_as(
                    JoinType::LeftJoin,
                    Alias::new(table.history()),
                    Alias::new("retained_history"),
                    matching_history,
                )
                .and_where(current("space_id").eq(self.space(&input.space)))
                .cond_where(
                    Cond::any()
                        .add(visible_current)
                        .add(history("item_id").is_not_null()),
                );
            return TableRef::SubQuery(Box::new(select), Alias::new(alias).into_iden());
        }
        let arm = |name: &str| {
            Query::select()
                .columns(table.columns().iter().map(|column| Alias::new(*column)))
                .from(Alias::new(name))
                .and_where(Expr::col(Alias::new("space_id")).eq(self.space(&input.space)))
                .and_where(Expr::col(Alias::new("valid_from")).lte(head))
                .to_owned()
        };
        let mut current = arm(table.name());
        let mut history = arm(&table.history());
        history
            .and_where(Expr::col(Alias::new("valid_to")).gt(head))
            .and_where(Expr::col(Alias::new("input_epoch")).eq(&input.version.epoch));
        current.union(UnionType::All, history);
        TableRef::SubQuery(Box::new(current), Alias::new(alias).into_iden())
    }
}
