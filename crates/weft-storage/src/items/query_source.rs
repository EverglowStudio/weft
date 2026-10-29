//! A finite mapping of metadata query inputs; current queries retain their SQL shape.
use super::{
    ItemReadPoint, ItemReadVersion, ItemResult, ItemSpaceKey, RetainedItemInput, retained_inputs,
};
use sea_orm::{
    DatabaseTransaction,
    sea_query::{
        Alias, Cond, Expr, ExprTrait, IntoIden, IntoTableRef, JoinType, Query, TableRef, UnionType,
    },
};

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

    /// Original columns plus the current validity start. History adds three columns.
    pub(super) fn columns(self) -> &'static [&'static str] {
        match self {
            Self::Item => &[
                "app_id",
                "workspace_id",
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
                "app_id",
                "workspace_id",
                "edge_id",
                "doc_id",
                "native_id",
                "anchor_id",
                "reference_id",
                "created_by",
                "parent_id",
                "child_id",
                "relation",
                "types",
                "position",
                "edge_sort",
                "alive",
                "projected_bytes",
                "name",
                "properties",
                "valid_from",
            ],
            Self::Type => &[
                "app_id",
                "workspace_id",
                "owner_kind",
                "owner_id",
                "type_id",
                "valid_from",
            ],
            Self::Property => &[
                "app_id",
                "workspace_id",
                "owner_kind",
                "owner_id",
                "entry_id",
                "path_key",
                "path",
                "value_kind",
                "value_key",
                "value_hash",
                "value_data",
                "valid_from",
            ],
            Self::Presence => &[
                "app_id",
                "workspace_id",
                "owner_kind",
                "owner_id",
                "property_name",
                "valid_from",
            ],
            Self::Reference => &[
                "app_id",
                "workspace_id",
                "owner_kind",
                "owner_id",
                "property_name",
                "target_id",
                "valid_from",
            ],
            Self::Time => &[
                "app_id",
                "workspace_id",
                "owner_kind",
                "owner_id",
                "path_key",
                "path",
                "time_key",
                "valid_from",
            ],
            Self::Definition => &[
                "app_id",
                "workspace_id",
                "item_id",
                "kind",
                "name",
                "active",
                "definition",
                "valid_from",
            ],
        }
    }

    pub(super) fn primary(self) -> &'static [&'static str] {
        match self {
            Self::Item | Self::Definition => &["app_id", "workspace_id", "item_id"],
            Self::Edge => &["app_id", "workspace_id", "edge_id"],
            Self::Type => &[
                "app_id",
                "workspace_id",
                "owner_kind",
                "owner_id",
                "type_id",
            ],
            Self::Property => &[
                "app_id",
                "workspace_id",
                "owner_kind",
                "owner_id",
                "entry_id",
            ],
            Self::Presence => &[
                "app_id",
                "workspace_id",
                "owner_kind",
                "owner_id",
                "property_name",
            ],
            Self::Reference => &[
                "app_id",
                "workspace_id",
                "owner_kind",
                "owner_id",
                "property_name",
                "target_id",
            ],
            Self::Time => &[
                "app_id",
                "workspace_id",
                "owner_kind",
                "owner_id",
                "path_key",
            ],
        }
    }

    /// Query keys mirror the current projection, then bound the validity interval.
    pub(super) fn indexes(self) -> &'static [&'static [&'static str]] {
        match self {
            Self::Item => &[
                &["app_id", "workspace_id", "alive", "title_sort", "item_id"],
                &["app_id", "workspace_id", "alive", "item_id"],
                &["file_hash", "app_id", "workspace_id", "item_id"],
            ],
            Self::Edge => &[
                &[
                    "app_id",
                    "workspace_id",
                    "parent_id",
                    "relation",
                    "alive",
                    "position",
                    "edge_sort",
                ],
                &[
                    "app_id",
                    "workspace_id",
                    "child_id",
                    "relation",
                    "alive",
                    "edge_id",
                ],
                &["app_id", "workspace_id", "relation", "edge_id"],
            ],
            Self::Type => &[&[
                "app_id",
                "workspace_id",
                "type_id",
                "owner_kind",
                "owner_id",
            ]],
            Self::Property => &[&[
                "app_id",
                "workspace_id",
                "path_key",
                "value_kind",
                "value_hash",
                "owner_kind",
                "owner_id",
            ]],
            Self::Presence => &[&[
                "app_id",
                "workspace_id",
                "property_name",
                "owner_kind",
                "owner_id",
            ]],
            Self::Reference => &[&[
                "app_id",
                "workspace_id",
                "property_name",
                "target_id",
                "owner_kind",
                "owner_id",
            ]],
            Self::Time => &[&[
                "app_id",
                "workspace_id",
                "owner_kind",
                "path_key",
                "time_key",
                "owner_id",
            ]],
            Self::Definition => &[&["app_id", "workspace_id", "kind", "name", "item_id"]],
        }
    }
}

/// Validated inside the same short snapshot as every query, admission and probe.
#[derive(Clone, Debug)]
pub(super) struct QuerySource {
    input: Option<RetainedItemInput>,
    version: ItemReadVersion,
}

impl QuerySource {
    /// Pure current builders do not require a database or a historical context.
    pub(super) fn current() -> Self {
        Self {
            input: None,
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
        let version = match point {
            ItemReadPoint::Current => retained_inputs::current_version(tx, key).await?,
            ItemReadPoint::Retained(input) => retained_inputs::validate(tx, key, input).await?,
        };
        Ok(Self {
            input: match point {
                ItemReadPoint::Current => None,
                ItemReadPoint::Retained(input) => Some(input.clone()),
            },
            version,
        })
    }

    pub(super) fn version(&self) -> &ItemReadVersion {
        &self.version
    }

    pub(super) fn retention_id(&self) -> Option<&str> {
        self.input.as_ref().map(|input| input.retention_id.as_str())
    }

    pub(super) fn table(&self, table: QueryTable) -> TableRef {
        if self.input.is_none() {
            return Alias::new(table.name()).into_table_ref();
        }
        self.table_as(table, table.name())
    }

    pub(super) fn table_as(&self, table: QueryTable, alias: &str) -> TableRef {
        let Some(input) = &self.input else {
            return Alias::new(table.name())
                .into_table_ref()
                .alias(Alias::new(alias));
        };
        let head = input.version.change_head as i64;
        if table == QueryTable::Item {
            // Item upserts retain the stable primary key, including tombstones.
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
                let value = if table.primary().contains(column) {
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
                .and_where(current("app_id").eq(&input.space.app_id))
                .and_where(current("workspace_id").eq(&input.space.workspace_id))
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
                .and_where(Expr::col(Alias::new("app_id")).eq(&input.space.app_id))
                .and_where(Expr::col(Alias::new("workspace_id")).eq(&input.space.workspace_id))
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
