//! A finite mapping of metadata query inputs; current queries retain their SQL shape.
#[cfg(all(test, not(target_arch = "wasm32")))]
mod retained_tests;

use super::{
    ItemError, ItemReadPoint, ItemReadVersion, ItemResult, ItemSpaceKey, RetainedItemInput,
    physical_keys::OwnerKind, retained_inputs,
};
use sea_orm::{
    ConnectionTrait, DatabaseTransaction, DbBackend,
    sea_query::{
        Alias, Cond, Expr, ExprTrait, IntoIden, IntoTableRef, JoinType, Query, SelectStatement,
        TableRef, UnionType,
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
            Self::Type => &[
                "space_id",
                "owner_kind",
                "owner_key",
                "type_id",
                "valid_from",
            ],
            Self::ValueRoute => &super::value_lookup::COLUMNS,
            Self::Integer => &super::eav::INT,
            Self::Real => &super::eav::REAL,
            Self::String => &super::eav::STR,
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

    /// History lookups preserve UUID ordering and add direct local-key joins.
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
    input: Option<RetainedItemInput>,
    version: ItemReadVersion,
    // Snapshot-local physical choice; the retained input keeps its owner identity.
    uses_history: bool,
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
            input: None,
            uses_history: false,
            covering_points: false,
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
            backend: tx.get_database_backend(),
            input: match point {
                ItemReadPoint::Current => None,
                ItemReadPoint::Retained(input) => Some(input.clone()),
            },
            version,
            uses_history,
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

    pub(super) fn is_resolved(&self) -> bool {
        self.space_id.is_some()
    }

    pub(super) fn for_rank(&self, ranking: bool) -> std::borrow::Cow<'_, Self> {
        let mut result = std::borrow::Cow::Borrowed(self);
        if ranking && self.backend == DbBackend::Sqlite && !self.uses_history {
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
                let value = if table.primary().contains(column)
                    || matches!(*column, "local_id" | "shuffle_key")
                {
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
        self.indexed_table_as(table, alias)
    }

    /// A candidate scan must expose native columns so predicates can seek both
    /// current and historical indexes. Ordinary Item joins keep their stable-PK
    /// CASE view in `table_as`; join candidates back to that view by local_id.
    pub(super) fn indexed_table_as(&self, table: QueryTable, alias: &str) -> TableRef {
        let Some(input) = self.input.as_ref().filter(|_| self.uses_history()) else {
            return Alias::new(table.name())
                .into_table_ref()
                .alias(Alias::new(alias));
        };
        let head = input.version.change_head as i64;
        let arm = |name: &str| {
            Query::select()
                .columns(
                    table
                        .columns()
                        .iter()
                        .copied()
                        .chain((table == QueryTable::String).then_some("leaf_key"))
                        .map(Alias::new),
                )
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

    /// Put native candidate constraints directly in each retained UNION arm.
    /// Historical validity is a residual fence: SQLite must not replace a
    /// selective filename/hash seek with the broad retirement range index.
    /// The supplied SELECT includes projections and complete space/candidate
    /// conditions, but no FROM clause.
    pub(super) fn indexed_select(
        &self,
        table: QueryTable,
        alias: &str,
        mut select: SelectStatement,
    ) -> SelectStatement {
        select.from_as(Alias::new(table.name()), Alias::new(alias));
        let Some(input) = self.input.as_ref().filter(|_| self.uses_history()) else {
            return select;
        };
        let column = |name: &str| Expr::col((Alias::new(alias), Alias::new(name)));
        let head = input.version.change_head as i64;
        let mut history = select.clone();
        select.and_where(column("valid_from").lte(head));
        let visible = Cond::all()
            .add(column("input_epoch").eq(&input.version.epoch))
            .add(column("valid_from").lte(head))
            .add(column("valid_to").gt(head));
        history
            .from_clear()
            .from_as(Alias::new(table.history()), Alias::new(alias))
            .and_where(
                Expr::case(visible, Expr::Constant(true.into()))
                    .finally(Expr::Constant(false.into()))
                    .into(),
            );
        select.union(UnionType::All, history);
        select
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod indexed_tests {
    use super::*;
    use crate::{
        Store,
        items::{path_leaf, physical_keys},
    };
    use sea_orm::{
        Statement,
        sea_query::{
            CommonTableExpression, ExplainStatement, Order, SelectStatement, SqliteQueryBuilder,
            WithClause,
        },
    };

    fn historical(space_id: i64, key: &ItemSpaceKey) -> QuerySource {
        let version = ItemReadVersion {
            epoch: "path-leaf-test".into(),
            change_head: 1,
        };
        QuerySource {
            backend: DbBackend::Sqlite,
            input: Some(RetainedItemInput {
                database_id: "test".into(),
                space: key.clone(),
                version: version.clone(),
                retention_id: "test".into(),
            }),
            version,
            uses_history: true,
            covering_points: false,
            space_id: Some(Some(space_id)),
        }
    }

    #[test]
    fn item_candidates_use_native_columns_without_changing_regular_item_joins() {
        let key = ItemSpaceKey {
            app_id: "test".into(),
            workspace_id: "test".into(),
        };
        let input = historical(1, &key);
        let candidate = Query::select()
            .column((Alias::new("i"), Alias::new("local_id")))
            .from(input.indexed_table_as(QueryTable::Item, "i"))
            .and_where(Expr::col((Alias::new("i"), Alias::new("file_hash"))).eq("abc"))
            .to_owned();
        for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
            let sql = backend.build(&candidate).sql;
            assert!(sql.contains("UNION ALL"), "{sql}");
            assert!(sql.contains("\"valid_from\" <="), "{sql}");
            assert!(sql.contains("\"valid_to\" >"), "{sql}");
            assert!(sql.contains("\"input_epoch\" ="), "{sql}");
            assert!(!sql.contains("CASE"), "{sql}");
            let regular = Query::select()
                .expr(Expr::Constant(1_i32.into()))
                .from(input.table_as(QueryTable::Item, "i"))
                .to_owned();
            assert!(backend.build(&regular).sql.contains("CASE"));
        }
        let current = QuerySource::current();
        for table in QueryTable::ALL {
            assert_eq!(
                current.indexed_table_as(table, "v"),
                current.table_as(table, "v")
            );
        }
    }

    fn leaf_candidates(
        input: &QuerySource,
        key: &ItemSpaceKey,
        value: &str,
        prefix: bool,
    ) -> SelectStatement {
        let raw = Query::select()
            .columns(["space_id", "owner_key"].map(Alias::new))
            .cond_where(input.scope(key, "p"))
            .and_where(
                Expr::col((Alias::new("p"), Alias::new("owner_kind")))
                    .eq(Expr::Constant(0_i64.into())),
            )
            .cond_where(
                path_leaf::condition(
                    input,
                    "p",
                    &["path".into()],
                    value,
                    prefix,
                    input.dictionary_space(key),
                )
                .unwrap(),
            )
            .to_owned();
        let raw = input.indexed_select(QueryTable::String, "p", raw);
        let rows = CommonTableExpression::new()
            .table_name(Alias::new("filename_rows"))
            .materialized(true)
            .query(raw)
            .to_owned();
        Query::select()
            .distinct()
            .columns(["space_id", "owner_key"].map(Alias::new))
            .from(Alias::new("filename_rows"))
            .with_cte(WithClause::new().cte(rows).to_owned())
            .to_owned()
    }

    #[tokio::test]
    async fn retained_leaf_seek_keeps_full_residuals_and_excludes_nul() {
        let store = Store::open("sqlite::memory:").await.unwrap();
        let tx = store.item_query_snapshot().await.unwrap();
        let key = ItemSpaceKey {
            app_id: "leaf-index".into(),
            workspace_id: "test".into(),
        };
        let space_id = physical_keys::ensure_space(&tx, &key).await.unwrap();
        let path_id = physical_keys::intern_path(&tx, space_id, &["path".into()])
            .await
            .unwrap();
        let name = format!("{}.mkv", "a".repeat(64));
        for (owner, history, value) in [
            (1_i64, false, format!("root/{}.other", "a".repeat(64))),
            (2, false, format!("root/{name}")),
            (3, true, format!("old/{name}")),
            (4, false, format!("root/{name}\0suffix")),
            (5, true, format!("root\0/{name}")),
            (6, false, "目录/界\\片.mkv".into()),
            (7, true, "旧/界\\片.mkv".into()),
            (8, false, "root/".into()),
            (9, true, "".into()),
            (10, false, "\0".into()),
            (11, true, format!("expired/{name}")),
            (12, true, format!("other-epoch/{name}")),
            (13, false, format!("future/{name}")),
            (14, true, format!("future-history/{name}")),
        ] {
            let mut columns: Vec<_> = QueryTable::String
                .columns()
                .iter()
                .map(|name| Alias::new(*name))
                .collect();
            let (prefix, suffix) = value.as_bytes().split_at(value.len().min(64));
            let mut values: Vec<Expr> = vec![
                space_id.into(),
                path_id.into(),
                prefix.to_vec().into(),
                0_i64.into(),
                owner.into(),
                0_i64.into(),
                suffix.to_vec().into(),
                if owner >= 13 { 2_i64 } else { 0_i64 }.into(),
            ];
            if history {
                columns.extend(["input_epoch", "valid_to", "history_bytes"].map(Alias::new));
                values.extend([
                    if owner == 12 {
                        "other-epoch"
                    } else {
                        "path-leaf-test"
                    }
                    .into(),
                    if owner == 11 { 1_i64 } else { 3_i64 }.into(),
                    0_i64.into(),
                ]);
            }
            let table = if history {
                QueryTable::String.history()
            } else {
                QueryTable::String.name().into()
            };
            let insert = Query::insert()
                .into_table(Alias::new(table))
                .columns(columns)
                .values_panic(values)
                .to_owned();
            tx.execute(&insert).await.unwrap();
        }
        let input = historical(space_id, &key);
        for (value, prefix, expected) in [
            (name.as_str(), false, vec![2_i64, 3]),
            (&name[..64], true, vec![1, 2, 3]),
            ("a", true, vec![1, 2, 3]),
            ("界\\片.mkv", false, vec![6, 7]),
            ("", false, vec![8, 9]),
        ] {
            let query = leaf_candidates(&input, &key, value, prefix);
            let mut owners: Vec<i64> = tx
                .query_all(&query)
                .await
                .unwrap()
                .iter()
                .map(|row| row.try_get("", "owner_key").unwrap())
                .collect();
            owners.sort();
            assert_eq!(owners, expected, "{value:?}, prefix={prefix}");
            let (sql, values) = ExplainStatement::new()
                .statement(query)
                .query_plan()
                .build(SqliteQueryBuilder);
            let plan = tx
                .query_all_raw(Statement::from_sql_and_values(
                    DbBackend::Sqlite,
                    sql,
                    values.0,
                ))
                .await
                .unwrap();
            let details: Vec<String> = plan
                .iter()
                .map(|row| row.try_get("", "detail").unwrap())
                .collect();
            for index in [
                "weft_item_eav_str_path_leaf",
                "weft_item_eav_str_history_path_leaf",
            ] {
                assert!(
                    details.iter().any(|line| line.starts_with("SEARCH p ")
                        && line.contains(index)
                        && line.contains("leaf_key")),
                    "{details:?}"
                );
            }
        }
        // The first key tie is a nonmatch; a page limit cannot suppress owner 2.
        let limited = leaf_candidates(&input, &key, &name, false)
            .order_by(Alias::new("owner_key"), Order::Asc)
            .limit(1)
            .to_owned();
        assert_eq!(
            tx.query_one(&limited)
                .await
                .unwrap()
                .unwrap()
                .try_get::<i64>("", "owner_key")
                .unwrap(),
            2
        );
        tx.rollback().await.unwrap();
        store.close().await.unwrap();
    }
}
