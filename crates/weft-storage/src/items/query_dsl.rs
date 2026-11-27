//! Scalar query templates shared by graph, selection, date and source-path reads.
use super::{DateRelationStep, graph_queries};
use super::{
    ItemError, ItemGroupKey, ItemPropertyOperator, ItemResult, ItemSpaceKey,
    eav::{self, Value},
    physical_keys,
    query_source::{OwnerRef, QuerySource, QueryTable},
};
use crate::repository::db;
use sea_orm::{
    ConnectionTrait, DatabaseTransaction, DbBackend,
    sea_query::{
        Alias, BinOper, Cond, Expr, ExprTrait, Func, IntoCondition, IntoIden, IntoTableRef,
        JoinType, Order, Query, SelectStatement, TableRef, UnionType,
    },
};
use sea_orm::{
    Statement,
    sea_query::{ExplainStatement, PostgresQueryBuilder, SqliteQueryBuilder},
};

pub(super) fn col(alias: &str, name: &str) -> Expr {
    Expr::col((Alias::new(alias), Alias::new(name)))
}

impl super::ItemSortDirection {
    pub(super) fn sql_order(self) -> Order {
        match self {
            Self::Asc => Order::Asc,
            Self::Desc => Order::Desc,
        }
    }

    pub(super) fn after(self, key: Expr, saved: Expr) -> Expr {
        match self {
            Self::Asc => key.gt(saved),
            Self::Desc => key.lt(saved),
        }
    }
}

/// The query templates only need named SELECT sources and ordinary, fenced,
/// or inline CTEs. SeaQuery still quotes all identifiers and binds the values.
pub(super) fn rows(table: &str, alias: &str) -> SelectStatement {
    Query::select()
        .from_as(Alias::new(table), Alias::new(alias))
        .take()
}
pub(super) fn field(table: &str, key: &str) -> SelectStatement {
    Query::select()
        .column(Alias::new(key))
        .from(Alias::new(table))
        .take()
}
pub(super) fn cte(name: &str, query: SelectStatement) -> sea_orm::sea_query::CommonTableExpression {
    sea_orm::sea_query::CommonTableExpression::new()
        .table_name(Alias::new(name))
        .query(query)
        .to_owned()
}
pub(super) trait BindRelations {
    fn define(&mut self, name: &str, query: SelectStatement) -> &mut Self;
    fn materialize(&mut self, name: &str, query: SelectStatement) -> &mut Self;
    fn inline(&mut self, name: &str, query: SelectStatement) -> &mut Self;
}
impl BindRelations for sea_orm::sea_query::WithClause {
    fn define(&mut self, name: &str, query: SelectStatement) -> &mut Self {
        self.cte(cte(name, query))
    }
    fn materialize(&mut self, name: &str, query: SelectStatement) -> &mut Self {
        self.cte(cte(name, query).materialized(true).to_owned())
    }
    fn inline(&mut self, name: &str, query: SelectStatement) -> &mut Self {
        self.cte(cte(name, query).materialized(false).to_owned())
    }
}

/// Use the index-driven arm only while its candidate scan fits the frontier.
/// Both arms run in the same snapshot and the fallback always sees all rows.
pub(super) fn bounded_driver(
    name: &str,
    mut candidates: SelectStatement,
    mut small: SelectStatement,
    mut complete: SelectStatement,
) -> SelectStatement {
    let overflow = Query::select()
        .expr(Expr::Constant(1.into()))
        .from(Alias::new(name))
        .offset(4096)
        .limit(1)
        .take();
    small.and_where(Expr::exists(overflow.clone()).eq(Expr::Constant(false.into())));
    complete.and_where(Expr::exists(overflow).eq(Expr::Constant(true.into())));
    let mut with = sea_orm::sea_query::WithClause::new();
    with.materialize(name, candidates.limit(4097).take());
    small.union(UnionType::All, complete).with_cte(with).take()
}

pub(super) fn count_rows(
    mut rows: SelectStatement,
    mode: super::DateCountMode,
    alias: &str,
) -> SelectStatement {
    if let super::DateCountMode::Threshold { threshold } = mode {
        rows.limit(u64::from(threshold) + 1);
    }
    Query::select()
        .expr_as(Expr::val(1).count(), "n")
        .from_subquery(rows, Alias::new(alias))
        .take()
}

pub(super) const ITEM_SUMMARY: [&str; 8] = [
    "item_id",
    "kind",
    "types",
    "title",
    "file_hash",
    "file_size",
    "media_type",
    "alive",
];

pub(super) fn item_summary(query: &mut SelectStatement, alias: &str) {
    for column in ITEM_SUMMARY {
        query.expr_as(col(alias, column), Alias::new(column));
    }
}

pub(super) const EDGE_SUMMARY: [&str; 7] = [
    "edge_id",
    "parent_id",
    "child_id",
    "types",
    "name",
    "position",
    "properties",
];

pub(super) fn edge_summary(query: &mut SelectStatement, alias: &str) {
    for column in EDGE_SUMMARY {
        query.expr_as(col(alias, column), Alias::new(format!("edge_{column}")));
    }
    query.expr_as(
        physical_keys::name_value(col(alias, "relation_id")),
        "edge_relation",
    );
}

fn call(name: &str, args: impl IntoIterator<Item = Expr>) -> Expr {
    Func::cust(Alias::new(name)).args(args).into()
}

fn bytes(backend: DbBackend, text: Expr) -> Expr {
    if backend == DbBackend::Sqlite {
        text.cast_as("BLOB")
    } else {
        call("convert_to", [text, Expr::Constant("UTF8".into())])
    }
}

pub(super) fn float_data(backend: DbBackend, real: Expr) -> Expr {
    let text = if backend == DbBackend::Sqlite {
        call("printf", [Expr::Constant("%!.26g".into()), real])
    } else {
        real.cast_as("text")
    };
    bytes(backend, text)
}

pub(super) fn tuple_data(backend: DbBackend, table: QueryTable, alias: &str) -> (Expr, Expr, Expr) {
    let field = |name| col(alias, name);
    let lit = |s: &str| Expr::Constant(s.to_owned().into());
    match table {
        QueryTable::String => {
            let prefix = field("value_key");
            let hex = if backend == DbBackend::Sqlite {
                call("lower", [call("hex", [prefix])])
            } else {
                call("encode", [prefix, lit("hex")])
            };
            let anchor = bytes(
                backend,
                hex.binary(BinOper::Custom("||"), lit(":"))
                    .binary(BinOper::Custom("||"), field("slot").cast_as("text")),
            );
            (lit("string"), eav::text_bytes(backend, alias), anchor)
        }
        QueryTable::Real => {
            // Select lossless decimal text only at the heterogeneous group
            // boundary. Predicates and group ordering stay native doubles.
            let real = field("value_real");
            let data = float_data(backend, real);
            (lit("float"), data.clone(), data)
        }
        QueryTable::Integer => {
            let hi = field("value_hi");
            let n = field("value_int");
            let min = Expr::Constant(i64::MIN.into());
            let flipped = if backend == DbBackend::Sqlite {
                n.clone().bit_or(min.clone()).sub(n.clone().bit_and(min))
            } else {
                n.clone()
                    .binary(BinOper::Custom("#"), min.cast_as("bigint"))
            };
            let ordered: Expr = Expr::case(hi.clone().eq(0), flipped)
                .finally(n.clone())
                .into();
            let hex = if backend == DbBackend::Sqlite {
                call("printf", [lit("%016x"), ordered])
            } else {
                call(
                    "lpad",
                    [
                        call("to_hex", [ordered]),
                        Expr::Constant(16.into()),
                        lit("0"),
                    ],
                )
            };
            let digits = hi
                .clone()
                .cast_as("text")
                .binary(BinOper::Custom("||"), hex);
            let kind = Expr::case(hi.clone().eq(-2), lit("null"))
                .case(hi.clone().eq(-1), lit("bool"))
                .finally(lit("integer"))
                .into();
            let data = bytes(
                backend,
                Expr::case(hi.clone().eq(-2), lit(""))
                    .case(hi.eq(-1), n.cast_as("text"))
                    .finally(digits)
                    .into(),
            );
            (kind, data.clone(), data)
        }
        _ => unreachable!("only scalar value tables expose heterogeneous group rows"),
    }
}

fn scalar_rows(input: &QuerySource, table: QueryTable) -> SelectStatement {
    let (kind, data, anchor) = tuple_data(input.backend(), table, "v");
    Query::select()
        .columns(
            ["space_id", "owner_kind", "owner_key", "path_id"]
                .map(|name| (Alias::new("v"), Alias::new(name))),
        )
        .expr_as(kind, Alias::new("value_kind"))
        .expr_as(data, Alias::new("value_data"))
        .expr_as(anchor, Alias::new("entry_key"))
        .from(input.table_as(table, "v"))
        .to_owned()
}

/// Only polymorphic enumeration needs a UNION. A scalar filter picks its
/// declared physical domain and binds native values directly.
pub(super) fn scalars(input: &QuerySource, alias: &str) -> TableRef {
    let all = scalar_union(|table| scalar_rows(input, table));
    TableRef::SubQuery(Box::new(all), Alias::new(alias).into_iden())
}

fn scalar_union(branch: impl Fn(QueryTable) -> SelectStatement) -> SelectStatement {
    let [mut integer, real, string] = eav::TABLES.map(branch);
    integer
        .union(UnionType::All, real)
        .union(UnionType::All, string)
        .take()
}

/// Keep each correlated probe inside the compound SELECT. SQLite cannot push
/// a selectivity hint through an outer predicate on a UNION ALL subquery.
pub(super) fn scalar_witness(
    input: &QuerySource,
    alias: &str,
    owner: &OwnerRef,
    path_id: Expr,
    residual: impl Fn(QueryTable) -> Option<Expr>,
) -> SelectStatement {
    scalar_union(|table| {
        let mut row = Query::select();
        row.expr(Expr::Constant(1.into()))
            .from(input.table_as(table, alias))
            .cond_where(input.scalar_owner_match(alias, owner))
            .and_where(col(alias, "path_id").eq(path_id.clone()));
        if let Some(test) = residual(table) {
            row.and_where(test);
        }
        row
    })
}

/// Resolve the logical path once so three physical witnesses do not triple
/// the caller's bindings for the path and its hash.
pub(super) fn scalar_path_witness(
    input: &QuerySource,
    alias: &str,
    owner: &OwnerRef,
    path: &[String],
    residual: impl Fn(QueryTable) -> Option<Expr>,
) -> ItemResult<SelectStatement> {
    let dictionary = physical_keys::path_query(owner.space(), path)?;
    let witness = scalar_witness(input, alias, owner, col("scalar_path", "path_id"), residual);
    Ok(Query::select()
        .expr(Expr::Constant(1.into()))
        .from_subquery(dictionary, "scalar_path")
        // Preserve the whole compound as a scalar test; SQLite can otherwise
        // hoist a bare EXISTS into the surrounding dictionary join.
        .and_where(Expr::exists(witness).eq(Expr::Constant(true.into())))
        .take())
}

pub(super) fn property_group(
    input: &QuerySource,
    owner: &OwnerRef,
    path: &[String],
    group: &ItemGroupKey,
) -> ItemResult<Expr> {
    let alias = "group_value";
    match group {
        ItemGroupKey::Scalar { value } => {
            let value = Value::from_scalar(value)?;
            let q = Query::select()
                .expr(Expr::Constant(1.into()))
                .from(input.table_as(value.table(), alias))
                .cond_where(input.scalar_owner_match(alias, owner))
                .and_where(col(alias, "path_id").eq(physical_keys::path_expr(owner.space(), path)?))
                .cond_where(value.condition(alias, ItemPropertyOperator::Eq)?)
                .take();
            Ok(Expr::exists(q))
        }
        ItemGroupKey::Missing => Ok(Expr::not_exists(scalar_path_witness(
            input,
            alias,
            owner,
            path,
            |_| None,
        )?)),
        _ => Err(ItemError::InvalidPage),
    }
}

pub(super) fn float_order(backend: DbBackend, kind: Expr, data: Expr) -> Expr {
    let number = if backend == DbBackend::Sqlite {
        data.cast_as("REAL")
    } else {
        call("convert_from", [data, Expr::Constant("UTF8".into())]).cast_as("float8")
    };
    Expr::case(kind.eq(Expr::Constant("float".into())), number)
        .finally(Expr::Constant(0.0.into()))
        .into()
}

/// Cursors hold the physical scalar witness, with a bounded prefix and a
/// nonnegative collision ordinal for strings. Full values stay in the snapshot.
pub(super) fn valid_group_anchor(kind: &str, value: &[u8]) -> bool {
    let Ok(text) = std::str::from_utf8(value) else {
        return false;
    };
    match kind {
        "string" => text.split_once(':').is_some_and(|(key, slot)| {
            key.len() <= 128
                && key.len().is_multiple_of(2)
                && key
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                && slot
                    .parse::<u32>()
                    .is_ok_and(|n| n.to_string() == slot && (n == 0 || key.len() == 128))
        }),
        "float" => text.len() <= 40 && text.parse::<f64>().is_ok_and(f64::is_finite),
        "null" | "bool" | "integer" => {
            super::selection_queries::groups::scalar(kind, value).is_ok()
        }
        _ => false,
    }
}

pub(super) use super::value_lookup::lookup as lookup_hash;

pub(super) async fn explain(
    tx: &DatabaseTransaction,
    select: SelectStatement,
) -> ItemResult<Vec<String>> {
    let backend = tx.get_database_backend();
    let explain = ExplainStatement::new().statement(select);
    let ((sql, values), column) = match backend {
        DbBackend::Sqlite => (explain.query_plan().build(SqliteQueryBuilder), "detail"),
        DbBackend::Postgres => (explain.build(PostgresQueryBuilder), "QUERY PLAN"),
        _ => return Err(ItemError::Schema),
    };
    if values.0.len() > graph_queries::MAX_BINDINGS {
        return Err(ItemError::InvalidPage);
    }
    let rows = db!(tx.query_all_raw(Statement::from_sql_and_values(backend, sql, values.0)))?;
    rows.into_iter()
        .map(|row| row.try_get("", column).map_err(ItemError::from))
        .collect()
}

impl super::ItemGroupSelector {
    pub(super) fn traversal(&self) -> Option<(&[DateRelationStep], super::DateSourceOwner)> {
        match self {
            Self::Property { source, .. } => source.traversal(),
            Self::Target { steps } => Some((steps, super::DateSourceOwner::Target)),
        }
    }
}

pub(super) struct Witness {
    pub kind: super::DateSourceOwner,
    pub alias: String,
}
impl Witness {
    pub(super) fn owner(&self) -> OwnerRef {
        match self.kind {
            super::DateSourceOwner::Edge => OwnerRef::edge(&self.alias),
            super::DateSourceOwner::Target => OwnerRef::item(&self.alias),
        }
    }
    pub(super) fn name(&self) -> &'static str {
        match self.kind {
            super::DateSourceOwner::Edge => "edge",
            super::DateSourceOwner::Target => "item",
        }
    }
    pub(super) fn group(
        &self,
        input: &QuerySource,
        group: &super::ItemGroupConstraint,
    ) -> ItemResult<Expr> {
        self.group_key(input, &group.selector, &group.key)
    }
    pub(super) fn group_key(
        &self,
        input: &QuerySource,
        selector: &super::ItemGroupSelector,
        key: &ItemGroupKey,
    ) -> ItemResult<Expr> {
        match (selector, key) {
            (super::ItemGroupSelector::Property { path, .. }, key) => {
                property_group(input, &self.owner(), path, key)
            }
            (super::ItemGroupSelector::Target { .. }, ItemGroupKey::Target { id }) => {
                Ok(self.owner().uuid().eq(physical_keys::uuid_bytes(id)?))
            }
            (super::ItemGroupSelector::Target { .. }, ItemGroupKey::Missing) => {
                Ok(Expr::val(false))
            }
            _ => Err(ItemError::InvalidPage),
        }
    }
}

/// Names of the exact SQL witnesses for a path. A common path prefix keeps
/// its original edge identity when a group's remaining suffix diverges.
pub(super) struct BoundPath {
    start: String,
    steps: Vec<(String, String)>,
}
impl BoundPath {
    pub(super) fn new(start: &str, prefix: &str, count: usize) -> Self {
        Self {
            start: start.into(),
            steps: (0..count)
                .map(|i| (format!("{prefix}_e{i}"), format!("{prefix}_t{i}")))
                .collect(),
        }
    }
    pub(super) fn owner(&self, count: usize, kind: super::DateSourceOwner) -> ItemResult<Witness> {
        let alias = match (count.checked_sub(1), kind) {
            (None, super::DateSourceOwner::Target) => &self.start,
            (Some(i), super::DateSourceOwner::Target) => {
                &self.steps.get(i).ok_or(ItemError::InvalidPage)?.1
            }
            (Some(i), super::DateSourceOwner::Edge) => {
                &self.steps.get(i).ok_or(ItemError::InvalidPage)?.0
            }
            _ => return Err(ItemError::InvalidPage),
        };
        Ok(Witness {
            kind,
            alias: alias.clone(),
        })
    }
    pub(super) fn qualify(
        &self,
        graph: Graph<'_>,
        q: &mut SelectStatement,
        steps: &[DateRelationStep],
    ) -> ItemResult<()> {
        for ((edge, target), step) in self.steps.iter().zip(steps) {
            q.cond_where(step.predicates(graph.input, graph.key, edge, target)?);
        }
        Ok(())
    }
    pub(super) fn branch(
        &self,
        graph: Graph<'_>,
        common: usize,
        steps: &[DateRelationStep],
        start: &str,
        prefix: &str,
    ) -> ItemResult<(SelectStatement, Self)> {
        let origin = self.owner(common, super::DateSourceOwner::Target)?;
        let mut q = Query::select();
        q.expr(Expr::val(1))
            .from(graph.input.table_as(QueryTable::Item, start))
            .cond_where(graph.live(start))
            .and_where(col(start, "item_id").eq(origin.owner().uuid()));
        graph.follow(&mut q, start, &steps[common..], prefix)?;
        let mut path = Self::new(start, prefix, steps.len() - common);
        path.steps.splice(..0, self.steps[..common].iter().cloned());
        Ok((q, path))
    }
}

pub(super) fn common_prefix(a: &[DateRelationStep], b: &[DateRelationStep]) -> usize {
    a.iter()
        .zip(b)
        .take_while(|(a, b)| a.relation == b.relation && a.direction == b.direction)
        .count()
}

pub(super) fn canonical_set<T: serde::Serialize>(values: &mut Vec<T>) -> ItemResult<()> {
    let mut keyed = values
        .drain(..)
        .map(|value| {
            serde_json::to_vec(&value)
                .map(|key| (key, value))
                .map_err(|_| ItemError::InvalidPage)
        })
        .collect::<ItemResult<Vec<_>>>()?;
    keyed.sort_by(|a, b| a.0.cmp(&b.0));
    keyed.dedup_by(|a, b| a.0 == b.0);
    values.extend(keyed.into_iter().map(|(_, value)| value));
    Ok(())
}

pub(super) const MAX_CURSOR: usize = 4096;

pub(super) fn validate_page(after: &str, limit: u32) -> ItemResult<()> {
    if after.len() > MAX_CURSOR || !(1..=super::MAX_ITEM_PAGE).contains(&limit) {
        return Err(ItemError::InvalidPage);
    }
    Ok(())
}

pub(super) fn decode<T: serde::de::DeserializeOwned>(text: &str) -> ItemResult<T> {
    if text.len() > MAX_CURSOR {
        return Err(ItemError::InvalidPage);
    }
    serde_json::from_str(text).map_err(|_| ItemError::InvalidPage)
}

pub(super) fn encode(value: &impl serde::Serialize, too_large: ItemError) -> ItemResult<String> {
    let data = serde_json::to_string(value).map_err(|_| ItemError::InvalidPage)?;
    if data.len() > MAX_CURSOR {
        return Err(too_large);
    }
    Ok(data)
}

/// Cursor identity binds the operation, its space and its normalized request.
pub(super) fn fingerprint(value: &impl serde::Serialize) -> ItemResult<String> {
    let bytes = serde_json::to_vec(value).map_err(|_| ItemError::InvalidPage)?;
    Ok(blake3::hash(&bytes).to_hex().to_string())
}

/// All paged selection templates bind their position to one normalized request
/// and snapshot. Their payloads still validate their own sort/resume witnesses.
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PageCursor<P, const VERSION: u8> {
    version: u8,
    pub binding: String,
    pub stamp: super::ItemReadVersion,
    pub position: P,
    pub done: bool,
}

impl<P, const V: u8> PageCursor<P, V>
where
    P: Default + serde::Serialize + serde::de::DeserializeOwned,
{
    pub(super) fn new(
        after: &str,
        binding: String,
        stamp: super::ItemReadVersion,
    ) -> ItemResult<Self> {
        if after.is_empty() {
            return Ok(Self {
                version: V,
                binding,
                stamp,
                position: P::default(),
                done: false,
            });
        }
        let cursor: Self = decode(after)?;
        if cursor.version != V || cursor.binding != binding || cursor.stamp != stamp {
            return Err(ItemError::StaleVersion);
        }
        Ok(cursor)
    }
    pub(super) fn encode(&self) -> ItemResult<String> {
        encode(self, ItemError::Capacity)
    }
}

impl<P, const V: u8> PageCursor<P, V> {
    /// Reserve the envelope and escaped cursor before returning complete
    /// entries. Only emitted rows may advance the continuation.
    pub(super) fn page<T: serde::Serialize>(
        &mut self,
        rows: Vec<sea_orm::QueryResult>,
        limit: u32,
        entry: impl Fn(&sea_orm::QueryResult) -> ItemResult<T>,
        advance: impl Fn(&sea_orm::QueryResult, &T) -> ItemResult<P>,
    ) -> ItemResult<Vec<T>> {
        self.done = rows.len() <= limit as usize;
        let mut entries = Vec::with_capacity(rows.len().min(limit as usize));
        let mut bytes = 16 * 1024;
        for row in rows.iter().take(limit as usize) {
            let entry = entry(row)?;
            let size =
                super::transport::bounded_json(&entry, super::MAX_ITEM_PAGE_BYTES)?.len() + 1;
            if bytes + size > super::MAX_ITEM_PAGE_BYTES {
                if entries.is_empty() {
                    return Err(ItemError::Capacity);
                }
                self.done = false;
                break;
            }
            self.position = advance(row, &entry)?;
            entries.push(entry);
            bytes += size;
        }
        Ok(entries)
    }
}

/// Bound all phases of one query to the same read transaction and dictionary.
#[derive(Clone, Copy)]
pub(super) struct Snapshot<'a> {
    pub tx: &'a DatabaseTransaction,
    pub input: &'a QuerySource,
    pub key: &'a ItemSpaceKey,
}

impl Snapshot<'_> {
    pub async fn all(self, query: &SelectStatement) -> ItemResult<Vec<sea_orm::QueryResult>> {
        graph_queries::require_bindings(self.input.backend(), query)?;
        Ok(db!(self.tx.query_all(query))?)
    }
}

/// Live reads share one request admission, expected stamp,
/// transaction and typed execution method. Checked variants accept the caller's
/// expected version when the request itself carries none.
macro_rules! snapshot_reads {
    (@request $request:ident, $check:ident($field:ident)) => {{ $check($request.$field)?; $request }};
    (@request $request:ident, in_snapshot) => { $request };
    (@request $request:ident, $normalize:ident) => { $request.$normalize()? };
    (@request $request:ident) => {{ $request.validate()?; $request }};
    (@version $request:ident) => { None };
    (@version $request:ident, $($field:ident).+) => { Some(&$request.$($field).+) };
    (@checked [] $($unused:tt)*) => {};
    (@checked [$name:ident] ($ty:ty, $reply:ty, $handler:ident) $($admit:tt)*) => {
        pub async fn $name(&self, key: &ItemSpaceKey, expected: &ItemReadVersion, request: &$ty) -> ItemResult<$reply> {
            let request = query_dsl::snapshot_reads!(@request request $($admit)*);
            self.read_item_query(key, Some(expected), async |read| request.$handler(read).await).await
        }
    };
    ($($(#[$attr:meta])* $name:ident $(/ $checked_read:ident)? ($ty:ty) -> $reply:ty : $handler:ident $(, $($field:ident).+)? $(=> $normalize:ident $(($checked:ident))?)? ;)+) => {$(
        $(#[$attr])*
        pub async fn $name(
            &self,
            key: &ItemSpaceKey,
            request: &$ty,
        ) -> ItemResult<$reply> {
            let request = query_dsl::snapshot_reads!(@request request $(, $normalize $(($checked))?)?);
            let expected = query_dsl::snapshot_reads!(@version request $(, $($field).+)?);
            self.read_item_query(key, expected, async |read| request.$handler(read).await).await
        }
        query_dsl::snapshot_reads!(@checked [$($checked_read)?] ($ty, $reply, $handler) $(, $normalize $(($checked))?)?);
    )+};
}
pub(super) use snapshot_reads;

impl crate::Store {
    /// Admission, version checks and execution share a single read snapshot,
    /// which must also be closed explicitly on OPFS.
    pub(in crate::items) async fn read_item_query<T>(
        &self,
        key: &ItemSpaceKey,

        expected: Option<&super::ItemReadVersion>,
        operation: impl AsyncFnOnce(Snapshot<'_>) -> ItemResult<T>,
    ) -> ItemResult<T> {
        let tx = self.item_query_snapshot().await?;
        let result = async {
            let source = QuerySource::resolve(&tx, key).await?;
            if expected.is_some_and(|expected| source.version() != expected) {
                return Err(ItemError::StaleVersion);
            }
            // Backend query construction must not enlarge the caller's async
            // frame; one allocation per snapshot is independent of row count.
            Box::pin(operation(Snapshot {
                tx: &tx,
                input: &source,

                key,
            }))
            .await
        }
        .await;
        super::queries::finish_read(tx, result).await
    }
}

pub(super) async fn count(
    tx: &DatabaseTransaction,
    query: &SelectStatement,
    mode: super::DateCountMode,
) -> ItemResult<super::DateCount> {
    graph_queries::require_bindings(tx.get_database_backend(), query)?;
    let row = db!(tx.query_one(query))?.ok_or(ItemError::Schema)?;
    let n: i64 = row.try_get("", "n")?;
    let value = u64::try_from(n).map_err(|_| ItemError::Schema)?;
    let exact = match mode {
        super::DateCountMode::Exact => true,
        super::DateCountMode::Threshold { threshold } => value <= u64::from(threshold),
    };
    Ok(super::DateCount { value, exact })
}

pub(super) fn item_matches(
    input: &QuerySource,
    key: &ItemSpaceKey,
    query: &super::ItemQuery,
    unit: &str,
) -> ItemResult<sea_orm::sea_query::Cond> {
    Ok(sea_orm::sea_query::Cond::all()
        .add(graph_queries::date_item_predicate(
            input,
            &super::ItemPredicate::Scope {
                scope: query.scope.clone(),
            },
            key,
            unit,
        )?)
        .add(graph_queries::date_item_predicate(
            input,
            &query.predicate,
            key,
            unit,
        )?))
}

impl DateRelationStep {
    pub(super) fn exists(&self, target: super::ItemPredicate) -> super::ItemPredicate {
        super::ItemPredicate::Exists {
            relation: self.relation.clone(),
            direction: self.direction,
            edge_predicate: self.edge_predicate.clone(),
            target_predicate: Box::new(target),
        }
    }
    pub(super) fn endpoints(&self) -> (&'static str, &'static str) {
        match self.direction {
            super::ItemRelationDirection::Outgoing => ("parent_key", "child_key"),
            super::ItemRelationDirection::Incoming => ("child_key", "parent_key"),
        }
    }

    pub(super) fn predicates(
        &self,
        input: &QuerySource,
        key: &ItemSpaceKey,
        edge: &str,
        target: &str,
    ) -> ItemResult<sea_orm::sea_query::Cond> {
        Ok(sea_orm::sea_query::Cond::all()
            .add(graph_queries::date_edge_predicate(
                input,
                &self.edge_predicate,
                key,
                edge,
            )?)
            .add(graph_queries::date_item_predicate(
                input,
                &self.target_predicate,
                key,
                target,
            )?))
    }
}

/// Live, scoped graph joins shared by the date, selection and path templates.
/// Ordered joins preserve a bounded driver on SQLite. The same steps and
/// predicate witnesses work in either direction, at either read point.
#[derive(Clone, Copy)]
pub(super) struct Graph<'a> {
    input: &'a QuerySource,
    key: &'a ItemSpaceKey,
    ordered: bool,
}

pub(super) enum ReverseFrom<'a> {
    Outer(&'a str),
    Owner(super::DateSourceOwner, Expr),
}

impl<'a> Graph<'a> {
    pub(super) fn new(input: &'a QuerySource, key: &'a ItemSpaceKey, ordered: bool) -> Self {
        Self {
            input,
            key,
            ordered,
        }
    }

    pub(super) fn live(self, alias: &str) -> Cond {
        self.input
            .scope(self.key, alias)
            .add(col(alias, "alive").eq(Expr::Constant(true.into())))
    }

    pub(super) fn rows(self, table: QueryTable, alias: &str) -> SelectStatement {
        Query::select()
            .from(self.input.table_as(table, alias))
            .cond_where(self.live(alias))
            .take()
    }

    pub(super) fn predicate(
        self,
        item: &str,
        predicate: &super::ItemPredicate,
    ) -> ItemResult<Cond> {
        graph_queries::date_item_predicate(self.input, predicate, self.key, item)
    }

    pub(super) fn matches(self, alias: &str, query: &super::ItemQuery) -> ItemResult<Cond> {
        item_matches(self.input, self.key, query, alias)
    }

    pub(super) fn edge(
        self,
        q: &mut SelectStatement,
        alias: &str,
        relation: &str,
        endpoint: &str,
        id: Expr,
    ) {
        self.join(
            q,
            QueryTable::Edge,
            alias,
            self.relation(alias, relation)
                .add(col(alias, endpoint).eq(id)),
        );
    }

    pub(super) fn value_path(self, alias: &str, path: &[String]) -> ItemResult<Expr> {
        Ok(col(alias, "path_id").eq(physical_keys::path_expr(self.input.space(self.key), path)?))
    }

    pub(super) fn relation(self, alias: &str, name: &str) -> Cond {
        self.live(alias).add(
            col(alias, "relation_id")
                .eq(physical_keys::name_expr(self.input.space(self.key), name)),
        )
    }

    pub(super) fn join(
        self,
        q: &mut SelectStatement,
        table: QueryTable,
        alias: &str,
        condition: Cond,
    ) {
        self.join_relation(q, self.input.table_as(table, alias), condition);
    }

    /// Keep the driver first when requested, including joins to CTEs and subqueries.
    pub(super) fn join_relation(
        self,
        q: &mut SelectStatement,
        table: impl IntoTableRef,
        condition: impl IntoCondition,
    ) {
        if self.ordered {
            q.cross_join(table).cond_where(condition);
        } else {
            q.join(JoinType::InnerJoin, table, condition);
        }
    }

    pub(super) fn item(self, q: &mut SelectStatement, alias: &str, key: &str, value: Expr) {
        self.join(
            q,
            QueryTable::Item,
            alias,
            self.live(alias).add(col(alias, key).eq(value)),
        );
    }

    pub(super) fn follow(
        self,
        q: &mut SelectStatement,
        start: &str,
        steps: &[DateRelationStep],
        prefix: &str,
    ) -> ItemResult<(String, String)> {
        let mut previous = start.to_owned();
        let mut edge = String::new();
        for (i, step) in steps.iter().enumerate() {
            edge = format!("{prefix}_e{i}");
            let target = format!("{prefix}_t{i}");
            let (from, to) = step.endpoints();
            let link = self
                .relation(&edge, &step.relation)
                .add(col(&edge, from).eq(col(&previous, "local_id")));
            self.join(q, QueryTable::Edge, &edge, link);
            self.item(q, &target, "local_id", col(&edge, to));
            q.cond_where(step.predicates(self.input, self.key, &edge, &target)?);
            previous = target;
        }
        Ok((previous, edge))
    }

    pub(super) fn reverse(
        self,
        q: &mut SelectStatement,
        steps: &[DateRelationStep],
        prefix: &str,
        origin: &str,
        start: ReverseFrom<'_>,
    ) -> ItemResult<()> {
        let key = self.reverse_key(q, steps, prefix, start)?;
        self.item(q, origin, "local_id", key);
        Ok(())
    }

    pub(super) fn reverse_key(
        self,
        q: &mut SelectStatement,
        steps: &[DateRelationStep],
        prefix: &str,
        start: ReverseFrom<'_>,
    ) -> ItemResult<Expr> {
        for (i, step) in steps.iter().enumerate().rev() {
            let edge = format!("{prefix}_e{i}");
            let mut target = format!("{prefix}_t{i}");
            let (from, to) = step.endpoints();
            let mut link = self.relation(&edge, &step.relation);
            if i + 1 == steps.len() {
                match &start {
                    ReverseFrom::Outer(alias) => {
                        target = (*alias).to_owned();
                        link = link.add(col(&edge, to).eq(col(&target, "local_id")));
                        // The outer target is already live. The last edge is
                        // the first FROM in this correlated EXISTS.
                        q.from(self.input.table_as(QueryTable::Edge, &edge))
                            .cond_where(link);
                    }
                    ReverseFrom::Owner(super::DateSourceOwner::Target, key) => {
                        self.item(q, &target, "local_id", key.clone());
                        self.join(
                            q,
                            QueryTable::Edge,
                            &edge,
                            link.add(col(&edge, to).eq(col(&target, "local_id"))),
                        );
                    }
                    ReverseFrom::Owner(super::DateSourceOwner::Edge, key) => {
                        self.join(
                            q,
                            QueryTable::Edge,
                            &edge,
                            link.add(col(&edge, "local_id").eq(key.clone())),
                        );
                        self.item(q, &target, "local_id", col(&edge, to));
                    }
                }
            } else {
                self.join(
                    q,
                    QueryTable::Edge,
                    &edge,
                    link.add(col(&edge, to).eq(col(&target, "local_id"))),
                );
            }
            q.cond_where(step.predicates(self.input, self.key, &edge, &target)?);
            let previous = col(&edge, from);
            if i == 0 {
                return Ok(previous);
            }
            self.item(q, &format!("{prefix}_t{}", i - 1), "local_id", previous);
        }
        Err(ItemError::InvalidPage)
    }
}
pub(super) fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    bytes
        .iter()
        .flat_map(|b| {
            [
                DIGITS[(b >> 4) as usize] as char,
                DIGITS[(b & 15) as usize] as char,
            ]
        })
        .collect()
}
pub(super) fn hash_bytes(value: &str) -> ItemResult<Vec<u8>> {
    if value.len() != 64 {
        return Err(ItemError::InvalidPage);
    }
    unhex(value)
}

pub(super) fn unhex(value: &str) -> ItemResult<Vec<u8>> {
    if !value.len().is_multiple_of(2)
        || !value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(ItemError::InvalidPage);
    }
    Ok(value
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| {
            let digit = |b: u8| if b <= b'9' { b - b'0' } else { b - b'a' + 10 };
            (digit(pair[0]) << 4) | digit(pair[1])
        })
        .collect())
}
