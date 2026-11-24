//! Native scalar keys and lossless, bounded typed projection writes.
use super::{
    ItemError, ItemProperties, ItemPropertyOperator, ItemResult, ItemScalar,
    apply_timing::Phase,
    bulk_insert::{INDEX_LADDER, InsertLadder, build_insert},
    physical_keys::OwnerKey,
    query_source::QueryTable,
};
use sea_orm::{
    DatabaseTransaction, DbBackend,
    sea_query::{Alias, BinOper, ColumnDef, Cond, Expr, ExprTrait},
};
use std::collections::{BTreeMap, BTreeSet};

pub(super) const INT: [&str; 8] = [
    "space_id",
    "path_id",
    "value_hi",
    "value_int",
    "address",
    "owner_kind",
    "owner_key",
    "valid_from",
];
pub(super) const REAL: [&str; 7] = [
    "space_id",
    "path_id",
    "value_real",
    "address",
    "owner_kind",
    "owner_key",
    "valid_from",
];
pub(super) const STR: [&str; 8] = [
    "space_id",
    "path_id",
    "value_key",
    "owner_kind",
    "owner_key",
    "slot",
    "value_rest",
    "valid_from",
];
pub(super) const OWNER: &[&str] = &["space_id", "owner_kind", "owner_key", "path_id"];
pub(super) const INT_ADDRESS: &[&str] =
    &["space_id", "path_id", "address", "value_hi", "value_int"];
pub(super) const REAL_ADDRESS: &[&str] = &["space_id", "path_id", "address", "value_real"];

pub(super) fn int_scalar(hi: i64, n: i64) -> ItemResult<ItemScalar> {
    Ok(match hi {
        -2 if n == 0 => ItemScalar::Null,
        -1 if matches!(n, 0 | 1) => ItemScalar::Bool(n == 1),
        0 => ItemScalar::Integer(n),
        1 if n >= 0 => ItemScalar::Unsigned((1u64 << 63) + n as u64),
        _ => return Err(ItemError::Schema),
    })
}
pub(super) const TABLES: [QueryTable; 3] =
    [QueryTable::Integer, QueryTable::Real, QueryTable::String];

static INTEGER_INSERT: InsertLadder<6> =
    InsertLadder::new(INDEX_LADDER, |n| build_insert("weft_item_eav_int", INT, n));
static REAL_INSERT: InsertLadder<6> = InsertLadder::new(INDEX_LADDER, |n| {
    build_insert("weft_item_eav_real", REAL, n)
});
static STRING_INSERT: InsertLadder<6> =
    InsertLadder::new(INDEX_LADDER, |n| build_insert("weft_item_eav_str", STR, n));

/// The group discriminator separates null and booleans from the contiguous
/// signed/unsigned numeric domain. Float bits only implement Rust equality
/// and deduplication; the database receives the original finite DOUBLE.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Value {
    Int(i64, i64),
    Real(u64),
    String {
        prefix: Vec<u8>,
        rest: Vec<u8>,
        slot: i64,
    },
}

impl ItemScalar {
    /// Canonical public scalar for a filter or grouping key. Retain the exact
    /// signed/unsigned domain and normalize both IEEE representations of zero.
    pub(super) fn normalize(&mut self) -> ItemResult<()> {
        match *self {
            Self::Unsigned(n) if i64::try_from(n).is_ok() => *self = Self::Integer(n as i64),
            Self::Float(n) if !n.is_finite() => return Err(ItemError::InvalidPage),
            Self::Float(0.0) => *self = Self::Float(0.0),
            _ => {}
        }
        Ok(())
    }
}

impl Value {
    fn unsigned(n: u64) -> Self {
        if let Ok(i) = i64::try_from(n) {
            Self::Int(0, i)
        } else {
            Self::Int(1, (n - (1 << 63)) as i64)
        }
    }

    fn real(n: f64) -> ItemResult<Self> {
        if !n.is_finite() {
            return Err(ItemError::InvalidPage);
        }
        Ok(Self::Real(if n == 0.0 { 0 } else { n.to_bits() }))
    }

    fn string(s: &str) -> Self {
        let (prefix, rest) = s.as_bytes().split_at(s.len().min(64));
        Self::String {
            prefix: prefix.to_owned(),
            rest: rest.to_owned(),
            slot: 0,
        }
    }

    pub(super) fn from_scalar(value: &ItemScalar) -> ItemResult<Self> {
        Ok(match value {
            ItemScalar::Null => Self::Int(-2, 0),
            ItemScalar::Bool(v) => Self::Int(-1, i64::from(*v)),
            ItemScalar::Integer(v) => Self::Int(0, *v),
            ItemScalar::Unsigned(v) => Self::unsigned(*v),
            ItemScalar::Float(v) => Self::real(*v)?,
            ItemScalar::String(v) => Self::string(v),
        })
    }

    pub(super) fn json_atom(json: &serde_json::Value) -> ItemResult<Option<Self>> {
        use serde_json::Value as Json;
        Ok(Some(match json {
            Json::Null => Self::Int(-2, 0),
            Json::Bool(v) => Self::Int(-1, i64::from(*v)),
            Json::String(v) => Self::string(v),
            Json::Number(v) => match (v.as_i64(), v.as_u64()) {
                (Some(n), _) => Self::Int(0, n),
                (_, Some(n)) => Self::unsigned(n),
                _ => Self::real(v.as_f64().ok_or(ItemError::Schema)?)?,
            },
            Json::Object(_) | Json::Array(_) => return Ok(None),
        }))
    }

    pub(super) fn table(&self) -> QueryTable {
        match self {
            Self::Int(..) => QueryTable::Integer,
            Self::Real(_) => QueryTable::Real,
            Self::String { .. } => QueryTable::String,
        }
    }

    /// Prefix-equal strings compare their suffix; a prefix hit alone never
    /// decides equality or ordering. Tuple comparisons seek the integer PK.
    pub(super) fn condition(
        &self,
        alias: &str,
        operator: ItemPropertyOperator,
    ) -> ItemResult<Cond> {
        use ItemPropertyOperator::*;
        let col = |name: &str| {
            if alias.is_empty() {
                Expr::col(Alias::new(name))
            } else {
                Expr::col((Alias::new(alias), Alias::new(name)))
            }
        };
        let compare = |left: Expr, right: Expr| match operator {
            Eq => left.eq(right),
            Lt => left.lt(right),
            Lte => left.lte(right),
            Gt => left.gt(right),
            Gte => left.gte(right),
        };
        let mut out = Cond::all();
        match self {
            Self::Int(hi, n) => {
                if *hi < 0 && operator != Eq {
                    return Err(ItemError::InvalidPage);
                }
                if *hi >= 0 && matches!(operator, Lt | Lte) {
                    out = out.add(col("value_hi").gte(Expr::Constant(0_i64.into())));
                }
                Ok(out.add(compare(
                    Expr::tuple([col("value_hi"), col("value_int")]),
                    Expr::tuple([Expr::val(*hi), Expr::val(*n)]),
                )))
            }
            Self::Real(bits) => {
                Ok(out.add(compare(col("value_real"), f64::from_bits(*bits).into())))
            }
            Self::String { prefix, rest, .. } => {
                let key = col("value_key");
                let candidate = match operator {
                    Eq => key.clone().eq(prefix.clone()),
                    Lt | Lte => key.clone().lte(prefix.clone()),
                    Gt | Gte => key.clone().gte(prefix.clone()),
                };
                Ok(out.add(candidate).add(compare(
                    Expr::tuple([key, col("value_rest")]),
                    Expr::tuple([Expr::val(prefix.clone()), Expr::val(rest.clone())]),
                )))
            }
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(super) struct EncodedPropertyRow {
    pub path: String,
    pub value: Value,
}

pub(super) type Times = BTreeMap<String, i64>;

fn collect(
    path: &mut Vec<String>,
    json: &serde_json::Value,
    rows: &mut BTreeSet<EncodedPropertyRow>,
    times: &mut Times,
) -> ItemResult<()> {
    use serde_json::Value as Json;
    let value = match json {
        Json::Object(members) => {
            for (name, member) in members {
                path.push(name.clone());
                collect(path, member, rows, times)?;
                path.pop();
            }
            return Ok(());
        }
        Json::Array(members) => {
            for member in members {
                collect(path, member, rows, times)?;
            }
            return Ok(());
        }
        _ => Value::json_atom(json)?.ok_or(ItemError::Schema)?,
    };
    let path = serde_json::to_string(path).map_err(|_| ItemError::Schema)?;
    if let Value::Int(0, n) = value {
        times
            .entry(path.clone())
            .and_modify(|t| *t = std::cmp::min(*t, n))
            .or_insert(n);
    }
    rows.insert(EncodedPropertyRow { path, value });
    Ok(())
}

/// Only values with a common owner, path and identical prefix share a slot
/// sequence. Its ordinal comes from the distinct full suffix order and is
/// reproduced identically on rebuild. No probabilistic identity or indexed
/// unbounded string is required.
pub(super) fn encode(
    name: &str,
    json: &serde_json::Value,
) -> ItemResult<(Vec<EncodedPropertyRow>, Times)> {
    let mut rows = BTreeSet::new();
    let mut times = Times::new();
    collect(&mut vec![name.to_owned()], json, &mut rows, &mut times)?;
    let mut rows: Vec<_> = rows.into_iter().collect();
    let mut previous: Option<(&str, &[u8], i64)> = None;
    for row in &mut rows {
        if let Value::String { prefix, slot, .. } = &mut row.value {
            if let Some((path, key, ordinal)) = previous
                && path == row.path
                && key == prefix
            {
                *slot = ordinal + 1;
            }
            previous = Some((&row.path, prefix, *slot));
        }
    }
    Ok((rows, times))
}

pub(super) fn encode_indexed_values(
    properties: &ItemProperties,
    indexed: &BTreeSet<String>,
) -> ItemResult<(Vec<EncodedPropertyRow>, Times)> {
    let mut rows = Vec::new();
    let mut times = Times::new();
    for (name, json) in properties {
        if indexed.contains(name) {
            let (new, dates) = encode(name, json)?;
            rows.extend(new);
            times.extend(dates);
        }
    }
    Ok((rows, times))
}

#[derive(Default)]
pub(super) struct Batch {
    routes: super::value_lookup::Routes,
    integers: Vec<(i64, i64, i64, i64, i64, i64)>,
    reals: Vec<(i64, u64, i64, i64, i64)>,
    strings: Vec<(i64, Vec<u8>, i64, i64, i64, Vec<u8>)>,
}

impl Batch {
    pub(super) async fn push(
        &mut self,
        tx: &DatabaseTransaction,
        space: i64,
        next: i64,
        owner: OwnerKey,
        path: i64,
        value: Value,
    ) -> ItemResult<()> {
        let kind = owner.kind().as_i64();
        let owner = owner.key();
        let count = match value {
            Value::Int(hi, n) => {
                let address = super::value_lookup::numeric_address(&int_scalar(hi, n)?)?;
                self.integers.push((path, hi, n, kind, owner, address));
                self.integers.len()
            }
            Value::Real(bits) => {
                let address =
                    super::value_lookup::numeric_address(&ItemScalar::Float(f64::from_bits(bits)))?;
                self.reals.push((path, bits, kind, owner, address));
                self.reals.len()
            }
            Value::String { prefix, rest, slot } => {
                self.routes.record(path, &prefix, &rest)?;
                self.strings.push((path, prefix, kind, owner, slot, rest));
                self.strings.len()
            }
        };
        if count >= 8192 {
            self.flush(tx, space, next).await?;
        }
        Ok(())
    }

    pub(super) async fn flush(
        &mut self,
        tx: &DatabaseTransaction,
        space: i64,
        next: i64,
    ) -> ItemResult<()> {
        let phase = Phase::IndexPropertyInsert;
        self.routes.add(tx, space, next).await?;
        self.integers.sort_unstable();
        INTEGER_INSERT
            .execute_owned(
                tx,
                std::mem::take(&mut self.integers),
                INT.len(),
                phase,
                |(path, hi, n, kind, owner, address), out| {
                    out.extend([
                        space.into(),
                        path.into(),
                        hi.into(),
                        n.into(),
                        address.into(),
                        kind.into(),
                        owner.into(),
                        next.into(),
                    ]);
                },
            )
            .await?;
        self.reals.sort_unstable();
        REAL_INSERT
            .execute_owned(
                tx,
                std::mem::take(&mut self.reals),
                REAL.len(),
                phase,
                |(path, bits, kind, owner, address), out| {
                    out.extend([
                        space.into(),
                        path.into(),
                        f64::from_bits(bits).into(),
                        address.into(),
                        kind.into(),
                        owner.into(),
                        next.into(),
                    ]);
                },
            )
            .await?;
        self.strings.sort_unstable();
        STRING_INSERT
            .execute_owned(
                tx,
                std::mem::take(&mut self.strings),
                STR.len(),
                phase,
                |(path, prefix, kind, owner, slot, rest), out| {
                    out.extend([
                        space.into(),
                        path.into(),
                        prefix.into(),
                        kind.into(),
                        owner.into(),
                        slot.into(),
                        rest.into(),
                        next.into(),
                    ]);
                },
            )
            .await
    }
}

pub(super) const LEAF: &[&str] = &["space_id", "path_id", "leaf_key", "owner_kind", "owner_key"];

/// Concatenating SQLite BLOBs yields TEXT, so cast the result back to BLOB
/// before byte-wise operations. A prefix may split a UTF-8 sequence.
pub(super) fn text_bytes(backend: DbBackend, alias: &str) -> Expr {
    let col = |name: &str| {
        if alias.is_empty() {
            Expr::col(Alias::new(name))
        } else {
            Expr::col((Alias::new(alias), Alias::new(name)))
        }
    };
    let joined = col("value_key").binary(BinOper::Custom("||"), col("value_rest"));
    if backend == DbBackend::Sqlite {
        joined.cast_as("BLOB")
    } else {
        joined
    }
}

pub(super) fn leaf_column(backend: DbBackend) -> ColumnDef {
    let mut column = ColumnDef::new(Alias::new("leaf_key"));
    column.blob().generated(
        super::path_leaf::index_key(backend, text_bytes(backend, "")),
        false,
    );
    column
}
