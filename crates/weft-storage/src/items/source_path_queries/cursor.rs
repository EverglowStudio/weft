//! Fixed-size witnesses resume by full SQL bytes, never by a path digest.
use super::*;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Position {
    pub kind: i32,
    pub namespace_id: String,
    pub source_id: String,
    pub path_id: String,
    pub edge_id: String,
    pub anchor_source: String,
}

impl Position {
    pub fn row(row: &QueryResult) -> ItemResult<Self> {
        let result = Self {
            kind: row.try_get("", "child_kind")?,
            namespace_id: row.try_get("", "namespace_id")?,
            source_id: row.try_get("", "source_id")?,
            path_id: row.try_get("", "path_id")?,
            edge_id: row.try_get("", "edge_id")?,
            anchor_source: row.try_get("", "anchor_source")?,
        };
        result.validate()?;
        Ok(result)
    }

    fn validate(&self) -> ItemResult<()> {
        crdt::node_id(&self.namespace_id).map_err(|_| ItemError::InvalidPage)?;
        crdt::node_id(&self.anchor_source).map_err(|_| ItemError::InvalidPage)?;
        match self.kind {
            0 | 1
                if self.source_id.is_empty()
                    && self.path_id.is_empty()
                    && self.edge_id.is_empty() => {}
            2 => {
                for id in [&self.source_id, &self.path_id, &self.edge_id] {
                    crdt::node_id(id).map_err(|_| ItemError::InvalidPage)?;
                }
                if self.anchor_source != self.source_id {
                    return Err(ItemError::InvalidPage);
                }
            }
            _ => return Err(ItemError::InvalidPage),
        }
        Ok(())
    }

    pub fn component(&self) -> Expr {
        let mut anchor = Query::select();
        anchor
            .expr(col("anchor", "component"))
            .from_as(Alias::new("source_child_candidates"), Alias::new("anchor"))
            .and_where(col("anchor", "namespace_id").eq(&self.namespace_id))
            .and_where(col("anchor", "child_kind").eq(self.kind))
            .and_where(col("anchor", "witness_source").eq(&self.anchor_source));
        if self.kind == 2 {
            anchor
                .and_where(col("anchor", "witness_path").eq(&self.path_id))
                .and_where(col("anchor", "witness_edge").eq(&self.edge_id));
        }
        anchor.limit(1);
        Expr::from(anchor)
    }

    pub fn resume(&self, alias: &str, backend: DbBackend) -> ItemResult<Cond> {
        let keys = [
            (col(alias, "component"), self.component()),
            (col(alias, "child_kind"), Expr::val(self.kind)),
            (
                bytes::text(col(alias, "namespace_id"), backend)?,
                Expr::val(self.namespace_id.as_bytes().to_vec()),
            ),
            (
                bytes::text(col(alias, "source_id"), backend)?,
                Expr::val(self.source_id.as_bytes().to_vec()),
            ),
            (
                bytes::text(col(alias, "path_id"), backend)?,
                Expr::val(self.path_id.as_bytes().to_vec()),
            ),
            (
                bytes::text(col(alias, "edge_id"), backend)?,
                Expr::val(self.edge_id.as_bytes().to_vec()),
            ),
        ];
        let mut result = Cond::any();
        let mut equal = Cond::all();
        for (key, value) in keys {
            result = result.add(equal.clone().add(key.clone().gt(value.clone())));
            equal = equal.add(key.eq(value));
        }
        Ok(result)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Cursor {
    format: u8,
    binding: String,
    pub stamp: ItemReadVersion,
    pub position: Option<Position>,
    pub done: bool,
}

impl Cursor {
    pub fn new(after: &str, binding: String, stamp: ItemReadVersion) -> ItemResult<Self> {
        if after.is_empty() {
            return Ok(Self {
                format: 1,
                binding,
                stamp,
                position: None,
                done: false,
            });
        }
        if after.len() > MAX_CURSOR {
            return Err(ItemError::InvalidPage);
        }
        let value: Self = serde_json::from_str(after).map_err(|_| ItemError::InvalidPage)?;
        if value.format != 1 || value.binding != binding || value.stamp != stamp {
            return Err(ItemError::StaleVersion);
        }
        if let Some(position) = &value.position {
            position.validate()?;
        }
        Ok(value)
    }

    pub fn encode(&self) -> ItemResult<String> {
        let value = serde_json::to_string(self).map_err(|_| ItemError::InvalidPage)?;
        if value.len() > MAX_CURSOR {
            return Err(ItemError::Capacity);
        }
        Ok(value)
    }
}
