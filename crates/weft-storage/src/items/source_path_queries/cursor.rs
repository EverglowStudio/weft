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
        let kind = row.try_get("", "child_kind")?;
        let identity = |column: &str| -> ItemResult<String> {
            let bytes = row.try_get::<Vec<u8>>("", column)?;
            if kind != 2 && bytes.is_empty() {
                Ok(String::new())
            } else {
                physical_keys::uuid_string(&bytes)
            }
        };
        let result = Self {
            kind,
            namespace_id: physical_keys::uuid_result(row, "", "namespace_id")?,
            source_id: identity("source_id")?,
            path_id: identity("path_id")?,
            edge_id: identity("edge_id")?,
            anchor_source: physical_keys::uuid_result(row, "", "anchor_source")?,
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

    pub fn component(&self) -> ItemResult<Expr> {
        let mut anchor = Query::select();
        anchor
            .expr(col("anchor", "component"))
            .from_as(Alias::new("source_child_candidates"), Alias::new("anchor"))
            .and_where(
                col("anchor", "namespace_id").eq(physical_keys::uuid_bytes(&self.namespace_id)?),
            )
            .and_where(col("anchor", "child_kind").eq(self.kind))
            .and_where(
                col("anchor", "witness_source").eq(physical_keys::uuid_bytes(&self.anchor_source)?),
            );
        if self.kind == 2 {
            anchor
                .and_where(
                    col("anchor", "witness_path").eq(physical_keys::uuid_bytes(&self.path_id)?),
                )
                .and_where(
                    col("anchor", "witness_edge").eq(physical_keys::uuid_bytes(&self.edge_id)?),
                );
        }
        anchor.limit(1);
        Ok(Expr::from(anchor))
    }

    pub fn resume(&self, alias: &str) -> ItemResult<Cond> {
        // Only namespace/directory rows have empty trailing identity keys.
        let trailing = |id: &str| {
            if self.kind != 2 && id.is_empty() {
                Ok(Vec::new())
            } else {
                physical_keys::uuid_bytes(id)
            }
        };
        let keys = [
            (col(alias, "component"), self.component()?),
            (col(alias, "child_kind"), Expr::val(self.kind)),
            (
                col(alias, "namespace_id"),
                Expr::val(physical_keys::uuid_bytes(&self.namespace_id)?),
            ),
            (
                col(alias, "source_id"),
                Expr::val(trailing(&self.source_id)?),
            ),
            (col(alias, "path_id"), Expr::val(trailing(&self.path_id)?)),
            (col(alias, "edge_id"), Expr::val(trailing(&self.edge_id)?)),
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
                format: 2,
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
        if value.format != 2 || value.binding != binding || value.stamp != stamp {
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
