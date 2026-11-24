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

    pub(super) fn validate(&self) -> ItemResult<()> {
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
            .from_as("source_children", "anchor")
            .and_where(
                col("anchor", "namespace_id").eq(physical_keys::uuid_bytes(&self.namespace_id)?),
            )
            .and_where(col("anchor", "child_kind").eq(self.kind))
            .and_where(
                col("anchor", "anchor_source").eq(physical_keys::uuid_bytes(&self.anchor_source)?),
            );
        if self.kind == 2 {
            anchor
                .and_where(col("anchor", "path_id").eq(physical_keys::uuid_bytes(&self.path_id)?))
                .and_where(col("anchor", "edge_id").eq(physical_keys::uuid_bytes(&self.edge_id)?));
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
        let columns = [
            "component",
            "child_kind",
            "namespace_id",
            "source_id",
            "path_id",
            "edge_id",
        ];
        let values = [
            self.component()?,
            Expr::val(self.kind),
            Expr::val(physical_keys::uuid_bytes(&self.namespace_id)?),
            Expr::val(trailing(&self.source_id)?),
            Expr::val(trailing(&self.path_id)?),
            Expr::val(trailing(&self.edge_id)?),
        ];
        Ok(Cond::all()
            .add(Expr::tuple(columns.map(|name| col(alias, name))).gt(Expr::tuple(values))))
    }
}

pub(super) type Cursor = query_dsl::PageCursor<Option<Position>, 3>;
