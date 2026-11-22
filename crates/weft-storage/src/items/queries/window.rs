//! Inclusive windows use the anchor's current visibility and position in one SQL read.
use super::*;

impl Store {
    /// Read at most `limit` children starting with the exact live anchor, inclusively.
    /// The anchor and range share one SELECT; no CRDT, transaction or prior anchor read is used.
    /// `through` resumes the existing exclusive `item_children` query after the last returned row.
    pub async fn item_children_window(
        &self,
        space: &ItemSpaceKey,
        anchor: &ItemChildrenAnchor,
        limit: u32,
    ) -> ItemResult<ItemList> {
        validate_page(space, limit)?;
        persistence::require_ready(&self.connection, space).await?;
        let parent = match anchor {
            ItemChildrenAnchor::Root { item_id } => {
                crdt::node_id(item_id)?;
                None
            }
            ItemChildrenAnchor::Entry {
                parent_id,
                entry_id,
            } => {
                crdt::node_id(parent_id)?;
                crdt::edge_id(entry_id)?;
                Some(parent_id.as_str())
            }
        };
        let mut query = list_query(space, "children", parent, limit)?;
        match anchor {
            ItemChildrenAnchor::Root { item_id } => {
                query
                    .join_as(
                        JoinType::InnerJoin,
                        Alias::new("weft_item"),
                        Alias::new("b"),
                        Cond::all()
                            .add(physical_keys::same_space("b", "i"))
                            .add(col("b", "item_id").eq(physical_keys::uuid_bytes(item_id)?)),
                    )
                    .and_where(col("b", "alive").eq(true))
                    .and_where(root_visible("b", DIRECTORY_RELATION))
                    .and_where(directory_visible("b"))
                    .and_where(col("i", "item_id").gte(col("b", "item_id")));
            }
            ItemChildrenAnchor::Entry {
                parent_id,
                entry_id,
            } => {
                query
                    .join_as(
                        JoinType::InnerJoin,
                        Alias::new("weft_item_edge"),
                        Alias::new("b"),
                        Cond::all()
                            .add(physical_keys::same_space("b", "e"))
                            .add(eq_col("b", "parent_id", "e", "parent_id"))
                            .add(col("b", "parent_id").eq(physical_keys::uuid_bytes(parent_id)?))
                            .add(col("b", "edge_id").eq(physical_keys::uuid_bytes(entry_id)?)),
                    )
                    .and_where(col("b", "alive").eq(true))
                    .and_where(col("b", "relation_id").eq(physical_keys::name_expr(
                        col("b", "space_id"),
                        DIRECTORY_RELATION,
                    )))
                    .join_as(
                        JoinType::InnerJoin,
                        Alias::new("weft_item"),
                        Alias::new("bc"),
                        Cond::all()
                            .add(physical_keys::same_space("bc", "b"))
                            .add(eq_col("bc", "item_id", "b", "child_id")),
                    )
                    .and_where(col("bc", "alive").eq(true))
                    .and_where(directory_visible("bc"))
                    .and_where(col("e", "position").gte(col("b", "position")))
                    .cond_where(
                        Cond::any()
                            .add(col("e", "position").gt(col("b", "position")))
                            .add(
                                Cond::all()
                                    .add(eq_col("e", "position", "b", "position"))
                                    .add(col("e", "edge_id").gte(col("b", "edge_id"))),
                            ),
                    );
            }
        }
        let rows = db!(self.connection.query_all(&query))?;
        // Every visible anchor qualifies as the first output row. Only an empty successful
        // query means it disappeared; execution and projection errors retain their types.
        if rows.is_empty() {
            return Err(ItemError::NotFound);
        }
        decode_list(rows, space, "children", parent, "", limit)
    }
}
