//! One bounded batch with a SQL first witness for every requested unit.
use super::*;
use std::collections::BTreeMap;

impl ItemFirstRelatedRequest {
    pub fn validate(&self) -> ItemResult<()> {
        if self.unit_ids.len() > MAX_ITEM_PAGE as usize {
            return Err(ItemError::InvalidPage);
        }
        self.expected.validate()?;
        let mut budget = validate::Budget::default();
        budget.steps(&self.steps)?;
        for id in &self.unit_ids {
            crdt::node_id(id).map_err(|_| ItemError::InvalidPage)?;
        }
        transport::bounded_json(self, MAX_ITEM_COMMAND_BYTES)?;
        Ok(())
    }
}

fn select(
    input: &QuerySource,
    key: &ItemSpaceKey,
    plan: &plan::Plan,
    steps: &[DateRelationStep],
) -> ItemResult<SelectStatement> {
    let mut first = Query::select();
    first
        .from(input.table_as(QueryTable::Item, "related_start"))
        .and_where(col("related_start", "app_id").eq(&key.app_id))
        .and_where(col("related_start", "workspace_id").eq(&key.workspace_id))
        .and_where(col("related_start", "item_id").eq(col("u", "unit_id")))
        .and_where(col("related_start", "alive").eq(true));
    let (target, edge) = plan::follow(input, &mut first, key, "related_start", steps, "related")?;
    first
        .expr(col(&edge, "edge_id"))
        .order_by((Alias::new(&target), Alias::new("item_id")), Order::Asc)
        .order_by((Alias::new(&edge), Alias::new("edge_id")), Order::Asc)
        .limit(1);
    let mut query = plan::units();
    query
        .join(
            JoinType::LeftJoin,
            input.table_as(QueryTable::Edge, "chosen"),
            Cond::all()
                .add(col("chosen", "app_id").eq(&key.app_id))
                .add(col("chosen", "workspace_id").eq(&key.workspace_id))
                .add(col("chosen", "edge_id").eq(Expr::from(first))),
        )
        .expr_as(col("chosen", "edge_id"), Alias::new("related_edge_id"));
    let endpoint = match steps.last().ok_or(ItemError::InvalidPage)?.direction {
        ItemRelationDirection::Outgoing => "child_id",
        ItemRelationDirection::Incoming => "parent_id",
    };
    query.join(
        JoinType::LeftJoin,
        input.table_as(QueryTable::Item, "target"),
        Cond::all()
            .add(col("target", "app_id").eq(&key.app_id))
            .add(col("target", "workspace_id").eq(&key.workspace_id))
            .add(col("target", "item_id").eq(col("chosen", endpoint)))
            .add(col("target", "alive").eq(true)),
    );
    plan::summaries(&mut query, "target");
    Ok(plan.finish(query))
}

impl Store {
    /// Stable first target UUID, then terminal edge UUID, independently per unit.
    /// Missing/dead requested units fail the batch; no related witness is None.
    pub async fn item_first_related(
        &self,
        key: &ItemSpaceKey,
        request: &ItemFirstRelatedRequest,
    ) -> ItemResult<ItemFirstRelatedPage> {
        self.item_first_related_at(key, &ItemReadPoint::Current, request)
            .await
    }

    pub async fn item_first_related_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        request: &ItemFirstRelatedRequest,
    ) -> ItemResult<ItemFirstRelatedPage> {
        request.validate()?;
        let scope = ItemSelectionScope {
            selection: ItemSelection::Query {
                query: ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemPredicate::Ids {
                        ids: request.unit_ids.clone(),
                    },
                    order: vec![],
                },
            },
            groups: vec![],
            unit_predicate: ItemPredicate::default(),
            generation: "first-related".into(),
        };
        let steps = validate::steps(&request.steps)?;
        let tx = self.item_query_snapshot().await?;
        let result = async {
            let input = QuerySource::resolve(&tx, key, point).await?;
            let version = input.version().clone();
            if version != request.expected {
                return Err(ItemError::StaleVersion);
            }
            let mut plan = plan::Plan::new(&input, key, &scope)?;
            plan.add_steps(&steps)?;
            plan.admit(&tx, key, &input).await?;
            let select = select(&input, key, &plan, &steps)?;
            graph_queries::require_bindings(tx.get_database_backend(), &select)?;
            let rows = db!(tx.query_all(&select))?;
            let mut by_unit = BTreeMap::new();
            for row in rows {
                let edge_id: Option<String> = row.try_get("", "related_edge_id")?;
                let target = if edge_id.is_some() {
                    Some(queries::summary(&row)?)
                } else {
                    None
                };
                let unit_id: String = row.try_get("", "unit_id")?;
                by_unit.insert(
                    unit_id.clone(),
                    ItemFirstRelated {
                        unit_id,
                        target,
                        edge_id,
                    },
                );
            }
            let entries = request
                .unit_ids
                .iter()
                .map(|id| by_unit.get(id).cloned().ok_or(ItemError::NotFound))
                .collect::<ItemResult<Vec<_>>>()?;
            bounded(ItemFirstRelatedPage { entries, version })
        }
        .await;
        queries::finish_read(tx, result).await
    }
}
