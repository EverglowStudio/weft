//! Correlate a candidate key with the actual date-source path before reduction.
use super::*;

#[expect(
    clippy::large_enum_variant,
    reason = "Each SQL builder holds one correlated group value at a time."
)]
pub(in crate::items) enum GroupValue {
    Scalar { kind: Expr, hash: Expr, data: Expr },
    Target { id: Expr },
    Missing,
}

pub(in crate::items) struct GroupCorrelation {
    pub selector: ItemGroupSelector,
    pub value: GroupValue,
}

fn steps(selector: &ItemGroupSelector) -> &[DateRelationStep] {
    match selector {
        ItemGroupSelector::Property {
            source: DateSourceSelector::Related { steps, .. },
            ..
        }
        | ItemGroupSelector::Target { steps } => steps,
        _ => &[],
    }
}

fn common(a: &[DateRelationStep], b: &[DateRelationStep]) -> usize {
    a.iter()
        .zip(b)
        .take_while(|(a, b)| a.relation == b.relation && a.direction == b.direction)
        .count()
}

pub(super) fn matches(selector: &ItemGroupSelector, source: &DateSourceSelector) -> bool {
    match source {
        DateSourceSelector::Unit => matches!(
            selector,
            ItemGroupSelector::Property {
                source: DateSourceSelector::Unit,
                ..
            }
        ),
        DateSourceSelector::Related { steps: date, .. } => common(steps(selector), date) > 0,
        _ => false,
    }
}

impl GroupCorrelation {
    pub fn constraint(group: &ItemGroupConstraint) -> ItemResult<Self> {
        let value = match &group.key {
            ItemGroupKey::Scalar { value } => {
                let (kind, data) = graph_index::scalar_key(value)?;
                GroupValue::Scalar {
                    kind: Expr::val(kind),
                    hash: Expr::val(graph_index::value_hash(&data)),
                    data: Expr::val(data.into_bytes()),
                }
            }
            ItemGroupKey::Target { id } => GroupValue::Target {
                id: Expr::val(physical_keys::uuid_bytes(id)?),
            },
            ItemGroupKey::Missing => GroupValue::Missing,
        };
        Ok(Self {
            selector: group.selector.clone(),
            value,
        })
    }
    fn condition(&self, input: &QuerySource, kind: &str, owner: &str) -> ItemResult<Expr> {
        match (&self.selector, &self.value) {
            (ItemGroupSelector::Target { .. }, GroupValue::Target { id }) => {
                Ok(col(owner, "item_id").eq(id.clone()))
            }
            (ItemGroupSelector::Target { .. }, GroupValue::Missing) => Ok(Expr::val(false)),
            (ItemGroupSelector::Property { path, .. }, value) => {
                let owner_ref = if kind == "item" {
                    OwnerRef::item(owner)
                } else {
                    OwnerRef::edge(owner)
                };
                let mut property = Query::select();
                property
                    .expr(Expr::val(1))
                    .from(input.table_as(QueryTable::Property, "source_group_property"))
                    .cond_where(input.owner_match("source_group_property", &owner_ref))
                    .and_where(
                        col("source_group_property", "path_id")
                            .eq(physical_keys::path_expr(col(owner, "space_id"), path)?),
                    );
                match value {
                    GroupValue::Scalar { kind, hash, data } => {
                        property
                            .and_where(col("source_group_property", "value_kind").eq(kind.clone()))
                            .and_where(col("source_group_property", "value_hash").eq(hash.clone()))
                            .and_where(col("source_group_property", "value_data").eq(data.clone()));
                        Ok(Expr::exists(property))
                    }
                    GroupValue::Missing => Ok(Expr::exists(property).not()),
                    _ => Err(ItemError::InvalidPage),
                }
            }
            _ => Err(ItemError::InvalidPage),
        }
    }

    pub(super) fn apply(
        &self,
        input: &QuerySource,
        query: &mut SelectStatement,
        key: &ItemSpaceKey,
        source: &DateSourceSelector,
    ) -> ItemResult<()> {
        if !matches(&self.selector, source) {
            return Ok(());
        }
        let DateSourceSelector::Related { steps: dates, .. } = source else {
            query.and_where(self.condition(input, "item", "source_start")?);
            return Ok(());
        };
        let groups = steps(&self.selector);
        let count = common(groups, dates);
        // Matching relation/direction alone is not evidence. Conjoin every
        // group predicate on the same edge/target aliases as the date path;
        // any divergent suffix is followed from that exact common target.
        for (index, group) in groups.iter().take(count).enumerate() {
            query
                .cond_where(graph_queries::date_edge_predicate(
                    input,
                    &group.edge_predicate,
                    key,
                    &format!("source_e{index}"),
                )?)
                .cond_where(graph_queries::date_item_predicate(
                    input,
                    &group.target_predicate,
                    key,
                    &format!("source_t{index}"),
                )?);
        }
        let owner = match &self.selector {
            ItemGroupSelector::Property {
                source: DateSourceSelector::Related { owner, .. },
                ..
            } => *owner,
            _ => DateSourceOwner::Target,
        };
        if count == groups.len() {
            let (kind, alias) = match owner {
                DateSourceOwner::Target => ("item", format!("source_t{}", count - 1)),
                DateSourceOwner::Edge => ("edge", format!("source_e{}", count - 1)),
            };
            query.and_where(self.condition(input, kind, &alias)?);
        } else {
            let mut tail = Query::select();
            tail.expr(Expr::val(1))
                .from(input.table_as(QueryTable::Item, "group_start"))
                .cond_where(input.scope(key, "group_start"))
                .and_where(
                    col("group_start", "item_id")
                        .eq(col(&format!("source_t{}", count - 1), "item_id")),
                )
                .and_where(col("group_start", "alive").eq(true));
            let (target, edge) = selection::follow(
                input,
                &mut tail,
                key,
                "group_start",
                &groups[count..],
                "group_tail",
            )?;
            if matches!(
                (&self.selector, &self.value),
                (ItemGroupSelector::Target { .. }, GroupValue::Missing)
            ) {
                query.and_where(Expr::exists(tail).not());
            } else {
                let (kind, alias) = match owner {
                    DateSourceOwner::Target => ("item", target),
                    DateSourceOwner::Edge => ("edge", edge),
                };
                tail.and_where(self.condition(input, kind, &alias)?);
                query.and_where(Expr::exists(tail));
            }
        }
        Ok(())
    }
}
