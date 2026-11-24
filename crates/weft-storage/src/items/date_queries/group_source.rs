//! Correlate a candidate key with the actual date-source path before reduction.
use super::*;

#[expect(
    clippy::large_enum_variant,
    reason = "Each SQL builder holds one correlated group value at a time."
)]
pub(in crate::items) enum GroupValue {
    Scalar { kind: Expr, data: Expr },
    Known(ItemGroupKey),
    Target { id: Expr },
    Missing,
}

pub(in crate::items) struct GroupCorrelation {
    pub selector: ItemGroupSelector,
    pub value: GroupValue,
}

use query_dsl::{BoundPath, Graph, Witness, common_prefix};

pub(super) fn matches(selector: &ItemGroupSelector, source: &DateSourceSelector) -> bool {
    let Some((group, _)) = selector.traversal() else {
        return false;
    };
    match source {
        DateSourceSelector::Unit => group.is_empty(),
        DateSourceSelector::Related { steps, .. } => common_prefix(group, steps) > 0,
        _ => false,
    }
}

impl GroupCorrelation {
    pub fn constraint(group: &ItemGroupConstraint) -> ItemResult<Self> {
        let value = match &group.key {
            ItemGroupKey::Scalar { .. } => GroupValue::Known(group.key.clone()),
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
    fn condition(&self, input: &QuerySource, witness: &Witness) -> ItemResult<Expr> {
        let owner = witness.owner();
        match (&self.selector, &self.value) {
            (ItemGroupSelector::Target { .. }, GroupValue::Target { id }) => {
                Ok(owner.uuid().eq(id.clone()))
            }
            (ItemGroupSelector::Target { .. }, GroupValue::Missing) => Ok(Expr::val(false)),
            (ItemGroupSelector::Property { path, .. }, GroupValue::Known(key)) => {
                query_dsl::property_group(input, &owner, path, key)
            }
            (ItemGroupSelector::Property { path, .. }, GroupValue::Missing) => {
                query_dsl::property_group(input, &owner, path, &ItemGroupKey::Missing)
            }
            (ItemGroupSelector::Property { path, .. }, GroupValue::Scalar { kind, data }) => {
                let alias = "source_group_property";
                let mut q = Query::select();
                q.expr(Expr::val(1))
                    .from(query_dsl::scalars(input, alias))
                    .cond_where(input.owner_match(alias, &owner))
                    .and_where(
                        col(alias, "path_id").eq(physical_keys::path_expr(owner.space(), path)?),
                    )
                    .and_where(col(alias, "value_kind").eq(kind.clone()))
                    .and_where(col(alias, "value_data").eq(data.clone()));
                Ok(Expr::exists(q))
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
        let dates = match source {
            DateSourceSelector::Related { steps, .. } => steps.as_slice(),
            _ => &[],
        };
        let (groups, owner) = self.selector.traversal().ok_or(ItemError::InvalidPage)?;
        let count = common_prefix(groups, dates);
        let graph = Graph::new(input, key, false);
        let path = BoundPath::new("source_start", "source", dates.len());
        path.qualify(graph, query, &groups[..count])?;
        if count == groups.len() {
            query.and_where(self.condition(input, &path.owner(count, owner)?)?);
        } else {
            let (mut tail, path) =
                path.branch(graph, count, groups, "group_start", "group_tail")?;
            let absent = matches!(
                (&self.selector, &self.value),
                (ItemGroupSelector::Target { .. }, GroupValue::Missing)
            );
            if !absent {
                tail.and_where(self.condition(input, &path.owner(groups.len(), owner)?)?);
            }
            let exists = Expr::exists(tail);
            query.and_where(if absent { exists.not() } else { exists });
        }
        Ok(())
    }
}
