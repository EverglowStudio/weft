//! Finite identities and proven owners for Item and terminal-assertion dates.
use super::*;

#[derive(Clone, Default)]
pub(in crate::items) enum UnitKey {
    #[default]
    Item,
    Assertion {
        steps: Vec<DateRelationStep>,
    },
}
impl UnitKey {
    pub fn keys(&self) -> Vec<String> {
        let mut columns = vec!["unit_id".into()];
        if let Self::Assertion { steps } = self {
            columns.push("assertion_edge_id".into());
            // Keep converging path witnesses separate until their constraints
            // are resolved. Public count/page identity is still only the pair.
            columns
                .extend((0..steps.len().saturating_sub(1)).map(|n| format!("assertion_edge_{n}")));
        }
        columns
    }
    pub fn columns(&self) -> Vec<String> {
        let mut columns = self.keys();
        if matches!(self, Self::Assertion { .. }) {
            columns.push("assertion_target_id".into());
        }
        columns
    }
    pub fn project(&self, query: &mut SelectStatement, alias: &str, owners: bool) {
        for name in if owners { self.columns() } else { self.keys() } {
            query.expr_as(col(alias, &name), Alias::new(name));
        }
    }
    /// Date relations retain the local Item key alongside the public identity.
    pub fn project_date(&self, query: &mut SelectStatement, alias: &str, owners: bool) {
        self.project(query, alias, owners);
        if matches!(self, Self::Item) {
            query.expr_as(col(alias, "unit_key"), "unit_key");
        }
    }
    pub fn equal(&self, left: &str, right: &str) -> Cond {
        self.keys().iter().fold(Cond::all(), |c, name| {
            c.add(col(left, name).eq(col(right, name)))
        })
    }
    pub fn assertion(&self) -> ItemResult<()> {
        match self {
            Self::Assertion { .. } => Ok(()),
            Self::Item => Err(ItemError::InvalidPage),
        }
    }
    pub fn validate_source(&self, source: &DateSourceSelector) -> ItemResult<()> {
        if matches!(
            source,
            DateSourceSelector::AssertionOwner { .. } | DateSourceSelector::AssertionRelated { .. }
        ) {
            self.assertion()?;
        }
        Ok(())
    }
    pub fn source(&self, source: &DateSourceSelector) -> ItemResult<DateSourceSelector> {
        self.validate_source(source)?;
        let Self::Assertion { steps: selected } = self else {
            return Ok(source.clone());
        };
        let (steps, owner) = match source {
            DateSourceSelector::AssertionOwner { owner } => match owner {
                AssertionOwner::AnchorItem => return Ok(DateSourceSelector::Unit),
                AssertionOwner::TerminalSourceItem => (
                    selected[..selected.len() - 1].to_vec(),
                    DateSourceOwner::Target,
                ),
                AssertionOwner::TerminalTargetItem => (selected.clone(), DateSourceOwner::Target),
                AssertionOwner::TerminalEdge => (selected.clone(), DateSourceOwner::Edge),
            },
            DateSourceSelector::AssertionRelated { from, steps, owner } => {
                let mut prefix = match from {
                    AssertionItemAnchor::AnchorItem => vec![],
                    AssertionItemAnchor::TerminalSourceItem => {
                        selected[..selected.len() - 1].to_vec()
                    }
                    AssertionItemAnchor::TerminalTargetItem => selected.clone(),
                };
                prefix.extend(steps.clone());
                (prefix, *owner)
            }
            _ => return Ok(source.clone()),
        };
        if steps.is_empty() {
            return Ok(DateSourceSelector::Unit);
        }
        if steps.len() > 4 {
            return Err(ItemError::InvalidPage);
        }
        Ok(DateSourceSelector::Related { steps, owner })
    }
    pub fn selector(&self, selector: &ItemGroupSelector) -> ItemResult<ItemGroupSelector> {
        Ok(match selector {
            ItemGroupSelector::Property { source, path } => ItemGroupSelector::Property {
                source: self.source(source)?,
                path: path.clone(),
            },
            other => other.clone(),
        })
    }
    /// A matching path prefix must be this selected path, including parallel
    /// edge identity. Relation names and endpoint equality alone are insufficient.
    pub fn pin(
        &self,
        query: &mut SelectStatement,
        path: &[DateRelationStep],
        unit: &str,
        prefix: &str,
    ) {
        let Self::Assertion { steps } = self else {
            return;
        };
        for (n, (selected, requested)) in steps.iter().zip(path).enumerate() {
            if selected.relation != requested.relation || selected.direction != requested.direction
            {
                break;
            }
            let selected = if n + 1 == steps.len() {
                "assertion_edge_id".to_owned()
            } else {
                format!("assertion_edge_{}", n)
            };
            query.and_where(col(&format!("{prefix}_e{n}"), "edge_id").eq(col(unit, &selected)));
        }
    }
}
