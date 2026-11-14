//! Raw recursive budgets precede cloning, normalization and serialization.
use super::*;

enum Node<'a> {
    Item(&'a ItemPredicate),
    Edge(&'a ItemEdgePredicate),
}
#[derive(Default)]
pub(in crate::items) struct Budget {
    nodes: usize,
    relations: usize,
    targets: usize,
    scalars: usize,
}
impl Budget {
    pub fn item(&mut self, value: &ItemPredicate) -> ItemResult<()> {
        self.tree(Node::Item(value))
    }
    fn tree(&mut self, root: Node<'_>) -> ItemResult<()> {
        let mut pending = vec![(root, 1)];
        while let Some((node, depth)) = pending.pop() {
            self.nodes += 1;
            if depth > 8 || self.nodes > 256 {
                return Err(ItemError::InvalidPage);
            }
            let mut leaf = None;
            match node {
                Node::Item(p) => match p {
                    ItemPredicate::And { predicates } | ItemPredicate::Or { predicates } => {
                        if predicates.len() > 256 {
                            return Err(ItemError::InvalidPage);
                        }
                        pending.extend(predicates.iter().map(|p| (Node::Item(p), depth + 1)));
                    }
                    ItemPredicate::Not { predicate } => {
                        pending.push((Node::Item(predicate), depth + 1))
                    }
                    ItemPredicate::Filter { filter } => leaf = Some(filter),
                    ItemPredicate::Ids { ids } => self.targets += ids.len(),
                    ItemPredicate::Title { .. }
                    | ItemPredicate::FileHash { .. }
                    | ItemPredicate::PathLeaf { .. } => self.scalars += 1,
                    ItemPredicate::PropertyState { .. } => self.scalars += 1,
                    ItemPredicate::Scope { .. } => self.relations += 1,
                    ItemPredicate::ScopeEdge { predicate } => {
                        pending.push((Node::Edge(predicate), depth + 1))
                    }
                    ItemPredicate::Relation { filter } => {
                        self.relations += 1;
                        self.targets += filter.targets.len();
                        pending.push((Node::Edge(&filter.edge_predicate), depth + 1));
                    }
                    ItemPredicate::Exists {
                        edge_predicate,
                        target_predicate,
                        ..
                    } => {
                        self.relations += 1;
                        pending.push((Node::Edge(edge_predicate), depth + 1));
                        pending.push((Node::Item(target_predicate), depth + 1));
                    }
                },
                Node::Edge(p) => match p {
                    ItemEdgePredicate::And { predicates }
                    | ItemEdgePredicate::Or { predicates } => {
                        if predicates.len() > 256 {
                            return Err(ItemError::InvalidPage);
                        }
                        pending.extend(predicates.iter().map(|p| (Node::Edge(p), depth + 1)));
                    }
                    ItemEdgePredicate::Not { predicate } => {
                        pending.push((Node::Edge(predicate), depth + 1))
                    }
                    ItemEdgePredicate::Filter { filter } => leaf = Some(filter),
                    ItemEdgePredicate::PropertyState { .. } => self.scalars += 1,
                },
            }
            if let Some(filter) = leaf {
                if filter.properties.len() > 64 {
                    return Err(ItemError::InvalidPage);
                }
                self.scalars += filter.types.len() + filter.properties.len();
            }
            if self.relations > 16 || self.targets > 128 || self.scalars > 128 {
                return Err(ItemError::InvalidPage);
            }
        }
        Ok(())
    }
    pub fn steps(&mut self, steps: &[DateRelationStep]) -> ItemResult<()> {
        if steps.is_empty() || steps.len() > 4 {
            return Err(ItemError::InvalidPage);
        }
        for step in steps {
            self.relations += 1;
            self.tree(Node::Edge(&step.edge_predicate))?;
            self.item(&step.target_predicate)?;
        }
        Ok(())
    }
    fn source(&mut self, source: &DateSourceSelector) -> ItemResult<()> {
        match source {
            DateSourceSelector::Unit | DateSourceSelector::AssertionOwner { .. } => Ok(()),
            DateSourceSelector::Related { steps, .. }
            | DateSourceSelector::AssertionRelated { steps, .. } => self.steps(steps),
        }
    }
    pub fn selector(&mut self, selector: &ItemGroupSelector) -> ItemResult<()> {
        match selector {
            ItemGroupSelector::Property { source, path: p } => {
                path(p)?;
                self.source(source)
            }
            ItemGroupSelector::Target { steps } => self.steps(steps),
        }
    }
    pub fn assertions(&mut self, selection: &ItemAssertionSelection) -> ItemResult<()> {
        self.scope(&selection.scope)?;
        self.steps(&selection.steps)?;
        if selection.groups.len() > 8 {
            return Err(ItemError::InvalidPage);
        }
        for group in &selection.groups {
            self.selector(&group.selector)?;
        }
        if let Some(dates) = &selection.dates {
            if dates.fields.is_empty() || dates.fields.len() > 8 || dates.constraints.len() > 4 {
                return Err(ItemError::InvalidPage);
            }
            for field in dates
                .fields
                .iter()
                .chain(dates.constraints.iter().map(|c| &c.field))
            {
                self.source(&field.source)?;
                for p in [&field.instant_path, &field.civil_path]
                    .into_iter()
                    .flatten()
                {
                    path(p)?;
                }
            }
        }
        selection.expected.validate()
    }
    pub fn scope(&mut self, scope: &ItemSelectionScope) -> ItemResult<()> {
        if scope.groups.len() > 8 || scope.generation.is_empty() || scope.generation.len() > 256 {
            return Err(ItemError::InvalidPage);
        }
        match &scope.selection {
            ItemSelection::Query { query } => self.item(&query.predicate)?,
            ItemSelection::Dated { selection, .. } => {
                self.item(&selection.query.predicate)?;
                match &selection.unit {
                    DateUnitSelector::Identity => {}
                    DateUnitSelector::RelationPath { steps } => self.steps(steps)?,
                    DateUnitSelector::Ref {
                        target_predicate, ..
                    } => self.item(target_predicate)?,
                }
                if selection.fields.len() > 8 || selection.constraints.len() > 4 {
                    return Err(ItemError::InvalidPage);
                }
                for field in &selection.fields {
                    self.source(&field.source)?;
                }
                for constraint in &selection.constraints {
                    self.source(&constraint.field.source)?;
                }
            }
        }
        self.item(&scope.unit_predicate)?;
        for constraint in &scope.groups {
            self.selector(&constraint.selector)?;
        }
        Ok(())
    }
}

pub(in crate::items) fn path(value: &[String]) -> ItemResult<()> {
    if value.is_empty() || value.len() > 32 {
        return Err(ItemError::InvalidPage);
    }
    Ok(())
}

pub(super) fn predicate(value: &ItemPredicate) -> ItemResult<ItemPredicate> {
    Ok(ItemQuery {
        scope: ItemQueryScope::All,
        predicate: value.clone(),
        order: vec![],
    }
    .normalized()?
    .predicate)
}

pub(in crate::items) fn steps(value: &[DateRelationStep]) -> ItemResult<Vec<DateRelationStep>> {
    value
        .iter()
        .map(|step| {
            let normalized = predicate(&ItemPredicate::Exists {
                relation: step.relation.clone(),
                direction: step.direction,
                edge_predicate: step.edge_predicate.clone(),
                target_predicate: Box::new(step.target_predicate.clone()),
            })?;
            let ItemPredicate::Exists {
                relation,
                direction,
                edge_predicate,
                target_predicate,
            } = normalized
            else {
                return Err(ItemError::InvalidPage);
            };
            Ok(DateRelationStep {
                relation,
                direction,
                edge_predicate,
                target_predicate: *target_predicate,
            })
        })
        .collect()
}

pub(super) fn selector(value: &ItemGroupSelector) -> ItemResult<ItemGroupSelector> {
    Ok(match value {
        ItemGroupSelector::Property { source, path } => ItemGroupSelector::Property {
            source: match source {
                DateSourceSelector::Unit => DateSourceSelector::Unit,
                DateSourceSelector::AssertionOwner { owner } => {
                    DateSourceSelector::AssertionOwner { owner: *owner }
                }
                DateSourceSelector::AssertionRelated {
                    from,
                    steps: path,
                    owner,
                } => DateSourceSelector::AssertionRelated {
                    from: *from,
                    steps: steps(path)?,
                    owner: *owner,
                },
                DateSourceSelector::Related { steps: path, owner } => DateSourceSelector::Related {
                    steps: steps(path)?,
                    owner: *owner,
                },
            },
            path: path.clone(),
        },
        ItemGroupSelector::Target { steps: value } => ItemGroupSelector::Target {
            steps: steps(value)?,
        },
    })
}
