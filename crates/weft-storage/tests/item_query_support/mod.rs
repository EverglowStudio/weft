//! Fixture editing helpers for positive leaves of the canonical predicate.
#![allow(dead_code)]
use weft_storage::items::*;

fn conjuncts(query: &mut ItemQuery) -> &mut Vec<ItemPredicate> {
    if !matches!(query.predicate, ItemPredicate::And { .. }) {
        query.predicate = ItemPredicate::And {
            predicates: vec![std::mem::take(&mut query.predicate)],
        };
    }
    let ItemPredicate::And { predicates } = &mut query.predicate else {
        unreachable!()
    };
    predicates
}
pub fn query_filter(query: &mut ItemQuery) -> &mut ItemFilter {
    let predicates = conjuncts(query);
    let index = predicates
        .iter()
        .position(|p| matches!(p, ItemPredicate::Filter { .. }))
        .unwrap_or_else(|| {
            predicates.push(ItemFilter::default().into());
            predicates.len() - 1
        });
    let ItemPredicate::Filter { filter } = &mut predicates[index] else {
        unreachable!()
    };
    filter
}
pub fn query_edge_filter(query: &mut ItemQuery) -> &mut ItemFilter {
    let predicates = conjuncts(query);
    let index = predicates
        .iter()
        .position(|p| matches!(p, ItemPredicate::ScopeEdge { .. }))
        .unwrap_or_else(|| {
            predicates.push(ItemPredicate::ScopeEdge {
                predicate: ItemFilter::default().into(),
            });
            predicates.len() - 1
        });
    let ItemPredicate::ScopeEdge {
        predicate: ItemEdgePredicate::Filter { filter },
    } = &mut predicates[index]
    else {
        unreachable!()
    };
    filter
}
pub fn query_relation(query: &mut ItemQuery, index: usize) -> &mut ItemRelationFilter {
    conjuncts(query)
        .iter_mut()
        .filter_map(|p| match p {
            ItemPredicate::Relation { filter } => Some(filter),
            _ => None,
        })
        .nth(index)
        .unwrap()
}
pub fn query_set_relations(query: &mut ItemQuery, relations: Vec<ItemRelationFilter>) {
    let predicates = conjuncts(query);
    predicates.retain(|p| !matches!(p, ItemPredicate::Relation { .. }));
    predicates.extend(relations.into_iter().map(ItemPredicate::from));
}
pub fn query_pop_relation(query: &mut ItemQuery) {
    let predicates = conjuncts(query);
    let index = predicates
        .iter()
        .rposition(|p| matches!(p, ItemPredicate::Relation { .. }))
        .unwrap();
    predicates.remove(index);
}
pub fn query_reverse_relations(query: &mut ItemQuery) {
    conjuncts(query).reverse();
}
pub fn relation_edge_filter(relation: &mut ItemRelationFilter) -> &mut ItemFilter {
    if matches!(&relation.edge_predicate, ItemEdgePredicate::And { predicates } if predicates.is_empty())
    {
        relation.edge_predicate = ItemFilter::default().into();
    }
    let ItemEdgePredicate::Filter { filter } = &mut relation.edge_predicate else {
        unreachable!()
    };
    filter
}
