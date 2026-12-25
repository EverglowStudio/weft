//! Native indexed candidates; full predicate fences remain on the joined Item.
use super::*;
use sea_orm::sea_query::{CommonTableExpression, UnionType, WithClause};

/// Only mandatory local leaves, or an OR made entirely of one leaf kind, may
/// drive this owner set. Never lift a target, negation or mixed disjunction.
pub(super) fn candidate(predicate: &ItemPredicate) -> Option<&ItemPredicate> {
    match predicate {
        ItemPredicate::FileHash { .. } | ItemPredicate::PathLeaf { .. } => Some(predicate),
        ItemPredicate::And { predicates } => predicates.iter().find_map(candidate),
        ItemPredicate::Filter { filter }
            if !filter.properties.is_empty()
                && filter.properties.iter().all(|property| {
                    matches!(property.value, ItemScalar::String(_))
                        && property.operator != ItemPropertyOperator::Eq
                }) =>
        {
            Some(predicate)
        }
        ItemPredicate::Or { predicates } if !predicates.is_empty() => {
            let kind = candidate_kind(alternative(&predicates[0])?);
            predicates
                .iter()
                .all(|p| alternative(p).is_some_and(|anchor| candidate_kind(anchor) == kind))
                .then_some(predicate)
        }
        _ => None,
    }
}

fn alternative(predicate: &ItemPredicate) -> Option<&ItemPredicate> {
    candidate(predicate).or_else(|| match predicate {
        ItemPredicate::Filter { filter } if string_driver(filter).is_some() => Some(predicate),
        ItemPredicate::And { predicates } => predicates.iter().find_map(alternative),
        _ => None,
    })
}

fn candidate_kind(predicate: &ItemPredicate) -> u8 {
    match predicate {
        ItemPredicate::FileHash { .. } => 0,
        ItemPredicate::PathLeaf { .. } => 1,
        ItemPredicate::Filter { .. } => 2,
        ItemPredicate::Or { predicates } => {
            candidate_kind(alternative(&predicates[0]).expect("admitted homogeneous alternatives"))
        }
        _ => unreachable!("candidate returns only positive anchors"),
    }
}

fn string_driver(filter: &ItemFilter) -> Option<&ItemPropertyFilter> {
    filter
        .properties
        .iter()
        .find(|property| {
            matches!(property.value, ItemScalar::String(_))
                && property.operator == ItemPropertyOperator::Eq
        })
        .or_else(|| {
            filter
                .properties
                .iter()
                .find(|property| matches!(property.value, ItemScalar::String(_)))
        })
}

fn rows(
    input: &QuerySource,
    key: &ItemSpaceKey,
    predicate: &ItemPredicate,
) -> ItemResult<SelectStatement> {
    let alias = "filename_value";
    let mut select = Query::select();
    let table = match predicate {
        ItemPredicate::PathLeaf {
            path,
            value,
            prefix,
        } => {
            select
                .columns(["space_id", "owner_key"].map(Alias::new))
                .cond_where(input.scope(key, alias))
                .and_where(
                    col(alias, "owner_kind").eq(Expr::Constant(OwnerKind::Item.as_i64().into())),
                )
                .cond_where(super::super::path_leaf::condition(
                    input,
                    alias,
                    path,
                    value,
                    *prefix,
                    input.dictionary_space(key),
                )?);
            QueryTable::String
        }
        ItemPredicate::FileHash { value, prefix } => {
            // The existing hash index starts with file_hash, then space_id.
            // Keep the scope as a residual so SQLite cannot choose its broad
            // space-only index instead of the native hash prefix range.
            select
                .column((Alias::new(alias), Alias::new("space_id")))
                .expr_as(col(alias, "local_id"), Alias::new("owner_key"))
                .and_where(
                    Expr::case(input.scope(key, alias), Expr::Constant(true.into()))
                        .finally(Expr::Constant(false.into()))
                        .into(),
                )
                .cond_where(predicates::file_hash(alias, value, *prefix));
            QueryTable::Item
        }
        ItemPredicate::Filter { filter } => {
            // Full-path equality/prefix consumers use ordinary string filters.
            // Choose one indexed witness; other bounds can legally match
            // different array members and stay in the complete Item predicate.
            let property = string_driver(filter).ok_or(ItemError::InvalidPage)?;
            select
                .columns(["space_id", "owner_key"].map(Alias::new))
                .cond_where(input.scope(key, alias))
                .and_where(
                    col(alias, "owner_kind").eq(Expr::Constant(OwnerKind::Item.as_i64().into())),
                )
                .cond_where(filters::property_condition(
                    input,
                    alias,
                    property,
                    input.dictionary_space(key),
                )?);
            QueryTable::String
        }
        ItemPredicate::Or { predicates } => {
            let mut values = predicates.iter();
            select = rows(
                input,
                key,
                alternative(values.next().ok_or(ItemError::InvalidPage)?)
                    .ok_or(ItemError::InvalidPage)?,
            )?;
            for predicate in values {
                select.union(
                    UnionType::All,
                    rows(
                        input,
                        key,
                        alternative(predicate).ok_or(ItemError::InvalidPage)?,
                    )?,
                );
            }
            return Ok(select);
        }
        _ => return Err(ItemError::InvalidPage),
    };
    Ok(input.indexed_select(table, alias, select))
}

/// An unordered SQL membership set for an independently ordered Item scan.
/// IN already ignores duplicate keys; do not sort/materialize all owner rows.
pub(super) fn owner_keys(
    input: &QuerySource,
    key: &ItemSpaceKey,
    predicate: &ItemPredicate,
) -> ItemResult<SelectStatement> {
    Ok(Query::select()
        .column((Alias::new("keys"), Alias::new("owner_key")))
        .from_subquery(rows(input, key, predicate)?, Alias::new("keys"))
        .to_owned())
}

pub(super) fn apply(
    input: &QuerySource,
    select: &mut SelectStatement,
    key: &ItemSpaceKey,
    predicate: &ItemPredicate,
) -> ItemResult<()> {
    // Deduplicate after the native index scan. DISTINCT on the scan itself can
    // make SQLite prefer the owner primary key over the filename expression.
    let raw = CommonTableExpression::new()
        .table_name(Alias::new("filename_rows"))
        .materialized(true)
        .query(rows(input, key, predicate)?)
        .to_owned();
    let owners = Query::select()
        .distinct()
        .columns(["space_id", "owner_key"].map(Alias::new))
        .from(Alias::new("filename_rows"))
        .with_cte(WithClause::new().cte(raw).to_owned())
        .to_owned();
    select
        .from_clear()
        .from_subquery(owners, Alias::new("filename_owner"))
        .cross_join(input.table_as(QueryTable::Item, "i"))
        .and_where(col("i", "space_id").eq(col("filename_owner", "space_id")))
        .and_where(col("i", "local_id").eq(col("filename_owner", "owner_key")));
    Ok(())
}
