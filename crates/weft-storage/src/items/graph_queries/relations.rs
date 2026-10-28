//! Reachability and same-edge relation evidence remain inside the final SQL query.
use super::*;
use sea_orm::sea_query::{CommonTableExpression, IntoTableRef, UnionType, WithClause};

fn endpoints(direction: ItemRelationDirection) -> (&'static str, &'static str) {
    match direction {
        ItemRelationDirection::Outgoing => ("parent_id", "child_id"),
        ItemRelationDirection::Incoming => ("child_id", "parent_id"),
    }
}

pub(super) fn reachable(select: &mut SelectStatement, key: &ItemSpaceKey, scope: &ItemQueryScope) {
    let ItemQueryScope::Reachable {
        root,
        relation,
        direction,
        depth,
        include_self,
    } = scope
    else {
        return;
    };
    let (source, target) = endpoints(*direction);
    let mut seed = Query::select();
    seed.expr(col("rn", "item_id"))
        .from_as(Alias::new("weft_item"), Alias::new("rn"))
        .and_where(col("rn", "app_id").eq(&key.app_id))
        .and_where(col("rn", "workspace_id").eq(&key.workspace_id))
        .and_where(col("rn", "item_id").eq(root))
        .and_where(col("rn", "alive").eq(true));
    let mut step = Query::select();
    // SQLite preserves CROSS JOIN order. Expand the current recursive node
    // through its adjacency index before checking the target, instead of
    // rescanning every edge of this relation for each recursive node.
    step.expr(col("rn", "item_id"))
        .from_as(Alias::new("reachable"), Alias::new("r"))
        .cross_join(
            Alias::new("weft_item_edge")
                .into_table_ref()
                .alias(Alias::new("re")),
        )
        .cond_where(
            Cond::all()
                .add(col("re", "app_id").eq(&key.app_id))
                .add(col("re", "workspace_id").eq(&key.workspace_id))
                .add(col("re", source).eq(col("r", "id")))
                .add(col("re", "relation").eq(relation))
                .add(col("re", "alive").eq(true)),
        )
        .cross_join(
            Alias::new("weft_item")
                .into_table_ref()
                .alias(Alias::new("rn")),
        )
        .cond_where(
            Cond::all()
                .add(col("rn", "app_id").eq(col("re", "app_id")))
                .add(col("rn", "workspace_id").eq(col("re", "workspace_id")))
                .add(col("rn", "item_id").eq(col("re", target)))
                .add(col("rn", "alive").eq(true)),
        );
    let mut cte = CommonTableExpression::new();
    cte.table_name(Alias::new("reachable"))
        .column(Alias::new("id"));
    if let ItemQueryDepth::UpTo { hops } = depth {
        seed.expr(Expr::val(0_i32));
        step.expr(col("r", "depth").add(1_i32))
            .and_where(col("r", "depth").lt(*hops as i32));
        cte.column(Alias::new("depth"));
    }
    // All has exactly one UNION key: Item ID. A finite walk can retain depth,
    // but the outer IN is still a set and never multiplies result rows.
    seed.union(UnionType::Distinct, step);
    cte.query(seed);
    select.with_cte(WithClause::new().recursive(true).cte(cte).to_owned());
    select.and_where(
        col("i", "item_id").in_subquery(
            Query::select()
                .column(Alias::new("id"))
                .from(Alias::new("reachable"))
                .to_owned(),
        ),
    );
    if !include_self {
        select.and_where(col("i", "item_id").ne(root));
    }
}

pub(super) fn filters(
    select: &mut SelectStatement,
    clauses: &[ItemRelationFilter],
) -> ItemResult<()> {
    for clause in clauses {
        if clause.targets.is_empty() {
            if clause.mode == ItemRelationMatch::Any {
                select.and_where(Expr::val(false));
            }
            continue;
        }
        let (source, target) = endpoints(clause.direction);
        // The candidate endpoint must drive this correlated adjacency probe.
        // A constant hot target otherwise lets SQLite rescan all of its edges
        // for every candidate. UUID columns are text on both backends, so this
        // cast preserves values while keeping the target a residual predicate.
        let target_id = col("re", target).cast_as(Alias::new("text"));
        let mut evidence = Query::select();
        if clause.mode == ItemRelationMatch::All {
            // A bare target column lets SQLite prefer its index order for
            // DISTINCT and scan the whole space instead of candidate adjacency.
            // Deduplicate the same text values after the adjacency predicates;
            // at most the bounded target set can enter this distinct aggregate.
            evidence.expr(target_id.clone().count_distinct());
        } else {
            evidence.expr(Expr::val(1));
        }
        evidence
            .from_as(Alias::new("weft_item_edge"), Alias::new("re"))
            .and_where(col("re", "app_id").eq(col("i", "app_id")))
            .and_where(col("re", "workspace_id").eq(col("i", "workspace_id")))
            .and_where(col("re", source).eq(col("i", "item_id")))
            .and_where(col("re", "relation").eq(&clause.relation))
            .and_where(col("re", "alive").eq(true))
            .and_where(target_id.clone().is_in(clause.targets.clone()))
            .cross_join(
                Alias::new("weft_item")
                    .into_table_ref()
                    .alias(Alias::new("rt")),
            )
            .cond_where(
                Cond::all()
                    .add(col("rt", "app_id").eq(col("re", "app_id")))
                    .add(col("rt", "workspace_id").eq(col("re", "workspace_id")))
                    .add(col("rt", "item_id").eq(target_id))
                    .add(col("rt", "alive").eq(true)),
            );
        super::filters::apply_filter(&mut evidence, &clause.edge_filter, "edge", "re", None)?;
        select.and_where(match clause.mode {
            ItemRelationMatch::Any => Expr::exists(evidence),
            ItemRelationMatch::None => Expr::exists(evidence).not(),
            ItemRelationMatch::All => Expr::from(evidence).eq(clause.targets.len() as i64),
        });
    }
    Ok(())
}
