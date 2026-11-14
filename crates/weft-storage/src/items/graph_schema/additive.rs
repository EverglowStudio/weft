//! A pure enable adds a previously absent root; unchanged projections keep
//! their validity intervals, including when older readers still own them.
use super::*;
use crate::items::physical_keys::OwnerKey;

pub(super) fn only_enables_index(
    old: Option<&definition::Model>,
    new: &definition::Model,
    name: &str,
) -> bool {
    let Some(old) = old else { return false };
    if new.kind != "property" || !old.active || !new.active || old.valid_from >= new.valid_from {
        return false;
    }
    let (Ok(mut before), Ok(after)) = (
        serde_json::from_str::<ItemPropertyDefinition>(&old.definition),
        serde_json::from_str::<ItemPropertyDefinition>(&new.definition),
    ) else {
        return false;
    };
    if before.value_index || before.name != name {
        return false;
    }
    before.value_index = true;
    before == after
}

pub(super) fn is_winner(reg: &Registry, name: &str, id: &str) -> bool {
    // Only this active definition changed, and the edit did not change its
    // name or active flag. A unique valid winner now was also the winner before.
    reg.properties.get(name).is_some_and(|winner| {
        winner.active
            && winner.id == id
            && matches!(&winner.rule, Some(Rule::Property(rule)) if rule.value_index)
    }) && reg
        .definition_issues
        .get(id)
        .is_some_and(BTreeSet::is_empty)
}

pub(super) async fn project(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    root: &str,
    reg: &Registry,
    next: i64,
) -> ItemResult<()> {
    let space = physical_keys::ensure_space(tx, key).await?;
    let property = physical_keys::intern_name(tx, space, root).await?;
    // Reuse the ordinary recursive Property/Time encoders, bounded insert
    // buffers and path dictionary for the whole backfill, including tombstones.
    let mut add =
        graph_index::Batch::with_policy(tx, key, next, BTreeSet::from([root.into()])).await?;
    let mut replace =
        graph_index::Batch::with_policy(tx, key, next, indexed_properties(reg)).await?;
    for (table, kind) in [
        ("weft_item", OwnerKind::Item),
        ("weft_item_edge", OwnerKind::Edge),
    ] {
        let mut after = 0_i64;
        loop {
            // Presence has one row per (space, root, kind, owner). Drive its
            // existing index in key order and fetch only the canonical map.
            let query = Query::select()
                .column((Alias::new("p"), Alias::new("owner_key")))
                .column((Alias::new(table), Alias::new("valid_from")))
                .column((Alias::new(table), Alias::new("properties")))
                .from_as(Alias::new("weft_item_presence"), Alias::new("p"))
                .cross_join(Alias::new(table))
                .and_where(col("p", "space_id").eq(space))
                .and_where(col("p", "property_id").eq(property))
                .and_where(col("p", "owner_kind").eq(kind.as_i64()))
                .and_where(col("p", "owner_key").gt(after))
                .and_where(col(table, "space_id").eq(space))
                .and_where(col(table, "local_id").eq(col("p", "owner_key")))
                .order_by((Alias::new("p"), Alias::new("owner_key")), Order::Asc)
                .limit(u64::from(MAX_ITEM_PAGE))
                .to_owned();
            let rows = db!(tx.query_all(&query))?;
            if rows.is_empty() {
                break;
            }
            for row in rows {
                after = row.try_get("", "owner_key")?;
                let owner = match kind {
                    OwnerKind::Item => OwnerKey::Item(after),
                    OwnerKind::Edge => OwnerKey::Edge(after),
                };
                let properties: ItemProperties =
                    serde_json::from_str(&row.try_get::<String>("", "properties")?)
                        .map_err(|_| ItemError::Schema)?;
                if row.try_get::<i64>("", "valid_from")? == next {
                    // A flush may have used either policy for a dirty owner.
                    // Ordinary replacement reconciles its canonical final map;
                    // capture ignores any rows already stamped at this head.
                    replace.project_values(owner, true, &properties).await?;
                } else {
                    add.project_values(owner, false, &properties).await?;
                }
            }
        }
    }
    replace.flush().await?;
    add.flush().await
}
