//! Read-only SQL fixture helpers for the current compact projection layout.
#![allow(dead_code)]
use weft_storage::{
    items::ItemSpaceKey,
    sea_orm::sea_query::{Alias, Expr, ExprTrait, Query},
};

pub fn uuid(id: &str) -> Vec<u8> {
    let parsed = uuid::Uuid::parse_str(id).unwrap();
    assert_eq!(parsed.to_string(), id);
    parsed.as_bytes().to_vec()
}

pub fn owner_kind(kind: &str) -> i64 {
    match kind {
        "item" => 0,
        "edge" => 1,
        _ => panic!("unknown EAV owner kind: {kind}"),
    }
}

pub fn owner_key(key: &ItemSpaceKey, kind: &str, id: &str) -> Expr {
    let (table, identity) = match kind {
        "item" => ("weft_item", "item_id"),
        "edge" => ("weft_item_edge", "edge_id"),
        _ => panic!("unknown EAV owner kind: {kind}"),
    };
    let lookup = Query::select()
        .column(Alias::new("local_id"))
        .from(Alias::new(table))
        .and_where(scope(key))
        .and_where(Expr::col(Alias::new(identity)).eq(uuid(id)))
        .to_owned();
    Expr::SubQuery(None, Box::new(lookup.into()))
}

pub fn owner(key: &ItemSpaceKey, kind: &str, id: &str) -> Expr {
    Expr::col(Alias::new("owner_kind"))
        .eq(owner_kind(kind))
        .and(Expr::col(Alias::new("owner_key")).eq(owner_key(key, kind, id)))
}

pub fn is_eav(table: &str) -> bool {
    matches!(
        table.strip_suffix("_history").unwrap_or(table),
        "weft_item_type"
            | "weft_item_eav_int"
            | "weft_item_eav_real"
            | "weft_item_eav_str"
            | "weft_item_presence"
            | "weft_item_eav_ref"
            | "weft_item_eav_date"
    )
}

/// Normalize EAV snapshots to public UUIDs, including same-input before-images.
fn owner_uuid(table: &str) -> Expr {
    let col = |name: &str| Expr::col((Alias::new(table), Alias::new(name)));
    let lookup = |owner_table: &str, identity: &str| {
        let owner = |name: &str| Expr::col((Alias::new("owner"), Alias::new(name)));
        let history = table.ends_with("_history");
        let mut select = Query::select();
        select
            .column((Alias::new("owner"), Alias::new(identity)))
            .from_as(
                Alias::new(if history {
                    format!("{owner_table}_history")
                } else {
                    owner_table.to_owned()
                }),
                Alias::new("owner"),
            )
            .and_where(owner("space_id").eq(col("space_id")))
            .and_where(owner("local_id").eq(col("owner_key")));
        if history {
            select
                .and_where(owner("input_epoch").eq(col("input_epoch")))
                .and_where(owner("valid_from").lte(col("valid_from")))
                .and_where(owner("valid_to").gt(col("valid_from")));
        }
        Expr::SubQuery(None, Box::new(select.into()))
    };
    Expr::case(col("owner_kind").eq(0_i64), lookup("weft_item", "item_id"))
        .case(
            col("owner_kind").eq(1_i64),
            lookup("weft_item_edge", "edge_id"),
        )
        .finally(Expr::val(None::<Vec<u8>>))
        .into()
}

pub fn scope(key: &ItemSpaceKey) -> Expr {
    let lookup = Query::select()
        .column(Alias::new("space_id"))
        .from(Alias::new("weft_item_space_key"))
        .and_where(Expr::col(Alias::new("app_id")).eq(&key.app_id))
        .and_where(Expr::col(Alias::new("workspace_id")).eq(&key.workspace_id))
        .to_owned();
    Expr::col(Alias::new("space_id")).eq(Expr::SubQuery(None, Box::new(lookup.into())))
}

pub fn namespace(table: &str, key: &ItemSpaceKey) -> Expr {
    match table.strip_suffix("_history").unwrap_or(table) {
        "weft_item"
        | "weft_item_edge"
        | "weft_item_type"
        | "weft_item_eav_int"
        | "weft_item_eav_real"
        | "weft_item_eav_str"
        | "weft_item_presence"
        | "weft_item_eav_ref"
        | "weft_item_eav_date"
        | "weft_item_definition"
        | "weft_item_schema_issue" => scope(key),
        _ => Expr::col(Alias::new("app_id"))
            .eq(&key.app_id)
            .and(Expr::col(Alias::new("workspace_id")).eq(&key.workspace_id)),
    }
}

/// Compare replicated values, never the allocation order of local keys.
pub fn column(table: &str, name: &str) -> Expr {
    if name == "owner_id" && is_eav(table) {
        return owner_uuid(table);
    }
    let (dictionary, id, value) = match name {
        "property_name" => ("weft_item_name", "property_id", "name"),
        "type_id" => ("weft_item_name", "type_id", "name"),
        "path" => ("weft_item_path", "path_id", "path"),
        "path_key" => ("weft_item_path", "path_id", "path_hash"),
        _ => return Expr::col((Alias::new(table), Alias::new(name))),
    };
    let key = if dictionary == "weft_item_name" {
        "name_id"
    } else {
        "path_id"
    };
    Expr::SubQuery(
        None,
        Box::new(
            Query::select()
                .column((Alias::new("dictionary"), Alias::new(value)))
                .from_as(Alias::new(dictionary), Alias::new("dictionary"))
                .and_where(
                    Expr::col((Alias::new("dictionary"), Alias::new(key)))
                        .eq(Expr::col((Alias::new(table), Alias::new(id)))),
                )
                .to_owned()
                .into(),
        ),
    )
}
