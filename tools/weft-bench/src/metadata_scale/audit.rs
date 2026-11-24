use super::{Options, Result, database_url, fixture::*, millis, probe, require};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    fs::File,
    path::Path,
    time::Instant,
};
use weft_storage::{
    Store,
    items::*,
    sea_orm::{
        ConnectionTrait, DbBackend,
        sea_query::{Alias, Expr, ExprTrait, Func, Query, SelectStatement},
    },
};

pub(super) async fn traversal(
    store: &Store,
    fixture: &mut Fixture,
    page_size: u32,
) -> Result<Value> {
    probe::traversal(store, fixture, page_size, false).await
}

const SCALAR_TABLES: [&str; 3] = [
    "weft_item_eav_int",
    "weft_item_eav_real",
    "weft_item_eav_str",
];

const PROJECTION_TABLES: [&str; 12] = [
    "weft_item",
    "weft_item_edge",
    "weft_item_type",
    SCALAR_TABLES[0],
    SCALAR_TABLES[1],
    SCALAR_TABLES[2],
    "weft_item_value_route",
    "weft_item_presence",
    "weft_item_eav_ref",
    "weft_item_eav_date",
    "weft_item_definition",
    "weft_item_schema_issue",
];

pub(super) fn space_id() -> Expr {
    scalar(
        Query::select()
            .column(Alias::new("space_id"))
            .from(Alias::new("weft_item_space_key"))
            .and_where(Expr::col(Alias::new("app_id")).eq(space().app_id))
            .and_where(Expr::col(Alias::new("workspace_id")).eq(space().workspace_id))
            .to_owned(),
    )
}

fn scalar(query: SelectStatement) -> Expr {
    Expr::SubQuery(None, Box::new(query.into()))
}

fn name_id(name: &str) -> Expr {
    scalar(
        Query::select()
            .column(Alias::new("name_id"))
            .from(Alias::new("weft_item_name"))
            .and_where(Expr::col(Alias::new("space_id")).eq(space_id()))
            .and_where(Expr::col(Alias::new("name")).eq(name))
            .to_owned(),
    )
}

pub(super) fn name_value(id: Expr) -> Expr {
    scalar(
        Query::select()
            .column(Alias::new("name"))
            .from(Alias::new("weft_item_name"))
            .and_where(Expr::col(Alias::new("name_id")).eq(id))
            .to_owned(),
    )
}

fn count_query(table: &str) -> SelectStatement {
    let mut query = Query::select();
    query
        .expr_as(Expr::val(1).count(), Alias::new("n"))
        .from(Alias::new(table));
    if PROJECTION_TABLES.contains(&table) {
        query.and_where(Expr::col(Alias::new("space_id")).eq(space_id()));
    } else {
        query
            .and_where(Expr::col(Alias::new("app_id")).eq(space().app_id))
            .and_where(Expr::col(Alias::new("workspace_id")).eq(space().workspace_id));
    }
    query.to_owned()
}

async fn count_rows(store: &Store, query: &SelectStatement) -> Result<u64> {
    let count: i64 = store
        .connection()
        .query_one(query)
        .await?
        .ok_or("missing projection count")?
        .try_get("", "n")?;
    require(count >= 0, "negative projection count")?;
    Ok(count as u64)
}

fn hash_bytes(hasher: &mut blake3::Hasher, value: &[u8]) {
    hasher.update(&(value.len() as u64).to_le_bytes());
    hasher.update(value);
}

fn hash_str(hasher: &mut blake3::Hasher, value: &str) {
    hash_bytes(hasher, value.as_bytes());
}

fn hash_opt_str(hasher: &mut blake3::Hasher, value: Option<&str>) {
    match value {
        Some(text) => {
            hasher.update(&[1]);
            hash_str(hasher, text);
        }
        None => {
            hasher.update(&[0]);
        }
    }
}

fn hash_opt_i64(hasher: &mut blake3::Hasher, value: Option<i64>) {
    match value {
        Some(number) => {
            hasher.update(&[1]);
            hasher.update(&number.to_le_bytes());
        }
        None => {
            hasher.update(&[0]);
        }
    }
}

fn finalize_table_digest(
    overall: &mut blake3::Hasher,
    tables: &mut BTreeMap<String, String>,
    name: &str,
    mut row_hashes: Vec<[u8; 32]>,
) {
    row_hashes.sort_unstable();
    let mut table_hasher = blake3::Hasher::new();
    hash_str(&mut table_hasher, name);
    table_hasher.update(&(row_hashes.len() as u64).to_le_bytes());
    hash_str(overall, name);
    overall.update(&(row_hashes.len() as u64).to_le_bytes());
    for row_hash in &row_hashes {
        table_hasher.update(row_hash);
        overall.update(row_hash);
    }
    tables.insert(
        name.to_owned(),
        table_hasher.finalize().to_hex().to_string(),
    );
}

fn resolve_owner<'a>(
    owner_kind: i64,
    owner_key: i64,
    items: &'a HashMap<i64, Vec<u8>>,
    edges: &'a HashMap<i64, Vec<u8>>,
) -> Result<&'a [u8]> {
    match owner_kind {
        0 => items
            .get(&owner_key)
            .map(Vec::as_slice)
            .ok_or_else(|| "dangling item owner_key in projection digest".into()),
        1 => edges
            .get(&owner_key)
            .map(Vec::as_slice)
            .ok_or_else(|| "dangling edge owner_key in projection digest".into()),
        _ => Err("invalid owner_kind in projection digest".into()),
    }
}

async fn projection_digest(store: &Store) -> Result<Value> {
    let mut names = HashMap::new();
    let name_query = Query::select()
        .columns([Alias::new("name_id"), Alias::new("name")])
        .from(Alias::new("weft_item_name"))
        .and_where(Expr::col(Alias::new("space_id")).eq(space_id()))
        .to_owned();
    for row in store.connection().query_all(&name_query).await? {
        let id: i64 = row.try_get("", "name_id")?;
        let name: String = row.try_get("", "name")?;
        names.insert(id, name);
    }

    let mut paths = HashMap::new();
    let path_query = Query::select()
        .columns([Alias::new("path_id"), Alias::new("path")])
        .from(Alias::new("weft_item_path"))
        .and_where(Expr::col(Alias::new("space_id")).eq(space_id()))
        .to_owned();
    for row in store.connection().query_all(&path_query).await? {
        let id: i64 = row.try_get("", "path_id")?;
        let path: String = row.try_get("", "path")?;
        paths.insert(id, path);
    }

    let mut overall = blake3::Hasher::new();
    let mut tables = BTreeMap::new();

    let mut item_uuids = HashMap::new();
    let item_query = Query::select()
        .columns([
            Alias::new("local_id"),
            Alias::new("item_id"),
            Alias::new("shuffle_key"),
            Alias::new("doc_id"),
            Alias::new("created_by"),
            Alias::new("kind"),
            Alias::new("types"),
            Alias::new("alive"),
            Alias::new("file_hash"),
            Alias::new("file_size"),
            Alias::new("media_type"),
            Alias::new("projected_bytes"),
            Alias::new("title"),
            Alias::new("title_sort"),
            Alias::new("properties"),
            Alias::new("body_ref"),
        ])
        .from(Alias::new("weft_item"))
        .and_where(Expr::col(Alias::new("space_id")).eq(space_id()))
        .to_owned();
    let mut item_hashes = Vec::new();
    for row in store.connection().query_all(&item_query).await? {
        let local_id: i64 = row.try_get("", "local_id")?;
        let item_id: Vec<u8> = row.try_get("", "item_id")?;
        let doc_id: String = row.try_get("", "doc_id")?;
        let created_by: String = row.try_get("", "created_by")?;
        let kind: String = row.try_get("", "kind")?;
        let types: String = row.try_get("", "types")?;
        let alive: bool = row.try_get("", "alive")?;
        let file_hash: Option<String> = row.try_get("", "file_hash")?;
        let file_size: Option<i64> = row.try_get("", "file_size")?;
        let media_type: Option<String> = row.try_get("", "media_type")?;
        let projected_bytes: i64 = row.try_get("", "projected_bytes")?;
        let title: String = row.try_get("", "title")?;
        let title_sort: Vec<u8> = row.try_get("", "title_sort")?;
        let properties: String = row.try_get("", "properties")?;
        let body_ref: Option<String> = row.try_get("", "body_ref")?;
        let mut hasher = blake3::Hasher::new();
        hash_str(&mut hasher, "weft_item");
        hash_bytes(&mut hasher, &item_id);
        hasher.update(&row.try_get::<i64>("", "shuffle_key")?.to_le_bytes());
        hash_str(&mut hasher, &doc_id);
        hash_str(&mut hasher, &created_by);
        hash_str(&mut hasher, &kind);
        hash_str(&mut hasher, &types);
        hasher.update(&[u8::from(alive)]);
        hash_opt_str(&mut hasher, file_hash.as_deref());
        hash_opt_i64(&mut hasher, file_size);
        hash_opt_str(&mut hasher, media_type.as_deref());
        hasher.update(&projected_bytes.to_le_bytes());
        hash_str(&mut hasher, &title);
        hash_bytes(&mut hasher, &title_sort);
        hash_str(&mut hasher, &properties);
        hash_opt_str(&mut hasher, body_ref.as_deref());
        item_hashes.push(*hasher.finalize().as_bytes());
        item_uuids.insert(local_id, item_id);
    }
    finalize_table_digest(&mut overall, &mut tables, "weft_item", item_hashes);

    let mut edge_uuids = HashMap::new();
    let edge_query = Query::select()
        .columns([
            Alias::new("local_id"),
            Alias::new("edge_id"),
            Alias::new("doc_id"),
            Alias::new("created_by"),
            Alias::new("parent_id"),
            Alias::new("child_id"),
            Alias::new("relation_id"),
            Alias::new("types"),
            Alias::new("position"),
            Alias::new("alive"),
            Alias::new("projected_bytes"),
            Alias::new("name"),
            Alias::new("properties"),
        ])
        .from(Alias::new("weft_item_edge"))
        .and_where(Expr::col(Alias::new("space_id")).eq(space_id()))
        .to_owned();
    let mut edge_hashes = Vec::new();
    for row in store.connection().query_all(&edge_query).await? {
        let local_id: i64 = row.try_get("", "local_id")?;
        let edge_id: Vec<u8> = row.try_get("", "edge_id")?;
        let doc_id: String = row.try_get("", "doc_id")?;
        let created_by: String = row.try_get("", "created_by")?;
        let parent_id: Vec<u8> = row.try_get("", "parent_id")?;
        let child_id: Vec<u8> = row.try_get("", "child_id")?;
        let relation_id: i64 = row.try_get("", "relation_id")?;
        let relation = names
            .get(&relation_id)
            .ok_or("dangling relation_id in projection digest")?;
        let types: String = row.try_get("", "types")?;
        let position: Vec<u8> = row.try_get("", "position")?;
        let alive: bool = row.try_get("", "alive")?;
        let projected_bytes: i64 = row.try_get("", "projected_bytes")?;
        let name: String = row.try_get("", "name")?;
        let properties: String = row.try_get("", "properties")?;
        let mut hasher = blake3::Hasher::new();
        hash_str(&mut hasher, "weft_item_edge");
        hash_bytes(&mut hasher, &edge_id);
        hash_str(&mut hasher, &doc_id);
        hash_str(&mut hasher, &created_by);
        hash_bytes(&mut hasher, &parent_id);
        hash_bytes(&mut hasher, &child_id);
        hash_str(&mut hasher, relation);
        hash_str(&mut hasher, &types);
        hash_bytes(&mut hasher, &position);
        hasher.update(&[u8::from(alive)]);
        hasher.update(&projected_bytes.to_le_bytes());
        hash_str(&mut hasher, &name);
        hash_str(&mut hasher, &properties);
        edge_hashes.push(*hasher.finalize().as_bytes());
        edge_uuids.insert(local_id, edge_id);
    }
    finalize_table_digest(&mut overall, &mut tables, "weft_item_edge", edge_hashes);

    let type_query = Query::select()
        .columns([
            Alias::new("owner_kind"),
            Alias::new("owner_key"),
            Alias::new("type_id"),
        ])
        .from(Alias::new("weft_item_type"))
        .and_where(Expr::col(Alias::new("space_id")).eq(space_id()))
        .to_owned();
    let mut type_hashes = Vec::new();
    for row in store.connection().query_all(&type_query).await? {
        let owner_kind: i64 = row.try_get("", "owner_kind")?;
        let owner_key: i64 = row.try_get("", "owner_key")?;
        let type_id: i64 = row.try_get("", "type_id")?;
        let owner_uuid = resolve_owner(owner_kind, owner_key, &item_uuids, &edge_uuids)?;
        let type_name = names
            .get(&type_id)
            .ok_or("dangling type_id in projection digest")?;
        let mut hasher = blake3::Hasher::new();
        hash_str(&mut hasher, "weft_item_type");
        hasher.update(&owner_kind.to_le_bytes());
        hash_bytes(&mut hasher, owner_uuid);
        hash_str(&mut hasher, type_name);
        type_hashes.push(*hasher.finalize().as_bytes());
    }
    finalize_table_digest(&mut overall, &mut tables, "weft_item_type", type_hashes);

    for (table, values) in [
        (
            "weft_item_eav_int",
            &["value_hi", "value_int", "address"][..],
        ),
        ("weft_item_eav_real", &["value_real", "address"][..]),
        (
            "weft_item_eav_str",
            &["value_key", "value_rest", "slot"][..],
        ),
    ] {
        let query = Query::select()
            .columns(
                ["owner_kind", "owner_key", "path_id"]
                    .into_iter()
                    .chain(values.iter().copied())
                    .map(Alias::new),
            )
            .from(Alias::new(table))
            .and_where(Expr::col(Alias::new("space_id")).eq(space_id()))
            .to_owned();
        let mut row_hashes = Vec::new();
        for row in store.connection().query_all(&query).await? {
            let mut hasher = blake3::Hasher::new();
            let kind = row.try_get::<i64>("", "owner_kind")?;
            hash_str(&mut hasher, table);
            hasher.update(&kind.to_le_bytes());
            hash_bytes(
                &mut hasher,
                resolve_owner(
                    kind,
                    row.try_get("", "owner_key")?,
                    &item_uuids,
                    &edge_uuids,
                )?,
            );
            hash_str(
                &mut hasher,
                paths
                    .get(&row.try_get::<i64>("", "path_id")?)
                    .ok_or("dangling scalar path")?,
            );
            for &column in values {
                match column {
                    "value_key" | "value_rest" => {
                        hash_bytes(&mut hasher, &row.try_get::<Vec<u8>>("", column)?)
                    }
                    "value_real" => {
                        hash_bytes(&mut hasher, &row.try_get::<f64>("", column)?.to_le_bytes())
                    }
                    _ => hash_bytes(&mut hasher, &row.try_get::<i64>("", column)?.to_le_bytes()),
                }
            }
            row_hashes.push(*hasher.finalize().as_bytes());
        }
        finalize_table_digest(&mut overall, &mut tables, table, row_hashes);
    }

    let table = "weft_item_value_route";
    let query = Query::select()
        .columns(["path_id", "address", "hint", "occurrences"])
        .from(table)
        .and_where(Expr::col("space_id").eq(space_id()))
        .to_owned();
    let mut row_hashes = Vec::new();
    for row in store.connection().query_all(&query).await? {
        let mut h = blake3::Hasher::new();
        hash_str(&mut h, table);
        hash_str(
            &mut h,
            paths
                .get(&row.try_get::<i64>("", "path_id")?)
                .ok_or("dangling value route path")?,
        );
        for column in ["address", "occurrences"] {
            hash_bytes(&mut h, &row.try_get::<i64>("", column)?.to_le_bytes());
        }
        hash_bytes(&mut h, &row.try_get::<Vec<u8>>("", "hint")?);
        row_hashes.push(*h.finalize().as_bytes());
    }
    finalize_table_digest(&mut overall, &mut tables, table, row_hashes);

    let presence_query = Query::select()
        .columns([
            Alias::new("owner_kind"),
            Alias::new("owner_key"),
            Alias::new("property_id"),
        ])
        .from(Alias::new("weft_item_presence"))
        .and_where(Expr::col(Alias::new("space_id")).eq(space_id()))
        .to_owned();
    let mut presence_hashes = Vec::new();
    for row in store.connection().query_all(&presence_query).await? {
        let owner_kind: i64 = row.try_get("", "owner_kind")?;
        let owner_key: i64 = row.try_get("", "owner_key")?;
        let property_id: i64 = row.try_get("", "property_id")?;
        let owner_uuid = resolve_owner(owner_kind, owner_key, &item_uuids, &edge_uuids)?;
        let property_name = names
            .get(&property_id)
            .ok_or("dangling presence property_id in projection digest")?;
        let mut hasher = blake3::Hasher::new();
        hash_str(&mut hasher, "weft_item_presence");
        hasher.update(&owner_kind.to_le_bytes());
        hash_bytes(&mut hasher, owner_uuid);
        hash_str(&mut hasher, property_name);
        presence_hashes.push(*hasher.finalize().as_bytes());
    }
    finalize_table_digest(
        &mut overall,
        &mut tables,
        "weft_item_presence",
        presence_hashes,
    );

    let reference_query = Query::select()
        .columns([
            Alias::new("owner_kind"),
            Alias::new("owner_key"),
            Alias::new("property_id"),
            Alias::new("target_id"),
        ])
        .from(Alias::new("weft_item_eav_ref"))
        .and_where(Expr::col(Alias::new("space_id")).eq(space_id()))
        .to_owned();
    let mut reference_hashes = Vec::new();
    for row in store.connection().query_all(&reference_query).await? {
        let owner_kind: i64 = row.try_get("", "owner_kind")?;
        let owner_key: i64 = row.try_get("", "owner_key")?;
        let property_id: i64 = row.try_get("", "property_id")?;
        let target_id: Vec<u8> = row.try_get("", "target_id")?;
        let owner_uuid = resolve_owner(owner_kind, owner_key, &item_uuids, &edge_uuids)?;
        let property_name = names
            .get(&property_id)
            .ok_or("dangling reference property_id in projection digest")?;
        let mut hasher = blake3::Hasher::new();
        hash_str(&mut hasher, "weft_item_eav_ref");
        hasher.update(&owner_kind.to_le_bytes());
        hash_bytes(&mut hasher, owner_uuid);
        hash_str(&mut hasher, property_name);
        hash_bytes(&mut hasher, &target_id);
        reference_hashes.push(*hasher.finalize().as_bytes());
    }
    finalize_table_digest(
        &mut overall,
        &mut tables,
        "weft_item_eav_ref",
        reference_hashes,
    );

    let time_query = Query::select()
        .columns([
            Alias::new("owner_kind"),
            Alias::new("owner_key"),
            Alias::new("path_id"),
            Alias::new("time_key"),
        ])
        .from(Alias::new("weft_item_eav_date"))
        .and_where(Expr::col(Alias::new("space_id")).eq(space_id()))
        .to_owned();
    let mut time_hashes = Vec::new();
    for row in store.connection().query_all(&time_query).await? {
        let owner_kind: i64 = row.try_get("", "owner_kind")?;
        let owner_key: i64 = row.try_get("", "owner_key")?;
        let path_id: i64 = row.try_get("", "path_id")?;
        let time_key: i64 = row.try_get("", "time_key")?;
        let owner_uuid = resolve_owner(owner_kind, owner_key, &item_uuids, &edge_uuids)?;
        let path_text = paths
            .get(&path_id)
            .ok_or("dangling time path_id in projection digest")?;
        let mut hasher = blake3::Hasher::new();
        hash_str(&mut hasher, "weft_item_eav_date");
        hasher.update(&owner_kind.to_le_bytes());
        hash_bytes(&mut hasher, owner_uuid);
        hash_str(&mut hasher, path_text);
        hasher.update(&time_key.to_le_bytes());
        time_hashes.push(*hasher.finalize().as_bytes());
    }
    finalize_table_digest(&mut overall, &mut tables, "weft_item_eav_date", time_hashes);

    let definition_query = Query::select()
        .columns([
            Alias::new("item_id"),
            Alias::new("kind"),
            Alias::new("name_id"),
            Alias::new("active"),
            Alias::new("definition"),
        ])
        .from(Alias::new("weft_item_definition"))
        .and_where(Expr::col(Alias::new("space_id")).eq(space_id()))
        .to_owned();
    let mut definition_hashes = Vec::new();
    for row in store.connection().query_all(&definition_query).await? {
        let item_id: Vec<u8> = row.try_get("", "item_id")?;
        let kind: String = row.try_get("", "kind")?;
        let name_id: i64 = row.try_get("", "name_id")?;
        let active: bool = row.try_get("", "active")?;
        let definition: String = row.try_get("", "definition")?;
        let name = names
            .get(&name_id)
            .ok_or("dangling definition name_id in projection digest")?;
        let mut hasher = blake3::Hasher::new();
        hash_str(&mut hasher, "weft_item_definition");
        hash_bytes(&mut hasher, &item_id);
        hash_str(&mut hasher, &kind);
        hash_str(&mut hasher, name);
        hasher.update(&[u8::from(active)]);
        hash_str(&mut hasher, &definition);
        definition_hashes.push(*hasher.finalize().as_bytes());
    }
    finalize_table_digest(
        &mut overall,
        &mut tables,
        "weft_item_definition",
        definition_hashes,
    );

    let issue_query = Query::select()
        .columns([
            Alias::new("owner_kind"),
            Alias::new("owner_id"),
            Alias::new("schema_id"),
            Alias::new("code"),
        ])
        .from(Alias::new("weft_item_schema_issue"))
        .and_where(Expr::col(Alias::new("space_id")).eq(space_id()))
        .to_owned();
    let mut issue_hashes = Vec::new();
    for row in store.connection().query_all(&issue_query).await? {
        let owner_kind: String = row.try_get("", "owner_kind")?;
        let owner_id: Vec<u8> = row.try_get("", "owner_id")?;
        let schema_id: Vec<u8> = row.try_get("", "schema_id")?;
        let code: String = row.try_get("", "code")?;
        let mut hasher = blake3::Hasher::new();
        hash_str(&mut hasher, "weft_item_schema_issue");
        hash_str(&mut hasher, &owner_kind);
        hash_bytes(&mut hasher, &owner_id);
        hash_bytes(&mut hasher, &schema_id);
        hash_str(&mut hasher, &code);
        issue_hashes.push(*hasher.finalize().as_bytes());
    }
    finalize_table_digest(
        &mut overall,
        &mut tables,
        "weft_item_schema_issue",
        issue_hashes,
    );

    Ok(json!({
        "overall": overall.finalize().to_hex().to_string(),
        "tables": tables,
    }))
}

async fn selective_properties(store: &Store, fixture: &Fixture) -> Result<Value> {
    let mut checks = BTreeMap::new();
    for name in ["fixture_seed", "author_ordinal"] {
        let definition_query = Query::select()
            .column(Alias::new("definition"))
            .from(Alias::new("weft_item_definition"))
            .and_where(Expr::col(Alias::new("space_id")).eq(space_id()))
            .and_where(Expr::col(Alias::new("kind")).eq("property"))
            .and_where(Expr::col(Alias::new("name_id")).eq(name_id(name)))
            .and_where(Expr::col(Alias::new("active")).eq(true))
            .limit(2)
            .to_owned();
        let definitions = store.connection().query_all(&definition_query).await?;
        require(
            definitions.len() == 1,
            "fixture unindexed property definition is missing or duplicated",
        )?;
        let definition: String = definitions[0].try_get("", "definition")?;
        let definition: ItemPropertyDefinition = serde_json::from_str(&definition)?;
        require(
            definition.name == name && !definition.value_index,
            "fixture audit expected an explicit disabled value index",
        )?;
        let mut presence = count_query("weft_item_presence");
        presence.and_where(Expr::col(Alias::new("property_id")).eq(name_id(name)));
        let presence_rows = count_rows(store, &presence).await?;
        let expected_presence = if name == "fixture_seed" {
            fixture.manifest.count
        } else {
            fixture.work_count()
        };
        require(
            presence_rows == expected_presence,
            "unindexed property lost source presence rows",
        )?;
        // These fixture fields are top-level scalars. Match both the actual JSON
        // path and its lookup digest; no JSON scan or assumed per-item row count.
        let path = serde_json::to_string(&[name])?;
        let path_key = blake3::hash(path.as_bytes()).as_bytes().to_vec();
        let path_id = scalar(
            Query::select()
                .column(Alias::new("path_id"))
                .from(Alias::new("weft_item_path"))
                .and_where(Expr::col(Alias::new("space_id")).eq(space_id()))
                .and_where(Expr::col(Alias::new("path_hash")).eq(path_key))
                .and_where(Expr::col(Alias::new("path")).eq(path))
                .to_owned(),
        );
        let mut value_counts = BTreeMap::new();
        for table in SCALAR_TABLES.into_iter().chain(["weft_item_eav_date"]) {
            let mut query = count_query(table);
            query.and_where(Expr::col(Alias::new("path_id")).eq(path_id.clone()));
            let rows = count_rows(store, &query).await?;
            require(
                rows == 0,
                "unindexed fixture property has value projection rows",
            )?;
            value_counts.insert(table, rows);
        }
        checks.insert(name, json!({
            "status": "passed", "policy": "value_index_false", "path": [name], "presence_rows": presence_rows,
            "value_projection_rows": value_counts,
        }));
    }
    Ok(json!(checks))
}

async fn edge_projection_counts(store: &Store, fixture: &Fixture) -> Result<Value> {
    let salt = fixture.salt();
    let (base_authored_edges, base_tagged_edges) =
        (0..fixture.work_count()).fold((0u64, 0u64), |(authored, tagged), work| {
            (
                authored + authors(work, salt).len() as u64,
                tagged + tags(work, salt).len() as u64,
            )
        });
    let growth = fixture.growth_projection();
    let (added_properties, added_types) = if let Some(growth) = &growth {
        let count = |field: &str| -> Result<u64> {
            growth[field]
                .as_u64()
                .ok_or_else(|| format!("missing unsigned growth projection count: {field}").into())
        };
        require(
            count("base_authored_edges")? == base_authored_edges
                && count("base_tagged_edges")? == base_tagged_edges,
            "growth projection base differs from fixture authors/tags model",
        )?;
        let authored = count("added_authored_edges")?;
        let tagged = count("added_tagged_edges")?;
        let properties = 3 * authored + 2 * tagged;
        let types = authored + tagged;
        require(
            count("added_scalar_properties")? == properties
                && count("added_presence_rows")? == properties
                && count("added_types")? == types,
            "growth projection increments differ from assertion formula",
        )?;
        (properties, types)
    } else {
        (0, 0)
    };
    // Directory and scope-witness edges have no properties or type memberships.
    // All base assertions come from authors/tags, including parallel assertions.
    let properties = 3 * base_authored_edges + 2 * base_tagged_edges + added_properties;
    let expected_rows = BTreeMap::from([
        ("scalar_values", properties),
        ("weft_item_presence", properties),
        (
            "weft_item_type",
            base_authored_edges + base_tagged_edges + added_types,
        ),
    ]);
    let mut actual_rows = BTreeMap::new();
    for (&table, &expected) in &expected_rows {
        let mut actual = 0;
        for &physical in if table == "scalar_values" {
            &SCALAR_TABLES[..]
        } else {
            std::slice::from_ref(&table)
        } {
            let mut query = count_query(physical);
            query.and_where(Expr::col(Alias::new("owner_kind")).eq(1_i64));
            actual += count_rows(store, &query).await?;
        }
        if actual != expected {
            return Err(format!(
                "edge projection count differs for {table}: expected={expected}, actual={actual}"
            )
            .into());
        }
        actual_rows.insert(table, actual);
    }
    Ok(json!({"status": "passed", "owner_kind": "edge",
        "expectation_source": "fixture authors/tags model and declared growth prefix",
        "base_authored_edges": base_authored_edges, "base_tagged_edges": base_tagged_edges,
        "growth_projection": growth, "expected_rows": expected_rows, "actual_rows": actual_rows}))
}

async fn time_column_types(store: &Store) -> Result<Value> {
    let mut result = BTreeMap::new();
    for table in ["weft_item_eav_date", "weft_item_eav_date_history"] {
        let mut query = Query::select();
        let expected = match store.connection().get_database_backend() {
            DbBackend::Sqlite => {
                query
                    .expr_as(Expr::col(Alias::new("type")), Alias::new("data_type"))
                    .from_function(
                        Func::cust(Alias::new("pragma_table_info")).arg(table),
                        Alias::new("columns"),
                    )
                    .and_where(Expr::col(Alias::new("name")).eq("time_key"));
                "integer"
            }
            DbBackend::Postgres => {
                query
                    .column(Alias::new("data_type"))
                    .from((Alias::new("information_schema"), Alias::new("columns")))
                    .and_where(
                        Expr::col(Alias::new("table_schema"))
                            .eq(Func::cust(Alias::new("current_schema"))),
                    )
                    .and_where(Expr::col(Alias::new("table_name")).eq(table))
                    .and_where(Expr::col(Alias::new("column_name")).eq("time_key"));
                "bigint"
            }
            _ => return Err("unsupported Time audit backend".into()),
        };
        let row = store
            .connection()
            .query_one(&query)
            .await?
            .ok_or("missing Time column")?;
        let actual: String = row.try_get("", "data_type")?;
        require(
            actual.eq_ignore_ascii_case(expected),
            "Time projection is not native signed i64",
        )?;
        result.insert(table, actual.to_ascii_lowercase());
    }
    Ok(json!(result))
}

async fn projection_counts(store: &Store, fixture: &Fixture) -> Result<Value> {
    let mut counts = BTreeMap::new();
    for table in PROJECTION_TABLES.into_iter().chain([
        "weft_item_shard",
        "weft_item_operation",
        "weft_item_fragment_chunk",
    ]) {
        counts.insert(table, count_rows(store, &count_query(table)).await?);
    }
    let schema_items = fixture.manifest.schema_ids.len() as u64;
    require(
        counts["weft_item"] == fixture.manifest.count + schema_items + 1
            && counts["weft_item_edge"] == fixture.edge_count() + 1,
        "SQL projection counts differ",
    )?;
    require(
        counts["weft_item_type"] == fixture.type_memberships(),
        "type index membership count differs",
    )?;
    require(
        schema_items > 0 && counts["weft_item_definition"] == schema_items,
        "schema projection count differs from registered manifest",
    )?;
    // Manifest identities stay UUIDs; resolve this database's schema owner keys.
    let schema_owners = Query::select()
        .column(Alias::new("local_id"))
        .from(Alias::new("weft_item"))
        .and_where(Expr::col(Alias::new("space_id")).eq(space_id()))
        .and_where(
            Expr::col(Alias::new("item_id")).is_in(
                fixture
                    .manifest
                    .schema_ids
                    .values()
                    .map(|id| uuid::Uuid::parse_str(id).map(|id| id.as_bytes().to_vec()))
                    .collect::<std::result::Result<Vec<_>, _>>()?,
            ),
        )
        .to_owned();
    let mut schema_properties = 0;
    let mut scalar_rows = 0_u64;
    for table in SCALAR_TABLES {
        let mut query = count_query(table);
        query
            .and_where(Expr::col(Alias::new("owner_kind")).eq(0_i64))
            .and_where(Expr::col(Alias::new("owner_key")).in_subquery(schema_owners.clone()));
        schema_properties += count_rows(store, &query).await?;
        scalar_rows += counts[table];
    }
    let business_properties = scalar_rows
        .checked_sub(schema_properties)
        .ok_or("invalid schema projection count")?;
    Ok(json!({"tables": counts, "schema_items": schema_items,
        "schema_property_index_rows": schema_properties,
        "business_property_index_rows": business_properties,
        "selective_properties": selective_properties(store, fixture).await?,
        "edge_projection_audit": edge_projection_counts(store, fixture).await?,
        "time_key_column_types": time_column_types(store).await?,
        "property_row_definition": "distinct (owner,path,kind,value) scalar/null rows under effective value_index=true definitions; array members share their path; containers have no value row",
        "ordering_projection": "title_sort is stored on weft_item; Time current/history use native signed i64; indexed scalars use native integer, double and split UTF-8 keys; retained Time charge is 8 logical bytes, independent of file allocation"}))
}

fn equal_projection_counts(expected: &Value, actual: &Value) -> Result<()> {
    for table in PROJECTION_TABLES {
        let expected = expected["tables"][table]
            .as_u64()
            .ok_or_else(|| format!("missing source projection count for {table}"))?;
        let actual = actual["tables"][table]
            .as_u64()
            .ok_or_else(|| format!("missing replica projection count for {table}"))?;
        if expected != actual {
            return Err(format!(
                "SQL projection count differs for {table}: source={expected}, replica={actual}"
            )
            .into());
        }
    }
    Ok(())
}

async fn plans(store: &Store, fixture: &mut Fixture, page_size: u32) -> Result<Value> {
    let mut plans = Vec::new();
    let mut coverage = BTreeMap::new();
    for case in probe::cases(fixture)? {
        if !matches!(&case.query.scope, ItemQueryScope::Reachable { .. })
            || !matches!(&case.query.predicate, ItemPredicate::And { predicates } if predicates.iter().any(|p| matches!(p, ItemPredicate::Relation { .. })))
        {
            continue;
        }
        let order = match case.query.order.as_slice() {
            [ItemQueryOrder::Title { .. }] => "title",
            [ItemQueryOrder::Time { .. }] => "time",
            [ItemQueryOrder::Shuffle { .. }] => "shuffle",
            [] => continue,
            _ => return Err("scale audit expects its declared single-key workloads".into()),
        };
        if coverage.get(order) == Some(&true) {
            continue;
        }
        let first = probe::validate_first(store, fixture, &case, page_size).await?;
        let first_rows = first.entries.len();
        let (anchor, anchor_limit) = if !first.has_more && first_rows > 1 {
            // Page size is not part of cursor identity. A short first page supplies
            // a real continuation even when the configured page contains all rows.
            (probe::validate_first(store, fixture, &case, 1).await?, 1)
        } else {
            (first, page_size)
        };
        let mut positions = vec![("first", String::new())];
        if anchor.has_more {
            require(
                !anchor.through.is_empty(),
                "continuation plan has no real cursor",
            )?;
            positions.push(("continuation", anchor.through));
        }
        let continuation = coverage.entry(order).or_insert(false);
        *continuation |= anchor.has_more;
        for (position, after) in positions {
            // Store uses the production query builder, validation and cursor decoding.
            let details = store
                .item_query_explain(&space(), &case.query, &after, page_size)
                .await?;
            require(!details.is_empty(), "production query returned no plan")?;
            plans.push(json!({"query": case.name, "position": position,
                "item_query": case.query, "after": after, "limit": page_size,
                "features": [order, "subtree_and_relations"], "validated_first_rows": first_rows,
                "continuation_anchor_limit": if position == "continuation" { Some(anchor_limit) } else { None },
                "details": details}));
        }
    }
    require(
        ["title", "time", "shuffle"]
            .iter()
            .all(|feature| coverage.contains_key(feature)),
        "representative Title/Time/Shuffle/subtree+relations production plans missing",
    )?;
    Ok(
        json!({"source": "Store::item_query_explain", "shared_production_builder": true,
        "backend": "sqlite", "analyze": false, "synthetic_fixture_only": true,
        "scope": "Production SQL EXPLAIN QUERY PLAN for subtree + relation predicates under each order; plan rows are evidence for review, not an automatic bounded-access or latency assertion",
        "continuation_coverage": coverage,
        "continuation_contract": "false means available representative queries returned at most one row; no cursor is fabricated",
        "plans": plans}),
    )
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct SyncProgress {
    source_epoch: String,
    input_fingerprint: String,
    through: u64,
}

fn save_progress(
    path: &Path,
    source_epoch: &str,
    input_fingerprint: &str,
    through: u64,
) -> Result<()> {
    let parent = path
        .parent()
        .ok_or("raw sync progress has no parent directory")?;
    let temporary = path.with_extension("next.json");
    let file = File::create(&temporary)?;
    serde_json::to_writer(
        &file,
        &SyncProgress {
            source_epoch: source_epoch.into(),
            input_fingerprint: input_fingerprint.into(),
            through,
        },
    )?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(temporary, path)?;
    File::open(parent)?.sync_all()?;
    Ok(())
}

pub(super) async fn catch_up(
    source: &Store,
    target: &Store,
    state: &ItemSpaceState,
    mut through: u64,
    progress: &Path,
    input_fingerprint: &str,
) -> Result<Value> {
    let initial = through;
    let target_before = target.item_state(&space()).await?;
    require(
        target_before.head <= state.head,
        "raw sync target is beyond the fixed source",
    )?;
    let mut bytes = 0u64;
    let mut pages = 0;
    let started = Instant::now();
    while through < state.head {
        let page = source
            .item_page(&space(), Some(&state.epoch), through, 4)
            .await?;
        require(
            page.state == *state && !page.entries.is_empty(),
            "source raw history changed during transfer",
        )?;
        let mut expected = through;
        for batch in page.entries {
            expected += 1;
            require(batch.sequence == expected, "raw source sequence gap")?;
            let manifest = batch.manifest;
            let accepted = target.item_receive_manifest(&space(), &manifest).await?;
            require(
                accepted.receipts.len() == 1 && accepted.receipts[0].batch_id == batch.batch_id,
                "manifest receipt mismatch",
            )?;
            let mut receipt = accepted.receipts[0].clone();
            for part in &manifest.parts {
                for offset in (0..part.bytes).step_by(MAX_ITEM_FRAGMENT_CHUNK_BYTES) {
                    let chunk = source
                        .item_fragment(&space(), &batch.batch_id, &part.doc_id, offset)
                        .await?
                        .ok_or("raw source fragment missing")?;
                    require(
                        chunk.offset == offset
                            && chunk.hash == part.hash
                            && chunk.total_bytes == part.bytes,
                        "raw fragment identity differs",
                    )?;
                    bytes += chunk.bytes.len() as u64;
                    let ack = target.item_receive_fragment(&space(), &chunk).await?;
                    require(
                        ack.durable
                            && ack.batch_id == batch.batch_id
                            && ack.doc_id == part.doc_id
                            && ack.offset == offset,
                        "fragment was not durably acknowledged",
                    )?;
                    receipt = ack.operation.ok_or("raw operation receipt missing")?;
                }
            }
            require(
                receipt.applied && receipt.durable && receipt.sequence == expected,
                "raw update remained pending",
            )?;
        }
        require(
            page.through == expected && expected > through,
            "raw cursor skipped a batch",
        )?;
        through = page.through;
        pages += 1;
        save_progress(progress, &state.epoch, input_fingerprint, through)?;
    }
    let actual = target.item_state(&space()).await?;
    let mut expected = state.clone();
    expected.peer_id = target_before.peer_id;
    expected.epoch.clone_from(&target_before.epoch);
    require(
        actual == expected && source.item_state(&space()).await? == *state,
        "raw replicas did not converge",
    )?;
    Ok(
        json!({"from": initial, "through": through, "batches": through - initial, "pages": pages,
        "source_epoch": state.epoch, "input_fingerprint": input_fingerprint,
        "source_state": state, "target_before": target_before, "target_after": actual,
        "raw_fragment_bytes": bytes, "duration_ms": millis(started),
        "progress_durability": "durable target receipts, file fsync, atomic replacement, parent directory fsync",
        "transport": "production Store manifest/chunk APIs, same process; no HTTP/automatic peer sync claim"}),
    )
}

fn verify_sync_edit_state(
    before: &ItemSpaceState,
    after: &ItemSpaceState,
    duplicate: bool,
) -> Result<()> {
    if duplicate {
        return require(before == after, "duplicate sync edit changed source state");
    }
    let expected = super::grow::advanced(before, 0, 1)?;
    require(
        after == &expected,
        "new sync edit did not advance only head/change_head/source writer by one",
    )
}

async fn synchronize(
    source: &Store,
    fixture: &mut Fixture,
    root: &Path,
    page_size: u32,
    all_cases: bool,
) -> Result<Value> {
    require(root.is_absolute(), "sync-target must be absolute")?;
    let before = fixture.state(source).await?;
    let input_fingerprint = fixture.manifest.input_fingerprint.clone();
    require(
        !input_fingerprint.is_empty(),
        "fixture input fingerprint is empty",
    )?;
    let marker = root.join("raw-sync.json");
    let target_reused = root.exists();
    let mode = if target_reused { "catch-up" } else { "initial" };
    let through = if target_reused {
        let saved: SyncProgress = serde_json::from_reader(File::open(&marker)?)?;
        require(
            saved.source_epoch == before.epoch && saved.input_fingerprint == input_fingerprint,
            "sync target belongs to another source epoch or fixture input",
        )?;
        saved.through
    } else {
        std::fs::create_dir(root)?;
        let parent = root.parent().ok_or("sync target has no parent directory")?;
        File::open(parent)?.sync_all()?;
        save_progress(&marker, &before.epoch, &input_fingerprint, 0)?;
        0
    };
    require(
        through <= before.head,
        "raw sync cursor exceeds source head",
    )?;
    let target = if through == 0 {
        Store::open(&database_url(root)).await?
    } else {
        Store::open_existing(&database_url(root)).await?
    };
    let mut checks = BTreeMap::new();
    let outcome: Result<()> = async {
        if super::successor::isolated_database(fixture).is_some() {
            super::successor::check_sync_target(
                fixture,
                root,
                &target.item_state(&space()).await?,
            )?;
        }
        let mut full = catch_up(
            source,
            &target,
            &before,
            through,
            &marker,
            &input_fingerprint,
        )
        .await?;
        full["mode"] = json!(mode);
        full["target_reused"] = json!(target_reused);
        checks.insert("full", full);
        checks.insert(
            "full_indexed_edits",
            probe::verify_indexed_edits(&target, fixture).await?,
        );
        checks.insert(
            "full_projection_audit",
            probe::traversal(&target, fixture, page_size, all_cases).await?,
        );
        let full_counts = projection_counts(&target, fixture).await?;
        let source_counts = projection_counts(source, fixture).await?;
        checks.insert("full_projection_counts", full_counts);
        checks.insert("source_before_projection_counts", source_counts);
        equal_projection_counts(
            &checks["source_before_projection_counts"],
            &checks["full_projection_counts"],
        )?;
        checks.insert("full_index_counts_equal", json!(true));
        let mut source_edit = probe::local_edit(source, fixture, true).await?;
        let duplicate = source_edit["duplicate"]
            .as_bool()
            .ok_or("sync edit report is missing duplicate status")?;
        let after = fixture.state(source).await?;
        let state_check = verify_sync_edit_state(&before, &after, duplicate);
        source_edit["state_before"] = json!(before);
        source_edit["state_after"] = json!(after);
        source_edit["expected_state_delta"] = json!(u64::from(!duplicate));
        source_edit["state_transition_verified"] = json!(state_check.is_ok());
        checks.insert("source_edit", source_edit);
        state_check?;
        checks.insert(
            "incremental",
            catch_up(
                source,
                &target,
                &after,
                before.head,
                &marker,
                &input_fingerprint,
            )
            .await?,
        );
        let id = fixture.id(WORK_START)?;
        let source_item = source.item_get(&space(), &id).await?;
        require(
            source_item.is_some() && source_item == target.item_get(&space(), &id).await?,
            "incremental nested update differs",
        )?;
        checks.insert("nested_converged", json!(true));
        checks.insert(
            "incremental_indexed_edits",
            probe::verify_indexed_edits(&target, fixture).await?,
        );
        checks.insert(
            "incremental_projection_audit",
            traversal(&target, fixture, page_size).await?,
        );
        checks.insert(
            "incremental_projection_counts",
            projection_counts(&target, fixture).await?,
        );
        checks.insert(
            "source_after_projection_counts",
            projection_counts(source, fixture).await?,
        );
        equal_projection_counts(
            &checks["source_after_projection_counts"],
            &checks["incremental_projection_counts"],
        )?;
        checks.insert("incremental_index_counts_equal", json!(true));
        Ok(())
    }
    .await;
    let close = target.close().await;
    let passed = outcome.is_ok() && close.is_ok();
    let result = json!({"status": if passed { "passed" } else { "failed" }, "mode": mode,
        "target_reused": target_reused, "result": checks,
        "error": outcome.err().map(|e| e.to_string()), "target_closed": close.is_ok(),
        "close_error": close.err().map(|e| e.to_string())});
    if !passed {
        return Err(format!("raw synchronization failed: {result}").into());
    }
    let reopened = match Store::open_existing(&database_url(root)).await {
        Ok(target) => {
            let mut checks = BTreeMap::new();
            let recovered: Result<()> = async {
                checks.insert("reads", probe::reopen(&target, fixture, page_size).await?);
                let counts = projection_counts(&target, fixture).await?;
                equal_projection_counts(
                    &result["result"]["incremental_projection_counts"],
                    &counts,
                )?;
                checks.insert("projection_counts", counts);
                checks.insert("index_counts_equal", json!(true));
                Ok(())
            }
            .await;
            let close = target.close().await;
            json!({"status": if recovered.is_ok() && close.is_ok() { "passed" } else { "failed" },
                "result": checks, "error": recovered.err().map(|e| e.to_string()),
                "closed": close.is_ok(), "close_error": close.err().map(|e| e.to_string())})
        }
        Err(error) => json!({"status": "failed", "open_error": error.to_string(),
            "closed": null, "close_error": null}),
    };
    let passed = reopened["status"] == "passed";
    let report = json!({"mode": mode, "target_reused": target_reused,
        "source_database": fixture.database_path(), "target_database": root.join("graph.sqlite3"),
        "transfer": result, "replica_reopen": reopened,
        "reopen_scope": "target Store closed and opened again in this process; operating-system caches retained"});
    if !passed {
        return Err(format!("replica reopen failed: {report}").into());
    }
    Ok(report)
}

pub(super) async fn run(store: &Store, fixture: &mut Fixture, options: &Options) -> Result<Value> {
    // Settle an interrupted original edit before any complete-witness check or
    // source snapshot. Read-only reopen deliberately never performs this replay.
    let pending_edit_recovery = super::edit::recover_pending_edits(store, fixture).await?;
    // Rebuild must carry an actual indexed edit even when audit follows seed
    // directly. The fixed command is idempotent after a prior probe invocation.
    let preparation_edit = if options.rebuild {
        Some(probe::local_edit(store, fixture, false).await?)
    } else {
        None
    };
    let before = fixture.state(store).await?;
    let indexed_before = probe::verify_indexed_edits(store, fixture).await?;
    let traversal_before =
        probe::traversal(store, fixture, options.page_size, options.full_traversal).await?;
    let counts = projection_counts(store, fixture).await?;
    let query_plans = plans(store, fixture, options.page_size).await?;
    let rebuild = if options.rebuild {
        let before_digest = projection_digest(store).await?;
        let started = Instant::now();
        let rebuilt = if options.from_genesis {
            store.item_rebuild_from_genesis(&space()).await?
        } else {
            store.item_rebuild(&space()).await?
        };
        let duration = millis(started);
        require(
            rebuilt.item_count == before.item_count
                && rebuilt.edge_count == before.edge_count
                && rebuilt.applied_version == before.applied_version
                && rebuilt.pending == 0,
            "raw rebuild changed logical state",
        )?;
        let indexed_after = probe::verify_indexed_edits(store, fixture).await?;
        require(
            indexed_before == indexed_after,
            "raw rebuild changed indexed edit query results",
        )?;
        let checked =
            probe::traversal(store, fixture, options.page_size, options.full_traversal).await?;
        let after_counts = projection_counts(store, fixture).await?;
        require(counts == after_counts, "raw rebuild changed index counts")?;
        let after_digest = projection_digest(store).await?;
        require(
            before_digest == after_digest,
            "raw rebuild changed projection digest",
        )?;
        json!({"status": "passed",
            "mode": if options.from_genesis { "from_genesis" } else { "checkpoint" },
            "duration_ms": duration, "complete_query_audit": checked,
            "projection_counts": after_counts, "index_counts_equal": true,
            "projection_digest": after_digest, "projection_digest_equal": true,
            "preparation_edit": preparation_edit, "indexed_edits_before": indexed_before,
            "indexed_edits_after": indexed_after})
    } else {
        json!({"status": "not_run"})
    };
    let sync = match &options.sync_target {
        Some(root) => {
            synchronize(
                store,
                fixture,
                root,
                options.page_size,
                options.full_traversal,
            )
            .await?
        }
        None => json!({"status": "not_run"}),
    };
    Ok(
        json!({"traversals": traversal_before, "projection_counts": counts,
        "pending_edit_recovery": pending_edit_recovery,
        "indexed_edits": indexed_before,
        "query_plans": query_plans, "raw_rebuild": rebuild, "raw_sync": sync,
        "expected": fixture.expected(), "state": fixture.state(store).await?,
        "coverage": {"sqlite": true, "postgres": false, "nas": false, "http_sync": false,
            "full_library_identity_audit": true, "bounded_identity_memory": false,
            "query_identity_and_order_oracle": true,
            "traversal_cases": if options.full_traversal { "all" } else { "representative" },
            "incremental_traversal_cases": "representative"}}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn source_state() -> ItemSpaceState {
        ItemSpaceState {
            key: space(),
            epoch: "source-epoch".into(),
            peer_id: 17,
            head: 40,
            change_head: 40,
            applied_version: vec![
                ItemPeerVersion {
                    peer_id: 5,
                    counter: 11,
                },
                ItemPeerVersion {
                    peer_id: 17,
                    counter: 29,
                },
            ],
            pending: 0,
            item_count: 10_017,
            edge_count: 100_000,
        }
    }

    #[test]
    fn duplicate_sync_edit_requires_complete_state_equality() {
        let before = source_state();
        assert!(verify_sync_edit_state(&before, &before, true).is_ok());
        let mut changed = before.clone();
        changed.applied_version[1].counter += 1;
        assert!(verify_sync_edit_state(&before, &changed, true).is_err());
        let mut changed = before.clone();
        changed.edge_count += 1;
        assert!(verify_sync_edit_state(&before, &changed, true).is_err());
    }

    #[test]
    fn new_sync_edit_advances_only_the_source_writer_and_publication_heads() {
        let before = source_state();
        assert!(verify_sync_edit_state(&before, &before, false).is_err());
        let mut after = before.clone();
        after.head += 1;
        after.change_head += 1;
        after.applied_version[1].counter += 1;
        assert!(verify_sync_edit_state(&before, &after, false).is_ok());
        assert!(verify_sync_edit_state(&before, &after, true).is_err());
        after.applied_version[0].counter += 1;
        assert!(verify_sync_edit_state(&before, &after, false).is_err());
    }
}
