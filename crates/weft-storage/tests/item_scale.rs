#![cfg(not(target_arch = "wasm32"))]
//! Serialized `weft-storage` production-Store measurement. The fixture driver keeps UUID mappings
//! in a fixed-width sidecar file, not an in-memory million-node graph.
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::{File, OpenOptions},
    io::{BufRead, BufReader, Read, Seek, SeekFrom, Write},
    path::PathBuf,
    time::Instant,
};
use weft_storage::{
    Store,
    items::*,
    sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    },
};
#[derive(Deserialize)]
struct InputItem {
    input_id: String,
    kind: String,
    title: String,
    properties: ItemProperties,
    content_group: Option<String>,
    content_bytes: Option<u64>,
}
#[derive(Deserialize)]
struct InputEdge {
    parent: String,
    child: String,
    name: String,
    order: String,
}
fn ordinal(id: &str) -> usize {
    id.strip_prefix("input-").unwrap().parse().unwrap()
}
fn millis(t: Instant) -> f64 {
    t.elapsed().as_secs_f64() * 1000.0
}
fn mapped(file: &mut File, index: usize) -> String {
    file.seek(SeekFrom::Start(index as u64 * 36)).unwrap();
    let mut bytes = [0; 36];
    file.read_exact(&mut bytes).unwrap();
    String::from_utf8(bytes.to_vec()).unwrap()
}
fn descriptor(input: &InputItem) -> ItemFile {
    // Hash actual deterministic synthetic content of the declared size. No CAS or
    // availability fact is fabricated; file transfer/ingest is outside this storage probe.
    let group = input.content_group.as_ref().unwrap().as_bytes();
    let size = input.content_bytes.unwrap();
    let mut block = [0u8; 8192];
    for (i, b) in block.iter_mut().enumerate() {
        *b = group[i % group.len()];
    }
    let mut hash = blake3::Hasher::new();
    let mut remaining = size;
    while remaining > 0 {
        let n = std::cmp::Ord::min(remaining, block.len() as u64) as usize;
        hash.update(&block[..n]);
        remaining -= n as u64;
    }
    ItemFile {
        hash: hash.finalize().to_hex().to_string(),
        size,
        media_type: "application/octet-stream".into(),
    }
}
async fn items(
    store: &Store,
    key: &ItemSpaceKey,
    map: &mut File,
    batch: &mut Vec<ItemMutation>,
    number: usize,
    elapsed: &mut f64,
) {
    if batch.is_empty() {
        return;
    }
    let start = Instant::now();
    let receipt = store
        .item_mutate(key, &format!("items-{number}"), None, batch)
        .await
        .unwrap();
    *elapsed += millis(start);
    assert!(receipt.receipt.applied && receipt.receipt.durable);
    for mutation in batch.drain(..) {
        let ItemMutation::Create { temp_id, .. } = mutation else {
            unreachable!()
        };
        let id = &receipt.created_items[&temp_id];
        assert_eq!(id.len(), 36);
        map.write_all(id.as_bytes()).unwrap();
    }
}
async fn edges(
    store: &Store,
    key: &ItemSpaceKey,
    batch: &mut Vec<ItemMutation>,
    number: usize,
    elapsed: &mut f64,
) {
    if batch.is_empty() {
        return;
    }
    let start = Instant::now();
    let receipt = store
        .item_mutate(key, &format!("edges-{number}"), None, batch)
        .await
        .unwrap();
    *elapsed += millis(start);
    assert!(receipt.receipt.applied && receipt.receipt.durable);
    assert_eq!(receipt.created_edges.len(), batch.len());
    batch.clear();
}
async fn count(store: &Store, table: &str) -> i64 {
    store
        .connection()
        .query_one(
            Query::select()
                .expr_as(Expr::val(1).count(), Alias::new("n"))
                .from(Alias::new(table)),
        )
        .await
        .unwrap()
        .unwrap()
        .try_get("", "n")
        .unwrap()
}
#[tokio::test]
#[ignore = "rooted-library production Store scale measurement; main agent runs in the serialized performance workset"]
async fn production_store_million_shards_reopen_move_and_raw_audit() {
    let fixture = PathBuf::from(
        std::env::var("WEFT_P10_FIXTURE").expect("rooted-library library fixture directory"),
    );
    let database = PathBuf::from(
        std::env::var("WEFT_P10_DATABASE").expect("new SQLite file under .artifacts"),
    );
    let limit = std::env::var("WEFT_P10_LIMIT")
        .map(|s| s.parse::<usize>().unwrap())
        .unwrap_or(1_000_000);
    assert!([10_000, 100_000, 1_000_000].contains(&limit));
    assert!(!database.exists());
    let manifest_bytes = std::fs::read(fixture.join("manifest.json")).unwrap();
    let manifest_hash = format!("{:x}", Sha256::digest(&manifest_bytes));
    assert_eq!(
        manifest_hash,
        "0a409f6481e8f4fc4a4f067adb0f1cbf9a58fbdf51ac5dc5e504c2e9bd18ca91"
    );
    let manifest: Value = serde_json::from_slice(&manifest_bytes).unwrap();
    let map_path = database.with_extension("uuid-map");
    let mut map = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(map_path)
        .unwrap();
    let key = ItemSpaceKey {
        app_id: "p10-scale".into(),
        workspace_id: "p02-rooted-library".into(),
    };
    let url = format!("sqlite://{}?mode=rwc", database.display());
    let started = Instant::now();
    let store = Store::open(&url).await.unwrap();
    let open_ms = millis(started);
    let started = Instant::now();
    let mut item_ms = 0.0;
    let mut edge_ms = 0.0;
    let mut hash_ms = 0.0;
    let mut item_hash = Sha256::new();
    let mut edge_hash = Sha256::new();
    let mut batch = Vec::new();
    let mut item_count = 0usize;
    let mut edge_count = 0usize;
    let mut bodies = 0;
    for (index, line) in BufReader::new(File::open(fixture.join("items.ndjson")).unwrap())
        .split(b'\n')
        .enumerate()
    {
        let line = line.unwrap();
        item_hash.update(&line);
        item_hash.update(b"\n");
        if index >= limit {
            continue;
        }
        let input: InputItem = serde_json::from_slice(&line).unwrap();
        assert_eq!(ordinal(&input.input_id), index);
        // Fixture labels are business categories, mapped to the current storage contract.
        let kind = match input.kind.as_str() {
            "folder" => ItemContentKind::Metadata,
            "document" => {
                bodies += 1;
                ItemContentKind::Text
            }
            "file" => ItemContentKind::File,
            _ => panic!("fixture kind"),
        };
        let start = Instant::now();
        let file = (kind == ItemContentKind::File).then(|| descriptor(&input));
        hash_ms += millis(start);
        batch.push(ItemMutation::Create {
            temp_id: input.input_id,
            kind,
            types: if kind == ItemContentKind::Metadata {
                vec![DIRECTORY_TYPE.into()]
            } else {
                vec![]
            },
            title: input.title,
            properties: input.properties,
            file,
        });
        item_count += 1;
        if batch.len() == MAX_ITEM_MUTATIONS {
            items(&store, &key, &mut map, &mut batch, index, &mut item_ms).await;
        }
    }
    items(&store, &key, &mut map, &mut batch, limit, &mut item_ms).await;
    map.flush().unwrap();
    for (index, line) in BufReader::new(File::open(fixture.join("edges.ndjson")).unwrap())
        .split(b'\n')
        .enumerate()
    {
        let line = line.unwrap();
        edge_hash.update(&line);
        edge_hash.update(b"\n");
        let input: InputEdge = serde_json::from_slice(&line).unwrap();
        assert_eq!(input.order, "end");
        let (parent, child) = (ordinal(&input.parent), ordinal(&input.child));
        if parent >= limit || child >= limit {
            continue;
        }
        batch.push(ItemMutation::Link {
            relation: DIRECTORY_RELATION.into(),
            types: vec![],
            temp_id: format!("entry-{index}"),
            parent: ItemRef::Id(mapped(&mut map, parent)),
            child: ItemRef::Id(mapped(&mut map, child)),
            name: input.name,
            properties: BTreeMap::new(),
            order: ItemOrderTarget::End,
        });
        edge_count += 1;
        if batch.len() == MAX_ITEM_MUTATIONS {
            edges(&store, &key, &mut batch, index, &mut edge_ms).await;
        }
    }
    edges(&store, &key, &mut batch, usize::MAX, &mut edge_ms).await;
    let ingest_ms = millis(started);
    let hashes = [
        format!("{:x}", item_hash.finalize()),
        format!("{:x}", edge_hash.finalize()),
    ];
    for (path, hash) in ["items.ndjson", "edges.ndjson"].into_iter().zip(&hashes) {
        let expected = manifest["files"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["path"] == path)
            .unwrap()["sha256"]
            .as_str()
            .unwrap();
        assert_eq!(hash, expected);
    }
    assert_eq!(item_count, limit);
    if limit == 1_000_000 {
        assert_eq!(edge_count, 1_042_143);
        assert_eq!(bodies, 99_000);
    }
    let state = store.item_state(&key).await.unwrap();
    assert_eq!(state.item_count, item_count as u64);
    assert_eq!(state.edge_count, edge_count as u64);
    assert_eq!(count(&store, "weft_item").await, item_count as i64);
    assert_eq!(count(&store, "weft_item_edge").await, edge_count as i64);
    assert_eq!(count(&store, "weft_item_body_state").await, bodies);
    assert_eq!(count(&store, "weft_item_local_file").await, 0);
    let shards = count(&store, "weft_item_shard").await;
    let raw_chunks = count(&store, "weft_item_fragment_chunk").await;
    let seed_cache = store.item_cache_stats();
    store.close().await.unwrap();
    let start = Instant::now();
    let store = Store::open(&url).await.unwrap();
    let reopen_ms = millis(start);
    assert_eq!(store.item_cache_stats().resident_docs, 0);
    let root = mapped(&mut map, 0);
    let target = mapped(&mut map, 1);
    let start = Instant::now();
    let first = store
        .item_children(&key, Some(&root), "", 128)
        .await
        .unwrap();
    let first_page_ms = millis(start);
    assert_eq!(first.entries.len(), 128);
    assert!(first.has_more);
    assert_eq!(store.item_cache_stats().imports, 0);
    let edge = first.entries[0].edge.as_ref().unwrap();
    let before = store.item_cache_stats();
    let start = Instant::now();
    store
        .item_mutate(
            &key,
            "probe-move",
            None,
            &[ItemMutation::MoveEdge {
                edge_id: edge.id.clone(),
                parent: ItemRef::Id(target.clone()),
                order: ItemOrderTarget::Start,
            }],
        )
        .await
        .unwrap();
    let move_ms = millis(start);
    let after = store.item_cache_stats();
    assert_eq!(after.projected_edges - before.projected_edges, 1);
    assert!(after.imports - before.imports <= 1);
    let start = Instant::now();
    store
        .item_mutate(
            &key,
            "probe-reorder",
            None,
            &[ItemMutation::ReorderEdge {
                edge_id: edge.id.clone(),
                order: ItemOrderTarget::End,
            }],
        )
        .await
        .unwrap();
    let reorder_ms = millis(start);
    let before = store.item_state(&key).await.unwrap();
    let start = Instant::now();
    let rebuilt = store.item_rebuild(&key).await.unwrap();
    let audit_ms = millis(start);
    assert_eq!(rebuilt, before);
    let cache = store.item_cache_stats();
    assert!(cache.peak_docs <= MAX_ITEM_CACHE_DOCS && cache.candidate_peak_docs <= 8);
    assert!(
        cache.peak_encoded_bytes <= MAX_ITEM_CACHE_BYTES
            && cache.candidate_peak_encoded_bytes <= MAX_ITEM_ASSEMBLY_BYTES
    );
    store.close().await.unwrap();
    println!(
        "{}",
        json!({"phase":"P10","item_sql":6,"limit":limit,"items":item_count,"entries":edge_count,"bodies":bodies,"shards":shards,"raw_chunks":raw_chunks,"fixture_manifest_sha256":manifest_hash,"ndjson_sha256":hashes,"open_ms":open_ms,"ingest_wall_ms":ingest_ms,"item_commit_ms":item_ms,"edge_commit_ms":edge_ms,"content_descriptor_hash_ms":hash_ms,"reopen_ms":reopen_ms,"first_page_ms":first_page_ms,"move_ms":move_ms,"reorder_ms":reorder_ms,"raw_audit_ms":audit_ms,"seed_cache":seed_cache,"probe_cache":cache,"closed_sqlite_bytes":std::fs::metadata(database).unwrap().len(),"timing_scope":"production Item Store; streaming fixture/map/hash driver included in ingest; body initialization included; CAS ingest/Ready and HTTP excluded; raw audit separate; process CPU/RSS measured externally"})
    );
}
