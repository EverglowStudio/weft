use organization_shards::{
    Command, EntryInput, Error, ItemInput, OrderTarget, Result, SHARD_RECORDS, Store,
};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    fs::File,
    io::{BufRead, BufReader},
    path::Path,
    time::Instant,
};

mod lazy_baseline;

fn operation() -> String {
    uuid::Uuid::new_v4().to_string()
}
fn milliseconds(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1000.0
}
fn sqlite(path: &Path) -> String {
    format!("sqlite://{}?mode=rwc", path.display())
}
fn check(condition: bool, message: &str) -> Result<()> {
    if condition {
        Ok(())
    } else {
        Err(Error::Invalid(message.into()))
    }
}

#[derive(Deserialize)]
struct InputItem {
    input_id: String,
    kind: String,
    title: String,
    #[serde(default)]
    properties: Value,
}
#[derive(Deserialize)]
struct InputEdge {
    parent: String,
    child: String,
    name: String,
    order: String,
}

fn ordinal(input: &str) -> Result<usize> {
    input
        .strip_prefix("input-")
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| Error::Invalid("fixture ordinal".into()))
}

async fn flush_items(
    store: &mut Store,
    batch: &mut Vec<ItemInput>,
    commit_ms: &mut f64,
) -> Result<()> {
    if batch.is_empty() {
        return Ok(());
    }
    let start = Instant::now();
    let expected = batch.len();
    let receipt = store
        .apply(&operation(), Command::CreateItems(std::mem::take(batch)))
        .await?;
    check(
        receipt.applied && receipt.result_ids.len() == expected,
        "item creation receipt",
    )?;
    *commit_ms += milliseconds(start);
    Ok(())
}

async fn flush_edges(
    store: &mut Store,
    batch: &mut Vec<(usize, InputEdge)>,
    commit_ms: &mut f64,
    resolve_ms: &mut f64,
) -> Result<()> {
    if batch.is_empty() {
        return Ok(());
    }
    let keys: Vec<_> = batch
        .iter()
        .flat_map(|(_, edge)| [edge.parent.clone(), edge.child.clone()])
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let start = Instant::now();
    let ids = store.resolve_items(&keys).await?;
    *resolve_ms += milliseconds(start);
    let mut inputs = Vec::with_capacity(batch.len());
    for (index, edge) in batch.drain(..) {
        check(edge.order == "end", "fixture order")?;
        inputs.push(EntryInput {
            input_key: format!("edge-{index:09}"),
            parent_id: ids
                .get(&edge.parent)
                .ok_or_else(|| Error::NotFound(edge.parent.clone()))?
                .clone(),
            child_id: ids
                .get(&edge.child)
                .ok_or_else(|| Error::NotFound(edge.child.clone()))?
                .clone(),
            name: edge.name,
            order: OrderTarget::End,
        });
    }
    let start = Instant::now();
    store
        .apply(&operation(), Command::CreateEntries(inputs))
        .await?;
    *commit_ms += milliseconds(start);
    Ok(())
}

async fn seed(fixture: &Path, database: &Path, limit: usize) -> Result<Value> {
    check(!database.exists(), "seed requires a new database file")?;
    check(
        [10_000, 100_000, 1_000_000].contains(&limit),
        "supported seed sizes: 10000, 100000, 1000000",
    )?;
    let manifest_bytes = std::fs::read(fixture.join("manifest.json"))?;
    let manifest_hash = format!("{:x}", Sha256::digest(&manifest_bytes));
    check(
        manifest_hash == "0a409f6481e8f4fc4a4f067adb0f1cbf9a58fbdf51ac5dc5e504c2e9bd18ca91",
        "rooted-library manifest hash",
    )?;
    let manifest: Value = serde_json::from_slice(&manifest_bytes)?;
    let start = Instant::now();
    let mut store = Store::open(&sqlite(database)).await?;
    let open_ms = milliseconds(start);
    let ingest = Instant::now();
    let mut item_commit_ms = 0.0;
    let mut edge_commit_ms = 0.0;
    let mut resolve_ms = 0.0;
    let mut items = 0;
    let mut entries = 0;
    let mut item_hash = Sha256::new();
    let mut batch = Vec::with_capacity(SHARD_RECORDS);
    for (index, line) in BufReader::new(File::open(fixture.join("items.ndjson"))?)
        .split(b'\n')
        .enumerate()
    {
        let line = line?;
        item_hash.update(&line);
        item_hash.update(b"\n");
        if index >= limit {
            continue;
        }
        let item: InputItem = serde_json::from_slice(&line)?;
        check(
            ordinal(&item.input_id)? == index,
            "ordered fixture item IDs",
        )?;
        batch.push(ItemInput {
            input_key: item.input_id,
            kind: item.kind,
            title: item.title,
            properties: item.properties,
        });
        items += 1;
        if batch.len() == SHARD_RECORDS {
            flush_items(&mut store, &mut batch, &mut item_commit_ms).await?;
        }
    }
    flush_items(&mut store, &mut batch, &mut item_commit_ms).await?;
    let mut edges = Vec::with_capacity(SHARD_RECORDS);
    let mut edge_hash = Sha256::new();
    for (index, line) in BufReader::new(File::open(fixture.join("edges.ndjson"))?)
        .split(b'\n')
        .enumerate()
    {
        let line = line?;
        edge_hash.update(&line);
        edge_hash.update(b"\n");
        let edge: InputEdge = serde_json::from_slice(&line)?;
        check(edge.child != "input-000000000", "root has an incoming edge")?;
        if ordinal(&edge.parent)? >= limit || ordinal(&edge.child)? >= limit {
            continue;
        }
        edges.push((index, edge));
        entries += 1;
        if edges.len() == SHARD_RECORDS {
            flush_edges(&mut store, &mut edges, &mut edge_commit_ms, &mut resolve_ms).await?;
        }
    }
    flush_edges(&mut store, &mut edges, &mut edge_commit_ms, &mut resolve_ms).await?;
    let ingest_ms = milliseconds(ingest);
    let actual_hashes = [
        format!("{:x}", item_hash.finalize()),
        format!("{:x}", edge_hash.finalize()),
    ];
    for (path, hash) in ["items.ndjson", "edges.ndjson"]
        .into_iter()
        .zip(&actual_hashes)
    {
        let expected = manifest["files"]
            .as_array()
            .and_then(|files| files.iter().find(|file| file["path"] == path))
            .and_then(|file| file["sha256"].as_str())
            .ok_or_else(|| Error::Invalid("manifest file hash".into()))?;
        check(hash == expected, "NDJSON hash mismatch")?;
    }
    check(items == limit, "item input count")?;
    if limit == 1_000_000 {
        check(entries == 1_042_143, "million edge count")?;
    }
    let footprint = store.footprint().await?;
    check(
        footprint.items == items as u64 && footprint.entries == entries as u64,
        "stored input counts",
    )?;
    let cache = store.cache_stats();
    store.close().await?;
    Ok(
        json!({"mode":"seed","schema":1,"limit":limit,"items":items,"entries":entries,"fixture_manifest_sha256":manifest_hash,"ndjson_sha256":actual_hashes,"open_ms":open_ms,"ingest_wall_ms":ingest_ms,"item_commit_ms":item_commit_ms,"edge_commit_ms":edge_commit_ms,"identity_lookup_ms":resolve_ms,"footprint":footprint,"cache":cache,"closed_sqlite_bytes":std::fs::metadata(database)?.len(),"timing_scope":"ingest includes streamed input parsing and SHA-256; commit sums isolate Store::apply; audit and probes run separately"}),
    )
}

async fn probe(database: &Path) -> Result<Value> {
    let start = Instant::now();
    let mut store = Store::open(&sqlite(database)).await?;
    let reopen_ms = milliseconds(start);
    check(
        store.cache_stats().imports == 0,
        "clean reopen decoded documents",
    )?;
    let ids = store
        .resolve_items(&[
            "input-000000000".into(),
            "input-000000001".into(),
            "input-000000002".into(),
        ])
        .await?;
    let root = ids
        .get("input-000000000")
        .ok_or_else(|| Error::NotFound("root".into()))?;
    let other = ids
        .get("input-000000001")
        .ok_or_else(|| Error::NotFound("alternate parent".into()))?;
    check(
        store.parents(root, None, 128).await?.is_empty(),
        "root parents",
    )?;
    let start = Instant::now();
    let first = store.children(root, None, 128).await?;
    let first_screen_ms = milliseconds(start);
    check(first.entries.len() == 128, "wide first page")?;
    let start = Instant::now();
    let second = store.children(root, first.next.as_ref(), 128).await?;
    let second_page_ms = milliseconds(start);
    let first_ids: BTreeSet<_> = first.entries.iter().map(|entry| &entry.id).collect();
    check(
        second
            .entries
            .iter()
            .all(|entry| !first_ids.contains(&entry.id)),
        "page overlap",
    )?;
    // A deterministic walk samples directory identities, independent of RNG/library versions.
    let mut random_page_ms = Vec::new();
    let keys: Vec<_> = (0..32)
        .map(|i| format!("input-{:09}", (i * 7919 + 17) % 9998))
        .collect();
    for (_, id) in store.resolve_items(&keys).await? {
        let start = Instant::now();
        let page = store.children(&id, None, 128).await?;
        check(page.entries.len() <= 128, "page budget")?;
        random_page_ms.push(milliseconds(start));
    }
    check(
        store.cache_stats().imports == 0,
        "SQL queries decoded graph shards",
    )?;
    let moved = first.entries[10].clone();
    let start = Instant::now();
    let move_id = operation();
    let command = Command::Move {
        entry_id: moved.id.clone(),
        parent_id: other.clone(),
        order: OrderTarget::Start,
    };
    let receipt = store.apply(&move_id, command.clone()).await?;
    let move_ms = milliseconds(start);
    let changed = store
        .entry_record(&moved.id)
        .await?
        .ok_or_else(|| Error::NotFound("moved entry".into()))?;
    check(
        changed.doc_id == moved.doc_id
            && changed.native_id == moved.native_id
            && changed.parent_id == *other,
        "stable move identity",
    )?;
    check(
        store.apply(&move_id, command).await? == receipt,
        "move retry receipt",
    )?;
    let start = Instant::now();
    store
        .apply(
            &operation(),
            Command::Move {
                entry_id: moved.id.clone(),
                parent_id: root.clone(),
                order: OrderTarget::Before(first.entries[0].id.clone()),
            },
        )
        .await?;
    let reorder_ms = milliseconds(start);
    check(
        store.children(root, None, 1).await?.entries[0].id == moved.id,
        "reorder first position",
    )?;
    let cache = store.cache_stats();
    store.close().await?;
    Ok(
        json!({"mode":"probe","schema":1,"reopen_ms":reopen_ms,"first_screen_ms":first_screen_ms,"second_page_ms":second_page_ms,"random_page_ms":random_page_ms,"move_ms":move_ms,"reorder_ms":reorder_ms,"cache":cache,"first_screen_scope":"128 typed SQL rows; no rendered UI claim"}),
    )
}

async fn crash_worker(database: &Path, marker: &Path, phase: &str) -> Result<Value> {
    let url = std::env::var("P03_CRASH_DATABASE_URL").unwrap_or_else(|_| sqlite(database));
    let mut store = Store::open(&url).await?;
    let command = Command::CreateItems(vec![ItemInput {
        input_key: "crash-item".into(),
        kind: "folder".into(),
        title: "crash".into(),
        properties: json!({}),
    }]);
    let id = "00000000-0000-4000-8000-000000000001";
    if phase == "before" {
        store
            .apply_with_hook(id, command, || async {
                std::fs::write(marker, "ready-before-commit")?;
                std::future::pending::<Result<()>>().await
            })
            .await?;
    } else if phase == "after" {
        store.apply(id, command).await?;
        std::fs::write(marker, "ready-after-commit-before-ack")?;
        std::future::pending::<()>().await;
    } else {
        return Err(Error::Invalid("crash phase".into()));
    }
    Err(Error::Invalid("crash worker unexpectedly resumed".into()))
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() {
    let args: Vec<_> = std::env::args().collect();
    let result: Result<Value> = async {
        match args.get(1).map(String::as_str) {
            Some("seed") if args.len() == 5 => seed(Path::new(&args[2]), Path::new(&args[3]), args[4].parse().map_err(|_| Error::Invalid("seed limit".into()))?).await,
            Some("probe") if args.len() == 3 => probe(Path::new(&args[2])).await,
            Some("audit") if args.len() == 3 => {
                let start = Instant::now();
                let mut store = Store::open(&sqlite(Path::new(&args[2]))).await?;
                let footprint = store.audit().await?;
                let cache = store.cache_stats(); store.close().await?;
                Ok(json!({"mode":"audit","schema":1,"audit_ms":milliseconds(start),"footprint":footprint,"cache":cache,"raw_projection_equal":true}))
            }
            Some("lazy") if args.len() == 4 => lazy_baseline::run(args[2].parse().map_err(|_| Error::Invalid("lazy size".into()))?, Path::new(&args[3])),
            Some("crash-worker") if args.len() == 5 => crash_worker(Path::new(&args[2]), Path::new(&args[3]), &args[4]).await,
            _ => Err(Error::Invalid("用法：organization-shards seed <rooted-library目录> <新SQLite文件> <10000|100000|1000000>；probe|audit <SQLite文件>；lazy <实体数> <新快照文件>".into())),
        }
    }.await;
    match result {
        Ok(value) => println!("{value}"),
        Err(error) => {
            eprintln!("{error}");
            std::process::exit(1);
        }
    }
}
