//! Measure native Entries snapshots and cold replay of their causal Updates.
use super::{Options, Result, fixture, require};
use loro::{
    Container, ImportBlobOutcome, LoroDoc, LoroMap, LoroValue, ValueOrContainer, VersionVector,
    bytes::Bytes,
};
use sea_orm::{
    ConnectionTrait,
    sea_query::{Alias, Cond, Expr, ExprTrait, JoinType, Order, Query},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, time::Instant};
use weft_storage::Store;

fn col(table: &str, name: &str) -> Expr {
    Expr::col((Alias::new(table), Alias::new(name)))
}

fn containers(map: &LoroMap) -> usize {
    1 + map
        .values()
        .map(|value| match value {
            ValueOrContainer::Container(Container::Map(child)) => containers(&child),
            ValueOrContainer::Container(_) => 1,
            _ => 0,
        })
        .sum::<usize>()
}

fn plain(map: &LoroMap) -> bool {
    let Some(ValueOrContainer::Value(LoroValue::Binary(header))) = map.get("i") else {
        return false;
    };
    // Directory birth records carry a zero relation discriminator followed by
    // their parent UUID, length-prefixed position and initial entry name.
    let directory_name = header.get(32) == Some(&0)
        && match map.get("n") {
            Some(ValueOrContainer::Value(LoroValue::String(name))) => {
                name.starts_with("directory-")
            }
            None => header
                .get(49)
                .and_then(|len| header.get(50 + usize::from(*len)..))
                .is_some_and(|name| name.starts_with(b"directory-")),
            _ => false,
        };
    directory_name
        && !map
            .keys()
            .any(|key| key.starts_with('t') || key.starts_with('p'))
        && match map.get("d") {
            None => true,
            Some(ValueOrContainer::Container(Container::Map(child))) => child.is_empty(),
            _ => false,
        }
}

struct Shard {
    snapshot: Bytes,
    expected_version: VersionVector,
    updates: Vec<Vec<u8>>,
    records: usize,
}

pub(super) async fn run(store: &Store, options: &Options) -> Result<Value> {
    require(
        options.count == 10_000,
        "shard-metrics requires the F-10k seed",
    )?;
    let key = fixture::space();
    let mut shards = BTreeMap::new();
    let rows = store
        .connection()
        .query_all(
            &Query::select()
                .column((Alias::new("s"), Alias::new("doc_id")))
                .column((Alias::new("c"), Alias::new("snapshot")))
                .column((Alias::new("s"), Alias::new("records")))
                .from_as(Alias::new("weft_item_shard"), Alias::new("s"))
                .join_as(
                    JoinType::InnerJoin,
                    Alias::new("weft_item_shard_checkpoint"),
                    Alias::new("c"),
                    Cond::all()
                        .add(col("c", "app_id").eq(col("s", "app_id")))
                        .add(col("c", "workspace_id").eq(col("s", "workspace_id")))
                        .add(col("c", "doc_id").eq(col("s", "doc_id"))),
                )
                .and_where(col("s", "app_id").eq(&key.app_id))
                .and_where(col("s", "workspace_id").eq(&key.workspace_id))
                .and_where(col("s", "kind").eq("entries"))
                .to_owned(),
        )
        .await?;
    for row in rows {
        shards.insert(
            row.try_get::<String>("", "doc_id")?,
            Shard {
                snapshot: row.try_get::<Vec<u8>>("", "snapshot")?.into(),
                expected_version: VersionVector::default(),
                records: usize::try_from(row.try_get::<i32>("", "records")?)?,
                updates: Vec::new(),
            },
        );
    }
    require(!shards.is_empty(), "fixture has no Entries shards")?;
    let mut query = Query::select();
    for name in ["doc_id", "offset", "raw"] {
        query.expr(col("c", name));
    }
    query
        .from_as(Alias::new("weft_item_fragment_chunk"), Alias::new("c"))
        .join_as(
            JoinType::InnerJoin,
            Alias::new("weft_item_operation"),
            Alias::new("o"),
            Cond::all()
                .add(col("o", "app_id").eq(col("c", "app_id")))
                .add(col("o", "workspace_id").eq(col("c", "workspace_id")))
                .add(col("o", "batch_id").eq(col("c", "batch_id"))),
        )
        .and_where(col("c", "app_id").eq(&key.app_id))
        .and_where(col("c", "workspace_id").eq(&key.workspace_id))
        .and_where(col("c", "doc_id").is_in(shards.keys().cloned()))
        .and_where(col("o", "applied").eq(true));
    for (table, name) in [("c", "doc_id"), ("o", "sequence"), ("c", "offset")] {
        query.order_by((Alias::new(table), Alias::new(name)), Order::Asc);
    }
    for row in store.connection().query_all(&query).await? {
        let shard = shards
            .get_mut(&row.try_get::<String>("", "doc_id")?)
            .ok_or("unknown shard")?;
        let offset = usize::try_from(row.try_get::<i32>("", "offset")?)?;
        if offset == 0 {
            shard.updates.push(Vec::new());
        }
        let blob = shard.updates.last_mut().ok_or("missing initial chunk")?;
        require(blob.len() == offset, "noncontiguous Updates chunks")?;
        blob.extend(row.try_get::<Vec<u8>>("", "raw")?);
    }
    let edges: usize = shards.values().map(|s| s.records).sum();
    let snapshot_bytes: usize = shards.values().map(|s| s.snapshot.len()).sum();
    let (mut plain_edges, mut plain_containers) = (0usize, 0usize);
    for shard in shards.values_mut() {
        let doc = LoroDoc::from_snapshot_bytes(shard.snapshot.clone())?;
        shard.expected_version = doc.oplog_vv();
        let entries = doc.get_map("entries");
        require(
            entries.len() == shard.records,
            "snapshot and SQL counts differ",
        )?;
        for value in entries.values() {
            let ValueOrContainer::Container(Container::Map(entity)) = value else {
                return Err("invalid Entries container".into());
            };
            if plain(&entity) {
                plain_edges += 1;
                plain_containers += containers(&entity);
            }
        }
    }
    require(plain_edges > 0, "fixture has no plain directory edges")?;
    let mut update_samples = Vec::new();
    let mut snapshot_samples = Vec::new();
    for trial in 0..options.warmup + options.samples {
        let mut update_elapsed = std::time::Duration::ZERO;
        let mut snapshot_elapsed = std::time::Duration::ZERO;
        for shard in shards.values() {
            let bytes = shard.snapshot.clone();
            let start = Instant::now();
            let checkpoint = LoroDoc::from_snapshot_bytes(bytes)?;
            let version = checkpoint.oplog_vv();
            let header = checkpoint.get_map("shard").get("kind");
            snapshot_elapsed += start.elapsed();
            require(
                version == shard.expected_version
                    && matches!(header, Some(ValueOrContainer::Value(LoroValue::String(kind))) if kind.as_str() == "entries")
                    && checkpoint.get_map("entries").len() == shard.records,
                "incomplete snapshot import",
            )?;
            drop(checkpoint);

            let doc = LoroDoc::new();
            let start = Instant::now();
            let detail = doc.import_batch_detailed(&shard.updates)?;
            update_elapsed += start.elapsed();
            require(
                detail.rollback_error.is_none()
                    && detail.status.pending.is_none()
                    && detail
                        .blobs
                        .iter()
                        .all(|b| matches!(b, ImportBlobOutcome::Imported(_)))
                    && doc.oplog_vv() == shard.expected_version
                    && doc.get_map("entries").len() == shard.records,
                "incomplete shard replay",
            )?;
        }
        if trial >= options.warmup {
            update_samples.push(update_elapsed.as_secs_f64());
            snapshot_samples.push(snapshot_elapsed.as_secs_f64());
        }
    }
    update_samples.sort_by(f64::total_cmp);
    snapshot_samples.sort_by(f64::total_cmp);
    let update_median = update_samples[update_samples.len() / 2];
    let snapshot_median = snapshot_samples[snapshot_samples.len() / 2];
    Ok(json!({
        "edges": edges,
        "entry_shards": shards.len(),
        "plain_edges": plain_edges,
        "plain_containers": plain_containers,
        "plain_containers_per_edge": plain_containers as f64 / plain_edges as f64,
        "snapshot_bytes": snapshot_bytes,
        "snapshot_bytes_per_edge": snapshot_bytes as f64 / edges as f64,
        "cold_snapshot_samples_seconds": snapshot_samples,
        "cold_snapshot_ns_per_edge": snapshot_median * 1e9 / edges as f64,
        "cold_updates_replay_samples_seconds": update_samples,
        "cold_updates_replay_ns_per_edge": update_median * 1e9 / edges as f64,
    }))
}
