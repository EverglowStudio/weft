#![cfg(not(target_arch = "wasm32"))]

#[path = "item_support/physical.rs"]
mod physical;

use std::collections::{BTreeMap, BTreeSet};
use weft_storage::{
    Store,
    items::*,
    lock_file_lifecycle,
    sea_orm::{
        ConnectionTrait, DatabaseTransaction, SqliteTransactionMode, TransactionOptions,
        TransactionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query, SelectStatement},
    },
};

const SHARDS: usize = 8;
const RECORDS: usize = 4096;
const SHARD_BYTES: usize = 8 * 1024 * 1024;
const LARGE_PAYLOAD: usize = 14 * 1024;
const PAGE: usize = 128;
const FIXTURE_ITEMS: usize = 32_732;
const COMMAND: &str = "fragmented-small-page";

fn noise(label: &str, size: usize) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut hash = blake3::Hasher::new_derive_key("weft.fragmentation.fixture.v1");
    hash.update(label.as_bytes());
    let mut bytes = vec![0; size];
    hash.finalize_xof().fill(&mut bytes);
    bytes
        .into_iter()
        .map(|byte| char::from(ALPHABET[usize::from(byte & 63)]))
        .collect()
}

fn create(name: &str, payload: usize) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        kind: ItemContentKind::File,
        types: vec![],
        title: format!("{name}.bin"),
        properties: ItemProperties::from([("payload".into(), noise(name, payload).into())]),
        // Metadata only: this fixture never publishes CAS or local Ready facts.
        file: Some(ItemFile {
            hash: blake3::hash(name.as_bytes()).to_hex().to_string(),
            size: name.len() as u64,
            media_type: "application/octet-stream".into(),
        }),
    }
}

fn metadata_seed(name: String) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.clone(),
        kind: ItemContentKind::Metadata,
        types: vec![],
        title: name,
        properties: ItemProperties::new(),
        file: None,
    }
}

fn small_page() -> Vec<ItemMutation> {
    let empty = serde_json::to_vec(&ItemProperties::from([("payload".into(), "".into())]))
        .unwrap()
        .len();
    let page: Vec<_> = (0..PAGE)
        .map(|i| {
            let size = match i {
                0 => 485,
                127 => 376,
                _ => 441,
            };
            let mutation = create(&format!("small-{i:03}"), size - empty);
            let ItemMutation::Create { properties, .. } = &mutation else {
                unreachable!()
            };
            assert_eq!(serde_json::to_vec(properties).unwrap().len(), size);
            mutation
        })
        .collect();
    let bytes: usize = page
        .iter()
        .map(|mutation| match mutation {
            ItemMutation::Create { properties, .. } => {
                serde_json::to_vec(properties).unwrap().len()
            }
            _ => unreachable!(),
        })
        .sum();
    assert_eq!(bytes, 56_427);
    page
}

fn command_bounds(key: &ItemSpaceKey, command: &str, mutations: &[ItemMutation]) {
    assert!(mutations.len() <= 1024);
    assert!(
        serde_json::to_vec(&(key, command, None::<&[ItemPeerVersion]>, mutations))
            .unwrap()
            .len()
            <= 4 * 1024 * 1024
    );
}

fn cache_bounds(store: &Store) {
    let stats = store.item_cache_stats();
    assert!(stats.resident_docs <= MAX_ITEM_CACHE_DOCS && stats.peak_docs <= MAX_ITEM_CACHE_DOCS);
    assert!(stats.candidate_peak_docs <= MAX_ITEM_MANIFEST_PARTS);
    assert!(stats.resident_encoded_bytes <= 64 * 1024 * 1024);
    assert!(stats.peak_encoded_bytes <= 64 * 1024 * 1024);
    assert!(stats.candidate_peak_encoded_bytes <= MAX_ITEM_CANDIDATE_BYTES);
}

fn select(table: &str, key: &ItemSpaceKey) -> SelectStatement {
    Query::select()
        .from(Alias::new(table))
        .and_where(physical::namespace(table, key))
        .to_owned()
}

#[derive(Debug, PartialEq, Eq)]
struct Shard {
    owner: String,
    records: usize,
    bytes: usize,
    revision: i64,
    hash: Vec<u8>,
    heads: Vec<u8>,
}

// SQL only observes public mutations. No fabricated headers, identities, or snapshots.
async fn shards(db: &impl ConnectionTrait, key: &ItemSpaceKey) -> BTreeMap<String, Shard> {
    let mut query = select("weft_item_shard", key);
    query.columns([
        Alias::new("doc_id"),
        Alias::new("kind"),
        Alias::new("allocation_owner"),
        Alias::new("records"),
        Alias::new("snapshot_bytes"),
        Alias::new("tail_bytes"),
        Alias::new("revision"),
        Alias::new("snapshot_hash"),
        Alias::new("heads"),
    ]);
    db.query_all(&query)
        .await
        .unwrap()
        .into_iter()
        .map(|row| {
            assert_eq!(row.try_get::<String>("", "kind").unwrap(), "items");
            let snapshot_bytes =
                usize::try_from(row.try_get::<i32>("", "snapshot_bytes").unwrap()).unwrap();
            let tail_bytes =
                usize::try_from(row.try_get::<i32>("", "tail_bytes").unwrap()).unwrap();
            let shard = Shard {
                owner: row.try_get("", "allocation_owner").unwrap(),
                records: usize::try_from(row.try_get::<i32>("", "records").unwrap()).unwrap(),
                bytes: snapshot_bytes + tail_bytes,
                revision: row.try_get("", "revision").unwrap(),
                hash: row.try_get("", "snapshot_hash").unwrap(),
                heads: row.try_get("", "heads").unwrap(),
            };
            assert!((1..=RECORDS).contains(&shard.records), "{shard:?}");
            assert!((1..=SHARD_BYTES).contains(&shard.bytes), "{shard:?}");
            (row.try_get("", "doc_id").unwrap(), shard)
        })
        .collect()
}

async fn item_doc(db: &impl ConnectionTrait, key: &ItemSpaceKey, id: &str) -> String {
    let mut query = select("weft_item", key);
    query
        .column(Alias::new("doc_id"))
        .and_where(Expr::col(Alias::new("item_id")).eq(physical::uuid(id)));
    db.query_one(&query)
        .await
        .unwrap()
        .unwrap()
        .try_get("", "doc_id")
        .unwrap()
}

async fn begin(store: &Store) -> DatabaseTransaction {
    let tx = store
        .connection()
        .begin_with_options(TransactionOptions {
            sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
            ..Default::default()
        })
        .await
        .unwrap();
    lock_file_lifecycle(&tx).await.unwrap();
    tx
}

#[derive(Debug)]
struct Anchor {
    id: String,
    doc: String,
    title: String,
}

impl Anchor {
    fn load(&self) -> ItemMutation {
        // Equal-value SetTitle loads this shard without changing its CRDT history.
        ItemMutation::SetTitle {
            item: ItemRef::Id(self.id.clone()),
            title: self.title.clone(),
        }
    }
}

async fn pad(store: &Store, key: &ItemSpaceKey, anchor: &Anchor, index: usize) {
    let mut count = 128;
    let mut payload = LARGE_PAYLOAD;
    let mut property = "payload";
    for attempt in 0..128 {
        let before = shards(store.connection(), key).await;
        if (SHARD_BYTES - 6 * 1024..=SHARD_BYTES - 5 * 1024).contains(&before[&anchor.doc].bytes) {
            return;
        }
        let command = format!("pad-{index}-{attempt}");
        let mutations: Vec<_> = (0..count)
            .map(|i| ItemMutation::SetProperty {
                item: ItemRef::Id(anchor.id.clone()),
                key: property.into(),
                value: Some(noise(&format!("{command}-{i}"), payload).into()),
            })
            .collect();
        command_bounds(key, &command, &mutations);
        let tx = begin(store).await;
        let result = store
            .item_mutate_in_transaction(&tx, key, &command, None, &mutations)
            .await;
        match result {
            Ok(_) => {
                let after = shards(&tx, key).await;
                assert_eq!(after.len(), before.len());
                for (id, old) in &before {
                    if id != &anchor.doc {
                        assert_eq!(&after[id], old);
                    }
                }
                let current = &after[&anchor.doc];
                assert_eq!(current.records, before[&anchor.doc].records);
                if current.bytes <= before[&anchor.doc].bytes && property == "payload" {
                    // Snapshot includes current state as well as history. A shorter
                    // replacement can shrink the state more than its history grows.
                    // Roll back once, then leave that value intact and calibrate a
                    // separate, fixed-size property within the same attempt budget.
                    eprintln!(
                        "fragmentation fixture shard {index}: recalibrate {command}, count={count}, payload={payload}, snapshot_bytes={} -> {}",
                        before[&anchor.doc].bytes, current.bytes
                    );
                    tx.rollback().await.unwrap();
                    assert_eq!(shards(store.connection(), key).await, before);
                    property = "padding";
                    count = 128;
                    payload = 256;
                    continue;
                }
                assert!(
                    current.bytes > before[&anchor.doc].bytes,
                    "padding must retain real history: {command}, count={count}, payload={payload}, before={}, after={}",
                    before[&anchor.doc].bytes,
                    current.bytes
                );
                if current.bytes <= SHARD_BYTES - 5 * 1024 {
                    tx.commit().await.unwrap();
                    continue;
                }
            }
            Err(ItemError::Capacity) => {}
            Err(error) => {
                tx.rollback().await.unwrap();
                panic!("fixture padding {command} failed: {error:?}");
            }
        }
        tx.rollback().await.unwrap();
        // Only actual accepted checkpoint sizes drive progress. No binary search
        // or assumed compression ratio: every overfull trial is rolled back.
        if count > 1 {
            count /= 2;
        } else {
            assert_eq!(
                property, "payload",
                "fixed-size padding cannot reach its byte window: {before:?}"
            );
            payload /= 2;
            assert!(
                payload >= 64,
                "fixture cannot reach its byte window: {before:?}"
            );
        }
    }
    panic!("fixture padding exhausted 128 attempts for shard {index}");
}

async fn fixture(store: &Store, key: &ItemSpaceKey, page: &[ItemMutation]) -> Vec<Anchor> {
    store.set_item_checkpoint_policy(ItemCheckpointPolicy {
        max_tail_batches: 1,
        max_tail_bytes: 1,
    });
    let name = "anchor-00";
    let first = store
        .item_mutate(key, name, None, &[create(name, LARGE_PAYLOAD)])
        .await
        .unwrap();
    let mut anchor = Anchor {
        id: first.created_items[name].clone(),
        doc: item_doc(store.connection(), key, &first.created_items[name]).await,
        title: format!("{name}.bin"),
    };
    let mut anchors = Vec::new();
    for index in 0..SHARDS {
        let target = RECORDS - index - 1;
        let mut filled = 1;
        while filled < target {
            let count = (target - filled).min(1024);
            let mutations: Vec<_> = (filled..filled + count)
                .map(|i| metadata_seed(format!("seed-{index:02}-{i:04}")))
                .collect();
            let command = format!("seed-{index}-{filled}");
            command_bounds(key, &command, &mutations);
            let before = shards(store.connection(), key).await;
            let made = store
                .item_mutate(key, &command, None, &mutations)
                .await
                .unwrap();
            assert_eq!(made.created_items.len(), count);
            let after = shards(store.connection(), key).await;
            assert_eq!(
                after.len(),
                index + 1,
                "seed creates must stay on the fresh tail"
            );
            assert_eq!(after[&anchor.doc].records, filled + count);
            for (id, old) in &before {
                if id != &anchor.doc {
                    assert_eq!(&after[id], old);
                }
            }
            filled += count;
        }
        pad(store, key, &anchor, index).await;
        let before = shards(store.connection(), key).await;
        // Each size class must allocate away from this byte-sealed shard,
        // including when the transaction already loaded it for an edit.
        for sample in [0, 1, PAGE - 1] {
            let tx = begin(store).await;
            let made = store
                .item_mutate_in_transaction(
                    &tx,
                    key,
                    "small-probe",
                    None,
                    &[anchor.load(), page[sample].clone()],
                )
                .await
                .unwrap();
            assert_eq!(made.created_items.len(), 1);
            let allocated = item_doc(&tx, key, made.created_items.values().next().unwrap()).await;
            assert!(!before.contains_key(&allocated));
            tx.rollback().await.unwrap();
        }
        assert_eq!(shards(store.connection(), key).await, before);
        let name = format!("anchor-{:02}", index + 1);
        let tx = begin(store).await;
        let rolled = store
            .item_mutate_in_transaction(
                &tx,
                key,
                &name,
                None,
                &[anchor.load(), create(&name, LARGE_PAYLOAD)],
            )
            .await
            .unwrap();
        let next_id = rolled.created_items[&name].clone();
        let next_doc = item_doc(&tx, key, &next_id).await;
        assert!(
            !before.contains_key(&next_doc),
            "large seed must roll past every cold shard"
        );
        let after = shards(&tx, key).await;
        assert_eq!(after.len(), before.len() + 1);
        assert_eq!(after[&next_doc].records, 1);
        for (id, old) in &before {
            assert_eq!(&after[id], old, "rejected clean shards must be unchanged");
        }
        eprintln!(
            "fragmentation fixture shard {index}: records={}, snapshot_bytes={}",
            before[&anchor.doc].records, before[&anchor.doc].bytes
        );
        anchors.push(anchor);
        anchor = Anchor {
            id: next_id,
            doc: next_doc,
            title: format!("{name}.bin"),
        };
        if index + 1 < SHARDS {
            tx.commit().await.unwrap();
        } else {
            // The eighth probe must not leave a ninth, loosely packed tail.
            tx.rollback().await.unwrap();
        }
    }
    let state = store.item_state(key).await.unwrap();
    let all = shards(store.connection(), key).await;
    assert_eq!(all.len(), SHARDS);
    assert_eq!(state.item_count, FIXTURE_ITEMS as u64);
    assert_eq!(
        all.values()
            .map(|shard| RECORDS - shard.records)
            .sum::<usize>(),
        36
    );
    for (index, anchor) in anchors.iter().enumerate() {
        let shard = &all[&anchor.doc];
        assert_eq!(shard.records, RECORDS - index - 1);
        assert_eq!(shard.owner, state.peer_id.to_string());
        assert!((SHARD_BYTES - 6 * 1024..=SHARD_BYTES - 5 * 1024).contains(&shard.bytes));
    }
    cache_bounds(store);
    store.set_item_checkpoint_policy(ItemCheckpointPolicy::default());
    anchors
}

#[derive(Debug, PartialEq)]
struct Checkpoint {
    state: ItemSpaceState,
    shards: BTreeMap<String, Shard>,
    counts: Vec<i64>,
    anchors: Vec<Item>,
}

async fn checkpoint(store: &Store, key: &ItemSpaceKey, anchors: &[Anchor]) -> Checkpoint {
    let mut counts = Vec::new();
    for table in [
        "weft_item",
        "weft_item_operation",
        "weft_item_fragment_chunk",
    ] {
        let mut query = select(table, key);
        query.expr_as(Expr::val(1_i64).count(), Alias::new("count"));
        counts.push(
            store
                .connection()
                .query_one(&query)
                .await
                .unwrap()
                .unwrap()
                .try_get("", "count")
                .unwrap(),
        );
    }
    let mut items = Vec::new();
    for anchor in anchors {
        items.push(store.item_get(key, &anchor.id).await.unwrap().unwrap());
    }
    Checkpoint {
        state: store.item_state(key).await.unwrap(),
        shards: shards(store.connection(), key).await,
        counts,
        anchors: items,
    }
}

async fn tx_manifest(tx: &DatabaseTransaction, key: &ItemSpaceKey, batch: &str) -> ItemManifest {
    let mut query = select("weft_item_operation", key);
    query
        .column(Alias::new("manifest"))
        .and_where(Expr::col(Alias::new("batch_id")).eq(batch));
    let bytes: Vec<u8> = tx
        .query_one(&query)
        .await
        .unwrap()
        .unwrap()
        .try_get("", "manifest")
        .unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

fn manifest_bounds(manifest: &ItemManifest, result: &ItemMutationResult) {
    assert!(!manifest.parts.is_empty() && manifest.parts.len() <= MAX_ITEM_MANIFEST_PARTS);
    let ids: BTreeSet<_> = manifest.parts.iter().map(|part| &part.doc_id).collect();
    assert_eq!(ids.len(), manifest.parts.len());
    assert!(
        manifest
            .parts
            .iter()
            .map(|part| part.bytes as usize)
            .sum::<usize>()
            <= 64 * 1024 * 1024
    );
    assert!(
        manifest
            .parts
            .iter()
            .all(|part| part.kind == ItemShardKind::Items
                && part.allocation_owner == result.state.peer_id)
    );
    assert_eq!(manifest.batch_id, result.receipt.batch_id);
    assert_eq!(manifest.created_items, result.created_items);
    assert_eq!(manifest.created_edges, result.created_edges);
}

async fn assert_rollback(
    store: &Store,
    key: &ItemSpaceKey,
    anchors: &[Anchor],
    before: &Checkpoint,
    prepared: Option<&ItemMutationResult>,
) {
    assert_eq!(&checkpoint(store, key, anchors).await, before);
    if let Some(prepared) = prepared {
        assert!(
            store
                .item_manifest(key, &prepared.receipt.batch_id)
                .await
                .unwrap()
                .is_none()
        );
        for id in prepared.created_items.values() {
            assert!(store.item_get(key, id).await.unwrap().is_none());
        }
    }
    let stats = store.item_cache_stats();
    assert_eq!(
        stats.resident_docs, 0,
        "rolled-back documents must never enter the cold cache"
    );
    assert_eq!(stats.resident_encoded_bytes, 0);
    assert_eq!(stats.projected_items, 0);
    assert_eq!(stats.projected_edges, 0);
    cache_bounds(store);
}

async fn assert_created(
    store: &Store,
    key: &ItemSpaceKey,
    result: &ItemMutationResult,
    mutations: &[ItemMutation],
) {
    assert_eq!(result.created_items.len(), PAGE);
    assert!(result.created_edges.is_empty());
    let mut ids = BTreeSet::new();
    for mutation in mutations {
        let ItemMutation::Create {
            temp_id,
            kind,
            types,
            title,
            properties,
            file,
        } = mutation
        else {
            unreachable!()
        };
        let id = result.created_items[temp_id].clone();
        assert!(ids.insert(id.clone()));
        assert_eq!(
            store.item_get(key, &id).await.unwrap().unwrap(),
            Item {
                summary: ItemSummary {
                    id,
                    kind: *kind,
                    types: types.clone(),
                    title: title.clone(),
                    file: file.clone(),
                    alive: true
                },
                properties: properties.clone(),
                body_ref: None,
            }
        );
    }
}

#[tokio::test]
async fn cold_fragmented_shards_admit_a_complete_small_page_and_preserve_atomicity() {
    const { assert!(MAX_ITEM_MANIFEST_PARTS > SHARDS) };
    assert_eq!(MAX_ITEM_SHARD_RECORDS, RECORDS);
    assert_eq!(MAX_ITEM_SHARD_BYTES, SHARD_BYTES);
    assert_eq!(MAX_ITEM_ASSEMBLY_BYTES, 64 * 1024 * 1024);
    assert_eq!(MAX_ITEM_COMMAND_BYTES, 4 * 1024 * 1024);
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("fragmented.db").display()
    );
    let key = ItemSpaceKey {
        app_id: "fragmentation".into(),
        workspace_id: "cold-allocator".into(),
    };
    let page = small_page();
    command_bounds(&key, COMMAND, &page);
    let mut store = Store::open(&url).await.unwrap();
    let anchors = fixture(&store, &key, &page).await;
    let before = checkpoint(&store, &key, &anchors).await;
    store.close().await.unwrap();
    store = Store::open_existing(&url).await.unwrap();
    assert_rollback(&store, &key, &anchors, &before, None).await;

    // The regression command contains ONLY 128 consecutive small Creates. Its
    // eight byte-sealed shards have just 36 physical record slots in total.
    // The new records all go to a fresh shard.
    let tx = begin(&store).await;
    let prepared = store
        .item_mutate_in_transaction(&tx, &key, COMMAND, None, &page)
        .await;
    let prepared = match prepared {
        Ok(value) => value,
        Err(error) => {
            tx.rollback().await.unwrap();
            panic!("pure 128-small-Create page must allocate a fresh shard: {error:?}");
        }
    };
    assert_eq!(prepared.created_items.len(), PAGE);
    let manifest = tx_manifest(&tx, &key, &prepared.receipt.batch_id).await;
    manifest_bounds(&manifest, &prepared);
    assert!(
        manifest
            .parts
            .iter()
            .any(|part| !before.shards.contains_key(&part.doc_id))
    );
    tx.rollback().await.unwrap();
    assert_rollback(&store, &key, &anchors, &before, Some(&prepared)).await;

    let mut invalid = page.clone();
    invalid.push(ItemMutation::SetTitle {
        item: ItemRef::Temp("never-created".into()),
        title: "unreachable".into(),
    });
    command_bounds(&key, COMMAND, &invalid);
    for _ in 0..2 {
        assert_eq!(
            store.item_mutate(&key, COMMAND, None, &invalid).await,
            Err(ItemError::InvalidMutation),
            "Capacity would mean the late failure was never reached"
        );
        assert_rollback(&store, &key, &anchors, &before, None).await;
    }

    let mut dirty: Vec<_> = anchors
        .iter()
        .enumerate()
        .map(|(i, anchor)| ItemMutation::SetTitle {
            item: ItemRef::Id(anchor.id.clone()),
            title: format!("changed-{i}"),
        })
        .collect();
    dirty.extend(page.clone());
    command_bounds(&key, "eight-dirty", &dirty);
    let tx = begin(&store).await;
    let changed = store
        .item_mutate_in_transaction(&tx, &key, "eight-dirty", None, &dirty)
        .await
        .unwrap();
    assert!(
        tx_manifest(&tx, &key, &changed.receipt.batch_id)
            .await
            .parts
            .len()
            > SHARDS
    );
    tx.rollback().await.unwrap();
    assert_rollback(&store, &key, &anchors, &before, Some(&changed)).await;

    // Clean loaded shards rejected by a large Create must release their slots.
    // Roll this check back so it cannot hide the small-page bug with a fresh tail.
    let mut clean: Vec<_> = anchors.iter().map(Anchor::load).collect();
    clean.extend((0..PAGE).map(|i| create(&format!("large-{i:03}"), LARGE_PAYLOAD)));
    command_bounds(&key, "eight-clean", &clean);
    let tx = begin(&store).await;
    let rolled = store
        .item_mutate_in_transaction(&tx, &key, "eight-clean", None, &clean)
        .await
        .unwrap();
    assert_eq!(rolled.created_items.len(), PAGE);
    let manifest = tx_manifest(&tx, &key, &rolled.receipt.batch_id).await;
    manifest_bounds(&manifest, &rolled);
    assert!(
        manifest
            .parts
            .iter()
            .all(|part| !before.shards.contains_key(&part.doc_id))
    );
    let after = shards(&tx, &key).await;
    for (id, old) in &before.shards {
        assert_eq!(&after[id], old);
    }
    tx.rollback().await.unwrap();
    assert_rollback(&store, &key, &anchors, &before, Some(&rolled)).await;

    store.close().await.unwrap();
    store = Store::open_existing(&url).await.unwrap();
    assert_rollback(&store, &key, &anchors, &before, None).await;
    let result = store.item_mutate(&key, COMMAND, None, &page).await.unwrap();
    assert!(result.receipt.durable && result.receipt.applied && !result.receipt.duplicate);
    assert_eq!(result.state.item_count, (FIXTURE_ITEMS + PAGE) as u64);
    assert_eq!(result.state.head, before.state.head + 1);
    assert_eq!(result.state.change_head, before.state.change_head + 1);
    assert_eq!(result.receipt.sequence, result.state.head);
    assert_eq!(result.state.epoch, before.state.epoch);
    assert_eq!(result.state.peer_id, before.state.peer_id);
    assert_eq!(result.state.pending, 0);
    assert_eq!(result.state.edge_count, 0);
    let mut version = before.state.applied_version.clone();
    assert_eq!(version.len(), 1);
    version[0].counter += 1;
    assert_eq!(result.state.applied_version, version);
    assert_created(&store, &key, &result, &page).await;
    let manifest = store
        .item_manifest(&key, &result.receipt.batch_id)
        .await
        .unwrap()
        .unwrap();
    manifest_bounds(&manifest, &result);
    assert_eq!(manifest.base_version, before.state.applied_version);
    let after = shards(store.connection(), &key).await;
    assert!(after.len() > SHARDS);
    assert_eq!(
        after.values().map(|shard| shard.records).sum::<usize>(),
        FIXTURE_ITEMS + PAGE
    );
    let changed: BTreeSet<_> = after
        .iter()
        .filter(|(id, shard)| before.shards.get(*id) != Some(*shard))
        .map(|(id, _)| id.clone())
        .collect();
    assert_eq!(
        changed,
        manifest
            .parts
            .iter()
            .map(|part| part.doc_id.clone())
            .collect::<BTreeSet<_>>()
    );
    let changes = store
        .item_changes(
            &key,
            Some(&before.state.epoch),
            before.state.change_head,
            128,
        )
        .await
        .unwrap();
    assert_eq!(changes.entries.len(), 1);
    assert!(!changes.has_more);
    assert_eq!(changes.entries[0].batch_id, result.receipt.batch_id);
    assert_eq!(
        changes.entries[0]
            .doc_ids
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>(),
        changed
    );
    assert_eq!(
        store.item_cache_stats().imports,
        0,
        "new allocations must skip byte-sealed history"
    );
    cache_bounds(&store);
    store.item_checkpoint(&key).await.unwrap();
    let committed = checkpoint(&store, &key, &anchors).await;
    assert_eq!(committed.anchors, before.anchors);

    store.close().await.unwrap();
    store = Store::open_existing(&url).await.unwrap();
    assert_eq!(store.item_cache_stats().resident_docs, 0);
    assert_created(&store, &key, &result, &page).await;
    let mut duplicate = result.clone();
    duplicate.receipt.duplicate = true;
    assert_eq!(
        store.item_mutate(&key, COMMAND, None, &page).await.unwrap(),
        duplicate
    );
    assert_eq!(
        store
            .item_mutate(&key, COMMAND, None, &[create("different-digest", 0)])
            .await,
        Err(ItemError::Conflict)
    );
    assert_eq!(checkpoint(&store, &key, &anchors).await, committed);
    assert_eq!(store.item_cache_stats().resident_docs, 0);
    cache_bounds(&store);
    store.close().await.unwrap();
}
