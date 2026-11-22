//! Same-library parallel assertion growth, with one exact durable pending command.
use super::{Options, Result, audit, edit, fixture::*, millis, require};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{File, OpenOptions},
    io::{Read, Write},
    path::{Path, PathBuf},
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

const FORMULA_ID: &str = "metadata-query-growth-v1";
const BOUNDARY: &str = "grow-v1-deciles-v1";
const MANIFEST: &str = "growth.json";
const NEXT: &str = "growth.next.json";
const MAX_MANIFEST_BYTES: u64 = 8 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Formula {
    pub base_edges: u64,
    target_edges: u64,
    extra_edges: u64,
    base_authored_edges: u64,
    base_tagged_edges: u64,
    stream_length: u64,
}

impl Formula {
    fn new(count: u64, seed: &str) -> Result<Self> {
        require(count > WORK_START, "growth requires work items")?;
        let work_count = count - WORK_START;
        let salt = salt(seed);
        let mut authored = 0;
        let mut tagged = 0;
        for work in 0..work_count {
            authored += authors(work, salt).len() as u64;
            tagged += tags(work, salt).len() as u64;
        }
        let directory = 194 + work_count + (work_count - 1) / 4093
            - (work_count - 1) / (4093 * 2048)
            + (work_count - 1) / 127
            + 1;
        let base_edges = directory + authored + tagged + 3;
        let target_edges = count.checked_mul(10).ok_or("growth target overflow")?;
        require(
            target_edges > base_edges,
            "growth target must exceed seed edges",
        )?;
        Ok(Self {
            base_edges,
            target_edges,
            extra_edges: target_edges - base_edges,
            base_authored_edges: authored,
            base_tagged_edges: tagged,
            stream_length: authored + tagged,
        })
    }

    fn barrier(&self, start: u64) -> u64 {
        (1..=10)
            .map(|i| (self.extra_edges * i).div_ceil(10))
            .find(|end| *end > start)
            .unwrap_or(self.extra_edges)
    }

    fn authored_through(&self, prefix: u64, salt: u64) -> u64 {
        let mut authored = prefix / self.stream_length * self.base_authored_edges;
        let mut remaining = prefix % self.stream_length;
        let mut work = 0;
        while remaining > 0 {
            let authors = authors(work, salt).len() as u64;
            let slots = authors + tags(work, salt).len() as u64;
            authored += std::cmp::min(remaining, authors);
            remaining = remaining.saturating_sub(slots);
            work += 1;
        }
        authored
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Anchor {
    pub path: PathBuf,
    pub sha256: String,
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

pub(super) fn file_digest(path: &Path) -> Result<String> {
    let mut file = File::open(path)?;
    let mut digest = Sha256::new();
    let mut buffer = [0; 65536];
    loop {
        let n = file.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        digest.update(&buffer[..n]);
    }
    Ok(format!("{digest:x}", digest = digest.finalize()))
}

fn read_limited(path: &Path, limit: u64) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    File::open(path)?.take(limit + 1).read_to_end(&mut bytes)?;
    require(
        bytes.len() as u64 <= limit,
        "growth input exceeds file budget",
    )?;
    Ok(bytes)
}

pub(super) fn anchor_json(path: &Path) -> Result<(Anchor, Value)> {
    require(path.is_absolute(), "growth receipt path must be absolute")?;
    let path = path.canonicalize()?;
    let bytes = read_limited(&path, 64 * 1024 * 1024)?;
    Ok((
        Anchor {
            path,
            sha256: digest(&bytes),
        },
        serde_json::from_slice(&bytes)?,
    ))
}

fn formula_hash() -> String {
    let mut digest = Sha256::new();
    digest.update(FORMULA_ID.as_bytes());
    digest.update(BOUNDARY.as_bytes());
    digest.update(include_bytes!("model.rs"));
    digest.update(include_bytes!("grow.rs"));
    format!("{:x}", digest.finalize())
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Origin {
    seed_report: Anchor,
    seed_measurement: Anchor,
    build_report: Anchor,
    executable_sha256: String,
    pub(super) fixture_sha256: String,
    input_fingerprint: String,
    identity_blake3: String,
    pub root: PathBuf,
    count: u64,
    seed: String,
    batch_size: usize,
    command_byte_budget: usize,
    command_mutation_budget: usize,
    formula_id: String,
    formula_sha256: String,
    boundary_version: String,
    seed_state: ItemSpaceState,
    pub transfer: Option<super::transfer::Transfer>,
    views: Option<Value>,
}

impl Origin {
    fn read(fixture: &Fixture, options: &Options, formula: &Formula) -> Result<Self> {
        let (seed_report, seed) = anchor_json(
            options
                .seed_report
                .as_deref()
                .ok_or("missing seed report")?,
        )?;
        let measurement_path = seed_report
            .path
            .parent()
            .ok_or("seed report has no directory")?
            .join("measurement.json");
        let (seed_measurement, measurement) = anchor_json(&measurement_path)?;
        require(
            seed["status"] == "passed"
                && measurement == seed["measurement"]
                && measurement["status"] == "passed"
                && measurement["phase"] == "seed"
                && measurement["suite"] == "metadata_scale"
                && measurement["schema_version"] == 1
                && measurement["input"] == serde_json::to_value(&fixture.manifest)?
                && measurement["result"]["expected"] == fixture.expected_base()
                && measurement["resources"]["store_closed"] == true
                && measurement["resources"]["identity_map_closed"] == true,
            "seed report/measurement is not the original closed complete fixture",
        )?;
        if options.transfer_report.is_some() {
            require(
                seed["files_after"]["fixture_sha256"].as_str()
                    == Some(file_digest(&fixture.root().join("fixture.json"))?.as_str()),
                "transferred fixture bytes differ from the original seed receipt",
            )?;
        }
        let seed_state: ItemSpaceState =
            serde_json::from_value(measurement["result"]["state"].clone())?;
        require(
            seed_state.key == space()
                && seed_state.edge_count == formula.base_edges
                && seed_state.item_count
                    == fixture.manifest.count + fixture.manifest.schema_ids.len() as u64
                && seed_state.pending == 0
                && seed_state.head > 0,
            "seed receipt state differs from independent growth formula",
        )?;
        let (build_report, build) = anchor_json(
            options
                .build_report
                .as_deref()
                .ok_or("missing growth build report")?,
        )?;
        let executable_sha256 = file_digest(&std::env::current_exe()?)?;
        require(
            build["status"] == "passed"
                && build["mode"] == "metadata-graph-build"
                && build["result"]["suite"] == "scale"
                && build["result"]["example"] == "metadata_scale"
                && build["result"]["executable_sha256"].as_str()
                    == Some(executable_sha256.as_str()),
            "growth executable differs from successful scale build receipt",
        )?;
        Ok(Self {
            seed_report,
            seed_measurement,
            build_report,
            executable_sha256,
            fixture_sha256: file_digest(&fixture.root().join("fixture.json"))?,
            input_fingerprint: fixture.manifest.input_fingerprint.clone(),
            identity_blake3: fixture
                .manifest
                .identity_blake3
                .clone()
                .ok_or("seed identity missing")?,
            root: fixture.root().canonicalize()?,
            count: fixture.manifest.count,
            seed: fixture.manifest.seed.clone(),
            batch_size: fixture.manifest.batch_size,
            command_byte_budget: MAX_ITEM_COMMAND_BYTES,
            command_mutation_budget: MAX_ITEM_MUTATIONS,
            formula_id: FORMULA_ID.into(),
            formula_sha256: formula_hash(),
            boundary_version: BOUNDARY.into(),
            transfer: super::transfer::read(fixture, options, &seed_state)?,
            seed_state,
            views: None,
        })
    }

    pub fn start(&self) -> &ItemSpaceState {
        self.transfer
            .as_ref()
            .map_or(&self.seed_state, |transfer| &transfer.replica_seed_state)
    }
}

pub(super) fn execution_origin(fixture: &Fixture) -> Result<Origin> {
    if let Some(origin) = super::successor::continuation_origin(fixture) {
        return Ok(origin.clone());
    }
    let mut origin = fixture
        .transfer_origin
        .clone()
        .ok_or("missing transfer origin")?;
    if let Some(context) = &fixture.successor {
        origin.build_report = context.invocation.input.execution_build.clone();
        origin.executable_sha256 = context.executable_sha256.clone();
        origin.formula_sha256 = formula_hash();
        if let Some(database) = super::successor::isolated_database(fixture) {
            origin.root = fixture.root().canonicalize()?;
            origin
                .transfer
                .as_mut()
                .ok_or("isolated transfer provenance missing")?
                .database = database.to_path_buf();
        }
    }
    Ok(origin)
}

fn witness_root(fixture: &Fixture) -> &Path {
    super::successor::witness_root(fixture)
}

fn manifest_name(fixture: &Fixture) -> &'static str {
    if fixture.successor.is_some() {
        "million-successor-growth.json"
    } else {
        MANIFEST
    }
}

fn next_name(fixture: &Fixture) -> &'static str {
    if fixture.successor.is_some() {
        "million-successor-growth.next.json"
    } else {
        NEXT
    }
}

fn attempt_name(fixture: &Fixture, id: &str) -> String {
    let prefix = if fixture.successor.is_some() {
        "million-successor-growth-attempt"
    } else {
        "growth-attempt"
    };
    format!("{prefix}-{id}.json")
}

pub(super) fn read_origin(fixture: &Fixture, options: &Options) -> Result<Origin> {
    Origin::read(
        fixture,
        options,
        &Formula::new(fixture.manifest.count, &fixture.manifest.seed)?,
    )
}

pub(super) fn legacy_start(fixture: &mut Fixture) -> Result<Option<ItemSpaceState>> {
    let Some(origin) = &fixture.transfer_origin else {
        return Ok(None);
    };
    let start = origin.start().clone();
    let receipts = edit::settled_receipts(fixture)?;
    require(
        receipts.iter().all(|r| r.sequence > start.head),
        "legacy receipt precedes transfer seed",
    )?;
    Ok(Some(settle_edits(start, &receipts)?))
}

pub(super) fn known_transfer_state(fixture: &mut Fixture) -> Result<Option<ItemSpaceState>> {
    let Some(start) = legacy_start(fixture)? else {
        return Ok(None);
    };
    let views = super::view_probe::settled(fixture, &start)?;
    let initial = views.as_ref().map_or(&start, |v| &v.state);
    if let Some(growth) = &fixture.growth {
        growth.validate(fixture)?;
        let mut origin = execution_origin(fixture)?;
        origin.views = views.as_ref().map(views_origin);
        require(
            growth.origin == origin && growth.initial_state == *initial,
            "growth no longer follows the fixed transfer/legacy/views chain",
        )?;
        return Ok(Some(growth.last_state.clone()));
    }
    Ok(Some(initial.clone()))
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Pending {
    start: u64,
    end: u64,
    authored: u64,
    before: ItemSpaceState,
    batch: Batch,
    payload_sha256: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Last {
    start: u64,
    end: u64,
    before: ItemSpaceState,
    payload_sha256: String,
    created_edges_sha256: String,
    receipt: ItemBatchReceipt,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Growth {
    format: u32,
    revision: u64,
    previous_sha256: Option<String>,
    origin: Origin,
    pub formula: Formula,
    pub committed_extra_edges: u64,
    committed_authored_edges: u64,
    committed_batches: u64,
    initial_state: ItemSpaceState,
    last_state: ItemSpaceState,
    last: Option<Last>,
    pending: Option<Pending>,
    complete: bool,
    attempt_id: String,
    normal_closed: bool,
    resume_from: Option<Anchor>,
}

impl Growth {
    pub fn projection(&self) -> Value {
        let authored = self.committed_authored_edges;
        let tagged = self.committed_extra_edges - authored;
        json!({"base_authored_edges": self.formula.base_authored_edges,
            "base_tagged_edges": self.formula.base_tagged_edges,
            "added_authored_edges": authored, "added_tagged_edges": tagged,
            "added_scalar_properties": 3 * authored + 2 * tagged,
            "added_presence_rows": 3 * authored + 2 * tagged,
            "added_types": self.committed_extra_edges})
    }

    fn summary(&self, initial_extra_edges: u64) -> Value {
        let mut result = self.projection();
        result.as_object_mut().unwrap().extend(json!({
            "formula_id": FORMULA_ID, "target_edges": self.formula.target_edges,
            "base_edges": self.formula.base_edges, "initial_extra_edges": initial_extra_edges,
            "committed_extra_edges": self.committed_extra_edges, "complete": self.complete,
            "pending": self.pending.as_ref().map(|p| json!({"command": p.batch.command,
                "start": p.start, "end": p.end, "payload_sha256": p.payload_sha256})),
            "stream_length": self.formula.stream_length,
            "full_passes": self.committed_extra_edges / self.formula.stream_length,
            "partial_pass_edges": self.committed_extra_edges % self.formula.stream_length,
            "attempt_id": self.attempt_id, "normal_closed": self.normal_closed,
            "origin": self.origin, "committed_batches": self.committed_batches,
            "distribution": "Original authored/tagged assertions in source work/slot order, repeating full passes then a prefix biased toward earlier works; not independent new facts or universal real-source fanout."
        }).as_object().unwrap().clone());
        result
    }

    fn validate(&self, fixture: &Fixture) -> Result<()> {
        require(
            self.format == 1
                && self.origin.formula_id == FORMULA_ID
                && self.origin.formula_sha256
                    == super::successor::continuation_formula(fixture)
                        .map(str::to_owned)
                        .unwrap_or_else(formula_hash)
                && self.origin.boundary_version == BOUNDARY
                && self.origin.count == fixture.manifest.count
                && self.origin.seed == fixture.manifest.seed
                && self.origin.batch_size == fixture.manifest.batch_size
                && self.origin.command_byte_budget == MAX_ITEM_COMMAND_BYTES
                && self.origin.command_mutation_budget == MAX_ITEM_MUTATIONS
                && self.origin.root == fixture.root().canonicalize()?
                && self.origin.input_fingerprint == fixture.manifest.input_fingerprint
                && Some(&self.origin.identity_blake3) == fixture.manifest.identity_blake3.as_ref()
                && self.origin.fixture_sha256 == file_digest(&fixture.root().join("fixture.json"))?
                && self.formula == Formula::new(fixture.manifest.count, &fixture.manifest.seed)?,
            "growth manifest input/formula identity differs",
        )?;
        require(
            self.committed_extra_edges <= self.formula.extra_edges
                && self.committed_authored_edges
                    == self
                        .formula
                        .authored_through(self.committed_extra_edges, fixture.salt())
                && self.complete == (self.committed_extra_edges == self.formula.extra_edges)
                && self.last_state
                    == advanced(
                        &self.initial_state,
                        self.committed_extra_edges,
                        self.committed_batches,
                    )?
                && self.initial_state.key == space()
                && self.initial_state.edge_count == self.formula.base_edges
                && self.last.is_some() == (self.committed_extra_edges > 0)
                && uuid::Uuid::parse_str(&self.attempt_id).is_ok(),
            "invalid growth progress",
        )?;
        if let Some(last) = &self.last {
            require(
                last.end == self.committed_extra_edges
                    && last.start < last.end
                    && last.end - last.start <= self.origin.batch_size as u64
                    && last.receipt.applied
                    && last.receipt.durable
                    && !last.receipt.duplicate
                    && last.receipt.sequence == self.last_state.head
                    && advanced(&last.before, last.end - last.start, 1)? == self.last_state,
                "invalid last durable growth witness",
            )?;
        }
        if let Some(pending) = &self.pending {
            require(
                !self.complete
                    && !self.normal_closed
                    && pending.start == self.committed_extra_edges
                    && pending.start < pending.end
                    && pending.end <= self.formula.barrier(pending.start)
                    && pending.end - pending.start == pending.batch.mutations.len() as u64
                    && pending.authored <= pending.end - pending.start
                    && pending.before == self.last_state
                    && pending.batch.expected.as_ref() == Some(&pending.before.applied_version)
                    && pending.batch.target == self.origin.batch_size
                    && pending.batch.bytes == pending.batch.payload()?.len()
                    && pending.batch.bytes <= MAX_ITEM_COMMAND_BYTES
                    && pending.batch.mutations.len() <= self.origin.batch_size
                    && pending.payload_sha256 == digest(&pending.batch.payload()?),
                "invalid bounded pending growth intent",
            )?;
        }
        Ok(())
    }
}

pub(super) fn summary(fixture: &Fixture) -> Option<Value> {
    let mut summary = fixture
        .growth
        .as_ref()
        .map(|g| {
            g.summary(
                fixture
                    .growth_initial_extra_edges
                    .unwrap_or(g.committed_extra_edges),
            )
        })
        .or_else(|| {
            fixture
                .growth_attempt_id
                .as_ref()
                .map(|id| json!({"attempt_id": id}))
        });
    if let Some(summary) = &mut summary {
        summary["invocation_attempt_id"] = json!(fixture.growth_attempt_id);
    }
    summary
}

fn views_origin(views: &super::view_probe::SettledViews) -> Value {
    json!({"initial_state": views.initial_state, "state": views.state,
        "new_batches": views.new_batches, "input_batches": views.input_batches,
        "edit_batches": views.edit_batches, "receipt_chain_sha256": views.receipt_chain_sha256,
        "projection_delta": views.projection_delta})
}

/// The repeated view probe uses only the previously verified fixed mutation chain.
pub(super) fn expected_after_views(
    fixture: &Fixture,
    views: &super::view_probe::SettledViews,
) -> Result<ItemSpaceState> {
    let Some(growth) = &fixture.growth else {
        return Ok(views.state.clone());
    };
    growth.validate(fixture)?;
    require(
        growth.complete
            && growth.normal_closed
            && growth.pending.is_none()
            && growth.initial_state == views.state
            && growth.origin.views.as_ref() == Some(&views_origin(views)),
        "repeated view probe requires the exact settled views chain followed by closed growth",
    )?;
    Ok(growth.last_state.clone())
}

/// Called after the map is open, so all failures still reach explicit map close.
pub(super) fn load(fixture: &mut Fixture, options: &Options) -> Result<()> {
    let path = witness_root(fixture).join(manifest_name(fixture));
    if path.try_exists()? {
        let bytes = read_limited(&path, MAX_MANIFEST_BYTES)?;
        let growth: Growth = serde_json::from_slice(&bytes)?;
        growth.validate(fixture)?;
        fixture.growth_disk_sha256 = Some(digest(&bytes));
        fixture.growth = Some(growth);
    }
    if options.phase != "grow" {
        require(
            !witness_root(fixture)
                .join(next_name(fixture))
                .try_exists()?,
            "unsettled growth replacement; explicit grow resume required",
        )?;
        if let Some(growth) = &fixture.growth {
            require(
                options.phase != "seed"
                    && growth.complete
                    && growth.pending.is_none()
                    && growth.normal_closed,
                "incomplete or unclosed growth; explicit grow resume required",
            )?;
        }
    }
    Ok(())
}

pub(super) fn advanced(
    before: &ItemSpaceState,
    edges: u64,
    batches: u64,
) -> Result<ItemSpaceState> {
    let mut result = before.clone();
    require(
        result.pending == 0,
        "growth state has pending raw operations",
    )?;
    result.edge_count = result
        .edge_count
        .checked_add(edges)
        .ok_or("edge count overflow")?;
    result.head = result.head.checked_add(batches).ok_or("head overflow")?;
    result.change_head = result
        .change_head
        .checked_add(batches)
        .ok_or("change head overflow")?;
    let batches = u32::try_from(batches)?;
    if batches > 0 {
        if let Some(peer) = result
            .applied_version
            .iter_mut()
            .find(|p| p.peer_id == result.peer_id)
        {
            peer.counter = peer
                .counter
                .checked_add(batches)
                .ok_or("writer counter overflow")?;
        } else {
            result.applied_version.push(ItemPeerVersion {
                peer_id: result.peer_id,
                counter: batches,
            });
            result.applied_version.sort_by_key(|p| p.peer_id);
        }
    }
    Ok(result)
}

pub(super) fn settle_edits(
    mut state: ItemSpaceState,
    receipts: &[ItemBatchReceipt],
) -> Result<ItemSpaceState> {
    for receipt in receipts
        .iter()
        .filter(|r| r.sequence > state.head)
        .cloned()
        .collect::<Vec<_>>()
    {
        require(
            receipt.sequence == state.head + 1,
            "unknown writer between seed/growth and indexed edits",
        )?;
        state = advanced(&state, 0, 1)?;
    }
    Ok(state)
}

/// Streaming (round, work, slot); seeking scans the formula once, never the UUID set.
struct Stream {
    ordinal: u64,
    work: u64,
    slot: usize,
    salt: u64,
    authors: Vec<AuthorFact>,
    tags: Vec<u64>,
}

impl Stream {
    fn seek(fixture: &Fixture, formula: &Formula, ordinal: u64) -> Self {
        let mut left = ordinal % formula.stream_length;
        let mut work = 0;
        let salt = fixture.salt();
        loop {
            let authors = authors(work, salt);
            let tags = tags(work, salt);
            let slots = authors.len() + tags.len();
            if left < slots as u64 {
                return Self {
                    ordinal,
                    work,
                    slot: left as usize,
                    salt,
                    authors,
                    tags,
                };
            }
            left -= slots as u64;
            work += 1;
        }
    }

    fn mutation(&self, fixture: &mut Fixture) -> Result<(ItemMutation, bool)> {
        let temp = format!("grow-v1-{}", self.ordinal);
        if let Some(fact) = self.authors.get(self.slot) {
            Ok((
                fixture.link(
                    temp,
                    AUTHOR_START + fact.author,
                    WORK_START + self.work,
                    AUTHORED,
                    [
                        ("role".into(), json!(fact.role)),
                        ("source".into(), json!(fact.source)),
                        ("confirmed".into(), json!(fact.confirmed)),
                    ]
                    .into(),
                )?,
                true,
            ))
        } else {
            let tag = self.tags[self.slot - self.authors.len()];
            Ok((
                fixture.link(
                    temp,
                    WORK_START + self.work,
                    TAG_START + tag,
                    TAGGED,
                    [
                        ("source".into(), json!("primary")),
                        ("confirmed".into(), json!(true)),
                    ]
                    .into(),
                )?,
                false,
            ))
        }
    }

    fn advance(&mut self, fixture: &Fixture) {
        self.ordinal += 1;
        self.slot += 1;
        if self.slot == self.authors.len() + self.tags.len() {
            self.slot = 0;
            self.work = (self.work + 1) % fixture.work_count();
            self.authors = authors(self.work, self.salt);
            self.tags = tags(self.work, self.salt);
        }
    }
}

fn next_batch(
    fixture: &mut Fixture,
    growth: &Growth,
    stream: &mut Stream,
    before: ItemSpaceState,
) -> Result<Pending> {
    let start = stream.ordinal;
    let mut batch = Batch::new(
        &format!("grow-v1-{}", growth.formula.target_edges),
        start,
        growth.origin.batch_size,
    )?
    .with_version(before.applied_version.clone())?;
    let mut authored = 0;
    while stream.ordinal < growth.formula.barrier(start) {
        let (mutation, is_author) = stream.mutation(fixture)?;
        if !batch.push(vec![mutation])? {
            break;
        }
        authored += u64::from(is_author);
        stream.advance(fixture);
    }
    require(stream.ordinal > start, "empty growth batch")?;
    let payload_sha256 = digest(&batch.payload()?);
    Ok(Pending {
        start,
        end: stream.ordinal,
        authored,
        before,
        batch,
        payload_sha256,
    })
}

fn persist(fixture: &mut Fixture, mut next: Growth) -> Result<()> {
    let path = witness_root(fixture).join(manifest_name(fixture));
    let disk = if path.try_exists()? {
        Some(file_digest(&path)?)
    } else {
        None
    };
    require(
        disk == fixture.growth_disk_sha256,
        "growth manifest changed outside this attempt",
    )?;
    next.previous_sha256 = disk;
    next.revision = fixture.growth.as_ref().map_or(0, |g| g.revision + 1);
    let bytes = serde_json::to_vec(&next)?;
    require(
        bytes.len() as u64 <= MAX_MANIFEST_BYTES,
        "growth manifest exceeds bounded intent budget",
    )?;
    let temporary = witness_root(fixture).join(next_name(fixture));
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temporary)?;
    file.write_all(&bytes)?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(&temporary, path)?;
    File::open(witness_root(fixture))?.sync_all()?;
    fixture.growth_disk_sha256 = Some(digest(&bytes));
    fixture.growth = Some(next);
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AttemptBinding {
    file: String,
    sha256: String,
    attempt_id: String,
}

fn resume_bindings(fixture: &Fixture, value: &Value) -> Result<Vec<AttemptBinding>> {
    let records = value["growth_attempt_bindings"]
        .as_array()
        .ok_or("resume report has no exact growth file bindings")?;
    require(records.len() <= 2, "too many growth file bindings")?;
    let bindings: Vec<AttemptBinding> = serde_json::from_value(json!(records))?;
    let mut names = BTreeSet::new();
    for binding in &bindings {
        require(
            [manifest_name(fixture), next_name(fixture)].contains(&binding.file.as_str())
                && names.insert(binding.file.as_str()),
            "growth file binding is unknown or duplicated",
        )?;
    }
    for name in [manifest_name(fixture), next_name(fixture)] {
        let snapshot = value["files_after"]
            .get(name)
            .ok_or("resume report omits growth file existence")?;
        let binding = bindings.iter().find(|binding| binding.file == name);
        let path = witness_root(fixture).join(name);
        require(
            path.try_exists()? == binding.is_some() && snapshot.is_null() == binding.is_none(),
            "growth file existence differs from the original exited attempt",
        )?;
        if let Some(binding) = binding {
            let bytes = read_limited(&path, MAX_MANIFEST_BYTES)?;
            let progress: Growth = serde_json::from_slice(&bytes)?;
            require(
                binding.sha256 == digest(&bytes)
                    && binding.attempt_id == progress.attempt_id
                    && snapshot["sha256"].as_str() == Some(binding.sha256.as_str())
                    && snapshot["progress"]["attempt_id"].as_str()
                        == Some(binding.attempt_id.as_str()),
                "growth file SHA/attempt differs from its exact original binding",
            )?;
            if name == manifest_name(fixture) {
                require(
                    fixture.growth_disk_sha256.as_deref() == Some(binding.sha256.as_str()),
                    "growth manifest changed since admission",
                )?;
            }
        }
    }
    Ok(bindings)
}

fn resume_anchor(fixture: &Fixture, options: &Options) -> Result<Option<Anchor>> {
    let Some(path) = &options.resume_from else {
        return Ok(None);
    };
    let (anchor, value) = anchor_json(path)?;
    require(
        value["process"]["exit_code"].as_i64().is_some()
            && value["configuration"]["data_root"].as_str()
                == fixture.root().canonicalize()?.to_str()
            && (value["measurement"]["phase"] == "grow" || value["phase"] == "grow"),
        "resume requires an exited grow attempt report for this exact data root",
    )?;
    resume_bindings(fixture, &value)?;
    Ok(Some(anchor))
}

fn recover_replacement(fixture: &mut Fixture, resume: Option<&Anchor>) -> Result<()> {
    let temporary = witness_root(fixture).join(next_name(fixture));
    if !temporary.try_exists()? {
        return Ok(());
    }
    let resume = resume.ok_or("growth.next.json requires explicit recovery")?;
    let (actual_anchor, value) = anchor_json(&resume.path)?;
    require(actual_anchor == *resume, "original resume report changed")?;
    let bindings = resume_bindings(fixture, &value)?;
    let binding = bindings
        .iter()
        .find(|binding| binding.file == next_name(fixture))
        .ok_or("resume report does not bind growth.next.json")?;
    let bytes = read_limited(&temporary, MAX_MANIFEST_BYTES)?;
    require(
        binding.sha256 == digest(&bytes),
        "growth replacement changed after binding validation",
    )?;
    let next: Growth = serde_json::from_slice(&bytes)?;
    next.validate(fixture)?;
    require(
        next.previous_sha256 == fixture.growth_disk_sha256
            && next.revision == fixture.growth.as_ref().map_or(0, |g| g.revision + 1),
        "growth replacement does not extend the exact durable manifest",
    )?;
    if let Some(previous) = &fixture.growth {
        require(
            next.origin == previous.origin
                && next.formula == previous.formula
                && next.initial_state == previous.initial_state,
            "growth replacement changed immutable input",
        )?;
        if next.committed_extra_edges != previous.committed_extra_edges {
            let pending = previous
                .pending
                .as_ref()
                .ok_or("growth replacement advanced without durable intent")?;
            let last = next
                .last
                .as_ref()
                .ok_or("growth replacement lost receipt")?;
            require(
                next.committed_extra_edges == pending.end
                    && next.pending.is_none()
                    && next.committed_batches == previous.committed_batches + 1
                    && next.committed_authored_edges
                        == previous.committed_authored_edges + pending.authored
                    && last.payload_sha256 == pending.payload_sha256
                    && last.start == pending.start
                    && last.before == pending.before,
                "growth replacement does not settle the exact pending command",
            )?;
        } else {
            require(
                next.committed_batches == previous.committed_batches
                    && next.committed_authored_edges == previous.committed_authored_edges
                    && next.last_state == previous.last_state
                    && serde_json::to_value(&next.last)? == serde_json::to_value(&previous.last)?
                    && (previous.pending.is_none()
                        || serde_json::to_value(&next.pending)?
                            == serde_json::to_value(&previous.pending)?),
                "growth replacement lost or changed a pending intent",
            )?;
        }
    } else {
        require(
            next.revision == 0 && next.committed_extra_edges == 0 && next.pending.is_none(),
            "orphan growth replacement is not an initial plan",
        )?;
    }
    // This exact, complete replacement is now durably admitted; malformed/unknown files stay put.
    File::open(&temporary)?.sync_all()?;
    std::fs::rename(
        temporary,
        witness_root(fixture).join(manifest_name(fixture)),
    )?;
    File::open(witness_root(fixture))?.sync_all()?;
    fixture.growth_disk_sha256 = Some(digest(&bytes));
    fixture.growth = Some(next);
    Ok(())
}

fn write_attempt(fixture: &Fixture, id: &str, value: &Value) -> Result<()> {
    let path = witness_root(fixture).join(attempt_name(fixture, id));
    let file = OpenOptions::new().write(true).create_new(true).open(path)?;
    serde_json::to_writer(&file, value)?;
    file.sync_all()?;
    drop(file);
    File::open(witness_root(fixture))?.sync_all()?;
    Ok(())
}

async fn verify_created(
    store: &Store,
    pending: &Pending,
    result: &ItemMutationResult,
) -> Result<()> {
    require(
        result.receipt.durable
            && result.receipt.applied
            && !result.receipt.batch_id.is_empty()
            && result.receipt.sequence == pending.before.head + 1
            && result.created_items.is_empty()
            && result.created_edges.len() == pending.batch.mutations.len(),
        "growth mutation receipt differs",
    )?;
    let ids: BTreeSet<_> = result.created_edges.values().collect();
    require(
        ids.len() == result.created_edges.len(),
        "growth receipt reused edge identities",
    )?;
    let query = Query::select()
        .columns(
            [
                "edge_id",
                "parent_id",
                "child_id",
                "types",
                "name",
                "properties",
                "alive",
            ]
            .map(Alias::new),
        )
        .expr_as(
            audit::name_value(Expr::col(Alias::new("relation_id"))),
            Alias::new("relation"),
        )
        .from(Alias::new("weft_item_edge"))
        .and_where(Expr::col(Alias::new("space_id")).eq(audit::space_id()))
        .and_where(
            Expr::col(Alias::new("edge_id")).is_in(
                result
                    .created_edges
                    .values()
                    .map(|id| uuid::Uuid::parse_str(id).map(|id| id.as_bytes().to_vec()))
                    .collect::<std::result::Result<Vec<_>, _>>()?,
            ),
        )
        .to_owned();
    let rows = store.connection().query_all(&query).await?;
    require(
        rows.len() == result.created_edges.len(),
        "growth projection lost created edges",
    )?;
    let rows = rows
        .into_iter()
        .map(|r| {
            let id = uuid::Uuid::from_slice(&r.try_get::<Vec<u8>>("", "edge_id")?)?.to_string();
            Ok((id, r))
        })
        .collect::<Result<BTreeMap<_, _>>>()?;
    for mutation in &pending.batch.mutations {
        let ItemMutation::Link {
            temp_id,
            parent: ItemRef::Id(parent),
            child: ItemRef::Id(child),
            relation,
            types,
            name,
            properties,
            ..
        } = mutation
        else {
            return Err("growth intent contains a non-assertion mutation".into());
        };
        let id = result
            .created_edges
            .get(temp_id)
            .ok_or("missing growth temp identity")?;
        require(
            uuid::Uuid::parse_str(id)?.hyphenated().to_string() == *id,
            "noncanonical growth edge UUID",
        )?;
        let row = rows.get(id).ok_or("missing growth edge projection")?;
        require(
            uuid::Uuid::from_slice(&row.try_get::<Vec<u8>>("", "parent_id")?)?.to_string()
                == *parent
                && uuid::Uuid::from_slice(&row.try_get::<Vec<u8>>("", "child_id")?)?.to_string()
                    == *child
                && row.try_get::<String>("", "relation")? == *relation
                && serde_json::from_str::<Vec<String>>(&row.try_get::<String>("", "types")?)?
                    == *types
                && row.try_get::<String>("", "name")? == *name
                && serde_json::from_str::<ItemProperties>(
                    &row.try_get::<String>("", "properties")?,
                )? == *properties
                && row.try_get::<bool>("", "alive")?,
            "growth edge relation/properties differ from source assertion",
        )?;
    }
    Ok(())
}

async fn apply_pending(
    store: &Store,
    fixture: &mut Fixture,
    interval: &mut Interval,
    wall_started: Instant,
) -> Result<bool> {
    let growth = fixture
        .growth
        .as_ref()
        .ok_or("growth plan missing")?
        .clone();
    let pending = growth
        .pending
        .as_ref()
        .ok_or("growth pending command missing")?;
    let before = store.item_state(&space()).await?;
    let expected = advanced(&pending.before, pending.end - pending.start, 1)?;
    require(
        before == pending.before || before == expected,
        "unknown writer changed pending growth state",
    )?;
    let (result, apply_ms) = pending.batch.apply(store).await?;
    require(
        result.state == expected && (before == pending.before || result.receipt.duplicate),
        "growth receipt did not settle the pending prefix",
    )?;
    verify_created(store, pending, &result).await?;
    let mut next = growth.clone();
    next.committed_extra_edges = pending.end;
    next.committed_authored_edges += pending.authored;
    next.committed_batches += 1;
    next.last_state = result.state.clone();
    let mut receipt = result.receipt.clone();
    receipt.duplicate = false;
    next.last = Some(Last {
        start: pending.start,
        end: pending.end,
        before: pending.before.clone(),
        payload_sha256: pending.payload_sha256.clone(),
        created_edges_sha256: digest(&serde_json::to_vec(&result.created_edges)?),
        receipt,
    });
    next.pending = None;
    next.complete = next.committed_extra_edges == next.formula.extra_edges;
    persist(fixture, next)?;
    interval.ordinal_end = pending.end;
    interval.record(&pending.batch, &result, apply_ms, millis(wall_started));
    Ok(result.receipt.duplicate)
}

async fn replay_last(
    store: &Store,
    fixture: &mut Fixture,
    interval: &mut Interval,
) -> Result<Value> {
    let started = Instant::now();
    let growth = fixture.growth.as_ref().ok_or("growth missing")?.clone();
    let last = growth.last.as_ref().ok_or("growth has no last command")?;
    let mut stream = Stream::seek(fixture, &growth.formula, last.start);
    let pending = next_batch(fixture, &growth, &mut stream, last.before.clone())?;
    require(
        pending.end == last.end && pending.payload_sha256 == last.payload_sha256,
        "last growth command cannot be reconstructed exactly",
    )?;
    let before = store.item_state(&space()).await?;
    let (result, apply_ms) = pending.batch.apply(store).await?;
    let mut receipt = result.receipt.clone();
    receipt.duplicate = false;
    require(
        result.receipt.duplicate
            && receipt == last.receipt
            && result.state == before
            && digest(&serde_json::to_vec(&result.created_edges)?) == last.created_edges_sha256,
        "completed growth replay changed receipt, created identities or state",
    )?;
    verify_created(store, &pending, &result).await?;
    require(
        store.item_state(&space()).await? == before,
        "duplicate verification changed state",
    )?;
    interval.ordinal_end = pending.end;
    interval.record(&pending.batch, &result, apply_ms, millis(started));
    Ok(
        json!({"duplicate": true, "command": pending.batch.command, "receipt": result.receipt,
        "created_edges_sha256": last.created_edges_sha256, "state_unchanged": true}),
    )
}

pub(super) async fn run(store: &Store, fixture: &mut Fixture, options: &Options) -> Result<Value> {
    if fixture.successor.is_none() {
        fixture.lock_growth()?;
    }
    fixture.growth_initial_extra_edges = Some(
        fixture
            .growth
            .as_ref()
            .map_or(0, |g| g.committed_extra_edges),
    );
    require(
        matches!(fixture.manifest.count, 10_000 | 1_000_000),
        "grow supports 10000 or 1000000 business items",
    )?;
    let resume = resume_anchor(fixture, options)?;
    recover_replacement(fixture, resume.as_ref())?;
    let formula = Formula::new(fixture.manifest.count, &fixture.manifest.seed)?;
    require(
        options.target_edges == Some(formula.target_edges)
            && formula.base_edges == fixture.base_edge_count(),
        "growth target/base edge formula differs",
    )?;
    let mut origin = match &fixture.transfer_origin {
        Some(_) => execution_origin(fixture)?,
        None => Origin::read(fixture, options, &formula)?,
    };
    let receipts = edit::settled_receipts(fixture)?;
    edit::verify_indexed_edits(store, fixture).await?;
    let initial_head = fixture
        .growth
        .as_ref()
        .map(|growth| growth.initial_state.head);
    let earlier_receipts: Vec<_> = receipts
        .iter()
        .filter(|receipt| initial_head.is_none_or(|head| receipt.sequence <= head))
        .cloned()
        .collect();
    let expected_start = settle_edits(origin.start().clone(), &earlier_receipts)?;
    let settled_views = super::view_probe::settled(fixture, &expected_start)?;
    let expected_initial = if let Some(views) = &settled_views {
        require(
            receipts
                .iter()
                .all(|receipt| receipt.sequence <= expected_start.head)
                && views.initial_state == expected_start
                && Some(views.new_batches) == views.input_batches.checked_add(views.edit_batches)
                && views.edit_batches
                    == fixture.successor.as_ref().map_or(Ok(6), |c| {
                        c.history
                            .as_ref()
                            .ok_or("successor history missing")
                            .and_then(|h| {
                                h.edit_batches
                                    .checked_add(6)
                                    .ok_or("view cycle count overflow")
                            })
                    })?
                && views.state == advanced(&expected_start, 0, views.new_batches)?,
            "views must follow settled legacy edits with exactly the declared historical/successor cycles",
        )?;
        origin.views = Some(views_origin(views));
        views.state.clone()
    } else {
        expected_start
    };
    let views_duplicate_proof = if let Some(views) = &settled_views {
        Some(super::view_probe::verify_settled_duplicates(store, fixture, views).await?)
    } else {
        None
    };
    let actual_initial = store.item_state(&space()).await?;
    if let Some(growth) = &fixture.growth {
        require(
            growth.origin == origin && growth.formula == formula,
            "growth origin changed; no rebaseline allowed",
        )?;
        require(
            (growth.complete && growth.normal_closed && growth.pending.is_none())
                || resume.is_some(),
            "incomplete or unclosed growth requires --resume-from",
        )?;
        require(
            expected_initial == growth.initial_state,
            "growth base contains an unknown writer",
        )?;
        if growth.pending.is_none() {
            let expected = if growth.complete {
                settle_edits(growth.last_state.clone(), &receipts)?
            } else {
                growth.last_state.clone()
            };
            require(
                actual_initial == expected,
                "growth state changed outside declared writes",
            )?;
        }
        let prior = witness_root(fixture).join(attempt_name(fixture, &growth.attempt_id));
        if !prior.try_exists()? {
            write_attempt(
                fixture,
                &growth.attempt_id,
                &json!({"format": 1, "attempt_id": growth.attempt_id,
                "status": "unknown", "resources": null, "resume_from": resume,
                "reason": "No normal-close receipt survived; later recovery does not establish prior close"}),
            )?;
        }
    } else {
        require(
            actual_initial == expected_initial,
            "growth starts only from exact seed, settled legacy edits and declared views chain",
        )?;
        let growth = Growth {
            format: 1,
            revision: 0,
            previous_sha256: None,
            origin,
            formula,
            committed_extra_edges: 0,
            committed_authored_edges: 0,
            committed_batches: 0,
            initial_state: actual_initial.clone(),
            last_state: actual_initial.clone(),
            last: None,
            pending: None,
            complete: false,
            attempt_id: uuid::Uuid::new_v4().to_string(),
            normal_closed: false,
            resume_from: resume.clone(),
        };
        fixture.growth_attempt_id = Some(growth.attempt_id.clone());
        persist(fixture, growth)?;
    }
    let initial_extra_edges = fixture.growth.as_ref().unwrap().committed_extra_edges;
    if initial_extra_edges > 0
        || fixture.growth.as_ref().unwrap().resume_from != resume
        || resume.is_some()
    {
        let mut next = fixture.growth.as_ref().unwrap().clone();
        next.attempt_id = uuid::Uuid::new_v4().to_string();
        next.normal_closed = false;
        next.resume_from = resume.clone();
        fixture.growth_attempt_id = Some(next.attempt_id.clone());
        persist(fixture, next)?;
    }
    let growth = fixture.growth.as_ref().unwrap().clone();
    let mut stream = Stream::seek(fixture, &growth.formula, initial_extra_edges);
    let mut intervals = Vec::new();
    let mut interval = Interval::new("grow", initial_extra_edges);
    let mut new_batches = 0;
    let mut duplicate_batches = 0;
    let mut processed = 0;
    let mut resume_duplicate_proof = None;
    if resume.is_some() && growth.pending.is_none() && growth.last.is_some() && !growth.complete {
        let mut proof_interval = Interval::new("grow_resume_duplicate", 0);
        resume_duplicate_proof = Some(replay_last(store, fixture, &mut proof_interval).await?);
        duplicate_batches += 1;
        intervals.push(proof_interval.report());
    }
    if let Some(pending) = &growth.pending {
        let batch_started = Instant::now();
        let reconstructed = next_batch(fixture, &growth, &mut stream, pending.before.clone())?;
        require(
            serde_json::to_value(&reconstructed)? == serde_json::to_value(pending)?,
            "pending growth command differs from canonical source stream",
        )?;
        let duplicate = apply_pending(store, fixture, &mut interval, batch_started).await?;
        new_batches += u64::from(!duplicate);
        duplicate_batches += u64::from(duplicate);
        processed += 1;
    }
    while !fixture.growth.as_ref().unwrap().complete
        && options.max_batches.is_none_or(|limit| processed < limit)
    {
        let batch_started = Instant::now();
        let current = fixture.growth.as_ref().unwrap().clone();
        require(
            store.item_state(&space()).await? == current.last_state,
            "writer changed between growth batches",
        )?;
        let pending = next_batch(fixture, &current, &mut stream, current.last_state.clone())?;
        let mut next = current.clone();
        next.pending = Some(pending);
        persist(fixture, next)?;
        let duplicate = apply_pending(store, fixture, &mut interval, batch_started).await?;
        new_batches += u64::from(!duplicate);
        duplicate_batches += u64::from(duplicate);
        processed += 1;
        if stream.ordinal == current.formula.barrier(current.committed_extra_edges) {
            intervals.push(interval.report());
            interval = Interval::new("grow", stream.ordinal);
        }
    }
    if interval.ordinal_end > interval.ordinal_start {
        intervals.push(interval.report());
    }
    let duplicate_proof = if fixture.growth.as_ref().unwrap().complete {
        let mut interval = Interval::new("grow_duplicate_proof", 0);
        let proof = replay_last(store, fixture, &mut interval).await?;
        duplicate_batches += 1;
        intervals.push(interval.report());
        Some(proof)
    } else {
        None
    };
    require(
        fixture.identity_hash()? == fixture.manifest.identity_blake3.as_deref().unwrap(),
        "growth changed the original identity map",
    )?;
    let state = fixture.state(store).await?;
    let added = state
        .edge_count
        .checked_sub(actual_initial.edge_count)
        .ok_or("growth removed edges")?;
    require(
        state == advanced(&actual_initial, added, new_batches)?,
        "growth runtime state advancement differs from real new receipts",
    )?;
    Ok(
        json!({"growth": fixture.growth.as_ref().unwrap().summary(fixture.growth_initial_extra_edges.unwrap_or(initial_extra_edges)),
        "expected_base": fixture.expected_base(), "expected_current": fixture.expected(),
        "initial_state": actual_initial, "state": state, "new_batches": new_batches,
        "duplicate_batches": duplicate_batches, "write_intervals": intervals,
        "identity_unchanged": true, "duplicate_proof": duplicate_proof,
        "resume_duplicate_proof": resume_duplicate_proof, "views_duplicate_proof": views_duplicate_proof, "resume_from": resume}),
    )
}

/// Called only after real Store and map close. A prior attempt is never overwritten.
pub(super) fn finish(
    fixture: &mut Fixture,
    business_ok: bool,
    resources: &Value,
    error: Option<String>,
) -> Result<()> {
    let Some(growth) = &fixture.growth else {
        require(
            fixture.growth_attempt_id.is_none(),
            "growth plan persistence failed before durable ownership returned",
        )?;
        return Ok(());
    };
    if fixture.growth_attempt_id.as_deref() != Some(growth.attempt_id.as_str()) {
        return Err("growth attempt replacement outcome is unsettled".into());
    }
    let normal_closed =
        resources["store_closed"] == true && resources["identity_map_closed"] == true;
    let path = witness_root(fixture).join(attempt_name(fixture, &growth.attempt_id));
    // Failure before this invocation established a new attempt must leave its predecessor alone.
    if path.try_exists()? {
        return Ok(());
    }
    write_attempt(
        fixture,
        &growth.attempt_id,
        &json!({"format": 1, "attempt_id": growth.attempt_id,
            "business_status": if business_ok { "passed" } else { "failed" },
            "store_map_closed": normal_closed,
            "growth_manifest_commit": "Reported separately by the enclosing attempt stdout after this immutable receipt is fsynced",
        "resources": resources, "error": error, "growth": growth.summary(growth.committed_extra_edges)}),
    )?;
    let mut next = growth.clone();
    next.normal_closed = business_ok && normal_closed && next.pending.is_none();
    persist(fixture, next)
}

#[cfg(test)]
pub(super) fn test_transfer_origin(
    fixture: &Fixture,
    seed: ItemSpaceState,
    transfer: super::transfer::Transfer,
) -> Result<Origin> {
    // In-process Store fixtures have no supervisor/build/seed report. These
    // explicit test-only anchors are never written as successful evidence.
    let mut origin = tests::growth(fixture, seed)?.origin;
    origin.transfer = Some(transfer);
    Ok(origin)
}

#[cfg(test)]
mod tests {
    use super::super::database_url;
    use super::*;

    fn test_options(root: PathBuf) -> Options {
        Options {
            phase: "seed".into(),
            root,
            count: 1000,
            seed: "metadata-graph-v2".into(),
            batch: 512,
            samples: 1,
            warmup: 0,
            page_size: 128,
            rebuild: false,
            from_genesis: false,
            sync_target: None,
            apply_timing: false,
            full_traversal: false,
            case: None,
            target_edges: None,
            max_batches: None,
            resume_from: None,
            seed_report: None,
            build_report: None,
            transfer_report: None,
            transfer_report_sha256: None,
            baseline_report: None,
        }
    }

    fn test_state(count: u64, edges: u64) -> ItemSpaceState {
        ItemSpaceState {
            key: space(),
            epoch: "fixture-epoch".into(),
            peer_id: 7,
            head: 20,
            change_head: 20,
            applied_version: vec![ItemPeerVersion {
                peer_id: 7,
                counter: 20,
            }],
            pending: 0,
            item_count: count + 17,
            edge_count: edges,
        }
    }

    // Tests use their own receipts, not the external build/seed admission path.
    pub(super) fn growth(fixture: &Fixture, state: ItemSpaceState) -> Result<Growth> {
        let anchor = Anchor {
            path: fixture.root().join("test-receipt"),
            sha256: "test-only".into(),
        };
        Ok(Growth {
            format: 1,
            revision: 0,
            previous_sha256: None,
            origin: Origin {
                seed_report: anchor.clone(),
                seed_measurement: anchor.clone(),
                build_report: anchor,
                executable_sha256: "test-only".into(),
                fixture_sha256: file_digest(&fixture.root().join("fixture.json"))?,
                input_fingerprint: fixture.manifest.input_fingerprint.clone(),
                identity_blake3: fixture.manifest.identity_blake3.clone().unwrap_or_default(),
                root: fixture.root().canonicalize()?,
                count: fixture.manifest.count,
                seed: fixture.manifest.seed.clone(),
                batch_size: fixture.manifest.batch_size,
                command_byte_budget: MAX_ITEM_COMMAND_BYTES,
                command_mutation_budget: MAX_ITEM_MUTATIONS,
                formula_id: FORMULA_ID.into(),
                formula_sha256: formula_hash(),
                boundary_version: BOUNDARY.into(),
                seed_state: state.clone(),
                transfer: None,
                views: None,
            },
            formula: Formula::new(fixture.manifest.count, &fixture.manifest.seed)?,
            committed_extra_edges: 0,
            committed_authored_edges: 0,
            committed_batches: 0,
            initial_state: state.clone(),
            last_state: state,
            last: None,
            pending: None,
            complete: false,
            attempt_id: uuid::Uuid::new_v4().to_string(),
            normal_closed: false,
            resume_from: None,
        })
    }

    #[test]
    fn growth_formula_is_same_item_target_and_matches_original_geometry() -> Result<()> {
        for count in [10_000, 1_000_000] {
            let formula = Formula::new(count, "metadata-graph-v2")?;
            let salt = salt("metadata-graph-v2");
            let original = (0..count)
                .map(|i| {
                    directory_parents(i).len() as u64
                        + if i >= WORK_START {
                            (authors(i - WORK_START, salt).len() + tags(i - WORK_START, salt).len())
                                as u64
                        } else {
                            0
                        }
                })
                .sum::<u64>()
                + 3;
            assert_eq!(formula.base_edges, original);
            assert_eq!(formula.target_edges, 10 * count);
            assert_eq!(
                formula.base_edges + formula.extra_edges,
                formula.target_edges
            );
            if count == 1_000_000 {
                assert_eq!(
                    (
                        formula.base_edges,
                        formula.stream_length,
                        formula.extra_edges
                    ),
                    (5_286_645, 4_279_040, 4_713_355)
                );
                assert_eq!(formula.extra_edges % formula.stream_length, 434_315);
            }
        }
        Ok(())
    }

    #[test]
    fn streaming_rounds_copy_assertions_and_restore_exact_bounded_payloads() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let options = test_options(directory.path().join("source"));
        let mut fixture = Fixture::open(&options)?;
        let mut map = File::create(options.root.join("identities.bin"))?;
        for index in 0..options.count {
            write!(map, "{}", uuid::Uuid::from_u128(u128::from(index + 1)))?;
        }
        drop(map);
        fixture.manifest.items_through = options.count;
        let formula = Formula::new(options.count, &options.seed)?;
        let state = test_state(options.count, formula.base_edges);
        let growth = growth(&fixture, state.clone())?;
        let mut stream = Stream::seek(&fixture, &formula, 0);
        let mut authored = 0;
        for ordinal in 0..formula.stream_length + 5 {
            let (mutation, is_author) = stream.mutation(&mut fixture)?;
            authored += u64::from(is_author);
            let mut first_pass = Stream::seek(&fixture, &formula, ordinal % formula.stream_length);
            let (base, _) = first_pass.mutation(&mut fixture)?;
            let mut actual = serde_json::to_value(mutation)?;
            let expected = serde_json::to_value(base)?;
            // The enum's tagged representation preserves all fields except temp_id.
            actual["temp_id"] = expected["temp_id"].clone();
            assert_eq!(actual, expected);
            stream.advance(&fixture);
            first_pass.advance(&fixture);
            assert_eq!(
                formula.authored_through(ordinal + 1, fixture.salt()),
                authored
            );
        }
        for start in [0, formula.stream_length - 1, formula.stream_length + 3] {
            let mut stream = Stream::seek(&fixture, &formula, start);
            let batch = next_batch(&mut fixture, &growth, &mut stream, state.clone())?;
            let mut restored = Stream::seek(&fixture, &formula, start);
            let restored = next_batch(&mut fixture, &growth, &mut restored, state.clone())?;
            assert_eq!(batch.batch.payload()?, restored.batch.payload()?);
            assert_eq!(batch.payload_sha256, restored.payload_sha256);
            assert!(batch.end <= formula.barrier(start));
            assert!(batch.batch.mutations.len() <= options.batch);
            assert!(batch.batch.bytes <= MAX_ITEM_COMMAND_BYTES);
            assert_eq!(batch.batch.bytes, batch.batch.payload()?.len());
            assert_eq!(batch.batch.expected, Some(state.applied_version.clone()));
        }
        fixture.close()
    }

    fn test_resume_report(fixture: &Fixture, path: &Path) -> Result<Value> {
        let mut files = serde_json::Map::new();
        let mut bindings = Vec::new();
        for name in [MANIFEST, NEXT] {
            let source = fixture.root().join(name);
            let snapshot = if source.try_exists()? {
                let bytes = std::fs::read(source)?;
                let progress: Value = serde_json::from_slice(&bytes)?;
                let sha256 = digest(&bytes);
                bindings.push(json!({"file": name, "sha256": sha256,
                    "attempt_id": progress["attempt_id"]}));
                json!({"sha256": sha256, "progress": progress})
            } else {
                Value::Null
            };
            files.insert(name.into(), snapshot);
        }
        let value = json!({"phase": "grow", "configuration": {"data_root": fixture.root().canonicalize()?},
            "process": {"exit_code": 137}, "files_after": files, "growth_attempt_bindings": bindings});
        std::fs::write(path, serde_json::to_vec(&value)?)?;
        Ok(value)
    }

    #[test]
    fn exact_two_file_resume_binds_distinct_attempts_before_promotion() -> Result<()> {
        for orphan in [false, true] {
            let directory = tempfile::tempdir()?;
            let mut options = test_options(directory.path().join("source"));
            let mut fixture = Fixture::open(&options)?;
            fixture.manifest.identity_blake3 = Some(fixture.identity_hash()?);
            std::fs::write(
                fixture.root().join("fixture.json"),
                serde_json::to_vec(&fixture.manifest)?,
            )?;
            let formula = Formula::new(options.count, &options.seed)?;
            let mut next = growth(&fixture, test_state(options.count, formula.base_edges))?;
            if !orphan {
                persist(&mut fixture, next.clone())?;
                next.previous_sha256 = fixture.growth_disk_sha256.clone();
                next.revision += 1;
                next.attempt_id = uuid::Uuid::new_v4().to_string();
                assert_ne!(next.attempt_id, fixture.growth.as_ref().unwrap().attempt_id);
            }
            let next_bytes = serde_json::to_vec(&next)?;
            std::fs::write(fixture.root().join(NEXT), &next_bytes)?;
            let report = directory.path().join("attempt.json");
            let value = test_resume_report(&fixture, &report)?;
            options.resume_from = Some(report.clone());
            assert!(value.get("measurement").is_none());
            let resume = resume_anchor(&fixture, &options)?.unwrap();
            for field in ["sha256", "attempt_id"] {
                let mut wrong = value.clone();
                wrong["growth_attempt_bindings"][0][field] = json!("unobserved");
                assert!(resume_bindings(&fixture, &wrong).is_err());
            }
            let mut duplicate = value.clone();
            duplicate["growth_attempt_bindings"] = json!([
                value["growth_attempt_bindings"][0],
                value["growth_attempt_bindings"][0]
            ]);
            assert!(resume_bindings(&fixture, &duplicate).is_err());
            let mut missing = value.clone();
            missing["growth_attempt_bindings"] = json!([]);
            assert!(resume_bindings(&fixture, &missing).is_err());

            // Even an exactly captured file cannot skip an adjacent revision.
            let mut invalid = next.clone();
            invalid.revision += 1;
            std::fs::write(fixture.root().join(NEXT), serde_json::to_vec(&invalid)?)?;
            assert!(resume_anchor(&fixture, &options).is_err());
            test_resume_report(&fixture, &report)?;
            let invalid_anchor = resume_anchor(&fixture, &options)?.unwrap();
            assert!(recover_replacement(&mut fixture, Some(&invalid_anchor)).is_err());
            assert!(fixture.root().join(NEXT).try_exists()?);
            std::fs::write(fixture.root().join(NEXT), &next_bytes)?;
            std::fs::write(&report, serde_json::to_vec(&value)?)?;
            recover_replacement(&mut fixture, Some(&resume))?;
            assert!(!fixture.root().join(NEXT).try_exists()?);
            assert_eq!(fixture.growth.as_ref().unwrap().attempt_id, next.attempt_id);
            assert_eq!(std::fs::read(fixture.root().join(MANIFEST))?, next_bytes);
            fixture.close()?;
        }
        Ok(())
    }

    #[test]
    fn explicit_resume_requires_original_attempt_exit_and_unknown_sidecar_is_preserved()
    -> Result<()> {
        let directory = tempfile::tempdir()?;
        let mut options = test_options(directory.path().join("source"));
        let mut fixture = Fixture::open(&options)?;
        let report = directory.path().join("attempt.json");
        let mut value = test_resume_report(&fixture, &report)?;
        value["process"]["exit_code"] = Value::Null;
        std::fs::write(&report, serde_json::to_vec(&value)?)?;
        options.resume_from = Some(report.clone());
        assert!(resume_anchor(&fixture, &options).is_err());
        value["process"]["exit_code"] = json!(137);
        std::fs::write(&report, serde_json::to_vec(&value)?)?;
        let resume = resume_anchor(&fixture, &options)?.unwrap();
        std::fs::write(options.root.join(NEXT), b"partial interrupted JSON")?;
        assert!(recover_replacement(&mut fixture, None).is_err());
        assert!(recover_replacement(&mut fixture, Some(&resume)).is_err());
        assert_eq!(
            std::fs::read(options.root.join(NEXT))?,
            b"partial interrupted JSON"
        );
        fixture.close()
    }

    #[tokio::test]
    async fn pending_growth_recovers_before_apply_after_apply_and_after_progress_fsync()
    -> Result<()> {
        // These are explicit close/reopen cutpoints, not a process-kill durability claim.
        for cut in ["intent", "applied", "progress_next"] {
            let directory = tempfile::tempdir()?;
            let mut options = test_options(directory.path().join("source"));
            let mut fixture = Fixture::open(&options)?;
            let store = Store::open(&database_url(&options.root)).await?;
            let prepared: Result<()> = async {
                fixture.seed(&store).await?;
                let state = fixture.state(&store).await?;
                let growth = growth(&fixture, state.clone())?;
                persist(&mut fixture, growth.clone())?;
                let mut stream = Stream::seek(&fixture, &growth.formula, 0);
                let pending = next_batch(&mut fixture, &growth, &mut stream, state)?;
                let mut next = growth;
                next.pending = Some(pending.clone());
                persist(&mut fixture, next)?;
                let intent_bytes = std::fs::read(options.root.join(MANIFEST))?;
                if cut != "intent" {
                    pending.batch.apply(&store).await?;
                }
                if cut == "progress_next" {
                    let mut interval = Interval::default();
                    assert!(
                        apply_pending(&store, &mut fixture, &mut interval, Instant::now()).await?
                    );
                    let committed = std::fs::read(options.root.join(MANIFEST))?;
                    std::fs::write(options.root.join(MANIFEST), intent_bytes)?;
                    let file = File::create(options.root.join(NEXT))?;
                    (&file).write_all(&committed)?;
                    file.sync_all()?;
                }
                Ok(())
            }
            .await;
            let closed = store.close().await;
            let map_closed = fixture.close();
            prepared?;
            closed?;
            map_closed?;

            options.phase = "grow".into();
            let mut fixture = Fixture::open(&options)?;
            load(&mut fixture, &options)?;
            let report = directory.path().join("closed-test-attempt.json");
            test_resume_report(&fixture, &report)?;
            options.resume_from = Some(report);
            let resume = resume_anchor(&fixture, &options)?.unwrap();
            recover_replacement(&mut fixture, Some(&resume))?;
            let store = Store::open_existing(&database_url(&options.root)).await?;
            let checked: Result<()> = async {
                if cut == "applied" {
                    assert!(fixture.state(&store).await.is_err());
                }
                if fixture.growth.as_ref().unwrap().pending.is_some() {
                    let mut interval = Interval::default();
                    let duplicate =
                        apply_pending(&store, &mut fixture, &mut interval, Instant::now()).await?;
                    assert_eq!(duplicate, cut != "intent");
                }
                let before = fixture.state(&store).await?;
                let mut interval = Interval::default();
                let proof = replay_last(&store, &mut fixture, &mut interval).await?;
                assert_eq!(proof["duplicate"], true);
                assert_eq!(before, fixture.state(&store).await?);
                let current = fixture.growth.as_ref().unwrap();
                assert_eq!(current.committed_batches, 1);
                assert_eq!(
                    current.committed_authored_edges,
                    current
                        .formula
                        .authored_through(current.committed_extra_edges, fixture.salt())
                );
                assert_eq!(
                    fixture.identity_hash()?,
                    fixture.manifest.identity_blake3.as_deref().unwrap()
                );
                let mut read_options = test_options(options.root.clone());
                read_options.phase = "sample".into();
                assert!(load(&mut fixture, &read_options).is_err());
                Ok(())
            }
            .await;
            let closed = store.close().await;
            let map_closed = fixture.close();
            checked?;
            closed?;
            map_closed?;
        }
        Ok(())
    }
}
