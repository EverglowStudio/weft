//! Bounded view input and edit witnesses, using ordinary Store mutations.
use super::{
    Result,
    fixture::{Fixture, space},
    millis, require, view_oracle as source,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs::{File, OpenOptions},
    io::{BufRead, BufReader, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::OnceLock,
    time::Instant,
};
use weft_storage::{Store, items::*};

const INPUT: &str = "views-input.json";
const EDIT: &str = "views-edit.json";
const RECEIPTS: &str = "views-input-receipts.jsonl";
const MAX_WITNESS_BYTES: u64 = (MAX_ITEM_COMMAND_BYTES * 3) as u64;

fn invocation_id() -> &'static str {
    static ID: OnceLock<String> = OnceLock::new();
    ID.get_or_init(|| uuid::Uuid::now_v7().to_string())
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub(super) struct Stamp {
    revision: u64,
    previous_sha256: Option<String>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Binding {
    format: u32,
    formula_id: String,
    formula_sha256: String,
    fixture_sha256: String,
    input_fingerprint: String,
    identity_blake3: String,
    count: u64,
    batch: usize,
    transfer_origin: Option<super::grow::Origin>,
}

fn sha(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn binding(fixture: &Fixture) -> Result<Binding> {
    let mut digest = Sha256::new();
    for bytes in [
        include_bytes!("view_input.rs").as_slice(),
        include_bytes!("view_oracle.rs").as_slice(),
    ] {
        digest.update(bytes);
    }
    Ok(Binding {
        format: 1,
        formula_id: source::FORMULA.into(),
        formula_sha256: fixture.successor.as_ref().map_or_else(
            || format!("{:x}", digest.finalize()),
            |context| context.historical_view_formula.clone(),
        ),
        fixture_sha256: sha(&std::fs::read(fixture.root().join("fixture.json"))?),
        input_fingerprint: fixture.manifest.input_fingerprint.clone(),
        identity_blake3: fixture
            .manifest
            .identity_blake3
            .clone()
            .ok_or("view input requires the complete source map")?,
        count: fixture.manifest.count,
        batch: fixture.manifest.batch_size,
        transfer_origin: fixture.transfer_origin.clone(),
    })
}

pub(super) fn edit_name(fixture: &Fixture) -> &'static str {
    if fixture.successor.is_some() {
        "million-successor-edit.json"
    } else {
        EDIT
    }
}

pub(super) fn edit_next(fixture: &Fixture) -> PathBuf {
    temporary(super::successor::witness_root(fixture), edit_name(fixture))
}

fn edit_binding(fixture: &Fixture) -> Result<Binding> {
    if let Some(binding) = super::successor::continuation_binding(fixture)? {
        return Ok(serde_json::from_value(binding)?);
    }
    if let Some(binding) = super::successor::settlement_binding(fixture) {
        return Ok(serde_json::from_value(binding.clone())?);
    }
    let mut result = binding(fixture)?;
    if fixture.successor.is_some() {
        let mut digest = Sha256::new();
        digest.update(include_bytes!("view_input.rs"));
        digest.update(include_bytes!("view_oracle.rs"));
        result.formula_sha256 = format!("{:x}", digest.finalize());
        result.transfer_origin = Some(super::grow::execution_origin(fixture)?);
    }
    Ok(result)
}

fn bytes(path: &Path) -> Result<Vec<u8>> {
    let file = File::open(path)?;
    require(
        file.metadata()?.len() <= MAX_WITNESS_BYTES,
        "view witness exceeds bounded size",
    )?;
    let mut data = Vec::new();
    file.take(MAX_WITNESS_BYTES + 1).read_to_end(&mut data)?;
    require(
        data.len() as u64 <= MAX_WITNESS_BYTES,
        "view witness grew beyond bound",
    )?;
    Ok(data)
}

fn load<T: DeserializeOwned>(root: &Path, name: &str) -> Result<Option<T>> {
    let path = root.join(name);
    if !path.try_exists()? {
        return Ok(None);
    }
    Ok(Some(serde_json::from_slice(&bytes(&path)?)?))
}

fn temporary(root: &Path, name: &str) -> PathBuf {
    root.join(name).with_extension("next.json")
}

fn save<T: Serialize>(root: &Path, name: &str, value: &T) -> Result<()> {
    let path = root.join(name);
    let old = if path.try_exists()? {
        Some(bytes(&path)?)
    } else {
        None
    };
    let revision = old
        .as_ref()
        .map(|b| -> Result<u64> {
            Ok(serde_json::from_slice::<Value>(b)?["revision"]
                .as_u64()
                .ok_or("view revision missing")?)
        })
        .transpose()?
        .unwrap_or(0);
    let mut value = serde_json::to_value(value)?;
    value["revision"] = json!(revision.checked_add(1).ok_or("view revision overflow")?);
    value["previous_sha256"] = json!(old.as_ref().map(|b| sha(b)));
    let encoded = serde_json::to_vec(&value)?;
    require(
        encoded.len() as u64 <= MAX_WITNESS_BYTES,
        "view witness exceeds bounded size",
    )?;
    let temporary = temporary(root, name);
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temporary)?;
    serde_json::to_writer(&file, &value)?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(temporary, path)?;
    File::open(root)?.sync_all()?;
    Ok(())
}

fn settle_next(root: &Path, name: &str, expected: &Binding) -> Result<()> {
    let path = temporary(root, name);
    if !path.try_exists()? {
        return Ok(());
    }
    let next: Value = serde_json::from_slice(&bytes(&path)?)?;
    require(
        next["binding"] == serde_json::to_value(expected)?,
        "view next witness binding differs",
    )?;
    let current_path = root.join(name);
    let current = if current_path.try_exists()? {
        Some(bytes(&current_path)?)
    } else {
        None
    };
    let revision = current
        .as_ref()
        .map(|b| -> Result<u64> {
            Ok(serde_json::from_slice::<Value>(b)?["revision"]
                .as_u64()
                .ok_or("view revision missing")?)
        })
        .transpose()?
        .unwrap_or(0);
    require(
        next["revision"].as_u64() == revision.checked_add(1)
            && next["previous_sha256"] == json!(current.as_ref().map(|b| sha(b))),
        "view next witness is not the exact adjacent atomic replacement",
    )?;
    // Type-check before promoting a surviving fsynced replacement. The caller
    // then validates its command/input invariants before accessing Store.
    if name == INPUT {
        let _: Input = serde_json::from_value(next)?;
    } else {
        let _: Edits = serde_json::from_value(next)?;
    }
    std::fs::rename(path, current_path)?;
    File::open(root)?.sync_all()?;
    Ok(())
}

pub(super) fn resume(
    fixture: &Fixture,
    phase: &str,
    report: Option<&Path>,
    required: bool,
) -> Result<Option<Value>> {
    let Some(path) = report else {
        require(
            !required,
            "interrupted view phase requires explicit --resume-from closed original process report",
        )?;
        return Ok(None);
    };
    require(path.is_absolute(), "view resume report must be absolute")?;
    let data = std::fs::read(path)?;
    let report: Value = serde_json::from_slice(&data)?;
    require(
        report["process"]["exit_code"].is_i64()
            && report["configuration"]["data_root"].as_str() == fixture.root().to_str(),
        "view resume requires terminal original process and the exact data root",
    )?;
    let measurement = &report["measurement"];
    require(
        measurement.is_null()
            || (measurement["phase"] == phase
                && measurement["suite"] == "metadata_scale"
                && measurement["input"] == serde_json::to_value(&fixture.manifest)?),
        "view resume report belongs to another phase or fixture",
    )?;
    require(
        measurement["phase"] == phase || report["phase"] == phase,
        "view resume phase cannot be established",
    )?;
    Ok(Some(
        json!({"report": path, "sha256": sha(&data), "original_status": report["status"]}),
    ))
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Command {
    pub name: String,
    pub before: ItemSpaceState,
    pub end: u64,
    mutations: Vec<ItemMutation>,
    payload_sha256: String,
    command_bytes: usize,
}

fn payload(name: &str, before: &ItemSpaceState, mutations: &[ItemMutation]) -> Result<Vec<u8>> {
    Ok(serde_json::to_vec(&(
        space(),
        name,
        Some(&before.applied_version),
        mutations,
    ))?)
}

impl Command {
    fn new(
        name: String,
        before: ItemSpaceState,
        end: u64,
        mutations: Vec<ItemMutation>,
    ) -> Result<Self> {
        let payload = payload(&name, &before, &mutations)?;
        require(
            !mutations.is_empty()
                && mutations.len() <= MAX_ITEM_MUTATIONS
                && payload.len() <= MAX_ITEM_COMMAND_BYTES,
            "view command exceeds actual mutation/byte bound",
        )?;
        Ok(Self {
            name,
            before,
            end,
            mutations,
            payload_sha256: sha(&payload),
            command_bytes: payload.len(),
        })
    }

    fn validate(&self) -> Result<()> {
        let bytes = payload(&self.name, &self.before, &self.mutations)?;
        require(
            !self.mutations.is_empty()
                && self.mutations.len() <= MAX_ITEM_MUTATIONS
                && bytes.len() == self.command_bytes
                && bytes.len() <= MAX_ITEM_COMMAND_BYTES
                && sha(&bytes) == self.payload_sha256
                && self.before.pending == 0,
            "view intent payload, bounds or state differs",
        )
    }

    pub async fn apply(&self, store: &Store) -> Result<(Applied, f64)> {
        self.validate()?;
        let started = Instant::now();
        let result = store
            .item_mutate(
                &space(),
                &self.name,
                Some(&self.before.applied_version),
                &self.mutations,
            )
            .await?;
        let elapsed = millis(started);
        require(
            result.receipt.durable
                && result.receipt.applied
                && result.created_items.is_empty()
                && result.created_edges.is_empty(),
            "view command did not durably apply only property edits",
        )?;
        require(
            follows(&self.before, &result.state) && result.receipt.sequence == result.state.head,
            "view pending receipt does not explain the exact next source state",
        )?;
        Ok((
            Applied {
                command: self.clone(),
                result,
            },
            elapsed,
        ))
    }
}

fn follows(before: &ItemSpaceState, after: &ItemSpaceState) -> bool {
    let counter = |s: &ItemSpaceState| {
        s.applied_version
            .iter()
            .find(|v| v.peer_id == s.peer_id)
            .map(|v| v.counter)
            .unwrap_or(0)
    };
    let others = |s: &ItemSpaceState| {
        s.applied_version
            .iter()
            .filter(|v| v.peer_id != s.peer_id)
            .cloned()
            .collect::<Vec<_>>()
    };
    before.key == after.key
        && before.epoch == after.epoch
        && before.peer_id == after.peer_id
        && before.head.checked_add(1) == Some(after.head)
        && before.change_head.checked_add(1) == Some(after.change_head)
        && counter(before).checked_add(1) == Some(counter(after))
        && others(before) == others(after)
        && before.item_count == after.item_count
        && before.edge_count == after.edge_count
        && after.pending == 0
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Applied {
    pub command: Command,
    pub result: ItemMutationResult,
}

pub(super) async fn duplicate(store: &Store, applied: &Applied) -> Result<Value> {
    let before = store.item_state(&space()).await?;
    let cmd = &applied.command;
    cmd.validate()?;
    let started = Instant::now();
    let result = store
        .item_mutate(
            &space(),
            &cmd.name,
            Some(&cmd.before.applied_version),
            &cmd.mutations,
        )
        .await?;
    let duration = millis(started);
    let mut normalized = result.receipt.clone();
    normalized.duplicate = false;
    let mut original = applied.result.receipt.clone();
    original.duplicate = false;
    require(
        result.receipt.duplicate
            && result.receipt.durable
            && result.receipt.applied
            && normalized == original
            && result.created_items.is_empty()
            && result.created_edges.is_empty()
            && result.state == before
            && store.item_state(&space()).await? == before,
        "view duplicate replay changed receipt or source state",
    )?;
    Ok(
        json!({"command": cmd.name, "receipt": result.receipt, "duration_ms": duration, "state_unchanged": true}),
    )
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Input {
    #[serde(flatten)]
    stamp: Stamp,
    binding: Binding,
    initial_state: ItemSpaceState,
    state: ItemSpaceState,
    committed: u64,
    pending: Option<Command>,
    last: Option<Applied>,
    receipts_bytes: u64,
    receipts_count: u64,
    receipts_sha256: String,
    complete: bool,
    closed: bool,
    successful: bool,
    attempt_id: String,
    invocation_id: String,
}

fn map_set(item: String, key: &str, value: Value) -> ItemMutation {
    ItemMutation::EditProperties {
        item: ItemRef::Id(item),
        mutations: vec![ItemPropertyMutation::MapSet {
            path: vec![ItemPropertyPathSegment::Key("nested".into())],
            key: key.into(),
            value: ItemPropertyValue::Json(value),
        }],
    }
}

fn input_batch(fixture: &mut Fixture, input: &Input) -> Result<Command> {
    let start = input.committed;
    let name = format!("views-input-v1-{start}");
    let mut end = start;
    let mut mutations = Vec::new();
    let mut command_bytes = payload(&name, &input.state, &[])?.len();
    while end < fixture.work_count() && mutations.len() < input.binding.batch {
        let ordinal = super::model::WORK_START + end;
        let mut edits = Vec::new();
        if let Some(value) = source::input_date(end) {
            edits.push(ItemPropertyMutation::MapSet {
                path: vec![ItemPropertyPathSegment::Key("nested".into())],
                key: "vq_date".into(),
                value: ItemPropertyValue::Json(value),
            });
        }
        if [source::FIRST_TAIL, source::SECOND_TAIL].contains(&ordinal) {
            edits.push(ItemPropertyMutation::MapSet {
                path: vec![ItemPropertyPathSegment::Key("nested".into())],
                key: "vq_visible".into(),
                value: ItemPropertyValue::Json(json!(false)),
            });
        }
        if !edits.is_empty() {
            let mutation = ItemMutation::EditProperties {
                item: ItemRef::Id(fixture.id(ordinal)?),
                mutations: edits,
            };
            let added = serde_json::to_vec(&mutation)?.len() + usize::from(!mutations.is_empty());
            if command_bytes + added > MAX_ITEM_COMMAND_BYTES {
                require(
                    !mutations.is_empty(),
                    "one view item exceeds complete command budget",
                )?;
                break;
            }
            command_bytes += added;
            mutations.push(mutation);
        }
        end += 1;
    }
    Command::new(name, input.state.clone(), end, mutations)
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct InputReceipt {
    start: u64,
    end: u64,
    payload_sha256: String,
    receipt: ItemBatchReceipt,
    state: ItemSpaceState,
}

fn receipt_record(start: u64, applied: &Applied) -> InputReceipt {
    let mut receipt = applied.result.receipt.clone();
    receipt.duplicate = false;
    InputReceipt {
        start,
        end: applied.command.end,
        payload_sha256: applied.command.payload_sha256.clone(),
        receipt,
        state: applied.result.state.clone(),
    }
}

fn receipt_chain(previous: &str, record: &[u8]) -> String {
    let mut digest = Sha256::new();
    digest.update(previous.as_bytes());
    digest.update(record);
    format!("{:x}", digest.finalize())
}

fn append_receipt(fixture: &Fixture, input: &mut Input, applied: &Applied) -> Result<()> {
    let mut line = serde_json::to_vec(&receipt_record(input.committed, applied))?;
    line.push(b'\n');
    require(line.len() < 65_536, "input receipt row exceeds fixed bound")?;
    let mut file = OpenOptions::new()
        .read(true)
        .append(true)
        .create(true)
        .open(fixture.root().join(RECEIPTS))?;
    let size = file.metadata()?.len();
    if size == input.receipts_bytes {
        file.write_all(&line)?;
        file.sync_all()?;
    } else {
        // A crash after receipt fsync but before the checkpoint can leave just
        // this one exact pending receipt. Never truncate unexplained log bytes.
        require(
            size == input.receipts_bytes + line.len() as u64,
            "unexpected view receipt tail",
        )?;
        file.seek(SeekFrom::Start(input.receipts_bytes))?;
        let mut tail = Vec::new();
        file.read_to_end(&mut tail)?;
        require(
            tail == line,
            "view receipt tail does not match the recovered original command",
        )?;
    }
    input.receipts_bytes += line.len() as u64;
    input.receipts_count += 1;
    input.receipts_sha256 = receipt_chain(&input.receipts_sha256, &line);
    Ok(())
}

fn validate_input(input: &Input, fixture: &Fixture) -> Result<()> {
    require(
        input.binding == binding(fixture)?
            && input.committed <= fixture.work_count()
            && input.complete
                == (input.committed == fixture.work_count() && input.pending.is_none()),
        "view input binding or prefix differs",
    )?;
    if let Some(pending) = &input.pending {
        pending.validate()?;
        require(
            pending.before == input.state
                && pending.end > input.committed
                && pending.end <= fixture.work_count(),
            "view input pending range differs",
        )?;
    }
    Ok(())
}

pub(super) async fn input(
    store: &Store,
    fixture: &mut Fixture,
    max_batches: Option<u64>,
    resume_from: Option<&Path>,
) -> Result<Value> {
    guard(fixture, "view-input")?;
    require(
        [10_000, 1_000_000].contains(&fixture.manifest.count) && max_batches != Some(0),
        "views input requires the fixed 10k/1m fixture and a positive window",
    )?;
    let expected = binding(fixture)?;
    let old: Option<Input> = load(fixture.root(), INPUT)?;
    let needs_resume = old
        .as_ref()
        .is_some_and(|p| !p.complete || !p.closed || !p.successful)
        || temporary(fixture.root(), INPUT).try_exists()?;
    let resumed = resume(fixture, "view-input", resume_from, needs_resume)?;
    if resumed.is_some() {
        settle_next(fixture.root(), INPUT, &expected)?;
    }
    let initial_state = fixture.state(store).await?;
    let transfer_start = super::grow::legacy_start(fixture)?;
    if transfer_start.is_some() {
        require(
            !fixture.root().join(EDIT).try_exists()?,
            "transfer view-input cannot run after the view edit cycle",
        )?;
    }
    let mut progress = match load::<Input>(fixture.root(), INPUT)? {
        Some(value) => {
            validate_input(&value, fixture)?;
            value
        }
        None => {
            if let Some(start) = &transfer_start {
                require(
                    initial_state == *start,
                    "first view-input must equal transfer seed plus both real legacy receipts",
                )?;
            }
            require(
                !fixture.root().join(RECEIPTS).try_exists()?,
                "orphan view input receipts require investigation",
            )?;
            Input {
                stamp: Stamp::default(),
                binding: expected,
                initial_state: initial_state.clone(),
                state: initial_state.clone(),
                committed: 0,
                pending: None,
                last: None,
                receipts_bytes: 0,
                receipts_count: 0,
                receipts_sha256: sha(b"views-input-receipts-v1"),
                complete: false,
                closed: false,
                successful: false,
                attempt_id: String::new(),
                invocation_id: String::new(),
            }
        }
    };
    if let Some(start) = &transfer_start {
        validate_input_chain(fixture, &progress, start)?;
        let next = super::grow::advanced(&progress.state, 0, 1)?;
        require(
            initial_state == progress.state
                || (progress.pending.is_some() && initial_state == next),
            "view input state is outside its exact receipt/pending chain",
        )?;
        if let Some(pending) = &progress.pending {
            require(
                serde_json::to_value(pending)?
                    == serde_json::to_value(input_batch(fixture, &progress)?)?,
                "pending input is not the original bounded source command",
            )?;
        }
    }
    // A complete old input may coexist with declared growth or other completed
    // fixture edits. A partial input accepts only its pending command's next state.
    if !progress.complete && progress.pending.is_none() {
        require(
            initial_state == progress.state,
            "external writer changed partial view input",
        )?;
        let receipt_size = match std::fs::metadata(fixture.root().join(RECEIPTS)) {
            Ok(metadata) => metadata.len(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
            Err(error) => return Err(error.into()),
        };
        require(
            receipt_size == progress.receipts_bytes,
            "unexpected receipt tail before a new input command",
        )?;
    }
    progress.attempt_id = uuid::Uuid::now_v7().to_string();
    progress.invocation_id = invocation_id().into();
    progress.closed = false;
    progress.successful = false;
    save(fixture.root(), INPUT, &progress)?;
    let mut intervals = Vec::new();
    let (mut new_batches, mut duplicate_batches) = (0u64, 0u64);
    while !progress.complete && max_batches.is_none_or(|n| new_batches + duplicate_batches < n) {
        let wall = Instant::now();
        if progress.pending.is_none() {
            // A final missing-only ordinal needs no mutation, but its source
            // prefix still advances under the same durable checkpoint.
            if progress.committed + 1 == fixture.work_count()
                && source::input_date(progress.committed).is_none()
            {
                progress.committed += 1;
                progress.complete = true;
                save(fixture.root(), INPUT, &progress)?;
                break;
            }
            progress.pending = Some(input_batch(fixture, &progress)?);
            save(fixture.root(), INPUT, &progress)?;
        }
        let cmd = progress
            .pending
            .as_ref()
            .ok_or("view input pending missing")?
            .clone();
        let start = progress.committed;
        let (applied, apply_ms) = cmd.apply(store).await?;
        let is_duplicate = applied.result.receipt.duplicate;
        if is_duplicate {
            duplicate_batches += 1;
        } else {
            new_batches += 1;
        }
        append_receipt(fixture, &mut progress, &applied)?;
        progress.committed = cmd.end;
        progress.state = applied.result.state.clone();
        intervals.push(json!({"phase": "view-input", "ordinal_start": start, "ordinal_end": cmd.end,
            "batches": 1, "duplicate_batches": u64::from(is_duplicate),
            "submitted_mutations": cmd.mutations.len(), "effective_mutations": if is_duplicate { 0 } else { cmd.mutations.len() },
            "command_bytes": cmd.command_bytes, "duplicate": is_duplicate, "apply_ms": apply_ms,
            "effective_apply_ms": if is_duplicate { 0.0 } else { apply_ms },
            "max_mutations": cmd.mutations.len(), "max_command_bytes": cmd.command_bytes,
            "receipt": applied.result.receipt}));
        progress.last = Some(applied);
        progress.pending = None;
        progress.complete = progress.committed == fixture.work_count();
        save(fixture.root(), INPUT, &progress)?;
        intervals.last_mut().ok_or("view interval missing")?["wall_ms"] = json!(millis(wall));
        // Keep report memory bounded independently of N/batch size.
        if intervals.len() == 128 {
            let compact = compact_intervals(&intervals);
            intervals.clear();
            intervals.push(compact);
        }
    }
    let proof = if progress.complete {
        duplicate_batches += 1;
        Some(
            duplicate(
                store,
                progress
                    .last
                    .as_ref()
                    .ok_or("complete view input has no original receipt")?,
            )
            .await?,
        )
    } else {
        None
    };
    if let Some(start) = &transfer_start {
        validate_input_chain(fixture, &progress, start)?;
        require(
            store.item_state(&space()).await? == progress.state,
            "view input did not finish at its derived receipt successor",
        )?;
    }
    Ok(
        json!({"views": summary(fixture)?, "initial_state": initial_state, "state": fixture.state(store).await?,
        "new_batches": new_batches, "duplicate_batches": duplicate_batches, "write_intervals": intervals,
        "duplicate_proof": proof, "identity_unchanged": binding(fixture)? == progress.binding, "resume_from": resumed}),
    )
}

fn compact_intervals(rows: &[Value]) -> Value {
    let total = |key| {
        rows.iter()
            .map(|r| r[key].as_u64().unwrap_or(0))
            .sum::<u64>()
    };
    let ms = |key| {
        rows.iter()
            .map(|r| r[key].as_f64().unwrap_or(0.0))
            .sum::<f64>()
    };
    json!({"phase": "view-input", "compacted": true, "ordinal_start": rows[0]["ordinal_start"],
        "batches": total("batches"), "duplicate_batches": total("duplicate_batches"),
        "ordinal_end": rows[rows.len()-1]["ordinal_end"], "submitted_mutations": total("submitted_mutations"),
        "effective_mutations": total("effective_mutations"), "command_bytes": total("command_bytes"),
        "max_mutations": rows.iter().filter_map(|r| r["max_mutations"].as_u64()).max(),
        "max_command_bytes": rows.iter().filter_map(|r| r["max_command_bytes"].as_u64()).max(),
        "effective_apply_ms": ms("effective_apply_ms"), "apply_ms": ms("apply_ms"), "wall_ms": ms("wall_ms")})
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Edits {
    #[serde(flatten)]
    stamp: Stamp,
    binding: Binding,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    successor_input: Option<super::grow::Anchor>,
    pub attempt_id: String,
    close_id: String,
    invocation_id: String,
    pub initial_state: ItemSpaceState,
    pub state: ItemSpaceState,
    pub completed: u8,
    pending: Option<Command>,
    pub last: Option<Applied>,
    pub applied: Vec<Applied>,
    pub evidence: Option<Value>,
    pub token: Option<RetainedItemInput>,
    pub acquisition_committed: bool,
    pub releasing: bool,
    pub finished: bool,
    closed: bool,
    successful: bool,
}

impl Edits {
    pub fn save(&self, fixture: &Fixture) -> Result<()> {
        save(
            super::successor::witness_root(fixture),
            edit_name(fixture),
            self,
        )
    }

    pub fn create(fixture: &Fixture, state: ItemSpaceState) -> Result<Self> {
        require(
            fixture.growth.is_none(),
            "the first view edit cycle must precede growth",
        )?;
        let input: Input = load(fixture.root(), INPUT)?.ok_or("view input witness missing")?;
        let expected = fixture
            .successor
            .as_ref()
            .map_or(&input.state, |c| &c.expected_initial);
        require(
            input.complete && input.closed && input.successful && *expected == state,
            "view probe must start immediately after its settled view input; unknown intervening writer",
        )?;
        let result = Self {
            stamp: Stamp::default(),
            binding: edit_binding(fixture)?,
            successor_input: fixture
                .successor
                .as_ref()
                .map(|c| c.invocation.input_anchor.clone()),
            attempt_id: fixture.successor.as_ref().map_or_else(
                || uuid::Uuid::now_v7().to_string(),
                |c| c.invocation.input.attempt_id.clone(),
            ),
            close_id: uuid::Uuid::now_v7().to_string(),
            invocation_id: invocation_id().into(),
            initial_state: state.clone(),
            state,
            completed: 0,
            pending: None,
            last: None,
            applied: vec![],
            evidence: None,
            token: None,
            acquisition_committed: false,
            releasing: false,
            finished: false,
            closed: false,
            successful: false,
        };
        result.save(fixture)?;
        Ok(result)
    }

    pub fn load(fixture: &Fixture, resumed: bool) -> Result<Option<Self>> {
        if resumed {
            settle_next(
                super::successor::witness_root(fixture),
                edit_name(fixture),
                &edit_binding(fixture)?,
            )?;
        }
        let result: Option<Self> =
            load(super::successor::witness_root(fixture), edit_name(fixture))?;
        if let Some(value) = &result {
            require(
                value.binding == edit_binding(fixture)?
                    && value.successor_input
                        == super::successor::edit_identity(fixture)
                            .map(|(anchor, _)| anchor.clone())
                    && super::successor::edit_identity(fixture)
                        .is_none_or(|(_, attempt)| value.attempt_id == attempt)
                    && value.completed <= 6
                    && value.applied.len() == usize::from(value.completed),
                "view edit input or step differs",
            )?;
            if let Some(cmd) = &value.pending {
                cmd.validate()?;
                require(
                    cmd.before == value.state && cmd.end == u64::from(value.completed) + 1,
                    "view pending edit does not follow the fixed sequence",
                )?;
            }
        }
        Ok(result)
    }

    fn command_name(&self, index: usize) -> String {
        let prefix = if self.successor_input.is_some() {
            "million-query-successor-v1"
        } else {
            "views-edit-v1"
        };
        format!("{prefix}-{}-{index}", self.attempt_id)
    }

    pub fn needs_resume(&self) -> bool {
        !self.finished || !self.closed || !self.successful
    }

    pub fn begin_recovery(&mut self, fixture: &Fixture) -> Result<()> {
        self.close_id = uuid::Uuid::now_v7().to_string();
        self.invocation_id = invocation_id().into();
        self.closed = false;
        self.successful = false;
        self.save(fixture)
    }

    pub async fn step(&mut self, store: &Store, fixture: &mut Fixture) -> Result<Value> {
        require(
            self.completed < 6 && !self.finished,
            "view edit sequence already complete",
        )?;
        let wall = Instant::now();
        if self.pending.is_none() {
            require(
                store.item_state(&space()).await? == self.state,
                "external writer changed view edits",
            )?;
            let (ordinal, key, value) = match self.completed {
                0 => (source::FIRST_TAIL, "vq_visible", json!(true)),
                1 => (source::SECOND_TAIL, "vq_visible", json!(true)),
                2 => (
                    super::model::WORK_START + source::DATE_EDIT_WORK,
                    "vq_date",
                    json!(
                        source::instant(source::DATE_EDIT_WORK)
                            .ok_or("date edit source missing")?
                            + 32 * source::DAY_MS
                    ),
                ),
                3 => (
                    super::model::WORK_START + source::DATE_EDIT_WORK,
                    "vq_date",
                    source::input_date(source::DATE_EDIT_WORK)
                        .ok_or("date restore source missing")?,
                ),
                4 => (source::SECOND_TAIL, "vq_visible", json!(false)),
                _ => (source::FIRST_TAIL, "vq_visible", json!(false)),
            };
            self.pending = Some(Command::new(
                self.command_name(usize::from(self.completed)),
                self.state.clone(),
                u64::from(self.completed) + 1,
                vec![map_set(fixture.id(ordinal)?, key, value)],
            )?);
            self.save(fixture)?;
        }
        let (applied, apply_ms) = self
            .pending
            .as_ref()
            .ok_or("view edit intent missing")?
            .apply(store)
            .await?;
        self.state = applied.result.state.clone();
        self.completed += 1;
        let report = json!({"step": self.completed, "receipt": applied.result.receipt,
            "command_bytes": applied.command.command_bytes, "submitted_mutations": 1,
            "effective_mutations": u64::from(!applied.result.receipt.duplicate), "apply_ms": apply_ms});
        self.applied.push(applied.clone());
        self.last = Some(applied);
        self.pending = None;
        self.save(fixture)?;
        let mut report = report;
        report["wall_ms"] = json!(millis(wall));
        Ok(report)
    }

    pub fn done(&mut self, fixture: &Fixture) -> Result<()> {
        require(
            self.completed == 6 && self.pending.is_none() && self.token.is_none(),
            "view cleanup is incomplete",
        )?;
        self.finished = true;
        self.save(fixture)
    }
}

pub(super) fn guard(fixture: &Fixture, phase: &str) -> Result<()> {
    require(
        phase != "view-input" || fixture.growth.is_none(),
        "view input must precede growth",
    )?;
    if let Some(input) = load::<Input>(fixture.root(), INPUT)? {
        validate_input(&input, fixture)?;
        require(
            phase == "view-input"
                || (input.complete
                    && input.closed
                    && input.successful
                    && !temporary(fixture.root(), INPUT).try_exists()?),
            "view input must explicitly finish before another phase",
        )?;
    } else {
        require(
            phase != "view-probe",
            "view-input must complete before view-probe",
        )?;
    }
    require(
        phase == "view-input" || !temporary(fixture.root(), INPUT).try_exists()?,
        "pending view input replacement requires explicit resume",
    )?;
    if let Some(edits) = Edits::load(fixture, false)? {
        require(
            phase == "view-probe" || !edits.needs_resume(),
            "view edits must explicitly finish before another phase",
        )?;
    }
    require(
        phase == "view-probe" || !edit_next(fixture).try_exists()?,
        "pending view edit replacement requires explicit resume",
    )
}

pub(super) fn summary(fixture: &Fixture) -> Result<Value> {
    let input: Option<Input> = load(fixture.root(), INPUT)?;
    let edits: Option<Edits> = load(super::successor::witness_root(fixture), edit_name(fixture))?;
    Ok(
        json!({"formula_id": source::FORMULA, "input_complete": input.as_ref().is_some_and(|v| v.complete),
        "committed_works": input.as_ref().map(|v| v.committed).unwrap_or(0), "total_works": fixture.work_count(),
        "input_pending": input.as_ref().and_then(|v| v.pending.as_ref()).map(|c| json!({"command": c.name, "end": c.end, "payload_sha256": c.payload_sha256})),
        "edit_pending": edits.as_ref().is_some_and(|v| !v.finished),
        "input_closed": input.as_ref().is_some_and(|v| v.closed), "edit_closed": edits.as_ref().is_none_or(|v| v.closed),
        "attempt_id": edits.as_ref().map(|v| &v.attempt_id).or_else(|| input.as_ref().map(|v| &v.attempt_id)),
        "invocation_attempt_id": edits.as_ref().filter(|v| v.invocation_id == invocation_id()).map(|v| &v.close_id)
            .or_else(|| input.as_ref().filter(|v| v.invocation_id == invocation_id()).map(|v| &v.attempt_id)),
        "successor_input": fixture.successor.as_ref().map(|c| &c.invocation.input_anchor),
        "retained_token": edits.as_ref().and_then(|v| v.token.as_ref()),
        "input_witness_sha256": if fixture.root().join(INPUT).try_exists()? { Some(sha(&bytes(&fixture.root().join(INPUT))?)) } else { None }}),
    )
}

pub(super) fn close(
    fixture: &Fixture,
    phase: &str,
    operation_passed: bool,
    store_closed: bool,
    map_closed: bool,
) -> Result<Value> {
    let closed = store_closed && map_closed;
    let attempt = if phase == "view-input" {
        if let Some(mut input) = load::<Input>(fixture.root(), INPUT)? {
            if input.invocation_id != invocation_id() {
                return summary(fixture);
            }
            input.closed = closed;
            input.successful = operation_passed && closed;
            save(fixture.root(), INPUT, &input)?;
            Some(input.attempt_id)
        } else {
            None
        }
    } else if phase == "view-probe" {
        if let Some(mut edits) =
            load::<Edits>(super::successor::witness_root(fixture), edit_name(fixture))?
        {
            if edits.invocation_id != invocation_id() {
                return summary(fixture);
            }
            if edits.finished && edits.closed && edits.successful {
                return summary(fixture);
            }
            edits.closed = closed;
            edits.successful = operation_passed && closed && edits.finished;
            edits.save(fixture)?;
            Some(edits.close_id)
        } else {
            None
        }
    } else {
        None
    };
    let summary = summary(fixture)?;
    if let Some(attempt) = attempt.filter(|id| !id.is_empty()) {
        let prefix = if fixture.successor.is_some() {
            "million-successor-view-attempt"
        } else {
            "views-attempt"
        };
        let root = if phase == "view-probe" {
            super::successor::witness_root(fixture)
        } else {
            fixture.root()
        };
        let path = root.join(format!("{prefix}-{attempt}.json"));
        let file = OpenOptions::new().write(true).create_new(true).open(path)?;
        serde_json::to_writer(
            &file,
            &json!({"phase": phase, "attempt_id": attempt, "operation_passed": operation_passed,
            "store_closed": store_closed, "identity_map_closed": map_closed, "views": summary}),
        )?;
        file.sync_all()?;
        drop(file);
        File::open(root)?.sync_all()?;
    }
    Ok(summary)
}

#[derive(Clone, Serialize)]
pub(super) struct SettledViews {
    pub initial_state: ItemSpaceState,
    pub state: ItemSpaceState,
    pub new_batches: u64,
    pub input_batches: u64,
    pub edit_batches: u64,
    pub receipt_chain_sha256: String,
    pub projection_delta: Value,
}

fn expected_input_mutation(id: String, work: u64) -> Option<ItemMutation> {
    let mut mutations = vec![];
    if let Some(value) = source::input_date(work) {
        mutations.push(ItemPropertyMutation::MapSet {
            path: vec![ItemPropertyPathSegment::Key("nested".into())],
            key: "vq_date".into(),
            value: ItemPropertyValue::Json(value),
        });
    }
    if [799, 800].contains(&work) {
        mutations.push(ItemPropertyMutation::MapSet {
            path: vec![ItemPropertyPathSegment::Key("nested".into())],
            key: "vq_visible".into(),
            value: ItemPropertyValue::Json(json!(false)),
        });
    }
    (!mutations.is_empty()).then_some(ItemMutation::EditProperties {
        item: ItemRef::Id(id),
        mutations,
    })
}

pub(super) fn projection_delta(works: u64) -> Value {
    let kinds: Vec<_> = (0..17)
        .map(|kind| {
            if works <= kind {
                0
            } else {
                (works - 1 - kind) / 17 + 1
            }
        })
        .collect();
    json!({"weft_item": 0, "weft_item_edge": 0, "weft_item_type": 0, "weft_item_definition": 0,
        "weft_item_eav_ref": 0, "weft_item_presence": 0,
        "weft_item_eav_int": works - kinds[0] - kinds[2] + 2, "weft_item_eav_real": 0, "weft_item_eav_str": kinds[2],
        "weft_item_eav_date": works - kinds[..3].iter().sum::<u64>(),
        "date_kind_counts": kinds, "visible_scalar_rows": 2,
        "basis": "one scalar/null at nested.vq_date except kind0; two Bool visible rows; existing nested top-level presence remains; six probe edits restore original values",
        "schema_issue_delta": 0})
}

fn validate_input_chain(
    fixture: &Fixture,
    input: &Input,
    expected_start: &ItemSpaceState,
) -> Result<String> {
    validate_input(input, fixture)?;
    require(
        input.initial_state == *expected_start
            && input.state == super::grow::advanced(expected_start, 0, input.receipts_count)?,
        "view input is not derived from the caller's exact source state",
    )?;
    if input.receipts_count == 0 {
        require(
            input.committed == 0
                && input.receipts_bytes == 0
                && input.last.is_none()
                && input.receipts_sha256 == sha(b"views-input-receipts-v1"),
            "empty view input has an unexplained receipt prefix",
        )?;
        let size = match std::fs::metadata(fixture.root().join(RECEIPTS)) {
            Ok(meta) => meta.len(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
            Err(error) => return Err(error.into()),
        };
        require(
            size == 0 || (input.pending.is_some() && size < 65_536),
            "empty input has an unexplained receipt tail",
        )?;
        return Ok(input.receipts_sha256.clone());
    }
    let file = File::open(fixture.root().join(RECEIPTS))?;
    require(
        file.metadata()?.len() == input.receipts_bytes
            || (input.pending.is_some()
                && file.metadata()?.len() > input.receipts_bytes
                && file.metadata()?.len() - input.receipts_bytes < 65_536),
        "view input receipt length differs",
    )?;
    let mut reader = BufReader::new(file.take(input.receipts_bytes));
    let mut identities = fixture
        .identities()?
        .skip(super::model::WORK_START as usize);
    let mut current = expected_start.clone();
    let mut committed = 0;
    let mut chain = sha(b"views-input-receipts-v1");
    let mut last_command = None;
    let mut last_receipt = None;
    for _ in 0..input.receipts_count {
        let mut line = Vec::new();
        (&mut reader).take(65_537).read_until(b'\n', &mut line)?;
        require(
            line.last() == Some(&b'\n') && line.len() < 65_536,
            "view input receipt is incomplete or oversized",
        )?;
        let row: InputReceipt = serde_json::from_slice(&line)?;
        require(
            row.start == committed && row.end > row.start && row.end <= fixture.work_count(),
            "view input receipt prefix is not contiguous",
        )?;
        let mut mutations = vec![];
        for work in row.start..row.end {
            let (ordinal, id) = identities.next().ok_or("view source map ended early")??;
            require(
                ordinal == work + super::model::WORK_START,
                "view source map ordinal differs",
            )?;
            if let Some(mutation) = expected_input_mutation(id, work) {
                mutations.push(mutation);
            }
        }
        let command = Command::new(
            format!("views-input-v1-{}", row.start),
            current.clone(),
            row.end,
            mutations,
        )?;
        require(
            command.payload_sha256 == row.payload_sha256
                && command.mutations.len() <= input.binding.batch
                && (command.mutations.len() == input.binding.batch
                    || row.end == fixture.work_count())
                && row.receipt.durable
                && row.receipt.applied
                && !row.receipt.duplicate
                && row.receipt.sequence == row.state.head
                && !row.receipt.batch_id.is_empty()
                && follows(&current, &row.state),
            "view input command/receipt/state chain differs",
        )?;
        current = row.state;
        last_receipt = Some(row.receipt);
        committed = row.end;
        chain = receipt_chain(&chain, &line);
        last_command = Some(command);
    }
    require(
        reader.fill_buf()?.is_empty() && chain == input.receipts_sha256 && current == input.state,
        "view input receipt stream tail, digest or final state differs",
    )?;
    require(
        committed == input.committed
            || (input.complete
                && committed + 1 == input.committed
                && source::input_date(committed).is_none()),
        "view receipt stream does not cover the declared source prefix",
    )?;
    let last = input
        .last
        .as_ref()
        .ok_or("view input final receipt missing")?;
    let mut original_receipt = last.result.receipt.clone();
    original_receipt.duplicate = false;
    require(
        last_command
            .as_ref()
            .is_some_and(|cmd| cmd.payload_sha256 == last.command.payload_sha256)
            && last.result.state == input.state
            && last_receipt.as_ref() == Some(&original_receipt),
        "view input last command differs from receipt stream",
    )?;
    Ok(chain)
}

pub(super) fn historical_settled(
    fixture: &Fixture,
    expected_start: &ItemSpaceState,
) -> Result<Option<SettledViews>> {
    let Some(input) = load::<Input>(fixture.root(), INPUT)? else {
        require(
            !fixture.root().join(RECEIPTS).try_exists()?
                && !fixture.root().join(EDIT).try_exists()?
                && !temporary(fixture.root(), INPUT).try_exists()?
                && !temporary(fixture.root(), EDIT).try_exists()?,
            "orphan view witnesses cannot be ignored",
        )?;
        return Ok(None);
    };
    require(
        input.complete
            && input.closed
            && input.successful
            && input.pending.is_none()
            && !temporary(fixture.root(), INPUT).try_exists()?
            && !temporary(fixture.root(), EDIT).try_exists()?,
        "view input is not settled at the caller's exact source state",
    )?;
    let chain = validate_input_chain(fixture, &input, expected_start)?;
    let current = input.state.clone();
    let edits: Edits = load(fixture.root(), EDIT)?
        .ok_or("view probe must restore and close its fixed edit cycle before growth")?;
    require(
        edits.binding == binding(fixture)? && edits.successor_input.is_none(),
        "historical edit binding differs",
    )?;
    require(
        !edits.needs_resume()
            && edits.completed == 6
            && edits.applied.len() == 6
            && edits.pending.is_none()
            && edits.token.is_none()
            && edits.initial_state == current,
        "view probe has not settled from the completed input state",
    )?;
    let (current, chain) = validate_edit_chain(fixture, &edits, current, chain)?;
    Ok(Some(SettledViews {
        initial_state: expected_start.clone(),
        state: current,
        new_batches: input.receipts_count + 6,
        input_batches: input.receipts_count,
        edit_batches: 6,
        receipt_chain_sha256: chain,
        projection_delta: projection_delta(fixture.work_count()),
    }))
}

pub(super) fn settled(
    fixture: &Fixture,
    expected_start: &ItemSpaceState,
) -> Result<Option<SettledViews>> {
    let Some(context) = &fixture.successor else {
        return historical_settled(fixture, expected_start);
    };
    let history = context
        .history
        .as_ref()
        .ok_or("successor history not admitted")?;
    require(
        history.initial_state == *expected_start,
        "successor legacy start differs",
    )?;
    let edits = Edits::load(fixture, false)?.ok_or("successor edit witness missing")?;
    require(
        !edits.needs_resume()
            && edits.completed == 6
            && edits.pending.is_none()
            && edits.token.is_none()
            && !edit_next(fixture).try_exists()?,
        "successor edits must restore, release and close before growth",
    )?;
    let (state, chain) = validate_edit_chain(
        fixture,
        &edits,
        history.state.clone(),
        history.receipt_chain_sha256.clone(),
    )?;
    require(
        state == context.expected_after,
        "successor must settle exactly six new batches",
    )?;
    Ok(Some(SettledViews {
        initial_state: history.initial_state.clone(),
        state,
        new_batches: history.new_batches + 6,
        input_batches: history.input_batches,
        edit_batches: history.edit_batches + 6,
        receipt_chain_sha256: chain,
        projection_delta: history.projection_delta.clone(),
    }))
}

fn validate_edit_chain(
    fixture: &Fixture,
    edits: &Edits,
    mut current: ItemSpaceState,
    mut chain: String,
) -> Result<(ItemSpaceState, String)> {
    require(
        edits.initial_state == current,
        "view edit initial state differs from input receipts",
    )?;
    for (index, applied) in edits.applied.iter().enumerate() {
        applied.command.validate()?;
        require(
            applied.command.before == current
                && applied.command.end == index as u64 + 1
                && applied.command.name == edits.command_name(index)
                && applied.result.receipt.applied
                && applied.result.receipt.durable
                && applied.result.receipt.sequence == applied.result.state.head
                && follows(&current, &applied.result.state),
            "view probe receipt state chain differs",
        )?;
        require(
            applied.command.mutations == [fixed_edit(fixture, index)?],
            "view probe command is not its fixed source edit",
        )?;
        current = applied.result.state.clone();
        chain = receipt_chain(&chain, &serde_json::to_vec(applied)?);
    }
    if let Some(pending) = &edits.pending {
        require(
            pending.before == current
                && pending.name == edits.command_name(usize::from(edits.completed))
                && pending.mutations == [fixed_edit(fixture, usize::from(edits.completed))?],
            "pending view edit differs from its fixed source command",
        )?;
    }
    require(current == edits.state, "view probe final state differs")?;
    Ok((current, chain))
}

fn fixed_edit(fixture: &Fixture, index: usize) -> Result<ItemMutation> {
    require(
        index < 6,
        "view edit index exceeds the fixed six-command cycle",
    )?;
    let work = match index {
        0 | 5 => 799,
        1 | 4 => 800,
        _ => source::DATE_EDIT_WORK,
    };
    let id = fixture
        .identities()?
        .nth((super::model::WORK_START + work) as usize)
        .ok_or("view edit map identity missing")??
        .1;
    let (key, value) = match index {
        0 | 1 => ("vq_visible", json!(true)),
        2 => (
            "vq_date",
            json!(source::instant(work).ok_or("known edit date missing")? + 32 * source::DAY_MS),
        ),
        3 => (
            "vq_date",
            source::input_date(work).ok_or("known restore date missing")?,
        ),
        _ => ("vq_visible", json!(false)),
    };
    Ok(map_set(id, key, value))
}

pub(super) fn admit_transfer_probe(
    fixture: &mut Fixture,
    actual: &ItemSpaceState,
    prior: Option<&Edits>,
) -> Result<()> {
    let Some(start) = super::grow::legacy_start(fixture)? else {
        return Ok(());
    };
    if let Some(context) = &fixture.successor {
        let initial = context.expected_initial.clone();
        let chain = context
            .history
            .as_ref()
            .ok_or("successor history missing")?
            .receipt_chain_sha256
            .clone();
        if let Some(edits) = prior {
            let (current, _) = validate_edit_chain(fixture, edits, initial, chain)?;
            if edits.needs_resume() {
                require(
                    *actual == current
                        || (edits.pending.is_some()
                            && *actual == super::grow::advanced(&current, 0, 1)?),
                    "successor recovery is outside its durable receipts/pending intent",
                )?;
            } else {
                require(
                    Some(actual.clone()) == super::grow::known_transfer_state(fixture)?,
                    "successor repeat state differs",
                )?;
            }
        } else {
            require(
                *actual == initial,
                "fresh successor must begin at the exact derived parent state",
            )?;
        }
        return Ok(());
    }
    let input: Input = load(fixture.root(), INPUT)?.ok_or("view input witness missing")?;
    require(
        input.complete && input.closed && input.successful && input.pending.is_none(),
        "first transfer view probe requires normally closed input",
    )?;
    let chain = validate_input_chain(fixture, &input, &start)?;
    if let Some(edits) = prior {
        let (current, _) = validate_edit_chain(fixture, edits, input.state, chain)?;
        if edits.needs_resume() {
            require(
                *actual == current
                    || (edits.pending.is_some()
                        && *actual == super::grow::advanced(&current, 0, 1)?),
                "view edit recovery is outside its original receipt/pending chain",
            )?;
        } else {
            require(
                Some(actual.clone()) == super::grow::known_transfer_state(fixture)?,
                "repeat view probe differs from the fixed transfer/views/growth origin",
            )?;
        }
    } else {
        require(
            *actual == input.state,
            "first view probe differs from the validated input receipt chain",
        )?;
    }
    Ok(())
}

pub(super) fn settled_for_repeat(fixture: &Fixture) -> Result<SettledViews> {
    let input: Input = load(fixture.root(), INPUT)?.ok_or("view input witness missing")?;
    // The saved source anchor is checked against growth.origin by A's getter.
    // No live Store state may replace this anchor or any receipt successor.
    settled(fixture, &input.initial_state)?.ok_or("settled view witnesses missing".into())
}

pub(super) async fn verify_settled_duplicates(
    store: &Store,
    fixture: &Fixture,
    settled: &SettledViews,
) -> Result<Value> {
    let checked = self::settled(fixture, &settled.initial_state)?.ok_or("settled views missing")?;
    require(
        checked.state == settled.state
            && checked.receipt_chain_sha256 == settled.receipt_chain_sha256,
        "settled view source evidence changed",
    )?;
    let input: Input = load(fixture.root(), INPUT)?.ok_or("view input missing")?;
    let edits = Edits::load(fixture, false)?.ok_or("view edits missing")?;
    let mut proofs = vec![
        duplicate(
            store,
            input.last.as_ref().ok_or("view last receipt missing")?,
        )
        .await?,
    ];
    for applied in &edits.applied {
        proofs.push(duplicate(store, applied).await?);
    }
    Ok(json!({"proofs": proofs, "new_batches": 0, "duplicate_batches": 7, "state_unchanged": true}))
}

pub(super) fn historical_successor_binding(
    fixture: &Fixture,
    origin: super::grow::Origin,
    formula_sha256: String,
) -> Result<Value> {
    let mut result = binding(fixture)?;
    result.transfer_origin = Some(origin);
    result.formula_sha256 = formula_sha256;
    Ok(serde_json::to_value(result)?)
}

pub(super) fn fold_parent(
    raw: &Value,
    expected_binding: &Value,
    input: &super::grow::Anchor,
    attempt: &str,
    history: &SettledViews,
) -> Result<SettledViews> {
    let edits: Edits = serde_json::from_value(raw.clone())?;
    require(
        serde_json::to_value(&edits.binding)? == *expected_binding
            && edits.successor_input.as_ref() == Some(input)
            && edits.attempt_id == attempt
            && edits.initial_state == history.state
            && edits.completed == 6
            && edits.applied.len() == 6
            && edits.finished
            && !edits.closed
            && !edits.successful
            && edits.pending.is_none()
            && edits.token.is_none()
            && edits.acquisition_committed
            && !edits.releasing,
        "parent is not the exact restored but unclosed six-command attempt",
    )?;
    let mut state = history.state.clone();
    let mut chain = history.receipt_chain_sha256.clone();
    for (index, applied) in edits.applied.iter().enumerate() {
        applied.command.validate()?;
        let next = super::grow::advanced(&state, 0, 1)?;
        require(
            applied.command.name == edits.command_name(index)
                && applied.command.before == state
                && applied.command.end == index as u64 + 1
                && applied.command.mutations.len() == 1
                && applied.result.receipt.applied
                && applied.result.receipt.durable
                && !applied.result.receipt.duplicate
                && applied.result.receipt.sequence == next.head
                && applied.result.state == next
                && applied.result.created_items.is_empty()
                && applied.result.created_edges.is_empty(),
            "parent durable payload/receipt does not advance the original source chain",
        )?;
        state = next;
        chain = receipt_chain(&chain, &serde_json::to_vec(applied)?);
    }
    require(
        state == edits.state
            && serde_json::to_value(&edits.last)? == serde_json::to_value(edits.applied.last())?,
        "parent terminal state/last differs from its durable commands",
    )?;
    let count = u64::from(edits.completed);
    Ok(SettledViews {
        initial_state: history.initial_state.clone(),
        state,
        new_batches: history
            .new_batches
            .checked_add(count)
            .ok_or("parent count overflow")?,
        input_batches: history.input_batches,
        edit_batches: history
            .edit_batches
            .checked_add(count)
            .ok_or("parent count overflow")?,
        receipt_chain_sha256: chain,
        projection_delta: history.projection_delta.clone(),
    })
}

pub(super) fn verify_settlement_copy(original: &Value, settled: &Value) -> Result<()> {
    let edits: Edits = serde_json::from_value(settled.clone())?;
    require(
        !edits.needs_resume()
            && edits.completed == 6
            && edits.pending.is_none()
            && edits.token.is_none(),
        "parent settlement copy has not actually restored and closed",
    )?;
    let mut original = original
        .as_object()
        .ok_or("original edit object missing")?
        .clone();
    let mut settled = settled
        .as_object()
        .ok_or("settled edit object missing")?
        .clone();
    for name in [
        "revision",
        "previous_sha256",
        "close_id",
        "invocation_id",
        "closed",
        "successful",
    ] {
        require(
            original.remove(name).is_some() && settled.remove(name).is_some(),
            "settlement field missing",
        )?;
    }
    require(
        original == settled,
        "settlement changed historical edit payload, source or evidence",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    // Same bounded in-memory vector as test_applied_encoding.py; never a run receipt.
    fn parent_cycle() -> Result<(Edits, SettledViews)> {
        let initial: ItemSpaceState = serde_json::from_value(json!({
            "key": {"app_id": "metadata-scale", "workspace_id": "single-library"},
            "epoch": "mock-epoch", "peer_id": 7, "head": 41, "change_head": 41,
            "applied_version": [{"peer_id": 7, "counter": 4},
                {"peer_id": 9007199254740993_u64, "counter": 19}],
            "pending": 0, "item_count": 17, "edge_count": 23}))?;
        let history = SettledViews {
            initial_state: initial.clone(),
            state: initial.clone(),
            new_batches: 11,
            input_batches: 5,
            edit_batches: 6,
            receipt_chain_sha256: "a".repeat(64),
            projection_delta: json!({"mock": true}),
        };
        let mut state = initial.clone();
        let mut applied = vec![];
        let attempt = "11111111-2222-4333-8444-555555555555";
        for (index, (key, value)) in [
            ("vq_visible", json!(true)),
            ("vq_visible", json!(true)),
            ("vq_date", json!(1700000000000_i64)),
            ("vq_date", json!(-123456789_i64)),
            ("vq_visible", json!(false)),
            ("vq_visible", json!(false)),
        ]
        .into_iter()
        .enumerate()
        {
            let command = Command::new(
                format!("million-query-successor-v1-{attempt}-{index}"),
                state.clone(),
                index as u64 + 1,
                vec![map_set("mock-Item-雪".into(), key, value)],
            )?;
            state = super::super::grow::advanced(&state, 0, 1)?;
            applied.push(Applied {
                command,
                result: ItemMutationResult {
                    state: state.clone(),
                    receipt: ItemBatchReceipt {
                        durable: true,
                        applied: true,
                        duplicate: false,
                        batch_id: format!("mock-receipt-{index}"),
                        sequence: state.head,
                    },
                    created_items: Default::default(),
                    created_edges: Default::default(),
                },
            });
        }
        let edits = Edits {
            stamp: Stamp {
                revision: 10,
                previous_sha256: Some("b".repeat(64)),
            },
            binding: Binding {
                format: 1,
                formula_id: "mock".into(),
                formula_sha256: "c".repeat(64),
                fixture_sha256: "d".repeat(64),
                input_fingerprint: "mock".into(),
                identity_blake3: "mock".into(),
                count: 1000000,
                batch: 1024,
                transfer_origin: None,
            },
            successor_input: Some(super::super::grow::Anchor {
                path: PathBuf::from("/mock/stopped-input"),
                sha256: "e".repeat(64),
            }),
            attempt_id: attempt.into(),
            close_id: "old-close".into(),
            invocation_id: "old-invocation".into(),
            initial_state: initial,
            state,
            completed: 6,
            pending: None,
            last: applied.last().cloned(),
            applied,
            evidence: Some(json!({"mock": true})),
            token: None,
            acquisition_committed: true,
            releasing: false,
            finished: true,
            closed: false,
            successful: false,
        };
        Ok((edits, history))
    }

    #[test]
    fn typed_applied_matches_python_and_not_sorted_raw_json() -> Result<()> {
        let (edits, _) = parent_cycle()?;
        let raw = serde_json::to_value(&edits.applied[0])?;
        let restored: Applied = serde_json::from_value(raw.clone())?;
        let typed = serde_json::to_vec(&restored)?;
        assert_eq!(typed.len(), 1070);
        assert_eq!(
            sha(&typed),
            "5268bb33e9f7b01425e69ca747656f4e60d1c29d72af44d82c71d9181bbd73fa"
        );
        assert_ne!(typed, serde_json::to_vec(&raw)?);
        let mut chain = "a".repeat(64);
        for applied in &edits.applied {
            chain = receipt_chain(&chain, &serde_json::to_vec(applied)?);
        }
        assert_eq!(
            chain,
            "a13c5e5f5c7d280bb28f34c3ad632bd4f884f69009f176220d396dc3fd7d72aa"
        );
        Ok(())
    }

    #[test]
    fn parent_fold_uses_durable_chain_and_preserves_counts_and_projection() -> Result<()> {
        let (edits, history) = parent_cycle()?;
        let result = fold_parent(
            &serde_json::to_value(&edits)?,
            &serde_json::to_value(&edits.binding)?,
            edits.successor_input.as_ref().unwrap(),
            &edits.attempt_id,
            &history,
        )?;
        assert_eq!(
            result.state,
            super::super::grow::advanced(&history.state, 0, 6)?
        );
        assert_eq!(
            result.new_batches,
            history.new_batches + edits.applied.len() as u64
        );
        assert_eq!(
            result.edit_batches,
            history.edit_batches + edits.applied.len() as u64
        );
        assert_eq!(result.input_batches, history.input_batches);
        assert_eq!(result.projection_delta, history.projection_delta);
        assert_eq!(
            result.receipt_chain_sha256,
            "a13c5e5f5c7d280bb28f34c3ad632bd4f884f69009f176220d396dc3fd7d72aa"
        );
        Ok(())
    }

    #[test]
    fn parent_fold_rejects_changed_intent_receipt_state_or_lifecycle() -> Result<()> {
        let (edits, history) = parent_cycle()?;
        let raw = serde_json::to_value(&edits)?;
        for (pointer, changed) in [
            ("/closed", json!(true)),
            ("/successful", json!(true)),
            ("/acquisition_committed", json!(false)),
            ("/completed", json!(5)),
            ("/applied/0/command/name", json!("another-attempt")),
            ("/applied/0/command/payload_sha256", json!("0".repeat(64))),
            ("/applied/0/result/receipt/duplicate", json!(true)),
            ("/applied/0/result/receipt/durable", json!(false)),
            ("/applied/0/result/state/head", json!(999)),
            ("/state/head", json!(999)),
        ] {
            let mut value = raw.clone();
            *value.pointer_mut(pointer).unwrap() = changed;
            assert!(
                fold_parent(
                    &value,
                    &serde_json::to_value(&edits.binding)?,
                    edits.successor_input.as_ref().unwrap(),
                    &edits.attempt_id,
                    &history
                )
                .is_err(),
                "{pointer}"
            );
        }
        Ok(())
    }

    #[test]
    fn settlement_copy_only_changes_its_six_lifecycle_fields() -> Result<()> {
        let (edits, _) = parent_cycle()?;
        let original = serde_json::to_value(&edits)?;
        let mut copy = original.clone();
        copy["revision"] = json!(13);
        copy["previous_sha256"] = json!("f".repeat(64));
        copy["close_id"] = json!("new-close");
        copy["invocation_id"] = json!("new-invocation");
        copy["closed"] = json!(true);
        copy["successful"] = json!(true);
        verify_settlement_copy(&original, &copy)?;
        for (pointer, changed) in [
            ("/successor_input/sha256", json!("0".repeat(64))),
            ("/attempt_id", json!("new-attempt")),
            ("/evidence/mock", json!(false)),
            ("/binding/formula_sha256", json!("0".repeat(64))),
            ("/closed", json!(false)),
        ] {
            let mut value = copy.clone();
            *value.pointer_mut(pointer).unwrap() = changed;
            assert!(
                verify_settlement_copy(&original, &value).is_err(),
                "{pointer}"
            );
        }
        Ok(())
    }

    #[test]
    fn successor_command_payload_binds_attempt_and_expected_version() -> Result<()> {
        let state: ItemSpaceState = serde_json::from_value(json!({
            "key": {"app_id": "metadata-scale", "workspace_id": "single-library"},
            "peer_id": 7, "epoch": "mock-epoch", "head": 7097, "change_head": 7097,
            "applied_version": [{"counter": 927, "peer_id": 7}],
            "item_count": 1000017, "edge_count": 5286645, "pending": 0
        }))?;
        let mutation = map_set("mock-item".into(), "vq_visible", json!(true));
        let first = Command::new(
            "million-query-successor-v1-attempt-a-0".into(),
            state.clone(),
            1,
            vec![mutation.clone()],
        )?;
        let retry = Command::new(first.name.clone(), state.clone(), 1, vec![mutation.clone()])?;
        assert_eq!(first.payload_sha256, retry.payload_sha256);
        let another = Command::new(
            "million-query-successor-v1-attempt-b-0".into(),
            state.clone(),
            1,
            vec![mutation.clone()],
        )?;
        assert_ne!(first.payload_sha256, another.payload_sha256);
        let later = Command::new(
            first.name.clone(),
            super::super::grow::advanced(&state, 0, 1)?,
            1,
            vec![mutation],
        )?;
        assert_ne!(first.payload_sha256, later.payload_sha256);
        Ok(())
    }

    #[test]
    fn interrupted_atomic_replace_requires_the_exact_previous_bytes() {
        let root = tempfile::tempdir().unwrap();
        let value = json!({"binding": {"count": 10000}, "revision": 0, "previous_sha256": null});
        save(root.path(), INPUT, &value).unwrap();
        let first = bytes(&root.path().join(INPUT)).unwrap();
        save(root.path(), INPUT, &value).unwrap();
        let second: Value = load(root.path(), INPUT).unwrap().unwrap();
        assert_eq!(second["revision"], 2);
        assert_eq!(second["previous_sha256"], sha(&first));
        std::fs::write(temporary(root.path(), INPUT), b"unknown").unwrap();
        assert!(save(root.path(), INPUT, &value).is_err());
        assert_eq!(load::<Value>(root.path(), INPUT).unwrap().unwrap(), second);
    }
}
