pub(super) use super::model::*;
use super::{Options, Result, millis, require};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::{File, OpenOptions},
    io::{BufReader, Read, Seek, SeekFrom, Write},
    path::PathBuf,
    time::Instant,
};
use weft_storage::{Store, items::*};

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Manifest {
    pub format: u32,
    pub input_version: String,
    pub input_fingerprint: String,
    pub count: u64,
    pub seed: String,
    pub batch_size: usize,
    pub schema_ids: BTreeMap<String, String>,
    pub scope_items: BTreeMap<String, String>,
    pub scope_edges: BTreeMap<String, String>,
    pub scope_finalized: bool,
    pub items_through: u64,
    pub edges_through: u64,
    pub complete: bool,
    pub identity_blake3: Option<String>,
}

pub(super) struct Fixture {
    pub manifest: Manifest,
    root: PathBuf,
    map: Option<File>,
    pub growth: Option<super::grow::Growth>,
    pub growth_disk_sha256: Option<String>,
    pub growth_attempt_id: Option<String>,
    pub growth_initial_extra_edges: Option<u64>,
    pub transfer_origin: Option<super::grow::Origin>,
    pub successor: Option<super::successor::Context>,
}

pub(super) fn space() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "metadata-scale".into(),
        workspace_id: "single-library".into(),
    }
}

fn create(index: u64, seed: &str) -> Vec<ItemMutation> {
    let temp = temp_id(index);
    let mut mutations = vec![ItemMutation::Create {
        temp_id: temp.clone(),
        kind: ItemContentKind::Metadata,
        types: types(index),
        title: title(index, salt(seed)),
        properties: properties(index, seed),
        file: None,
    }];
    if index >= WORK_START && (index - WORK_START).is_multiple_of(100) {
        mutations.push(ItemMutation::EditProperties {
            item: ItemRef::Temp(temp),
            mutations: vec![ItemPropertyMutation::MapSet {
                path: vec![ItemPropertyPathSegment::Key("nested".into())],
                key: "note".into(),
                value: ItemPropertyValue::Text("seed".into()),
            }],
        });
    }
    mutations
}

fn schema_groups() -> Result<Vec<Vec<ItemMutation>>> {
    let mut definitions = Vec::new();
    for name in [AUTHOR, WORK, TAG, ASSERTION] {
        definitions.push((
            TYPE_SCHEMA_TYPE,
            name,
            serde_json::to_value(ItemTypeDefinition { name: name.into() })?,
        ));
    }
    for (name, value_type, cardinality, value_index) in [
        (
            "ordinal",
            ItemSchemaValueType::Unsigned,
            ItemSchemaCardinality::One,
            true,
        ),
        (
            "rating",
            ItemSchemaValueType::Unsigned,
            ItemSchemaCardinality::One,
            true,
        ),
        (
            "published",
            ItemSchemaValueType::Any,
            ItemSchemaCardinality::One,
            true,
        ),
        (
            "tag_ordinals",
            ItemSchemaValueType::Unsigned,
            ItemSchemaCardinality::Many,
            true,
        ),
        (
            "nested",
            ItemSchemaValueType::Object,
            ItemSchemaCardinality::One,
            true,
        ),
        (
            "role",
            ItemSchemaValueType::String,
            ItemSchemaCardinality::One,
            true,
        ),
        (
            "source",
            ItemSchemaValueType::String,
            ItemSchemaCardinality::One,
            true,
        ),
        (
            "confirmed",
            ItemSchemaValueType::Bool,
            ItemSchemaCardinality::One,
            true,
        ),
        (
            "fixture_seed",
            ItemSchemaValueType::String,
            ItemSchemaCardinality::One,
            false,
        ),
        (
            "author_ordinal",
            ItemSchemaValueType::Unsigned,
            ItemSchemaCardinality::One,
            false,
        ),
        (
            "featured",
            ItemSchemaValueType::Bool,
            ItemSchemaCardinality::One,
            false,
        ),
    ] {
        definitions.push((
            PROPERTY_SCHEMA_TYPE,
            name,
            serde_json::to_value(ItemPropertyDefinition {
                name: name.into(),
                value_type,
                cardinality,
                value_index,
                ref_types: vec![],
            })?,
        ));
    }
    for (name, source, target) in [(AUTHORED, AUTHOR, WORK), (TAGGED, WORK, TAG)] {
        definitions.push((
            RELATION_SCHEMA_TYPE,
            name,
            serde_json::to_value(ItemRelationDefinition {
                name: name.into(),
                source_types: vec![source.into()],
                target_types: vec![target.into()],
                cardinality: ItemSchemaCardinality::Many,
            })?,
        ));
    }
    Ok(definitions
        .into_iter()
        .map(|(kind, name, definition)| {
            let temp = format!("schema-{kind}-{name}");
            vec![
                ItemMutation::Create {
                    temp_id: temp.clone(),
                    kind: ItemContentKind::Metadata,
                    types: vec![kind.into()],
                    title: format!("Fixture schema {name}"),
                    properties: [(SCHEMA_DEFINITION_PROPERTY.into(), definition.clone())].into(),
                    file: None,
                },
                ItemMutation::EditProperties {
                    item: ItemRef::Temp(temp),
                    mutations: vec![ItemPropertyMutation::MapSet {
                        path: vec![],
                        key: SCHEMA_DEFINITION_PROPERTY.into(),
                        value: ItemPropertyValue::Atomic(definition),
                    }],
                },
            ]
        })
        .collect())
}

/// Exact storage command envelope; only the mutation-array elements vary while batching.
pub(super) fn command_bytes(command: &str, mutations: &[ItemMutation]) -> Result<usize> {
    Ok(serde_json::to_vec(&(space(), command, None::<&[ItemPeerVersion]>, mutations))?.len())
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Batch {
    pub command: String,
    pub mutations: Vec<ItemMutation>,
    pub bytes: usize,
    pub target: usize,
    pub expected: Option<ItemVersion>,
}

impl Batch {
    pub fn new(phase: &str, start: u64, target: usize) -> Result<Self> {
        let command = format!("metadata-query-v3-{phase}-{start}");
        let bytes = command_bytes(&command, &[])?;
        Ok(Self {
            command,
            mutations: vec![],
            bytes,
            target,
            expected: None,
        })
    }

    pub fn with_version(mut self, version: ItemVersion) -> Result<Self> {
        self.expected = Some(version);
        self.bytes = self.payload()?.len();
        Ok(self)
    }

    pub fn payload(&self) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec(&(
            space(),
            &self.command,
            self.expected.as_deref(),
            &self.mutations,
        ))?)
    }

    pub fn push(&mut self, mutations: Vec<ItemMutation>) -> Result<bool> {
        let count = mutations.len();
        let added = mutations
            .iter()
            .map(serde_json::to_vec)
            .collect::<std::result::Result<Vec<_>, _>>()?
            .iter()
            .map(Vec::len)
            .sum::<usize>()
            + count.saturating_sub(usize::from(self.mutations.is_empty()));
        if self.mutations.len() + count > self.target || self.bytes + added > MAX_ITEM_COMMAND_BYTES
        {
            require(
                !self.mutations.is_empty(),
                "one source row exceeds the command budget; input is not splittable",
            )?;
            return Ok(false);
        }
        self.bytes += added;
        self.mutations.extend(mutations);
        Ok(true)
    }

    pub async fn apply(&self, store: &Store) -> Result<(ItemMutationResult, f64)> {
        require(
            !self.mutations.is_empty()
                && self.mutations.len() <= MAX_ITEM_MUTATIONS
                && self.bytes <= MAX_ITEM_COMMAND_BYTES
                && self.bytes == self.payload()?.len(),
            "invalid complete command budget",
        )?;
        let before = Instant::now();
        // Storage still enforces native shard/assembly limits. Capacity is an error,
        // never a retry with a different payload under an already used command ID.
        let result = store
            .item_mutate(
                &space(),
                &self.command,
                self.expected.as_deref(),
                &self.mutations,
            )
            .await?;
        let elapsed = millis(before);
        require(
            result.receipt.durable && result.receipt.applied,
            "command was not durably applied",
        )?;
        Ok((result, elapsed))
    }
}

#[derive(Default, Serialize)]
pub(super) struct Interval {
    pub phase: String,
    pub ordinal_start: u64,
    pub ordinal_end: u64,
    batches: u64,
    duplicate_batches: u64,
    effective_mutations: u64,
    submitted_mutations: u64,
    command_bytes: u64,
    max_mutations: usize,
    max_command_bytes: usize,
    active_items_after: Option<u64>,
    active_edges_after: Option<u64>,
    apply_ms: f64,
    effective_apply_ms: f64,
    wall_ms: f64,
}

impl Interval {
    pub fn new(phase: &str, ordinal_start: u64) -> Self {
        Self {
            phase: phase.into(),
            ordinal_start,
            ..Self::default()
        }
    }

    pub fn record(
        &mut self,
        batch: &Batch,
        result: &ItemMutationResult,
        apply_ms: f64,
        wall_ms: f64,
    ) {
        self.batches += 1;
        self.submitted_mutations += batch.mutations.len() as u64;
        self.command_bytes += batch.bytes as u64;
        self.max_mutations = self.max_mutations.max(batch.mutations.len());
        self.max_command_bytes = self.max_command_bytes.max(batch.bytes);
        self.active_items_after = Some(result.state.item_count);
        self.active_edges_after = Some(result.state.edge_count);
        self.apply_ms += apply_ms;
        self.wall_ms += wall_ms;
        if result.receipt.duplicate {
            self.duplicate_batches += 1;
        } else {
            self.effective_mutations += batch.mutations.len() as u64;
            self.effective_apply_ms += apply_ms;
        }
    }

    pub fn report(&self) -> Value {
        let mut value = serde_json::to_value(self).expect("finite durations and counts");
        let obj = value.as_object_mut().unwrap();
        let divide = |n: f64, d: f64| if d > 0.0 { Some(n / d) } else { None };
        obj.insert(
            "mean_mutations".into(),
            json!(divide(self.submitted_mutations as f64, self.batches as f64)),
        );
        obj.insert(
            "mean_command_bytes".into(),
            json!(divide(self.command_bytes as f64, self.batches as f64)),
        );
        obj.insert(
            "effective_mutations_per_apply_second".into(),
            json!(divide(
                self.effective_mutations as f64 * 1000.0,
                self.effective_apply_ms
            )),
        );
        obj.insert(
            "effective_mutations_per_wall_second".into(),
            json!(divide(
                self.effective_mutations as f64 * 1000.0,
                self.wall_ms
            )),
        );
        value
    }
}

impl Fixture {
    pub fn open(options: &Options) -> Result<Self> {
        let path = options.root.join("fixture.json");
        let fingerprint = blake3::hash(&serde_json::to_vec(&(
            MANIFEST_FORMAT,
            INPUT_VERSION,
            options.count,
            &options.seed,
            FOLDERS,
            CHAIN_END,
            AUTHORS,
            TAGS,
            schema_groups()?,
        ))?)
        .to_hex()
        .to_string();
        let manifest: Manifest = if path.exists() {
            let raw: Value = serde_json::from_reader(File::open(&path)?)?;
            require(
                raw["format"].as_u64() == Some(MANIFEST_FORMAT.into()),
                "old fixture format rejected; use a new directory",
            )?;
            serde_json::from_value(raw)?
        } else {
            require(options.phase == "seed", "seed this fixture first")?;
            std::fs::create_dir(&options.root)?;
            let manifest = Manifest {
                format: MANIFEST_FORMAT,
                input_version: INPUT_VERSION.into(),
                input_fingerprint: fingerprint.clone(),
                count: options.count,
                seed: options.seed.clone(),
                batch_size: options.batch,
                schema_ids: BTreeMap::new(),
                scope_items: BTreeMap::new(),
                scope_edges: BTreeMap::new(),
                scope_finalized: false,
                items_through: 0,
                edges_through: 0,
                complete: false,
                identity_blake3: None,
            };
            let file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&path)?;
            serde_json::to_writer(&file, &manifest)?;
            file.sync_all()?;
            File::open(&options.root)?.sync_all()?;
            manifest
        };
        require(
            manifest.format == MANIFEST_FORMAT
                && manifest.input_version == INPUT_VERSION
                && manifest.input_fingerprint == fingerprint
                && manifest.count == options.count
                && manifest.seed == options.seed
                && manifest.batch_size == options.batch,
            "fixture input/configuration differs; use the original input to resume",
        )?;
        require(
            options.phase == "seed" || manifest.complete,
            "fixture seed is incomplete",
        )?;
        require(
            manifest.items_through <= manifest.count
                && manifest.edges_through <= manifest.count
                && (manifest.edges_through == 0 || manifest.items_through == manifest.count),
            "invalid fixture progress",
        )?;
        let mut map_options = OpenOptions::new();
        map_options.read(true);
        if options.phase == "seed" {
            map_options.write(true).create(true);
        }
        let map = map_options.open(options.root.join("identities.bin"))?;
        require(
            map.metadata()?.len() >= manifest.items_through * 36,
            "identity map lost a committed prefix",
        )?;
        if manifest.complete {
            require(
                manifest.items_through == manifest.count
                    && manifest.edges_through == manifest.count
                    && map.metadata()?.len() == manifest.count * 36
                    && manifest.identity_blake3.is_some()
                    && manifest.scope_finalized,
                "invalid complete fixture",
            )?;
        }
        let fixture = Self {
            manifest,
            root: options.root.clone(),
            map: Some(map),
            growth: None,
            growth_disk_sha256: None,
            growth_attempt_id: None,
            growth_initial_extra_edges: None,
            transfer_origin: None,
            successor: None,
        };
        if fixture.manifest.complete {
            require(
                fixture.identity_hash()? == *fixture.manifest.identity_blake3.as_ref().unwrap(),
                "identity map fingerprint differs",
            )?;
        }
        Ok(fixture)
    }

    pub fn database_path(&self) -> PathBuf {
        if let Some(path) = super::successor::isolated_database(self) {
            return path.to_path_buf();
        }
        self.transfer_origin
            .as_ref()
            .and_then(|origin| origin.transfer.as_ref())
            .map_or_else(
                || self.root.join("graph.sqlite3"),
                |transfer| transfer.database.clone(),
            )
    }

    pub fn database_url(&self) -> String {
        format!("sqlite://{}", self.database_path().display())
    }

    pub fn lock_growth(&self) -> Result<()> {
        self.map
            .as_ref()
            .ok_or("identity map closed")?
            .try_lock()
            .map_err(|error| std::io::Error::other(error.to_string()))?;
        Ok(())
    }

    pub fn salt(&self) -> u64 {
        salt(&self.manifest.seed)
    }
    pub fn root(&self) -> &std::path::Path {
        &self.root
    }

    pub fn id(&mut self, index: u64) -> Result<String> {
        require(
            index < self.manifest.items_through,
            "identity mapping outside committed prefix",
        )?;
        let map = self.map.as_mut().ok_or("identity map closed")?;
        map.seek(SeekFrom::Start(index * 36))?;
        let mut bytes = [0; 36];
        map.read_exact(&mut bytes)?;
        let id = String::from_utf8(bytes.to_vec())?;
        require(
            uuid::Uuid::parse_str(&id)?.hyphenated().to_string() == id,
            "noncanonical map UUID",
        )?;
        Ok(id)
    }

    /// Sequential source-map access for the oracle; it does not inspect a database.
    pub fn identities(&self) -> Result<impl Iterator<Item = Result<(u64, String)>> + use<>> {
        let mut reader = BufReader::new(File::open(self.root.join("identities.bin"))?);
        let count = self.manifest.count;
        Ok((0..count).map(move |index| {
            let mut bytes = [0; 36];
            reader.read_exact(&mut bytes)?;
            let id = String::from_utf8(bytes.to_vec())?;
            require(
                uuid::Uuid::parse_str(&id)?.hyphenated().to_string() == id,
                "noncanonical map UUID",
            )?;
            Ok((index, id))
        }))
    }

    pub fn identity_hash(&self) -> Result<String> {
        let mut file = BufReader::new(File::open(self.root.join("identities.bin"))?);
        let mut digest = blake3::Hasher::new();
        let mut buffer = [0; 65536];
        loop {
            let n = file.read(&mut buffer)?;
            if n == 0 {
                break;
            }
            digest.update(&buffer[..n]);
        }
        Ok(digest.finalize().to_hex().to_string())
    }

    fn save(&self) -> Result<()> {
        let temporary = self.root.join("fixture.next.json");
        let file = File::create(&temporary)?;
        serde_json::to_writer(&file, &self.manifest)?;
        file.sync_all()?;
        std::fs::rename(temporary, self.root.join("fixture.json"))?;
        File::open(&self.root)?.sync_all()?;
        Ok(())
    }

    pub fn work_count(&self) -> u64 {
        self.manifest.count - WORK_START
    }

    pub fn base_edge_count(&self) -> u64 {
        let salt = self.salt();
        (0..self.manifest.count)
            .map(|index| {
                let directory = directory_parents(index).len() as u64;
                if index < WORK_START {
                    directory
                } else {
                    let work = index - WORK_START;
                    directory + authors(work, salt).len() as u64 + tags(work, salt).len() as u64
                }
            })
            .sum::<u64>()
            + 3
    }

    pub fn edge_count(&self) -> u64 {
        self.growth.as_ref().map_or_else(
            || self.base_edge_count(),
            |g| g.formula.base_edges + g.committed_extra_edges,
        )
    }

    pub fn growth_projection(&self) -> Option<Value> {
        self.growth.as_ref().map(super::grow::Growth::projection)
    }

    pub fn type_memberships(&self) -> u64 {
        let salt = self.salt();
        let item_types = (0..self.manifest.count)
            .map(|index| types(index).len() as u64)
            .sum::<u64>();
        let assertions = (0..self.work_count())
            .map(|work| (authors(work, salt).len() + tags(work, salt).len()) as u64)
            .sum::<u64>();
        // Tombstones retain their owner-scoped type projections.
        item_types
            + assertions
            + self.manifest.schema_ids.len() as u64
            + types(0).len() as u64
            + self.growth.as_ref().map_or(0, |g| g.committed_extra_edges)
    }

    pub fn expected(&self) -> Value {
        self.expected_edges(self.edge_count())
    }

    pub fn expected_base(&self) -> Value {
        self.expected_edges(self.base_edge_count())
    }

    fn expected_edges(&self, edges: u64) -> Value {
        json!({"active_business_items": self.manifest.count, "schema_items": self.manifest.schema_ids.len(),
            "active_items": self.manifest.count + self.manifest.schema_ids.len() as u64, "active_edges": edges,
            "folders": FOLDERS + 1, "authors": AUTHORS, "tags": TAGS, "works": self.work_count(),
            "chain_hops": CHAIN_END, "loro_text_properties_at_seed": self.work_count().div_ceil(100),
            "scope_witnesses": {"deleted_items": 1, "deleted_edges": 1,
                "alive_edges_to_deleted_endpoints": 2, "wrong_relation_bridges": 1,
                "physical_item_records": self.manifest.count + self.manifest.schema_ids.len() as u64 + 1,
                "physical_edge_records": edges + 1},
            "mapping_bytes": self.manifest.count * 36, "content_kind": "metadata", "cas_bytes": 0,
            "query_contract": "One SQL scope + Item filters + real authored/tagged All/None evidence + order/cursor; no tag_ordinals proxy",
            "source_geometry": "96-hop chain and back-edge 96->48; root->large->94 wide folders; small sparse subtree; parallel and multiple-parent edges; nonmatching folder intermediates",
            "source_distribution": "hot/sparse authors; tag 0 all works, tag 1 three quarters, tag 2 exclusions, 253 sparse tags; deliberate same-edge role/source/confirmed counterexamples",
            "time_contract": "epoch-ms i64, ties, signed extremes, >2^53 exact values, multi-value minimum, missing/null/string/u64::MAX last"})
    }

    pub async fn state(&self, store: &Store) -> Result<ItemSpaceState> {
        let state = store.item_state(&space()).await?;
        require(
            self.manifest.schema_ids.len() == schema_groups()?.len()
                && self.manifest.scope_finalized
                && self.manifest.scope_items.len() == 1
                && self.manifest.scope_edges.len() == 4
                && state.item_count == self.manifest.count + self.manifest.schema_ids.len() as u64
                && state.edge_count == self.edge_count()
                && state.pending == 0,
            "persisted active counts or pending operations differ",
        )?;
        Ok(state)
    }

    pub fn link(
        &mut self,
        name: String,
        parent: u64,
        child: u64,
        relation: &str,
        props: ItemProperties,
    ) -> Result<ItemMutation> {
        Ok(ItemMutation::Link {
            temp_id: name.clone(),
            parent: ItemRef::Id(self.id(parent)?),
            child: ItemRef::Id(self.id(child)?),
            relation: relation.into(),
            types: if relation == DIRECTORY_RELATION {
                vec![]
            } else {
                vec![ASSERTION.into()]
            },
            name: if relation == DIRECTORY_RELATION {
                name
            } else {
                String::new()
            },
            properties: props,
            order: ItemOrderTarget::End,
        })
    }

    fn edges(&mut self, index: u64) -> Result<Vec<ItemMutation>> {
        let mut result = Vec::new();
        for (slot, parent) in directory_parents(index).into_iter().enumerate() {
            result.push(self.link(
                format!("directory-{index}-{slot}"),
                parent,
                index,
                DIRECTORY_RELATION,
                ItemProperties::new(),
            )?);
        }
        if index >= WORK_START {
            let work = index - WORK_START;
            for (slot, fact) in authors(work, self.salt()).into_iter().enumerate() {
                result.push(
                    self.link(
                        format!("author-{work}-{slot}"),
                        AUTHOR_START + fact.author,
                        index,
                        AUTHORED,
                        [
                            ("role".into(), json!(fact.role)),
                            ("source".into(), json!(fact.source)),
                            ("confirmed".into(), json!(fact.confirmed)),
                        ]
                        .into(),
                    )?,
                );
            }
            for (slot, tag) in tags(work, self.salt()).into_iter().enumerate() {
                result.push(
                    self.link(
                        format!("tag-{work}-{slot}"),
                        index,
                        TAG_START + tag,
                        TAGGED,
                        [
                            ("source".into(), json!("primary")),
                            ("confirmed".into(), json!(true)),
                        ]
                        .into(),
                    )?,
                );
            }
        }
        Ok(result)
    }

    async fn seed_scope_witnesses(&mut self, store: &Store) -> Result<Value> {
        let mut interval = Interval {
            phase: "scope_witnesses".into(),
            ..Interval::default()
        };
        if self.manifest.scope_items.is_empty() {
            let started = Instant::now();
            let root = self.id(SCOPE_ROOT)?;
            let mut batch = Batch::new("scope-create", 0, self.manifest.batch_size)?;
            let mut mutations = vec![ItemMutation::Create {
                temp_id: DELETED_BRIDGE.into(),
                kind: ItemContentKind::Metadata,
                types: types(0),
                title: "Deleted scope bridge".into(),
                properties: ItemProperties::new(),
                file: None,
            }];
            for (name, parent, child, relation) in [
                (
                    "scope-wrong-relation",
                    ItemRef::Id(root.clone()),
                    ItemRef::Id(self.id(WIDE_START)?),
                    WRONG_RELATION,
                ),
                (
                    "scope-deleted-node-in",
                    ItemRef::Id(root.clone()),
                    ItemRef::Temp(DELETED_BRIDGE.into()),
                    DIRECTORY_RELATION,
                ),
                (
                    "scope-deleted-node-out",
                    ItemRef::Temp(DELETED_BRIDGE.into()),
                    ItemRef::Id(self.id(WORK_START + 2)?),
                    DIRECTORY_RELATION,
                ),
                (
                    DELETED_EDGE,
                    ItemRef::Id(root),
                    ItemRef::Id(self.id(WORK_START + 3)?),
                    DIRECTORY_RELATION,
                ),
            ] {
                mutations.push(ItemMutation::Link {
                    temp_id: name.into(),
                    parent,
                    child,
                    relation: relation.into(),
                    types: vec![],
                    name: name.into(),
                    properties: ItemProperties::new(),
                    order: ItemOrderTarget::End,
                });
            }
            require(
                batch.push(mutations)?,
                "scope witnesses exceed command capacity",
            )?;
            let (result, elapsed) = batch.apply(store).await?;
            require(
                result.created_items.len() == 1 && result.created_edges.len() == 4,
                "scope witness receipt differs",
            )?;
            self.manifest.scope_items = result.created_items.clone();
            self.manifest.scope_edges = result.created_edges.clone();
            self.save()?;
            interval.record(&batch, &result, elapsed, millis(started));
        }
        if !self.manifest.scope_finalized {
            let started = Instant::now();
            let node = self
                .manifest
                .scope_items
                .get(DELETED_BRIDGE)
                .ok_or("deleted bridge identity missing")?
                .clone();
            let edge = self
                .manifest
                .scope_edges
                .get(DELETED_EDGE)
                .ok_or("deleted edge identity missing")?
                .clone();
            let mut batch = Batch::new("scope-delete", 0, self.manifest.batch_size)?;
            require(
                batch.push(vec![
                    ItemMutation::Delete {
                        item: ItemRef::Id(node),
                    },
                    ItemMutation::Unlink { edge_id: edge },
                ])?,
                "scope deletions exceed command capacity",
            )?;
            let (result, elapsed) = batch.apply(store).await?;
            self.manifest.scope_finalized = true;
            self.save()?;
            interval.record(&batch, &result, elapsed, millis(started));
        }
        Ok(interval.report())
    }

    pub async fn seed(&mut self, store: &Store) -> Result<Value> {
        let started = Instant::now();
        let initial_items = self.manifest.items_through;
        let initial_edges = self.manifest.edges_through;
        let mut intervals = Vec::new();
        let groups = schema_groups()?;
        let mut schema = Interval {
            phase: "schema".into(),
            ordinal_end: groups.len() as u64,
            ..Interval::default()
        };
        while self.manifest.schema_ids.len() < groups.len() {
            let before = Instant::now();
            let start = self.manifest.schema_ids.len();
            let mut end = start;
            let mut batch = Batch::new("schema", start as u64, self.manifest.batch_size)?;
            while end < groups.len() && batch.push(groups[end].clone())? {
                end += 1;
            }
            let (result, elapsed) = batch.apply(store).await?;
            require(
                result.created_items.len() == end - start,
                "schema receipt count differs",
            )?;
            self.manifest
                .schema_ids
                .extend(result.created_items.clone());
            self.save()?;
            schema.record(&batch, &result, elapsed, millis(before));
        }
        intervals.push(schema.report());
        // A source row is an independent ordinal. The fixed 128-row source pages
        // do not flush commands: the command budget and fixed decile barriers do.
        for phase in ["items", "edges"] {
            for decile in 0..10u64 {
                let lower = self.manifest.count * decile / 10;
                let upper = self.manifest.count * (decile + 1) / 10;
                let mut interval = Interval {
                    phase: phase.into(),
                    ordinal_start: lower,
                    ordinal_end: upper,
                    ..Interval::default()
                };
                loop {
                    let start = if phase == "items" {
                        self.manifest.items_through
                    } else {
                        self.manifest.edges_through
                    };
                    if start >= upper {
                        break;
                    }
                    let before = Instant::now();
                    let mut end = start;
                    let mut batch = Batch::new(phase, start, self.manifest.batch_size)?;
                    while end < upper {
                        let source_page_end = ((end / 128 + 1) * 128).min(upper);
                        let mut full = false;
                        while end < source_page_end {
                            let row = if phase == "items" {
                                create(end, &self.manifest.seed)
                            } else {
                                self.edges(end)?
                            };
                            if !row.is_empty() && !batch.push(row)? {
                                full = true;
                                break;
                            }
                            end += 1;
                        }
                        if full {
                            break;
                        }
                    }
                    require(end > start, "source ordinal did not advance")?;
                    if batch.mutations.is_empty() {
                        self.manifest.edges_through = end;
                        self.save()?;
                        interval.wall_ms += millis(before);
                        continue;
                    }
                    let (result, elapsed) = batch.apply(store).await?;
                    if phase == "items" {
                        require(
                            result.created_items.len() == (end - start) as usize,
                            "item receipt count differs",
                        )?;
                        let map = self.map.as_mut().ok_or("identity map closed")?;
                        map.seek(SeekFrom::Start(start * 36))?;
                        for index in start..end {
                            let id = result
                                .created_items
                                .get(&temp_id(index))
                                .ok_or("receipt missing item identity")?;
                            require(id.len() == 36, "noncanonical item UUID")?;
                            map.write_all(id.as_bytes())?;
                        }
                        map.sync_data()?;
                        self.manifest.items_through = end;
                    } else {
                        require(
                            result.created_edges.len() == batch.mutations.len(),
                            "edge receipt count differs",
                        )?;
                        self.manifest.edges_through = end;
                    }
                    self.save()?;
                    interval.record(&batch, &result, elapsed, millis(before));
                }
                intervals.push(interval.report());
            }
        }
        intervals.push(self.seed_scope_witnesses(store).await?);
        let state = self.state(store).await?;
        self.manifest.identity_blake3 = Some(self.identity_hash()?);
        self.manifest.complete = true;
        self.save()?;
        let new_batches: u64 = intervals
            .iter()
            .map(|v| v["batches"].as_u64().unwrap() - v["duplicate_batches"].as_u64().unwrap())
            .sum();
        let duplicate_batches: u64 = intervals
            .iter()
            .map(|v| v["duplicate_batches"].as_u64().unwrap())
            .sum();
        let mutation_ms: f64 = intervals
            .iter()
            .map(|v| v["apply_ms"].as_f64().unwrap())
            .sum();
        Ok(
            json!({"expected": self.expected(), "state": state, "new_batches": new_batches, "duplicate_batches": duplicate_batches,
            "mutations_ms": mutation_ms, "seed_wall_ms": millis(started), "write_intervals": intervals,
            "initial_progress": {"items": initial_items, "edges": initial_edges},
            "continuous_fresh": initial_items == 0 && initial_edges == 0 && duplicate_batches == 0,
            "batch_contract": {"target_actual_mutations": self.manifest.batch_size, "max_actual_mutations": MAX_ITEM_MUTATIONS,
                "max_complete_command_bytes": MAX_ITEM_COMMAND_BYTES, "source_page_ordinals": 128,
                "max_manifest_parts": MAX_ITEM_MANIFEST_PARTS, "max_candidate_bytes": MAX_ITEM_CANDIDATE_BYTES, "max_shard_bytes": MAX_ITEM_SHARD_BYTES, "max_assembly_bytes": MAX_ITEM_ASSEMBLY_BYTES},
            "interval_contract": "Fixed deciles separately for entity growth and relationship growth, including early 0-10%, middle 40-60%, late 90-100%. Counts/bytes are actual command payloads. Effective rates exclude duplicate mutations; apply-rate also excludes duplicate apply time; wall-rate includes source construction, map/progress fsync. Missing resumed windows remain zero, never reconstructed as fresh measurements.",
            "resume": "Deterministic versioned command payload/boundaries, durable receipt, fsynced ordinal UUID map, atomic progress; storage Capacity remains an error, byte-bounded shard admission"}),
        )
    }

    pub fn close(&mut self) -> Result<()> {
        drop(self.map.take());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scope_fixture_revision_rejects_pre_review_manifest_before_database_open() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("old-source");
        std::fs::create_dir(&root).unwrap();
        serde_json::to_writer(
            File::create(root.join("fixture.json")).unwrap(),
            &json!({"format": 3}),
        )
        .unwrap();
        let options = Options {
            phase: "seed".into(),
            root,
            count: 1000,
            seed: "metadata-graph-v2".into(),
            batch: 512,
            samples: 1,
            warmup: 0,
            page_size: 2,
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
        };
        assert!(
            matches!(Fixture::open(&options), Err(error) if error.to_string().contains("old fixture format rejected"))
        );
    }

    #[test]
    fn complete_command_budget_counts_real_mutations_and_utf8_bytes() {
        let mut batch = Batch::new("test", 0, 512).unwrap();
        let mut rows = 0;
        while batch
            .push(create(WORK_START + rows, "metadata-graph-v2"))
            .unwrap()
        {
            rows += 1;
        }
        assert!(rows < 512);
        assert!(batch.mutations.len() <= 512);
        assert_eq!(
            batch.bytes,
            command_bytes(&batch.command, &batch.mutations).unwrap()
        );
        assert!(batch.bytes < MAX_ITEM_COMMAND_BYTES);
    }

    #[test]
    fn byte_limit_flushes_before_mutation_limit_and_single_oversize_fails() {
        let large = ItemMutation::Create {
            temp_id: "large".into(),
            kind: ItemContentKind::Metadata,
            types: vec![],
            title: "作品".into(),
            properties: [("padding".into(), json!("x".repeat(12_000)))].into(),
            file: None,
        };
        let mut batch = Batch::new("bytes", 0, 1024).unwrap();
        let mut rows = 0;
        while batch.push(vec![large.clone()]).unwrap() {
            rows += 1;
        }
        assert!(rows > 1 && rows < 512);
        assert!(batch.bytes <= MAX_ITEM_COMMAND_BYTES);
        assert_eq!(
            batch.bytes,
            command_bytes(&batch.command, &batch.mutations).unwrap()
        );
        let mut empty = Batch::new("oversized", 0, 1024).unwrap();
        let oversized = ItemMutation::Create {
            temp_id: "oversized".into(),
            kind: ItemContentKind::Metadata,
            types: vec![],
            title: String::new(),
            properties: [("padding".into(), json!("x".repeat(MAX_ITEM_COMMAND_BYTES)))].into(),
            file: None,
        };
        assert!(empty.push(vec![oversized]).is_err());
    }
}
