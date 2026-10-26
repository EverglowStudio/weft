use super::{Options, Result, millis, require};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::{File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::PathBuf,
    time::Instant,
};
use weft_storage::{Store, items::*};

pub(super) const FOLDERS: u64 = 32;
pub(super) const AUTHORS: u64 = 256;
pub(super) const TAGS: u64 = 256;
pub(super) const AUTHOR_START: u64 = 1 + FOLDERS;
pub(super) const TAG_START: u64 = AUTHOR_START + AUTHORS;
pub(super) const WORK_START: u64 = TAG_START + TAGS;
pub(super) const WORK: &str = "fixture:work";
pub(super) const AUTHOR: &str = "fixture:author";
pub(super) const TAG: &str = "fixture:tag";
pub(super) const AUTHORED: &str = "fixture:authored";
pub(super) const TAGGED: &str = "fixture:tagged";
pub(super) const ASSERTION: &str = "fixture:assertion";
pub(super) const ENTITY: &str = "fixture:entity";

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Manifest {
    pub format: u32,
    pub count: u64,
    pub seed: String,
    pub batch_size: usize,
    pub schema_ids: BTreeMap<String, String>,
    pub items_through: u64,
    pub edges_through: u64,
    pub complete: bool,
}

pub(super) struct Fixture {
    pub manifest: Manifest,
    root: PathBuf,
    map: Option<File>,
}

pub(super) fn space() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "metadata-scale".into(),
        workspace_id: "single-library".into(),
    }
}

pub(super) fn types(index: u64) -> Vec<String> {
    let mut result = if index < AUTHOR_START {
        vec![DIRECTORY_TYPE.into(), "fixture:folder".into()]
    } else if index < TAG_START {
        vec![AUTHOR.into()]
    } else if index < WORK_START {
        vec![TAG.into()]
    } else {
        vec![
            WORK.into(),
            format!("fixture:media-{}", (index - WORK_START) % 3),
        ]
    };
    result.push(ENTITY.into());
    result.sort();
    result
}

pub(super) fn tags(work: u64) -> [u64; 2] {
    [work % 128, 128 + work / AUTHORS % 128]
}

pub(super) fn title(index: u64) -> String {
    format!("fixture-{index:09}")
}

pub(super) fn ordinal(summary: &ItemSummary) -> Result<u64> {
    let index = summary
        .title
        .strip_prefix("fixture-")
        .ok_or("unexpected synthetic title")?
        .parse()?;
    require(
        summary.alive && summary.kind == ItemContentKind::Metadata && summary.types == types(index),
        "unexpected item content/type/alive projection",
    )?;
    Ok(index)
}

fn properties(index: u64, seed: &str) -> ItemProperties {
    let mut props = BTreeMap::from([
        ("ordinal".into(), json!(index)),
        ("fixture_seed".into(), json!(seed)),
    ]);
    if index >= WORK_START {
        let work = index - WORK_START;
        props.extend(BTreeMap::from([
            ("rating".into(), json!(work % 101)),
            ("published".into(), json!(1_700_000_000u64 + work)),
            ("featured".into(), json!(work.is_multiple_of(7))),
            ("author_ordinal".into(), json!(work % AUTHORS)),
            ("tag_ordinals".into(), json!(tags(work))),
            ("nested".into(), json!({"rank": work % 13, "counter": 0, "labels": ["seed", format!("bucket-{}", work % 17)]})),
        ]));
    }
    props
}

fn create(index: u64, seed: &str) -> Vec<ItemMutation> {
    let temp_id = title(index);
    let mut mutations = vec![ItemMutation::Create {
        temp_id: temp_id.clone(),
        kind: ItemContentKind::Metadata,
        types: types(index),
        title: temp_id.clone(),
        properties: properties(index, seed),
        file: None,
    }];
    // Exercise actual LoroText in addition to the recursive Map/List initializer.
    if index >= WORK_START && (index - WORK_START).is_multiple_of(100) {
        mutations.push(ItemMutation::EditProperties {
            item: ItemRef::Temp(temp_id),
            mutations: vec![ItemPropertyMutation::MapSet {
                path: vec![ItemPropertyPathSegment::Key("nested".into())],
                key: "note".into(),
                value: ItemPropertyValue::Text("seed".into()),
            }],
        });
    }
    mutations
}

fn schema_mutations() -> Result<Vec<ItemMutation>> {
    let mut definitions = Vec::new();
    for name in [AUTHOR, WORK, TAG, ASSERTION] {
        definitions.push((
            TYPE_SCHEMA_TYPE,
            name,
            serde_json::to_value(ItemTypeDefinition { name: name.into() })?,
        ));
    }
    for (name, cardinality) in [
        ("ordinal", ItemSchemaCardinality::One),
        ("rating", ItemSchemaCardinality::One),
        ("published", ItemSchemaCardinality::One),
        ("tag_ordinals", ItemSchemaCardinality::Many),
    ] {
        definitions.push((
            PROPERTY_SCHEMA_TYPE,
            name,
            serde_json::to_value(ItemPropertyDefinition {
                name: name.into(),
                value_type: ItemSchemaValueType::Unsigned,
                cardinality,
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
    let mut mutations = Vec::new();
    for (kind, name, definition) in definitions {
        let temp = format!("schema-{kind}-{name}");
        mutations.push(ItemMutation::Create {
            temp_id: temp.clone(),
            kind: ItemContentKind::Metadata,
            types: vec![kind.into()],
            title: format!("Fixture schema {name}"),
            properties: BTreeMap::from([(SCHEMA_DEFINITION_PROPERTY.into(), definition.clone())]),
            file: None,
        });
        mutations.push(ItemMutation::EditProperties {
            item: ItemRef::Temp(temp),
            mutations: vec![ItemPropertyMutation::MapSet {
                path: vec![],
                key: SCHEMA_DEFINITION_PROPERTY.into(),
                value: ItemPropertyValue::Atomic(definition),
            }],
        });
    }
    Ok(mutations)
}

impl Fixture {
    pub fn open(options: &Options) -> Result<Self> {
        let path = options.root.join("fixture.json");
        let manifest: Manifest = if path.exists() {
            serde_json::from_reader(File::open(&path)?)?
        } else {
            require(options.phase == "seed", "seed this fixture first")?;
            // Never adopt an existing directory without our exact manifest.
            std::fs::create_dir(&options.root)?;
            let manifest = Manifest {
                format: 2,
                count: options.count,
                seed: options.seed.clone(),
                batch_size: options.batch,
                schema_ids: BTreeMap::new(),
                items_through: 0,
                edges_through: 0,
                complete: false,
            };
            let file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&path)?;
            serde_json::to_writer(&file, &manifest)?;
            file.sync_all()?;
            manifest
        };
        require(
            manifest.format == 2
                && manifest.count == options.count
                && manifest.seed == options.seed
                && manifest.batch_size == options.batch,
            "fixture identity/configuration differs; do not resume with changed input",
        )?;
        require(
            options.phase == "seed" || manifest.complete,
            "fixture seed is incomplete",
        )?;
        require(
            manifest.items_through <= manifest.count && manifest.edges_through <= manifest.count,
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
                map.metadata()?.len() == manifest.count * 36,
                "identity map length differs",
            )?;
        }
        Ok(Self {
            manifest,
            root: options.root.clone(),
            map: Some(map),
        })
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
        uuid::Uuid::parse_str(&id)?;
        Ok(id)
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
    pub fn edge_count(&self) -> u64 {
        FOLDERS + self.work_count() * 4
    }

    pub fn expected(&self) -> Value {
        json!({"active_business_items": self.manifest.count,
            "schema_items": self.manifest.schema_ids.len(),
            "active_items": self.manifest.count + self.manifest.schema_ids.len() as u64, "active_edges": self.edge_count(),
            "folders": FOLDERS + 1, "authors": AUTHORS, "tags": TAGS, "works": self.work_count(),
            "business_item_type_memberships": self.manifest.count + 2 * (FOLDERS + 1) + AUTHORS + TAGS + self.work_count() * 2,
            "edge_type_memberships": self.work_count() * 3,
            "top_level_item_properties_at_seed": WORK_START * 2 + self.work_count() * 8,
            "loro_text_properties_at_seed": self.work_count().div_ceil(100),
            "mapping_bytes": self.manifest.count * 36,
            "content_kind": "metadata", "cas_bytes": 0,
            "schema_contract": "registered author/work/tag/assertion types, unsigned ordinal/rating/published, unsigned-many tag_ordinals, Many authored/tagged with typed endpoints; schema writes and validation included in seed",
            "tag_query_contract": "author relation + indexed tag_ordinals array; real tagged edges are independently audited; this is not an arbitrary graph-join benchmark"})
    }

    pub async fn state(&self, store: &Store) -> Result<ItemSpaceState> {
        let state = store.item_state(&space()).await?;
        require(
            !self.manifest.schema_ids.is_empty()
                && state.item_count == self.manifest.count + self.manifest.schema_ids.len() as u64
                && state.edge_count == self.edge_count()
                && state.pending == 0,
            "persisted active counts or pending operations differ",
        )?;
        Ok(state)
    }

    fn link(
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

    pub async fn seed(&mut self, store: &Store) -> Result<Value> {
        let started = Instant::now();
        let mut mutation_ms = 0.0;
        let mut new_batches = 0;
        let mut duplicate_batches = 0;
        let definitions = schema_mutations()?;
        let schema_count = definitions
            .iter()
            .filter(|mutation| matches!(mutation, ItemMutation::Create { .. }))
            .count();
        if self.manifest.schema_ids.is_empty() {
            let before = Instant::now();
            let result = store
                .item_mutate(&space(), "metadata-v2-schema", None, &definitions)
                .await?;
            mutation_ms += millis(before);
            require(
                result.receipt.durable
                    && result.receipt.applied
                    && result.created_items.len() == schema_count,
                "fixture schema did not durably apply",
            )?;
            if result.receipt.duplicate {
                duplicate_batches += 1;
            } else {
                new_batches += 1;
            }
            self.manifest.schema_ids = result.created_items;
            self.save()?;
        }
        require(
            self.manifest.schema_ids.len() == schema_count,
            "registered fixture schema count changed",
        )?;
        while self.manifest.items_through < self.manifest.count {
            let start = self.manifest.items_through;
            let end = (start + self.manifest.batch_size as u64).min(self.manifest.count);
            let mutations: Vec<_> = (start..end)
                .flat_map(|i| create(i, &self.manifest.seed))
                .collect();
            let before = Instant::now();
            let result = store
                .item_mutate(
                    &space(),
                    &format!("metadata-v1-items-{start}"),
                    None,
                    &mutations,
                )
                .await?;
            mutation_ms += millis(before);
            require(
                result.receipt.durable
                    && result.receipt.applied
                    && result.created_items.len() == (end - start) as usize,
                "item batch did not durably apply",
            )?;
            if result.receipt.duplicate {
                duplicate_batches += 1;
            } else {
                new_batches += 1;
            }
            let map = self.map.as_mut().ok_or("identity map closed")?;
            map.seek(SeekFrom::Start(start * 36))?;
            for index in start..end {
                let id = result
                    .created_items
                    .get(&title(index))
                    .ok_or("creation receipt missing identity")?;
                require(id.len() == 36, "noncanonical item UUID")?;
                map.write_all(id.as_bytes())?;
            }
            map.sync_data()?;
            self.manifest.items_through = end;
            self.save()?;
        }
        while self.manifest.edges_through < self.manifest.count {
            let start = self.manifest.edges_through;
            let end = (start + self.manifest.batch_size as u64).min(self.manifest.count);
            let mut mutations = Vec::new();
            for index in start..end {
                if (1..AUTHOR_START).contains(&index) {
                    mutations.push(self.link(
                        format!("folder-{index}"),
                        0,
                        index,
                        DIRECTORY_RELATION,
                        BTreeMap::new(),
                    )?);
                } else if index >= WORK_START {
                    let work = index - WORK_START;
                    let parent = if work.is_multiple_of(2) {
                        0
                    } else {
                        1 + work / 2 % FOLDERS
                    };
                    mutations.push(self.link(
                        format!("work-{work}"),
                        parent,
                        index,
                        DIRECTORY_RELATION,
                        BTreeMap::new(),
                    )?);
                    mutations.push(self.link(
                        format!("author-{work}"),
                        AUTHOR_START + work % AUTHORS,
                        index,
                        AUTHORED,
                        BTreeMap::from([
                            ("role".into(), json!("creator")),
                            ("source".into(), json!("fixture")),
                            ("confirmed".into(), json!(true)),
                        ]),
                    )?);
                    for (slot, tag) in tags(work).into_iter().enumerate() {
                        mutations.push(self.link(
                            format!("tag-{work}-{slot}"),
                            index,
                            TAG_START + tag,
                            TAGGED,
                            BTreeMap::from([
                                ("source".into(), json!("fixture")),
                                ("confirmed".into(), json!(true)),
                            ]),
                        )?);
                    }
                }
            }
            if !mutations.is_empty() {
                let before = Instant::now();
                let result = store
                    .item_mutate(
                        &space(),
                        &format!("metadata-v1-edges-{start}"),
                        None,
                        &mutations,
                    )
                    .await?;
                mutation_ms += millis(before);
                require(
                    result.receipt.durable
                        && result.receipt.applied
                        && result.created_edges.len() == mutations.len(),
                    "edge batch did not durably apply",
                )?;
                if result.receipt.duplicate {
                    duplicate_batches += 1;
                } else {
                    new_batches += 1;
                }
            }
            self.manifest.edges_through = end;
            self.save()?;
        }
        let state = self.state(store).await?;
        self.manifest.complete = true;
        self.save()?;
        Ok(json!({"expected": self.expected(), "state": state,
            "new_batches": new_batches, "duplicate_batches": duplicate_batches,
            "mutations_ms": mutation_ms, "seed_wall_ms": millis(started),
            "resume": "fixed command payload, durable receipt, fsynced fixed-width UUID map, then atomic progress replacement"}))
    }

    pub fn close(&mut self) -> Result<()> {
        drop(self.map.take());
        Ok(())
    }
}
