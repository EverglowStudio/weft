use super::{Result, require};
use std::collections::{BTreeMap, BTreeSet};
use weft_core::{client::Client, items::*};

pub(super) const CHILDREN_PER_BATCH: usize = 128;
pub(super) const PAGE_SIZE: u32 = 32;
pub(super) const BODY_BYTES: usize = 64 * 1024;

pub(super) struct Seed {
    pub key: ItemSpaceKey,
    pub root: String,
    pub alternates: [String; 2],
    pub document: Item,
    pub body: ItemBodySnapshot,
    pub file: Item,
    pub state: ItemSpaceState,
    items: BTreeMap<String, ItemSummary>,
    edges: BTreeMap<String, (String, String)>,
}

fn fixture_types(kind: ItemContentKind) -> Vec<String> {
    match kind {
        ItemContentKind::Metadata => vec![DIRECTORY_TYPE.into()],
        ItemContentKind::Text => vec!["weft:document".into()],
        ItemContentKind::Structured => vec!["weft:message".into()],
        ItemContentKind::File => vec!["weft:file".into()],
    }
}

fn create(name: &str, kind: ItemContentKind, file: Option<ItemFile>) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        kind,
        types: fixture_types(kind),
        title: name.into(),
        properties: BTreeMap::new(),
        file,
    }
}

fn link(name: &str, parent: ItemRef, child: ItemRef) -> ItemMutation {
    ItemMutation::Link {
        relation: DIRECTORY_RELATION.into(),
        types: Vec::new(),
        name: name.into(),
        order: ItemOrderTarget::End,
        temp_id: name.into(),
        parent,
        child,
        properties: BTreeMap::new(),
    }
}

pub(super) fn receipt(value: &ItemMutationResult, previous_head: u64) -> Result<()> {
    require(
        value.receipt.durable && value.receipt.applied && !value.receipt.duplicate,
        "mutation did not produce a new durable, applied batch",
    )?;
    require(
        value.state.head == previous_head + 1
            && value.receipt.sequence == value.state.head
            && value.state.pending == 0,
        "mutation head or pending count is incorrect",
    )
}

pub(super) fn body_receipt(value: &ItemBodyMutationResult, previous_head: u64) -> Result<()> {
    require(
        value.receipt.durable
            && value.receipt.applied
            && !value.receipt.duplicate
            && value.receipt.sequence == value.snapshot.state.head
            && value.snapshot.state.head == previous_head + 1
            && value.snapshot.state.pending == 0
            && value.snapshot.state.availability == ItemBodyAvailability::Ready,
        "body mutation was not a fresh durable applied batch",
    )
}

pub(super) fn same_body(actual: &ItemBodySnapshot, expected: &ItemBodySnapshot) -> Result<()> {
    require(
        actual.state.key == expected.state.key
            && actual.text == expected.text
            && actual.state.head == expected.state.head
            && actual.state.applied_version == expected.state.applied_version
            && actual.state.pending == 0
            && actual.state.availability == ItemBodyAvailability::Ready,
        "body contents or causal history differ",
    )
}

pub(super) async fn catch_up_body(
    source: &Client,
    target: &Client,
    expected: &ItemBodySnapshot,
) -> Result<serde_json::Value> {
    let key = &expected.state.key;
    let mut through = 0;
    let mut pages = 0;
    let mut raw_bytes = 0usize;
    let mut seen = BTreeSet::new();
    while through < expected.state.head {
        let page = source
            .item_body_page(PageItemBody {
                key: key.clone(),
                after: through,
                limit: super::RAW_PAGE_BATCHES,
            })
            .await?;
        require(
            page.state == expected.state
                && !page.entries.is_empty()
                && page.entries.len() <= super::RAW_PAGE_BATCHES as usize,
            "invalid stable body page",
        )?;
        let mut entries = Vec::new();
        let mut ids = Vec::new();
        for (index, batch) in page.entries.into_iter().enumerate() {
            require(
                batch.key == *key
                    && batch.schema_version == ITEM_BODY_SCHEMA_VERSION
                    && batch.sequence == through + index as u64 + 1
                    && seen.insert(batch.batch_id.clone()),
                "body page context or sequence differs",
            )?;
            raw_bytes += batch.bytes.len();
            ids.push(batch.batch_id.clone());
            entries.push(ItemBodyImport {
                key: batch.key,
                schema_version: batch.schema_version,
                batch_id: batch.batch_id,
                bytes: batch.bytes,
            });
        }
        require(
            page.through == through + entries.len() as u64 && page.through <= expected.state.head,
            "invalid body source cursor",
        )?;
        let imported = target
            .item_body_import_many(ImportItemBody {
                key: key.clone(),
                entries,
            })
            .await?;
        require(
            imported.state.key == *key
                && imported.state.pending == 0
                && imported.receipts.len() == ids.len(),
            "invalid body import result",
        )?;
        for (receipt, id) in imported.receipts.iter().zip(ids) {
            require(
                receipt.batch_id == id && receipt.durable && receipt.applied && !receipt.duplicate,
                "body import was not durably applied",
            )?;
        }
        through = page.through;
        pages += 1;
    }
    require(
        seen.len() as u64 == expected.state.head,
        "body history omitted batches",
    )?;
    Ok(
        serde_json::json!({"pages": pages, "batches": seen.len(), "raw_bytes": raw_bytes, "through": through}),
    )
}

fn created(map: &BTreeMap<String, String>, name: &str) -> Result<String> {
    map.get(name)
        .cloned()
        .ok_or_else(|| std::io::Error::other("missing created ID").into())
}

pub(super) async fn seed(client: &Client, size: usize) -> Result<Seed> {
    let key = ItemSpaceKey {
        app_id: "item-scale".into(),
        workspace_id: "sample".into(),
    };
    let roots = client
        .item_apply(ApplyItems {
            space: key.clone(),
            command_id: "seed-roots".into(),
            expected_version: Some(vec![]),
            mutations: vec![
                create("wide", ItemContentKind::Metadata, None),
                create("alternate-a", ItemContentKind::Metadata, None),
                create("alternate-b", ItemContentKind::Metadata, None),
                link(
                    "cycle-a-b",
                    ItemRef::Temp("alternate-a".into()),
                    ItemRef::Temp("alternate-b".into()),
                ),
                link(
                    "cycle-b-a",
                    ItemRef::Temp("alternate-b".into()),
                    ItemRef::Temp("alternate-a".into()),
                ),
            ],
        })
        .await?;
    receipt(&roots, 0)?;
    let root = created(&roots.created_items, "wide")?;
    let alternates = [
        created(&roots.created_items, "alternate-a")?,
        created(&roots.created_items, "alternate-b")?,
    ];
    let mut items = BTreeMap::new();
    for (name, id) in &roots.created_items {
        items.insert(
            id.clone(),
            ItemSummary {
                id: id.clone(),
                kind: ItemContentKind::Metadata,
                types: fixture_types(ItemContentKind::Metadata),
                title: name.clone(),
                file: None,
                alive: true,
            },
        );
    }
    let mut edges = BTreeMap::from([
        (
            created(&roots.created_edges, "cycle-a-b")?,
            (alternates[0].clone(), alternates[1].clone()),
        ),
        (
            created(&roots.created_edges, "cycle-b-a")?,
            (alternates[1].clone(), alternates[0].clone()),
        ),
    ]);
    let body = "0123456789abcdef".repeat(BODY_BYTES / 16);
    let file = ItemFile {
        hash: blake3::hash(b"item-scale-description-only")
            .to_hex()
            .to_string(),
        size: 4096,
        media_type: "application/octet-stream".into(),
    };
    let mut special = Vec::new();
    let mut state = roots.state;
    for start in (0..size).step_by(CHILDREN_PER_BATCH) {
        let end = (start + CHILDREN_PER_BATCH).min(size);
        let mut mutations = Vec::with_capacity((end - start) * 2);
        for index in start..end {
            let name = format!("child-{index:05}");
            let (kind, description) = match index {
                0 => (ItemContentKind::Text, None),
                1 => (ItemContentKind::File, Some(file.clone())),
                _ => (ItemContentKind::Metadata, None),
            };
            mutations.push(create(&name, kind, description));
            mutations.push(link(
                &name,
                ItemRef::Id(root.clone()),
                ItemRef::Temp(name.clone()),
            ));
        }
        let value = client
            .item_apply(ApplyItems {
                space: key.clone(),
                command_id: format!("seed-{start}"),
                expected_version: Some(state.applied_version.clone()),
                mutations,
            })
            .await?;
        receipt(&value, state.head)?;
        for index in start..end {
            let name = format!("child-{index:05}");
            let id = created(&value.created_items, &name)?;
            let kind = match index {
                0 => ItemContentKind::Text,
                1 => ItemContentKind::File,
                _ => ItemContentKind::Metadata,
            };
            let summary = ItemSummary {
                id: id.clone(),
                title: name,
                kind,
                types: fixture_types(kind),
                file: (index == 1).then(|| file.clone()),
                alive: true,
            };
            if index < 2 {
                special.push(Item {
                    summary: summary.clone(),
                    properties: BTreeMap::new(),
                    body_ref: (index == 0).then(|| id.clone()),
                });
            }
            edges.insert(
                created(&value.created_edges, &summary.title)?,
                (root.clone(), id.clone()),
            );
            items.insert(id, summary);
        }
        state = value.state;
    }
    let document = special.remove(0);
    let file = special.remove(0);
    let extra = [
        ("document-parent-a", &alternates[0], &document.summary.id),
        ("document-parent-b", &alternates[1], &document.summary.id),
        ("file-parent-a", &alternates[0], &file.summary.id),
    ];
    let value = client
        .item_apply(ApplyItems {
            space: key.clone(),
            command_id: "seed-multiple-parents".into(),
            expected_version: Some(state.applied_version.clone()),
            mutations: extra
                .iter()
                .map(|(name, parent, child)| {
                    link(
                        name,
                        ItemRef::Id((*parent).clone()),
                        ItemRef::Id((*child).clone()),
                    )
                })
                .collect(),
        })
        .await?;
    receipt(&value, state.head)?;
    for (name, parent, child) in extra {
        edges.insert(
            created(&value.created_edges, name)?,
            (parent.clone(), child.clone()),
        );
    }
    let body_key = ItemBodyKey {
        space: key.clone(),
        item_id: document.summary.id.clone(),
    };
    let empty = client.item_body_get(body_key.clone()).await?;
    require(
        empty.state.head == 1
            && empty.text.as_deref() == Some("")
            && empty.state.availability == ItemBodyAvailability::Ready,
        "new document body was not initialized",
    )?;
    let seeded_body = client
        .item_body_edit(EditItemBody {
            key: body_key,
            command_id: "seed-body".into(),
            expected_version: Some(empty.state.applied_version),
            text: body.clone(),
        })
        .await?;
    body_receipt(&seeded_body, empty.state.head)?;
    require(
        seeded_body.snapshot.text.as_deref() == Some(body.as_str()),
        "seed body differs from deterministic fixture",
    )?;
    Ok(Seed {
        key,
        root,
        alternates,
        document,
        body: seeded_body.snapshot,
        file,
        state: value.state,
        items,
        edges,
    })
}

impl Seed {
    pub fn body_key(&self) -> ItemBodyKey {
        ItemBodyKey {
            space: self.key.clone(),
            item_id: self.document.summary.id.clone(),
        }
    }
    pub fn get(&self, id: &str) -> GetItem {
        GetItem {
            space: self.key.clone(),
            item_id: id.into(),
        }
    }
    pub fn list(&self, id: &str, after: String) -> ListItems {
        ListItems {
            space: self.key.clone(),
            item_id: Some(id.into()),
            after,
            limit: PAGE_SIZE,
        }
    }
    pub fn edit(&self, command: &str, version: &ItemVersion, mutation: ItemMutation) -> ApplyItems {
        ApplyItems {
            space: self.key.clone(),
            command_id: command.into(),
            expected_version: Some(version.clone()),
            mutations: vec![mutation],
        }
    }
    pub fn verify_state(&self, state: &ItemSpaceState) -> Result<()> {
        require(
            state.key == self.key
                && state.pending == 0
                && state.item_count == self.items.len() as u64
                && state.edge_count == self.edges.len() as u64,
            "space counts or pending state differ",
        )
    }

    // The fixture has no parallel edges. Check both edge and item uniqueness,
    // without imposing that restriction on the product's graph contract.
    pub fn verify_pages(
        &self,
        pages: &[ItemList],
        anchor: &str,
        parents: bool,
        document: &Item,
    ) -> Result<()> {
        let expected: BTreeSet<_> = self
            .edges
            .iter()
            .filter(|(_, (parent, child))| {
                if parents {
                    child == anchor
                } else {
                    parent == anchor
                }
            })
            .map(|(id, _)| id.clone())
            .collect();
        let mut seen_edges = BTreeSet::new();
        let mut seen_items = BTreeSet::new();
        let mut previous_order = None;
        let mut cursor = "";
        require(
            pages.len() == expected.len().div_ceil(PAGE_SIZE as usize).max(1),
            "wrong keyset page count",
        )?;
        for (index, page) in pages.iter().enumerate() {
            let remaining = expected.len() - seen_edges.len();
            require(
                page.entries.len() == remaining.min(PAGE_SIZE as usize)
                    && page.has_more == (index + 1 < pages.len()),
                "incorrect page size or has_more",
            )?;
            require(
                page.entries.is_empty() || (!page.through.is_empty() && page.through != cursor),
                "cursor did not advance",
            )?;
            cursor = &page.through;
            for entry in &page.entries {
                let edge = entry
                    .edge
                    .as_ref()
                    .ok_or_else(|| std::io::Error::other("missing edge"))?;
                let pair = self
                    .edges
                    .get(&edge.id)
                    .ok_or_else(|| std::io::Error::other("unexpected edge"))?;
                if !parents {
                    uuid::Uuid::parse_str(&edge.id)?;
                    let order = (edge.position.as_str(), edge.id.as_str());
                    require(
                        previous_order.is_none_or(|previous| previous < order),
                        "children are not in fractional position / entry UUID order",
                    )?;
                    previous_order = Some(order);
                }
                let neighbor = if parents { &edge.parent } else { &edge.child };
                require(
                    pair == &(edge.parent.clone(), edge.child.clone())
                        && expected.contains(&edge.id)
                        && edge.alive
                        && edge.visible
                        && edge.properties.is_empty()
                        && neighbor == &entry.item.id,
                    "incorrect edge or neighbor",
                )?;
                let summary = if entry.item.id == document.summary.id {
                    &document.summary
                } else {
                    self.items
                        .get(&entry.item.id)
                        .ok_or_else(|| std::io::Error::other("unexpected item"))?
                };
                require(
                    &entry.item == summary
                        && seen_edges.insert(edge.id.clone())
                        && seen_items.insert(entry.item.id.clone()),
                    "incorrect or repeated item in keyset traversal",
                )?;
            }
        }
        require(seen_edges == expected, "keyset traversal omitted edges")
    }

    pub async fn verify_extra_relations(&self, client: &Client, document: &Item) -> Result<()> {
        for id in [&document.summary.id, &self.file.summary.id] {
            let page = client.item_parents(self.list(id, String::new())).await?;
            self.verify_pages(&[page], id, true, document)?;
        }
        for id in &self.alternates {
            let page = client.item_children(self.list(id, String::new())).await?;
            self.verify_pages(&[page], id, false, document)?;
        }
        require(
            client.item_get(self.get(&self.file.summary.id)).await? == self.file,
            "file descriptor changed",
        )
    }
}

pub(super) async fn all_children(
    client: &Client,
    seed: &Seed,
    size: usize,
) -> Result<Vec<ItemList>> {
    let mut pages = Vec::with_capacity(size.div_ceil(PAGE_SIZE as usize));
    let mut after = String::new();
    loop {
        let page = client
            .item_children(seed.list(&seed.root, after.clone()))
            .await?;
        // Bound a faulty server/cursor without moving full validation into timing.
        require(
            pages.len() < size.div_ceil(PAGE_SIZE as usize) + 1,
            "keyset traversal did not terminate",
        )?;
        require(
            !page.has_more || (!page.entries.is_empty() && page.through != after),
            "keyset cursor stalled",
        )?;
        after = page.through.clone();
        let done = !page.has_more;
        pages.push(page);
        if done {
            return Ok(pages);
        }
    }
}
