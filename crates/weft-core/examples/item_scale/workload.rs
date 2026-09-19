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
    pub file: Item,
    pub state: ItemSpaceState,
    items: BTreeMap<String, ItemSummary>,
    edges: BTreeMap<String, (String, String)>,
}

fn create(
    name: &str,
    kind: ItemKind,
    body: Option<String>,
    file: Option<ItemFile>,
) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        kind,
        title: name.into(),
        properties: BTreeMap::new(),
        body,
        file,
    }
}

fn link(name: &str, parent: ItemRef, child: ItemRef) -> ItemMutation {
    ItemMutation::Link {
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
                create("wide", ItemKind::Folder, None, None),
                create("alternate-a", ItemKind::Folder, None, None),
                create("alternate-b", ItemKind::Folder, None, None),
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
                kind: ItemKind::Folder,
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
            let (kind, text, description) = match index {
                0 => (ItemKind::Document, Some(body.clone()), None),
                1 => (ItemKind::File, None, Some(file.clone())),
                _ => (ItemKind::Folder, None, None),
            };
            mutations.push(create(&name, kind, text, description));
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
            let summary = ItemSummary {
                id: id.clone(),
                title: name,
                kind: match index {
                    0 => ItemKind::Document,
                    1 => ItemKind::File,
                    _ => ItemKind::Folder,
                },
                file: (index == 1).then(|| file.clone()),
                alive: true,
            };
            if index < 2 {
                special.push(Item {
                    summary: summary.clone(),
                    properties: BTreeMap::new(),
                    body: (index == 0).then(|| body.clone()),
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
    Ok(Seed {
        key,
        root,
        alternates,
        document,
        file,
        state: value.state,
        items,
        edges,
    })
}

impl Seed {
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
                    let (counter, peer) = edge.id.split_once('@').ok_or("invalid edge ID")?;
                    let order = (
                        edge.position.as_str(),
                        peer.parse::<u64>()?,
                        counter.parse::<u32>()?,
                    );
                    require(
                        previous_order.is_none_or(|previous| previous < order),
                        "children are not in fractional position / numeric EdgeId order",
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
