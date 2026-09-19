use super::{
    Result,
    backend::{self, Client, NodeSpec, Space},
    protocol::{self, Case},
    require,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{fs, io::Read, path::Path};

#[derive(Serialize, Deserialize)]
pub struct Fixture {
    pub case_name: String,
    pub space: Space,
    pub root: String,
    pub body_ids: Vec<String>,
    pub last_edge: String,
    pub penultimate_edge: String,
    pub initial_directory_digest: String,
}

#[derive(Serialize, Deserialize)]
pub struct Prepared {
    pub protocol: String,
    pub adapter: String,
    pub fixture: Fixture,
    pub source_db_bytes: u64,
    pub source_db_blake3: String,
}

impl Fixture {
    pub fn case(&self) -> Result<Case> {
        protocol::case(&self.case_name)
    }
    pub fn active(&self) -> &[String] {
        &self.body_ids[..protocol::ACTIVE]
    }
}

pub fn text(case: Case, body: usize, edits: usize) -> String {
    let mut bytes: Vec<_> = (0..case.body_bytes)
        .map(|i| b'a' + ((i * 17 + body * 7) % 26) as u8)
        .collect();
    // The fixed protocol never edits more bytes than the shortest body's size.
    assert!(edits < bytes.len());
    for byte in bytes.iter_mut().rev().take(edits) {
        *byte = b'#';
    }
    String::from_utf8(bytes).expect("fixture uses ASCII only")
}

pub fn request(
    fixture: &Fixture,
    body: usize,
    edits: usize,
    phase: &str,
    ordinal: usize,
) -> Result<backend::BodyEdit> {
    Ok(backend::prepare_edit(
        &fixture.space,
        &fixture.body_ids[body],
        format!("body-{body:03}-{phase}-{ordinal:03}"),
        text(fixture.case()?, body, edits),
    ))
}

pub async fn seed_organization(client: &Client, case: Case) -> Result<Fixture> {
    let space = Space {
        app_id: "item-body-scale".into(),
        workspace_id: "sample".into(),
    };
    let root = backend::create(
        client,
        &space,
        None,
        &[NodeSpec {
            name: "root".into(),
            document: false,
        }],
        "seed-root".into(),
    )
    .await?;
    let root = root.nodes.get("root").ok_or("missing root ID")?.clone();
    let mut fixture = Fixture {
        case_name: case.name.into(),
        space,
        root,
        body_ids: Vec::with_capacity(case.bodies),
        last_edge: String::new(),
        penultimate_edge: String::new(),
        initial_directory_digest: String::new(),
    };
    for start in (0..case.nodes - 1).step_by(protocol::CREATE_BATCH) {
        let end = (start + protocol::CREATE_BATCH).min(case.nodes - 1);
        let nodes: Vec<_> = (start..end)
            .map(|index| NodeSpec {
                name: format!("node-{index:05}"),
                document: index < case.bodies,
            })
            .collect();
        let created = backend::create(
            client,
            &fixture.space,
            Some(&fixture.root),
            &nodes,
            format!("seed-nodes-{start:05}"),
        )
        .await?;
        for (index, node) in (start..end).zip(nodes) {
            let id = created.nodes.get(&node.name).ok_or("missing child ID")?;
            let edge = created.edges.get(&node.name).ok_or("missing child edge")?;
            if index < case.bodies {
                fixture.body_ids.push(id.clone());
            }
            if index == case.nodes - 2 {
                fixture.last_edge = edge.clone();
            }
            if index == case.nodes - 3 {
                fixture.penultimate_edge = edge.clone();
            }
        }
    }
    require(fixture.body_ids.len() == case.bodies, "wrong body ID count")?;
    Ok(fixture)
}

pub async fn seed_bodies(client: &Client, fixture: &Fixture) -> Result<()> {
    let case = fixture.case()?;
    for body in 0..case.bodies {
        backend::edit(client, request(fixture, body, 0, "seed-initial", 0)?).await?;
        for index in 0..case.history {
            backend::edit(
                client,
                request(fixture, body, index + 1, "seed-history", index)?,
            )
            .await?;
        }
        // Prepare runs in a separate process. Only this body's expected text is retained.
        require(
            backend::body_get(client, &fixture.space, &fixture.body_ids[body]).await?
                == text(case, body, case.history),
            "seed body differs",
        )?;
    }
    Ok(())
}

pub async fn verify_active(client: &Client, fixture: &Fixture, edits: &[usize]) -> Result<()> {
    let case = fixture.case()?;
    for (body, id) in fixture.active().iter().enumerate() {
        require(
            backend::body_get(client, &fixture.space, id).await? == text(case, body, edits[body]),
            "active body text differs",
        )?;
    }
    Ok(())
}

pub async fn series(
    client: &Client,
    fixture: &Fixture,
    body: usize,
    start: usize,
    count: usize,
    phase: &str,
) -> Result<usize> {
    for ordinal in 0..count {
        backend::edit(
            client,
            request(fixture, body, start + ordinal + 1, phase, ordinal)?,
        )
        .await?;
    }
    Ok(start + count)
}

fn ordered_index(rank: usize, nodes: usize, reorders: usize) -> usize {
    match (reorders, rank) {
        (0, _) => rank,
        (1, 0) => nodes - 2,
        (1, _) => rank - 1,
        (2, 0) => nodes - 3,
        (2, 1) => nodes - 2,
        (2, _) => rank - 2,
        _ => unreachable!("protocol has at most two reorders"),
    }
}

pub async fn directory(client: &Client, fixture: &Fixture, reorders: usize) -> Result<Value> {
    let case = fixture.case()?;
    backend::verify_counts(client, &fixture.space, case.nodes).await?;
    let mut after = String::new();
    let mut count = 0usize;
    let mut pages = 0;
    let mut digest = blake3::Hasher::new();
    let mut previous = None;
    loop {
        let page = backend::children(client, &fixture.space, &fixture.root, after.clone()).await?;
        require(
            !page.entries.is_empty()
                && page.entries.len() <= protocol::DIRECTORY_PAGE as usize
                && pages < case.nodes.div_ceil(protocol::DIRECTORY_PAGE as usize),
            "directory page is empty, oversized or endless",
        )?;
        require(
            !page.through.is_empty() && page.through != after,
            "directory cursor stalled",
        )?;
        for entry in &page.entries {
            require(count < case.nodes - 1, "directory contains extra nodes")?;
            let index = ordered_index(count, case.nodes, reorders);
            backend::verify_summary(
                &entry.item,
                &format!("node-{index:05}"),
                index < case.bodies,
            )?;
            if index < case.bodies {
                require(
                    entry.item.id == fixture.body_ids[index],
                    "document identity changed",
                )?;
            }
            let edge = entry.edge.as_ref().ok_or("missing directory edge")?;
            require(
                edge.parent == fixture.root
                    && edge.child == entry.item.id
                    && edge.alive
                    && edge.visible
                    && edge.properties.is_empty(),
                "directory edge differs",
            )?;
            let (counter, peer) = edge.id.split_once('@').ok_or("invalid edge ID")?;
            let order = (
                edge.position.clone(),
                peer.parse::<u64>()?,
                counter.parse::<u32>()?,
            );
            require(
                previous.as_ref().is_none_or(|previous| previous < &order),
                "directory order is not strict",
            )?;
            previous = Some(order);
            let encoded = serde_json::to_vec(entry)?;
            digest.update(&(encoded.len() as u64).to_le_bytes());
            digest.update(&encoded);
            count += 1;
        }
        pages += 1;
        if !page.has_more {
            break;
        }
        after = page.through;
    }
    require(count == case.nodes - 1, "directory omitted nodes")?;
    Ok(json!({"entries": count, "pages": pages, "blake3": digest.finalize().to_hex().to_string()}))
}

pub fn sqlite_url(directory: &Path, name: &str) -> String {
    format!("sqlite:{}", directory.join(name).display())
}

pub fn files(directory: &Path) -> Result<Value> {
    let mut result = Vec::new();
    for name in [
        "source.db",
        "source.db-wal",
        "source.db-shm",
        "target.db",
        "target.db-wal",
        "target.db-shm",
    ] {
        match fs::metadata(directory.join(name)) {
            Ok(metadata) => result.push(json!({"name": name, "bytes": metadata.len()})),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(json!(result))
}

pub fn hash_file(path: &Path) -> Result<String> {
    let mut file = fs::File::open(path)?;
    let mut hasher = blake3::Hasher::new();
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(hasher.finalize().to_hex().to_string())
}

pub fn read_prepared(directory: &Path) -> Result<Prepared> {
    let path = directory.join("manifest.json");
    require(
        fs::metadata(&path)?.len() <= 64 * 1024,
        "manifest is too large",
    )?;
    let manifest: Prepared = serde_json::from_reader(fs::File::open(path)?)?;
    let case = manifest.fixture.case()?;
    require(
        manifest.protocol == protocol::ID
            && manifest.adapter == backend::ADAPTER_ID
            && case.name != "pg"
            && manifest.fixture.body_ids.len() == case.bodies,
        "manifest protocol/adapter/case mismatch",
    )?;
    require(
        fs::metadata(directory.join("source.db"))?.len() == manifest.source_db_bytes,
        "copied database size differs",
    )?;
    // Full file hashing belongs to the runner before it launches the measured process.
    require(
        !directory.join("target.db").exists(),
        "run target already exists",
    )?;
    let _claim = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(directory.join("run.claim"))?;
    Ok(manifest)
}
