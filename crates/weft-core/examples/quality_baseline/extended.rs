use super::*;
use futures::future::try_join_all;

const SCALE_MATRIX: [(usize, usize, usize); 3] =
    [(1024, 128, 1), (16 * 1024, 32, 2), (64 * 1024, 12, 4)];
const SEED_CHUNK_BYTES: usize = 24 * 1024;
const SYNC_DOCUMENTS_PER_SIDE: usize = 2;
const SYNC_OFFLINE_EDITS: usize = 64;
const LIFECYCLE_CYCLES: usize = 30;
const CHECKPOINTS: [usize; 3] = [1, 10, 30];

pub(super) fn workload(name: &str) -> Value {
    match name {
        "document_scale" => json!({
            "storage": "one fresh SQLite file per matrix row", "transport": "direct",
            "matrix": SCALE_MATRIX.iter().map(|&(bytes, edits, concurrency)| json!({
                "body_bytes": bytes, "history_edits_per_document": edits,
                "seed_batches_per_document": bytes.div_ceil(SEED_CHUNK_BYTES),
                "concurrent_documents": concurrency, "clients": concurrency
            })).collect::<Vec<_>>(),
            "seed_chunk_max_bytes": SEED_CHUNK_BYTES,
            "receipt_storage_limit_bytes_per_document": 1024 * 1024,
            "history_rationale": "retain full-text receipts below the existing 1 MiB per-document limit; smaller documents carry longer histories",
            "edit_shape": "one distinct trailing ASCII byte replacement per committed edit; body size stays constant",
            "concurrency": "independent documents and clients share one SQLite Owner; futures are polled concurrently",
            "verification": "durable ACK, final watch, reopen query and journal rebuild for every document",
            "timing_start": "after temporary directory creation; includes each matrix row database open"
        }),
        "sync_catchup" => json!({
            "storage": "two distinct temporary SQLite files", "transport": "authenticated loopback HTTP Connect",
            "sync_api": "Client::doc_pair and Owner document peer session",
            "owners": 2, "documents_per_side": SYNC_DOCUMENTS_PER_SIDE,
            "body_bytes": 4096, "offline_edits_per_document": SYNC_OFFLINE_EDITS,
            "offline_edits_total": SYNC_DOCUMENTS_PER_SIDE * 2 * SYNC_OFFLINE_EDITS,
            "journal_entries_per_document": 1 + SYNC_OFFLINE_EDITS,
            "journal_page_limit": 64,
            "offline_mode": "disable an established pairing and await remote idle before divergent local writes",
            "edit_shape": "distinct documents authored on each side; one distinct trailing ASCII byte replacement per edit",
            "verification": "both-direction document text/version/head convergence, pending zero, peer Ready and durable batches, disable and reopen both databases",
            "timing_start": "after opening owners and server readiness; includes seed, initial sync, offline writes and catchup"
        }),
        "lifecycle" => json!({
            "storage": "one temporary SQLite file reused within the sample", "transport": "direct",
            "cycles": LIFECYCLE_CYCLES, "documents": 1, "body_bytes": 16 * 1024,
            "edits_per_cycle": 1, "clients_per_cycle": 1, "watches_per_cycle": 1,
            "checkpoint_cycles": CHECKPOINTS, "checkpoint_rss_unit": "KiB",
            "checkpoint_method": "ps -o rss= -p current_pid after close and dropping handles; sampler process overhead timed in its own phase",
            "verification": "each reopen matches prior snapshot; each watch ends and counters zero on close; final reopen verifies last edit",
            "timing_start": "after temporary directory creation; includes first open and every repeated cycle"
        }),
        _ => unreachable!(),
    }
}

fn scope() -> doc::DocumentScope {
    doc::DocumentScope {
        app_id: "aster".into(),
        workspace_id: "quality".into(),
        ..Default::default()
    }
}
fn key(id: impl Into<String>) -> doc::DocumentKey {
    let scope = scope();
    doc::DocumentKey {
        app_id: scope.app_id,
        workspace_id: scope.workspace_id,
        document_id: id.into(),
        ..Default::default()
    }
}

async fn write(
    client: &Client,
    key: &doc::DocumentKey,
    command: String,
    before: &doc::DocumentSnapshot,
    text: String,
) -> Result<doc::DocumentSnapshot> {
    let ack = client
        .doc_edit(doc::EditRequest {
            key: Some(key.clone()).into(),
            command_id: command,
            expected_version: before.version.clone(),
            title: "Quality document".into(),
            text: text.clone(),
            ..Default::default()
        })
        .await?;
    require(
        ack.durable && ack.applied && !ack.duplicate,
        "document edit was not durably applied",
    )?;
    let snapshot = ack
        .snapshot
        .as_option()
        .ok_or_else(|| std::io::Error::other("missing document ACK snapshot"))?
        .clone();
    require(
        snapshot.text == text && snapshot.head == before.head + 1 && snapshot.pending == 0,
        "document ACK content/head mismatch",
    )?;
    Ok(snapshot)
}

async fn seed(
    client: &Client,
    key: &doc::DocumentKey,
    bytes: usize,
) -> Result<doc::DocumentSnapshot> {
    let mut current = client.doc_query(key.clone()).await?;
    // Follow the existing large-document RPC test: keep each raw seed batch
    // below the update cap, even for the 64 KiB document case.
    while current.text.len() < bytes {
        let size = (current.text.len() + SEED_CHUNK_BYTES).min(bytes);
        current = write(
            client,
            key,
            format!("seed-{size}"),
            &current,
            "a".repeat(size),
        )
        .await?;
    }
    Ok(current)
}

async fn history(
    client: &Client,
    key: &doc::DocumentKey,
    mut current: doc::DocumentSnapshot,
    edits: usize,
) -> Result<doc::DocumentSnapshot> {
    for index in 0..edits {
        let mut text = current.text.clone();
        let position = text.len() - index - 1;
        text.replace_range(position..position + 1, "b");
        current = write(client, key, format!("history-{index}"), &current, text).await?;
    }
    Ok(current)
}

fn same_document(actual: &doc::DocumentSnapshot, expected: &doc::DocumentSnapshot) -> Result<()> {
    require(
        actual.key == expected.key
            && actual.text == expected.text
            && actual.title == expected.title
            && actual.version == expected.version
            && actual.head == expected.head
            && actual.pending == 0
            && actual.schema_version == 1,
        "document replicas did not converge",
    )
}

async fn visible(
    owner: &Arc<Owner>,
    key: &doc::DocumentKey,
    expected: &doc::DocumentSnapshot,
) -> Result<()> {
    let mut states = owner.doc_watch(key.clone());
    let current = matching(&mut states, |s| {
        s.text == expected.text && s.head == expected.head && s.pending == 0
    })
    .await?;
    same_document(&current, expected)
}

pub(super) async fn document_scale() -> Result<Sample> {
    let directory = tempfile::tempdir()?;
    let mut timer = Timer::new();
    let mut cases = Vec::new();
    for (case, &(bytes, edits, concurrency)) in SCALE_MATRIX.iter().enumerate() {
        let prefix = format!("case_{:02}", case + 1);
        let database = format!(
            "sqlite:{}",
            directory.path().join(format!("{prefix}.db")).display()
        );
        let owner = Owner::open(&database).await?;
        let clients = (0..concurrency)
            .map(|_| Client::direct(owner.clone()))
            .collect::<Vec<_>>();
        let keys = (0..concurrency)
            .map(|i| key(format!("scale-{i}")))
            .collect::<Vec<_>>();
        timer.mark(format!("{prefix}_open"))?;
        let initial = try_join_all(
            clients
                .iter()
                .zip(&keys)
                .map(|(client, key)| seed(client, key, bytes)),
        )
        .await?;
        timer.mark(format!("{prefix}_seed"))?;
        let mut watches = clients
            .iter()
            .zip(&keys)
            .map(|(client, key)| client.doc_watch(key.clone()))
            .collect::<Vec<_>>();
        for (watch, snapshot) in watches.iter_mut().zip(&initial) {
            require(
                matching(watch, |s| s.head == snapshot.head).await? == *snapshot,
                "seed watch mismatch",
            )?;
        }
        timer.mark(format!("{prefix}_watch_initial"))?;
        let final_states = try_join_all(
            clients
                .iter()
                .zip(&keys)
                .zip(initial)
                .map(|((client, key), current)| history(client, key, current, edits)),
        )
        .await?;
        timer.mark(format!("{prefix}_history_edits"))?;
        for (watch, snapshot) in watches.iter_mut().zip(&final_states) {
            require(
                snapshot.text.len() == bytes
                    && snapshot.head == (bytes.div_ceil(SEED_CHUNK_BYTES) + edits) as u64,
                "scale workload size/history mismatch",
            )?;
            require(
                matching(watch, |s| s.head == snapshot.head).await? == *snapshot,
                "history watch mismatch",
            )?;
        }
        timer.mark(format!("{prefix}_watch_visible"))?;
        for client in &clients {
            client.close().await;
        }
        for watch in &mut watches {
            require(watch.next().await.is_none(), "scale watch survived close")?;
        }
        idle(&owner).await;
        owner.close().await?;
        let client_refs = clients.iter().collect::<Vec<_>>();
        let mut resources = owner_resources(&[&owner], &client_refs)?;
        timer.mark(format!("{prefix}_close"))?;
        let reopened = Owner::open(&database).await?;
        let reader = Client::direct(reopened.clone());
        for (key, snapshot) in keys.iter().zip(&final_states) {
            require(
                reader.doc_query(key.clone()).await? == *snapshot,
                "scale document did not persist",
            )?;
        }
        timer.mark(format!("{prefix}_reopen_query"))?;
        for (key, snapshot) in keys.iter().zip(&final_states) {
            require(
                reader.doc_rebuild(key.clone()).await? == *snapshot,
                "scale journal rebuild changed document",
            )?;
        }
        timer.mark(format!("{prefix}_journal_rebuild"))?;
        reader.close().await;
        idle(&reopened).await;
        reopened.close().await?;
        resources["reopen"] = owner_resources(&[&reopened], &[&reader])?;
        resources["documents_verified"] = json!(concurrency);
        resources["history_edits_verified"] = json!(edits * concurrency);
        cases.push(resources);
        timer.mark(format!("{prefix}_reopen_close"))?;
    }
    timer.finish(
        json!({"resources_zero": true, "matrix_rows_verified": cases.len(), "cases": cases}),
    )
}

fn pairing(node: &Node, enabled: bool) -> doc::PairRequest {
    doc::PairRequest {
        pairing_id: "quality-peer".into(),
        scope: Some(scope()).into(),
        base_url: node.url.clone(),
        bearer_token: TOKEN.into(),
        ssh_loopback: true,
        enabled,
        ..Default::default()
    }
}
async fn peer_phase(client: &Client, phase: &str) -> Result<doc::PeerStatus> {
    let mut states = client.doc_watch_peer(doc::PeerRequest {
        pairing_id: "quality-peer".into(),
        scope: Some(scope()).into(),
        ..Default::default()
    });
    matching(&mut states, |s| s.phase == phase).await
}

pub(super) async fn sync_catchup() -> Result<Sample> {
    let directory = tempfile::tempdir()?;
    let left_database = format!("sqlite:{}", directory.path().join("left.db").display());
    let right_database = format!("sqlite:{}", directory.path().join("right.db").display());
    let local = Owner::open(&left_database).await?;
    let client = Client::direct(local.clone());
    let remote = Node::open(&right_database, None).await?;
    let keys = (0..SYNC_DOCUMENTS_PER_SIDE * 2)
        .map(|index| key(format!("sync-{index}")))
        .collect::<Vec<_>>();
    let mut timer = Timer::new();
    let mut initial = Vec::new();
    for (index, key) in keys.iter().enumerate() {
        let writer = if index < SYNC_DOCUMENTS_PER_SIDE {
            &client
        } else {
            &remote.client
        };
        initial.push(seed(writer, key, 4096).await?);
    }
    timer.mark("seed_both_sides")?;
    client.doc_pair(pairing(&remote, true)).await?;
    for (key, expected) in keys.iter().zip(&initial) {
        visible(&local, key, expected).await?;
        visible(&remote.owner, key, expected).await?;
    }
    let status = peer_phase(&client, "Ready").await?;
    require(
        status.error.is_empty() && status.durable_batches > 0,
        "initial pairing did not synchronize",
    )?;
    timer.mark("initial_pair_converge")?;
    client.doc_pair(pairing(&remote, false)).await?;
    peer_phase(&client, "Disabled").await?;
    idle(&remote.owner).await;
    timer.mark("disconnect_peer")?;
    // Edit each side's own documents concurrently while the peer is disabled.
    // The remote UI still uses real HTTP; no benchmark calls doc_import.
    let finals = try_join_all(keys.iter().zip(initial.iter()).enumerate().map(
        |(index, (key, before))| {
            let writer = if index < SYNC_DOCUMENTS_PER_SIDE {
                &client
            } else {
                &remote.client
            };
            history(writer, key, before.clone(), SYNC_OFFLINE_EDITS)
        },
    ))
    .await?;
    for (index, key) in keys.iter().enumerate() {
        let other = if index < SYNC_DOCUMENTS_PER_SIDE {
            &remote.client
        } else {
            &client
        };
        same_document(&other.doc_query(key.clone()).await?, &initial[index])?;
        require(
            finals[index].head == (1 + SYNC_OFFLINE_EDITS) as u64
                && finals[index].version != initial[index].version,
            "offline backlog was not created",
        )?;
    }
    timer.mark("offline_backlog")?;
    client.doc_pair(pairing(&remote, true)).await?;
    timer.mark("reconnect_request")?;
    for (key, expected) in keys.iter().zip(&finals) {
        visible(&local, key, expected).await?;
        visible(&remote.owner, key, expected).await?;
    }
    let status = peer_phase(&client, "Ready").await?;
    require(
        status.error.is_empty()
            && status.durable_batches >= (SYNC_DOCUMENTS_PER_SIDE * 2 * SYNC_OFFLINE_EDITS) as u64,
        "peer did not durably catch up the backlog",
    )?;
    timer.mark("catchup_visible_ready")?;
    client.doc_pair(pairing(&remote, false)).await?;
    peer_phase(&client, "Disabled").await?;
    client.close().await;
    idle(&local).await;
    local.close().await?;
    let local_resources = owner_resources(&[&local], &[&client])?;
    let remote_resources = remote.close().await?;
    timer.mark("peer_owner_server_close")?;
    let mut reopens = Vec::new();
    for database in [&left_database, &right_database] {
        let owner = Owner::open(database).await?;
        let reader = Client::direct(owner.clone());
        for (key, expected) in keys.iter().zip(&finals) {
            same_document(&reader.doc_query(key.clone()).await?, expected)?;
        }
        reader.close().await;
        idle(&owner).await;
        owner.close().await?;
        reopens.push(owner_resources(&[&owner], &[&reader])?);
    }
    timer.mark("reopen_both_verify_close")?;
    let mut sample = timer.finish(json!({
        "resources_zero": true, "local": local_resources, "remote": remote_resources,
        "reopens": reopens, "peer_sessions_closed": true,
        "documents_verified_per_owner": keys.len(), "pending_batches": 0,
        "catchup_durable_batches": status.durable_batches
    }))?;
    sample.metrics.insert(
        "catchup_durable_batches".into(),
        status.durable_batches as f64,
    );
    Ok(sample)
}

fn current_rss_kib() -> Result<u64> {
    // ps reports RSS in KiB on macOS and Linux. Fail explicitly elsewhere or
    // when the command cannot observe this process; never substitute zero.
    require(
        cfg!(any(target_os = "macos", target_os = "linux")),
        "RSS checkpoints require macOS or Linux ps",
    )?;
    let output = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output()?;
    require(output.status.success(), "ps RSS checkpoint failed")?;
    let rss = std::str::from_utf8(&output.stdout)?.trim().parse::<u64>()?;
    require(rss > 0, "ps returned an empty RSS checkpoint")?;
    Ok(rss)
}

pub(super) async fn lifecycle() -> Result<Sample> {
    let directory = tempfile::tempdir()?;
    let database = format!("sqlite:{}", directory.path().join("lifecycle.db").display());
    let key = key("lifecycle");
    let mut previous = None;
    let mut checkpoints = Vec::new();
    let mut metrics = std::collections::BTreeMap::new();
    let mut timer = Timer::new();
    for cycle in 1..=LIFECYCLE_CYCLES {
        let prefix = format!("cycle_{cycle:02}");
        let closed_resources = {
            let owner = Owner::open(&database).await?;
            let client = Client::direct(owner.clone());
            let mut states = client.doc_watch(key.clone());
            let current = matching(&mut states, |_| true).await?;
            if let Some(expected) = &previous {
                require(
                    &current == expected,
                    "lifecycle reopen changed the persistent document",
                )?;
            } else {
                require(current.head == 0, "lifecycle fixture was not empty")?;
            }
            timer.mark(format!("{prefix}_open_verify"))?;
            let mut text = "a".repeat(16 * 1024);
            for offset in 0..cycle {
                let index = text.len() - offset - 1;
                text.replace_range(index..index + 1, "b");
            }
            let edited = write(&client, &key, prefix.clone(), &current, text).await?;
            require(
                edited.head == cycle as u64,
                "lifecycle head did not advance exactly once",
            )?;
            timer.mark(format!("{prefix}_edit_durable"))?;
            require(
                matching(&mut states, |s| s.head == edited.head).await? == edited,
                "lifecycle watch mismatch",
            )?;
            timer.mark(format!("{prefix}_watch_visible"))?;
            previous = Some(edited);
            client.close().await;
            require(
                states.next().await.is_none(),
                "lifecycle watch survived close",
            )?;
            idle(&owner).await;
            owner.close().await?;
            // All clients, streams and Owner references leave this scope before
            // the RSS checkpoint, so they cannot accumulate across cycles.
            owner_resources(&[&owner], &[&client])?
        };
        timer.mark(format!("{prefix}_close_drop"))?;
        if CHECKPOINTS.contains(&cycle) {
            let rss = current_rss_kib()?;
            timer.mark(format!("{prefix}_rss_sample"))?;
            metrics.insert(format!("checkpoint_{cycle:02}_rss_kib"), rss as f64);
            checkpoints.push(
                json!({"cycle": cycle, "rss_kib": rss, "closed_resources": closed_resources}),
            );
        }
    }
    let reopened = Owner::open(&database).await?;
    require(
        Some(reopened.doc_query(key).await?) == previous,
        "last lifecycle edit did not persist",
    )?;
    reopened.close().await?;
    let final_resources = owner_resources(&[&reopened], &[])?;
    timer.mark("final_reopen_verify_close")?;
    let mut sample = timer.finish(json!({
        "resources_zero": true, "cycles_completed": LIFECYCLE_CYCLES,
        "closed_cycles_verified": LIFECYCLE_CYCLES, "persistent_reopens_verified": LIFECYCLE_CYCLES,
        "checkpoints": checkpoints, "final_reopen": final_resources
    }))?;
    sample.metrics = metrics;
    Ok(sample)
}
