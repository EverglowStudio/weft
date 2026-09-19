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
                "seed_edits_per_document": bytes.div_ceil(SEED_CHUNK_BYTES),
                "body_initialization_batches_per_document": 1,
                "concurrent_documents": concurrency, "clients": concurrency
            })).collect::<Vec<_>>(),
            "seed_chunk_max_bytes": SEED_CHUNK_BYTES,
            "body_raw_history_limit_bytes_per_document": MAX_ITEM_BODY_HISTORY_BYTES,
            "history_rationale": "retain the original body sizes, seed chunks, edit counts and concurrency; receipts now store command digests",
            "measurement_contract": "independent-item-body-scale-v2; explicit organization creation plus one empty body batch precedes the preserved seed edits; do not directly compare old DocumentService percentages",
            "edit_shape": "one distinct trailing ASCII byte replacement per committed edit; body size stays constant",
            "concurrency": "independent bodies and clients share one SQLite Owner; concurrent futures are serialized by that Owner actor",
            "verification": "durable ACK, final body watch, exact title and body, reopen query and journal rebuild for every document",
            "timing_start": "after temporary directory creation; includes each matrix row database open"
        }),
        "sync_catchup" => json!({
            "storage": "two distinct temporary SQLite files", "transport": "authenticated loopback HTTP Connect",
            "sync_api": "Client::item_pair with real background organization and selected-body loops",
            "measurement_contract": "selected-item-body-catchup-v2; explicit organization sync and local body selection replace the old document catalog; do not directly compare old DocumentService percentages",
            "owners": 2, "documents_per_side": SYNC_DOCUMENTS_PER_SIDE,
            "body_bytes": 4096, "offline_edits_per_document": SYNC_OFFLINE_EDITS,
            "offline_edits_total": SYNC_DOCUMENTS_PER_SIDE * 2 * SYNC_OFFLINE_EDITS,
            "journal_entries_per_document": 2 + SYNC_OFFLINE_EDITS,
            "body_initialization_batches_per_document": 1,
            "seed_edits_per_document": 1,
            "journal_page_limit": MAX_ITEM_IMPORT_BATCHES,
            "offline_mode": "disable an established pairing and await remote idle before divergent local writes",
            "edit_shape": "distinct documents authored on each side; one distinct trailing ASCII byte replacement per edit",
            "verification": "both-direction organization and body text/version/head convergence, exact titles, pending zero, peer Ready and durable batches, disable and reopen both databases",
            "timing_start": "after opening owners and server readiness; includes seed, initial sync, offline writes and catchup"
        }),
        "lifecycle" => json!({
            "storage": "one temporary SQLite file reused within the sample", "transport": "direct",
            "cycles": LIFECYCLE_CYCLES, "documents": 1, "body_bytes": 16 * 1024,
            "edits_per_cycle": 1, "clients_per_cycle": 1, "watches_per_cycle": 1,
            "measurement_contract": "item-body-lifecycle-v2; first open explicitly creates one Item and an empty initialized body, whose head starts at one; do not directly compare old DocumentService percentages",
            "checkpoint_cycles": CHECKPOINTS, "checkpoint_rss_unit": "KiB",
            "checkpoint_method": "ps -o rss= -p current_pid after close and dropping handles; sampler process overhead timed in its own phase",
            "verification": "each reopen matches prior body snapshot and title; each watch ends and counters zero on close; final reopen verifies last edit and title",
            "timing_start": "after temporary directory creation; includes first open and every repeated cycle"
        }),
        _ => unreachable!(),
    }
}

fn scope() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "aster".into(),
        workspace_id: "quality".into(),
    }
}

async fn write(
    client: &Client,
    key: &ItemBodyKey,
    command: String,
    before: &ItemBodySnapshot,
    text: String,
) -> Result<ItemBodySnapshot> {
    let ack = client
        .item_body_edit(EditItemBody {
            key: key.clone(),
            command_id: command,
            expected_version: Some(before.state.applied_version.clone()),
            text: text.clone(),
        })
        .await?;
    require(
        ack.receipt.durable && ack.receipt.applied && !ack.receipt.duplicate,
        "body edit was not durably applied",
    )?;
    require(
        body_text(&ack.snapshot)? == text
            && ack.snapshot.state.head == before.state.head + 1
            && ack.receipt.sequence == ack.snapshot.state.head
            && ack.snapshot.state.key == *key,
        "body ACK content/head mismatch",
    )?;
    Ok(ack.snapshot)
}

async fn seed(client: &Client, key: &ItemBodyKey, bytes: usize) -> Result<ItemBodySnapshot> {
    let mut current = client.item_body_get(key.clone()).await?;
    require(
        current.state.head == 1 && body_text(&current)?.is_empty(),
        "new body was not initialized empty",
    )?;
    // Preserve the original three bounded seed writes for the 64 KiB row.
    while body_text(&current)?.len() < bytes {
        let size = (body_text(&current)?.len() + SEED_CHUNK_BYTES).min(bytes);
        current = write(
            client,
            key,
            format!("seed-{size}"),
            &current,
            "a".repeat(size),
        )
        .await?;
    }
    require_title(
        &client.item_get(item_key(key)).await?,
        key,
        "Quality document",
    )?;
    Ok(current)
}

async fn history(
    client: &Client,
    key: &ItemBodyKey,
    mut current: ItemBodySnapshot,
    edits: usize,
) -> Result<ItemBodySnapshot> {
    for index in 0..edits {
        let mut text = body_text(&current)?.to_owned();
        let position = text.len() - index - 1;
        text.replace_range(position..position + 1, "b");
        current = write(client, key, format!("history-{index}"), &current, text).await?;
    }
    Ok(current)
}

fn same_body(actual: &ItemBodySnapshot, expected: &ItemBodySnapshot) -> Result<()> {
    // The replica's peer ID and selection are node-local, not convergence data.
    require(
        actual.state.key == expected.state.key
            && body_text(actual)? == body_text(expected)?
            && actual.state.applied_version == expected.state.applied_version
            && actual.state.head == expected.state.head,
        "body replicas did not converge",
    )
}

async fn visible(owner: &Arc<Owner>, key: &ItemBodyKey, expected: &ItemBodySnapshot) -> Result<()> {
    let mut states = owner.item_body_watch(key.clone());
    let current = matching(&mut states, |s| {
        s.text == expected.text
            && s.state.head == expected.state.head
            && s.state.pending == 0
            && s.state.availability == ItemBodyAvailability::Ready
    })
    .await?;
    same_body(&current, expected)?;
    require_title(
        &owner.item_get(item_key(key)).await?,
        key,
        "Quality document",
    )
}

async fn organization_visible(owner: &Arc<Owner>, keys: &[ItemBodyKey]) -> Result<ItemSpaceState> {
    let mut states = owner.item_watch(scope());
    let state = matching(&mut states, |s| {
        s.item_count == keys.len() as u64 && s.pending == 0
    })
    .await?;
    require(state.edge_count == 0, "unexpected organization edge")?;
    for key in keys {
        require_title(
            &owner.item_get(item_key(key)).await?,
            key,
            "Quality document",
        )?;
    }
    Ok(state)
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
        timer.mark(format!("{prefix}_open"))?;
        let mut keys = Vec::new();
        for (index, client) in clients.iter().enumerate() {
            keys.push(
                create_document(client, &format!("scale-{index}"), "Quality document").await?,
            );
        }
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
            .map(|(client, key)| client.item_body_watch(key.clone()))
            .collect::<Vec<_>>();
        for (watch, snapshot) in watches.iter_mut().zip(&initial) {
            require(
                matching(watch, |s| s.state.head == snapshot.state.head).await? == *snapshot,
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
                body_text(snapshot)?.len() == bytes
                    && snapshot.state.head == (1 + bytes.div_ceil(SEED_CHUNK_BYTES) + edits) as u64,
                "scale workload size/history mismatch",
            )?;
            require(
                matching(watch, |s| s.state.head == snapshot.state.head).await? == *snapshot,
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
                reader.item_body_get(key.clone()).await? == *snapshot,
                "scale body did not persist",
            )?;
            require_title(
                &reader.item_get(item_key(key)).await?,
                key,
                "Quality document",
            )?;
        }
        timer.mark(format!("{prefix}_reopen_query"))?;
        for (key, snapshot) in keys.iter().zip(&final_states) {
            require(
                reader.item_body_rebuild(key.clone()).await? == *snapshot,
                "scale journal rebuild changed body",
            )?;
            require_title(
                &reader.item_get(item_key(key)).await?,
                key,
                "Quality document",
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

fn pairing(node: &Node, enabled: bool) -> peer::PairRequest {
    peer::PairRequest {
        pairing_id: "quality-peer".into(),
        scope: Some(peer::ItemSpaceKey {
            app_id: scope().app_id,
            workspace_id: scope().workspace_id,
            ..Default::default()
        })
        .into(),
        base_url: node.url.clone(),
        bearer_token: TOKEN.into(),
        ssh_loopback: true,
        enabled,
        ..Default::default()
    }
}
async fn peer_phase(
    client: &Client,
    phase: &str,
    minimum_batches: u64,
) -> Result<peer::PeerStatus> {
    let mut states = client.item_watch_peer(peer::PeerRequest {
        pairing_id: "quality-peer".into(),
        scope: Some(peer::ItemSpaceKey {
            app_id: scope().app_id,
            workspace_id: scope().workspace_id,
            ..Default::default()
        })
        .into(),
        ..Default::default()
    });
    matching(&mut states, |s| {
        s.phase == phase && s.durable_batches >= minimum_batches
    })
    .await
}

pub(super) async fn sync_catchup() -> Result<Sample> {
    let directory = tempfile::tempdir()?;
    let left_database = format!("sqlite:{}", directory.path().join("left.db").display());
    let right_database = format!("sqlite:{}", directory.path().join("right.db").display());
    let local = Owner::open(&left_database).await?;
    let client = Client::direct(local.clone());
    let remote = Node::open(&right_database, None).await?;
    let mut timer = Timer::new();
    let mut keys = Vec::new();
    let mut initial = Vec::new();
    for index in 0..SYNC_DOCUMENTS_PER_SIDE * 2 {
        let writer = if index < SYNC_DOCUMENTS_PER_SIDE {
            &client
        } else {
            &remote.client
        };
        let key = create_document(writer, &format!("sync-{index}"), "Quality document").await?;
        initial.push(seed(writer, &key, 4096).await?);
        keys.push(key);
    }
    timer.mark("seed_both_sides")?;
    client.item_pair(pairing(&remote, true)).await?;
    let left = organization_visible(&local, &keys).await?;
    let right = organization_visible(&remote.owner, &keys).await?;
    require(
        left.applied_version == right.applied_version,
        "organization versions differ",
    )?;
    // Selection is a local UI choice. Only the real pairing loops move journals.
    for key in &keys {
        for owner in [&local, &remote.owner] {
            let selected = owner
                .item_body_select(SelectItemBody {
                    key: key.clone(),
                    selected: true,
                })
                .await?;
            require(
                selected.selected && selected.key == *key,
                "body selection differs",
            )?;
        }
    }
    for (key, expected) in keys.iter().zip(&initial) {
        visible(&local, key, expected).await?;
        visible(&remote.owner, key, expected).await?;
    }
    let status = peer_phase(&client, "Ready", 1).await?;
    require(
        status.error.is_empty() && status.durable_batches > 0,
        "initial pairing did not synchronize",
    )?;
    timer.mark("initial_pair_converge")?;
    client.item_pair(pairing(&remote, false)).await?;
    peer_phase(&client, "Disabled", 0).await?;
    idle(&remote.owner).await;
    timer.mark("disconnect_peer")?;
    // Each side edits its own bodies concurrently while the real pairing is disabled.
    // The remote UI still uses HTTP; the fixture never imports raw batches itself.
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
        same_body(&other.item_body_get(key.clone()).await?, &initial[index])?;
        require_title(
            &other.item_get(item_key(key)).await?,
            key,
            "Quality document",
        )?;
        require(
            finals[index].state.head == (2 + SYNC_OFFLINE_EDITS) as u64
                && finals[index].state.applied_version != initial[index].state.applied_version,
            "offline backlog was not created",
        )?;
    }
    timer.mark("offline_backlog")?;
    client.item_pair(pairing(&remote, true)).await?;
    timer.mark("reconnect_request")?;
    for (key, expected) in keys.iter().zip(&finals) {
        visible(&local, key, expected).await?;
        visible(&remote.owner, key, expected).await?;
    }
    let backlog = (SYNC_DOCUMENTS_PER_SIDE * 2 * SYNC_OFFLINE_EDITS) as u64;
    let status = peer_phase(&client, "Ready", backlog).await?;
    require(
        status.error.is_empty() && status.durable_batches >= backlog,
        "peer did not durably catch up the backlog",
    )?;
    let left = organization_visible(&local, &keys).await?;
    let right = organization_visible(&remote.owner, &keys).await?;
    require(
        left.applied_version == right.applied_version,
        "caught-up organization versions differ",
    )?;
    timer.mark("catchup_visible_ready")?;
    client.item_pair(pairing(&remote, false)).await?;
    peer_phase(&client, "Disabled", 0).await?;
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
        let state = owner.item_state(scope()).await?;
        require(
            state.item_count == keys.len() as u64
                && state.pending == 0
                && state.applied_version == left.applied_version,
            "organization did not persist",
        )?;
        for (key, expected) in keys.iter().zip(&finals) {
            same_body(&reader.item_body_get(key.clone()).await?, expected)?;
            require_title(
                &reader.item_get(item_key(key)).await?,
                key,
                "Quality document",
            )?;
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
        "catchup_durable_batches": status.durable_batches,
        "durable_batch_scope": "real pairing acknowledgments for organization and selected body journals; duplicate receipts included, not unique offline edits"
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
    let mut key = None;
    let mut previous = None;
    let mut checkpoints = Vec::new();
    let mut metrics = std::collections::BTreeMap::new();
    let mut timer = Timer::new();
    for cycle in 1..=LIFECYCLE_CYCLES {
        let prefix = format!("cycle_{cycle:02}");
        let closed_resources = {
            let owner = Owner::open(&database).await?;
            let client = Client::direct(owner.clone());
            if key.is_none() {
                key = Some(create_document(&client, "lifecycle", "Quality document").await?);
            }
            let key = key.as_ref().ok_or("missing lifecycle Item")?;
            let mut states = client.item_body_watch(key.clone());
            let current = matching(&mut states, |_| true).await?;
            require_title(
                &client.item_get(item_key(key)).await?,
                key,
                "Quality document",
            )?;
            if let Some(expected) = &previous {
                require(
                    &current == expected,
                    "lifecycle reopen changed the persistent document",
                )?;
            } else {
                require(
                    current.state.head == 1 && body_text(&current)?.is_empty(),
                    "lifecycle fixture was not initialized empty",
                )?;
            }
            timer.mark(format!("{prefix}_open_verify"))?;
            let mut text = "a".repeat(16 * 1024);
            for offset in 0..cycle {
                let index = text.len() - offset - 1;
                text.replace_range(index..index + 1, "b");
            }
            let edited = write(&client, key, prefix.clone(), &current, text).await?;
            require(
                edited.state.head == 1 + cycle as u64,
                "lifecycle head did not advance exactly once",
            )?;
            timer.mark(format!("{prefix}_edit_durable"))?;
            require(
                matching(&mut states, |s| s.state.head == edited.state.head).await? == edited,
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
    let key = key.ok_or("missing lifecycle Item")?;
    require(
        Some(reopened.item_body_get(key.clone()).await?) == previous,
        "last lifecycle edit did not persist",
    )?;
    require_title(
        &reopened.item_get(item_key(&key)).await?,
        &key,
        "Quality document",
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
