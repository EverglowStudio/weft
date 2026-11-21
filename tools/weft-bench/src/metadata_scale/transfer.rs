//! Admission for one completed seed-only raw transfer into a fresh replica.
use super::{Options, Result, edit, fixture::*, grow, require};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use weft_storage::{Store, items::*};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Transfer {
    pub report: grow::Anchor,
    pub binding: grow::Anchor,
    pub expected_source: grow::Anchor,
    pub database: PathBuf,
    pub replica_seed_state: ItemSpaceState,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    schema_version: u32,
    source: ItemSpaceState,
    target_node: String,
    target_epoch: String,
}

fn valid_sha(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

pub(super) fn options(options: &Options) -> Result<()> {
    require(
        options.transfer_report.is_some() == options.transfer_report_sha256.is_some(),
        "transfer report and external SHA-256 must be supplied together",
    )?;
    if let Some(path) = &options.transfer_report {
        require(
            options.phase != "seed"
                && matches!(options.count, 10_000 | 1_000_000)
                && path.is_absolute()
                && options
                    .transfer_report_sha256
                    .as_deref()
                    .is_some_and(valid_sha)
                && options
                    .seed_report
                    .as_ref()
                    .is_some_and(|p| p.is_absolute())
                && options
                    .build_report
                    .as_ref()
                    .is_some_and(|p| p.is_absolute()),
            "transfer requires non-seed 10k/1m, original seed/current build receipts and lowercase external SHA-256",
        )?;
    }
    Ok(())
}

fn state(value: &Value) -> Result<ItemSpaceState> {
    let state: ItemSpaceState = serde_json::from_value(value.clone())?;
    require(
        serde_json::to_value(&state)? == *value,
        "transfer state has unknown or missing fields",
    )?;
    Ok(state)
}

fn replica(seed: &ItemSpaceState, before: &ItemSpaceState) -> Result<ItemSpaceState> {
    require(
        seed.key == space()
            && seed.pending == 0
            && seed.head > 0
            && seed.head == seed.change_head
            && seed.applied_version
                == vec![ItemPeerVersion {
                    peer_id: seed.peer_id,
                    counter: u32::try_from(seed.head)?,
                }]
            && before.key == seed.key
            && before.pending == 0
            && before.head == 0
            && before.change_head == 0
            && before.item_count == 0
            && before.edge_count == 0
            && before.applied_version.is_empty()
            && before.peer_id != seed.peer_id
            && before.epoch != seed.epoch
            && uuid::Uuid::parse_str(&before.epoch).is_ok(),
        "transfer must start from a fresh replica and one unchanged seed writer",
    )?;
    let mut expected = seed.clone();
    expected.peer_id = before.peer_id;
    expected.epoch.clone_from(&before.epoch);
    Ok(expected)
}

fn completed(report: &Value, seed: &ItemSpaceState) -> Result<ItemSpaceState> {
    let lock = &report["import_lock"];
    require(
        (lock["present"] == false && lock["created"] == false)
            || (lock["released"] == true
                && lock["all_wrappers_waited"] == true
                && lock["after_fd_clear"] == true
                && lock["supervisor_descriptor_closed"] == true),
        "transfer source import lock did not close",
    )?;
    require(
        report["fd_checks"]["after"]["positive_probe"] == true
            && report["fd_checks"]["after"]["no_other_fds"] == true,
        "transfer final descriptor observation is incomplete",
    )?;
    require(
        report["mode"] == "metadata-graph-transfer"
            && report["status"] == "passed"
            && report["scope"]["resume"] == false
            && report["scope"]["space"] == json!(space())
            && report["all_wrappers_waited"] == true
            && report["remaining_objects"] == json!([])
            && report["shutdown_errors"] == json!([])
            && report["postflight_errors"] == json!([])
            && report["source_identity_unchanged"] == true
            && report["result"]["transfer_complete"] == true
            && report["result"]["resources_closed"] == true
            && report["result"]["cancelled"] == false
            && report["result"]["outcome"] == "completed"
            && report["expected_source"]["ready_checked_before_receive"] == true
            && report["expected_source"]["inputs_unchanged"] == true
            && state(&report["expected_source"]["expected"])? == *seed
            && state(&report["ready_source"])? == *seed,
        "transfer is not a complete normally closed fixed-source run",
    )?;
    for phase in ["serve", "receive"] {
        let run = &report["results"][phase];
        let measurement = &run["measurement"];
        let resources = &measurement["resources"];
        let child = &report["children"][phase];
        require(
            run["wait4_received"] == true
                && run["normal_close"] == true
                && run["unknown"] == false
                && run["errors"] == json!([])
                && run["process"]["schema_version"] == 1
                && run["process"]["status"] == "passed"
                && run["process"]["exit_code"] == 0
                && run["process"]["error"] == Value::Null
                && child["exit_code"] == 0
                && child["wait4"]["exit_code"] == 0
                && child["wait4"]["wait_status"] == 0
                && child["wait4"]["pid"].as_u64().is_some_and(|p| p > 0)
                && measurement["schema_version"] == 1
                && measurement["suite"] == "metadata_transfer"
                && measurement["phase"] == phase
                && measurement["status"] == "passed"
                && measurement["business_status"] == "passed"
                && measurement["cleanup_status"] == "passed"
                && measurement["input"]["resume"] == false
                && measurement["input"]["space"] == json!(space())
                && measurement["input"]["transfer_concurrency"] == 1
                && resources["lifetimes_closed"] == true
                && resources["resources_zero"] == true
                && resources["owner_close_attempted"] == true
                && resources["owner_closed"] == true
                && resources["binding_lock_released"] == true
                && (phase != "serve" || resources["server_joined"] == true)
                && (phase != "receive" || resources["client_local_drained"] == true)
                && state(&measurement["result"]["source_before"])? == *seed
                && state(&measurement["result"]["source_after"])? == *seed,
            "transfer process wait, close, format or fixed seed state differs",
        )?;
        for key in [
            "error",
            "evidence_error",
            "report_write_error",
            "terminal_observation_error",
        ] {
            require(
                measurement.get(key) == Some(&Value::Null),
                "transfer evidence reports an error",
            )?;
        }
        for key in [
            "owner_close_error",
            "server_close_error",
            "binding_unlock_error",
        ] {
            require(
                resources.get(key) == Some(&Value::Null),
                "transfer resource close failed",
            )?;
        }
        for key in [
            "owner_calls",
            "owner_watches",
            "client_calls",
            "client_watches",
            "buffered_bytes",
        ] {
            require(resources[key] == 0, "transfer resources were not drained")?;
        }
    }
    let received = &report["results"]["receive"]["measurement"]["result"];
    let expected = replica(seed, &state(&received["target_before"])?)?;
    require(
        state(&received["target_after"])? == expected
            && received["through"].as_u64() == Some(seed.head)
            && received["batches"].as_u64() == Some(seed.head)
            && received["durable_batches_at_receive"].as_u64() == Some(seed.head)
            && received["applied_batches_at_receive"].as_u64() == Some(seed.head)
            && received["recovery_rounds"] == 0
            && received["chunks"].as_u64().is_some_and(|n| n > 0)
            && received["durable_chunks"] == received["chunks"]
            && received["pages"].as_u64().is_some_and(|n| n > 0)
            && received["terminal_pending_page"]
                == json!({"entries": [], "has_more": false, "through": ""}),
        "transfer batch frontier, pending operations or exact replica state differs",
    )?;
    Ok(expected)
}

fn database(report: &Value, root: &Path) -> Result<PathBuf> {
    let target_root = Path::new(
        report["scope"]["target_data_root"]
            .as_str()
            .ok_or("missing transfer root")?,
    );
    let database = Path::new(
        report["scope"]["target_database"]
            .as_str()
            .ok_or("missing transfer database")?,
    );
    let root = root.canonicalize()?;
    require(
        target_root.is_absolute()
            && database.is_absolute()
            && target_root.canonicalize()? == root
            && database.file_name().is_some_and(|n| n == "library.sqlite")
            && database
                .parent()
                .ok_or("transfer database has no parent")?
                .canonicalize()?
                == root
            && !std::fs::symlink_metadata(database)?
                .file_type()
                .is_symlink()
            && database.canonicalize()? == root.join("library.sqlite"),
        "transfer database must be the original library.sqlite in this exact replica root",
    )?;
    Ok(database.canonicalize()?)
}

pub(super) fn read(
    fixture: &Fixture,
    options: &Options,
    seed: &ItemSpaceState,
) -> Result<Option<Transfer>> {
    let Some(path) = &options.transfer_report else {
        return Ok(None);
    };
    let (report, value) = fixed_report(
        path,
        options
            .transfer_report_sha256
            .as_deref()
            .ok_or("missing transfer SHA-256")?,
    )?;
    let replica_seed_state = completed(&value, seed)?;
    let database = database(&value, fixture.root())?;
    require(
        value["scope"]["source_database"]
            .as_str()
            .is_some_and(|p| Path::new(p).is_absolute() && Path::new(p) != database),
        "transfer source and target database must differ",
    )?;
    let expected_path = Path::new(
        value["expected_source"]["path"]
            .as_str()
            .ok_or("missing expected source path")?,
    );
    let (expected_source, expected) = fixed_report(
        expected_path,
        value["expected_source"]["sha256"]
            .as_str()
            .ok_or("missing expected source SHA-256")?,
    )?;
    require(
        state(&expected["expected"])? == *seed,
        "transfer expected-source receipt hash or original seed differs",
    )?;
    let binding_path = database.with_file_name("library.sqlite.metadata-transfer.json");
    let (binding, saved) = grow::anchor_json(&binding_path)?;
    validate_binding(&saved, seed, &replica_seed_state)?;
    Ok(Some(Transfer {
        report,
        binding,
        expected_source,
        database,
        replica_seed_state,
    }))
}

fn validate_binding(saved: &Value, seed: &ItemSpaceState, replica: &ItemSpaceState) -> Result<()> {
    require(
        state(&saved["source"])? == *seed,
        "binding source state differs",
    )?;
    let saved: Binding = serde_json::from_value(saved.clone())?;
    require(
        saved.schema_version == 1
            && saved.source == *seed
            && saved.target_epoch == replica.epoch
            && saved
                .target_node
                .strip_prefix("owner-")
                .is_some_and(|s| uuid::Uuid::parse_str(s).is_ok()),
        "transfer binding belongs to another source or replica",
    )
}

fn fixed_report(path: &Path, expected_sha256: &str) -> Result<(grow::Anchor, Value)> {
    require(
        valid_sha(expected_sha256),
        "invalid external transfer SHA-256",
    )?;
    let (anchor, value) = grow::anchor_json(path)?;
    require(
        anchor.sha256 == expected_sha256,
        "transfer report external SHA-256 differs",
    )?;
    Ok((anchor, value))
}

pub(super) fn load(fixture: &mut Fixture, options: &Options) -> Result<()> {
    self::options(options)?;
    if options.transfer_report.is_some() {
        fixture.transfer_origin = Some(grow::read_origin(fixture, options)?);
    }
    Ok(())
}

pub(super) async fn admit(store: &Store, fixture: &mut Fixture, options: &Options) -> Result<()> {
    if fixture.transfer_origin.is_none() {
        return Ok(());
    }
    if matches!(options.phase.as_str(), "view-input" | "view-probe" | "grow") {
        require(
            edit::settled_receipts(fixture)?.len() == 2,
            "transfer views/growth require both real legacy edits first",
        )?;
        if options.phase == "grow" {
            let start = grow::legacy_start(fixture)?.ok_or("missing transfer start")?;
            require(
                super::view_probe::settled(fixture, &start)?.is_some(),
                "transfer growth requires the completed six-edit views cycle",
            )?;
        }
        return Ok(());
    }
    if fixture.root().join("views-input.json").try_exists()? || fixture.growth.is_some() {
        let expected =
            grow::known_transfer_state(fixture)?.ok_or("missing fixed transfer state")?;
        return require(
            store.item_state(&space()).await? == expected,
            "live replica differs from the fixed transfer/legacy/views/growth chain",
        );
    }
    edit::admit_transfer(store, fixture, &options.phase).await
}

pub(super) async fn verify_final(
    store: &Store,
    fixture: &mut Fixture,
    options: &Options,
) -> Result<()> {
    if fixture.transfer_origin.is_none()
        || matches!(options.phase.as_str(), "view-input" | "view-probe" | "grow")
    {
        return Ok(());
    }
    require(
        Some(store.item_state(&space()).await?) == grow::known_transfer_state(fixture)?,
        "phase did not finish at its exact declared transfer successor",
    )
}

#[cfg(test)]
mod tests;
