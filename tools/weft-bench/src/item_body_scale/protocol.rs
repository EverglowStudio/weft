//! Frozen semantic workload: adapters may change, inputs and boundaries may not.
//!
//! Run one external warmup and three fresh-process samples per case, serially.
//! Build separately with the profiling profile. CPU/RSS belong to perf_process.py.
//! A fresh Owner clears the product cache, not the OS filesystem cache. The two
//! concurrent writers share one Owner, whose database actor executes serially.
//! The independent PG mode has two Owners. No mode measures artificial lock holds,
//! background pairing, or WAN transport.
//!
//! The proposed 128 x 64 KiB bodies already need 8,388,608 text insert operations,
//! exceeding baseline MAX_SPACE_OPERATIONS (4,194,304). Both large cases are fixed
//! at 32 bodies before any baseline sample. No old optimization percentage applies.

use super::{Result, require};
use serde::Serialize;
use serde_json::{Value, json};
use std::path::PathBuf;

pub const ID: &str = "item-body-scale-v1";
pub const BASELINE: &str = "eb8f8a35baf3d99c822d5b8deb8275bf4d0fb29a";
pub const ACTIVE: usize = 2;
pub const REVISIT: usize = 9;
pub const CREATE_BATCH: usize = 64;
pub const DIRECTORY_PAGE: u32 = 32;
pub const RAW_PAGE: u32 = 4;
pub const HOT_EDITS: usize = 16;
pub const CONCURRENT_EDITS: usize = 16;
pub const CHECKPOINT_EDITS: usize = 33;
pub const OFFLINE_EDITS: usize = 33;
pub const PG_EDITS: usize = 32;
pub const PG_CASE: Case = Case {
    name: "pg",
    nodes: 1000,
    bodies: 16,
    body_bytes: 16384,
    history: 0,
};

#[derive(Clone, Copy, Serialize)]
pub struct Case {
    pub name: &'static str,
    /// Includes the root, document nodes, and filler folders in the main space.
    pub nodes: usize,
    pub bodies: usize,
    pub body_bytes: usize,
    /// Single-byte edits after initial body creation, independently per body.
    pub history: usize,
}

pub const CASES: [Case; 4] = [
    Case {
        name: "compact",
        nodes: 100,
        bodies: 16,
        body_bytes: 4096,
        history: 32,
    },
    Case {
        name: "wide",
        nodes: 10000,
        bodies: 16,
        body_bytes: 4096,
        history: 32,
    },
    Case {
        name: "payload",
        nodes: 10000,
        bodies: 32,
        body_bytes: 65536,
        history: 32,
    },
    Case {
        name: "history",
        nodes: 10000,
        bodies: 32,
        body_bytes: 65536,
        history: 128,
    },
];

pub enum Mode {
    Prepare { directory: PathBuf, case: Case },
    Run { directory: PathBuf },
    Pg,
}

pub fn case(name: &str) -> Result<Case> {
    CASES
        .iter()
        .copied()
        .chain([PG_CASE])
        .find(|case| case.name == name)
        .ok_or_else(|| "unknown case".into())
}

pub fn parse() -> Result<Option<Mode>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args.as_slice() == ["--help"] || args.as_slice() == ["-h"] {
        eprintln!(
            "用法：item_body_scale --prepare DIR --case compact|wide|payload|history\n      item_body_scale --run DIR\n      item_body_scale --pg-run\nprepare 生成后关闭数据库；run 使用外部 runner 复制的数据库，每进程仅一个样本。PG 需要 postgres feature 和空隔离 WEFT_TEST_DATABASE_URL。标准输出为一个 JSON 报告，阶段标记写入 stderr。"
        );
        return Ok(None);
    }
    if args.len() == 4 && args[0] == "--prepare" && args[2] == "--case" {
        let case = case(&args[3])?;
        require(case.name != "pg", "PG uses --pg-run")?;
        return Ok(Some(Mode::Prepare {
            directory: args[1].clone().into(),
            case,
        }));
    }
    if args.len() == 2 && args[0] == "--run" {
        return Ok(Some(Mode::Run {
            directory: args[1].clone().into(),
        }));
    }
    if args.as_slice() == ["--pg-run"] {
        return Ok(Some(Mode::Pg));
    }
    Err("参数无效；使用 --help 查看固定测量接口".into())
}

pub fn contract(case: Case) -> Value {
    if case.name == "pg" {
        return json!({
            "id": ID, "reference_baseline_revision": BASELINE, "case": PG_CASE,
            "owners": 2, "active_bodies": ACTIVE, "writes_per_owner": PG_EDITS,
            "attempts": ACTIVE * PG_EDITS, "warmup_writes_per_owner": 1,
            "seed_history_edits": 0, "retries": 0, "artificial_lock_holds": false,
            "text": "same deterministic ASCII pattern and trailing single-byte replacements as SQLite; 16 KiB constant body length",
            "concurrency": "two Owners of the same isolated PostgreSQL database; two serial actors, different body IDs; barrier release before 32 writes per client",
            "measurement": "pg_concurrent_hot_edits includes barrier/loop/request construction and all durable replies; initialization, seed and warmup are separate phases",
            "failure_accounting": "attempt all 64 calls, retain failed ordinals, no retries; failed calls or final-text mismatch produce status=failed and nonzero exit after cleanup",
            "resource_scope": "external process CPU/RSS includes seed; do not compare with SQLite run-only cold RSS",
            "sampling": "one isolated empty database per process, external warmup=1 and measured=3, serial formal sampling",
            "scope": "native PostgreSQL only; no network body sync, artificial lock holds or SQL file-size measurement; credentials never enter reports"
        });
    }
    json!({
        "id": ID, "reference_baseline_revision": BASELINE, "case": case, "matrix": CASES,
        "main_space_edges": case.nodes - 1, "active_bodies": ACTIVE,
        "revisit_body_indices": [0, 1, 2, 3, 4, 5, 6, 7, 8, 0],
        "create_batch_nodes": CREATE_BATCH, "directory_page_limit": DIRECTORY_PAGE,
        "raw_page_batch_limit": RAW_PAGE, "hot_edits_per_active_body": HOT_EDITS,
        "concurrent_clients": ACTIVE, "concurrent_edits_per_client": CONCURRENT_EDITS,
        "checkpoint_edits_same_body": CHECKPOINT_EDITS,
        "offline_edits_per_active_body": OFFLINE_EDITS, "offline_reorders": 1,
        "text": "ASCII a..z at byte i = a + ((i*17 + body_index*7) % 26); edit n replaces byte len-1-n with #; n never repeats",
        "history_order": "body-major; initialize one body, then all of its history edits before the next body",
        "command_ids": "deterministic phase/body/ordinal; IDs and peer IDs generated by the product remain random",
        "writes": "one body per durable call, whole text supplied, no optimistic precondition; distinct concurrent writers own distinct bodies",
        "cache_trace": "edit bodies 0 through 8 once each, then revisit 0; baseline has one shared workspace candidate; candidate LRU eviction is established by its own tests and policy, not inferred counters",
        "concurrency": "two async client loops, one native Owner and one serial database actor; two Tokio worker threads",
        "sync": "stable source -> target via authenticated loopback Connect Page and Import; explicit fixture coordinator owns source cursors; no background pairing",
        "offline": "retain source cursors after initial sync; make source-only body edits and reorder while issuing no imports; verify target stayed at its old state; resume from retained cursors",
        "timing": "phases_ms are operation intervals; independently prepared one-shot requests exclude text/request construction; loops include request construction and receipt/progress guards; validation has separate phases; checkpoint SQL observations run between individually timed writes",
        "bytes": "raw blob lengths returned by Page, separately counted on Page and Import legs; SQL LENGTH of persisted BLOBs; body text lengths returned by public get; filesystem metadata len for SQLite/WAL/SHM; no estimated disk IO or HTTP/TCP byte counts",
        "resources": "SQLite run process excludes prepare/seed; includes on-demand text, bounded directory pages, runtime, later 9-body visits, synchronization and validation. PG process includes seed. Cache budget charge is policy accounting, not RSS",
        "sampling": "one case/sample per fresh process, external warmup=1 and measured=3, no concurrent formal samples, no internal warmups or percentiles",
        "clock_alignment": "phase offsets share this fixture's Instant origin; Unix microseconds bracket each phase for an external launch-time anchor; perf_process elapsed_ms has a different origin and must not be equated to fixture offsets",
        "scope": "native SQLite plus a separately labelled fixed PG mode; no OPFS/UI/TLS/WAN or OS cache flush; never compare old-suite percentages"
    })
}
