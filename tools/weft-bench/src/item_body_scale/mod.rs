mod backend;
mod pg;
mod protocol;
mod report;
mod resources;
mod sqlite;
mod workload;

pub use report::Report;
use serde_json::json;
use std::error::Error;

type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

fn require(condition: bool, message: &'static str) -> Result<()> {
    if condition {
        Ok(())
    } else {
        Err(std::io::Error::other(message).into())
    }
}

pub async fn run(mut report: Report) -> Result<()> {
    let Some(mode) = protocol::parse()? else {
        return Ok(());
    };
    let mut resources = resources::Resources::default();
    let outcome = match mode {
        protocol::Mode::Prepare {
            ref directory,
            case,
        } => sqlite::prepare(directory, case, &mut report, &mut resources).await,
        protocol::Mode::Run { ref directory } => {
            sqlite::measure(directory, &mut report, &mut resources).await
        }
        protocol::Mode::Pg => pg::measure(&mut report, &mut resources).await,
    };
    // Run cleanup before propagating any workload error, including failed setup.
    let cleanup = report.time("final_close", resources.close()).await;
    if let Err(error) = &cleanup {
        eprintln!("资源关闭失败：{error}");
    }
    let mut observed = outcome?;
    cleanup?;
    observed["resource_close"] = resources.evidence()?;
    if let protocol::Mode::Run { ref directory } = mode {
        observed["files_after_final_close"] = workload::files(directory)?;
    }
    let case = protocol::case(
        observed["case"]["name"]
            .as_str()
            .ok_or("report case missing")?,
    )?;
    let passed = observed["status"] == "passed";
    println!(
        "{}",
        serde_json::to_string(&json!({
            "schema_version": 1, "suite": "item_body_scale", "protocol": protocol::contract(case),
            "adapter": backend::capabilities(), "samples": 1, "warmup": 0,
            "pid": std::process::id(), "timing": report.finish()?, "observed": observed,
            "provenance_scope": "reference_baseline_revision identifies the intended comparison, not runtime attestation; external runner must record actual source revision/dirty diff, fork gitlinks, toolchain, profile/features and executable hash",
            "rss_alignment": "origin is set at main entry before runtime construction, after OS process spawn; external 100ms polling may miss short phases/peaks; phase offsets and perf_process elapsed_ms need a launch/main anchor, not assumed equality"
        }))?
    );
    require(
        passed,
        "PG sample failed; actual failures and final-state result are recorded in JSON",
    )
}
