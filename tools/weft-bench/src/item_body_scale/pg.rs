use super::{Report, Result, resources::Resources};
use serde_json::Value;

#[cfg(not(feature = "postgres"))]
pub async fn measure(_report: &mut Report, _resources: &mut Resources) -> Result<Value> {
    Err("--pg-run requires building weft-bench with --features postgres".into())
}

#[cfg(feature = "postgres")]
pub async fn measure(report: &mut Report, resources: &mut Resources) -> Result<Value> {
    use super::{backend, protocol, workload};
    use serde_json::json;
    let url = std::env::var("WEFT_TEST_DATABASE_URL")
        .map_err(|_| "--pg-run requires an empty isolated WEFT_TEST_DATABASE_URL")?;
    super::require(
        url.starts_with("postgres:") || url.starts_with("postgresql:"),
        "--pg-run requires PostgreSQL",
    )?;
    report
        .time("pg_initialize_empty", backend::initialize_empty_pg(&url))
        .await?;
    let left_owner = report
        .time("pg_first_owner_open", resources.open(&url))
        .await?;
    let left = resources.direct(left_owner.clone());
    let mut fixture = report
        .time(
            "pg_seed_organization",
            workload::seed_organization(&left, protocol::PG_CASE),
        )
        .await?;
    report
        .time("pg_seed_bodies", workload::seed_bodies(&left, &fixture))
        .await?;
    let directory = report
        .time(
            "pg_seed_directory_verify",
            workload::directory(&left, &fixture, 0),
        )
        .await?;
    fixture.initial_directory_digest = directory["blake3"]
        .as_str()
        .ok_or("missing PG directory digest")?
        .into();
    let right_owner = report
        .time("pg_second_owner_open", resources.open(&url))
        .await?;
    let right = resources.direct(right_owner);
    drop(url);
    report
        .time("pg_warm_owners", async {
            backend::edit(&left, workload::request(&fixture, 0, 1, "pg-warm", 0)?).await?;
            backend::edit(&right, workload::request(&fixture, 1, 1, "pg-warm", 0)?).await?;
            Ok(())
        })
        .await?;
    let barrier = tokio::sync::Barrier::new(protocol::ACTIVE);
    let (a, b) = report
        .time("pg_concurrent_hot_edits", async {
            let (a, b) = tokio::join!(
                writer(&left, &fixture, 0, &barrier),
                writer(&right, &fixture, 1, &barrier)
            );
            Ok((a?, b?))
        })
        .await?;
    let expected = [a.final_edits, b.final_edits];
    // Do not hide operation failures behind an early return: preserve all 64
    // attempts and verify the last successfully acknowledged full text.
    let final_state_ok = report
        .time("pg_final_verify", async {
            let left_bodies = workload::verify_active(&left, &fixture, &expected).await;
            let right_bodies = workload::verify_active(&right, &fixture, &expected).await;
            let counts =
                backend::verify_counts(&left, &fixture.space, protocol::PG_CASE.nodes).await;
            Ok(left_bodies.is_ok() && right_bodies.is_ok() && counts.is_ok())
        })
        .await?;
    let attempts = a.attempts + b.attempts;
    let failed = a.failed_ordinals.len() + b.failed_ordinals.len();
    let passed = attempts == protocol::ACTIVE * protocol::PG_EDITS && failed == 0 && final_state_ok;
    Ok(
        json!({"status": if passed { "passed" } else { "failed" }, "mode": "pg-run", "case": protocol::PG_CASE,
        "owners": 2, "attempts": attempts, "successes": a.successes + b.successes, "failures": failed,
        "writers": [a, b], "final_active_bodies_exact": final_state_ok,
        "warmup_writes_per_owner": 1,
        "concurrency": "two independent native Owners and pools, one serial database actor per Owner, different document Items in the same space, barrier release then 32 sequential writes per Owner",
        "baseline_cache_boundary": "warming the second Owner advances the shared organization row, invalidating the first Owner's shared-space candidate; no assumption that both baseline caches remain hot",
        "artificial_lock_holds": false, "retries": 0,
        "resource_scope": "PG process CPU/RSS includes schema initialization, seed, warmup, measured writes, validation and close; not comparable to SQLite cold-process RSS"}),
    )
}

#[cfg(feature = "postgres")]
#[derive(serde::Serialize)]
struct Writer {
    body_index: usize,
    attempts: usize,
    successes: usize,
    failed_ordinals: Vec<usize>,
    final_edits: usize,
    elapsed_ms: f64,
}

#[cfg(feature = "postgres")]
async fn writer(
    client: &super::backend::Client,
    fixture: &super::workload::Fixture,
    body: usize,
    barrier: &tokio::sync::Barrier,
) -> Result<Writer> {
    use super::{backend, protocol, workload};
    barrier.wait().await;
    let started = std::time::Instant::now();
    let mut result = Writer {
        body_index: body,
        attempts: 0,
        successes: 0,
        failed_ordinals: Vec::new(),
        final_edits: 1,
        elapsed_ms: 0.0,
    };
    for ordinal in 0..protocol::PG_EDITS {
        let request = workload::request(fixture, body, ordinal + 2, "pg-concurrent", ordinal)?;
        result.attempts += 1;
        match backend::edit(client, request).await {
            Ok(_) => {
                result.successes += 1;
                result.final_edits = ordinal + 2;
            }
            Err(_) => result.failed_ordinals.push(ordinal),
        }
    }
    result.elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
    Ok(result)
}
