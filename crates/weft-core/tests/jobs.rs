#![cfg(not(target_arch = "wasm32"))]

use std::{
    process::{Child, Command, Stdio},
    time::Duration,
};
use weft_core::jobs::*;
use weft_storage::Store;

fn request(ns: &str, id: &str, target: &str) -> SubmitJob {
    SubmitJob {
        namespace: ns.into(),
        command_id: id.into(),
        target_node: target.into(),
        steps: 10,
        step_ms: 100,
    }
}

fn config(target: &str, worker: &str) -> JobRuntimeConfig {
    JobRuntimeConfig {
        target_node: target.into(),
        worker_id: worker.into(),
        concurrency: 1,
        lease_ms: 300,
        poll_ms: 20,
    }
}

async fn wait_for(
    jobs: &JobStore<'_>,
    key: &JobKey,
    predicate: impl Fn(&JobSnapshot) -> bool,
) -> JobSnapshot {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let snapshot = jobs.query(key).await.unwrap().unwrap();
            if predicate(&snapshot) {
                return snapshot;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("job state transition timed out")
}

async fn two_runtime_contract(one: &Store, two: &Store, ns: &str) {
    let jobs = one.jobs();
    let target = format!("{ns}-target");
    let first = request(ns, "first", &target);
    let second = request(ns, "second", &target);
    jobs.submit(first.clone()).await.unwrap();
    jobs.submit(second.clone()).await.unwrap();
    let ui_subscription = jobs.subscribe().unwrap();
    let a = JobRuntime::start(jobs.clone(), config(&target, "worker-a")).unwrap();
    let b = JobRuntime::start(two.jobs(), config(&target, "worker-b")).unwrap();
    // Closing an observer must not stop either node-owned worker.
    drop(ui_subscription);
    let first_key = first.key();
    let second_key = second.key();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let (left, right) = tokio::join!(jobs.query(&first_key), jobs.query(&second_key));
            let left = left.unwrap().unwrap();
            let right = right.unwrap().unwrap();
            if left.state == JobState::Running && right.state == JobState::Running {
                assert_ne!(left.worker_id, right.worker_id);
                assert_eq!(left.attempt, 1);
                assert_eq!(right.attempt, 1);
                break;
            }
            assert!(
                !left.state.is_terminal() && !right.state.is_terminal(),
                "workers did not overlap execution"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let left = wait_for(&jobs, &first.key(), |s| s.state.is_terminal()).await;
    let right = wait_for(&jobs, &second.key(), |s| s.state.is_terminal()).await;
    assert_eq!(left.state, JobState::Completed);
    assert_eq!(right.state, JobState::Completed);
    assert_eq!(left.attempt, 1);
    assert_eq!(right.attempt, 1);
    let (a, b) = tokio::join!(a.close(), b.close());
    a.unwrap();
    b.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sqlite_two_independent_pool_workers_execute_in_parallel_after_ui_close() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("parallel.db").display());
    let one = Store::open(&url).await.unwrap();
    let two = Store::open(&url).await.unwrap();
    two_runtime_contract(&one, &two, "parallel").await;
    one.close().await.unwrap();
    two.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn runtime_close_preserves_checkpoint_and_replacement_recovers() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("restart.db").display());
    let store = Store::open(&url).await.unwrap();
    let jobs = store.jobs();
    let target = jobs.node_id().await.unwrap();
    let mut job = request("runtime", "restart", &target);
    job.steps = 30;
    jobs.submit(job.clone()).await.unwrap();
    let runtime = JobRuntime::start(jobs.clone(), config(&target, "before")).unwrap();
    wait_for(&jobs, &job.key(), |s| s.completed_steps >= 1).await;
    let (left, right) = tokio::join!(runtime.close(), runtime.close());
    left.unwrap();
    right.unwrap();
    let stopped = jobs.query(&job.key()).await.unwrap().unwrap();
    assert_eq!(stopped.state, JobState::Running);
    let progress = stopped.completed_steps;
    drop(runtime);
    drop(jobs);
    store.close().await.unwrap();
    tokio::time::sleep(Duration::from_millis(350)).await;
    let reopened = Store::open(&url).await.unwrap();
    let jobs = reopened.jobs();
    assert_eq!(
        jobs.query(&job.key())
            .await
            .unwrap()
            .unwrap()
            .completed_steps,
        progress
    );
    let replacement = JobRuntime::start(jobs.clone(), config(&target, "after")).unwrap();
    let done = wait_for(&jobs, &job.key(), |s| s.state.is_terminal()).await;
    assert_eq!(done.state, JobState::Completed);
    assert_eq!(done.attempt, 2);
    assert_eq!(done.worker_id.as_deref(), Some("after"));
    replacement.close().await.unwrap();
    drop(jobs);
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn runtime_cancels_long_step_and_rejects_unbounded_configuration() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let jobs = store.jobs();
    let mut bad = config("node", "worker");
    bad.concurrency = 17;
    assert!(matches!(
        JobRuntime::start(jobs.clone(), bad),
        Err(JobError::InvalidRequest)
    ));
    let mut job = request("cancel", "long-step", "node");
    job.step_ms = 1000;
    jobs.submit(job.clone()).await.unwrap();
    let runtime = JobRuntime::start(jobs.clone(), config("node", "worker")).unwrap();
    wait_for(&jobs, &job.key(), |s| s.state == JobState::Running).await;
    jobs.cancel(&job.key()).await.unwrap();
    let cancelled = wait_for(&jobs, &job.key(), |s| s.state.is_terminal()).await;
    assert_eq!(cancelled.state, JobState::Cancelled);
    assert_eq!(cancelled.completed_steps, 0);
    runtime.close().await.unwrap();
    drop(jobs);
    store.close().await.unwrap();
}

// Runs only as a child of the bounded multi-process fixture below.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "internal child-process fixture; launched by the multi-process tests"]
async fn jobs_process_worker_entry() {
    if std::env::var("WEFT_JOBS_CHILD").as_deref() != Ok("1") {
        return;
    }
    let url = std::env::var("WEFT_JOBS_CHILD_URL").unwrap();
    let target = std::env::var("WEFT_JOBS_CHILD_TARGET").unwrap();
    let worker = std::env::var("WEFT_JOBS_CHILD_WORKER").unwrap();
    let stop = std::env::var("WEFT_JOBS_CHILD_STOP").unwrap();
    let store = Store::open(&url).await.unwrap();
    let mut settings = config(&target, &worker);
    settings.lease_ms = 1000;
    let runtime = JobRuntime::start(store.jobs(), settings).unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        while !std::path::Path::new(&stop).exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    runtime.close().await.unwrap();
    store.close().await.unwrap();
}

struct Children(Vec<Child>);
impl Drop for Children {
    fn drop(&mut self) {
        for child in &mut self.0 {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn spawn_worker(url: &str, target: &str, worker: &str, stop: &std::path::Path) -> Child {
    Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "jobs_process_worker_entry",
            "--ignored",
            "--nocapture",
        ])
        .env("WEFT_JOBS_CHILD", "1")
        .env("WEFT_JOBS_CHILD_URL", url)
        .env("WEFT_JOBS_CHILD_TARGET", target)
        .env("WEFT_JOBS_CHILD_WORKER", worker)
        .env("WEFT_JOBS_CHILD_STOP", stop)
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap()
}

async fn multiprocess_contract(url: &str, directory: &std::path::Path) {
    let store = Store::open(url).await.unwrap();
    let jobs = store.jobs();
    let namespace = uuid::Uuid::new_v4().to_string();
    let target = format!("process-{namespace}");
    let mut first = request(&namespace, "first", &target);
    first.steps = 40;
    let mut second = request(&namespace, "second", &target);
    second.steps = 40;
    jobs.submit(first.clone()).await.unwrap();
    jobs.submit(second.clone()).await.unwrap();
    let stop = directory.join("stop");
    let mut children = Children(Vec::new());
    for worker in ["process-a", "process-b"] {
        children.0.push(spawn_worker(url, &target, worker, &stop));
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            for child in &mut children.0 {
                assert!(
                    child.try_wait().unwrap().is_none(),
                    "worker exited before overlap"
                );
            }
            let left = jobs.query(&first.key()).await.unwrap().unwrap();
            let right = jobs.query(&second.key()).await.unwrap().unwrap();
            if left.state == JobState::Running && right.state == JobState::Running {
                assert_ne!(left.worker_id, right.worker_id);
                break;
            }
            assert!(
                !left.state.is_terminal() && !right.state.is_terminal(),
                "process workers serialized"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    for key in [first.key(), second.key()] {
        let done = wait_for(&jobs, &key, |s| s.state.is_terminal()).await;
        assert_eq!(done.state, JobState::Completed);
        assert_eq!(done.attempt, 1);
    }
    // Kill the OS process owning a checkpointed job. The replacement/survivor
    // must recover only after the database lease and increment the fence.
    let mut interrupted = request(&namespace, "crash-recover", &target);
    interrupted.steps = 20;
    jobs.submit(interrupted.clone()).await.unwrap();
    let active = wait_for(&jobs, &interrupted.key(), |s| s.completed_steps >= 1).await;
    assert_eq!(active.state, JobState::Running);
    let victim = match active.worker_id.as_deref() {
        Some("process-a") => 0,
        Some("process-b") => 1,
        _ => panic!("unknown child worker"),
    };
    children.0[victim].kill().unwrap();
    children.0[victim].wait().unwrap();
    children.0[victim] = spawn_worker(url, &target, "process-restarted", &stop);
    let recovered = wait_for(&jobs, &interrupted.key(), |s| s.state.is_terminal()).await;
    assert_eq!(recovered.state, JobState::Completed);
    assert_eq!(recovered.attempt, 2);
    assert_eq!(recovered.fencing_token, 2);
    assert_ne!(recovered.worker_id, active.worker_id);
    std::fs::write(&stop, []).unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let mut finished = true;
            for child in &mut children.0 {
                match child.try_wait().unwrap() {
                    Some(status) => assert!(status.success()),
                    None => finished = false,
                }
            }
            if finished {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    drop(children);
    drop(jobs);
    store.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sqlite_two_real_process_workers_execute_concurrently() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("process.db").display());
    multiprocess_contract(&url, dir.path()).await;
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_two_real_process_workers_and_two_pool_runtimes_execute_concurrently() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    Store::migrate(&url).await.unwrap();
    let one = Store::open(&url).await.unwrap();
    let two = Store::open(&url).await.unwrap();
    two_runtime_contract(&one, &two, &uuid::Uuid::new_v4().to_string()).await;
    one.close().await.unwrap();
    two.close().await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    multiprocess_contract(&url, dir.path()).await;
}

#[tokio::test]
async fn database_error_backoff_remains_cancellable() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let jobs = store.jobs();
    // A closed pool reliably returns Database; this test only verifies that claim errors do not terminate workers and shutdown can interrupt retries.
    store.close().await.unwrap();
    assert!(matches!(
        jobs.claim("node", "probe", 300).await,
        Err(JobError::Database)
    ));
    let runtime = JobRuntime::start(jobs, config("node", "backoff")).unwrap();
    // Wait until backoff reaches its two-second cap; shutdown must still finish within one second without waiting for the remaining backoff.
    tokio::time::sleep(Duration::from_millis(3300)).await;
    tokio::time::timeout(Duration::from_secs(1), runtime.close())
        .await
        .expect("database retry must not prevent close")
        .unwrap();
}

// Use a disposable container dedicated to this regression; never stop a shared postgres-fixture or deployed PG instance.
#[cfg(feature = "postgres")]
struct OutageFixture {
    container: String,
    stopped: bool,
}

#[cfg(feature = "postgres")]
impl OutageFixture {
    fn from_environment() -> Self {
        let container = std::env::var("WEFT_JOBS_OUTAGE_CONTAINER")
            .expect("dedicated disposable WEFT_JOBS_OUTAGE_CONTAINER required");
        assert!(
            container.starts_with("weft-d10-e03-outage-")
                && container
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c)),
            "outage probe requires its own named disposable container"
        );
        let label = Command::new("docker")
            .args([
                "inspect",
                "--format",
                "{{ index .Config.Labels \"weft.jobs.outage-fixture\" }}",
                &container,
            ])
            .output()
            .expect("Docker is required for the outage fixture");
        assert!(
            label.status.success() && label.stdout == b"true\n",
            "container must have label weft.jobs.outage-fixture=true"
        );
        Self {
            container,
            stopped: false,
        }
    }

    fn stop(&mut self) {
        // Set this in advance so unwinding after a failure also attempts to restore this specific fixture.
        self.stopped = true;
        assert!(
            Command::new("docker")
                .args(["stop", "--time", "0", &self.container])
                .stdout(Stdio::null())
                .status()
                .unwrap()
                .success()
        );
    }

    fn restore(&mut self) {
        assert!(
            Command::new("docker")
                .args(["start", &self.container])
                .stdout(Stdio::null())
                .status()
                .unwrap()
                .success()
        );
        self.stopped = false;
    }
}

#[cfg(feature = "postgres")]
impl Drop for OutageFixture {
    fn drop(&mut self) {
        if self.stopped {
            let _ = Command::new("docker")
                .args(["start", &self.container])
                .stdout(Stdio::null())
                .status();
        }
    }
}

#[cfg(feature = "postgres")]
async fn wait_rpc_job(
    client: &weft_core::client::Client,
    key: &weft_core::proto::weft::jobs::v1::JobKey,
    predicate: impl Fn(&weft_core::proto::weft::jobs::v1::JobSnapshot) -> bool,
) -> weft_core::proto::weft::jobs::v1::JobSnapshot {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            match client.job_query(key.clone()).await {
                Ok(snapshot) if predicate(&snapshot) => return snapshot,
                Ok(_) => {}
                Err(error) => assert!(
                    matches!(
                        error.code,
                        weft_core::ErrorCode::Unavailable | weft_core::ErrorCode::DeadlineExceeded
                    ),
                    "unexpected query error during recovery: {:?}",
                    error.code
                ),
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("job did not recover on the original live service")
}

/// Before running, set an isolated WEFT_TEST_DATABASE_URL and a container with the dedicated label:
/// WEFT_JOBS_OUTAGE_CONTAINER=weft-d10-e03-outage-...
/// This test stops/starts that container; run with --ignored --exact --nocapture --test-threads=1.
#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "stops a dedicated disposable PG container; explicit outage fixture required"]
async fn postgres_outage_recovers_jobs_without_restarting_service() {
    use uniffi_core::async_runtime::CancellationToken;
    use weft_core::{client::Client, proto::weft::jobs::v1 as wire, service::Owner};

    let mut outage = OutageFixture::from_environment();
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PG fixture URL required");
    Store::migrate(&url).await.unwrap();
    let owner = Owner::open(&url).await.unwrap();
    owner.start_job_workers(2).await.unwrap();
    let pid = std::process::id();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let stop = CancellationToken::new();
    let server = tokio::spawn(weft_core::server::serve_tcp(
        listener,
        owner.clone(),
        stop.clone(),
    ));
    let client = Client::http(&address).unwrap();
    let node = client
        .job_node(wire::NodeRequest::default())
        .await
        .unwrap()
        .node_id;
    let namespace = uuid::Uuid::new_v4().to_string();
    let old_key = wire::JobKey {
        namespace: namespace.clone(),
        command_id: "interrupted".into(),
        ..Default::default()
    };
    client
        .job_submit(wire::SubmitJobRequest {
            key: Some(old_key.clone()).into(),
            target_node: node.clone(),
            steps: 20,
            step_ms: 500,
            ..Default::default()
        })
        .await
        .unwrap();
    let before = wait_rpc_job(&client, &old_key, |s| s.completed_steps >= 1).await;
    assert_eq!(before.state, "running");

    // One worker is executing while another is in the claim loop, covering both database failure paths.
    outage.stop();
    assert!(
        client.job_query(old_key.clone()).await.is_err(),
        "fixture URL must point at the stopped container"
    );
    // Existing connection/pool waits are each bounded by five seconds; stop the database for 12 seconds so both paths return errors.
    // After the fix, stderr should record worker database failures; observing that the listener remains alive is not enough.
    tokio::time::sleep(Duration::from_secs(12)).await;
    assert!(
        !server.is_finished(),
        "service listener exited during the database outage"
    );
    assert_eq!(std::process::id(), pid);
    outage.restore();

    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if let Ok(current) = client.job_node(wire::NodeRequest::default()).await {
                assert_eq!(current.node_id, node);
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("original service did not reconnect to PG");
    let new_key = wire::JobKey {
        namespace,
        command_id: "after-recovery".into(),
        ..Default::default()
    };
    client
        .job_submit(wire::SubmitJobRequest {
            key: Some(new_key.clone()).into(),
            target_node: node,
            steps: 2,
            step_ms: 20,
            ..Default::default()
        })
        .await
        .unwrap();
    let fresh = wait_rpc_job(&client, &new_key, |s| s.state == "completed").await;
    let resumed = wait_rpc_job(&client, &old_key, |s| s.state == "completed").await;
    assert_eq!(fresh.attempt, 1);
    assert!(
        resumed.attempt > before.attempt,
        "recovery must acquire a fresh claim"
    );
    assert!(resumed.fencing_token > before.fencing_token);
    assert_eq!(resumed.completed_steps, 20);
    assert!(!server.is_finished());
    assert_eq!(std::process::id(), pid);
    eprintln!(
        "E03-R1-01 recovered old/new jobs with unchanged service PID {pid}, fence {} -> {}",
        before.fencing_token, resumed.fencing_token
    );
    client.close().await;
    stop.cancel();
    server.await.unwrap().unwrap();
    owner.close().await.unwrap();
}
