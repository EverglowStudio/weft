//! Native SQLite + generated Connect HTTP contracts, including observable error categories.
#![cfg(not(target_arch = "wasm32"))]

use futures::{StreamExt, stream::BoxStream};
use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use uniffi_core::async_runtime::CancellationToken;
use weft_core::{
    ConnectError, ErrorCode, client::Client, proto::weft::jobs::v1::*, service::Owner,
};

const WAIT: Duration = Duration::from_secs(10);
type States = BoxStream<'static, Result<JobSnapshot, ConnectError>>;

struct Node {
    owner: Arc<Owner>,
    client: Client,
    target: String,
    url: String,
    database: String,
    stop: CancellationToken,
    task: Option<tokio::task::JoinHandle<std::io::Result<()>>>,
    _directory: tempfile::TempDir,
}

impl Node {
    async fn open() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let database = format!("sqlite:{}", directory.path().join("jobs.db").display());
        let owner = Owner::open(&database).await.unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let stop = CancellationToken::new();
        let task = tokio::spawn(weft_core::server::serve_tcp(
            listener,
            owner.clone(),
            stop.clone(),
        ));
        let client = Client::http(&url).unwrap();
        // This successful RPC is also the readiness signal; no startup delay is needed.
        let target = client
            .job_node(NodeRequest::default())
            .await
            .unwrap()
            .node_id;
        assert!(!target.is_empty());
        Self {
            owner,
            client,
            target,
            url,
            database,
            stop,
            task: Some(task),
            _directory: directory,
        }
    }

    fn request(&self, namespace: &str, id: &str) -> SubmitJobRequest {
        SubmitJobRequest {
            key: Some(key(namespace, id)).into(),
            target_node: self.target.clone(),
            steps: 2,
            step_ms: 1,
            ..Default::default()
        }
    }

    async fn close(mut self) {
        assert!(
            !tokio::time::timeout(WAIT, self.client.close())
                .await
                .unwrap()
        );
        idle(&self.owner).await;
        tokio::time::timeout(WAIT, self.owner.close())
            .await
            .unwrap()
            .unwrap();
        self.stop.cancel();
        tokio::time::timeout(WAIT, self.task.take().unwrap())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(self.owner.lifetime().is_cancelled());
        assert_eq!(self.client.stats.calls.load(Ordering::Relaxed), 0);
        assert_eq!(self.client.stats.watches.load(Ordering::Relaxed), 0);
        assert_eq!(self.owner.stats.buffered.load(Ordering::Relaxed), 0);
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        self.stop.cancel();
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

fn key(namespace: &str, id: &str) -> JobKey {
    JobKey {
        namespace: namespace.into(),
        command_id: id.into(),
        ..Default::default()
    }
}

async fn matching(states: &mut States, predicate: impl Fn(&JobSnapshot) -> bool) -> JobSnapshot {
    tokio::time::timeout(WAIT, async {
        loop {
            let state = states
                .next()
                .await
                .expect("watch ended early")
                .expect("watch failed");
            assert!(state.completed_steps <= state.steps);
            if predicate(&state) {
                return state;
            }
        }
    })
    .await
    .expect("job state timed out")
}

async fn ended(states: &mut States) {
    tokio::time::timeout(WAIT, async {
        while let Some(item) = states.next().await {
            item.expect("closing a watch must not turn into an RPC error");
        }
    })
    .await
    .expect("watch did not end");
}

async fn idle(owner: &Owner) {
    // HTTP close has no remote ACK. Observe server cleanup independently.
    tokio::time::timeout(WAIT, async {
        while owner.stats.calls.load(Ordering::Relaxed) != 0
            || owner.stats.watches.load(Ordering::Relaxed) != 0
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("server resources did not return to zero");
}

#[tokio::test]
async fn http_submit_query_list_retry_conflict_and_validation() {
    let node = Node::open().await;
    let client = &node.client;
    let request = node.request("contracts", "a");
    let saved = client.job_submit(request.clone()).await.unwrap();
    assert_eq!(saved.key.as_option(), Some(&key("contracts", "a")));
    assert_eq!(saved.target_node, node.target);
    assert_eq!(
        (saved.steps, saved.step_ms, saved.completed_steps),
        (2, 1, 0)
    );
    assert_eq!(saved.state, "pending");
    assert_eq!(
        (saved.attempt, saved.fencing_token, saved.lease_until_ms),
        (0, 0, 0)
    );
    assert!(saved.worker_id.is_empty() && saved.result.is_empty() && saved.failure.is_empty());
    assert_eq!(
        client.job_query(key("contracts", "a")).await.unwrap(),
        saved
    );
    assert_eq!(client.job_submit(request.clone()).await.unwrap(), saved);

    for changed in [
        SubmitJobRequest {
            steps: 3,
            ..request.clone()
        },
        SubmitJobRequest {
            step_ms: 2,
            ..request.clone()
        },
    ] {
        assert_eq!(
            client.job_submit(changed).await.unwrap_err().code,
            ErrorCode::Aborted
        );
        assert_eq!(
            client.job_query(key("contracts", "a")).await.unwrap(),
            saved
        );
    }
    let second = client
        .job_submit(node.request("contracts", "b"))
        .await
        .unwrap();
    client
        .job_submit(node.request("isolated", "a"))
        .await
        .unwrap();
    let list = |after: &str, limit| JobListRequest {
        namespace: "contracts".into(),
        after_command_id: after.into(),
        limit,
        ..Default::default()
    };
    assert_eq!(
        client.job_list(list("", 1)).await.unwrap().jobs,
        vec![saved.clone()]
    );
    assert_eq!(
        client.job_list(list("a", 64)).await.unwrap().jobs,
        vec![second]
    );
    assert!(
        client
            .job_list(list("b", 64))
            .await
            .unwrap()
            .jobs
            .is_empty()
    );
    assert_eq!(client.job_list(list("", 64)).await.unwrap().jobs.len(), 2);
    assert!(
        client
            .job_list(JobListRequest {
                namespace: "empty".into(),
                limit: 64,
                ..Default::default()
            })
            .await
            .unwrap()
            .jobs
            .is_empty()
    );

    // Literal boundary examples are independent of the storage validator.
    for (steps, step_ms) in [(0, 1), (1001, 1), (1, 0), (1, 1001), (61, 1000)] {
        let invalid = SubmitJobRequest {
            steps,
            step_ms,
            ..node.request("contracts", "invalid")
        };
        assert_eq!(
            client.job_submit(invalid).await.unwrap_err().code,
            ErrorCode::InvalidArgument
        );
    }
    for invalid in [
        SubmitJobRequest {
            key: None.into(),
            ..request.clone()
        },
        SubmitJobRequest {
            target_node: "other-node".into(),
            ..request.clone()
        },
        SubmitJobRequest {
            key: Some(key("", "a")).into(),
            ..request.clone()
        },
        SubmitJobRequest {
            key: Some(key("contracts", "")).into(),
            ..request.clone()
        },
    ] {
        assert_eq!(
            client.job_submit(invalid).await.unwrap_err().code,
            ErrorCode::InvalidArgument
        );
    }
    for invalid in [
        list("", 0),
        list("", 65),
        JobListRequest {
            namespace: "".into(),
            ..list("", 1)
        },
    ] {
        assert_eq!(
            client.job_list(invalid).await.unwrap_err().code,
            ErrorCode::InvalidArgument
        );
    }
    assert_eq!(
        client.job_query(key("", "a")).await.unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        client
            .job_cancel(key("contracts", ""))
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        client
            .job_query(key("contracts", "missing"))
            .await
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
    // Unlike Query's absent Option, Cancel reaches job_rpc::error(NotFound).
    let missing = client
        .job_cancel(key("contracts", "missing"))
        .await
        .unwrap_err();
    assert_eq!(missing.code, ErrorCode::NotFound);
    assert_eq!(missing.message.as_deref(), Some("job not found"));
    let mut watch = client.job_watch(key("contracts", "missing"));
    assert_eq!(
        tokio::time::timeout(WAIT, watch.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
    ended(&mut watch).await;
    assert_eq!(
        client.job_query(key("contracts", "a")).await.unwrap(),
        saved
    );
    node.close().await;
}

#[tokio::test]
async fn http_watch_cancel_completion_and_close_lifecycle() {
    let node = Node::open().await;
    let request = node.request("lifecycle", "pending");
    node.client.job_submit(request.clone()).await.unwrap();
    let mut pending = node.client.job_watch(key("lifecycle", "pending"));
    matching(&mut pending, |s| s.state == "pending").await;
    let cancelled = node
        .client
        .job_cancel(key("lifecycle", "pending"))
        .await
        .unwrap();
    assert_eq!(cancelled.state, "cancelled");
    assert_eq!(cancelled.completed_steps, 0);
    assert_eq!(
        matching(&mut pending, |s| s.state == "cancelled").await,
        cancelled
    );
    assert_eq!(
        node.client
            .job_cancel(key("lifecycle", "pending"))
            .await
            .unwrap(),
        cancelled
    );
    assert_eq!(node.client.job_submit(request).await.unwrap(), cancelled);

    assert_eq!(
        node.owner.start_job_workers(0).await.unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    node.owner.start_job_workers(1).await.unwrap();
    assert_eq!(
        node.owner.start_job_workers(1).await.unwrap_err().code,
        ErrorCode::AlreadyExists
    );
    let running_request = SubmitJobRequest {
        steps: 60,
        step_ms: 1000,
        ..node.request("lifecycle", "running")
    };
    node.client
        .job_submit(running_request.clone())
        .await
        .unwrap();
    let mut running = node.client.job_watch(key("lifecycle", "running"));
    let started = matching(&mut running, |s| s.state == "running").await;
    assert_eq!((started.attempt, started.fencing_token), (1, 1));
    assert!(!started.worker_id.is_empty());
    assert!(started.lease_until_ms > 0);
    assert_eq!(
        node.client
            .job_cancel(key("lifecycle", "running"))
            .await
            .unwrap()
            .state,
        "cancel_requested"
    );
    let cancelled = matching(&mut running, |s| s.state == "cancelled").await;
    assert!(cancelled.completed_steps < cancelled.steps);
    assert_eq!(cancelled.lease_until_ms, 0);
    assert!(cancelled.result.is_empty() && cancelled.failure.is_empty());
    assert_eq!(
        node.client.job_submit(running_request).await.unwrap(),
        cancelled
    );

    // A UI close drops its unpolled streams while the accepted node-owned job continues.
    node.client
        .job_submit(node.request("lifecycle", "complete"))
        .await
        .unwrap();
    assert!(
        !tokio::time::timeout(WAIT, node.client.close())
            .await
            .unwrap()
    );
    ended(&mut pending).await;
    ended(&mut running).await;
    ended(&mut node.client.job_watch(key("lifecycle", "running"))).await;
    assert_eq!(node.client.stats.watches.load(Ordering::Relaxed), 0);
    assert_eq!(
        node.client
            .job_query(key("lifecycle", "running"))
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
    idle(&node.owner).await;

    let observer = Client::http(&node.url).unwrap();
    let mut completion = observer.job_watch(key("lifecycle", "complete"));
    let done = matching(&mut completion, |s| s.state == "completed").await;
    assert_eq!(done.completed_steps, 2);
    assert_eq!(done.result, "2");
    assert_eq!((done.attempt, done.fencing_token), (1, 1));
    assert_eq!(done.lease_until_ms, 0);
    assert!(done.failure.is_empty());
    assert_eq!(
        observer
            .job_cancel(key("lifecycle", "complete"))
            .await
            .unwrap(),
        done
    );
    observer.close().await;
    ended(&mut completion).await;
    idle(&node.owner).await;

    // Owner shutdown also ends a dormant direct reader and retires the service.
    let direct = Client::direct(node.owner.clone());
    let mut owner_watch = direct.job_watch(key("lifecycle", "complete"));
    matching(&mut owner_watch, |_| true).await;
    tokio::time::timeout(WAIT, node.owner.close())
        .await
        .unwrap()
        .unwrap();
    ended(&mut owner_watch).await;
    assert_eq!(
        direct
            .job_query(key("lifecycle", "complete"))
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
    direct.close().await;
    node.close().await;
}

#[tokio::test]
async fn http_subscription_capacity_is_resource_exhausted_and_recovers_after_drop() {
    let node = Node::open().await;
    node.client
        .job_submit(node.request("capacity", "watch"))
        .await
        .unwrap();
    let mut readers = Vec::new();
    // Fill the real Owner's bounded registry without opening 64 HTTP connections.
    for _ in 0..64 {
        let mut reader = node.owner.job_watch(key("capacity", "watch"));
        matching(&mut reader, |_| true).await;
        readers.push(reader);
    }
    let mut rejected = node.client.job_watch(key("capacity", "watch"));
    let error = tokio::time::timeout(WAIT, rejected.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::ResourceExhausted);
    ended(&mut rejected).await;
    drop(readers);
    idle(&node.owner).await;
    let mut recovered = node.client.job_watch(key("capacity", "watch"));
    assert_eq!(matching(&mut recovered, |_| true).await.state, "pending");
    node.client.close().await;
    ended(&mut recovered).await;
    node.close().await;
}

#[tokio::test]
async fn http_storage_faults_preserve_error_categories_and_safe_messages() {
    use sea_orm::{
        ConnectionTrait, Database,
        sea_query::{Alias, Expr, ExprTrait, Query, Table},
    };
    let node = Node::open().await;
    node.client
        .job_submit(node.request("faults", "job"))
        .await
        .unwrap();

    // Exercise a real failed execution snapshot through the public storage API.
    let store = weft_storage::Store::open(&node.database).await.unwrap();
    let jobs = store.jobs();
    let claim = jobs
        .claim(&node.target, "fault-fixture", 3000)
        .await
        .unwrap()
        .unwrap();
    jobs.fail(&claim, weft_core::jobs::JobFailure::Execution)
        .await
        .unwrap();
    let failed = node.client.job_query(key("faults", "job")).await.unwrap();
    assert_eq!(failed.state, "failed");
    assert_eq!(failed.failure, "execution");
    assert!(failed.result.is_empty());
    assert_eq!(failed.lease_until_ms, 0);
    drop(jobs);
    store.close().await.unwrap();

    // Fault injection is confined to this disposable database. Assert the wire
    // contract via HTTP, never call or reproduce the private error mapper.
    let fault = Database::connect(&node.database).await.unwrap();
    fault
        .execute(
            Query::update()
                .table(Alias::new("weft_job"))
                .value(Alias::new("state"), "unsupported-state")
                .and_where(Expr::col(Alias::new("command_id")).eq("job")),
        )
        .await
        .unwrap();
    let schema = node
        .client
        .job_query(key("faults", "job"))
        .await
        .unwrap_err();
    assert_eq!(schema.code, ErrorCode::FailedPrecondition);
    assert_eq!(schema.message.as_deref(), Some("job schema unavailable"));
    fault
        .execute(Table::drop().table(Alias::new("weft_job")))
        .await
        .unwrap();
    let unavailable = node
        .client
        .job_query(key("faults", "job"))
        .await
        .unwrap_err();
    assert_eq!(unavailable.code, ErrorCode::Unavailable);
    assert_eq!(
        unavailable.message.as_deref(),
        Some("job service unavailable")
    );
    fault.close().await.unwrap();
    node.close().await;
}
