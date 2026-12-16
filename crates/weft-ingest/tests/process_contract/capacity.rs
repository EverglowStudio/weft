use super::*;
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
};
use tokio::{io::AsyncWriteExt, net::UnixListener};
use weft_core::service::Owner;
use weft_ingest::{ContextPreparation, ProviderCapacity};
use weft_plugin_host::{Attempt, Error as HostError};
use weft_plugin_sdk::{ConnectError, DiscoverRequest, ErrorCode, ReadRequest, Target};
use weft_route::{AcquireRoute, RoutePermit, RouteRuntime, RouteSelection};

#[test]
fn provider_capacity_rejects_empty_inverted_and_oversized_limits() {
    for (global, provider) in [(0, 0), (1, 0), (4, 5), (129, 1), (usize::MAX, usize::MAX)] {
        assert!(ProviderCapacity::new(global, provider).is_err());
    }
    assert_eq!(ProviderCapacity::new(1, 1).unwrap().global(), 1);
    let max = ProviderCapacity::MAX;
    assert_eq!(ProviderCapacity::new(max, max).unwrap().per_provider(), max);
}

fn account_context(account: &'static str) -> ContextPreparation {
    Arc::new(move |attempt, _| {
        Box::pin(async move {
            attempt.bind_account_ref(Some(account)).unwrap();
            Ok(Vec::new())
        })
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn request_capacity_preserves_the_other_accounts_in_flight_read() {
    let h = Harness::open("account-quota", WAIT, SIZE * 4).await;
    let reading = UnixListener::bind(h.marker.with_extension("healthy")).unwrap();
    let healthy = h.request("healthy").await;
    h.runtime.submit(healthy.clone()).await.unwrap();
    let running = h
        .runtime
        .start_with_context(
            &healthy.key,
            h.plugin.clone(),
            account_context(OTHER_ACCOUNT),
        )
        .await
        .unwrap();
    let mut gate = tokio::time::timeout(WAIT, reading.accept())
        .await
        .unwrap()
        .unwrap()
        .0;
    for source in ["limited", "stream-limit", "limited-after-data"] {
        let request = h.request(source).await;
        h.runtime.submit(request.clone()).await.unwrap();
        let error = h
            .runtime
            .start_with_context(
                &request.key,
                h.plugin.clone(),
                account_context(FIXTURE_ACCOUNT),
            )
            .await
            .unwrap()
            .wait()
            .await
            .unwrap_err();
        let mut cause = &error;
        while let weft_ingest::Error::Cleanup { cause: primary, .. } = cause {
            cause = primary;
        }
        assert!(
            matches!(cause, weft_ingest::Error::Provider(HostError::Rpc(rpc))
            if rpc.code == ErrorCode::ResourceExhausted),
            "{error:?}"
        );
        if source == "limited-after-data" {
            let rpc = std::iter::successors(std::error::Error::source(&error), |&err| err.source())
                .find_map(|err| {
                    err.downcast_ref::<ConnectError>()
                        .or_else(|| err.downcast_ref::<Arc<ConnectError>>().map(AsRef::as_ref))
                })
                .expect("the primary RPC error must remain in the source chain");
            assert_eq!(rpc.trailers()["retry-after"], "97");
        }
        let failed = h
            .runtime
            .jobs()
            .query(&request.key)
            .await
            .unwrap()
            .into_full()
            .unwrap();
        assert_eq!(
            (failed.state, failed.published_files),
            (JobState::Failed, 0)
        );
        assert_eq!(failed.failure.unwrap().kind, FailureKind::Provider);
    }
    gate.write_u8(1).await.unwrap();
    let done = running.wait().await.unwrap();
    assert_eq!(
        (done.state, done.published_files, done.published_bytes),
        (JobState::Completed, 1, SIZE)
    );
    println!(
        "PROVIDER_ACCOUNT refused_jobs=3 surviving_jobs=1 published_bytes={}",
        done.published_bytes
    );
    h.host.close().await.unwrap();
    h.close(true).await;
}

fn describe_file() -> DiscoverRequest {
    DiscoverRequest {
        target: "a".into(),
        describe_only: true,
        page_size: 1,
        ..Default::default()
    }
}

#[tokio::test]
async fn reading_a_retired_attempt_leaves_the_successors_account_unbound() {
    let h = Harness::open("normal", WAIT, SIZE * 2).await;
    let old = Attempt::new("account-generation", 1).unwrap();
    let successor = old.supersede(2).unwrap();
    assert!(old.invocation().account_ref.is_none());
    let read = ReadRequest {
        target: Some(Target {
            id: "a".into(),
            version: "v1".into(),
            size: Some(SIZE),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    };
    assert!(matches!(
        h.plugin.read(&old, read, WAIT),
        Err(HostError::StaleAttempt)
    ));
    successor.bind_account_ref(Some(FIXTURE_ACCOUNT)).unwrap();
    let mut response = h
        .plugin
        .discover_stream(&successor, describe_file(), WAIT)
        .unwrap();
    let lease = response
        .message()
        .await
        .unwrap()
        .unwrap()
        .invocation
        .into_option()
        .unwrap();
    assert_eq!(
        (lease.attempt, lease.account_ref.as_deref()),
        (2, Some(FIXTURE_ACCOUNT))
    );
    assert!(response.message().await.unwrap().is_none());
    assert!(old.invocation().account_ref.is_none());
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn admitted_directory_jobs_backpressure_the_full_host_queue() {
    const WIDTH: usize = 16;
    let timeout = Duration::from_secs(120);
    let capacity = ProviderCapacity::new(WIDTH, WIDTH).unwrap();
    let h = Harness::database_config(
        "target-fanout",
        Config {
            provider_capacity: capacity,
            lease_ms: 60_000,
            call_timeout: timeout,
            max_staging_bytes: SIZE * 4,
        },
        None,
    )
    .await;
    let listing = UnixListener::bind(h.marker.with_extension("listing")).unwrap();
    let reading = UnixListener::bind(h.marker.with_extension("read")).unwrap();
    tokio::time::timeout(timeout, async {
        let mut runs = Vec::new();
        for _ in 0..WIDTH {
            let job = h.request("root").await;
            h.runtime.submit(job.clone()).await.unwrap();
            let run = h.runtime.start(&job.key, h.plugin.clone(), Vec::new()).await.unwrap();
            runs.push(run);
        }
        let mut listings = Vec::new();
        for _ in 0..WIDTH {
            listings.push(listing.accept().await.unwrap().0);
        }
        for mut gate in listings {
            gate.write_u8(1).await.unwrap();
        }
        let mut reads = Vec::new();
        for _ in 0..WIDTH {
            reads.push(reading.accept().await.unwrap().0);
        }
        let probe = Attempt::new("external-probe", 1).unwrap();
        loop {
            match h.plugin.discover_stream(&probe, describe_file(), WAIT) {
                Err(HostError::Capacity) => break,
                Ok(mut call) => call.cancel_and_wait().await.unwrap(),
                Err(error) => panic!("unexpected external admission: {error:?}"),
            }
            tokio::task::yield_now().await;
        }
        let waiting = Attempt::new("cancelled-wait", 1).unwrap();
        let mut queued = Box::pin(h.plugin.describe_when_ready(&waiting, describe_file(), WAIT));
        assert!(futures::poll!(queued.as_mut()).is_pending());
        waiting.cancel();
        assert!(matches!(queued.await, Err(HostError::Cancelled)));
        assert!(matches!(
            h.plugin.describe_when_ready(&probe, describe_file(), Duration::from_millis(10)).await,
            Err(HostError::Timeout)
        ));

        std::fs::write(h.marker.with_extension("released"), []).unwrap();
        for mut gate in reads {
            gate.write_u8(1).await.unwrap();
        }
        for run in runs {
            let done = run.wait().await.unwrap();
            assert_eq!(
                (done.state, done.published_files, done.published_bytes),
                (JobState::Completed, WIDTH as u64, WIDTH as u64 * FANOUT_BYTES),
            );
        }
        let events = std::fs::read_to_string(&h.marker).unwrap();
        let calls = events.lines().filter(|line| *line == "read").count();
        assert_eq!(calls, WIDTH * WIDTH);
        println!(
            "PROVIDER_FANOUT jobs={WIDTH} active_reads={WIDTH} full_host_queue={} reads={calls} published_files={} published_bytes={}",
            weft_plugin_sdk::MAX_QUEUED, WIDTH * WIDTH, (WIDTH * WIDTH) as u64 * FANOUT_BYTES,
        );
    })
    .await
    .expect("all admitted jobs must complete after the reads resume");
    h.host.close().await.unwrap();
    h.close(false).await;
}

fn route_context(
    routes: &Arc<RouteRuntime>,
    provider: &str,
    permits: &Arc<Mutex<Vec<RoutePermit>>>,
) -> ContextPreparation {
    let (routes, provider, permits) = (routes.clone(), provider.to_owned(), permits.clone());
    Arc::new(move |attempt, stop| {
        let (routes, provider, permits) = (routes.clone(), provider.clone(), permits.clone());
        Box::pin(async move {
            let identity = attempt.invocation();
            let permit = routes
                .acquire(
                    AcquireRoute {
                        plugin_id: provider,
                        request_id: identity.request_id,
                        attempt: identity.attempt,
                        selection: RouteSelection::Direct,
                    },
                    stop,
                )
                .await
                .unwrap();
            let lease = permit.lease();
            let context = format!("{}:{}", lease.request_id, lease.attempt).into_bytes();
            permits.lock().unwrap().push(permit);
            Ok(context)
        })
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn download_check_releases_sql_and_refusal_keeps_the_original_job_retryable() {
    let mut h = Harness::open("normal", WAIT, SIZE * 2).await;
    h.runtime.close().await.unwrap();
    let config = Config {
        provider_capacity: ProviderCapacity::new(1, 1).unwrap(),
        lease_ms: 3_000,
        call_timeout: WAIT,
        max_staging_bytes: SIZE * 2,
    };
    let (checking, mut checks) = tokio::sync::mpsc::unbounded_channel();
    let check: weft_ingest::DownloadAdmission = Arc::new(move || {
        let (decision, result) = std::sync::mpsc::channel();
        checking.send(decision).unwrap();
        result.recv_timeout(WAIT).unwrap()
    });
    h.runtime = IngestRuntime::open_with_hooks(
        h.store.clone(),
        h.files.clone(),
        h.root.path().join("staging"),
        config,
        None,
        Some(check),
    )
    .await
    .unwrap();
    let job = h.request("a").await;
    h.runtime.submit(job.clone()).await.unwrap();
    let first = h
        .runtime
        .start(&job.key, h.plugin.clone(), vec![])
        .await
        .unwrap();
    let decision = tokio::time::timeout(WAIT, checks.recv())
        .await
        .unwrap()
        .unwrap();
    // Another write succeeds while the synchronous check is parked, even on
    // the immediately runnable path that normally retains a claim inspection.
    let other = h.request("a").await;
    tokio::time::timeout(WAIT, h.runtime.submit(other.clone()))
        .await
        .unwrap()
        .unwrap();
    let waiting = h
        .runtime
        .start(&other.key, h.plugin.clone(), vec![])
        .await
        .unwrap();
    decision
        .send(Err(weft_core::ConnectError::resource_exhausted(
            "low space",
        )))
        .unwrap();
    assert!(
        matches!(first.wait().await, Err(weft_ingest::Error::DownloadAdmission(e))
        if e.code == weft_core::ErrorCode::ResourceExhausted)
    );
    // The waiting job reaches the same check after both permits become available.
    checks
        .recv()
        .await
        .unwrap()
        .send(Err(weft_core::ConnectError::resource_exhausted(
            "low space",
        )))
        .unwrap();
    assert!(
        matches!(waiting.wait().await, Err(weft_ingest::Error::DownloadAdmission(e))
        if e.code == weft_core::ErrorCode::ResourceExhausted)
    );
    for key in [&job.key, &other.key] {
        let pending = h
            .runtime
            .jobs()
            .query(key)
            .await
            .unwrap()
            .into_full()
            .unwrap();
        assert_eq!((pending.state, pending.attempt), (JobState::Pending, 0));
    }
    assert!(!h.marker.exists());
    let retry = h
        .runtime
        .start(&job.key, h.plugin.clone(), vec![])
        .await
        .unwrap();
    checks.recv().await.unwrap().send(Ok(())).unwrap();
    let done = retry.wait().await.unwrap();
    assert_eq!((done.state, done.attempt), (JobState::Completed, 1));
    let replay = h
        .runtime
        .start(&job.key, h.plugin.clone(), vec![])
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, replay.wait())
            .await
            .unwrap()
            .unwrap(),
        done
    );
    h.runtime.cancel_and_wait(&other.key).await.unwrap();
    assert!(matches!(
        h.runtime.start(&other.key, h.plugin.clone(), vec![]).await,
        Err(weft_ingest::Error::Job(
            weft_ingest::jobs::JobError::LeaseLost
        ))
    ));
    let media = h.request("b").await;
    h.runtime.submit(media.clone()).await.unwrap();
    let processing = h
        .runtime
        .start_processing(&media.key, h.plugin.clone())
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, processing.wait())
            .await
            .unwrap()
            .unwrap()
            .state,
        JobState::Completed
    );
    assert!(matches!(
        checks.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_job_uses_six_file_slots_while_its_listing_is_open() {
    let config = Config {
        provider_capacity: ProviderCapacity::new(12, 6).unwrap(),
        lease_ms: 30_000,
        call_timeout: Duration::from_secs(60),
        max_staging_bytes: SIZE * 7,
    };
    let h = Harness::database_config("capacity-provider-targets", config, None).await;
    let listing = UnixListener::bind(h.marker.with_extension("listing")).unwrap();
    let reading = UnixListener::bind(h.marker.with_extension("read")).unwrap();
    let mut job = h.request("root").await;
    job.plugin_id.clone_from(&h.plugin.manifest().plugin_id);
    h.runtime.submit(job.clone()).await.unwrap();
    let context = format!("{}:1", job.key.request_id().unwrap()).into_bytes();
    let run = h
        .runtime
        .start(&job.key, h.plugin.clone(), context)
        .await
        .unwrap();
    tokio::time::timeout(WAIT, async {
        let mut listing = listing.accept().await.unwrap().0;
        let mut reads = Vec::new();
        for _ in 0..6 {
            reads.push(reading.accept().await.unwrap().0);
        }
        println!(
            "PROVIDER_TARGETS running_jobs=1 open_listings=1 active_reads={}",
            reads.len()
        );
        reads.pop().unwrap().write_u8(1).await.unwrap();
        reads.push(reading.accept().await.unwrap().0);
        listing.write_u8(1).await.unwrap();
        for mut read in reads {
            read.write_u8(1).await.unwrap();
        }
        let done = run.wait().await.unwrap();
        assert_eq!(
            (done.state, done.published_files, done.published_bytes),
            (JobState::Completed, 7, 7 * SIZE)
        );
    })
    .await
    .expect("six file reads must coexist and hand a slot to the seventh");
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn routed_jobs_read_while_every_provider_listing_is_open() {
    for capacity in [
        ProviderCapacity::default(),
        ProviderCapacity::new(6, 6).unwrap(),
    ] {
        let providers = capacity.global() / capacity.per_provider();
        let config = Config {
            provider_capacity: capacity,
            lease_ms: 30_000,
            call_timeout: Duration::from_secs(60),
            max_staging_bytes: SIZE * (capacity.global() as u64 + 1),
        };
        let h = Harness::database_config("normal", config, None).await;
        assert_eq!(h.host.capacity(), capacity);
        weft_route::ensure_schema(h.store.connection())
            .await
            .unwrap();
        let owner = Owner::open_existing(&format!(
            "sqlite:{}",
            h.root.path().join("jobs.db").display()
        ))
        .await
        .unwrap();
        let routes = weft_route::attach_routes(&owner, None, capacity)
            .await
            .unwrap();
        let permits = Arc::new(Mutex::new(Vec::new()));
        let mut pids = BTreeSet::new();
        let mut listeners = Vec::new();
        let mut runs = Vec::new();
        for index in 0..providers {
            let id = format!("capacity-provider-{index}");
            let marker = h.root.path().join(format!("p{index}"));
            listeners.push(UnixListener::bind(marker.with_extension("listing")).unwrap());
            listeners.push(UnixListener::bind(marker.with_extension("read")).unwrap());
            let plugin = register(&h.host, &id, &marker).await;
            assert!(pids.insert(std::fs::read_to_string(marker.with_extension("pid")).unwrap()));
            for _ in 0..capacity.per_provider() {
                let mut job = h.request("root").await;
                job.plugin_id.clone_from(&id);
                h.runtime.submit(job.clone()).await.unwrap();
                let run = h
                    .runtime
                    .start_with_context(
                        &job.key,
                        plugin.clone(),
                        route_context(&routes, &id, &permits),
                    )
                    .await
                    .unwrap();
                runs.push((job.key, run));
            }
        }
        // Each child holds its listing between pages and its read after the first data frame.
        let mut gates = tokio::time::timeout(WAIT, async {
            let mut gates = Vec::new();
            for listener in listeners {
                for _ in 0..capacity.per_provider() {
                    gates.push(listener.accept().await.unwrap().0);
                }
            }
            gates
        })
        .await
        .expect("all listing and read streams must coexist");
        assert_eq!(routes.status().borrow().active_leases, capacity.global());
        for (key, _) in &runs {
            assert_eq!(
                h.runtime.jobs().query(key).await.unwrap().state(),
                JobState::Running
            );
        }
        let extra = h.request("a").await;
        h.runtime.submit(extra.clone()).await.unwrap();
        let waiting = h
            .runtime
            .start_with_context(
                &extra.key,
                h.plugin.clone(),
                route_context(&routes, &extra.plugin_id, &permits),
            )
            .await
            .unwrap();
        let pending = h
            .runtime
            .jobs()
            .query(&extra.key)
            .await
            .unwrap()
            .into_full()
            .unwrap();
        assert_eq!((pending.state, pending.attempt), (JobState::Pending, 0));
        println!(
            "PROVIDER_CAPACITY processes={} running_jobs={} route_leases={} open_listings={} active_reads={} waiting_jobs=1",
            pids.len(),
            runs.len(),
            routes.status().borrow().active_leases,
            gates.len() / 2,
            gates.len() / 2
        );
        for gate in &mut gates {
            gate.write_u8(1).await.unwrap();
        }
        for (_, run) in runs {
            let done = tokio::time::timeout(WAIT, run.wait())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                (done.state, done.published_files, done.published_bytes),
                (JobState::Completed, 1, SIZE)
            );
        }
        let released = std::mem::take(&mut *permits.lock().unwrap());
        assert_eq!(released.len(), capacity.global());
        for permit in released {
            permit.release().await.unwrap();
        }
        assert_eq!(
            tokio::time::timeout(WAIT, waiting.wait())
                .await
                .unwrap()
                .unwrap()
                .state,
            JobState::Completed
        );
        let last = permits.lock().unwrap().pop().unwrap();
        last.release().await.unwrap();
        tokio::time::timeout(WAIT, routes.status().wait_for(|s| s.active_leases == 0))
            .await
            .unwrap()
            .unwrap();
        owner.close().await.unwrap();
        h.close(false).await;
    }
}
