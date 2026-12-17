use crate::support::{Harness, SIZE, WAIT, bytes};
use weft_core::files::CHUNK_SIZE;
use weft_ingest::{
    IncrementalDiscovery, JobSnapshot, JobState, SubmitJob, jobs::PublicationEffect,
};
use weft_plugin_sdk::ErrorCode;
use weft_storage::items::LocalFileStatus;

async fn run(h: &Harness, mode: &str) -> (SubmitJob, weft_ingest::Result<JobSnapshot>, String) {
    let mut request = h.request("root").await;
    request.incremental = match mode {
        "redescribe-manual" => None,
        "redescribe-backfill" => Some(IncrementalDiscovery::Backfill {
            after: b"lo".to_vec(),
            through: b"hi".to_vec(),
        }),
        _ => Some(IncrementalDiscovery::Checkpoint(b"before".to_vec())),
    };
    let gate = (mode == "redescribe-corrupt")
        .then(|| tokio::net::UnixListener::bind(h.marker.with_extension("damage")).unwrap());
    h.runtime.submit(request.clone()).await.unwrap();
    let context = format!("{}:1", request.key.request_id().unwrap()).into_bytes();
    let run = h
        .runtime
        .start(&request.key, h.plugin.clone(), context)
        .await
        .unwrap();
    if let Some(gate) = gate {
        use tokio::io::AsyncWriteExt;
        // The first writer has drained. Damage its verified block before
        // Describe returns, leaving the recorded high water untouched.
        let (mut peer, _) = tokio::time::timeout(WAIT, gate.accept())
            .await
            .unwrap()
            .unwrap();
        let files = h.runtime.jobs().targets(&request.key, "", 8).await.unwrap();
        let target = files.iter().find(|t| t.source.id == "a").unwrap();
        assert!(target.staged_bytes >= CHUNK_SIZE as u64);
        let path = h
            .root
            .path()
            .join("staging")
            .join(target.stage_name.as_ref().unwrap());
        let mut file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
        std::io::Write::write_all(&mut file, &[0xff]).unwrap();
        file.sync_data().unwrap();
        peer.write_u8(1).await.unwrap();
    }
    let result = tokio::time::timeout(WAIT, run.wait()).await.unwrap();
    let events = std::fs::read_to_string(&h.marker).unwrap();
    (request, result, events)
}

fn trace<'a>(events: &'a str, id: &str) -> Vec<&'a str> {
    let prefix = format!("{id} ");
    events
        .lines()
        .filter_map(|line| line.strip_prefix(&prefix))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_redescribe_resumes_verified_blocks_in_the_same_attempt() {
    assert_resumed("redescribe", &["a"]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_redescribe_is_independent_for_two_files() {
    assert_resumed("redescribe-two", &["a", "b"]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backfill_can_resume_when_retry_describe_failed_before_read() {
    assert_resumed("redescribe-backfill", &["a"]).await;
}

async fn assert_resumed(mode: &str, ids: &[&str]) {
    let h = Harness::open(mode, WAIT, SIZE * 4).await;
    let (request, result, events) = run(&h, mode).await;
    let done = result.unwrap_or_else(|error| panic!("{error:?}\n{events}"));
    assert_eq!(done.request, request);
    assert_eq!((done.state, done.attempt), (JobState::Completed, 1));
    let count = ids.len() as u64;
    assert_eq!(
        (done.published_files, done.published_bytes),
        (count, count * SIZE)
    );
    assert_eq!(done.candidate_checkpoint.as_deref(), Some(&b"after"[..]));
    let jobs = h.runtime.jobs();
    let files = jobs.pending_projections(&request.key, "", 8).await.unwrap();
    assert_eq!(files.len(), ids.len());
    for (index, &id) in ids.iter().enumerate() {
        let offset = (index + 1) * CHUNK_SIZE;
        assert_eq!(
            trace(&events, id),
            [
                "describe 1",
                "read 1 0",
                "describe 2",
                "describe 3",
                &format!("read 3 {offset}"),
            ],
            "{id}"
        );
        let file = files.iter().find(|f| f.source.id == id).unwrap();
        let receipt = file.publication.as_ref().unwrap();
        assert_eq!(receipt.effect, PublicationEffect::Created);
        assert_eq!(receipt.object.source_version, "v1");
        let ready = h
            .store
            .item_local_file(&request.space, &receipt.object.item_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (ready.status, ready.verified_bytes),
            (LocalFileStatus::Ready, SIZE)
        );
        assert_eq!(ready.hash, receipt.object.file.as_ref().unwrap().hash);
        let path = h.files.ready_path(&ready.hash).await.unwrap();
        let actual = std::fs::read(path).unwrap();
        assert_eq!(blake3::hash(&actual).to_hex().as_str(), ready.hash);
        assert!(actual == bytes(index as u64, SIZE as usize));
        jobs.mark_projected(&request.key, &file.key).await.unwrap();
    }
    let compact = h.runtime.compact_completed(&request.key).await.unwrap();
    assert_eq!(compact.candidate_checkpoint, done.candidate_checkpoint);
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_redescribe_respects_retry_after_and_permanent_errors() {
    let calls = ["describe 1", "read 1 0", "describe 2"];
    let wait = assert_stopped("redescribe-wait", &calls).await;
    let rpc = provider_error(&wait);
    assert_eq!(rpc.code, ErrorCode::DeadlineExceeded);
    assert_eq!(rpc.trailers()["retry-after"], "97");
    let hard = assert_stopped("redescribe-hard", &calls).await;
    assert_eq!(provider_error(&hard).code, ErrorCode::NotFound);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_redescribe_requires_a_complete_block_and_pinned_version() {
    let calls = ["describe 1", "read 1 0", "describe 2"];
    let short = assert_stopped("redescribe-short", &calls).await;
    assert_eq!(provider_error(&short).code, ErrorCode::DeadlineExceeded);
    let changed = assert_stopped(
        "redescribe-changed",
        &["describe 1", "read 1 0", "describe 2", "describe 3"],
    )
    .await;
    assert!(matches!(
        changed,
        weft_ingest::Error::Job(weft_ingest::jobs::JobError::SourceChanged)
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_redescribe_cannot_retry_a_third_failure_even_after_more_progress() {
    let mut calls = vec!["describe 1", "read 1 0", "describe 2", "describe 3"];
    let offline = assert_stopped("redescribe-exhausted", &calls).await;
    assert_eq!(provider_error(&offline).code, ErrorCode::Unavailable);
    let resumed = format!("read 3 {CHUNK_SIZE}");
    calls.push(&resumed);
    let interrupted = assert_stopped("redescribe-read-again", &calls).await;
    assert_eq!(provider_error(&interrupted).code, ErrorCode::Unavailable);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovering_a_block_ahead_of_sql_is_not_new_read_progress() {
    use std::io::Write;
    let h = Harness::open("redescribe-recovered", WAIT, SIZE * 4).await;
    let mut request = h.request("root").await;
    request.incremental = Some(IncrementalDiscovery::Checkpoint(b"before".to_vec()));
    let key = &request.key;
    let context = |n: u32| format!("{}:{n}", key.request_id().unwrap()).into_bytes();
    h.runtime.submit(request.clone()).await.unwrap();
    let first = h
        .runtime
        .start(key, h.plugin.clone(), context(1))
        .await
        .unwrap();
    let jobs = h.runtime.jobs();
    let block = CHUNK_SIZE as u64;
    let file = tokio::time::timeout(WAIT, async {
        loop {
            let files = jobs.targets(key, "", 8).await.unwrap();
            if let Some(file) = files
                .into_iter()
                .find(|t| t.source.id == "a" && t.staged_bytes == block)
            {
                break file;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(
        tokio::time::timeout(WAIT, first.pause_and_wait())
            .await
            .unwrap()
            .is_err()
    );
    let file = jobs.target(key, &file.key).await.unwrap();
    assert_eq!((file.staged_bytes, file.high_water_bytes), (block, block));
    // Reproduce a crash after writing a second valid block but before flushing SQL.
    let path = h.root.path().join("staging").join(file.stage_name.unwrap());
    let second = bytes(block, CHUNK_SIZE);
    let append = |path, data: &[u8]| {
        let mut file = std::fs::OpenOptions::new().append(true).open(path).unwrap();
        file.write_all(data).unwrap();
        file.sync_data().unwrap();
    };
    append(path.clone(), &second);
    append(
        path.with_extension("chunks"),
        blake3::hash(&second).as_bytes(),
    );
    let resumed = h
        .runtime
        .start(key, h.plugin.clone(), context(2))
        .await
        .unwrap();
    let result = tokio::time::timeout(WAIT, resumed.wait()).await.unwrap();
    let events = std::fs::read_to_string(&h.marker).unwrap();
    let file = jobs.target(key, &file.key).await.unwrap();
    h.close(result.is_err()).await;
    assert_eq!(
        trace(&events, "a"),
        [
            "describe 0",
            "read 0 0",
            "describe 1",
            &format!("read 1 {}", 2 * block),
            "describe 2"
        ]
    );
    assert_eq!(
        provider_error(&result.unwrap_err()).code,
        ErrorCode::DeadlineExceeded
    );
    assert_eq!(file.high_water_bytes, 2 * block);
    assert!(file.publication.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_corrupt_prefix_never_authorizes_a_final_read_from_zero() {
    let failure = assert_stopped(
        "redescribe-corrupt",
        &["describe 1", "read 1 0", "describe 2", "describe 3"],
    )
    .await;
    assert_eq!(provider_error(&failure).code, ErrorCode::DeadlineExceeded);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manual_imports_and_ordinary_second_read_failures_keep_their_limit() {
    let mut trace = vec!["describe 1", "read 1 0", "describe 2"];
    let manual = assert_stopped("redescribe-manual", &trace).await;
    assert_eq!(provider_error(&manual).code, ErrorCode::DeadlineExceeded);
    let read = format!("read 2 {CHUNK_SIZE}");
    trace.push(&read);
    let failure = assert_stopped("redescribe-second-read", &trace).await;
    assert_eq!(provider_error(&failure).code, ErrorCode::Unavailable);
}

fn provider_error(error: &weft_ingest::Error) -> &weft_plugin_sdk::ConnectError {
    use weft_plugin_host::Error as HostError;
    let mut cause = error;
    while let weft_ingest::Error::Cleanup { cause: primary, .. } = cause {
        cause = primary;
    }
    match cause {
        weft_ingest::Error::Provider(HostError::Rpc(rpc) | HostError::RemoteTimeout(rpc)) => rpc,
        _ => panic!("missing provider error: {error:?}"),
    }
}

async fn assert_stopped(mode: &str, expected: &[&str]) -> weft_ingest::Error {
    let h = Harness::open(mode, WAIT, SIZE * 4).await;
    let (request, result, events) = run(&h, mode).await;
    let jobs = h.runtime.jobs();
    let job = jobs.query(&request.key).await.unwrap().into_full().unwrap();
    let files = jobs.targets(&request.key, "", 8).await.unwrap();
    let file = files.iter().find(|f| f.source.id == "a").unwrap();
    h.close(true).await;
    assert_eq!(trace(&events, "a"), expected, "{mode}");
    assert_eq!(job.request, request);
    assert_eq!((job.state, job.attempt), (JobState::Failed, 1));
    assert_eq!((job.published_files, job.published_bytes), (0, 0));
    assert_eq!(file.source.version, "v1");
    assert!(file.intent.is_none() && file.item_id.is_none() && file.publication.is_none());
    assert_eq!(file.failure.is_none(), mode == "redescribe-wait");
    result.unwrap_err()
}
