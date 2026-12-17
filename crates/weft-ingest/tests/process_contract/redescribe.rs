use crate::support::{Harness, SIZE, WAIT, bytes};
use weft_core::files::CHUNK_SIZE;
use weft_ingest::{
    IncrementalDiscovery, JobSnapshot, JobState, SubmitJob, jobs::PublicationEffect,
};
use weft_storage::items::LocalFileStatus;

async fn run(h: &Harness) -> (SubmitJob, weft_ingest::Result<JobSnapshot>, String) {
    let mut request = h.request("root").await;
    request.incremental = Some(IncrementalDiscovery::Checkpoint(b"before".to_vec()));
    h.runtime.submit(request.clone()).await.unwrap();
    let context = format!("{}:1", request.key.request_id().unwrap()).into_bytes();
    let run = h
        .runtime
        .start(&request.key, h.plugin.clone(), context)
        .await
        .unwrap();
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

async fn assert_resumed(mode: &str, ids: &[&str]) {
    let h = Harness::open(mode, WAIT, SIZE * 4).await;
    let (request, result, events) = run(&h).await;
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
