use crate::support::{Harness, SIZE, WAIT, bytes};
use weft_core::files::CHUNK_SIZE;
use weft_ingest::{IncrementalDiscovery, JobState, jobs::PublicationEffect};
use weft_storage::items::LocalFileStatus;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_redescribe_resumes_verified_blocks_in_the_same_attempt() {
    let h = Harness::open("redescribe", WAIT, SIZE * 4).await;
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
    let done = result.unwrap_or_else(|error| panic!("{error:?}\n{events}"));
    assert_eq!(done.request, request);
    assert_eq!((done.state, done.attempt), (JobState::Completed, 1));
    assert_eq!((done.published_files, done.published_bytes), (1, SIZE));
    assert_eq!(done.candidate_checkpoint.as_deref(), Some(&b"after"[..]));
    assert_eq!(
        events
            .lines()
            .filter(|v| v.starts_with("a "))
            .collect::<Vec<_>>(),
        [
            "a describe 1",
            "a read 1 0",
            "a describe 2",
            "a describe 3",
            &format!("a read 3 {CHUNK_SIZE}")
        ]
    );
    let jobs = h.runtime.jobs();
    let files = jobs.pending_projections(&request.key, "", 8).await.unwrap();
    assert_eq!(files.len(), 1);
    let receipt = files[0].publication.as_ref().unwrap();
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
    let path = h.files.ready_path(&ready.hash).await.unwrap();
    let actual = std::fs::read(path).unwrap();
    assert_eq!(blake3::hash(&actual).to_hex().as_str(), ready.hash);
    assert!(actual == bytes(0, SIZE as usize));
    h.close(false).await;
}
