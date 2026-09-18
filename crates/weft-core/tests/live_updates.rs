#![cfg(feature = "postgres")]
use futures::StreamExt;
use std::time::{Duration, Instant};
use weft_core::{
    client::Client,
    proto::weft::documents::v1::{DocumentKey, EditRequest},
    service::Owner,
};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn independent_owners_push_commits_without_periodic_reads() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    Owner::migrate(&url).await.unwrap();
    let one = Owner::open(&url).await.unwrap();
    let two = Owner::open(&url).await.unwrap();
    let writer = Client::direct(one.clone());
    let reader = Client::direct(two.clone());
    let key = DocumentKey {
        app_id: "platform".into(),
        workspace_id: uuid::Uuid::new_v4().to_string(),
        document_id: "live-updates".into(),
        ..Default::default()
    };
    let mut updates = reader.doc_watch(key.clone());
    let initial = updates.next().await.unwrap().unwrap();
    let mut current = initial.clone();
    let mut times = Vec::new();
    for step in 1u64..=24 {
        let start = Instant::now();
        let added = writer
            .doc_edit(EditRequest {
                key: Some(key.clone()).into(),
                command_id: uuid::Uuid::new_v4().to_string(),
                expected_version: current.version.clone(),
                text: step.to_string(),
                ..Default::default()
            })
            .await
            .unwrap();
        let seen = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let seen = updates.next().await.unwrap().unwrap();
                // Ignore cached heartbeat snapshots; only a committed update can advance head.
                if seen.head >= initial.head + step {
                    break seen;
                }
            }
        })
        .await
        .unwrap();
        times.push(start.elapsed().as_micros());
        assert!(added.durable && added.applied);
        assert_eq!(seen, *added.snapshot.as_option().unwrap());
        assert_eq!(seen.head, initial.head + step);
        assert_eq!(seen.text, step.to_string());
        current = seen;
    }
    times.sort_unstable();
    println!(
        "Document command-start-to-other-owner-watch us: samples={} p50={} p95={} max={}",
        times.len(),
        times[11],
        times[22],
        times[23]
    );
    drop(updates);
    reader.close().await;
    writer.close().await;
    tokio::time::timeout(Duration::from_secs(3), one.close())
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), two.close())
        .await
        .unwrap()
        .unwrap();
}
