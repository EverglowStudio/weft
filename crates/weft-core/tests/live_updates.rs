#![cfg(feature = "postgres")]
use futures::StreamExt;
use std::time::{Duration, Instant};
use weft_core::{client::Client, service::Owner};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn independent_owners_push_commits_without_periodic_reads() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    Owner::migrate(&url).await.unwrap();
    let one = Owner::open(&url).await.unwrap();
    let two = Owner::open(&url).await.unwrap();
    let writer = Client::direct(one.clone());
    let reader = Client::direct(two.clone());
    let mut updates = reader.watch(0, 0);
    let initial = updates.next().await.unwrap().unwrap();
    let mut times = Vec::new();
    for step in 1..=24 {
        let start = Instant::now();
        let added = writer
            .add(uuid::Uuid::new_v4().to_string(), 1)
            .await
            .unwrap();
        let seen = tokio::time::timeout(Duration::from_secs(3), updates.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        times.push(start.elapsed().as_micros());
        assert_eq!(seen, added);
        assert_eq!(seen.revision, initial.revision + step);
    }
    times.sort_unstable();
    println!(
        "D07 command-start-to-other-owner-watch us: samples={} p50={} p95={} max={}",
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
