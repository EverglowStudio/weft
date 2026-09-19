#![cfg(feature = "postgres")]
mod support;
use futures::StreamExt;
use std::time::{Duration, Instant};
use weft_core::{client::Client, items::*, service::Owner};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn independent_owners_push_commits_without_periodic_reads() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    Owner::migrate(&url).await.unwrap();
    let one = Owner::open(&url).await.unwrap();
    let two = Owner::open(&url).await.unwrap();
    let writer = Client::direct(one.clone());
    let reader = Client::direct(two.clone());
    let space = support::space(&uuid::Uuid::new_v4().to_string());
    let key = support::create_document(&writer, &space, "live-updates").await;
    let mut updates = reader.item_body_watch(key.clone());
    let initial = updates.next().await.unwrap().unwrap();
    let mut current = initial.clone();
    let mut times = Vec::new();
    for step in 1u64..=24 {
        let start = Instant::now();
        let added = writer
            .item_body_edit(EditItemBody {
                key: key.clone(),
                command_id: uuid::Uuid::new_v4().to_string(),
                expected_version: Some(current.state.applied_version.clone()),
                text: step.to_string(),
            })
            .await
            .unwrap();
        let seen = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let seen = updates.next().await.unwrap().unwrap();
                // Ignore cached heartbeat snapshots; only a committed update can advance head.
                if seen.state.head >= initial.state.head + step {
                    break seen;
                }
            }
        })
        .await
        .unwrap();
        times.push(start.elapsed().as_micros());
        assert!(added.receipt.durable && added.receipt.applied);
        assert_eq!(seen, added.snapshot);
        assert_eq!(seen.state.head, initial.state.head + step);
        assert_eq!(seen.text, Some(step.to_string()));
        current = seen;
    }
    times.sort_unstable();
    println!(
        "Item body command-start-to-other-owner-watch us: samples={} p50={} p95={} max={}",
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
