#![cfg(not(target_arch = "wasm32"))]

mod support;
use std::{
    sync::{Arc, atomic::Ordering::SeqCst},
    time::Duration,
};
use support::TestSource;
use tokio::{sync::oneshot, time::timeout};
use weft_media::*;

const LIMIT: Duration = Duration::from_secs(5);

#[tokio::test]
async fn decoder_interrupts_before_transport_drain_and_does_not_refund_early() {
    let source = Arc::new(TestSource::new(0));
    let session = source.session();
    let reader = BlockingMediaReader::new(session.clone());
    for attempt in 0..3 {
        let generation = session.snapshot().generation;
        let (send, receive) = oneshot::channel();
        let decoder = reader.clone();
        let worker = std::thread::spawn(move || {
            let result = decoder.read_range(generation, 0, &mut [0; 16]);
            send.send(result).unwrap();
        });
        timeout(LIMIT, source.entered.notified()).await.unwrap();
        let expected = if attempt == 2 {
            session.command(MediaCommand::Close).unwrap();
            MediaError::Closed
        } else {
            session
                .command(MediaCommand::Seek {
                    position_us: attempt * 1000,
                })
                .unwrap();
            MediaError::Stale
        };
        assert_eq!(
            timeout(LIMIT, receive).await.unwrap().unwrap(),
            Err(expected)
        );
        worker.join().unwrap();
        assert_eq!(session.snapshot().budget.in_flight, attempt as u32 + 1);
        assert_eq!(source.closes.load(SeqCst), 0);
    }
    source.gate.add_permits(3);
    assert_eq!(
        timeout(LIMIT, session.close()).await.unwrap().unwrap(),
        MediaCloseResult::default()
    );
    assert!(source.read_cancelled.load(SeqCst));
    assert_eq!(source.closes.load(SeqCst), 1);
    assert_eq!(session.snapshot().budget, BudgetUsage::default());
}

#[tokio::test]
async fn interrupting_one_decoder_leaves_another_reader_live() {
    let source = Arc::new(TestSource::new(0));
    let session = source.session();
    let generation = session.snapshot().generation;
    let first = BlockingMediaReader::new(session.clone());
    let second = BlockingMediaReader::new(session.clone());
    let (send, receive) = oneshot::channel();
    let reader = first.clone();
    let worker = std::thread::spawn(move || {
        send.send(reader.read_range(generation, 0, &mut [0; 1]))
            .unwrap();
        assert_eq!(
            reader.read_range(generation, 0, &mut [0; 1]),
            Err(MediaError::Cancelled)
        );
    });
    timeout(LIMIT, source.entered.notified()).await.unwrap();
    first.cancel();
    assert_eq!(
        timeout(LIMIT, receive).await.unwrap().unwrap(),
        Err(MediaError::Cancelled)
    );
    worker.join().unwrap();
    assert_eq!(session.snapshot().budget.in_flight, 1);
    source.gate.add_permits(2);
    let (send, receive) = oneshot::channel();
    let worker = std::thread::spawn(move || {
        let mut output = [0; 2];
        assert_eq!(second.read_range(generation, 3, &mut output), Ok(2));
        send.send(output).unwrap();
    });
    assert_eq!(timeout(LIMIT, receive).await.unwrap().unwrap(), [3, 3]);
    worker.join().unwrap();
    assert_eq!(session.close().await.unwrap(), MediaCloseResult::default());
    assert_eq!(source.closes.load(SeqCst), 1);
}
