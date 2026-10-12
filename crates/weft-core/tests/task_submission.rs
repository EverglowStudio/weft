#![cfg(not(target_arch = "wasm32"))]

use std::{
    cell::Cell,
    mem::size_of_val,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

use futures::{channel::oneshot, future::pending, poll};
use uniffi_core::async_runtime::{TaskError, current_context};

const PAYLOAD_BYTES: usize = 128 * 1024;

struct LargeCapture {
    bytes: [u8; PAYLOAD_BYTES],
    dropped: Arc<AtomicUsize>,
}

impl LargeCapture {
    fn checksum(&self) -> usize {
        self.bytes.iter().map(|&byte| usize::from(byte)).sum()
    }
}

impl Drop for LargeCapture {
    fn drop(&mut self) {
        self.dropped.fetch_add(1, Ordering::SeqCst);
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
}

#[test]
fn large_future_submission_preserves_output_and_drop() {
    let executor = runtime();
    let dropped = Arc::new(AtomicUsize::new(0));
    let ran = Arc::new(AtomicBool::new(false));
    let task_ran = ran.clone();
    let payload = LargeCapture {
        bytes: [7; PAYLOAD_BYTES],
        dropped: dropped.clone(),
    };
    let future = async move {
        task_ran.store(true, Ordering::SeqCst);
        tokio::task::yield_now().await;
        Cell::new(payload.checksum())
    };
    // Submit the inline future itself, not a pre-boxed buffer or future.
    assert!(size_of_val(&future) >= PAYLOAD_BYTES);
    let handle = {
        let _entered = executor.enter();
        weft_core::spawn(future)
    };
    assert!(!ran.load(Ordering::SeqCst));
    assert_eq!(dropped.load(Ordering::SeqCst), 0);
    assert_eq!(
        executor.block_on(handle.wait()).unwrap().get(),
        7 * PAYLOAD_BYTES
    );
    assert!(ran.load(Ordering::SeqCst));
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
}

#[test]
fn cancel_before_first_poll_drops_large_future_once() {
    let executor = runtime();
    let dropped = Arc::new(AtomicUsize::new(0));
    let ran = Arc::new(AtomicBool::new(false));
    let task_ran = ran.clone();
    let payload = LargeCapture {
        bytes: [7; PAYLOAD_BYTES],
        dropped: dropped.clone(),
    };
    let future = async move {
        task_ran.store(true, Ordering::SeqCst);
        tokio::task::yield_now().await;
        payload.checksum()
    };
    assert!(size_of_val(&future) >= PAYLOAD_BYTES);
    let handle = {
        let _entered = executor.enter();
        weft_core::spawn(future)
    };
    handle.cancel();
    handle.cancel();
    assert_eq!(
        executor.block_on(handle.cancel_and_wait()),
        Err(TaskError::Cancelled)
    );
    assert!(!ran.load(Ordering::SeqCst));
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
}

#[test]
fn cancellation_waits_for_large_future_drop_and_registered_cleanup() {
    let executor = runtime();
    let dropped = Arc::new(AtomicUsize::new(0));
    let cleaned = Arc::new(AtomicUsize::new(0));
    let cleanup_done = cleaned.clone();
    let (started, ready) = oneshot::channel();
    let (cleanup_started, cleanup_ready) = oneshot::channel();
    let (release, gate) = oneshot::channel();
    let payload = LargeCapture {
        bytes: [7; PAYLOAD_BYTES],
        dropped: dropped.clone(),
    };
    let future = async move {
        current_context()
            .unwrap()
            .defer_cleanup(async move {
                cleanup_started.send(()).unwrap();
                gate.await.unwrap();
                cleanup_done.fetch_add(1, Ordering::SeqCst);
            })
            .unwrap();
        started.send(()).unwrap();
        pending::<()>().await;
        payload.checksum()
    };
    assert!(size_of_val(&future) >= PAYLOAD_BYTES);
    let handle = {
        let _entered = executor.enter();
        weft_core::spawn(future)
    };
    executor.block_on(async {
        ready.await.unwrap();
        let mut closed = Box::pin(handle.cancel_and_wait());
        assert!(poll!(&mut closed).is_pending());
        cleanup_ready.await.unwrap();
        assert_eq!(dropped.load(Ordering::SeqCst), 1);
        assert_eq!(cleaned.load(Ordering::SeqCst), 0);
        assert!(poll!(&mut closed).is_pending());
        release.send(()).unwrap();
        assert_eq!(closed.await, Err(TaskError::Cancelled));
        assert_eq!(dropped.load(Ordering::SeqCst), 1);
        assert_eq!(cleaned.load(Ordering::SeqCst), 1);
    });
}
