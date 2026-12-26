//! Bounding, UTF-8 byte eviction, restricted-field rejection, and R13 revoke
//! tests for `ClientLogRing` and `ClientLogRingLayer`.

use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};
use tracing_subscriber::prelude::*;
use weft_host_logging::{ClientLogEntry, ClientLogRing, ClientLogRingLayer, MAX_FIELD_BYTES};

#[test]
fn ring_bounds_entries_and_bytes_evicting_oldest_and_revoking_completely() {
    let clock = Arc::new(AtomicU64::new(100));
    let clock_reader = Arc::clone(&clock);
    let ring = ClientLogRing::with_clock(3, 120, move || clock_reader.fetch_add(10, Ordering::Relaxed));

    // Entry count cap (3) evicts oldest entries.
    for i in 0..5 {
        ring.push_event("INFO", "weft::ui", format!("msg-{i}"), BTreeMap::new());
    }
    let snap = ring.snapshot();
    assert_eq!(snap.entries.len(), 3);
    assert_eq!(snap.dropped, 2);
    assert_eq!(
        snap.entries
            .iter()
            .map(|e| e.message.as_str())
            .collect::<Vec<_>>(),
        vec!["msg-2", "msg-3", "msg-4"]
    );
    assert_eq!(snap.entries[0].timestamp_ms, 120);

    // Byte budget cap evicts older entries until new entry fits.
    ring.push_event("INFO", "weft::ui", "x".repeat(95), BTreeMap::new());
    let snap = ring.snapshot();
    assert_eq!(snap.entries.len(), 1);
    assert!(snap.bytes <= 120);
    assert_eq!(snap.dropped, 5);

    // Single oversized entry is dropped without wiping existing valid entry.
    ring.push_event("INFO", "weft::ui", "y".repeat(200), BTreeMap::new());
    let snap = ring.snapshot();
    assert_eq!(snap.entries.len(), 1);
    assert_eq!(snap.dropped, 6);

    // UTF-8 messages exceeding MAX_FIELD_BYTES are truncated cleanly on char boundaries.
    let big_ring = ClientLogRing::new(4, 16 * 1024);
    big_ring.push_event("INFO", "trove::ui", "测".repeat(1000), BTreeMap::new());
    let big_snap = big_ring.snapshot();
    assert_eq!(big_snap.entries.len(), 1);
    assert!(big_snap.entries[0].message.len() <= MAX_FIELD_BYTES);

    // Restricted field name is rejected fail-closed.
    let mut restricted = BTreeMap::new();
    restricted.insert("token".to_owned(), "SUPER_SECRET".to_owned());
    ring.push_event("INFO", "weft::ui", "blocked", restricted);
    assert_eq!(ring.rejected(), 1);
    assert_eq!(ring.len(), 1);

    // R13 revoke immediately wipes all entries, zeroes counters, and advances generation.
    ring.revoke();
    let revoked = ring.snapshot();
    assert!(revoked.entries.is_empty());
    assert_eq!(revoked.bytes, 0);
    assert_eq!(revoked.dropped, 0);
    assert_eq!(revoked.rejected, 0);
    assert_eq!(revoked.revoked_generation, 1);
}

#[test]
fn layer_filters_targets_and_rejects_restricted_fields_before_formatting() {
    let ring = ClientLogRing::new(16, 16 * 1024);
    let layer = ClientLogRingLayer::new(ring.clone());
    let subscriber = tracing_subscriber::registry().with(layer);
    let dispatch = tracing::Dispatch::new(subscriber);

    tracing::dispatcher::with_default(&dispatch, || {
        tracing::debug!(target: "unrelated::noisy", seq = 1_u64, "ignored");
        tracing::debug!(target: "rust_state::breadcrumb", schema = "demo/v1", seq = 7_u64, "transition");
        tracing::warn!(target: "trove::ui", password = "secret", "must reject");
        tracing::info!(target: "weft::sync", bytes = &b"raw-secret"[..], "redacted bytes");
    });

    let snap = ring.snapshot();
    assert_eq!(snap.rejected, 1);
    assert_eq!(snap.entries.len(), 2);
    assert_eq!(snap.entries[0].target, "rust_state::breadcrumb");
    assert_eq!(snap.entries[0].level, "DEBUG");
    assert_eq!(snap.entries[0].message, "transition");
    assert_eq!(snap.entries[0].fields.get("schema").map(String::as_str), Some("demo/v1"));
    assert_eq!(snap.entries[0].fields.get("seq").map(String::as_str), Some("7"));
    assert_eq!(snap.entries[1].fields.get("bytes").map(String::as_str), Some("<bytes:10>"));
    let _entry: ClientLogEntry = snap.entries[0].clone();
}
