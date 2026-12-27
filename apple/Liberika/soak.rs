//! Independent host memory gate. Run this test alone, in real time.
use super::{interval, sample};
use std::{
    path::Path,
    time::{Duration, Instant},
};
use tokio::time::MissedTickBehavior;

#[link(name = "AppKit", kind = "framework")]
unsafe extern "C" {
    fn weft_test_footprint() -> u64;
}

fn footprint() -> u64 {
    // SAFETY: the test-only macOS shim reads its own process, takes no
    // pointers and returns zero if the system rejects the query.
    let bytes = unsafe { weft_test_footprint() };
    assert_ne!(bytes, 0);
    bytes
}

fn median(samples: &[(u64, u64)], end: u64) -> u64 {
    let mut window = Vec::with_capacity(600);
    for &(second, bytes) in samples {
        if (end - 600..end).contains(&second) {
            assert_eq!(second, end - 600 + window.len() as u64, "uneven sampling");
            window.push(bytes);
        }
    }
    assert_eq!(window.len(), 600, "missing samples through {end}s");
    window.sort_unstable();
    window[299].midpoint(window[300])
}

#[test]
fn memory_windows_exclude_warmup_and_use_the_actual_end() {
    let samples: Vec<_> = (0..7203)
        .map(|s| {
            (
                s,
                match s {
                    1200..1500 => 90,
                    1500..1800 => 110,
                    6603..7203 => 111,
                    _ => 900,
                },
            )
        })
        .collect();
    assert_eq!(median(&samples, 1800), 100);
    assert_eq!(median(&samples, 7203), 111);
    assert!(footprint() > 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires two hours and an 1800-second HEVC 4K60 movie with ASS"]
async fn two_hour_playback() {
    let path = std::env::var_os("WEFT_UHD_MOVIE").unwrap();
    assert_eq!(std::env::var("WEFT_UHD_SECONDS").unwrap(), "1800");
    let mut passed = true;
    let start = Instant::now();
    let mut readings = Vec::new();
    let mut timer = interval(Duration::from_secs(1));
    timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
    for lap in 1..=4 {
        let playback = sample(Path::new(&path), 1800, 200, false);
        tokio::pin!(playback);
        loop {
            tokio::select! {
                ok = &mut playback => {
                    passed &= ok;
                    break;
                }
                _ = timer.tick() => {
                    let second = start.elapsed().as_secs();
                    let bytes = footprint();
                    println!("soak lap={lap} seconds={second} footprint_bytes={bytes}");
                    readings.push((second, bytes));
                }
            }
        }
    }
    let duration = start.elapsed().as_secs();
    assert!(duration >= 7200);
    let reference = median(&readings, 1800);
    let last = median(&readings, duration);
    let peak = readings.iter().map(|&(_, bytes)| bytes).max().unwrap();
    println!("soak seconds={duration} reference={reference} last={last} peak={peak}");
    assert!(
        last * 10 <= reference * 11,
        "physical footprint grew over 10%"
    );
    assert!(passed, "one or more 30-minute playback checks failed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the 12-second HEVC 4K60 movie with ASS and Metal"]
async fn releases_surfaces_across_repeated_opens() {
    let path = std::env::var_os("WEFT_UHD_MOVIE").unwrap();
    assert_eq!(std::env::var("WEFT_UHD_SECONDS").unwrap(), "12");
    let mut passed = true;
    for lap in 1..=8 {
        passed &= sample(Path::new(&path), 12, 200, false).await;
        println!("reopen lap={lap} closed_bytes={}", footprint());
    }
    assert!(
        passed,
        "one or more surface lifetimes or playback checks failed"
    );
}
