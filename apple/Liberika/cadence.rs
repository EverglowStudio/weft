//! Host-side timing probe. Count successful new picture uploads separately
//! from repeat draws. Neither the physical display nor speaker is observed.
use super::*;
use objc2_quartz_core::CAMetalLayer;
use std::{fmt::Write, path::Path};
use tokio::time::{MissedTickBehavior, interval, timeout};

#[path = "audio_probe.rs"]
mod audio_probe;
#[path = "soak.rs"]
mod soak;

// One wave fits within a second. A separate all-at-once probe measures
// rejection by the normal collision policy. Never turn on stacking.
const INTERVAL: u64 = 14;

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Visible {
    placed: usize,
    wave: u64,
    ids: [u64; 4],
    overlaps: usize,
}

impl Visible {
    pub(super) fn measure(
        frame: Option<&erika::danmaku::DanmakuFrameLayout>,
        placed: usize,
    ) -> Self {
        let mut seen = Self {
            placed,
            ..Self::default()
        };
        let Some(frame) = frame else { return seen };
        let mut rows = [None::<(f32, f32)>; 256];
        for item in &frame.items {
            if item.opacity <= 0.
                || item.x >= frame.viewport.width as f32
                || item.x + item.width <= 0.
                || item.y >= frame.viewport.height as f32
                || item.y + item.height <= 0.
            {
                continue;
            }
            let Some(row) = rows.get_mut(item.track_index) else {
                continue;
            };
            let right = item.x + item.width;
            if row.is_some_and(|(x, end)| x < right && item.x < end) {
                seen.overlaps += 1;
            }
            *row = Some((item.x, right));
            // Combining tracks reassigns XML ids. The probe writes a distinct
            // codepoint per comment in each non-overlapping wave.
            seen.wave = 1 + frame.media_time.as_secs().saturating_sub(1) / INTERVAL * INTERVAL;
            if let Some(id) = item
                .text
                .chars()
                .next()
                .map(|c| c as usize)
                .and_then(|c| c.checked_sub(0x4e00))
                .filter(|id| *id < 256)
            {
                seen.ids[id / 64] |= 1 << (id % 64);
            }
        }
        seen
    }
}

fn delay_ms(id: usize, count: usize, burst: bool) -> u64 {
    if burst {
        0
    } else {
        (id / (count / 5)) as u64 * 200
    }
}

fn overlay(count: usize, seconds: u64, burst: bool) -> Option<String> {
    if count == 0 {
        return None;
    }
    let mut text = String::from("<i>");
    for second in (1..seconds - 1).step_by(INTERVAL as usize) {
        for id in 0..count {
            write!(
                text,
                r#"<d p="{second}.{:03},1,25,16777215,0,0,0,{}">{}</d>"#,
                delay_ms(id, count, burst),
                second * 1000 + id as u64,
                char::from_u32(0x4e00 + id as u32).unwrap()
            )
            .unwrap();
        }
    }
    text.push_str("</i>");
    Some(text)
}

#[test]
fn simultaneous_scroll_preserves_visible_lifetime_and_speed_after_seek() {
    use erika::danmaku::{DanmakuTimeline, DanmakuViewport, DfmLayoutEngine};

    let mut xml = String::from("<i>");
    for id in 0..16 {
        let text = if id % 2 == 0 { "i" } else { "Wide 世界" };
        write!(
            xml,
            r#"<d p="1.000,1,25,16777215,0,0,0,{id}">{text}{id}</d>"#
        )
        .unwrap();
    }
    xml.push_str("</i>");
    let timeline = DanmakuTimeline::parse_auto(&xml).unwrap();
    let mut engine = DfmLayoutEngine::new(timeline, Default::default());
    for scale in [1, 2] {
        let viewport = DanmakuViewport::with_scale(1280 * scale, 240 * scale, scale as f32);
        let layout = engine.prepare(viewport, 1);
        let admitted = layout.items();
        assert!(admitted.len() >= 2);
        assert!(admitted.iter().any(|item| item.width != admitted[0].width));

        // At 1280 logical pixels the default traverse takes ten seconds.
        // Check real bounds just before expiry, even if metadata still says
        // the item is active. A 12-second probe alone cannot do this at 4K.
        let first = Duration::from_millis(1100);
        let last = Duration::from_millis(10999);
        let start = layout.frame_layout(first, 1);
        let end = layout.frame_layout(last, 1);
        assert_eq!(start.items.len(), admitted.len());
        assert_eq!(end.items.len(), admitted.len());
        for ((item, a), b) in admitted.iter().zip(&start.items).zip(&end.items) {
            assert_eq!(item.time, Duration::from_secs(1));
            assert_eq!(item.duration, Duration::from_secs(10));
            assert_eq!((a.item_id, b.item_id), (item.id, item.id));
            assert!(a.x < viewport.width as f32 && b.x + b.width > 0.0);
            let speed = (viewport.width as f32 + item.width) / 10.0;
            assert!((a.x - b.x - speed * (last - first).as_secs_f32()).abs() < 0.01);
        }
        engine.invalidate_placement_history();
        let replay = engine.prepare(viewport, 2);
        assert_eq!(replay.frame_layout(first, 2).items, start.items);
        assert_eq!(replay.frame_layout(last, 2).items, end.items);
    }
}

fn final_observation(current: Observations) -> Option<Observations> {
    current.timing.ended.then_some(current)
}

#[test]
fn terminal_audio_underflow_is_not_lost_between_watches() {
    let (updates, stats) = tokio::sync::watch::channel(Observations::default());
    let prior = *stats.borrow();
    // Ended is published to the session before the terminal counters reach stats.
    let mut terminal = prior;
    terminal.timing.ended = true;
    terminal.timing.starved = 1;
    updates.send_replace(terminal);
    let last = [prior, *stats.borrow()]
        .into_iter()
        .find_map(final_observation)
        .unwrap();
    assert_eq!(last.timing.starved, 1);
}

async fn sample(path: &Path, seconds: u64, count: usize, burst: bool) -> bool {
    let session = MediaSession::open(Arc::new(LocalFileSource::open(path).unwrap())).unwrap();
    let sidecars = Sidecars {
        subtitle: Some(Arc::new(std::fs::read(path.with_extension("ass")).unwrap())),
        comments_xml: overlay(count, seconds, burst),
    };
    let player = Player::attach(session.clone(), 3840, 2160, 1., sidecars).unwrap();
    let layer = {
        // SAFETY: retained_layer transfers one +1 reference to the caller.
        // Keep only a zeroing weak reference during playback.
        let exported =
            unsafe { Retained::from_raw(player.retained_layer() as *mut CAMetalLayer) }.unwrap();
        objc2::rc::Weak::from_retained(&exported)
    };
    player.set_audio(true, 0.).await.unwrap();
    let start = Instant::now();
    let play = session.command(MediaCommand::Play).unwrap();
    let mut probe = audio_probe::AudioProbe::default();
    let mut audio = None;
    let mut first = None;
    let mut drift = Vec::new();
    let mut pictures = 0;
    let mut last_stamp = 0;
    let mut jumps = 0;
    let mut gpu = Vec::new();
    let mut comments = 0;
    let mut wave = 0;
    let mut visible = [0u64; 4];
    let mut seen = 0;
    let mut max_lag = 0;
    let mut overlaps = 0;
    let mut stable = 0;
    let mut short = 0;
    let mut ticks = interval(Duration::from_secs_f64(1. / 60.));
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let final_sample = loop {
        ticks.tick().await;
        player.draw(3840, 2160, 1., 1. / 60.).unwrap();
        let current = player.observations();
        let state = session.snapshot();
        assert!(state.error.is_none(), "{:?}", state.error);
        assert!(
            start.elapsed() < Duration::from_secs(seconds + 10),
            "{current:?}"
        );
        if current.generation != play.generation {
            continue;
        }
        probe.observe(start.elapsed(), current);
        if current.audio_read > 0 {
            audio.get_or_insert_with(|| start.elapsed());
        }
        let metrics = current.timing;
        if metrics.pictures > pictures {
            first.get_or_insert_with(|| start.elapsed());
            if !metrics.gpu.is_zero() {
                gpu.push(metrics.gpu);
            }
            if let Some(pts) = metrics.picture_pts {
                // Account for coalesced watch notifications before reporting
                // missing timestamps in this constant 60 Hz fixture.
                let stamp = (pts.as_secs_f64() * 60.).round() as u64;
                let expected = if pictures == 0 {
                    metrics.pictures - 1
                } else {
                    last_stamp + metrics.pictures - pictures
                };
                if stamp > expected && jumps < 10 {
                    jumps += 1;
                    println!(
                        "pts gap at={:?} expected={expected} got={stamp} presented={} decoded={} media_us={} read={}",
                        start.elapsed(),
                        metrics.pictures,
                        metrics.received,
                        current.position_us,
                        current.audio_read
                    );
                }
                last_stamp = stamp;
            }
            pictures = metrics.pictures;
            if let Some(delta) = metrics.drift {
                drift.push(delta);
            }
        }
        let frame = current.overlays.comments;
        if frame.wave > wave {
            wave = frame.wave;
            visible.fill(0);
        }
        if frame.wave == wave && wave > 0 {
            for (i, (old, mask)) in visible.iter_mut().zip(frame.ids).enumerate() {
                let mut new = mask & !*old;
                while new != 0 {
                    let id = i * 64 + new.trailing_zeros() as usize;
                    let pts = wave * 1_000_000 + delay_ms(id, count, burst) * 1000;
                    max_lag = max_lag.max(current.position_us.abs_diff(pts));
                    seen += 1;
                    new &= new - 1;
                }
                *old |= mask;
            }
        }
        let distinct = frame
            .ids
            .iter()
            .map(|v| v.count_ones() as usize)
            .sum::<usize>();
        let visible_count = distinct.min(frame.placed);
        comments = comments.max(visible_count);
        overlaps = overlaps.max(frame.overlaps);
        let at = current.position_us % (INTERVAL * 1_000_000);
        if (2_500_000..10_000_000).contains(&at) {
            stable += 1;
            short += usize::from(visible_count != count);
        }
        if let Some(last) = final_observation(current) {
            break last;
        }
    };
    let close = timeout(Duration::from_secs(5), player.close())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(close, Default::default());
    drop(player);
    tokio::time::sleep(Duration::from_millis(150)).await;
    let released = layer.load().is_none();
    println!("metal_layer_released={released}");
    assert_eq!(session.snapshot().budget, Default::default());
    probe.finish();
    drift.sort_unstable();
    let expected = seconds * 60;
    let stalled = final_sample.timing.stalls;
    let lost = expected.saturating_sub(pictures);
    let p95 = drift.get((drift.len() * 95).div_ceil(100).saturating_sub(1));
    gpu.sort_unstable();
    let gpu_p95 = gpu.get((gpu.len() * 95).div_ceil(100).saturating_sub(1));
    println!(
        "metal samples={} gpu_p95={gpu_p95:?} gpu_max={:?}",
        gpu.len(),
        gpu.last()
    );
    println!(
        "4k60 seconds={seconds} burst={burst} comments_requested={count} peak={comments} seen={seen} max_lag_us={max_lag} short={short}/{stable} overlaps={overlaps} first={first:?} audio_read={audio:?} frames={pictures}/{expected} missing={lost} received={} pairs={} av_p95={p95:?} buffering={stalled} underflow={} ass={} draws={}",
        final_sample.timing.received,
        drift.len(),
        final_sample.timing.starved,
        final_sample.subtitle_frames,
        final_sample.frames
    );
    // Require the same visibility and timing for simultaneous arrivals.
    // A dropped or hidden comment fails this sample.
    released
        && pictures <= expected
        && lost * 100 < expected
        && stalled == 0
        && final_sample.timing.starved == 0
        && final_sample.subtitle_frames > 0
        && first.is_some_and(|v| audio.is_some_and(|a| a <= v + Duration::from_millis(300)))
        && p95.is_some_and(|d| *d <= Duration::from_millis(80))
        && stable > 0
        && short == 0
        && overlaps == 0
        && comments == count
        && max_lag <= 200_000
        && seen == (1..seconds - 1).step_by(INTERVAL as usize).count() * count
        && (count == 0 || final_sample.danmaku_frames > 0)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Metal and a time-coded HEVC 4K60 movie with an ASS sidecar"]
async fn timed_uhd_playback() {
    let path = std::env::var_os("WEFT_UHD_MOVIE").unwrap();
    let seconds: u64 = std::env::var("WEFT_UHD_SECONDS").unwrap().parse().unwrap();
    assert!(matches!(seconds, 12 | 1800));
    let mut passed = true;
    for count in [0, 50, 200] {
        passed &= sample(Path::new(&path), seconds, count, false).await;
    }
    if seconds == 12 {
        passed &= sample(Path::new(&path), seconds, 200, true).await;
    }
    assert!(passed, "one or more independent overlay loads failed");
}

// The fixture exceeds the decoder's read-ahead. Hold the next range after
// playback starts, then allow the very same source and generation to resume.
struct Interrupted {
    media: LocalFileSource,
    reads: tokio::sync::Semaphore,
}

impl MediaSource for Interrupted {
    fn descriptor(&self) -> SourceDescriptor {
        self.media.descriptor()
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        stop: CancellationToken,
    ) -> BoxFuture<'_, MediaResult<SourceRead>> {
        Box::pin(async move {
            tokio::select! {
                _ = stop.cancelled() => return Err(MediaError::Cancelled),
                permit = self.reads.acquire() => drop(permit.unwrap()),
            }
            self.media.read_at(offset, length, stop).await
        })
    }

    fn close(&self) -> BoxFuture<'_, MediaResult<()>> {
        self.media.close()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Metal and the HEVC 4K60 fixture"]
async fn count_rebuffering_after_the_first_picture() {
    let media = LocalFileSource::open(std::env::var_os("WEFT_UHD_MOVIE").unwrap()).unwrap();
    let source = Arc::new(Interrupted {
        media,
        reads: tokio::sync::Semaphore::new(1),
    });
    let session = MediaSession::open(source.clone()).unwrap();
    let player = Player::attach(session.clone(), 640, 360, 1., Sidecars::default()).unwrap();
    player.set_audio(true, 0.).await.unwrap();
    let play = session.command(MediaCommand::Play).unwrap();
    let mut held = None;
    let mut resumed = None;
    let start = Instant::now();
    let mut ticks = interval(Duration::from_secs_f64(1. / 60.));
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let result = loop {
        ticks.tick().await;
        player.draw(640, 360, 1., 1. / 60.).unwrap();
        let sample = player.observations();
        let state = session.snapshot();
        assert!(state.error.is_none(), "{:?}", state.error);
        if start.elapsed() >= Duration::from_secs(16) || state.phase == MediaPhase::Ended {
            break sample;
        }
        if sample.generation != play.generation || sample.timing.pictures == 0 {
            continue;
        }
        if let Some((pictures, audio)) = resumed {
            if sample.timing.pictures >= pictures + 6 && sample.audio_read > audio {
                break sample;
            }
        } else if held.is_some() && sample.timing.stalls > 0 {
            resumed = Some((sample.timing.pictures, sample.audio_read));
            drop(held.take());
        } else if held.is_none() && sample.audio_read > 0 {
            held = Some(source.reads.acquire().await.unwrap());
        }
    };
    drop(held);
    let close = timeout(Duration::from_secs(5), player.close())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(close, Default::default());
    assert_eq!(session.snapshot().budget, Default::default());
    println!("rebuffer observation {result:?}");
    assert_eq!(result.generation, play.generation);
    let (pictures, audio) = resumed.expect("the input stall must reach the decoder");
    assert!(result.timing.pictures >= pictures + 6 && result.audio_read > audio);
    assert_eq!(result.timing.stalls, 1);
}
