//! Local alternating-episode test. Timings stop at the first observed Presenter
//! render report with a matching session generation and media clock, before scanout.
use std::{
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{runtime::Runtime, time::timeout};
use weft_liberika::live::{Player, Sidecars};
use weft_media::{
    CancellationToken, LocalFileSource, MediaCommand, MediaError, MediaPhase, MediaSession,
    MediaSource,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const LIMIT: Duration = Duration::from_secs(5);

#[link(name = "AppKit", kind = "framework")]
unsafe extern "C" {
    fn weft_test_show(retained_layer: u64);
    fn weft_test_tick();
    fn weft_test_hide();
}

struct Window;

impl Drop for Window {
    fn drop(&mut self) {
        // SAFETY: main owns exactly one window and drops it on the AppKit thread.
        unsafe { weft_test_hide() }
    }
}

#[derive(Default)]
struct Samples(Vec<Duration>);

impl Samples {
    fn record(&mut self, start: Instant, end: Instant) -> f64 {
        let elapsed = end.duration_since(start);
        self.0.push(elapsed);
        elapsed.as_secs_f64() * 1000.
    }

    fn report(&mut self, name: &str, expected: usize, limit_ms: u64) -> bool {
        self.0.sort_unstable();
        let n = self.0.len();
        if n == 0 {
            println!("{name} expected={expected} success=0");
            return false;
        }
        let rank = |p: usize| self.0[(n * p).div_ceil(100) - 1];
        let ms = |p| rank(p).as_secs_f64() * 1000.;
        println!(
            "{name} expected={expected} success={n} p50_ms={:.3} p95_ms={:.3} max_ms={:.3}",
            ms(50),
            ms(95),
            ms(100)
        );
        n == expected && rank(95) <= Duration::from_millis(limit_ms)
    }
}

// The watch channel may still contain the last frame until the new renderer
// publishes. Reject any extra frames from the retired generation.
fn frame(
    player: &Player,
    session: &MediaSession,
    generation: u64,
    target: u64,
    start: Instant,
) -> Result<Instant> {
    let previous = player.observations();
    loop {
        // SAFETY: main owns the mounted layer throughout this event pump.
        unsafe { weft_test_tick() }
        player.draw(640, 360, 1., 1. / 60.)?;
        let stats = player.observations();
        let state = session.snapshot();
        let now = Instant::now();
        if now.duration_since(start) > LIMIT {
            return Err(format!("frame timeout target={target} {stats:?}").into());
        }
        if state.generation != generation
            || state.error.is_some()
            || matches!(
                state.phase,
                MediaPhase::Failed | MediaPhase::Closed | MediaPhase::Closing
            )
        {
            return Err(format!("unexpected state {:?} {:?}", state.phase, state.error).into());
        }
        if stats.generation != generation {
            if stats.generation != previous.generation || stats.frames != previous.frames {
                return Err(format!("late render {stats:?} expected={generation}").into());
            }
            continue;
        }
        if stats.frames == 0 {
            continue;
        }
        let first = stats
            .first_report_position_us
            .ok_or("missing first report")?;
        if state.presented_reports == 0 || first.abs_diff(target) >= 100_000 {
            return Err(format!("wrong render {stats:?} target={target}").into());
        }
        println!(
            "generation={generation} frames={} target_us={target} clock_us={first} observed_clock_us={}",
            stats.frames, stats.position_us
        );
        return Ok(now);
    }
}

#[derive(Default)]
struct Load {
    warm: Samples,
    switch: Samples,
    seek: Samples,
    close: Samples,
}

impl Load {
    fn run(&mut self, rt: &Runtime, root: &Path, rounds: usize) -> Result<()> {
        let mut last_close = None;
        let mut retired = Vec::new();
        for i in 0..=rounds {
            let name = if i % 2 == 0 { "e1" } else { "e2" };
            println!("round={i} episode={name}");
            let start = Instant::now();
            let source = Arc::new(LocalFileSource::open(root.join(format!("{name}.mp4")))?);
            let session = MediaSession::open(source.clone())?;
            let tracks = Sidecars {
                subtitle: Some(Arc::new(std::fs::read(root.join(format!("{name}.srt")))?)),
                comments_xml: Some(std::fs::read_to_string(root.join(format!("{name}.xml")))?),
            };
            let player = Player::attach(session.clone(), 640, 360, 1., tracks)?;
            // SAFETY: consume this unique +1 token once on the original main thread.
            unsafe { weft_test_show(player.retained_layer()) }
            let window = Window;
            let playback = (|| -> Result<()> {
                rt.block_on(timeout(LIMIT, player.set_audio(true, 0.)))??;
                let play = session.command(MediaCommand::Play)?;
                let opened = frame(&player, &session, play.generation, 0, start)?;
                if let Some(close) = last_close {
                    println!(
                        "warm_ms={:.3} switch_ms={:.3}",
                        self.warm.record(start, opened),
                        self.switch.record(close, opened)
                    );
                    let position_us = [6, 2, 9, 4, 8][(i - 1) % 5] * 1_000_000;
                    let seek = Instant::now();
                    let request = session.command(MediaCommand::Seek { position_us })?;
                    if request.generation != play.generation + 1 {
                        return Err("seek generation unchanged".into());
                    }
                    let landed = frame(&player, &session, request.generation, position_us, seek)?;
                    println!("seek_ms={:.3}", self.seek.record(seek, landed));
                } else {
                    println!(
                        "initial_ms={:.3}",
                        opened.duration_since(start).as_secs_f64() * 1000.
                    );
                }
                // Do not wait for this extra seek to settle before switching.
                session.command(MediaCommand::Seek {
                    position_us: 10_000_000,
                })?;
                Ok(())
            })();
            let close = Instant::now();
            let report = rt.block_on(timeout(LIMIT, player.close()))??;
            let closed = Instant::now();
            drop(window);
            drop(player);
            let state = session.snapshot();
            if report != Default::default()
                || state.phase != MediaPhase::Closed
                || state.close_result.as_ref() != Some(&report)
                || state.budget != Default::default()
            {
                return Err(format!("drain failed {report:?} {:?}", state.budget).into());
            }
            println!("close_ms={:.3}", self.close.record(close, closed));
            retired.push((session, state, source));
            last_close = Some(close);
            playback?;
        }
        std::thread::sleep(Duration::from_millis(150));
        for (i, (session, state, source)) in retired.into_iter().enumerate() {
            if !matches!(
                rt.block_on(source.read_at(0, 1, CancellationToken::new())),
                Err(MediaError::Closed)
            ) {
                return Err(format!("source still readable round={i}").into());
            }
            if state != session.snapshot() {
                return Err(format!("late publication after close round={i}").into());
            }
            drop(session);
            if Arc::strong_count(&source) != 1 {
                return Err(format!("retained source round={i}").into());
            }
        }
        println!("stable_closed={}", rounds + 1);
        Ok(())
    }
}

fn main() -> Result<()> {
    let root = std::env::args_os()
        .nth(1)
        .ok_or("missing fixture directory")?;
    let rounds = std::env::args()
        .nth(2)
        .ok_or("missing round count")?
        .parse::<usize>()?;
    if rounds == 0 {
        return Err("expected positive round count".into());
    }
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    let _guard = rt.enter();
    let mut load = Load::default();
    let result = load.run(&rt, Path::new(&root), rounds);
    let passed = load.warm.report("warm", rounds, 1000)
        & load.switch.report("switch", rounds, 1000)
        & load.seek.report("seek", rounds, 700)
        & load.close.report("close", rounds + 1, 2000);
    println!(
        "fail_fast=true failures={} limits_pass={passed}",
        usize::from(result.is_err())
    );
    result?;
    if !passed {
        return Err("latency limits exceeded".into());
    }
    Ok(())
}
