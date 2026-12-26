use erika::playback::{PlaybackSessionConfig, VideoDecodePreference, VideoPlaybackEngine};
use erika::presenter::{PresenterConfig, PresenterRuntime};
use erika::source::controlled::{MAX_READ, Registration};
use erika::source::{ColdOpenCancellation, SourceError, source_from_uri};
use erika::subtitle::SubtitleTrackConfig;
use std::error::Error;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak, mpsc};
use std::thread;
use std::time::{Duration, Instant};
use tokio::runtime::Handle;

type Result<T> = std::result::Result<T, Box<dyn Error>>;
const TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Default)]
struct Gate {
    armed: AtomicBool,
    blocked: AtomicBool,
    drained: AtomicBool,
}

impl Gate {
    fn block_seek(&self, engine: &mut VideoPlaybackEngine, seconds: u64) -> Result<()> {
        self.armed.store(true, Ordering::Release);
        engine.seek(Duration::from_secs(seconds))?;
        let start = Instant::now();
        while !self.blocked.load(Ordering::Acquire) {
            if start.elapsed() >= TIMEOUT {
                return Err("demux did not enter blocked read".into());
            }
            engine.tick()?;
            engine.tick_audio()?;
            thread::sleep(Duration::from_millis(2));
        }
        Ok(())
    }
}

fn fixture(handle: &Handle, path: &Path, gate: Arc<Gate>) -> Result<(Registration, Weak<Vec<u8>>)> {
    let bytes = Arc::new(std::fs::read(path)?);
    let lifetime = Arc::downgrade(&bytes);
    let input = Registration::new(
        handle.clone(),
        bytes.len() as u64,
        move |offset, len, stop| {
            let gate = gate.clone();
            let bytes = bytes.clone();
            async move {
                assert!(len <= MAX_READ);
                if gate.armed.swap(false, Ordering::AcqRel) {
                    gate.blocked.store(true, Ordering::Release);
                    tokio::time::timeout(TIMEOUT, stop.cancelled())
                        .await
                        .map_err(|_| SourceError::Io("demux was not interrupted".into()))?;
                    gate.blocked.store(false, Ordering::Release);
                    gate.drained.store(true, Ordering::Release);
                    return Err(SourceError::Cancelled);
                }
                let start = offset as usize;
                Ok(bytes[start..start + len].to_vec())
            }
        },
    );
    Ok((input, lifetime))
}

fn interrupt_probe(handle: &Handle, path: &Path) -> Result<()> {
    let gate = Arc::new(Gate::default());
    let (input, bytes) = fixture(handle, path, gate.clone())?;
    gate.armed.store(true, Ordering::Release);
    thread::scope(|scope| {
        let probe = scope.spawn(|| input.probe());
        let start = Instant::now();
        while !gate.blocked.load(Ordering::Acquire) {
            assert!(start.elapsed() < TIMEOUT, "probe never entered reader");
            thread::sleep(Duration::from_millis(1));
        }
        input.cancel();
        assert!(probe.join().unwrap().is_err());
    });
    assert!(gate.drained.load(Ordering::Acquire));
    assert!(source_from_uri(input.uri()).is_err());
    drop(input);
    assert!(bytes.upgrade().is_none());
    println!("Blocked probe drained, reopen rejected");
    Ok(())
}

fn interrupt_open(handle: &Handle, presenter: &mut PresenterRuntime) -> Result<()> {
    let cold = ColdOpenCancellation::default();
    let claim = cold.claim().unwrap();
    let (entered, rx) = mpsc::channel();
    let (drained, done) = mpsc::channel();
    let input = Registration::new(handle.clone(), 1 << 20, move |_, _, stop| {
        let entered = entered.clone();
        let drained = drained.clone();
        async move {
            entered.send(()).unwrap();
            tokio::time::timeout(TIMEOUT, stop.cancelled())
                .await
                .map_err(|_| SourceError::Io("open was not interrupted".into()))?;
            drained.send(()).unwrap();
            Err(SourceError::Cancelled)
        }
    });
    let worker = thread::spawn(move || {
        rx.recv_timeout(TIMEOUT).unwrap();
        let start = Instant::now();
        cold.interrupt();
        start
    });
    assert!(
        presenter
            .open_with_cold_open_cancellation(input.request(), Some(claim))
            .is_err()
    );
    let elapsed = worker.join().unwrap().elapsed();
    done.try_recv()?;
    assert!(elapsed < TIMEOUT);
    println!("Presenter blocked open drained in {elapsed:?}");
    Ok(())
}

fn sample(engine: &mut VideoPlaybackEngine, target: Duration, episode: &str) -> Result<u64> {
    let started = Instant::now();
    let mut video = None;
    let mut audio = None;
    let mut subtitle = false;
    while started.elapsed() < TIMEOUT {
        if let Some(frame) = engine.tick()? {
            if video.is_none() {
                let pts = frame.pts.ok_or("missing video PTS")?;
                assert!(pts.abs_diff(target) < Duration::from_millis(200));
                let luma = frame.frame.luma_plane_view().ok_or("missing luma")?;
                let sum: u64 = (0..luma.height())
                    .map(|y| {
                        luma.row(y as usize)
                            .unwrap()
                            .iter()
                            .map(|&v| u64::from(v))
                            .sum::<u64>()
                    })
                    .sum();
                assert!(sum > 0);
                println!(
                    "{episode} video={pts:?} {}x{} {:?} luma={sum}",
                    luma.width(),
                    luma.height(),
                    frame.decode_backend
                );
                video = Some(sum);
            }
        }
        if let Some(frame) = engine.tick_audio()? {
            if audio.is_none() && frame.frame.samples.iter().any(|v| v.abs() > 0.0001) {
                audio = frame.pts;
            }
        }
        if let Some(frame) = engine.tick_subtitle()? {
            subtitle |= frame.frame.text.iter().any(|s| s.text.contains(episode));
        }
        if let (Some(sum), Some(pts), true) = (video, audio, subtitle) {
            println!("{episode} PCM={pts:?} subtitle=matched");
            return Ok(sum);
        }
        thread::sleep(Duration::from_millis(2));
    }
    Err(format!("incomplete decode video={video:?} audio={audio:?} subtitle={subtitle}").into())
}

fn main() -> Result<()> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    let handle = runtime.handle();
    let root = std::env::args_os()
        .nth(1)
        .ok_or("expected fixture directory")?;
    let config = PlaybackSessionConfig {
        video_decode: VideoDecodePreference::Software,
        ..Default::default()
    };
    let mut first = Vec::new();
    for n in 1..=2 {
        let path = Path::new(&root).join(format!("e{n}.mp4"));
        if n == 1 {
            interrupt_probe(handle, &path)?;
        }
        let gate = Arc::new(Gate::default());
        let (movie, bytes) = fixture(handle, &path, gate.clone())?;
        let (text, sidecar) = fixture(handle, &path.with_extension("srt"), Arc::default())?;
        let probe = movie.probe()?;
        assert!(!probe.video.is_empty() && !probe.audio.is_empty());
        let mut engine = VideoPlaybackEngine::open(&movie.request(), config)?;
        engine.add_external_subtitle(SubtitleTrackConfig::external(100, text.uri()))?;
        engine.play()?;
        let episode = format!("Episode {n}");
        let head = sample(&mut engine, Duration::ZERO, &episode)?;
        first.push(head);
        let target = Duration::from_secs(6);
        gate.block_seek(&mut engine, 9)?;
        engine.seek(target)?;
        assert_ne!(head, sample(&mut engine, target, &episode)?);
        assert!(gate.drained.swap(false, Ordering::AcqRel));
        gate.block_seek(&mut engine, 1)?;
        drop(engine);
        assert!(gate.drained.load(Ordering::Acquire));
        println!("{episode} blocked reads drained on seek and engine drop");

        let mut options = PresenterConfig::default();
        options.player.playback = config;
        let mut presenter = PresenterRuntime::new(options)?;
        if n == 1 {
            interrupt_open(handle, &mut presenter)?;
        }
        presenter.open(movie.request())?;
        assert_eq!(presenter.duration(), probe.duration);
        presenter.add_external_subtitle(text.uri())?;
        presenter.seek(target)?;
        presenter.close()?;
        let uri = movie.uri().to_owned();
        drop((text, movie));
        assert!(source_from_uri(&uri).is_err());
        assert!(bytes.upgrade().is_none() && sidecar.upgrade().is_none());
        println!("{episode} Presenter closed, inputs released");
    }
    assert_ne!(first[0], first[1]);
    Ok(())
}
