//! Separate display requests from successful renderer updates. Keep only
//! the first few exceptions and the largest gaps during a long run.
use super::*;

#[derive(Default)]
pub(super) struct AudioProbe {
    previous: Option<Observations>,
    request: Duration,
    rendered: Duration,
    longest_request: Duration,
    longest_render: Duration,
    longest_preroll: Duration,
    reports: usize,
}

impl AudioProbe {
    pub(super) fn observe(&mut self, now: Duration, current: Observations) {
        let requested = now - self.request;
        self.request = now;
        let last = self.previous.unwrap_or_default();
        if last.audio_read > 0 {
            self.longest_request = self.longest_request.max(requested);
        }
        if self.previous.is_some()
            && last.frames == current.frames
            && last.timing.starved == current.timing.starved
            && !current.timing.ended
        {
            return;
        }
        let gap = now - self.rendered;
        self.rendered = now;
        self.previous = Some(current);
        if last.audio_read > 0 {
            self.longest_render = self.longest_render.max(gap);
        } else if last.timing.pictures > 0 {
            self.longest_preroll = self.longest_preroll.max(gap);
        }
        if last.timing.starved != current.timing.starved {
            self.reports += 1;
            if self.reports <= 10 {
                println!(
                    "starved at={now:?} request={requested:?} render={gap:?} media_us={}->{} read={}->{} queued={}->{} frames={}->{} missing={}->{} ended={}",
                    last.position_us,
                    current.position_us,
                    last.audio_read,
                    current.audio_read,
                    last.audio_queued,
                    current.audio_queued,
                    last.frames,
                    current.frames,
                    last.timing.starved,
                    current.timing.starved,
                    current.timing.ended
                );
            }
        }
    }

    pub(super) fn finish(self) {
        println!(
            "audio discontinuities={} max_request={:?} max_render={:?} max_preroll_gap={:?}",
            self.reports, self.longest_request, self.longest_render, self.longest_preroll
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Metal and the HEVC 4K60 fixture"]
async fn uninterrupted_audio_during_display_gap() {
    let media = LocalFileSource::open(std::env::var_os("WEFT_UHD_MOVIE").unwrap()).unwrap();
    let session = MediaSession::open(Arc::new(media)).unwrap();
    let player = Player::attach(session.clone(), 640, 360, 1., Sidecars::default()).unwrap();
    player.set_audio(true, 0.).await.unwrap();
    let play = session.command(MediaCommand::Play).unwrap();
    let mut probe = AudioProbe::default();
    let mut before = None;
    let start = Instant::now();
    let mut ticks = interval(Duration::from_secs_f64(1. / 60.));
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let after = loop {
        ticks.tick().await;
        assert!(start.elapsed() < Duration::from_secs(8));
        player.draw(640, 360, 1., 1. / 60.).unwrap();
        let sample = player.observations();
        assert!(session.snapshot().error.is_none());
        if sample.generation != play.generation {
            continue;
        }
        probe.observe(start.elapsed(), sample);
        if let Some(read) = before {
            if sample.audio_read >= read + 24_000 {
                break sample;
            }
        } else if sample.audio_read >= 96_000 {
            before = Some(sample.audio_read);
            // Keep the media source and output device running. Withhold only
            // display notifications, for longer than the normal PCM reserve.
            tokio::time::sleep(Duration::from_millis(120)).await;
            let held = player.observations().frames;
            tokio::time::sleep(Duration::from_millis(240)).await;
            assert_eq!(player.observations().frames, held, "synthetic video tick");
        }
    };
    probe.finish();
    // A paused seek owns a new generation. The old wakeup may not feed it.
    session.command(MediaCommand::Pause).unwrap();
    let seek = session
        .command(MediaCommand::Seek {
            position_us: 5_000_000,
        })
        .unwrap();
    let paused = timeout(Duration::from_secs(5), async {
        loop {
            ticks.tick().await;
            player.draw(640, 360, 1., 1. / 60.).unwrap();
            let snap = player.observations();
            if snap.generation == seek.generation
                && snap.frames > 0
                && session.snapshot().phase == MediaPhase::Paused
            {
                break snap;
            }
        }
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(360)).await;
    player.draw(640, 360, 1., 1. / 60.).unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;
    let parked = player.observations();
    assert_eq!(parked.generation, seek.generation);
    assert_eq!(parked.audio_read, paused.audio_read);
    assert_eq!(parked.timing.starved, 0);
    assert_eq!(session.snapshot().phase, MediaPhase::Paused);
    let close = timeout(Duration::from_secs(5), player.close())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(close, Default::default());
    assert_eq!(session.snapshot().budget, Default::default());
    assert_eq!(after.timing.starved, 0, "{after:?}");
}

#[test]
#[ignore = "requires a CoreAudio output device"]
fn priming_preserves_pcm_until_the_presenter_starts() {
    use erika::apple::coreaudio::CoreAudioOutput;
    use erika::audio::AudioOutputBackend;
    use erika::ffmpeg::{PcmAudioFrame, PcmFormat};
    use std::thread::sleep;

    let mut output = CoreAudioOutput::default();
    let format = PcmFormat::f32_interleaved(48_000, 2);
    output.set_volume(0.);
    assert!(output.prepare_start(format).unwrap());
    output
        .push(PcmAudioFrame {
            format,
            pts: Some(Duration::ZERO),
            frames: 24_000,
            samples: vec![0.25; 48_000],
        })
        .unwrap();
    sleep(Duration::from_millis(100));
    let ready = output.clock_snapshot().unwrap();
    assert_eq!(
        (
            ready.read_frames,
            ready.queued_frames,
            ready.underflow_frames
        ),
        (0, 24_000, 0)
    );
    output.start().unwrap();
    let start = Instant::now();
    while output.clock_snapshot().unwrap().read_frames == 0 {
        assert!(start.elapsed() < Duration::from_secs(2));
        sleep(Duration::from_millis(5));
    }
    output.pause().unwrap();
    let paused = output.clock_snapshot().unwrap();
    assert!(paused.queued_frames > 0);
    assert!(output.prepare_start(format).unwrap());
    sleep(Duration::from_millis(100));
    let held = output.clock_snapshot().unwrap();
    assert_eq!(held.read_frames, paused.read_frames);
    assert_eq!(held.queued_frames, paused.queued_frames);
    output.start().unwrap();
    let start = Instant::now();
    // Drain the reserve intentionally. The real callback must still count
    // starvation once consumption is enabled.
    while output.clock_snapshot().unwrap().underflow_frames == 0 {
        assert!(start.elapsed() < Duration::from_secs(2));
        sleep(Duration::from_millis(5));
    }
    output.stop().unwrap();
    let drained = output.clock_snapshot().unwrap();
    assert_eq!((drained.read_frames, drained.queued_frames), (24_000, 0));
    assert!(output.prepare_start(format).unwrap());
    output.stop().unwrap();
    sleep(Duration::from_millis(100));
    assert_eq!(
        output.clock_snapshot().unwrap().underflow_frames,
        drained.underflow_frames
    );
}
