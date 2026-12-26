//! WEFT_AV_FIXTURES contains the 48 kHz, half-second channel identification
//! slots in channels-51.wav, channels-71.wav, surround-51.mp4 and multi-ass.mkv.
use super::*;
use erika::apple::coreaudio::CoreAudioOutput;

#[test]
fn route_capacity() {
    assert!(matches!(presenter_config(0), Err(MediaError::InvalidInput)));
    for (available, expected) in [(1, 1), (2, 2), (4, 2), (6, 6), (7, 6), (8, 8), (12, 8)] {
        assert_eq!(
            presenter_config(available)
                .unwrap()
                .player
                .playback
                .audio_output
                .channels,
            expected
        );
    }
}

// Keep the real decoder worker and AVIO registration. Take over the PCM
// subscription before play so the system device is never started.
fn decode(
    session: Arc<MediaSession>,
    channels: u32,
    source_channels: u32,
    slots: usize,
) -> Vec<f32> {
    let reg = register_session(session.clone(), session.snapshot().generation);
    let config = presenter_config(channels).unwrap();
    let format = config.player.playback.audio_output;
    let mut runtime = PresenterRuntime::new(config).unwrap();
    runtime.open(reg.request()).unwrap();
    let id = runtime
        .tracks()
        .iter()
        .find(|t| t.kind == erika::core::TrackKind::Audio && t.channels == source_channels)
        .unwrap()
        .id;
    if runtime.track_selection().audio != Some(id) {
        println!("selecting audio track {id}");
        runtime.select_audio_track(Some(id)).unwrap();
    }
    assert_eq!(runtime.track_selection().audio, Some(id));
    let audio = runtime.player().subscribe_audio_frames();
    let video = runtime.player().subscribe_video_frames();
    let mut output = CoreAudioOutput::new(Default::default());
    output.configure(format).unwrap();
    let mut samples = Vec::new();
    runtime.play().unwrap();
    let start = Instant::now();
    while samples.len() < (slots * 24_000 - 2400) * channels as usize {
        assert!(
            start.elapsed() < Duration::from_secs(12),
            "stalled after {} samples",
            samples.len()
        );
        while video.try_recv().is_ok() {}
        let Ok(packet) = audio.recv_timeout(Duration::from_millis(20)) else {
            continue;
        };
        let frame = packet.frame;
        assert_eq!(frame.format, format);
        let start = samples.len();
        samples.resize(start + frame.samples.len(), 0.);
        output.push(frame).unwrap();
        let read = output.read_for_test(&mut samples[start..]).unwrap();
        assert_eq!(read.underflow_frames, 0);
        runtime
            .player()
            .update_audio_clock(output.clock_snapshot().unwrap())
            .unwrap();
    }
    runtime.close().unwrap();
    samples
}

async fn pcm(name: &str, channels: u32, src: u32, slots: usize) -> Vec<f32> {
    println!("{name} source={src} route={channels}");
    let path = std::path::PathBuf::from(std::env::var_os("WEFT_AV_FIXTURES").unwrap()).join(name);
    let session = MediaSession::open(Arc::new(LocalFileSource::open(path).unwrap())).unwrap();
    let owner = session.clone();
    let result = tokio::task::spawn_blocking(move || decode(owner, channels, src, slots)).await;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), session.close())
            .await
            .unwrap()
            .unwrap(),
        Default::default()
    );
    assert_eq!(session.snapshot().budget, Default::default());
    result.unwrap()
}

fn slot(samples: &[f32], channels: usize, index: usize) -> Vec<f64> {
    // Exclude both boundaries to tolerate AC-3 priming and packet padding.
    let window = &samples[(index * 24_000 + 4800) * channels..(index * 24_000 + 16_800) * channels];
    (0..channels)
        .map(|i| {
            (window[i..]
                .iter()
                .step_by(channels)
                .map(|v| (*v as f64).powi(2))
                .sum::<f64>()
                / 12_000.)
                .sqrt()
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires WEFT_AV_FIXTURES"]
async fn channel_identity() {
    let five = [
        ("FL", 320),
        ("FR", 400),
        ("FC", 480),
        ("LFE", 60),
        ("SL", 640),
        ("SR", 720),
    ];
    let seven = [
        ("FL", 320),
        ("FR", 400),
        ("FC", 480),
        ("LFE", 60),
        ("BL", 520),
        ("BR", 560),
        ("SL", 640),
        ("SR", 720),
    ];
    for (file, layout) in [
        ("channels-51.wav", &five[..]),
        ("channels-71.wav", &seven[..]),
        ("surround-51.mp4", &five[..]),
        ("multi-ass.mkv", &five[..]),
    ] {
        let n = layout.len();
        let samples = pcm(file, n as u32, n as u32, n).await;
        for (i, (speaker, hz)) in layout.iter().enumerate() {
            let rms = slot(&samples, n, i);
            let other = rms
                .iter()
                .enumerate()
                .filter(|(j, _)| *j != i)
                .map(|(_, v)| *v)
                .fold(0., f64::max);
            let wave = &samples[(i * 24_000 + 4800) * n..(i * 24_000 + 16_800) * n];
            // Measure whole cycles between the first and last positive-going
            // zero crossings. Packet offsets need not align with the window.
            let crossings: Vec<_> = wave
                .chunks_exact(n)
                .zip(wave[n..].chunks_exact(n))
                .enumerate()
                .filter_map(|(j, (a, b))| (a[i] <= 0. && b[i] > 0.).then_some(j))
                .collect();
            assert!(crossings.len() > 2, "{file} {speaker}: {rms:?}");
            let measured = (48_000. * (crossings.len() - 1) as f64
                / (crossings.last().unwrap() - crossings[0]) as f64)
                .round() as i32;
            println!(
                "slot={i} {speaker} hz={measured} rms={:.6} max_other={other:.7}",
                rms[i]
            );
            assert!(
                rms[i] > 0.03 && other < 0.001 && (measured - hz).abs() <= 1,
                "{file} {speaker}: {rms:?}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires WEFT_AV_FIXTURES"]
async fn receiver_rematrix() {
    // Bit j marks output j for each successive source tone. The normalized
    // stereo downmix folds center to both sides and excludes the LFE.
    for (file, route, destinations) in [
        ("channels-71.wav", 6, &[1, 2, 4, 8, 16, 32, 16, 32][..]),
        ("surround-51.mp4", 8, &[1, 2, 4, 8, 64, 128][..]),
        ("surround-51.mp4", 2, &[1, 2, 3, 0, 1, 2][..]),
    ] {
        let slots = destinations.len();
        let samples = pcm(file, route, slots as u32, slots).await;
        let observed: Vec<_> = (0..slots)
            .map(|i| {
                let rms = slot(&samples, route as usize, i);
                println!("route={route} input={i} rms={rms:.5?}");
                rms.iter()
                    .enumerate()
                    .filter(|(_, v)| **v > 0.001)
                    .fold(0u32, |mask, (j, _)| mask | (1 << j))
            })
            .collect();
        assert_eq!(observed, destinations);
    }
}
