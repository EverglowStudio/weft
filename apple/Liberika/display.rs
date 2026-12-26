//! A real local preview, intentionally separate from headless decoder tests.
use std::{
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};
use weft_liberika::live::{Player, Sidecars};
use weft_media::{LocalFileSource, MediaCommand, MediaError, MediaPhase, MediaSession};

#[link(name = "AppKit", kind = "framework")]
unsafe extern "C" {
    fn weft_test_show(retained_layer: u64);
    fn weft_test_tick();
    fn weft_test_hide();
}

struct Window;
impl Drop for Window {
    fn drop(&mut self) {
        // SAFETY: this guard is created and dropped in main, after use of this window.
        unsafe { weft_test_hide() }
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = PathBuf::from(
        std::env::args_os()
            .nth(1)
            .ok_or("missing fixture directory")?,
    );
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    let _guard = rt.enter();
    for name in ["e1", "e2"] {
        let session = MediaSession::open(Arc::new(LocalFileSource::open(
            root.join(format!("{name}.mp4")),
        )?))?;
        let tracks = Sidecars {
            subtitle: Some(Arc::new(std::fs::read(root.join(format!("{name}.srt")))?)),
            comments_xml: Some(std::fs::read_to_string(root.join(format!("{name}.xml")))?),
        };
        let player = Player::attach(session.clone(), 640, 360, 1., tracks)?;
        // SAFETY: main thread, unique +1 token produced by Player consumed once by the AppKit host.
        unsafe { weft_test_show(player.retained_layer()) }
        let _window = Window;
        let started = Instant::now();
        let mut target = None;
        let result = (|| {
            session.command(MediaCommand::Play)?;
            loop {
                // SAFETY: main thread with a live AppKit window and no view mutations in progress.
                unsafe { weft_test_tick() }
                let state = session.snapshot();
                if matches!(
                    state.phase,
                    MediaPhase::Failed | MediaPhase::Closed | MediaPhase::Closing
                ) {
                    eprintln!(
                        "{name} failed phase={:?} error={:?}",
                        state.phase, state.error
                    );
                    return Err(MediaError::Backend);
                }
                player.draw(640, 360, 1., 1. / 60.)?;
                let stats = player.observations();
                if started.elapsed() > Duration::from_secs(20) {
                    eprintln!("{name} deadline {stats:?} {:?}", state.phase);
                    return Err(MediaError::Backend);
                }
                if stats.frames < 2 || stats.audio_read == 0 {
                    continue;
                }
                if target.is_none() && stats.position_us >= 1_500_000 {
                    println!("{name} before seek {stats:?}");
                    if stats.danmaku_frames == 0 || stats.subtitle_frames == 0 {
                        return Err(MediaError::Backend);
                    }
                    for i in 0..19 {
                        session.command(MediaCommand::Seek {
                            position_us: (i % 8 + 1) * 1_000_000,
                        })?;
                        // SAFETY: the original AppKit thread still owns the one window.
                        unsafe { weft_test_tick() }
                        player.draw(640, 360, 1., 1. / 60.)?;
                    }
                    target = Some(
                        session
                            .command(MediaCommand::Seek {
                                position_us: 6_000_000,
                            })?
                            .generation,
                    );
                }
                if target == Some(stats.generation) && stats.position_us >= 6_600_000 {
                    println!("{name} after seek {stats:?}");
                    if stats.generation != 21
                        || stats.position_us > 7_600_000
                        || stats.danmaku_frames == 0
                        || stats.subtitle_frames == 0
                    {
                        return Err(MediaError::Backend);
                    }
                    if name == "e1" {
                        // Switch episodes before the next seek can settle.
                        session.command(MediaCommand::Seek {
                            position_us: 9_000_000,
                        })?;
                    }
                    return Ok(());
                }
            }
        })();
        let closed =
            rt.block_on(tokio::time::timeout(Duration::from_secs(5), player.close()))??;
        println!("{name} close {closed:?}");
        result?;
        assert_eq!(closed, Default::default());
        assert_eq!(session.snapshot().budget, Default::default());
        let final_state = session.snapshot();
        std::thread::sleep(Duration::from_millis(150));
        assert_eq!(session.snapshot(), final_state);
    }
    Ok(())
}
