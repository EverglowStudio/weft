use std::{sync::Arc, time::Duration};
use weft_liberika::{
    decode_session,
    live::{Player, Sidecars},
};
use weft_media::*;

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args_os().skip(1);
    let root = std::path::PathBuf::from(args.next().ok_or("expected fixture directory")?);
    let metal = match args.next() {
        None => false,
        Some(flag) if flag == "--metal" && args.next().is_none() => true,
        _ => return Err("usage: session-smoke FIXTURES [--metal]".into()),
    };
    interrupt_read(root.join("e1.mp4")).await?;
    let mut heads = Vec::new();
    for name in ["e1.mp4", "e2.mp4"] {
        let session = MediaSession::open(Arc::new(LocalFileSource::open(root.join(name))?))?;
        let receipt = decode_session(session.clone(), 6_000_000).await?;
        println!("{name} {receipt:?}");
        let state = session.snapshot();
        assert_eq!(state.phase, MediaPhase::Closed);
        assert_eq!(state.budget, Default::default());
        assert_eq!(receipt.close, MediaCloseResult::default());
        assert_eq!(session.close().await?, receipt.close);
        assert_eq!(receipt.first.pts_us, 0);
        assert_eq!(receipt.seeked.pts_us, 6_000_000);
        assert!(receipt.first.pcm_frames > 0 && receipt.seeked.pcm_frames > 0);
        assert!(receipt.first.generation < receipt.seeked.generation);
        assert_ne!(receipt.first.luma_sum, receipt.seeked.luma_sum);
        heads.push(receipt.first.luma_sum);
        if metal {
            present(&root.join(name)).await?;
        }
    }
    assert_ne!(heads[0], heads[1]);
    Ok(())
}

// Keep the presenter reachable in Apple probes, including targets without
// AppKit. Decode-only coverage cannot catch missing Metal symbols.
async fn present(path: &std::path::Path) -> Result<(), Box<dyn std::error::Error>> {
    let session = MediaSession::open(Arc::new(LocalFileSource::open(path)?))?;
    let player = Player::attach(session.clone(), 640, 360, 1., Sidecars::default())?;
    let limit = Duration::from_secs(5);
    let ready = tokio::time::timeout(limit, async {
        player.set_audio(true, 0.).await?;
        let request = session.command(MediaCommand::Play)?;
        let mut timer = tokio::time::interval(Duration::from_secs_f64(1. / 60.));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            timer.tick().await;
            player.draw(640, 360, 1., 1. / 60.)?;
            let current = player.observations();
            if let Some(error) = session.snapshot().error {
                return Err(error);
            }
            if current.generation == request.generation
                && current.frames > 0
                && current.audio_read > 0
            {
                return Ok(current);
            }
        }
    })
    .await;
    let close = tokio::time::timeout(limit, player.close()).await??;
    assert_eq!(close, MediaCloseResult::default());
    assert_eq!(session.snapshot().budget, Default::default());
    let frame = ready??;
    assert_eq!(frame.first_picture_us, Some(0));
    println!(
        "Metal frames={} audio_read={} drained",
        frame.frames, frame.audio_read
    );
    Ok(())
}

struct Blocked {
    descriptor: SourceDescriptor,
    entered: tokio::sync::Notify,
    closes: std::sync::atomic::AtomicUsize,
}

impl MediaSource for Blocked {
    fn descriptor(&self) -> SourceDescriptor {
        self.descriptor.clone()
    }

    fn read_at(
        &self,
        _: u64,
        _: usize,
        stop: CancellationToken,
    ) -> BoxFuture<'_, MediaResult<SourceRead>> {
        Box::pin(async move {
            self.entered.notify_one();
            stop.cancelled().await;
            Err(MediaError::Cancelled)
        })
    }

    fn close(&self) -> BoxFuture<'_, MediaResult<()>> {
        self.closes
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    }
}

async fn interrupt_read(path: std::path::PathBuf) -> MediaResult<()> {
    let source = Arc::new(Blocked {
        descriptor: LocalFileSource::open(path)?.descriptor(),
        entered: Default::default(),
        closes: Default::default(),
    });
    let session = MediaSession::open(source.clone())?;
    let decoder = tokio::spawn(decode_session(session.clone(), 6_000_000));
    let timeout = std::time::Duration::from_secs(10);
    tokio::time::timeout(timeout, source.entered.notified())
        .await
        .unwrap();
    let close = tokio::time::timeout(timeout, session.close())
        .await
        .unwrap()?;
    assert_eq!(close, MediaCloseResult::default());
    assert_eq!(decoder.await.unwrap().unwrap_err(), MediaError::Cancelled);
    assert_eq!(source.closes.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(session.snapshot().budget, Default::default());
    println!("Blocked session read drained, source closed once");
    Ok(())
}
