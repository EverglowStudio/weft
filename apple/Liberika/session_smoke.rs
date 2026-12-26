use std::sync::Arc;
use weft_liberika::decode_session;
use weft_media::*;

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = std::path::PathBuf::from(
        std::env::args_os()
            .nth(1)
            .ok_or("expected fixture directory")?,
    );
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
    }
    assert_ne!(heads[0], heads[1]);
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
