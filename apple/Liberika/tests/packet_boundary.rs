#![cfg(all(target_os = "macos", feature = "desktop-probes"))]
#![forbid(unsafe_code)]

//! Exercise the real AVIO boundary. Container parsers can return a short
//! packet *and* a positive read result after losing the rest of its bytes.
use erika::ffmpeg::{Demuxer, FfmpegError};
use erika::source::{SourceError, controlled::Registration, source_from_uri};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
    mpsc,
};
use std::time::Duration;
use tokio::runtime::Runtime;

const LIMIT: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug)]
enum Failure {
    Revoke,
    Transport,
}

fn interrupt_packet(failure: Failure) {
    let rt = Runtime::new().unwrap();
    let movie = std::env::var_os("WEFT_UHD_MOVIE").expect("4K MP4 fixture");
    let bytes = Arc::new(std::fs::read(&movie).unwrap());
    // Select a packet wider than the AVIO buffer, past startup probing.
    let mut reference = Demuxer::open_path(movie).unwrap();
    let (start, end) = loop {
        let packet = reference
            .read_packet()
            .unwrap()
            .expect("a wide video packet");
        if let Some(pos) = packet.pos().and_then(|v| u64::try_from(v).ok())
            && pos > 2_000_000
            && packet.size() > 65_536
        {
            let end = pos + packet.size() as u64;
            assert!(packet.data() == &bytes[pos as usize..end as usize]);
            break (pos, end);
        }
    };
    let (entered, blocked) = mpsc::sync_channel(1);
    let attempted = Arc::new(AtomicU64::new(0));
    let drained = Arc::new(AtomicBool::new(false));
    let registration = Registration::new(rt.handle().clone(), bytes.len() as u64, {
        let data = bytes.clone();
        let hit = attempted.clone();
        let finished = drained.clone();
        move |offset, len, stop| {
            let (data, hit, finished, entered) =
                (data.clone(), hit.clone(), finished.clone(), entered.clone());
            async move {
                if offset > start && offset < end {
                    assert_eq!(hit.swap(offset, Ordering::SeqCst), 0);
                    entered.send(()).unwrap();
                    if let Failure::Revoke = failure {
                        tokio::time::timeout(LIMIT, stop.cancelled()).await.unwrap();
                        // Deliberately return a late success after cancellation.
                        finished.store(true, Ordering::SeqCst);
                    } else {
                        return Err(SourceError::Io("split packet transport failure".into()));
                    }
                }
                Ok(data[offset as usize..][..len].to_vec())
            }
        }
    });
    let mut reader = Demuxer::open_source(source_from_uri(registration.uri()).unwrap()).unwrap();
    assert_eq!(attempted.load(Ordering::SeqCst), 0);
    std::thread::scope(|scope| {
        let owner = &registration;
        scope.spawn(move || {
            blocked.recv_timeout(LIMIT).unwrap();
            if let Failure::Revoke = failure {
                owner.cancel();
            }
        });
        loop {
            let packet = reader.read_packet();
            let offset = attempted.load(Ordering::SeqCst);
            if offset == 0 {
                let packet = packet.unwrap().expect("expected more input");
                assert!(!packet.flags().is_corrupt());
                continue;
            }
            eprintln!("packet interruption={failure:?} start={start} at={offset} end={end}");
            match (failure, packet) {
                (Failure::Revoke, Err(FfmpegError::SourceCancelled)) => {
                    assert!(drained.load(Ordering::SeqCst))
                }
                (Failure::Transport, Err(FfmpegError::Source(reason))) => assert!(
                    reason.contains("split packet transport failure"),
                    "{reason}"
                ),
                (_, Ok(Some(p))) => panic!(
                    "published a split packet pos={:?} size={} corrupt={}",
                    p.pos(),
                    p.size(),
                    p.flags().is_corrupt()
                ),
                (_, Ok(None)) => panic!("reported an interrupted packet as EOF"),
                (_, Err(e)) => panic!("wrong interruption reason {e}"),
            }
            break;
        }
    });
    if let Failure::Transport = failure {
        // Until a new explicit seek, the transport error stays terminal.
        assert!(
            matches!(reader.read_packet(), Err(FfmpegError::Source(s)) if s.contains("split packet transport failure"))
        );
        reader.seek(Duration::from_secs(6)).unwrap();
        reference.seek(Duration::from_secs(6)).unwrap();
        for _ in 0..32 {
            let packet = reader.read_packet().unwrap().unwrap();
            let expected = reference.read_packet().unwrap().unwrap();
            assert_eq!(packet.pos(), expected.pos());
            assert_eq!(packet.stream_index(), expected.stream_index());
            assert!(packet.data() == expected.data());
            assert!(!packet.flags().is_corrupt());
        }
    }
    drop(reader);
    let uri = registration.uri().to_string();
    drop(registration);
    assert!(source_from_uri(&uri).is_err());
    assert_eq!(Arc::strong_count(&bytes), 1);
}

#[test]
#[ignore = "requires WEFT_UHD_MOVIE"]
fn close_drains_an_incomplete_packet_even_when_the_last_read_succeeds() {
    interrupt_packet(Failure::Revoke)
}

#[test]
#[ignore = "requires WEFT_UHD_MOVIE"]
fn failed_read_cannot_publish_a_partial_packet() {
    interrupt_packet(Failure::Transport)
}
