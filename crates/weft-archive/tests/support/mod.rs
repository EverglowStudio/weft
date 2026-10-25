#![allow(dead_code)]

use std::{
    io::{Cursor, Write},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Notify, Semaphore};
use weft_archive::*;
use weft_media::*;
use zip::{CompressionMethod, ZipWriter, write::SimpleFileOptions};

/// Real ZIP container bytes, with intentionally synthetic encoded-page payloads.
/// These tests establish archive behavior, never image decoder success.
pub fn archive(entries: Vec<(String, Vec<u8>)>, method: CompressionMethod) -> Vec<u8> {
    let mut writer = ZipWriter::new(Cursor::new(Vec::new()));
    for (name, bytes) in entries {
        writer
            .start_file(
                name,
                SimpleFileOptions::default().compression_method(method),
            )
            .unwrap();
        writer.write_all(&bytes).unwrap();
    }
    writer.finish().unwrap().into_inner()
}

pub fn pages(count: usize, size: usize) -> Vec<u8> {
    archive(
        (1..=count)
            .rev()
            .map(|n| (format!("page-{n}.png"), vec![(n % 251) as u8; size]))
            .collect(),
        CompressionMethod::Stored,
    )
}

pub struct TestSource {
    pub data: Vec<u8>,
    pub version: String,
    pub pause: AtomicBool,
    pub changed: AtomicBool,
    pub entered: Notify,
    pub gate: Semaphore,
    pub reads: Mutex<Vec<(u64, usize)>>,
    pub closes: AtomicUsize,
    pub close_error: Option<MediaError>,
}

impl TestSource {
    pub fn new(data: Vec<u8>) -> Self {
        Self {
            data,
            version: "1".into(),
            pause: AtomicBool::new(false),
            changed: AtomicBool::new(false),
            entered: Notify::new(),
            gate: Semaphore::new(0),
            reads: Mutex::new(Vec::new()),
            closes: AtomicUsize::new(0),
            close_error: None,
        }
    }

    pub async fn open(self: &Arc<Self>) -> (Arc<MediaSession>, Arc<ArchiveSession>) {
        let media = MediaSession::open(self.clone()).unwrap();
        let session = bounded(
            ArchiveSession::open(media.clone(), ArchiveFormat::Zip)
                .unwrap()
                .wait(),
        )
        .await
        .unwrap();
        (media, session)
    }

    pub fn resume(&self) {
        self.pause.store(false, Ordering::SeqCst);
        self.gate.add_permits(8);
    }
}

impl MediaSource for TestSource {
    fn descriptor(&self) -> SourceDescriptor {
        SourceDescriptor {
            identity: SourceIdentity::Versioned {
                source_id: "archive-contract".into(),
                version: self.version.clone(),
            },
            size: self.data.len() as u64,
            representation: Representation::Original,
            channel: ReadChannel::Pinned,
        }
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        _cancel: CancellationToken,
    ) -> BoxFuture<'_, MediaResult<SourceRead>> {
        Box::pin(async move {
            assert!(length <= READ_BLOCK_BYTES);
            assert!(offset + length as u64 <= self.data.len() as u64);
            if length > 0 {
                assert_eq!(
                    offset / READ_BLOCK_BYTES as u64,
                    (offset + length as u64 - 1) / READ_BLOCK_BYTES as u64
                );
            }
            self.reads.lock().unwrap().push((offset, length));
            if self.pause.load(Ordering::SeqCst) {
                self.entered.notify_one();
                self.gate.acquire().await.unwrap().forget();
            }
            // Deliberately drain even cancelled I/O before returning. `weft-media` must
            // keep the reservation and reject this now-obsolete completion.
            let mut source = self.descriptor();
            if self.changed.load(Ordering::SeqCst) {
                source.identity = SourceIdentity::Versioned {
                    source_id: "archive-contract".into(),
                    version: "changed".into(),
                };
            }
            Ok(SourceRead {
                source,
                bytes: self.data[offset as usize..offset as usize + length]
                    .to_vec()
                    .into(),
            })
        })
    }

    fn close(&self) -> BoxFuture<'_, MediaResult<()>> {
        Box::pin(async move {
            self.closes.fetch_add(1, Ordering::SeqCst);
            self.close_error.clone().map_or(Ok(()), Err)
        })
    }
}

pub async fn bounded<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), future)
        .await
        .expect("contract operation timed out")
}

pub async fn read(session: &ArchiveSession, rank: u32) -> PageBuffer {
    bounded(
        session
            .read_page(session.page_info(rank).unwrap().id, WorkPriority::Visible)
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
}

pub async fn drained(media: &MediaSession) {
    bounded(async {
        while media.snapshot().budget.in_flight != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await;
}
