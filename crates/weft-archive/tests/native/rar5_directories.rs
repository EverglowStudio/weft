//! Unit contracts for the production native directory/payload boundary.
//! Original BIN names are retained. Image selection, PNG/cache and archive
//! session integration remain covered by the unchanged public fixture tests.

use crate::{index::archive_key, session::Shared, types::PAGE_SCRATCH, *};
use sha2::{Digest, Sha256};
use std::{
    io::Read,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Notify, Semaphore};
use weft_media::*;

const ARCHIVE_BYTES: u64 = 2968;
const ARCHIVE_SHA256: &str = "f33f17c7b3f1a623bba4f81b41565860ae9f1589dfaf7386e62a520543390c49";

#[derive(Clone, Copy)]
struct Member {
    ordinal: u32,
    name: &'static str,
    size: u64,
    crc32: u32,
    sha256: &'static str,
}

// CRCs are fixed by libarchive's upstream win32 contract. Sizes and SHA-256
// come from the central official RAR 7.23 lt/p run, independent of `weft-archive`.
const MEMBERS: [Member; 7] = [
    Member {
        ordinal: 1,
        name: "test.bin",
        size: 1200,
        crc32: 0x7cca70cd,
        sha256: "588870a2dade35c2650fbb7898c9a9c7f21fce7c281198604e8d0c9737f2c375",
    },
    Member {
        ordinal: 2,
        name: "test1.bin",
        size: 4096,
        crc32: 0x7e13b2c6,
        sha256: "7d89f86f9f69d744ffff3fc043e15bf89fc3ffc134ffcbb31d164a99bb8b67b0",
    },
    Member {
        ordinal: 3,
        name: "test2.bin",
        size: 4096,
        crc32: 0xf166afcb,
        sha256: "f81e6fceeeab366306b23466bf6bb3aac2875e0906dc20a8652be0696ceb15a2",
    },
    Member {
        ordinal: 4,
        name: "test3.bin",
        size: 4096,
        crc32: 0x9fb123d9,
        sha256: "5e621f2b6ce8fed758c3df8221f994eda55d1e432c7cc4349c34a30ec2e1c43d",
    },
    Member {
        ordinal: 5,
        name: "test4.bin",
        size: 4096,
        crc32: 0x10c43ed4,
        sha256: "2627f40180217252956edb9a426e8d3e344adaf89019d3bccbe04f6c3416dcdd",
    },
    Member {
        ordinal: 6,
        name: "test5.bin",
        size: 4096,
        crc32: 0xb9d155f2,
        sha256: "b0622b648b174abd9c5f3965155bbcc82c642f997ab8949add0a8632bf94e636",
    },
    Member {
        ordinal: 7,
        name: "test6.bin",
        size: 4096,
        crc32: 0x36a448ff,
        sha256: "0b79ce23670b7c2e5a0d4b62f0de7b0c745522be9ed6a9ec70da6991c2f010f2",
    },
];

struct TrackedFile {
    file: LocalFileSource,
    pause_next: AtomicBool,
    paused_bytes: AtomicUsize,
    entered: Notify,
    cancelled: Notify,
    resume: Semaphore,
    closes: AtomicUsize,
}

impl MediaSource for TrackedFile {
    fn descriptor(&self) -> SourceDescriptor {
        self.file.descriptor()
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, MediaResult<SourceRead>> {
        Box::pin(async move {
            let chunk = self.file.read_at(offset, length, cancel.clone()).await?;
            if self.pause_next.swap(false, Ordering::SeqCst) {
                // Hold actual file bytes after cancellation until this gate
                // opens. `weft-media` must retain its input reservation while we drain.
                self.paused_bytes.store(chunk.bytes.len(), Ordering::SeqCst);
                self.entered.notify_one();
                cancel.cancelled().await;
                self.cancelled.notify_one();
                self.resume.acquire().await.unwrap().forget();
                self.paused_bytes.store(0, Ordering::SeqCst);
            }
            Ok(chunk)
        })
    }

    fn close(&self) -> BoxFuture<'_, MediaResult<()>> {
        Box::pin(async move {
            assert_eq!(self.paused_bytes.load(Ordering::SeqCst), 0);
            self.closes.fetch_add(1, Ordering::SeqCst);
            self.file.close().await
        })
    }
}

async fn bounded<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), future)
        .await
        .expect("native directory contract timed out")
}

async fn fixture() -> (Arc<TrackedFile>, Arc<Shared>) {
    let path = PathBuf::from(
        std::env::var_os("WEFT_M09_RAR5_DIRECTORY")
            .expect("set WEFT_M09_RAR5_DIRECTORY to the unchanged upstream win32 RAR"),
    );
    let file = bounded(tokio::task::spawn_blocking(move || {
        let input = std::fs::File::open(&path).unwrap();
        assert_eq!(input.metadata().unwrap().len(), ARCHIVE_BYTES);
        let mut data = Vec::new();
        input
            .take(ARCHIVE_BYTES + 1)
            .read_to_end(&mut data)
            .unwrap();
        assert_eq!(data.len() as u64, ARCHIVE_BYTES);
        assert_eq!(format!("{:x}", Sha256::digest(&data)), ARCHIVE_SHA256);
        assert!(data.starts_with(b"Rar!\x1a\x07\x01\0"));
        LocalFileSource::open(path)
    }))
    .await
    .unwrap()
    .unwrap();
    let source = Arc::new(TrackedFile {
        file,
        pause_next: AtomicBool::new(false),
        paused_bytes: AtomicUsize::new(0),
        entered: Notify::new(),
        cancelled: Notify::new(),
        resume: Semaphore::new(0),
        closes: AtomicUsize::new(0),
    });
    let media = MediaSession::open(source.clone()).unwrap();
    let snapshot = media.snapshot();
    // Use the production owner before indexing. The all-BIN fixture must
    // still return NoPages through the public archive entry point.
    let shared = Shared::unindexed(media, snapshot);
    (source, shared)
}

struct NativeOutput {
    // Release returned payload storage before returning its `weft-media` reservation.
    bytes: Vec<u8>,
    cost: ReadCost,
    _lease: ResourceLease,
}

fn reserve(shared: &Shared, member: Member) -> ResourceLease {
    shared
        .media
        .reserve_resource(
            shared.source_generation,
            ResourceKind::Compressed,
            member.size + PAGE_SCRATCH,
            WorkPriority::Visible,
        )
        .unwrap()
}

async fn read_member(
    shared: Arc<Shared>,
    member: Member,
    mut lease: ResourceLease,
) -> ArchiveResult<NativeOutput> {
    // PageInfo is the existing private native locator DTO. Retain the actual
    // BIN name and ordinal; no public page index or BIN-reading API is added.
    let locator = PageInfo {
        id: PageId {
            archive_key: archive_key(&shared.source),
            entry: member.ordinal,
        },
        name: member.name.into(),
        encoded_size: member.size,
        archive_compressed_size: None,
        crc32: None,
        availability: PageAvailability::Readable,
    };
    let (bytes, cost) = crate::native::read_page(
        shared,
        1,
        lease.cancellation(),
        WorkPriority::Visible,
        ArchiveFormat::Rar,
        locator,
    )
    .await?;
    lease.finish()?;
    Ok(NativeOutput {
        bytes,
        cost,
        _lease: lease,
    })
}

#[tokio::test]
#[ignore = "requires the fixed upstream win32 RAR and system libarchive; central queue only"]
async fn native_directory_payloads_preserve_ordinals_cost_and_close() {
    let (source, shared) = fixture().await;
    let generation = shared.media.snapshot().generation;
    for member in MEMBERS.into_iter().chain(MEMBERS.into_iter().rev()) {
        let output = bounded(read_member(
            shared.clone(),
            member,
            reserve(&shared, member),
        ))
        .await
        .unwrap();
        assert_eq!(output.bytes.len() as u64, member.size, "{}", member.name);
        assert_eq!(
            crc32fast::hash(&output.bytes),
            member.crc32,
            "{}",
            member.name
        );
        assert_eq!(
            format!("{:x}", Sha256::digest(&output.bytes)),
            member.sha256
        );
        assert_eq!(output.cost.access, ArchiveAccess::SequentialReplay);
        assert!(!output.cost.cache_hit);
        assert_eq!(output.cost.entries_visited, member.ordinal + 1);
        let discarded: u64 = MEMBERS
            .iter()
            .filter(|earlier| earlier.ordinal < member.ordinal)
            .map(|earlier| earlier.size)
            .sum();
        assert_eq!(output.cost.discarded_bytes, discarded);
        assert!(output.cost.source_bytes > 0);
        assert!(output.cost.source_bytes <= MAX_NATIVE_INPUT_BYTES);
        let budget = shared.media.snapshot().budget;
        assert_eq!(budget.compressed_bytes, member.size + PAGE_SCRATCH);
        assert!(budget.compressed_bytes <= COMPRESSED_BUDGET_BYTES);
        assert_eq!(budget.in_flight, 0);
        assert_eq!(budget.resources, 1);
        assert_eq!(budget.decoded_bytes, 0);
        assert_eq!(shared.media.snapshot().generation, generation);
        drop(output);
        assert_eq!(shared.media.snapshot().budget, BudgetUsage::default());
    }

    let member = MEMBERS[6];
    let retained = bounded(read_member(
        shared.clone(),
        member,
        reserve(&shared, member),
    ))
    .await
    .unwrap();
    let media = shared.media.clone();
    let closing = tokio::spawn(async move { media.close().await });
    bounded(async {
        while shared.media.snapshot().phase != MediaPhase::Closing {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(!closing.is_finished());
    assert_eq!(source.closes.load(Ordering::SeqCst), 0);
    assert_eq!(
        shared.media.snapshot().budget.compressed_bytes,
        member.size + PAGE_SCRATCH
    );
    drop(retained);
    assert_eq!(
        bounded(closing).await.unwrap(),
        Ok(MediaCloseResult::default())
    );
    assert_eq!(
        bounded(shared.media.close()).await,
        Ok(MediaCloseResult::default())
    );
    assert_eq!(source.closes.load(Ordering::SeqCst), 1);
    assert_eq!(shared.media.snapshot().phase, MediaPhase::Closed);
    assert_eq!(shared.media.snapshot().budget, BudgetUsage::default());
    assert_eq!(shared.cleanup_result(), Ok(()));
}

#[tokio::test]
#[ignore = "requires the fixed upstream win32 RAR and system libarchive; central queue only"]
async fn native_directory_cancellation_retains_real_input_until_drain() {
    cancel_read(false).await;
    cancel_read(true).await;
}

async fn cancel_read(close_while_paused: bool) {
    let (source, shared) = fixture().await;
    let member = MEMBERS[6];
    let lease = reserve(&shared, member);
    let cancel = lease.cancellation();
    source.pause_next.store(true, Ordering::SeqCst);
    let worker = tokio::spawn(read_member(shared.clone(), member, lease));
    bounded(source.entered.notified()).await;
    assert_eq!(
        source.paused_bytes.load(Ordering::SeqCst) as u64,
        ARCHIVE_BYTES
    );
    cancel.cancel();
    bounded(source.cancelled.notified()).await;
    // A public page waiter may return early. This is the native worker
    // itself, which owns both the page reservation and the gated input.
    assert!(!worker.is_finished());
    let budget = shared.media.snapshot().budget;
    assert_eq!(budget.in_flight, 2);
    assert_eq!(budget.resources, 2);
    assert_eq!(
        budget.compressed_bytes,
        member.size + PAGE_SCRATCH + ARCHIVE_BYTES + READ_BLOCK_BYTES as u64
    );
    assert_eq!(budget.decoded_bytes, 0);
    assert_eq!(source.closes.load(Ordering::SeqCst), 0);
    if close_while_paused {
        let media = shared.media.clone();
        let closing = tokio::spawn(async move { media.close().await });
        bounded(async {
            while shared.media.snapshot().phase != MediaPhase::Closing {
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert!(!closing.is_finished());
        assert!(!worker.is_finished());
        assert_eq!(shared.media.snapshot().budget, budget);
        assert_eq!(
            source.paused_bytes.load(Ordering::SeqCst) as u64,
            ARCHIVE_BYTES
        );
        assert_eq!(source.closes.load(Ordering::SeqCst), 0);
        source.resume.add_permits(1);
        let result = bounded(worker).await.unwrap().map(|_| ());
        assert_eq!(result, Err(ArchiveError::Media(MediaError::Closed)));
        assert_eq!(
            bounded(closing).await.unwrap(),
            Ok(MediaCloseResult::default())
        );
    } else {
        source.resume.add_permits(1);
        let result = bounded(worker).await.unwrap().map(|_| ());
        assert_eq!(result, Err(ArchiveError::Media(MediaError::Cancelled)));
        assert_eq!(shared.media.snapshot().budget, BudgetUsage::default());
        assert_eq!(source.closes.load(Ordering::SeqCst), 0);
        assert_eq!(
            bounded(shared.media.close()).await,
            Ok(MediaCloseResult::default())
        );
    }
    assert_eq!(
        bounded(shared.media.close()).await,
        Ok(MediaCloseResult::default())
    );
    assert_eq!(source.closes.load(Ordering::SeqCst), 1);
    assert_eq!(source.paused_bytes.load(Ordering::SeqCst), 0);
    assert_eq!(shared.media.snapshot().phase, MediaPhase::Closed);
    assert_eq!(shared.media.snapshot().budget, BudgetUsage::default());
    assert_eq!(shared.cleanup_result(), Ok(()));
}
