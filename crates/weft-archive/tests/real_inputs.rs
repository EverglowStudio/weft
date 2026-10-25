#![cfg(unix)]

mod support;
use sha2::{Digest, Sha256};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};
use support::bounded;
use weft_archive::*;
use weft_media::*;

fn fixture_root(variable: &str) -> PathBuf {
    std::env::var_os(variable)
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            panic!("set {variable}; the fixture suite never downloads or generates inputs")
        })
}

async fn open(path: &Path, format: ArchiveFormat) -> ArchiveResult<Arc<ArchiveSession>> {
    let path = path.to_path_buf();
    let source = tokio::task::spawn_blocking(move || LocalFileSource::open(path))
        .await
        .unwrap()?;
    let media = MediaSession::open(Arc::new(source))?;
    bounded(ArchiveSession::open(media, format)?.wait()).await
}

fn hash_file(path: &Path, expected: &str) {
    // Only the small, explicitly selected public archives are read here.
    assert!(std::fs::metadata(path).unwrap().len() < 1024 * 1024);
    assert_eq!(
        format!("{:x}", Sha256::digest(std::fs::read(path).unwrap())),
        expected
    );
}

#[tokio::test]
#[ignore = "requires the existing media fixture corpus via WEFT_M02_CORPUS; parent queue only"]
async fn real_cbz_exact_members_including_invalid_image_payload() {
    let root = fixture_root("WEFT_M02_CORPUS");
    let path = root.join("comic/pages.cbz");
    hash_file(
        &path,
        "0fda8da4a0a75021bf2b42a602f0cf9248eb7d71a283c54d25b08b729d177cd5",
    );
    let session = open(&path, ArchiveFormat::Zip).await.unwrap();
    let expected = [
        (
            "page-1.png",
            15421,
            "ae9319639e949935b51e039cb361aea3a57fa589f5b49b6d1d333a01a89922b6",
        ),
        (
            "page-2.jpg",
            31521,
            "0cde565e9364186e114304b8e33deef2ae7dc07544b30015a642f8f00f70cdde",
        ),
        (
            "page-3-broken.png",
            60,
            "cbed8e75c44a9d3618d82daae546196ea1c012e48847ffcd0c7aba32c69f4798",
        ),
        (
            "page-10.png",
            11362,
            "924e0acec551fe9cff0b80205c68f13e73fc87c237c6fadf37e2eac4e4289b5b",
        ),
    ];
    assert_eq!(session.info().unwrap().page_count, 4);
    for (rank, (name, size, hash)) in expected.iter().enumerate() {
        let page = session.page_info(rank as u32).unwrap();
        assert_eq!(page.name, *name);
        assert_eq!(page.encoded_size, *size);
        let buffer = bounded(
            session
                .read_page(page.id, WorkPriority::Visible)
                .unwrap()
                .wait(),
        )
        .await
        .unwrap();
        assert_eq!(
            format!("{:x}", Sha256::digest(buffer.bytes().unwrap())),
            *hash
        );
        // Even the intentionally damaged PNG is a valid archive member. Its
        // successful CRC is not image decoding; `weft_media::images` must reject its payload.
        let page_media = MediaSession::open(buffer.into_source().unwrap()).unwrap();
        let read = page_media
            .read_at(
                page_media.snapshot().generation,
                0,
                *size as usize,
                WorkPriority::Visible,
            )
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_eq!(
            format!("{:x}", Sha256::digest(read.bytes().unwrap())),
            *hash
        );
        drop(read);
        assert_eq!(
            bounded(page_media.close()).await,
            Ok(MediaCloseResult::default())
        );
    }
    bounded(session.close()).await.unwrap();
}

#[cfg(feature = "native-libarchive")]
#[tokio::test]
#[ignore = "requires system libarchive and read-only Komga fixtures via WEFT_KOMGA_ARCHIVES"]
async fn public_rar_and_7z_are_real_formats_with_explicit_replay_and_cache_cost() {
    let root = fixture_root("WEFT_KOMGA_ARCHIVES");
    let inputs = [
        (
            "rar4.rar",
            ArchiveFormat::Rar,
            "3bfecf28ef64855897e18e4b34063ac901d340a1646f18debbe2f14c5673d160",
        ),
        (
            "rar5.rar",
            ArchiveFormat::Rar,
            "93fd366be38f8d06aaf245b820150a01c450ae706f8cf714aa1c58d269c6aede",
        ),
        (
            "rar5-solid.rar",
            ArchiveFormat::Rar,
            "86d2d9caa117704c4592e53b2b467462d01da480582790df9756abda5d74e468",
        ),
        (
            "7zip.7z",
            ArchiveFormat::SevenZip,
            "2e3d18828cbcdda1891f8ca287d4ec93cddc0051d2bfb1f9dbe19d92582a6200",
        ),
    ];
    for (name, format, hash) in inputs {
        let path = root.join(name);
        hash_file(&path, hash);
        let session = open(&path, format)
            .await
            .unwrap_or_else(|e| panic!("{name} with {}: {e}", libarchive_version()));
        let info = session.info().unwrap();
        assert_eq!(info.access, ArchiveAccess::SequentialReplay);
        assert!(info.page_count > 0);
        assert!(info.index_source_bytes <= MAX_NATIVE_INPUT_BYTES);
        assert_eq!(info.decoder_scratch_bytes, None);
        // Reverse order deliberately exercises misses that must reopen/replay.
        for rank in (0..info.page_count).rev() {
            session.clear_cache();
            let page = session.page_info(rank).unwrap();
            let buffer = bounded(
                session
                    .read_page(page.id.clone(), WorkPriority::Visible)
                    .unwrap()
                    .wait(),
            )
            .await
            .unwrap();
            assert_eq!(buffer.len() as u64, page.encoded_size);
            assert!(buffer.bytes().unwrap().starts_with(b"\x89PNG\r\n\x1a\n"));
            assert_eq!(buffer.cost().access, ArchiveAccess::SequentialReplay);
            assert_eq!(buffer.cost().entries_visited, page.id.entry + 1);
            assert!(
                buffer.cost().source_bytes > 0
                    && buffer.cost().source_bytes <= MAX_NATIVE_INPUT_BYTES
            );
            assert!(buffer.cost().discarded_bytes <= MAX_SEQUENTIAL_BYTES);
            let cached = bounded(
                session
                    .read_page(page.id, WorkPriority::Visible)
                    .unwrap()
                    .wait(),
            )
            .await
            .unwrap();
            assert!(cached.cost().cache_hit);
            assert_eq!(cached.cost().source_bytes, 0);
            assert_eq!(cached.bytes().unwrap(), buffer.bytes().unwrap());
        }
        bounded(session.close()).await.unwrap();
    }
}

#[cfg(feature = "native-libarchive")]
#[tokio::test]
#[ignore = "requires system libarchive and read-only Komga fixtures via WEFT_KOMGA_ARCHIVES"]
async fn public_encryption_rar4_solid_and_wrong_format_are_typed_rejections() {
    let root = fixture_root("WEFT_KOMGA_ARCHIVES");
    for (name, format, hash) in [
        (
            "rar4-encrypted.rar",
            ArchiveFormat::Rar,
            "4eb73ca9d8efec41de745ef881ed7f3e405589b693bd8dccfabb2623b19f4bb9",
        ),
        (
            "rar5-encrypted.rar",
            ArchiveFormat::Rar,
            "8a1caf6f36033bdf484c0e14278a186cb4de6217c8ba13021e641c2e6dfe0311",
        ),
        (
            "7zip-encrypted.7z",
            ArchiveFormat::SevenZip,
            "9cded163a2dab7103abc43976e2bde57f5ae92dcbcaa70bf9c2b9ad662daccb3",
        ),
    ] {
        let path = root.join(name);
        hash_file(&path, hash);
        match open(&path, format).await {
            Err(ArchiveError::Encrypted) => {}
            Ok(session) => {
                let page = session.page_info(0).unwrap();
                let result = match session.read_page(page.id, WorkPriority::Visible) {
                    Ok(task) => bounded(task.wait()).await.map(|_| ()),
                    Err(error) => Err(error),
                };
                assert_eq!(result, Err(ArchiveError::Encrypted), "{name}");
                bounded(session.close()).await.unwrap();
            }
            Err(error) => panic!("{name}: expected typed encryption failure, got {error}"),
        }
    }
    let solid = root.join("rar4-solid.rar");
    hash_file(
        &solid,
        "fb933983c66f6a457714972183e4d3eb64d11fcf1311423eea59bc889b41495d",
    );
    assert!(matches!(
        open(&solid, ArchiveFormat::Rar).await,
        Err(ArchiveError::Unsupported)
    ));
    let zip = root.join("zip.zip");
    hash_file(
        &zip,
        "957ca9fa55d2ba6b4d9b522974597d7ef091c202d1cf6f8e15ae62e760249dd2",
    );
    assert!(matches!(
        open(&zip, ArchiveFormat::SevenZip).await,
        Err(ArchiveError::Format)
    ));
}
