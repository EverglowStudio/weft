#![cfg(unix)]
mod image_request_support;

use image_request_support::{Harness, demand, env_path, sample};
use weft_media::{
    LocalFileSource, MediaSource, SourceIdentity,
    images::{ImageDerivativeReason, ImageFormat, ImagePhase, ImageRegion},
};
use weft_media_derive::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: fixed media fixture corpus, real libvips and media derivation executable required"]
async fn real_large_images_publish_thumbnail_and_reuse_completed_ready() {
    let h = Harness::open().await;
    for (identity, reason) in [
        ("image-large-strip", ImageDerivativeReason::WholeDecodeLimit),
        (
            "image-large-tile",
            ImageDerivativeReason::TileReaderRequired,
        ),
    ] {
        let source = h.import(identity).await;
        let state = h.probe(&source).await;
        assert_eq!(state.phase, ImagePhase::DerivativeRequired);
        let demand = state.derivative.unwrap();
        assert_eq!(demand.reason, reason);
        assert_eq!(
            demand.region,
            Some(ImageRegion {
                x: 0,
                y: 0,
                width: 8192,
                height: 8192,
            })
        );
        let request = image_request(source.clone(), demand.clone(), h.tools.clone()).unwrap();
        assert_eq!(request.source, source);
        assert_eq!(request.tools, h.tools);
        assert_eq!(request.operation, Operation::Thumbnail { max_edge: 1024 });
        assert_eq!(request.operation.media_type(), "image/png");
        assert_eq!(request.operation.output_limit(), MAX_IMAGE_OUTPUT_BYTES);
        assert_eq!(
            DerivationRequest::parse(&request.canonical().unwrap()).unwrap(),
            request
        );
        // Reason and pre-orientation bounds are not a crop or an output recipe.
        // In particular, tiled input must not select Operation::Tile.
        for reason in [
            ImageDerivativeReason::EncodedInputLimit,
            ImageDerivativeReason::WholeDecodeLimit,
            ImageDerivativeReason::MetadataOutsideProbe,
            ImageDerivativeReason::TileReaderRequired,
        ] {
            let mut unknown_bounds = demand.clone();
            unknown_bounds.reason = reason;
            unknown_bounds.region = None;
            let same = image_request(source.clone(), unknown_bounds, h.tools.clone()).unwrap();
            assert_eq!(same.key().unwrap(), request.key().unwrap());
            assert_eq!(same.canonical().unwrap(), request.canonical().unwrap());
        }
        let ready = h.run(&request).await;
        assert!(!ready.reused);
        assert_ne!(ready.file.hash, source.hash);
        assert!(ready.file.size > 0 && ready.file.size <= MAX_IMAGE_OUTPUT_BYTES);
        let report = ready.report.as_ref().unwrap();
        assert_eq!((report.width, report.height), (Some(1024), Some(1024)));
        let output = CasSource {
            version: ready.file.hash.clone(),
            hash: ready.file.hash.clone(),
            size: ready.file.size,
        };
        let admitted = h.probe(&output).await;
        assert_eq!(admitted.phase, ImagePhase::AwaitingMetadata);
        assert!(admitted.derivative.is_none());
        let header = admitted.header.unwrap();
        assert_eq!(header.format, ImageFormat::Png);
        assert_eq!((header.stored_width, header.stored_height), (1024, 1024));

        let mut unknown_bounds = demand;
        unknown_bounds.region = None;
        unknown_bounds.reason = ImageDerivativeReason::MetadataOutsideProbe;
        let reused_request = image_request(source, unknown_bounds, h.tools.clone()).unwrap();
        let reused = h.run(&reused_request).await;
        assert!(reused.reused && reused.report.is_none());
        assert_eq!(reused.item_id, ready.item_id);
        assert_eq!(reused.file, ready.file);
    }
    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: fixed media fixture corpus and inspected libvips required"]
async fn real_cas_identity_version_and_source_budget_are_required_before_submit() {
    let h = Harness::open().await;
    let source = h.import("image-alpha").await;
    let other = h.import("image-rgb").await;
    assert_ne!(source.hash, other.hash);
    let demand = demand(&source);
    image_request(source.clone(), demand.clone(), h.tools.clone()).unwrap();
    assert!(matches!(
        image_request(other, demand.clone(), h.tools.clone()),
        Err(Error::Invalid(_))
    ));

    let path = sample("image-alpha");
    let local = tokio::task::spawn_blocking(move || LocalFileSource::open(path))
        .await
        .unwrap()
        .unwrap();
    let mut versioned = demand.clone();
    versioned.original = local.descriptor().identity;
    assert!(matches!(
        &versioned.original,
        SourceIdentity::Versioned { .. }
    ));
    local.close().await.unwrap();
    assert!(matches!(
        image_request(source.clone(), versioned, h.tools.clone()),
        Err(Error::Invalid(_))
    ));

    for version in [String::new(), "space-item-version".into(), "v".repeat(257)] {
        let mut invalid = source.clone();
        invalid.version = version;
        assert!(matches!(
            image_request(invalid, demand.clone(), h.tools.clone()),
            Err(Error::Invalid(_))
        ));
    }
    for size in [0, MAX_SOURCE_BYTES + 1, u64::MAX] {
        let mut invalid = source.clone();
        invalid.size = size;
        assert!(matches!(
            image_request(invalid, demand.clone(), h.tools.clone()),
            Err(Error::Invalid(_))
        ));
    }
    for hash in ["A".repeat(64), "g".repeat(64), "0".repeat(63)] {
        let invalid = CasSource {
            version: hash.clone(),
            hash,
            size: source.size,
        };
        // Even matching demand/version strings cannot make a non-CAS hash valid.
        assert!(matches!(
            image_request(
                invalid.clone(),
                image_request_support::demand(&invalid),
                h.tools.clone()
            ),
            Err(Error::Invalid(_))
        ));
    }
    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: fixed media fixture corpus and inspected libvips required"]
async fn only_current_frame_recipe_edge_and_whole_stored_bounds_are_admitted() {
    let h = Harness::open().await;
    let source = h.import("image-orientation").await;
    let state = h.probe(&source).await;
    let header = state.header.unwrap();
    assert_eq!((header.stored_width, header.stored_height), (640, 360));
    let mut demand = demand(&source);
    demand.region = Some(ImageRegion {
        x: 0,
        y: 0,
        width: header.stored_width,
        height: header.stored_height,
    });
    let request = image_request(source.clone(), demand.clone(), h.tools.clone()).unwrap();
    assert_eq!(request.operation, Operation::Thumbnail { max_edge: 1024 });
    for (frame_index, recipe_version, max_edge) in [
        (1, 1, 1024),
        (u32::MAX, 1, 1024),
        (0, 0, 1024),
        (0, 2, 1024),
        (0, 1, 0),
        (0, 1, 512),
        (0, 1, 2048),
        (0, 1, MAX_IMAGE_EDGE + 1),
    ] {
        let mut invalid = demand.clone();
        invalid.frame_index = frame_index;
        invalid.recipe_version = recipe_version;
        invalid.max_edge = max_edge;
        assert!(matches!(
            image_request(source.clone(), invalid, h.tools.clone()),
            Err(Error::Invalid(_))
        ));
    }
    for (x, y, width, height) in [
        (40, 70, 120, 80),
        (0, 1, 640, 360),
        (u32::MAX, 0, 1, 1),
        (0, 0, 0, 360),
        (0, 0, 640, 0),
    ] {
        let mut invalid = demand.clone();
        invalid.region = Some(ImageRegion {
            x,
            y,
            width,
            height,
        });
        assert!(matches!(
            image_request(source.clone(), invalid, h.tools.clone()),
            Err(Error::Invalid(_))
        ));
    }
    for (width, height) in [(8193, 8192), (u32::MAX, u32::MAX)] {
        let mut invalid = demand.clone();
        invalid.region = Some(ImageRegion {
            x: 0,
            y: 0,
            width,
            height,
        });
        assert!(matches!(
            image_request(source.clone(), invalid, h.tools.clone()),
            Err(Error::Capacity)
        ));
    }
    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: fixed media fixture corpus and real inspected libvips/FFmpeg required"]
async fn image_tool_family_and_both_fingerprints_keep_derive_validation() {
    let h = Harness::open().await;
    let source = h.import("image-alpha").await;
    let demand = demand(&source);
    let video = tokio::task::spawn_blocking(|| {
        inspect_tools(&ToolPaths {
            ffmpeg: Some(env_path("WEFT_M10_FFMPEG")),
            ffprobe: Some(env_path("WEFT_M10_FFPROBE")),
            vips: None,
            vipsheader: None,
            ..Default::default()
        })
    })
    .await
    .unwrap()
    .unwrap()
    .video
    .unwrap();
    assert!(matches!(
        image_request(source.clone(), demand.clone(), video),
        Err(Error::Invalid(_))
    ));
    for header_tool in [false, true] {
        for corruption in 0..5 {
            let mut tools = h.tools.clone();
            let ToolIdentity::Vips { vips, vipsheader } = &mut tools else {
                panic!("real inspect_tools must supply the image family");
            };
            let tool = if header_tool { vipsheader } else { vips };
            match corruption {
                0 => tool.version.clear(),
                1 => tool.version = "v".repeat(257),
                2 => tool.version.push('\0'),
                3 => tool.executable_blake3.push('0'),
                4 => tool.version_output_blake3 = "G".repeat(64),
                _ => unreachable!(),
            }
            assert!(matches!(
                image_request(source.clone(), demand.clone(), tools),
                Err(Error::Invalid(_))
            ));
        }
    }
    h.close().await;
}
