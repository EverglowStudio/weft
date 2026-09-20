#![cfg(unix)]
//! Real source/header evidence only. Pixel decoding is verified in the hosts.
use std::{path::PathBuf, sync::Arc};
use weft_media::{images::*, *};

#[tokio::test]
#[ignore = "Requires the existing M02 fixture directory via WEFT_IMAGE_FIXTURE_ROOT"]
async fn m02_real_image_headers_and_large_layouts() {
    let root = PathBuf::from(
        std::env::var_os("WEFT_IMAGE_FIXTURE_ROOT")
            .expect("Set WEFT_IMAGE_FIXTURE_ROOT; no fixture copy is needed"),
    );
    for (file, width, height) in [
        ("rgb.png", 1024, 768),
        ("orientation-6.jpg", 640, 360),
        ("alpha.png", 512, 512),
        ("srgb-icc.png", 640, 480),
        ("animation.gif", 384, 216),
        ("large-strip.tif", 8192, 8192),
        ("large-tile.tif", 8192, 8192),
    ] {
        let source = LocalFileSource::open(root.join("image").join(file)).unwrap();
        let media = MediaSession::open(Arc::new(source)).unwrap();
        let image = ImageSession::open(media.clone()).unwrap();
        let state = image.probe().await.unwrap();
        let header = state.header.unwrap();
        assert_eq!(
            (header.stored_width, header.stored_height),
            (width, height),
            "{file}"
        );
        if file == "large-tile.tif" {
            assert_eq!(
                header.layout,
                ImageLayout::Tiles {
                    width: 512,
                    height: 512
                }
            );
            assert_eq!(
                state.derivative.unwrap().reason,
                ImageDerivativeReason::TileReaderRequired
            );
        } else if file == "large-strip.tif" {
            assert_eq!(
                header.layout,
                ImageLayout::Strips {
                    rows_per_strip: 8192
                }
            );
            assert_eq!(
                state.derivative.unwrap().reason,
                ImageDerivativeReason::WholeDecodeLimit
            );
        } else {
            assert!(state.derivative.is_none(), "{file}");
        }
        assert_eq!(
            media.snapshot().budget.decoded_bytes,
            0,
            "No pixels were decoded"
        );
        image.close().await.unwrap();
    }
}
