#![cfg(not(target_arch = "wasm32"))]
//! Planning/lifetime contracts. No synthetic receipt is image decode/paint evidence.
mod support;

use std::sync::Arc;
use weft_media::{images::*, *};

struct HeaderSource {
    bytes: Vec<u8>,
    size: u64,
}
impl MediaSource for HeaderSource {
    fn descriptor(&self) -> SourceDescriptor {
        SourceDescriptor {
            identity: SourceIdentity::Versioned {
                source_id: "image-contract".into(),
                version: "v1".into(),
            },
            size: self.size,
            representation: Representation::Original,
            channel: ReadChannel::Pinned,
        }
    }
    fn read_at(
        &self,
        offset: u64,
        length: usize,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, MediaResult<SourceRead>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(MediaError::Cancelled);
            }
            let mut bytes = vec![0; length];
            for (i, byte) in bytes.iter_mut().enumerate() {
                *byte = self.bytes.get(offset as usize + i).copied().unwrap_or(0);
            }
            Ok(SourceRead {
                source: self.descriptor(),
                bytes: bytes.into(),
            })
        })
    }
    fn close(&self) -> BoxFuture<'_, MediaResult<()>> {
        Box::pin(async { Ok(()) })
    }
}

fn header_source(bytes: &[u8]) -> Arc<MediaSession> {
    MediaSession::open(Arc::new(HeaderSource {
        bytes: bytes.to_vec(),
        size: bytes.len() as u64,
    }))
    .unwrap()
}

fn bmp(width: i32, height: i32, dib: u32) -> Vec<u8> {
    let mut bytes = vec![0; 54];
    bytes[..2].copy_from_slice(b"BM");
    bytes[10..14].copy_from_slice(&(14 + dib).to_le_bytes());
    bytes[14..18].copy_from_slice(&dib.to_le_bytes());
    bytes[18..22].copy_from_slice(&width.to_le_bytes());
    bytes[22..26].copy_from_slice(&height.to_le_bytes());
    bytes[26..28].copy_from_slice(&1u16.to_le_bytes());
    bytes[28..30].copy_from_slice(&24u16.to_le_bytes());
    bytes
}

#[tokio::test]
async fn windows_bmp_dispatches_and_normalizes_top_down_height_before_admission() {
    for (dib, height) in [(40, 1707), (40, -1707), (108, 1707), (124, -1707)] {
        let media = MediaSession::open(Arc::new(HeaderSource {
            bytes: bmp(1280, height, dib),
            size: 6_554_934 + u64::from(dib - 40),
        }))
        .unwrap();
        assert!(is_image_source(&media).await.unwrap());
        let image = ImageSession::open(media).unwrap();
        let state = image.probe().await.unwrap();
        assert_eq!(state.phase, ImagePhase::AwaitingMetadata);
        assert_eq!(
            state.header.unwrap(),
            ImageHeader {
                format: ImageFormat::Bmp,
                stored_width: 1280,
                stored_height: 1707,
                layout: ImageLayout::WholeImage,
            }
        );
        image.close().await.unwrap();
    }
    for (height, reason) in [
        (-2400, ImageDerivativeReason::EncodedInputLimit),
        (-3400, ImageDerivativeReason::WholeDecodeLimit),
    ] {
        let media = MediaSession::open(Arc::new(HeaderSource {
            bytes: bmp(1280, height, 40),
            size: 54 + 3840 * u64::from(height.unsigned_abs()),
        }))
        .unwrap();
        let image = ImageSession::open(media).unwrap();
        assert_eq!(
            image.probe().await.unwrap().derivative.unwrap().reason,
            reason
        );
        image.close().await.unwrap();
    }
}

#[tokio::test]
async fn bmp_rejects_unknown_dib_invalid_geometry_and_truncated_rows() {
    for dib in [12, 16, 64, 125] {
        let media = header_source(&bmp(1, 1, dib));
        assert!(!is_image_source(&media).await.unwrap());
        assert_bmp_rejected(media, MediaError::Unsupported).await;
    }
    for (width, height, field, value, expected) in [
        (0, 1, 26, 1, MediaError::Integrity),
        (-1, 1, 26, 1, MediaError::Integrity),
        (1, 0, 26, 1, MediaError::Integrity),
        (1, i32::MIN, 26, 1, MediaError::Integrity),
        (1, 1, 26, 2, MediaError::Integrity),
        (1, 1, 10, 53, MediaError::Integrity),
        (1, 1, 28, 0, MediaError::Unsupported),
        (1, -1, 30, 1, MediaError::Unsupported),
    ] {
        let mut bytes = bmp(width, height, 40);
        bytes.resize(58, 0);
        bytes[field] = value;
        assert_bmp_rejected(header_source(&bytes), expected).await;
    }
    let mut bytes = bmp(1, 1, 40);
    bytes.resize(57, 0); // Missing the fourth byte of the padded scanline.
    assert_bmp_rejected(header_source(&bytes), MediaError::Integrity).await;
}

async fn assert_bmp_rejected(media: Arc<MediaSession>, expected: MediaError) {
    let image = ImageSession::open(media.clone()).unwrap();
    assert_eq!(image.probe().await.err(), Some(expected.clone()));
    let close = match expected {
        MediaError::Unsupported => Ok(()),
        error => Err(error),
    };
    assert_eq!(image.close().await, close);
    assert!(image.snapshot().close_complete);
    assert_eq!(media.snapshot().budget.compressed_bytes, 0);
    assert_eq!(media.snapshot().budget.decoded_bytes, 0);
}

// Container headers only. The AVIF property chain is meta/iprp/ipco/ispe.
const AVIF: &[u8] = b"\0\0\0\x18ftypavif\0\0\0\0avifmif1\
    \0\0\0\x30meta\0\0\0\0\0\0\0\x24iprp\0\0\0\x1cipco\
    \0\0\0\x14ispe\0\0\0\0\0\0\x03\x20\0\0\x02\x58";

#[tokio::test]
async fn still_webp_and_avif_dispatch_and_probe_dimensions() {
    let mut compatible = AVIF.to_vec();
    compatible[8..12].copy_from_slice(b"mif1");
    let vp8 = b"RIFF\x16\0\0\0WEBPVP8 \x0a\0\0\0\x10\0\0\x9d\x01\x2a\x20\x03\x58\x02";
    let vp8l = b"RIFF\x12\0\0\0WEBPVP8L\x05\0\0\0\x2f\x1f\xc3\x95\0\0";
    let vp8x = b"RIFF\x16\0\0\0WEBPVP8X\x0a\0\0\0\x10\0\0\0\x1f\x03\0\x57\x02\0";
    for (bytes, format) in [
        (AVIF, ImageFormat::Avif),
        (compatible.as_slice(), ImageFormat::Avif),
        (vp8.as_slice(), ImageFormat::Webp),
        (vp8l.as_slice(), ImageFormat::Webp),
        (vp8x.as_slice(), ImageFormat::Webp),
    ] {
        let media = header_source(bytes);
        assert!(is_image_source(&media).await.unwrap());
        let image = ImageSession::open(media).unwrap();
        let state = image.probe().await.unwrap();
        assert_eq!(state.phase, ImagePhase::AwaitingMetadata);
        assert_eq!(
            state.header.unwrap(),
            ImageHeader {
                format,
                stored_width: 800,
                stored_height: 600,
                layout: ImageLayout::WholeImage,
            }
        );
        image.close().await.unwrap();
    }
}

#[tokio::test]
async fn unrelated_ftyp_and_animated_containers_stay_unsupported() {
    for bytes in [
        b"\0\0\0\x18ftypisom\0\0\0\0isommp42".as_slice(),
        b"\0\0\0\x18ftypheic\0\0\0\0heicmif1",
        b"\0\0\0\x18ftypavis\0\0\0\0avismsf1",
        b"RIFF\x16\0\0\0WEBPVP8X\x0a\0\0\0\x02\0\0\0\x1f\x03\0\x57\x02\0",
    ] {
        let media = header_source(bytes);
        assert!(!is_image_source(&media).await.unwrap());
        let image = ImageSession::open(media).unwrap();
        assert!(matches!(image.probe().await, Err(MediaError::Unsupported)));
        image.close().await.unwrap();
    }
}

#[tokio::test]
async fn avif_box_walk_stops_at_metadata_budget() {
    let mut bytes = AVIF[..24].to_vec();
    for _ in 0..4 {
        bytes.extend_from_slice(b"\0\x01\0\0free");
        bytes.resize(bytes.len() + 65536 - 8, 0);
    }
    bytes.extend_from_slice(&AVIF[24..]);
    let image = ImageSession::open(header_source(&bytes)).unwrap();
    let state = image.probe().await.unwrap();
    assert_eq!(
        state.derivative.unwrap().reason,
        ImageDerivativeReason::MetadataOutsideProbe
    );
    assert!(state.header.is_none());
    image.close().await.unwrap();
}

fn png(width: u32, height: u32, size: u64) -> Arc<MediaSession> {
    // Dimension-only fixture; deliberately not asserted to be a decodable PNG.
    let mut bytes = vec![0; 32];
    bytes[..8].copy_from_slice(b"\x89PNG\r\n\x1a\n");
    bytes[8..12].copy_from_slice(&13u32.to_be_bytes());
    bytes[12..16].copy_from_slice(b"IHDR");
    bytes[16..20].copy_from_slice(&width.to_be_bytes());
    bytes[20..24].copy_from_slice(&height.to_be_bytes());
    MediaSession::open(Arc::new(HeaderSource { bytes, size })).unwrap()
}
fn view(zoom: f64) -> ImageViewport {
    ImageViewport {
        width: 400,
        height: 300,
        zoom,
        center_x: 0.5,
        center_y: 0.5,
    }
}
fn gif() -> Arc<MediaSession> {
    let mut bytes = vec![0; 32];
    bytes[..6].copy_from_slice(b"GIF89a");
    bytes[6..8].copy_from_slice(&800u16.to_le_bytes());
    bytes[8..10].copy_from_slice(&600u16.to_le_bytes());
    MediaSession::open(Arc::new(HeaderSource { bytes, size: 32 })).unwrap()
}
async fn ready() -> (Arc<MediaSession>, Arc<ImageSession>) {
    let media = png(800, 600, 32);
    let image = ImageSession::open(media.clone()).unwrap();
    image.probe().await.unwrap();
    image
        .configure(ImageMetadata {
            width: 800,
            height: 600,
            frame_count: 1,
            loop_count: Some(1),
        })
        .unwrap();
    image.set_view(view(1.0)).unwrap();
    (media, image)
}
fn submit(work: &mut ImageWork, now: u64) {
    let request = work.request();
    work.decoded(
        request.output_width,
        request.output_height,
        Some(80_000),
        work.reserved_bytes(),
    )
    .unwrap();
    work.submitted(now).unwrap();
}

#[tokio::test]
async fn fit_precedes_visible_detail_and_crop_is_oriented() {
    let (_, image) = ready().await;
    image.set_view(view(4.0)).unwrap();
    assert_eq!(image.next_pass().unwrap(), Some(ImagePass::Fit));
    assert!(matches!(
        image.begin_frame(ImagePass::Detail),
        Err(MediaError::InvalidInput)
    ));
    let mut fit = image.begin_frame(ImagePass::Fit).unwrap();
    assert_eq!(
        fit.request().region,
        ImageRegion {
            x: 0,
            y: 0,
            width: 800,
            height: 600
        }
    );
    submit(&mut fit, 0);
    assert_eq!(image.next_pass().unwrap(), Some(ImagePass::Detail));
    let mut detail = image.begin_frame(ImagePass::Detail).unwrap();
    assert_eq!(
        detail.request().region,
        ImageRegion {
            x: 300,
            y: 225,
            width: 200,
            height: 150
        }
    );
    submit(&mut detail, 1);
    assert_eq!(image.next_pass().unwrap(), None);
    assert_eq!(fit.ensure_current(), Err(MediaError::Stale));
    drop(fit);
    drop(detail);
    image.close().await.unwrap();
}

#[tokio::test]
async fn superseded_decode_keeps_bytes_and_cannot_poison_new_view() {
    let (media, image) = ready().await;
    let mut old = image.begin_frame(ImagePass::Fit).unwrap();
    let old_request = old.request();
    let held = media.snapshot().budget.decoded_bytes;
    let cancel = old.cancellation();
    let new = image.set_view(view(2.0)).unwrap();
    assert!(new.generation > old_request.generation);
    assert!(cancel.is_cancelled());
    assert_eq!(media.snapshot().budget.decoded_bytes, held);
    assert_eq!(media.snapshot().budget.in_flight, 1);
    // A real decoder may fail after cancellation; captured generation is decisive.
    old.failed(MediaError::Backend);
    assert_eq!(image.snapshot().error, None);
    assert_eq!(image.snapshot().generation, new.generation);
    assert_eq!(media.snapshot().budget.in_flight, 0);
    assert_eq!(media.snapshot().budget.decoded_bytes, held);
    assert_eq!(old.ensure_current(), Err(MediaError::Stale));
    let mut current = image.begin_frame(ImagePass::Fit).unwrap();
    submit(&mut current, 0);
    assert_eq!(
        image.snapshot().submitted.unwrap().generation,
        new.generation
    );
    drop(old);
    drop(current);
    image.close().await.unwrap();
}

#[tokio::test]
async fn exactly_two_resident_frames_including_cancelled_work() {
    let (media, image) = ready().await;
    let mut displayed = image.begin_frame(ImagePass::Fit).unwrap();
    submit(&mut displayed, 0);
    image.set_view(view(2.0)).unwrap();
    let candidate = image.begin_frame(ImagePass::Fit).unwrap();
    image.set_view(view(3.0)).unwrap();
    assert!(candidate.cancellation().is_cancelled());
    assert!(matches!(
        image.begin_frame(ImagePass::Fit),
        Err(MediaError::Busy)
    ));
    let before = media.snapshot().budget.decoded_bytes;
    drop(candidate);
    assert!(media.snapshot().budget.decoded_bytes < before);
    let newest = image.begin_frame(ImagePass::Fit).unwrap();
    drop(displayed);
    drop(newest);
    image.close().await.unwrap();
}

#[tokio::test]
async fn close_waits_for_candidate_and_retains_real_drain_failure() {
    let (media, image) = ready().await;
    let mut candidate = image.begin_frame(ImagePass::Fit).unwrap();
    image.begin_close();
    assert!(candidate.cancellation().is_cancelled());
    assert_eq!(image.snapshot().phase, ImagePhase::Closing);
    assert!(media.snapshot().budget.decoded_bytes > 0);
    let mut close = Box::pin(image.close());
    assert!(futures::poll!(close.as_mut()).is_pending());
    candidate.failed(MediaError::Backend);
    assert!(futures::poll!(close.as_mut()).is_pending());
    drop(candidate);
    assert_eq!(close.await, Err(MediaError::Backend));
    assert_eq!(image.close().await, Err(MediaError::Backend));
    assert_eq!(media.snapshot().budget.resources, 0);
}

#[tokio::test]
async fn unsupported_capability_does_not_hide_a_later_real_close_failure() {
    let (_, image) = ready().await;
    let mut candidate = image.begin_frame(ImagePass::Fit).unwrap();
    image.report_failure(image.snapshot().generation, MediaError::Unsupported);
    image.begin_close();
    candidate.failed(MediaError::Backend);
    drop(candidate);
    assert_eq!(image.close().await, Err(MediaError::Backend));
    assert_eq!(image.snapshot().close_error, Some(MediaError::Backend));
}

#[tokio::test]
async fn decoder_report_cannot_invent_submission_or_wrong_sized_output() {
    let (_, image) = ready().await;
    let mut candidate = image.begin_frame(ImagePass::Fit).unwrap();
    assert_eq!(candidate.submitted(0), Err(MediaError::InvalidInput));
    assert_eq!(
        candidate.decoded(1, 1, None, 4),
        Err(MediaError::InvalidInput)
    );
    assert_eq!(image.snapshot().submitted, None);
    drop(candidate);
    image.close().await.unwrap();
}

#[tokio::test]
async fn large_pixels_and_large_encoded_sources_require_explicit_derivation() {
    for (width, height, size, reason) in [
        (8192, 8192, 32, ImageDerivativeReason::WholeDecodeLimit),
        (
            1024,
            768,
            MAX_IMAGE_INPUT_BYTES + 1,
            ImageDerivativeReason::EncodedInputLimit,
        ),
    ] {
        let media = png(width, height, size);
        let image = ImageSession::open(media.clone()).unwrap();
        let state = image.probe().await.unwrap();
        assert_eq!(state.phase, ImagePhase::DerivativeRequired);
        let derivative = state.derivative.unwrap();
        assert_eq!(derivative.reason, reason);
        assert_eq!(derivative.original, state.source.identity);
        assert_eq!(derivative.recipe_version, 1);
        assert!(matches!(
            image.reserve_input(),
            Err(MediaError::Unsupported)
        ));
        assert!(matches!(
            image.begin_frame(ImagePass::Fit),
            Err(MediaError::Unsupported)
        ));
        assert_eq!(media.snapshot().budget.decoded_bytes, 0);
        image.close().await.unwrap();
    }
}

#[tokio::test]
async fn orientation_dimensions_must_match_real_header_axes() {
    let media = png(640, 360, 32);
    let image = ImageSession::open(media).unwrap();
    image.probe().await.unwrap();
    assert_eq!(
        image.configure(ImageMetadata {
            width: 360,
            height: 641,
            frame_count: 1,
            loop_count: Some(1)
        }),
        Err(MediaError::InvalidInput)
    );
    image
        .configure(ImageMetadata {
            width: 360,
            height: 640,
            frame_count: 1,
            loop_count: Some(1),
        })
        .unwrap();
    image.set_view(view(1.0)).unwrap();
    let work = image.begin_frame(ImagePass::Fit).unwrap();
    assert_eq!(work.request().region.height, 640);
    drop(work);
    image.close().await.unwrap();
}

#[tokio::test]
async fn animation_timing_and_loop_count_stay_in_rust() {
    let media = gif();
    let image = ImageSession::open(media).unwrap();
    image.probe().await.unwrap();
    image
        .configure(ImageMetadata {
            width: 800,
            height: 600,
            frame_count: 3,
            loop_count: Some(2),
        })
        .unwrap();
    image.set_view(view(1.0)).unwrap();
    image.set_animating(true).unwrap();
    for index in 0..6 {
        let mut work = image.begin_frame(ImagePass::Fit).unwrap();
        assert_eq!(work.request().frame_index, index % 3);
        let now = u64::from(index) * 80_000;
        submit(&mut work, now);
        assert!(!image.advance(now + 79_999).unwrap());
        assert_eq!(image.advance(now + 80_000).unwrap(), index != 5);
        drop(work);
    }
    assert!(!image.snapshot().animating);
    image.close().await.unwrap();
}

#[tokio::test]
async fn pause_resume_and_invalid_view_do_not_create_a_catchup_queue() {
    let media = gif();
    let image = ImageSession::open(media).unwrap();
    image.probe().await.unwrap();
    image
        .configure(ImageMetadata {
            width: 800,
            height: 600,
            frame_count: 8,
            loop_count: None,
        })
        .unwrap();
    image.set_view(view(1.0)).unwrap();
    let mut frame = image.begin_frame(ImagePass::Fit).unwrap();
    submit(&mut frame, 0);
    assert!(!image.advance(100_000_000).unwrap());
    image.set_animating(true).unwrap();
    assert!(!image.advance(100_000_000).unwrap());
    assert!(image.advance(100_080_000).unwrap());
    assert_eq!(image.snapshot().frame_index, 1);
    assert!(!image.advance(u64::MAX).unwrap());
    let generation = image.snapshot().generation;
    assert!(
        image
            .set_view(ImageViewport {
                zoom: f64::NAN,
                ..view(1.0)
            })
            .is_err()
    );
    assert_eq!(image.snapshot().generation, generation);
    drop(frame);
    image.close().await.unwrap();
}

#[tokio::test]
async fn input_and_probe_allocations_remain_charged_until_disposal() {
    let (media, image) = ready().await;
    let mut input = image.reserve_input().unwrap();
    let mut probe = image.reserve_probe_surface().unwrap();
    input.finish().unwrap();
    probe.finish().unwrap();
    assert_eq!(media.snapshot().budget.in_flight, 0);
    assert_eq!(media.snapshot().budget.resources, 2);
    assert!(matches!(image.reserve_input(), Err(MediaError::Busy)));
    image.begin_close();
    let mut close = Box::pin(image.close());
    assert!(futures::poll!(close.as_mut()).is_pending());
    drop(input);
    drop(probe);
    close.await.unwrap();
    assert_eq!(media.snapshot().budget.compressed_bytes, 0);
    assert_eq!(media.snapshot().budget.decoded_bytes, 0);
}

#[tokio::test]
async fn image_close_projects_media_report_failure_and_keeps_the_full_report() {
    for read_error in [None, Some(MediaError::Io)] {
        let mut fixture = support::TestSource::new(1);
        fixture.read_error = read_error.clone();
        fixture.close_error = Some(MediaError::Integrity);
        let source = Arc::new(fixture);
        let media = source.session();
        let image = ImageSession::open(media.clone()).unwrap();
        if let Some(error) = &read_error {
            let read = media.read_at(1, 0, 4, WorkPriority::Visible).unwrap();
            assert_eq!(read.wait().await.err(), Some(error.clone()));
        }
        let expected = MediaCloseResult {
            first_error: Some(read_error.clone().unwrap_or(MediaError::Integrity)),
            cleanup_errors: if read_error.is_some() {
                vec![MediaError::Integrity]
            } else {
                vec![]
            },
            omitted_cleanup_errors: 0,
        };
        let scalar = Err(expected.first_error.clone().unwrap());
        assert_eq!(image.close().await, scalar);
        assert_eq!(image.close().await, scalar);
        assert_eq!(image.snapshot().close_error, expected.first_error);
        assert!(image.snapshot().close_complete);
        assert_eq!(media.close().await, Ok(expected.clone()));
        assert_eq!(media.snapshot().close_result, Some(expected));
        assert_eq!(source.closes.load(std::sync::atomic::Ordering::SeqCst), 1);
    }
}
