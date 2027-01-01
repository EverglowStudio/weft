use crate::{Generation, MediaError, SourceDescriptor, SourceIdentity};

/// Whole-image platform decoders are admitted only below both limits. These are
/// admission limits, not claims about decoder scratch or process RSS.
pub const MAX_IMAGE_INPUT_BYTES: u64 = 8 * 1024 * 1024;
pub const MAX_IMAGE_PIXELS: u64 = 4 * 1024 * 1024;
pub const IMAGE_PROBE_BYTES: usize = 256 * 1024;
pub const MAX_IMAGE_FRAMES: u32 = 10_000;
pub const MAX_FRAME_RESOURCES: usize = 2;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ImageFormat {
    Png,
    Jpeg,
    Gif,
    Tiff,
    Webp,
    Avif,
    Bmp,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ImageLayout {
    WholeImage,
    Strips {
        rows_per_strip: u32,
    },
    Tiles {
        width: u32,
        height: u32,
    },
    /// The bounded metadata probe did not establish a TIFF layout.
    Unknown,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ImageHeader {
    pub format: ImageFormat,
    pub stored_width: u32,
    pub stored_height: u32,
    pub layout: ImageLayout,
}

/// Supplied by a real platform metadata/decode operation. Dimensions are after
/// orientation. Decoders must color-convert into an alpha-preserving sRGB output.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ImageMetadata {
    pub width: u32,
    pub height: u32,
    pub frame_count: u32,
    /// Total plays, including the first; None means infinite repetition.
    pub loop_count: Option<u32>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ImageViewport {
    /// Physical output pixels, not CSS points. Each dimension is at most 4096.
    pub width: u32,
    pub height: u32,
    /// 1 is fit; larger values magnify about the normalized source center.
    pub zoom: f64,
    pub center_x: f64,
    pub center_y: f64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ImageRegion {
    pub x: u32,
    pub y: u32,
    pub width: u32,
    pub height: u32,
}

/// Pure planning in oriented source and physical viewport coordinates. This
/// does not admit a whole-image decode or reserve any pixel resources.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ImageDetailGeometry {
    pub region: ImageRegion,
    pub source_scale: f64,
    pub source_origin_x: f64,
    pub source_origin_y: f64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ImagePass {
    Fit,
    Detail,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ImageDecodeRequest {
    pub generation: Generation,
    pub source_generation: Generation,
    pub frame_index: u32,
    pub pass: ImagePass,
    /// Whole-image thumbnail bound. A crop of this output is NOT source ROI.
    pub decode_max_edge: u32,
    /// Coordinates in the oriented source, before thumbnail scaling.
    pub region: ImageRegion,
    pub output_width: u32,
    pub output_height: u32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ImageDerivativeReason {
    EncodedInputLimit,
    WholeDecodeLimit,
    MetadataOutsideProbe,
    /// Real source tiles exist, but these platform adapters have no tile reader.
    TileReaderRequired,
}

/// An explicit `weft-media-derive` request, never evidence that a derivative exists. Equality
/// includes source version, ROI, frame, resolution and the output recipe.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ImageDerivativeRequest {
    pub original: SourceIdentity,
    pub reason: ImageDerivativeReason,
    pub frame_index: u32,
    pub region: Option<ImageRegion>,
    pub max_edge: u32,
    /// `weft_media::images`'s only current recipe: orientation applied, RGBA8 sRGB PNG.
    pub recipe_version: u32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ImagePhase {
    Probing,
    AwaitingMetadata,
    Ready,
    Decoding,
    Submitted,
    DerivativeRequired,
    Unsupported,
    Failed,
    Closing,
    Closed,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ImageReceipt {
    pub generation: Generation,
    pub frame_index: u32,
    pub pass: ImagePass,
    pub width: u32,
    pub height: u32,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ImageState {
    pub sequence: u64,
    pub generation: Generation,
    pub source_generation: Generation,
    pub source: SourceDescriptor,
    pub header: Option<ImageHeader>,
    pub metadata: Option<ImageMetadata>,
    pub viewport: Option<ImageViewport>,
    pub phase: ImagePhase,
    pub frame_index: u32,
    pub animating: bool,
    /// A draw/layer submission receipt. It does not assert a screen was painted.
    pub submitted: Option<ImageReceipt>,
    pub derivative: Option<ImageDerivativeRequest>,
    pub error: Option<MediaError>,
    pub close_complete: bool,
    pub close_error: Option<MediaError>,
}
