use super::*;
use crate::ReadBuffer;
use std::io::{self, BufReader, Read, Seek, SeekFrom};
use tiff::{
    decoder::{ChunkType, Decoder},
    tags::Tag,
};

const PROBE_BLOCK: usize = 64 * 1024;
// imagesize checks up to two compatible brands after the HEIF major brand.
pub(super) const SIGNATURE_BYTES: u64 = 24;

pub(super) fn classify(bytes: &[u8]) -> Option<(imagesize::ImageType, ImageFormat)> {
    use imagesize::{Compression, ImageType};
    let kind = imagesize::image_type(bytes).ok()?;
    let format = match kind {
        ImageType::Png => ImageFormat::Png,
        ImageType::Jpeg => ImageFormat::Jpeg,
        ImageType::Gif => ImageFormat::Gif,
        ImageType::Tiff => ImageFormat::Tiff,
        ImageType::Bmp => {
            // BM alone does not establish the Windows signed 32-bit DIB layout.
            let dib = u32::from_le_bytes(bytes.get(14..18)?.try_into().ok()?);
            if !matches!(dib, 40 | 52 | 56 | 108 | 124) {
                return None;
            }
            ImageFormat::Bmp
        }
        ImageType::Webp => match bytes.get(12..16)? {
            b"VP8 " | b"VP8L" => ImageFormat::Webp,
            b"VP8X" if bytes.get(20)? & 0x02 == 0 => ImageFormat::Webp,
            _ => return None,
        },
        // Other ftyp containers (including MP4) also match imagesize's HEIF detector.
        ImageType::Heif(Compression::Av1) => {
            let end = u32::from_be_bytes(bytes[..4].try_into().ok()?) as usize;
            let compatible = bytes.get(16..end.min(SIGNATURE_BYTES as usize))?;
            let mut still = false;
            let major = bytes.get(8..)?.first_chunk::<4>()?;
            for brand in std::iter::once(major).chain(compatible.as_chunks::<4>().0) {
                match brand {
                    b"avis" => return None,
                    b"avif" => still = true,
                    _ => {}
                }
            }
            if !still {
                return None;
            }
            ImageFormat::Avif
        }
        _ => return None,
    };
    Some((kind, format))
}

struct Chunk {
    offset: u64,
    buffer: ReadBuffer,
}

/// Synchronous metadata parsers request ranges through Read/Seek. A missing
/// block stops parsing; the async owner fetches it through `weft-media` and retries.
/// No parser sees an entire file or an unbudgeted Vec of source bytes.
struct ProbeReader<'a> {
    chunks: &'a [Chunk],
    size: u64,
    position: u64,
    missing: Option<u64>,
}
impl Read for ProbeReader<'_> {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        if output.is_empty() || self.position >= self.size {
            return Ok(0);
        }
        if let Some(chunk) = self.chunks.iter().find(|chunk| {
            self.position >= chunk.offset
                && self.position < chunk.offset + chunk.buffer.len() as u64
        }) {
            let bytes = chunk
                .buffer
                .bytes()
                .map_err(|_| io::Error::other("image source is no longer current"))?;
            let offset = (self.position - chunk.offset) as usize;
            let length = output.len().min(bytes.len() - offset);
            output[..length].copy_from_slice(&bytes[offset..offset + length]);
            self.position += length as u64;
            return Ok(length);
        }
        self.missing = Some(self.position / PROBE_BLOCK as u64 * PROBE_BLOCK as u64);
        Err(io::ErrorKind::WouldBlock.into())
    }
}
impl Seek for ProbeReader<'_> {
    fn seek(&mut self, from: SeekFrom) -> io::Result<u64> {
        self.position = match from {
            SeekFrom::Start(value) => Some(value),
            SeekFrom::End(value) => self.size.checked_add_signed(value),
            SeekFrom::Current(value) => self.position.checked_add_signed(value),
        }
        .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
        Ok(self.position)
    }
}

pub(super) async fn header(
    media: &MediaSession,
    generation: u64,
    size: u64,
) -> MediaResult<Option<ImageHeader>> {
    if size < 12 {
        return Err(MediaError::Integrity);
    }
    let mut chunks = Vec::new();
    let mut offset = 0;
    let mut used = 0;
    loop {
        let length = (size - offset).min(PROBE_BLOCK as u64) as usize;
        // None means specifically the metadata read budget was exhausted; an
        // actual `weft-media` admission Busy remains retryable, not a derivation request.
        if used + length > IMAGE_PROBE_BYTES {
            return Ok(None);
        }
        let buffer = media
            .read_at(generation, offset, length, WorkPriority::Visible)?
            .wait()
            .await?;
        used += length;
        chunks.push(Chunk { offset, buffer });
        let (kind, format) = classify(chunks[0].buffer.bytes()?).ok_or(MediaError::Unsupported)?;
        let mut reader = ProbeReader {
            chunks: &chunks,
            size,
            position: 0,
            missing: None,
        };
        let result = parse(kind, format, &mut reader);
        if let Some(missing) = reader.missing {
            offset = missing;
        } else {
            return result.map(Some);
        }
    }
}

fn parse(
    kind: imagesize::ImageType,
    format: ImageFormat,
    reader: &mut ProbeReader<'_>,
) -> MediaResult<ImageHeader> {
    let (stored_width, stored_height, layout) = if format == ImageFormat::Tiff {
        tiff_header(reader)?
    } else {
        // imagesize's WebP parser expects the cursor just after RIFF/WEBP.
        if format == ImageFormat::Webp {
            reader
                .seek(SeekFrom::Start(12))
                .map_err(|_| MediaError::Integrity)?;
        }
        let dimensions = kind
            .reader_size(&mut BufReader::new(&mut *reader))
            .map_err(|_| MediaError::Integrity)?;
        let width = u32::try_from(dimensions.width).map_err(|_| MediaError::InvalidInput)?;
        let mut height = u32::try_from(dimensions.height).map_err(|_| MediaError::InvalidInput)?;
        if format == ImageFormat::Bmp {
            // imagesize 0.14 returns both signed Windows fields as unsigned values.
            height = (height as i32).checked_abs().ok_or(MediaError::Integrity)? as u32;
            validate_bmp(reader.chunks[0].buffer.bytes()?, reader.size, width, height)?;
        }
        (width, height, ImageLayout::WholeImage)
    };
    if stored_width == 0 || stored_height == 0 {
        return Err(MediaError::Integrity);
    }
    Ok(ImageHeader {
        format,
        stored_width,
        stored_height,
        layout,
    })
}

fn validate_bmp(bytes: &[u8], size: u64, width: u32, height: u32) -> MediaResult<()> {
    let header = bytes.first_chunk::<34>().ok_or(MediaError::Integrity)?;
    let offset = u32::from_le_bytes(header[10..14].try_into().unwrap());
    let dib = u32::from_le_bytes(header[14..18].try_into().unwrap());
    if width > i32::MAX as u32 || header[26..28] != [1, 0] || offset < 14 + dib {
        return Err(MediaError::Integrity);
    }
    let bits = u16::from_le_bytes([header[28], header[29]]);
    if !matches!(bits, 1 | 4 | 8 | 16 | 24 | 32) || header[30..34] != [0; 4] {
        return Err(MediaError::Unsupported);
    }
    // BI_RGB rows are DWORD-aligned. Both dimensions fit positive i32.
    let stride = (u64::from(width) * u64::from(bits)).div_ceil(32) * 4;
    if u64::from(offset) + stride * u64::from(height) > size {
        return Err(MediaError::Integrity);
    }
    Ok(())
}

fn tiff_header(reader: &mut ProbeReader<'_>) -> MediaResult<(u32, u32, ImageLayout)> {
    // Metadata only: never call read_image/read_chunk. The library keeps its
    // default 1 MiB per-value IFD limit; parser scratch is separate from input.
    let mut decoder = Decoder::new(reader).map_err(|_| MediaError::Integrity)?;
    let (width, height) = decoder.dimensions().map_err(|_| MediaError::Integrity)?;
    let layout = match decoder.get_chunk_type() {
        ChunkType::Tile => match (
            decoder.get_tag_u32(Tag::TileWidth),
            decoder.get_tag_u32(Tag::TileLength),
        ) {
            (Ok(width), Ok(height)) if width > 0 && height > 0 => {
                ImageLayout::Tiles { width, height }
            }
            _ => ImageLayout::Unknown,
        },
        ChunkType::Strip => decoder
            .get_tag_u32(Tag::RowsPerStrip)
            .map(|rows_per_strip| ImageLayout::Strips { rows_per_strip })
            .unwrap_or(ImageLayout::Unknown),
    };
    Ok((width, height, layout))
}

pub(super) fn reason(header: &ImageHeader, size: u64) -> Option<ImageDerivativeReason> {
    let large = u64::from(header.stored_width) * u64::from(header.stored_height) > MAX_IMAGE_PIXELS;
    if (large || size > MAX_IMAGE_INPUT_BYTES) && matches!(header.layout, ImageLayout::Tiles { .. })
    {
        Some(ImageDerivativeReason::TileReaderRequired)
    } else if large {
        Some(ImageDerivativeReason::WholeDecodeLimit)
    } else if size > MAX_IMAGE_INPUT_BYTES {
        Some(ImageDerivativeReason::EncodedInputLimit)
    } else {
        None
    }
}
