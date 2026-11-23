use crate::{
    CasSource, DerivationRequest, Error, ImagePixelSize, ImageSourceInfo, MAX_IMAGE_EDGE,
    MAX_IMAGE_OUTPUT_BYTES, MAX_INPUT_PIXELS, MAX_REQUEST_BYTES, Operation, RECIPE_VERSION, Result,
    ToolIdentity,
    process::{self, Directory, ToolPaths},
    work::Stop,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs::File,
    io::{Read, Seek, SeekFrom},
    path::Path,
};

// Internal to the one media worker, never an SDK or product metadata API.
pub(crate) const IMAGE_INFO_CONTEXT: &[u8] = b"weft.media-derive.image-info.v1";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ImageInfoKind {
    OriginalFrame0,
    PublishedPng,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ImageInfoRequest {
    pub source: CasSource,
    pub tools: ToolIdentity,
    pub kind: ImageInfoKind,
}

#[derive(Serialize, Deserialize)]
#[serde(
    tag = "kind",
    content = "facts",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub(crate) enum ImageInfo {
    OriginalFrame0(ImageSourceInfo),
    PublishedPng(ImagePixelSize),
}

impl ImageInfoRequest {
    pub fn canonical(&self) -> Result<String> {
        DerivationRequest {
            recipe_version: RECIPE_VERSION,
            source: self.source.clone(),
            tools: self.tools.clone(),
            operation: Operation::Thumbnail { max_edge: 1 },
        }
        .validate()?;
        if self.source.version != self.source.hash {
            return Err(Error::Invalid("inspection requires content version"));
        }
        if self.kind == ImageInfoKind::PublishedPng && self.source.size > MAX_IMAGE_OUTPUT_BYTES {
            return Err(Error::Capacity);
        }
        let value =
            serde_json::to_string(self).map_err(|_| Error::Invalid("image info encoding"))?;
        if value.len() > MAX_REQUEST_BYTES {
            return Err(Error::Capacity);
        }
        Ok(value)
    }

    pub fn parse(text: &str) -> Result<Self> {
        if text.len() > MAX_REQUEST_BYTES {
            return Err(Error::Capacity);
        }
        let request: Self =
            serde_json::from_str(text).map_err(|_| Error::Invalid("image info JSON"))?;
        if request.canonical()? != text {
            return Err(Error::Invalid("image info must use canonical encoding"));
        }
        Ok(request)
    }

    pub fn target(&self, info: &ImageInfo) -> Result<weft_plugin_sdk::Target> {
        let metadata =
            serde_json::to_vec(info).map_err(|_| Error::Invalid("image facts encoding"))?;
        if metadata.len() > MAX_REQUEST_BYTES {
            return Err(Error::Capacity);
        }
        Ok(weft_plugin_sdk::Target {
            id: self.canonical()?,
            display_name: "image-info".into(),
            version: self.source.hash.clone(),
            size: Some(self.source.size),
            metadata,
            ..Default::default()
        })
    }

    pub fn facts(&self, target: weft_plugin_sdk::Target) -> Result<ImageInfo> {
        if target.id != self.canonical()?
            || target.version != self.source.hash
            || target.size != Some(self.source.size)
            || target.directory
        {
            return Err(Error::Changed);
        }
        if target.metadata.len() > MAX_REQUEST_BYTES {
            return Err(Error::Capacity);
        }
        let info: ImageInfo = serde_json::from_slice(&target.metadata)
            .map_err(|_| Error::Media("image facts JSON"))?;
        match &info {
            ImageInfo::OriginalFrame0(value) if self.kind == ImageInfoKind::OriginalFrame0 => {
                let oriented = oriented_size(
                    value.stored_width,
                    value.stored_height,
                    value.exif_orientation,
                );
                if value.source != self.source
                    || value.stored_width == 0
                    || value.stored_height == 0
                    || u64::from(value.stored_width) * u64::from(value.stored_height)
                        > MAX_INPUT_PIXELS
                    || !(1..=8).contains(&value.exif_orientation)
                    || oriented != (value.oriented_width, value.oriented_height)
                {
                    return Err(Error::Changed);
                }
            }
            ImageInfo::PublishedPng(value) if self.kind == ImageInfoKind::PublishedPng => {
                if value.width == 0
                    || value.height == 0
                    || value.width.max(value.height) > MAX_IMAGE_EDGE
                {
                    return Err(Error::Capacity);
                }
            }
            _ => return Err(Error::Changed),
        }
        Ok(info)
    }
}

fn oriented_size(width: u32, height: u32, orientation: u32) -> (u32, u32) {
    if orientation >= 5 {
        (height, width)
    } else {
        (width, height)
    }
}

pub(crate) fn bounds(operation: &Operation, width: u32, height: u32) -> Result<((u32, u32), u32)> {
    match operation {
        Operation::Thumbnail { max_edge } => Ok(((width, height), *max_edge)),
        Operation::Tile { region, max_edge } => {
            if region.width == 0
                || region.height == 0
                || region
                    .x
                    .checked_add(region.width)
                    .is_none_or(|right| right > width)
                || region
                    .y
                    .checked_add(region.height)
                    .is_none_or(|bottom| bottom > height)
            {
                return Err(Error::Invalid("region lies outside the oriented original"));
            }
            Ok(((region.width, region.height), *max_edge))
        }
        _ => Err(Error::Invalid("image operation required")),
    }
}

struct Header {
    width: u32,
    height: u32,
    bands: u32,
    orientation: u32,
    fields: BTreeMap<String, String>,
}

fn header(
    tools: &ToolPaths,
    lock: &File,
    directory: &Path,
    file: &str,
    stop: &Stop,
) -> Result<Header> {
    header_with_pid(tools, lock, directory, file, "tool.pid", stop)
}

fn header_with_pid(
    tools: &ToolPaths,
    lock: &File,
    directory: &Path,
    file: &str,
    pid_file: &'static str,
    stop: &Stop,
) -> Result<Header> {
    let bytes = process::run(
        tools,
        "vipsheader",
        &["-a".into(), file.into()],
        Some(Directory::with_pid_file(directory, lock, pid_file)),
        stop,
        64 * 1024,
    )?;
    let text = std::str::from_utf8(&bytes).map_err(|_| Error::Media("libvips header encoding"))?;
    let fields: BTreeMap<_, _> = text
        .lines()
        .filter_map(|line| line.split_once(": "))
        .map(|(key, value)| (key.to_owned(), value.trim().to_owned()))
        .collect();
    let integer = |key: &str| {
        fields
            .get(key)
            .and_then(|value| value.parse::<u32>().ok())
            .ok_or(Error::Media("missing image dimensions/bands"))
    };
    let width = integer("width")?;
    let height = integer("height")?;
    let bands = integer("bands")?;
    let orientation = match fields.get("orientation") {
        Some(value) => value
            .parse()
            .map_err(|_| Error::Media("image orientation"))?,
        None => 1,
    };
    if width == 0
        || height == 0
        || u64::from(width) * u64::from(height) > MAX_INPUT_PIXELS
        || !(1..=4).contains(&bands)
        || !(1..=8).contains(&orientation)
    {
        return Err(Error::Capacity);
    }
    // CICP/HDR and gain maps need an explicit colour pipeline outside recipe 1.
    if fields
        .keys()
        .any(|key| key.starts_with("cicp-") || key == "gainmap")
        || !fields
            .get("format")
            .is_some_and(|format| matches!(format.as_str(), "uchar" | "ushort"))
    {
        return Err(Error::Media("recipe 1 requires an SDR integer image"));
    }
    Ok(Header {
        width,
        height,
        bands,
        orientation,
        fields,
    })
}

fn vips(
    tools: &ToolPaths,
    lock: &File,
    directory: &Path,
    args: Vec<String>,
    stop: &Stop,
) -> Result<()> {
    vips_with_pid(tools, lock, directory, args, "tool.pid", stop)
}

fn vips_with_pid(
    tools: &ToolPaths,
    lock: &File,
    directory: &Path,
    args: Vec<String>,
    pid_file: &'static str,
    stop: &Stop,
) -> Result<()> {
    let mut limited = vec![
        "--vips-concurrency=2".into(),
        "--vips-cache-max=0".into(),
        "--vips-cache-max-memory=33554432".into(),
        "--vips-cache-max-files=8".into(),
    ];
    limited.extend(args);
    process::run(
        tools,
        "vips",
        &limited,
        Some(Directory::with_pid_file(directory, lock, pid_file)),
        stop,
        64 * 1024,
    )?;
    Ok(())
}

const PNG_TARGET_OPTIONS: &str = "output.png[bitdepth=8,compression=6,keep=icc]";
const VIPS_MAGIC_INTEL: u32 = 0xb6a6_f208;
const VIPS_MAGIC_SPARC: u32 = 0x08f2_a6b6;
const MAX_VIPS_XML_BYTES: u64 = 256 * 1024;

fn is_direct_rgba(source: &Header) -> bool {
    source.bands == 4
        && matches!(
            source.fields.get("interpretation").map(String::as_str),
            Some("srgb" | "rgb16")
        )
}

fn read_png_dimensions(path: &Path) -> Option<(u32, u32)> {
    let mut header_bytes = [0_u8; 24];
    File::open(path).ok()?.read_exact(&mut header_bytes).ok()?;
    if &header_bytes[0..8] != b"\x89PNG\r\n\x1a\n"
        || header_bytes[8..12] != 13_u32.to_be_bytes()
        || &header_bytes[12..16] != b"IHDR"
    {
        return None;
    }
    let width = u32::from_be_bytes(header_bytes[16..20].try_into().ok()?);
    let height = u32::from_be_bytes(header_bytes[20..24].try_into().ok()?);
    if width == 0 || height == 0 || u64::from(width) * u64::from(height) > MAX_INPUT_PIXELS {
        return None;
    }
    Some((width, height))
}

fn read_vips_preview(path: &Path) -> Option<(u32, u32, u32)> {
    let mut file = File::open(path).ok()?;
    let file_len = file.metadata().ok()?.len();
    if file_len < 64 {
        return None;
    }
    let mut raw = [0_u8; 64];
    file.read_exact(&mut raw).ok()?;
    let magic_be = u32::from_be_bytes(raw[0..4].try_into().ok()?);
    let little_endian = match magic_be {
        VIPS_MAGIC_INTEL => true,
        VIPS_MAGIC_SPARC => false,
        _ => return None,
    };
    let read_u32 = |offset: usize| -> Option<u32> {
        let bytes: [u8; 4] = raw[offset..offset + 4].try_into().ok()?;
        Some(if little_endian {
            u32::from_le_bytes(bytes)
        } else {
            u32::from_be_bytes(bytes)
        })
    };
    let read_i32 = |offset: usize| -> Option<i32> {
        let bytes: [u8; 4] = raw[offset..offset + 4].try_into().ok()?;
        Some(if little_endian {
            i32::from_le_bytes(bytes)
        } else {
            i32::from_be_bytes(bytes)
        })
    };
    let width = read_u32(4)?;
    let height = read_u32(8)?;
    let bands = read_u32(12)?;
    let band_fmt = read_i32(20)?;
    let coding = read_i32(24)?;
    if coding != 0 || width == 0 || height == 0 || !matches!(bands, 3 | 4) {
        return None;
    }
    let pixels = u64::from(width).checked_mul(u64::from(height))?;
    if pixels > MAX_INPUT_PIXELS {
        return None;
    }
    let sample_bytes = match band_fmt {
        0 => 1_u64,
        2 => 2_u64,
        _ => return None,
    };
    let pixel_bytes = pixels
        .checked_mul(u64::from(bands))?
        .checked_mul(sample_bytes)?;
    let xml_offset = 64_u64.checked_add(pixel_bytes)?;
    let xml_len = file_len.checked_sub(xml_offset)?;
    if xml_len > MAX_VIPS_XML_BYTES {
        return None;
    }
    if xml_len > 0 {
        file.seek(SeekFrom::Start(xml_offset)).ok()?;
        let mut xml = vec![0_u8; xml_len as usize];
        file.read_exact(&mut xml).ok()?;
        let text = std::str::from_utf8(&xml).ok()?;
        if text.contains("name=\"cicp-") || text.contains("name=\"gainmap\"") {
            return None;
        }
        if let Some(rest) = text.split("name=\"orientation\">").nth(1) {
            let value = rest.split('<').next()?.trim().parse::<u32>().ok()?;
            if !(1..=8).contains(&value) {
                return None;
            }
        }
    }
    Some((width, height, bands))
}

pub(crate) fn generate(
    tools: &ToolPaths,
    lock: &File,
    directory: &Path,
    request: &DerivationRequest,
    stop: &Stop,
) -> Result<Option<(u32, u32)>> {
    let source = header(tools, lock, directory, "input", stop)?;
    let oriented = oriented_size(source.width, source.height, source.orientation);
    let (bounds, edge) = bounds(&request.operation, oriented.0, oriented.1)?;
    let input = match &request.operation {
        Operation::Thumbnail { .. } => "input",
        Operation::Tile { region, .. } => {
            let extract_source = if source.orientation == 1 {
                "input[fail_on=error]"
            } else {
                vips(
                    tools,
                    lock,
                    directory,
                    vec![
                        "autorot".into(),
                        "input[fail_on=error]".into(),
                        "oriented.v".into(),
                    ],
                    stop,
                )?;
                "oriented.v"
            };
            vips(
                tools,
                lock,
                directory,
                vec![
                    "extract_area".into(),
                    extract_source.into(),
                    "region.v".into(),
                    region.x.to_string(),
                    region.y.to_string(),
                    region.width.to_string(),
                    region.height.to_string(),
                ],
                stop,
            )?;
            "region.v"
        }
        _ => return Err(Error::Invalid("image operation required")),
    };
    if is_direct_rgba(&source) {
        vips(
            tools,
            lock,
            directory,
            vec![
                "thumbnail".into(),
                input.into(),
                PNG_TARGET_OPTIONS.into(),
                edge.to_string(),
                "--size".into(),
                "down".into(),
                "--output-profile".into(),
                "srgb".into(),
                "--intent".into(),
                "relative".into(),
                "--fail-on".into(),
                "error".into(),
            ],
            stop,
        )?;
        let (width, height) = match read_png_dimensions(&directory.join("output.png")) {
            Some(dims) => dims,
            None => {
                let preview = header(tools, lock, directory, "output.png", stop)?;
                (preview.width, preview.height)
            }
        };
        if width > bounds.0 || height > bounds.1 || width.max(height) > edge {
            return Err(Error::Media("thumbnail exceeded oriented fit bounds"));
        }
        return Ok(Some((width, height)));
    }
    // vips_thumbnail applies EXIF once and exports ICC at depth 8; unlike
    // thumbnail_image, this file API can use loader shrink/pyramid facilities.
    vips(
        tools,
        lock,
        directory,
        vec![
            "thumbnail".into(),
            input.into(),
            "thumb.v".into(),
            edge.to_string(),
            "--size".into(),
            "down".into(),
            "--output-profile".into(),
            "srgb".into(),
            "--intent".into(),
            "relative".into(),
            "--fail-on".into(),
            "error".into(),
        ],
        stop,
    )?;
    let (preview_width, preview_height, preview_bands) =
        match read_vips_preview(&directory.join("thumb.v")) {
            Some(preview) => preview,
            None => {
                let preview = header(tools, lock, directory, "thumb.v", stop)?;
                (preview.width, preview.height, preview.bands)
            }
        };
    if preview_width > bounds.0
        || preview_height > bounds.1
        || preview_width.max(preview_height) > edge
    {
        return Err(Error::Media("thumbnail exceeded oriented fit bounds"));
    }
    match preview_bands {
        3 => {
            vips(
                tools,
                lock,
                directory,
                vec![
                    "bandjoin_const".into(),
                    "thumb.v".into(),
                    PNG_TARGET_OPTIONS.into(),
                    "255".into(),
                ],
                stop,
            )?;
        }
        4 => {
            vips(
                tools,
                lock,
                directory,
                vec![
                    "pngsave".into(),
                    "thumb.v".into(),
                    "output.png".into(),
                    "--bitdepth".into(),
                    "8".into(),
                    "--compression".into(),
                    "6".into(),
                    "--keep".into(),
                    "icc".into(),
                ],
                stop,
            )?;
        }
        _ => return Err(Error::Media("sRGB conversion did not produce RGB/RGBA")),
    }
    Ok(Some((preview_width, preview_height)))
}

pub(crate) fn verify(
    tools: &ToolPaths,
    lock: &File,
    directory: &Path,
    request: &DerivationRequest,
    dimensions: (u32, u32),
    stop: &Stop,
) -> Result<()> {
    if std::fs::metadata(directory.join("output.png"))?.len() > request.operation.output_limit() {
        return Err(Error::Capacity);
    }
    validate_and_decode_png(tools, lock, directory, "output.png", stop, |output| {
        if (output.width, output.height) != dimensions {
            return Err(Error::Media("published image dimensions changed"));
        }
        Ok(())
    })
}

fn validate_and_decode_png<T>(
    tools: &ToolPaths,
    lock: &File,
    directory: &Path,
    file: &str,
    stop: &Stop,
    check: impl FnOnce(&Header) -> Result<T>,
) -> Result<T> {
    let validate = |stop: &Stop| {
        let header = header_with_pid(tools, lock, directory, file, "probe.pid", stop)?;
        let value = check(&header)?;
        verify_png_header(directory, file, &header)?;
        Ok(value)
    };
    // avg evaluates every pixel. Only start it early for a bounded PNG.
    let decode = |stop: &Stop| {
        vips(
            tools,
            lock,
            directory,
            vec!["avg".into(), format!("{file}[fail_on=error]")],
            stop,
        )
    };
    if read_png_dimensions(&directory.join(file)).is_some_and(|(w, h)| w.max(h) <= MAX_IMAGE_EDGE) {
        stop.parallel(validate, decode).map(|(value, ())| value)
    } else {
        let value = validate(stop)?;
        decode(stop)?;
        Ok(value)
    }
}

fn verify_png_header(directory: &Path, file: &str, output: &Header) -> Result<()> {
    let mut signature = [0; 8];
    File::open(directory.join(file))?.read_exact(&mut signature)?;
    if signature != *b"\x89PNG\r\n\x1a\n"
        || output.bands != 4
        || output.orientation != 1
        || output.fields.get("format").map(String::as_str) != Some("uchar")
        || output.fields.get("interpretation").map(String::as_str) != Some("srgb")
        || !output.fields.contains_key("icc-profile-data")
    {
        return Err(Error::Media("output is not upright RGBA8 sRGB PNG"));
    }
    Ok(())
}

pub(crate) fn inspect(
    tools: &ToolPaths,
    lock: &File,
    directory: &Path,
    request: &ImageInfoRequest,
    stop: &Stop,
) -> Result<ImageInfo> {
    match request.kind {
        ImageInfoKind::OriginalFrame0 => {
            let actual = header(tools, lock, directory, "input", stop)?;
            let (oriented_width, oriented_height) =
                oriented_size(actual.width, actual.height, actual.orientation);
            Ok(ImageInfo::OriginalFrame0(ImageSourceInfo {
                source: request.source.clone(),
                stored_width: actual.width,
                stored_height: actual.height,
                exif_orientation: actual.orientation,
                oriented_width,
                oriented_height,
            }))
        }
        ImageInfoKind::PublishedPng => {
            validate_and_decode_png(tools, lock, directory, "input", stop, |actual| {
                if actual.width.max(actual.height) > MAX_IMAGE_EDGE {
                    return Err(Error::Capacity);
                }
                Ok(ImageInfo::PublishedPng(ImagePixelSize {
                    width: actual.width,
                    height: actual.height,
                }))
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Region, ToolFingerprint};

    fn request(kind: ImageInfoKind) -> ImageInfoRequest {
        let tool = ToolFingerprint {
            version: "test-version".into(),
            executable_blake3: "b".repeat(64),
            version_output_blake3: "c".repeat(64),
        };
        ImageInfoRequest {
            source: CasSource {
                hash: "a".repeat(64),
                size: 128,
                version: "a".repeat(64),
            },
            tools: ToolIdentity::Vips {
                vips: tool.clone(),
                vipsheader: tool,
            },
            kind,
        }
    }

    #[test]
    fn inspection_requests_are_bounded_canonical_and_content_versioned() {
        let mut request = request(ImageInfoKind::OriginalFrame0);
        let canonical = request.canonical().unwrap();
        assert_eq!(
            ImageInfoRequest::parse(&canonical)
                .unwrap()
                .canonical()
                .unwrap(),
            canonical
        );
        assert!(ImageInfoRequest::parse(&format!(" {canonical}")).is_err());
        let mut extra: serde_json::Value = serde_json::from_str(&canonical).unwrap();
        extra["arbitrary_metadata"] = true.into();
        assert!(ImageInfoRequest::parse(&extra.to_string()).is_err());
        assert!(matches!(
            ImageInfoRequest::parse(&"x".repeat(MAX_REQUEST_BYTES + 1)),
            Err(Error::Capacity)
        ));
        request.source.version = "caller-label".into();
        assert!(matches!(
            request.canonical(),
            Err(Error::Invalid("inspection requires content version"))
        ));
        request.source.version = request.source.hash.clone();
        request.kind = ImageInfoKind::PublishedPng;
        request.source.size = MAX_IMAGE_OUTPUT_BYTES + 1;
        assert!(matches!(request.canonical(), Err(Error::Capacity)));
    }

    #[test]
    fn original_facts_require_matching_identity_and_valid_exif_geometry() {
        let request = request(ImageInfoKind::OriginalFrame0);
        for orientation in 1..=8 {
            let oriented = if orientation >= 5 {
                (4000, 6000)
            } else {
                (6000, 4000)
            };
            let source = ImageSourceInfo {
                source: request.source.clone(),
                stored_width: 6000,
                stored_height: 4000,
                exif_orientation: orientation,
                oriented_width: oriented.0,
                oriented_height: oriented.1,
            };
            let target = request
                .target(&ImageInfo::OriginalFrame0(source.clone()))
                .unwrap();
            assert!(
                matches!(request.facts(target.clone()), Ok(ImageInfo::OriginalFrame0(value)) if value == source)
            );
            let mut changed = target.clone();
            changed.version = "d".repeat(64);
            assert!(matches!(request.facts(changed), Err(Error::Changed)));
            let mut changed = target;
            changed.size = Some(request.source.size + 1);
            assert!(matches!(request.facts(changed), Err(Error::Changed)));
            let mut changed = source.clone();
            changed.oriented_width += 1;
            assert!(matches!(
                request.facts(request.target(&ImageInfo::OriginalFrame0(changed)).unwrap()),
                Err(Error::Changed)
            ));
            let mut changed = source;
            changed.source.hash = "d".repeat(64);
            assert!(matches!(
                request.facts(request.target(&ImageInfo::OriginalFrame0(changed)).unwrap()),
                Err(Error::Changed)
            ));
        }
        for orientation in [0, 9] {
            let source = ImageSourceInfo {
                source: request.source.clone(),
                stored_width: 6000,
                stored_height: 4000,
                exif_orientation: orientation,
                oriented_width: 6000,
                oriented_height: 4000,
            };
            assert!(matches!(
                request.facts(request.target(&ImageInfo::OriginalFrame0(source)).unwrap()),
                Err(Error::Changed)
            ));
        }
    }

    #[test]
    fn output_facts_cannot_substitute_for_original_or_exceed_pixel_limits() {
        let request = request(ImageInfoKind::PublishedPng);
        let info = ImageInfo::PublishedPng(ImagePixelSize {
            width: 2048,
            height: 1024,
        });
        let target = request.target(&info).unwrap();
        assert!(matches!(
            request.facts(target.clone()),
            Ok(ImageInfo::PublishedPng(_))
        ));
        let mut overlong = target;
        overlong.metadata = vec![b' '; MAX_REQUEST_BYTES + 1];
        assert!(matches!(request.facts(overlong), Err(Error::Capacity)));
        for (width, height) in [(0, 1), (1, 0), (MAX_IMAGE_EDGE + 1, 1)] {
            let info = ImageInfo::PublishedPng(ImagePixelSize { width, height });
            assert!(matches!(
                request.facts(request.target(&info).unwrap()),
                Err(Error::Capacity)
            ));
        }
        let mut original_request = request.clone();
        original_request.kind = ImageInfoKind::OriginalFrame0;
        assert!(matches!(
            original_request.facts(original_request.target(&info).unwrap()),
            Err(Error::Changed)
        ));
    }

    #[test]
    fn tile_bounds_use_the_oriented_half_open_rectangle() {
        let tile = |region| Operation::Tile {
            region,
            max_edge: 128,
        };
        let region = Region {
            x: 280,
            y: 520,
            width: 120,
            height: 80,
        };
        assert_eq!(bounds(&tile(region), 400, 600).unwrap(), ((120, 80), 128));
        assert!(bounds(&tile(region), 600, 400).is_err());
        for region in [
            Region {
                x: 399,
                y: 0,
                width: 2,
                height: 1,
            },
            Region {
                x: 0,
                y: 599,
                width: 1,
                height: 2,
            },
            Region {
                x: u32::MAX,
                y: 0,
                width: 1,
                height: 1,
            },
            Region {
                x: 0,
                y: 0,
                width: 0,
                height: 1,
            },
        ] {
            assert!(bounds(&tile(region), 400, 600).is_err());
        }
    }

    #[test]
    fn png_ihdr_and_vips_preview_parsers_reject_malformed_or_hdr_headers() {
        let root = tempfile::tempdir().unwrap();
        let png = root.path().join("valid.png");
        let mut bytes = Vec::new();
        bytes.extend_from_slice(b"\x89PNG\r\n\x1a\n");
        bytes.extend_from_slice(&13_u32.to_be_bytes());
        bytes.extend_from_slice(b"IHDR");
        bytes.extend_from_slice(&640_u32.to_be_bytes());
        bytes.extend_from_slice(&480_u32.to_be_bytes());
        std::fs::write(&png, &bytes).unwrap();
        assert_eq!(read_png_dimensions(&png), Some((640, 480)));

        let bad_png = root.path().join("bad.png");
        std::fs::write(&bad_png, b"not-a-png-file-at-all-123456").unwrap();
        assert_eq!(read_png_dimensions(&bad_png), None);

        let vips_path = root.path().join("thumb.v");
        let mut header_bytes = vec![0_u8; 64];
        header_bytes[0..4].copy_from_slice(&VIPS_MAGIC_INTEL.to_be_bytes());
        header_bytes[4..8].copy_from_slice(&4_u32.to_le_bytes());
        header_bytes[8..12].copy_from_slice(&2_u32.to_le_bytes());
        header_bytes[12..16].copy_from_slice(&3_u32.to_le_bytes());
        header_bytes[20..24].copy_from_slice(&0_i32.to_le_bytes());
        header_bytes[24..28].copy_from_slice(&0_i32.to_le_bytes());
        header_bytes.extend_from_slice(&[0_u8; 4 * 2 * 3]);
        header_bytes
            .extend_from_slice(b"<root><field type=\"gint\" name=\"orientation\">1</field></root>");
        std::fs::write(&vips_path, &header_bytes).unwrap();
        assert_eq!(read_vips_preview(&vips_path), Some((4, 2, 3)));

        let hdr_vips = root.path().join("hdr.v");
        let mut hdr_bytes = header_bytes.clone();
        hdr_bytes.extend_from_slice(b"<field name=\"cicp-transfer-characteristics\">16</field>");
        std::fs::write(&hdr_vips, &hdr_bytes).unwrap();
        assert_eq!(read_vips_preview(&hdr_vips), None);
    }
}
