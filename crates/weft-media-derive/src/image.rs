use crate::{
    DerivationRequest, Error, MAX_INPUT_PIXELS, Operation, Result,
    process::{self, Directory, ToolPaths},
    work::Stop,
};
use std::{collections::BTreeMap, fs::File, path::Path};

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
    let bytes = process::run(
        tools,
        "vipsheader",
        &["-a".into(), file.into()],
        Some(Directory {
            path: directory,
            lock,
        }),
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
        Some(Directory {
            path: directory,
            lock,
        }),
        stop,
        64 * 1024,
    )?;
    Ok(())
}

pub(crate) fn generate(
    tools: &ToolPaths,
    lock: &File,
    directory: &Path,
    request: &DerivationRequest,
    stop: &Stop,
) -> Result<Option<(u32, u32)>> {
    let source = header(tools, lock, directory, "input", stop)?;
    let oriented = if source.orientation >= 5 {
        (source.height, source.width)
    } else {
        (source.width, source.height)
    };
    let (input, bounds, edge) = match &request.operation {
        Operation::Thumbnail { max_edge } => ("input", oriented, *max_edge),
        Operation::Tile { region, max_edge } => {
            if region
                .x
                .checked_add(region.width)
                .is_none_or(|right| right > oriented.0)
                || region
                    .y
                    .checked_add(region.height)
                    .is_none_or(|bottom| bottom > oriented.1)
            {
                return Err(Error::Invalid("region lies outside the oriented original"));
            }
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
            vips(
                tools,
                lock,
                directory,
                vec![
                    "extract_area".into(),
                    "oriented.v".into(),
                    "region.v".into(),
                    region.x.to_string(),
                    region.y.to_string(),
                    region.width.to_string(),
                    region.height.to_string(),
                ],
                stop,
            )?;
            ("region.v", (region.width, region.height), *max_edge)
        }
        _ => return Err(Error::Invalid("image operation required")),
    };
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
    let preview = header(tools, lock, directory, "thumb.v", stop)?;
    if preview.width > bounds.0
        || preview.height > bounds.1
        || preview.width.max(preview.height) > edge
    {
        return Err(Error::Media("thumbnail exceeded oriented fit bounds"));
    }
    let rgba = match preview.bands {
        3 => {
            vips(
                tools,
                lock,
                directory,
                vec![
                    "bandjoin_const".into(),
                    "thumb.v".into(),
                    "rgba.v".into(),
                    "255".into(),
                ],
                stop,
            )?;
            "rgba.v"
        }
        4 => "thumb.v",
        _ => return Err(Error::Media("sRGB conversion did not produce RGB/RGBA")),
    };
    vips(
        tools,
        lock,
        directory,
        vec![
            "pngsave".into(),
            rgba.into(),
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
    Ok(Some((preview.width, preview.height)))
}

pub(crate) fn verify(
    tools: &ToolPaths,
    lock: &File,
    directory: &Path,
    request: &DerivationRequest,
    dimensions: (u32, u32),
    stop: &Stop,
) -> Result<()> {
    let output = header(tools, lock, directory, "output.png", stop)?;
    if (output.width, output.height) != dimensions
        || output.bands != 4
        || output.orientation != 1
        || output.fields.get("format").map(String::as_str) != Some("uchar")
        || output.fields.get("interpretation").map(String::as_str) != Some("srgb")
        || !output.fields.contains_key("icc-profile-data")
    {
        return Err(Error::Media("output is not upright RGBA8 sRGB PNG"));
    }
    if std::fs::metadata(directory.join("output.png"))?.len() > request.operation.output_limit() {
        return Err(Error::Capacity);
    }
    // avg evaluates the entire lazy PNG decode, exposing truncated pixel data.
    vips(
        tools,
        lock,
        directory,
        vec!["avg".into(), "output.png[fail_on=error]".into()],
        stop,
    )
}
