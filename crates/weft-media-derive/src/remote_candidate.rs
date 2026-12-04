//! Fixed MP4 stream copy from an already downloaded, immutable input in private scratch.
use crate::{
    CasSource, Container, DerivationReport, DerivationRequest, Error, Operation, Result, ToolPaths,
    process, video, work::Stop,
};
use std::{
    fs::OpenOptions,
    path::Path,
    time::{Duration, Instant},
};
use weft_plugin_sdk::CancellationToken;

/// Run the same packet-level verification as the CAS-backed generation path.
/// The caller owns the private directory (containing only `input`) until this
/// blocking operation joins, and retains the resulting `output.mp4` for upload.
pub fn render_remux(
    directory: &Path,
    source: CasSource,
    streams: Vec<u32>,
    tools: &ToolPaths,
    cancel: CancellationToken,
) -> Result<DerivationReport> {
    let started = Instant::now();
    let stop = Stop::cancellable(Duration::from_secs(180), cancel);
    let actual = process::inspect_tools_using(tools, &stop)?
        .video
        .ok_or(Error::Invalid("video tools required"))?;
    let request = DerivationRequest {
        recipe_version: 1,
        source,
        tools: actual,
        operation: Operation::Remux {
            container: Container::Mp4,
            streams,
        },
    };
    request.validate()?;
    let input = directory.join("input");
    if input.symlink_metadata()?.len() != request.source.size
        || process::file_hash(&input, crate::MAX_SOURCE_BYTES, &stop)? != request.source.hash
    {
        return Err(Error::Changed);
    }
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(directory.join("render.lock"))?;
    lock.try_lock().map_err(|_| Error::Worker)?;
    let (source_probe, _) = video::generate(tools, &lock, directory, &request, &stop, false)?;
    let verify = Instant::now();
    video::verify(tools, &lock, directory, &request, &source_probe, &stop)?;
    let output = directory.join("output.mp4");
    let output_limit = request.operation.output_limit();
    let (((), ()), (size, output_hash)) = stop.parallel(
        |stop| {
            stop.parallel(
                |stop| {
                    if input.symlink_metadata()?.len() != request.source.size
                        || process::file_hash(&input, crate::MAX_SOURCE_BYTES, stop)?
                            != request.source.hash
                    {
                        return Err(Error::Changed);
                    }
                    Ok(())
                },
                |stop| process::verify_tools(tools, &request.tools, stop),
            )
        },
        |stop| {
            let metadata = output.symlink_metadata()?;
            let size = metadata.len();
            if !metadata.is_file() || size == 0 || size > output_limit {
                return Err(Error::Capacity);
            }
            Ok((size, process::file_hash(&output, output_limit, stop)?))
        },
    )?;
    Ok(DerivationReport {
        key: request.key()?,
        output_hash,
        output_size: size,
        request,
        width: None,
        height: None,
        source_copy_ms: 0,
        first_generation_ms: started.elapsed().as_millis() as u64,
        validation_ms: verify.elapsed().as_millis() as u64,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[ignore = "requires real FFmpeg and FFprobe"]
    fn audio_only_remux_passes_packet_and_decode_verification() {
        let directory = tempfile::tempdir().unwrap();
        let tools = ToolPaths {
            ffmpeg: Some(std::env::var_os("WEFT_M10_FFMPEG").unwrap().into()),
            ffprobe: Some(std::env::var_os("WEFT_M10_FFPROBE").unwrap().into()),
            vips: None,
            vipsheader: None,
            ..Default::default()
        };
        let input = directory.path().join("input");
        assert!(
            std::process::Command::new(tools.path("ffmpeg").unwrap())
                .args([
                    "-nostdin",
                    "-v",
                    "error",
                    "-f",
                    "lavfi",
                    "-i",
                    "sine=frequency=440:duration=0.5",
                    "-c:a",
                    "aac",
                    "-f",
                    "mp4"
                ])
                .arg(&input)
                .status()
                .unwrap()
                .success()
        );
        let bytes = std::fs::read(input).unwrap();
        let hash = blake3::hash(&bytes).to_hex().to_string();
        let source = CasSource {
            hash: hash.clone(),
            size: bytes.len() as u64,
            version: hash,
        };
        let report = render_remux(
            directory.path(),
            source,
            vec![0],
            &tools,
            CancellationToken::new(),
        )
        .unwrap();
        let output = std::fs::read(directory.path().join("output.mp4")).unwrap();
        assert_eq!(report.output_size, output.len() as u64);
        assert_eq!(report.output_hash, blake3::hash(&output).to_hex().as_str());
    }
}
