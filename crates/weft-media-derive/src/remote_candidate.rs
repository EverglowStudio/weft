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
    video::generate(tools, &lock, directory, &request, &stop)?;
    let verify = Instant::now();
    video::verify(tools, &lock, directory, &request, &stop)?;
    process::verify_tools(tools, &request.tools, &stop)?;
    let output = directory.join("output.mp4");
    let size = output.symlink_metadata()?.len();
    if size == 0 || size > request.operation.output_limit() {
        return Err(Error::Capacity);
    }
    Ok(DerivationReport {
        key: request.key()?,
        output_hash: process::file_hash(&output, request.operation.output_limit(), &stop)?,
        output_size: size,
        request,
        width: None,
        height: None,
        source_copy_ms: 0,
        first_generation_ms: started.elapsed().as_millis() as u64,
        validation_ms: verify.elapsed().as_millis() as u64,
    })
}
