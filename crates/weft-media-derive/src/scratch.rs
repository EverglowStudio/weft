use crate::ffmpeg_progress::Stage;
use crate::{
    CasSource, DerivationReport, DerivationRequest, Error, MAX_CACHE_BYTES, MAX_CANDIDATES,
    MAX_OUTPUT_BYTES, MAX_SOURCE_BYTES, Result,
    process::{self, ToolPaths},
    work::Stop,
};
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Instant,
};
use weft_core::files::{FileStore, FileUse};
use weft_plugin_sdk::{ProgressPhase, ProgressTotalKind, ProgressUnit};

const REMUX_EAGER_PROGRESS_BYTES: u64 = 4 * 1024 * 1024;

pub(crate) struct Scratch {
    pub root: PathBuf,
    lock: Mutex<Option<File>>,
    pub cas: FileStore,
    pub tools: ToolPaths,
    file_use: Mutex<Option<Arc<FileUse>>>,
    verified_tools: Mutex<Option<process::VerifiedTools>>,
}

impl Scratch {
    /// A private scratch directory has only the retained lock and content-key
    /// candidate/partial directories. Unknown entries are refused, never swept.
    pub fn open(root: &Path, cas_root: &Path, tools: ToolPaths) -> Result<Self> {
        if !root.is_absolute() || !cas_root.is_absolute() {
            return Err(Error::Invalid("worker roots must be absolute"));
        }
        let cas_root = fs::canonicalize(cas_root)?;
        let root = if root.try_exists()? {
            fs::canonicalize(root)?
        } else {
            let parent = fs::canonicalize(root.parent().ok_or(Error::Invalid("scratch parent"))?)?;
            parent.join(
                root.file_name()
                    .ok_or(Error::Invalid("scratch directory name"))?,
            )
        };
        if root.starts_with(&cas_root) || cas_root.starts_with(&root) {
            return Err(Error::Invalid("CAS and scratch roots must be disjoint"));
        }
        let cas = FileStore::open(cas_root)?;
        let file_use = Arc::new(cas.acquire_use()?);
        if !root.try_exists()? {
            fs::create_dir(&root)?;
        }
        let lock_path = root.join("worker.lock");
        if lock_path
            .symlink_metadata()
            .is_ok_and(|meta| !meta.is_file())
        {
            return Err(Error::Invalid("scratch lock is not regular"));
        }
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(lock_path)?;
        match lock.try_lock() {
            Ok(()) => (),
            Err(std::fs::TryLockError::WouldBlock) => {
                return Err(Error::Invalid(
                    "scratch worker or media child is still active",
                ));
            }
            Err(std::fs::TryLockError::Error(error)) => return Err(error.into()),
        }
        let scratch = Self {
            root,
            lock: Mutex::new(Some(lock)),
            cas,
            tools,
            file_use: Mutex::new(Some(file_use)),
            verified_tools: Mutex::new(None),
        };
        // A full-process stop cannot promote incomplete tool output. Only complete,
        // hash-validated candidates survive until explicit resumption/reclamation.
        for path in scratch.directories()? {
            if path.extension().is_some_and(|value| value == "partial") {
                fs::remove_dir_all(path)?;
            }
        }
        scratch.cache_usage()?;
        Ok(scratch)
    }

    pub(crate) fn seed_verified_tools(&self, verified: process::VerifiedTools) {
        *self
            .verified_tools
            .lock()
            .expect("media verified tools lock") = Some(verified);
    }

    fn verify_tools_pre(&self, expected: &crate::ToolIdentity, stop: &Stop) -> Result<()> {
        let cached = self
            .verified_tools
            .lock()
            .expect("media verified tools lock")
            .take();
        if let Some(verified) = cached
            && verified.check_cached(&self.tools, expected, stop)?
        {
            return Ok(());
        }
        process::verify_tools(&self.tools, expected, stop)
    }

    fn verify_tools_post(&self, expected: &crate::ToolIdentity, stop: &Stop) -> Result<()> {
        let verified = process::verify_tools_verified(&self.tools, expected, stop)?;
        self.seed_verified_tools(verified);
        Ok(())
    }

    fn verify_input_and_tools(
        &self,
        input: &Path,
        expected_hash: &str,
        tools: &crate::ToolIdentity,
        stop: &Stop,
    ) -> Result<()> {
        stop.parallel(
            |stop| verify_input(input, expected_hash, stop),
            |stop| self.verify_tools_post(tools, stop),
        )
        .map(|_| ())
    }

    fn verify_probe_post(
        &self,
        input: &Path,
        source: &CasSource,
        tools: &crate::ToolIdentity,
        stop: &Stop,
    ) -> Result<()> {
        stop.parallel(
            |stop| self.verify_input_and_tools(input, &source.hash, tools, stop),
            |stop| {
                self.verify_probe_source(source, stop)
                    .map_err(probe_source_error)
            },
        )
        .map(|_| ())
    }

    fn verify_generated_post(
        &self,
        output: &Path,
        output_limit: u64,
        input: &Path,
        expected_input_hash: &str,
        tools: &crate::ToolIdentity,
        stop: &Stop,
    ) -> Result<String> {
        stop.parallel(
            |stop| process::file_hash(output, output_limit, stop),
            |stop| self.verify_input_and_tools(input, expected_input_hash, tools, stop),
        )
        .map(|(hash, ())| hash)
    }

    pub fn file_use(&self) -> Result<Arc<FileUse>> {
        self.file_use
            .lock()
            .expect("media CAS use lock")
            .as_ref()
            .cloned()
            .ok_or(Error::Closed)
    }

    pub fn lock(&self) -> Result<File> {
        self.lock
            .lock()
            .expect("media scratch lock")
            .as_ref()
            .ok_or(Error::Closed)?
            .try_clone()
            .map_err(Into::into)
    }

    fn directories(&self) -> Result<Vec<PathBuf>> {
        let mut paths = Vec::new();
        for entry in fs::read_dir(&self.root)? {
            let entry = entry?;
            if entry.file_name() == "worker.lock" {
                continue;
            }
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| Error::Invalid("scratch entry name"))?;
            let key = name.strip_suffix(".partial").unwrap_or(&name);
            crate::types::hash(key)?;
            if !entry.file_type()?.is_dir() || paths.len() > MAX_CANDIDATES {
                return Err(Error::Invalid("unexpected scratch entry"));
            }
            tree_bytes(&entry.path(), 32)?;
            paths.push(entry.path());
        }
        Ok(paths)
    }

    fn cache_usage(&self) -> Result<(usize, u64)> {
        let mut count = 0;
        let mut bytes = 0;
        for path in self.directories()? {
            if path.extension().is_some_and(|value| value == "partial") {
                continue;
            }
            count += 1;
            bytes += tree_bytes(&path, 2)?;
        }
        if count > MAX_CANDIDATES || bytes > MAX_CACHE_BYTES {
            return Err(Error::Capacity);
        }
        Ok((count, bytes))
    }

    pub fn output(&self, request: &DerivationRequest) -> Result<PathBuf> {
        Ok(self
            .root
            .join(request.key()?)
            .join(format!("output.{}", request.operation.extension())))
    }

    pub fn prepare(&self, request: &DerivationRequest, stop: &Stop) -> Result<DerivationReport> {
        let stop = &stop.clone().with_file_use(self.file_use()?);
        stop.check()?;
        request.validate()?;
        let key = request.key()?;
        let candidate = self.root.join(&key);
        let defer_progress = matches!(request.operation, crate::Operation::Remux { .. })
            && request.source.size <= REMUX_EAGER_PROGRESS_BYTES;
        let mut probing = Stage::unknown(
            (!defer_progress)
                .then_some(stop.progress.as_ref())
                .flatten(),
            ProgressPhase::Probe,
        )?;
        self.verify_tools_pre(&request.tools, stop)?;
        probing.finish()?;
        if candidate.try_exists()? {
            let report = self.report(request, stop)?;
            let phase = if matches!(request.operation, crate::Operation::Remux { .. }) {
                ProgressPhase::Remux
            } else {
                ProgressPhase::Transcode
            };
            Stage::unknown(stop.progress.as_ref(), phase)?.reused()?;
            return Ok(report);
        }
        let (count, bytes) = self.cache_usage()?;
        // Reserve a full result plus its report, rather than admitting optimistic
        // output sizes. Scratch workspace is separately bounded by the runner.
        if count >= MAX_CANDIDATES
            || bytes + request.operation.output_limit() + 16 * 1024 > MAX_CACHE_BYTES
        {
            return Err(Error::Capacity);
        }
        let partial = self.root.join(format!("{key}.partial"));
        fs::create_dir(&partial)?;
        let result = self.generate(request, &partial, stop, defer_progress);
        match result {
            Ok((report, reported_progress)) => {
                let mut progress = Stage::unknown(
                    reported_progress
                        .then_some(stop.progress.as_ref())
                        .flatten(),
                    ProgressPhase::Publish,
                )?;
                let published = stop
                    .check()
                    .and_then(|_| fs::rename(&partial, &candidate).map_err(Error::from))
                    .and_then(|_| File::open(&self.root)?.sync_all().map_err(Error::from));
                if let Err(error) = published {
                    if partial.try_exists()?
                        && let Err(cleanup) = fs::remove_dir_all(&partial)
                    {
                        return Err(Error::combine(error, cleanup.into()));
                    }
                    return Err(error);
                }
                progress.finish()?;
                Ok(report)
            }
            Err(error) => match fs::remove_dir_all(&partial) {
                Ok(()) => Err(error),
                Err(cleanup) => Err(Error::combine(error, cleanup.into())),
            },
        }
    }

    pub fn inspect(
        &self,
        request: &crate::image::ImageInfoRequest,
        stop: &Stop,
    ) -> Result<crate::image::ImageInfo> {
        let stop = &stop.clone().with_file_use(self.file_use()?);
        stop.check()?;
        let encoded = request.canonical()?;
        self.verify_tools_pre(&request.tools, stop)?;
        if self.cache_usage()?.0 >= MAX_CANDIDATES {
            return Err(Error::Capacity);
        }
        let mut hash = blake3::Hasher::new_derive_key("weft.media.derive.image-info.v1");
        hash.update(encoded.as_bytes());
        let partial = self
            .root
            .join(format!("{}.partial", hash.finalize().to_hex()));
        fs::create_dir(&partial)?;
        let result = (|| {
            let input = partial.join("input");
            self.copy_source(&request.source, &input, stop)?;
            let lock = self.lock()?;
            let mut progress = Stage::unknown(stop.progress.as_ref(), ProgressPhase::Probe)?;
            let info = crate::image::inspect(&self.tools, &lock, &partial, request, stop)?;
            self.verify_input_and_tools(&input, &request.source.hash, &request.tools, stop)?;
            stop.check()?;
            progress.finish()?;
            Ok(info)
        })();
        let cleanup = fs::remove_dir_all(&partial).map_err(Error::from);
        match (result, cleanup) {
            (Ok(value), Ok(())) => Ok(value),
            (Err(error), Ok(())) | (Ok(_), Err(error)) => Err(error),
            (Err(error), Err(cleanup)) => Err(Error::combine(error, cleanup)),
        }
    }

    fn copy_source(&self, source: &CasSource, input: &Path, stop: &Stop) -> Result<()> {
        let mut reader = self.cas.open_reader(&source.hash)?;
        if source.size == 0
            || source.size > MAX_SOURCE_BYTES
            || reader.manifest().size != source.size
        {
            return Err(Error::Changed);
        }
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(input)?;
        let mut progress = Stage::begin(
            stop.progress.as_ref(),
            ProgressPhase::Transfer,
            ProgressUnit::Bytes,
            Some(source.size),
            ProgressTotalKind::Exact,
        )?;
        let mut hash = blake3::Hasher::new();
        let mut offset = 0;
        while offset < source.size {
            stop.check()?;
            let bytes = reader.read_at(offset, source.size)?;
            if bytes.is_empty() {
                return Err(Error::Changed);
            }
            file.write_all(&bytes)?;
            hash.update(&bytes);
            offset += bytes.len() as u64;
            progress.set(offset)?;
        }
        if offset != source.size || hash.finalize().to_hex().as_str() != source.hash {
            return Err(Error::Changed);
        }
        progress.finish()?;
        Ok(())
    }

    pub fn inspect_video(
        &self,
        request: &crate::video_probe::ProbeRequest,
        stop: &Stop,
    ) -> Result<crate::VideoSourceInfo> {
        let mut stop = stop.clone().with_file_use(self.file_use()?);
        if request.source.size <= REMUX_EAGER_PROGRESS_BYTES {
            stop.progress = None;
        }
        let stop = &stop;
        stop.check()?;
        let encoded = request.canonical()?;
        self.verify_tools_pre(&request.tools, stop)?;
        if self.cache_usage()?.0 >= MAX_CANDIDATES {
            return Err(Error::Capacity);
        }
        let mut hash = blake3::Hasher::new_derive_key("weft.media.derive.video-probe.v1");
        hash.update(encoded.as_bytes());
        let partial = self
            .root
            .join(format!("{}.partial", hash.finalize().to_hex()));
        fs::create_dir(&partial)?;
        let result = (|| {
            let input = partial.join("input");
            self.copy_source(&request.source, &input, stop)
                .map_err(probe_source_error)?;
            let lock = self.lock()?;
            let mut progress = Stage::unknown(stop.progress.as_ref(), ProgressPhase::Probe)?;
            let streams = crate::video::inspect(&self.tools, &lock, &partial, stop)?;
            // Re-read the original CAS as well as the copy; a replaced/corrupt
            // source during probing must not be hidden by the private input.
            self.verify_probe_post(&input, &request.source, &request.tools, stop)?;
            stop.check()?;
            progress.finish()?;
            Ok(crate::VideoSourceInfo {
                source: request.source.clone(),
                tools: request.tools.clone(),
                streams,
            })
        })();
        let cleanup = fs::remove_dir_all(&partial).map_err(Error::from);
        crate::run::combine(result, cleanup)
    }

    fn verify_probe_source(&self, source: &CasSource, stop: &Stop) -> Result<()> {
        let mut reader = self.cas.open_reader(&source.hash)?;
        if reader.manifest().size != source.size {
            return Err(Error::Changed);
        }
        let mut hash = blake3::Hasher::new();
        let mut offset = 0;
        while offset < source.size {
            stop.check()?;
            let bytes = reader.read_at(offset, source.size)?;
            if bytes.is_empty() {
                return Err(Error::Changed);
            }
            hash.update(&bytes);
            offset += bytes.len() as u64;
        }
        if offset != source.size || hash.finalize().to_hex().as_str() != source.hash {
            return Err(Error::Changed);
        }
        Ok(())
    }

    fn generate(
        &self,
        request: &DerivationRequest,
        directory: &Path,
        stop: &Stop,
        defer_progress: bool,
    ) -> Result<(DerivationReport, bool)> {
        let started = Instant::now();
        let input = directory.join("input");
        let output_name = format!("output.{}", request.operation.extension());
        let output = directory.join(&output_name);
        let copy_stop = if defer_progress {
            let mut quiet = stop.clone();
            quiet.progress = None;
            quiet
        } else {
            stop.clone()
        };
        self.copy_source(&request.source, &input, &copy_stop)?;
        let source_copy_ms = millis(started.elapsed());
        let lock = self.lock()?;
        let (dimensions, video_source, reported_progress) = if request.operation.is_image() {
            let mut progress = Stage::unknown(stop.progress.as_ref(), ProgressPhase::Transcode)?;
            let dimensions = crate::image::generate(&self.tools, &lock, directory, request, stop)?;
            progress.finish()?;
            (dimensions, None, true)
        } else {
            let (source, reported) = crate::video::generate(
                &self.tools,
                &lock,
                directory,
                request,
                stop,
                defer_progress,
            )?;
            (None, Some(source), reported || !defer_progress)
        };
        let validate = Instant::now();
        let mut progress = Stage::unknown(
            reported_progress
                .then_some(stop.progress.as_ref())
                .flatten(),
            ProgressPhase::Verify,
        )?;
        if request.operation.is_image() {
            crate::image::verify(
                &self.tools,
                &lock,
                directory,
                request,
                dimensions.ok_or(Error::Worker)?,
                stop,
            )?;
        } else {
            crate::video::verify(
                &self.tools,
                &lock,
                directory,
                request,
                video_source.as_ref().ok_or(Error::Worker)?,
                stop,
            )?;
        }
        let meta = output.symlink_metadata()?;
        if !meta.is_file() || meta.len() == 0 || meta.len() > request.operation.output_limit() {
            return Err(Error::Capacity);
        }
        // Check the copied input after tools, too. Tools never receive a CAS path.
        let output_hash = self.verify_generated_post(
            &output,
            request.operation.output_limit(),
            &input,
            &request.source.hash,
            &request.tools,
            stop,
        )?;
        progress.finish()?;
        let report = DerivationReport {
            request: request.clone(),
            key: request.key()?,
            output_hash,
            output_size: meta.len(),
            width: dimensions.map(|value| value.0),
            height: dimensions.map(|value| value.1),
            first_generation_ms: millis(started.elapsed()),
            source_copy_ms,
            validation_ms: millis(validate.elapsed()),
        };
        let encoded = serde_json::to_vec(&report).map_err(|_| Error::Invalid("report encoding"))?;
        if encoded.len() > 16 * 1024 {
            return Err(Error::Capacity);
        }
        // Remove only this invocation's input/intermediates. Candidate publication
        // contains exactly one immutable media output and its non-authoritative report.
        for entry in fs::read_dir(directory)? {
            let entry = entry?;
            if entry.file_name() == output_name.as_str() {
                continue;
            }
            if entry.file_type()?.is_dir() {
                fs::remove_dir_all(entry.path())?;
            } else {
                fs::remove_file(entry.path())?;
            }
        }
        let mut report_file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(directory.join("report.json"))?;
        report_file.write_all(&encoded)?;
        report_file.sync_all()?;
        File::open(output)?.sync_all()?;
        File::open(directory)?.sync_all()?;
        Ok((report, reported_progress))
    }

    pub fn report(&self, request: &DerivationRequest, stop: &Stop) -> Result<DerivationReport> {
        let directory = self.root.join(request.key()?);
        tree_bytes(&directory, 2)?;
        let mut bytes = Vec::new();
        File::open(directory.join("report.json"))?
            .take(16 * 1024 + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() > 16 * 1024 {
            return Err(Error::Capacity);
        }
        let report: DerivationReport =
            serde_json::from_slice(&bytes).map_err(|_| Error::Media("candidate report"))?;
        if report.request != *request
            || report.key != request.key()?
            || report.output_size == 0
            || report.output_size > request.operation.output_limit()
        {
            return Err(Error::Changed);
        }
        let output = self.output(request)?;
        if output.metadata()?.len() != report.output_size
            || process::file_hash(&output, MAX_OUTPUT_BYTES, stop)? != report.output_hash
        {
            return Err(Error::Changed);
        }
        Ok(report)
    }

    /// Called only after Work::close has joined every media/read operation.
    /// Preserve the lock and any failure for a repeated close/explicit reopen.
    pub fn clear_and_unlock(&self) -> Result<()> {
        if self.lock.lock().expect("media scratch lock").is_none() {
            return Ok(());
        }
        let directories = self.directories()?;
        for path in &directories {
            fs::remove_dir_all(path)?;
        }
        if !directories.is_empty() {
            File::open(&self.root)?.sync_all()?;
        }
        self.lock.lock().expect("media scratch lock").take();
        // No explicit unlock: a surviving child owns a duplicate of this same
        // open description even if the worker is killed before close completes.
        self.file_use.lock().expect("media CAS use lock").take();
        Ok(())
    }
}

fn verify_input(input: &Path, expected_hash: &str, stop: &Stop) -> Result<()> {
    if process::file_hash(input, MAX_SOURCE_BYTES, stop)? != expected_hash {
        return Err(Error::Changed);
    }
    Ok(())
}

fn probe_source_error(error: Error) -> Error {
    use weft_core::files::FileError;
    match &error {
        Error::Cas(source) => match source.as_ref() {
            FileError::Invalid(_) | FileError::Integrity(_) => Error::Changed,
            FileError::Io(io)
                if matches!(
                    io.kind(),
                    std::io::ErrorKind::NotFound | std::io::ErrorKind::UnexpectedEof
                ) =>
            {
                Error::Changed
            }
            _ => error,
        },
        _ => error,
    }
}

pub(crate) fn tree_bytes(root: &Path, limit: usize) -> Result<u64> {
    tree_bytes_with(root, limit, false)
}

pub(crate) fn live_tree_bytes(root: &Path, limit: usize) -> Result<u64> {
    tree_bytes_with(root, limit, true)
}

fn tree_bytes_with(root: &Path, limit: usize, allow_vanishing: bool) -> Result<u64> {
    fn visit(
        path: &Path,
        count: &mut usize,
        limit: usize,
        depth: u8,
        allow_vanishing: bool,
    ) -> Result<u64> {
        if depth > 4 {
            return Err(Error::Capacity);
        }
        let entries = match fs::read_dir(path) {
            Ok(entries) => entries,
            Err(error)
                if allow_vanishing && depth > 0 && error.kind() == std::io::ErrorKind::NotFound =>
            {
                return Ok(0);
            }
            Err(error) => return Err(error.into()),
        };
        let mut bytes = 0_u64;
        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(error) if allow_vanishing && error.kind() == std::io::ErrorKind::NotFound => {
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
            *count += 1;
            if *count > limit {
                return Err(Error::Capacity);
            }
            let entry_path = entry.path();
            let metadata = match entry_path.symlink_metadata() {
                Ok(metadata) => metadata,
                Err(error) if allow_vanishing && error.kind() == std::io::ErrorKind::NotFound => {
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
            let size = if metadata.is_dir() {
                visit(&entry_path, count, limit, depth + 1, allow_vanishing)?
            } else if metadata.is_file() {
                metadata.len()
            } else {
                return Err(Error::Invalid("nonregular scratch entry"));
            };
            bytes = bytes.checked_add(size).ok_or(Error::Capacity)?;
        }
        Ok(bytes)
    }
    if !root.symlink_metadata()?.is_dir() {
        return Err(Error::Invalid("nonregular scratch entry"));
    }
    visit(root, &mut 0, limit, 0, allow_vanishing)
}

fn millis(duration: std::time::Duration) -> u64 {
    duration.as_millis().min(u64::MAX as u128) as u64
}

#[cfg(test)]
#[path = "scratch_use_tests.rs"]
mod use_tests;
