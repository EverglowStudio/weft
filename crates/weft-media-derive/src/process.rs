use crate::{
    Error, Result, ToolFingerprint, ToolIdentities, ToolIdentity, VideoHwAccel, work::Stop,
};
use nix::sys::resource::{Resource, setrlimit};
use serde::{Deserialize, Serialize};
use std::{
    fs::File,
    io::{Read, Write},
    os::{
        fd::{AsFd, AsRawFd},
        unix::fs::MetadataExt,
        unix::process::CommandExt,
    },
    path::{Path, PathBuf},
    process::{Child, ChildStdout, Command, Stdio},
    sync::{
        Condvar, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

pub(crate) const CAPTURE_BYTES: usize = 8 * 1024 * 1024;
const STDERR_BYTES: usize = 64 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
struct FileStat {
    dev: u64,
    ino: u64,
    len: u64,
    mtime: i64,
    mtime_nsec: i64,
    ctime: i64,
    ctime_nsec: i64,
}

impl FileStat {
    fn from_metadata(meta: &std::fs::Metadata) -> Self {
        Self {
            dev: meta.dev(),
            ino: meta.ino(),
            len: meta.len(),
            mtime: meta.mtime(),
            mtime_nsec: meta.mtime_nsec(),
            ctime: meta.ctime(),
            ctime_nsec: meta.ctime_nsec(),
        }
    }
}

#[derive(Clone, Debug)]
struct VerifiedFamily {
    identity: ToolIdentity,
    files: [(&'static str, FileStat); 2],
}

impl VerifiedFamily {
    fn matches(&self, paths: &ToolPaths, expected: &ToolIdentity) -> bool {
        if &self.identity != expected {
            return false;
        }
        self.files.iter().all(|(name, expected_stat)| {
            paths
                .path(name)
                .ok()
                .and_then(|path| std::fs::metadata(path).ok())
                .is_some_and(|meta| FileStat::from_metadata(&meta) == *expected_stat)
        })
    }
}

#[derive(Clone, Debug)]
pub(crate) struct VerifiedTools {
    pub identities: ToolIdentities,
    video: Option<VerifiedFamily>,
    image: Option<VerifiedFamily>,
}

impl VerifiedTools {
    /// A prior hash can be reused for an unchanged executable. Linked libraries
    /// and wrapper sidecars can change its full version output independently.
    pub fn check_cached(
        &self,
        paths: &ToolPaths,
        expected: &ToolIdentity,
        stop: &Stop,
    ) -> Result<bool> {
        let (family, first, second) = match expected {
            ToolIdentity::Ffmpeg { ffmpeg, ffprobe } => (self.video.as_ref(), ffmpeg, ffprobe),
            ToolIdentity::Vips { vips, vipsheader } => (self.image.as_ref(), vips, vipsheader),
        };
        let Some(family) = family.filter(|family| family.matches(paths, expected)) else {
            return Ok(false);
        };
        let check = |name, fingerprint: &ToolFingerprint, stop: &Stop| {
            let output = version_output(paths, name, stop)?;
            if blake3::hash(&output).to_hex().as_str() != fingerprint.version_output_blake3 {
                return Err(Error::Changed);
            }
            Ok(())
        };
        stop.parallel(
            |stop| check(family.files[0].0, first, stop),
            |stop| check(family.files[1].0, second, stop),
        )?;
        if !family.matches(paths, expected) {
            return Err(Error::Changed);
        }
        Ok(true)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolPaths {
    pub ffmpeg: Option<PathBuf>,
    pub ffprobe: Option<PathBuf>,
    pub vips: Option<PathBuf>,
    pub vipsheader: Option<PathBuf>,
    /// Explicit hardware media acceleration backend for lossy video transcode,
    /// playback proxy, and video frame derivation. Defaults to explicit software
    /// (`VideoHwAccel::None`). Lossless remux never uses hardware acceleration.
    #[serde(default, skip_serializing_if = "VideoHwAccel::is_none")]
    pub video_hwaccel: VideoHwAccel,
}

impl ToolPaths {
    pub fn with_video_hwaccel(mut self, video_hwaccel: VideoHwAccel) -> Self {
        self.video_hwaccel = video_hwaccel;
        self
    }

    pub(crate) fn path(&self, name: &'static str) -> Result<&Path> {
        let path = match name {
            "ffmpeg" => &self.ffmpeg,
            "ffprobe" => &self.ffprobe,
            "vips" => &self.vips,
            "vipsheader" => &self.vipsheader,
            _ => return Err(Error::Invalid("unknown tool")),
        }
        .as_deref()
        .ok_or(Error::Invalid("required media tool is not configured"))?;
        if !path.is_absolute() {
            return Err(Error::Invalid("tool path must be absolute"));
        }
        Ok(path)
    }
}

/// Blocking inspection of the actual executables, including complete version /
/// build-configuration output. Call on a native blocking worker, before admission.
/// A configured but unavailable tool is an error; absent families stay absent.
pub fn inspect_tools(paths: &ToolPaths) -> Result<ToolIdentities> {
    inspect_tools_using(paths, &Stop::standalone(Duration::from_secs(60)))
}

pub(crate) fn inspect_tools_using(paths: &ToolPaths, stop: &Stop) -> Result<ToolIdentities> {
    Ok(inspect_tools_verified(paths, stop)?.identities)
}

pub(crate) fn inspect_tools_verified(paths: &ToolPaths, stop: &Stop) -> Result<VerifiedTools> {
    stop.check()?;
    let has_video = paths.ffmpeg.is_some() || paths.ffprobe.is_some();
    let has_image = paths.vips.is_some() || paths.vipsheader.is_some();
    if !has_video && !has_image {
        return Err(Error::Invalid("configure at least one tool family"));
    }
    if !has_video && !paths.video_hwaccel.is_none() {
        return Err(Error::Invalid(
            "video hardware acceleration requires ffmpeg and ffprobe",
        ));
    }
    let (video, image) = match (has_video, has_image) {
        (true, true) => {
            let (video, image) = stop.parallel(
                |stop| fingerprint_video(paths, stop),
                |stop| fingerprint_image(paths, stop),
            )?;
            (Some(video), Some(image))
        }
        (true, false) => (Some(fingerprint_video(paths, stop)?), None),
        (false, true) => (None, Some(fingerprint_image(paths, stop)?)),
        (false, false) => unreachable!(),
    };
    Ok(VerifiedTools {
        identities: ToolIdentities {
            video: video.as_ref().map(|family| family.identity.clone()),
            image: image.as_ref().map(|family| family.identity.clone()),
        },
        video,
        image,
    })
}

fn fingerprint_video(paths: &ToolPaths, stop: &Stop) -> Result<VerifiedFamily> {
    let ((ffmpeg, ffmpeg_stat), (ffprobe, ffprobe_stat)) =
        fingerprint_pair(paths, "ffmpeg", "ffprobe", stop)?;
    Ok(VerifiedFamily {
        identity: ToolIdentity::Ffmpeg { ffmpeg, ffprobe },
        files: [("ffmpeg", ffmpeg_stat), ("ffprobe", ffprobe_stat)],
    })
}

fn fingerprint_image(paths: &ToolPaths, stop: &Stop) -> Result<VerifiedFamily> {
    let ((vips, vips_stat), (vipsheader, vipsheader_stat)) =
        fingerprint_pair(paths, "vips", "vipsheader", stop)?;
    Ok(VerifiedFamily {
        identity: ToolIdentity::Vips { vips, vipsheader },
        files: [("vips", vips_stat), ("vipsheader", vipsheader_stat)],
    })
}

fn fingerprint_pair(
    paths: &ToolPaths,
    first: &'static str,
    second: &'static str,
    stop: &Stop,
) -> Result<((ToolFingerprint, FileStat), (ToolFingerprint, FileStat))> {
    stop.check()?;
    paths.path(first)?;
    stop.parallel(
        |stop| fingerprint_with_stat(paths, first, stop),
        |stop| fingerprint_with_stat(paths, second, stop),
    )
}

fn fingerprint_with_stat(
    paths: &ToolPaths,
    name: &'static str,
    stop: &Stop,
) -> Result<(ToolFingerprint, FileStat)> {
    let path = paths.path(name)?;
    let (before, before_stat) = file_hash_and_stat(path, 512 * 1024 * 1024, stop)?;
    let output = version_output(paths, name, stop)?;
    let (after, after_stat) = file_hash_and_stat(path, 512 * 1024 * 1024, stop)?;
    if before != after || before_stat != after_stat {
        return Err(Error::Changed);
    }
    let version = std::str::from_utf8(&output)
        .map_err(|_| Error::Invalid("tool version is not UTF-8"))?
        .lines()
        .next()
        .filter(|value| !value.is_empty() && value.len() <= 256)
        .ok_or(Error::Invalid("tool version line"))?
        .to_owned();
    Ok((
        ToolFingerprint {
            version,
            executable_blake3: before,
            version_output_blake3: blake3::hash(&output).to_hex().to_string(),
        },
        after_stat,
    ))
}

fn version_output(paths: &ToolPaths, name: &'static str, stop: &Stop) -> Result<Vec<u8>> {
    let flag = if name.starts_with("vips") {
        "--version"
    } else {
        "-version"
    };
    run(paths, name, &[flag.into()], None, stop, CAPTURE_BYTES)
}

pub(crate) fn verify_tools(paths: &ToolPaths, expected: &ToolIdentity, stop: &Stop) -> Result<()> {
    verify_tools_verified(paths, expected, stop).map(|_| ())
}

pub(crate) fn verify_tools_verified(
    paths: &ToolPaths,
    expected: &ToolIdentity,
    stop: &Stop,
) -> Result<VerifiedTools> {
    let family = match expected {
        ToolIdentity::Ffmpeg { .. } => fingerprint_video(paths, stop)?,
        ToolIdentity::Vips { .. } => fingerprint_image(paths, stop)?,
    };
    if &family.identity != expected {
        return Err(Error::Changed);
    }
    Ok(match expected {
        ToolIdentity::Ffmpeg { .. } => VerifiedTools {
            identities: ToolIdentities {
                video: Some(family.identity.clone()),
                image: None,
            },
            video: Some(family),
            image: None,
        },
        ToolIdentity::Vips { .. } => VerifiedTools {
            identities: ToolIdentities {
                video: None,
                image: Some(family.identity.clone()),
            },
            video: None,
            image: Some(family),
        },
    })
}

pub(crate) fn file_hash(path: &Path, limit: u64, stop: &Stop) -> Result<String> {
    Ok(file_hash_and_stat(path, limit, stop)?.0)
}

fn file_hash_and_stat(path: &Path, limit: u64, stop: &Stop) -> Result<(String, FileStat)> {
    let mut file = File::open(path)?;
    let before = file.metadata()?;
    if !before.is_file() || before.len() > limit {
        return Err(Error::Capacity);
    }
    let before_stat = FileStat::from_metadata(&before);
    let mut hasher = blake3::Hasher::new();
    let mut bytes = 0_u64;
    let mut buffer = vec![0_u8; weft_plugin_sdk::MAX_CHUNK_BYTES];
    loop {
        stop.check()?;
        let length = file.read(&mut buffer)?;
        if length == 0 {
            break;
        }
        bytes += length as u64;
        if bytes > limit {
            return Err(Error::Capacity);
        }
        hasher.update(&buffer[..length]);
    }
    let fd_after = file.metadata()?;
    let path_after = std::fs::metadata(path)?;
    if bytes != before.len()
        || fd_after.len() != bytes
        || FileStat::from_metadata(&fd_after) != before_stat
        || FileStat::from_metadata(&path_after) != before_stat
    {
        return Err(Error::Changed);
    }
    Ok((hasher.finalize().to_hex().to_string(), before_stat))
}

/// The inherited stdin descriptor is an exclusive scratch flock, not source
/// data. It prevents a new worker from reclaiming scratch still used by an
/// orphaned tool after SIGKILL. FFmpeg receives -nostdin; all inputs are files.
pub(crate) struct Directory<'a> {
    pub path: &'a Path,
    pub lock: &'a File,
    pub pid_file: &'static str,
}

impl<'a> Directory<'a> {
    pub fn new(path: &'a Path, lock: &'a File) -> Self {
        Self {
            path,
            lock,
            pid_file: "tool.pid",
        }
    }

    pub fn with_pid_file(path: &'a Path, lock: &'a File, pid_file: &'static str) -> Self {
        Self {
            path,
            lock,
            pid_file,
        }
    }
}

struct Reap(Child);
impl Drop for Reap {
    fn drop(&mut self) {
        if !matches!(self.0.try_wait(), Ok(Some(_))) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

struct Wakeup {
    overflow: AtomicBool,
    state: Mutex<(u8, bool)>,
    condvar: Condvar,
}

impl Wakeup {
    fn new() -> Self {
        Self {
            overflow: AtomicBool::new(false),
            state: Mutex::new((0, false)),
            condvar: Condvar::new(),
        }
    }

    fn mark_overflow(&self) {
        self.overflow.store(true, Ordering::Release);
        let mut state = self.state.lock().expect("process wakeup lock");
        state.1 = true;
        self.condvar.notify_one();
    }

    fn mark_pipe_done(&self, errored: bool) {
        let mut state = self.state.lock().expect("process wakeup lock");
        state.0 = state.0.saturating_add(1);
        state.1 |= errored;
        self.condvar.notify_one();
    }

    fn is_overflow(&self) -> bool {
        self.overflow.load(Ordering::Acquire)
    }
}

/// Runs on the provider's blocking worker. No shell, inherited route, stdin,
/// unbounded log buffer, or unjoined pipe reader is involved.
pub(crate) fn run(
    paths: &ToolPaths,
    name: &'static str,
    args: &[String],
    directory: Option<Directory<'_>>,
    stop: &Stop,
    capture_limit: usize,
) -> Result<Vec<u8>> {
    run_with(paths, name, args, directory, stop, |pipe, wakeup| {
        capture(pipe, capture_limit, wakeup)
    })
}

/// FFmpeg progress shares the existing child, scoped readers and wait barrier.
pub(crate) fn run_progress(
    paths: &ToolPaths,
    args: &[String],
    directory: Directory<'_>,
    stop: &Stop,
    phase: weft_plugin_sdk::ProgressPhase,
    defer_report: bool,
) -> Result<bool> {
    use crate::ffmpeg_progress::{Parser, Stage};
    use weft_plugin_sdk::{ProgressTotalKind, ProgressUnit};
    let mut stage = if defer_report {
        Stage::deferred(
            stop.progress.as_ref(),
            phase,
            ProgressUnit::MediaMicroseconds,
            None,
            ProgressTotalKind::Unknown,
        )
    } else {
        Stage::begin(
            stop.progress.as_ref(),
            phase,
            ProgressUnit::MediaMicroseconds,
            None,
            ProgressTotalKind::Unknown,
        )?
    };
    run_with(
        paths,
        "ffmpeg",
        args,
        Some(directory),
        stop,
        |mut pipe, wakeup| {
            let mut parser = Parser::new();
            let mut block = [0; 4096];
            let mut failure = None;
            loop {
                let count = pipe.read(&mut block)?;
                if count == 0 {
                    break;
                }
                if failure.is_none()
                    && let Err(error) = parser.push(&block[..count], |batch| stage.ffmpeg(batch))
                {
                    failure = Some(error);
                    wakeup.mark_overflow();
                }
            }
            failure
                .map_or_else(|| parser.finish(), Err)
                .map_err(Error::from)
        },
    )?;
    stage.finish()?;
    Ok(stage.reported())
}

fn run_with<T: Send>(
    paths: &ToolPaths,
    name: &'static str,
    args: &[String],
    directory: Option<Directory<'_>>,
    stop: &Stop,
    stdout_reader: impl FnOnce(ChildStdout, &Wakeup) -> Result<T> + Send,
) -> Result<T> {
    stop.check()?;
    let mut command = Command::new(paths.path(name)?);
    command
        .args(args)
        .env_clear()
        .env("LC_ALL", "C")
        .env("LANG", "C")
        .env("VIPS_CONCURRENCY", "2")
        .env("VIPS_DISC_THRESHOLD", "16777216")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    // Use libvips' own input-operation policy before opening original bytes.
    // Native .v intermediates are produced by us and need vipsload, which the
    // same policy intentionally blocks for untrusted original files.
    if name.starts_with("vips")
        && args
            .iter()
            .any(|arg| arg == "input" || arg.starts_with("input["))
    {
        command.env("VIPS_BLOCK_UNTRUSTED", "1");
    }
    if let Some(directory) = &directory {
        command
            .current_dir(directory.path)
            .env("TMPDIR", directory.path)
            .stdin(Stdio::from(directory.lock.try_clone()?));
    } else {
        command.stdin(Stdio::null());
    }
    let file_limit = if args
        .iter()
        .any(|arg| arg == "output.png" || arg.starts_with("output.png["))
    {
        crate::MAX_IMAGE_OUTPUT_BYTES
    } else if args
        .iter()
        .any(|arg| matches!(arg.as_str(), "output.mp4" | "output.mkv"))
    {
        crate::MAX_OUTPUT_BYTES
    } else {
        768 * 1024 * 1024
    };
    if let Some(file_use) = &stop.file_use {
        inherit_file_use(&mut command, file_use)?;
    }
    let nofile_limit = if name == "ffmpeg" && args.iter().any(|arg| arg == "-hwaccel") {
        // Hardware media drivers (DRI/VA-API/oneVPL surfaces and VideoToolbox)
        // allocate extra descriptor-backed buffers beyond software FFmpeg's 64-fd cap.
        256
    } else {
        64
    };
    // SAFETY: This post-fork closure captures only integers, allocates nothing,
    // takes no locks and calls only the inspected nix setrlimit syscall wrapper.
    // from_raw_os_error stores the integer errno without allocating.
    unsafe {
        command.pre_exec(move || {
            for (resource, value) in [
                (Resource::RLIMIT_FSIZE, file_limit),
                (Resource::RLIMIT_CPU, 180),
                (Resource::RLIMIT_NOFILE, nofile_limit),
                (Resource::RLIMIT_CORE, 0),
            ] {
                setrlimit(resource, value, value)
                    .map_err(|error| std::io::Error::from_raw_os_error(error as i32))?;
            }
            Ok(())
        });
    }
    let mut child = Reap(command.spawn()?);
    // The actual child and Stop now own the protection; release Command's dup.
    drop(command);
    let stdout = child.0.stdout.take().ok_or(Error::Worker)?;
    let stderr = child.0.stderr.take().ok_or(Error::Worker)?;
    if let Some(directory) = &directory {
        let mut pid = File::create(directory.path.join(directory.pid_file))?;
        writeln!(pid, "{name} {}", child.0.id())?;
    }
    let wakeup = Wakeup::new();
    let started = Instant::now();
    let result = std::thread::scope(|scope| {
        let out = scope.spawn(|| {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                stdout_reader(stdout, &wakeup)
            }))
            .unwrap_or(Err(Error::Worker));
            let incomplete_progress = matches!(
                result,
                Err(Error::Progress(crate::ffmpeg_progress::Error::Incomplete))
            );
            if result.is_err() && !incomplete_progress {
                wakeup.mark_overflow();
            }
            wakeup.mark_pipe_done(result.is_err() && !incomplete_progress);
            result
        });
        let err = scope.spawn(|| {
            let result = capture(stderr, STDERR_BYTES, &wakeup);
            if result.is_err() {
                wakeup.mark_overflow();
            }
            wakeup.mark_pipe_done(result.is_err());
            result
        });
        let mut reader_terminated = false;
        let mut post_eof_waits = 0_usize;
        let result = loop {
            let check = stop.check().and_then(|_| {
                if wakeup.is_overflow() && !matches!(child.0.try_wait(), Ok(Some(_))) {
                    reader_terminated = true;
                    Err(Error::Capacity)
                } else if started.elapsed() > Duration::from_secs(180) {
                    Err(Error::Timeout)
                } else if let Some(directory) = &directory {
                    crate::scratch::live_tree_bytes(directory.path, 32).and_then(|bytes| {
                        if bytes > crate::MAX_WORK_BYTES {
                            Err(Error::Capacity)
                        } else {
                            Ok(())
                        }
                    })
                } else {
                    Ok(())
                }
            });
            if let Err(error) = check {
                let kill = child.0.kill();
                let reap = child.0.wait();
                let cleanup = match (kill, reap) {
                    (Ok(()), Ok(_)) => Ok(()),
                    (Err(error), Ok(_))
                        if error.kind() == std::io::ErrorKind::InvalidInput
                            || error.raw_os_error() == Some(nix::errno::Errno::ESRCH as i32) =>
                    {
                        Ok(())
                    }
                    (Err(error), Ok(_)) | (_, Err(error)) => Err(error),
                };
                break match cleanup {
                    Ok(()) => Err(error),
                    Err(cleanup) => Err(Error::combine(error, cleanup.into())),
                };
            }
            match child.0.try_wait() {
                Ok(Some(status)) => {
                    break if status.success() {
                        Ok(())
                    } else {
                        Err(Error::Tool {
                            tool: name,
                            code: status.code(),
                        })
                    };
                }
                Err(error) => {
                    let _ = child.0.kill();
                    let reap = child.0.wait();
                    break match reap {
                        Ok(_) => Err(error.into()),
                        Err(cleanup) => Err(Error::combine(error.into(), cleanup.into())),
                    };
                }
                Ok(None) => {
                    let state = wakeup.state.lock().expect("process wakeup lock");
                    if !(state.1 || wakeup.is_overflow()) {
                        let delay = if state.0 >= 2 {
                            const EXIT_BACKOFF: [Duration; 6] = [
                                Duration::from_micros(200),
                                Duration::from_micros(500),
                                Duration::from_millis(1),
                                Duration::from_millis(2),
                                Duration::from_millis(5),
                                Duration::from_millis(10),
                            ];
                            let step = EXIT_BACKOFF[post_eof_waits.min(EXIT_BACKOFF.len() - 1)];
                            post_eof_waits = post_eof_waits.saturating_add(1);
                            step
                        } else {
                            Duration::from_millis(10)
                        };
                        let _ = wakeup.condvar.wait_timeout(state, delay);
                    }
                }
            }
        };
        let stdout = out
            .join()
            .map_err(|_| Error::Worker)
            .and_then(|value| value);
        let stderr = err
            .join()
            .map_err(|_| Error::Worker)
            .and_then(|value| value);
        let interrupted_output = (result.is_err() && !reader_terminated) || stderr.is_err();
        let mut failure = result
            .err()
            .filter(|error| !(reader_terminated && matches!(error, Error::Capacity)));
        for error in [
            stdout.as_ref().err().cloned().filter(|error| {
                !(interrupted_output
                    && matches!(
                        error,
                        Error::Progress(crate::ffmpeg_progress::Error::Incomplete)
                    ))
            }),
            stderr.err(),
        ]
        .into_iter()
        .flatten()
        {
            failure = Some(match failure {
                Some(primary) => Error::combine(primary, error),
                None => error,
            });
        }
        if let Some(error) = failure {
            return Err(error);
        }
        if wakeup.is_overflow() {
            return Err(Error::Capacity);
        }
        stop.check()?;
        stdout
    });
    if let Some(directory) = directory {
        let cleanup = std::fs::remove_file(directory.path.join(directory.pid_file));
        if let Err(cleanup) = cleanup {
            return Err(match result {
                Ok(_) => cleanup.into(),
                Err(error) => Error::combine(error, cleanup.into()),
            });
        }
    }
    result
}

/// Duplicate the same FileUse open description before fork. The Command owns
/// the CLOEXEC duplicate until spawn returns; the child alone clears that flag.
/// Neither parent nor child changes the lock mode or explicitly unlocks it.
fn inherit_file_use(command: &mut Command, file_use: &weft_core::files::FileUse) -> Result<()> {
    let inherited = file_use.as_fd().try_clone_to_owned()?;
    // SAFETY: OwnedFd keeps this descriptor valid even if the original guard is
    // dropped before spawn. After fork this closure only borrows its integer fd
    // and calls fcntl/errno; it allocates nothing and takes no Rust locks.
    unsafe {
        command.pre_exec(move || {
            let fd = inherited.as_raw_fd();
            let flags = nix::libc::fcntl(fd, nix::libc::F_GETFD);
            if flags == -1
                || nix::libc::fcntl(fd, nix::libc::F_SETFD, flags & !nix::libc::FD_CLOEXEC) == -1
            {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    Ok(())
}

fn capture(mut input: impl Read, limit: usize, wakeup: &Wakeup) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let mut block = [0; 16 * 1024];
    let mut exceeded = false;
    loop {
        let count = input.read(&mut block)?;
        if count == 0 {
            break;
        }
        if exceeded || bytes.len().saturating_add(count) > limit {
            exceeded = true;
            if !wakeup.is_overflow() {
                wakeup.mark_overflow();
            }
        } else if !wakeup.is_overflow() {
            bytes.extend_from_slice(&block[..count]);
        }
    }
    if exceeded {
        Err(Error::Capacity)
    } else {
        Ok(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};

    #[test]
    #[ignore = "central queue: controlled child progress, status, double failure and inherited lock"]
    fn shared_progress_parser_keeps_tool_and_cleanup_failures_and_joins_pipes() {
        use weft_plugin_sdk::{Invocation, ProgressPhase, ProgressReporter, ProgressStageState};
        let paths = ToolPaths {
            ffmpeg: Some(
                std::env::var_os("WEFT_MEDIA_TEST_PYTHON")
                    .expect("central inspected absolute Python interpreter")
                    .into(),
            ),
            ffprobe: None,
            vips: None,
            vipsheader: None,
            ..Default::default()
        };
        let root = tempfile::tempdir().unwrap();
        let lock_path = root.path().join("worker.lock");
        let lock = File::create(&lock_path).unwrap();
        lock.try_lock().unwrap();
        let reporter = ProgressReporter::new(Invocation {
            instance_id: "derive-progress".into(),
            request_id: "process".into(),
            attempt: 1,
            lease_id: 1,
            ..Default::default()
        })
        .unwrap();
        let mut stop = Stop::standalone(Duration::from_secs(30));
        stop.progress = Some(reporter.clone());
        let source = "import os,sys\nos.write(1,b'out_time_us=1000000\\nprogress=end\\n')\nos.write(2,b'x'*4096)\nsys.exit(19)\n";
        let result = run_progress(
            &paths,
            &["-c".into(), source.into()],
            Directory::new(root.path(), &lock),
            &stop,
            ProgressPhase::Transcode,
            false,
        );
        assert!(
            matches!(result, Err(Error::Tool { code: Some(19), .. })),
            "{result:?}"
        );
        assert_eq!(
            reporter.latest().unwrap().stage_state,
            ProgressStageState::Running
        );
        assert!(!root.path().join("tool.pid").exists());
        let source = "import os\nwhile not os.path.exists('tool.pid'): pass\nos.unlink('tool.pid')\nos.write(1,b'out_time_us=1\\nout_time_us=2\\n')\nos.write(2,b'x'*4096)\nwhile True: pass\n";
        let result = run_progress(
            &paths,
            &["-c".into(), source.into()],
            Directory::new(root.path(), &lock),
            &stop,
            ProgressPhase::Transcode,
            false,
        );
        assert!(
            matches!(result, Err(Error::Cleanup { ref primary, ref cleanup })
            if matches!(**primary, Error::Progress(crate::ffmpeg_progress::Error::Duplicate))
            && matches!(**cleanup, Error::Io(_))),
            "{result:?}"
        );
        drop(lock);
        File::open(&lock_path).unwrap().try_lock().unwrap();
    }

    #[test]
    #[ignore = "central queue: real FFprobe capture and FFmpeg file-size limits"]
    fn real_tool_limits_join_pipes_and_reap_before_releasing_scratch() {
        let paths = ToolPaths {
            ffmpeg: Some(
                std::env::var_os("WEFT_M10_FFMPEG")
                    .expect("FFmpeg path")
                    .into(),
            ),
            ffprobe: Some(
                std::env::var_os("WEFT_M10_FFPROBE")
                    .expect("FFprobe path")
                    .into(),
            ),
            vips: None,
            vipsheader: None,
            ..Default::default()
        };
        let stop = Stop::standalone(Duration::from_secs(180));
        assert!(matches!(
            run(&paths, "ffprobe", &["-version".into()], None, &stop, 32),
            Err(Error::Capacity)
        ));
        let corpus =
            PathBuf::from(std::env::var_os("WEFT_M10_CORPUS").expect("fixed media fixture corpus"));
        let manifest = std::fs::read(corpus.join("manifest.json")).unwrap();
        assert_eq!(
            format!("{:x}", Sha256::digest(&manifest)),
            "13c00a851e0c8b1dbf2787051d0a31098a74d28cd797d5f571c45897e2ac11f7"
        );
        let manifest: serde_json::Value = serde_json::from_slice(&manifest).unwrap();
        let sample = manifest["samples"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["identity"] == "video-4k")
            .unwrap();
        let input = corpus.join(sample["path"].as_str().unwrap());
        let mut source = File::open(&input).unwrap();
        let mut hash = Sha256::new();
        let mut block = [0; 256 * 1024];
        loop {
            let count = source.read(&mut block).unwrap();
            if count == 0 {
                break;
            }
            hash.update(&block[..count]);
        }
        assert_eq!(
            format!("{:x}", hash.finalize()),
            sample["sha256"].as_str().unwrap()
        );
        let root = tempfile::tempdir().unwrap();
        let lock_path = root.path().join("worker.lock");
        let lock = File::create(&lock_path).unwrap();
        lock.try_lock().unwrap();
        // Decode the fixed real 4K source into raw frames. The fixed output name
        // selects the production PNG file budget; no synthetic success media is used.
        let args: Vec<String> = [
            "-nostdin",
            "-v",
            "error",
            "-xerror",
            "-n",
            "-threads",
            "2",
            "-i",
            input.to_str().unwrap(),
            "-map",
            "0:v:0",
            "-an",
            "-frames:v",
            "2",
            "-c:v",
            "rawvideo",
            "-pix_fmt",
            "rgb24",
            "-threads",
            "2",
            "-f",
            "rawvideo",
            "output.png",
        ]
        .into_iter()
        .map(Into::into)
        .collect();
        let result = run(
            &paths,
            "ffmpeg",
            &args,
            Some(Directory::new(root.path(), &lock)),
            &stop,
            64 * 1024,
        );
        assert!(matches!(result, Err(Error::Tool { .. })), "{result:?}");
        assert_eq!(
            root.path().join("output.png").metadata().unwrap().len(),
            crate::MAX_IMAGE_OUTPUT_BYTES
        );
        assert!(!root.path().join("tool.pid").exists());
        drop(lock);
        // The tool inherited the same lock. No surviving child may hold it now.
        File::open(&lock_path).unwrap().try_lock().unwrap();
    }

    fn write_script(path: &Path, body: &str) {
        use std::os::unix::fs::PermissionsExt;
        std::fs::write(path, format!("#!/bin/sh\n{body}\n")).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
    }

    #[test]
    fn inspect_tools_parallel_preserves_error_precedence_and_cancels_sibling() {
        let root = tempfile::tempdir().unwrap();
        let failing_ffmpeg = root.path().join("ffmpeg");
        let slow_ffprobe = root.path().join("ffprobe");
        let slow_vips = root.path().join("vips");
        let slow_vipsheader = root.path().join("vipsheader");
        write_script(&failing_ffmpeg, "exit 7");
        write_script(&slow_ffprobe, "exec sleep 30");
        write_script(&slow_vips, "exec sleep 30");
        write_script(&slow_vipsheader, "exec sleep 30");

        let paths = ToolPaths {
            ffmpeg: Some(failing_ffmpeg),
            ffprobe: Some(slow_ffprobe),
            vips: Some(slow_vips),
            vipsheader: Some(slow_vipsheader),
            ..Default::default()
        };
        let stop = Stop::standalone(Duration::from_secs(15));
        let started = Instant::now();
        let error = inspect_tools_using(&paths, &stop).unwrap_err();
        assert!(
            matches!(error, Error::Tool { tool: "ffmpeg", .. }),
            "expected ffmpeg error precedence, got {error:?}"
        );
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "slow sibling should be cancelled promptly: {:?}",
            started.elapsed()
        );

        let missing_first = ToolPaths {
            ffmpeg: None,
            ffprobe: Some(root.path().join("ffprobe")),
            vips: None,
            vipsheader: None,
            ..Default::default()
        };
        assert!(matches!(
            inspect_tools_using(&missing_first, &stop),
            Err(Error::Invalid(_))
        ));
    }
}

#[cfg(test)]
#[path = "process_use_tests.rs"]
mod use_tests;
