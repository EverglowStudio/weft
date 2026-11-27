//! A process exit observation is distinct from a dead socket or a timeout.
use crate::{Error, Result};
use std::path::Path;
use weft_mount_bridge::{ExtensionProcess, FileSystemType, VolumeStatistics};

#[cfg(any(target_os = "macos", test))]
fn verify_mount_type(actual: &[u8], expected: &FileSystemType) -> Result<()> {
    if actual != expected.as_str().as_bytes() {
        return Err(Error::Invalid("OS mount filesystem type mismatch"));
    }
    Ok(())
}

#[allow(clippy::useless_conversion)]
pub(super) fn statistics(path: &Path) -> Result<VolumeStatistics> {
    let stat = nix::sys::statvfs::statvfs(path).map_err(std::io::Error::from)?;
    let unit = stat.fragment_size();
    let bytes = |blocks: u64| {
        blocks
            .checked_mul(unit)
            .ok_or_else(|| super::capacity("host_volume_bytes", 0, 0))
    };
    Ok(VolumeStatistics {
        block_size: u32::try_from(stat.block_size())
            .map_err(|_| super::capacity("host_volume_block_size", 0, 0))?,
        total_bytes: bytes(stat.blocks().into())?,
        free_bytes: bytes(stat.blocks_free().into())?,
        available_bytes: bytes(stat.blocks_available().into())?,
        total_files: stat.files().into(),
        free_files: stat.files_free().into(),
    })
}

/// Read the OS start identity used by the native extension handshake. This
/// does not assert that the process has mounted, replied, or exited.
pub fn identity(pid: u32, launch_nonce: String) -> Result<ExtensionProcess> {
    super::snapshot::uuid(&launch_nonce)?;
    #[cfg(target_os = "macos")]
    {
        Ok(ExtensionProcess {
            pid,
            start_identity: macos::start_identity(pid)?,
            launch_nonce,
        })
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = pid;
        Err(Error::ProcessIdentity)
    }
}

#[cfg(target_os = "macos")]
#[allow(unsafe_code)]
mod macos {
    use super::*;
    use nix::sys::event::{EvFlags, EventFilter, FilterFlag, KEvent, Kqueue};
    use std::{
        ffi::{CStr, CString},
        mem::{MaybeUninit, size_of},
        os::{
            fd::{AsFd, AsRawFd, RawFd},
            unix::ffi::OsStrExt,
        },
    };
    use tokio::io::{Interest, unix::AsyncFd};

    struct Queue(Kqueue);
    impl AsRawFd for Queue {
        fn as_raw_fd(&self) -> RawFd {
            self.0.as_fd().as_raw_fd()
        }
    }

    pub(crate) struct ProcessWatch {
        queue: AsyncFd<Queue>,
        pid: u32,
    }

    pub(crate) fn start_identity(pid: u32) -> Result<String> {
        let pid = i32::try_from(pid).map_err(|_| Error::ProcessIdentity)?;
        if pid <= 0 {
            return Err(Error::ProcessIdentity);
        }
        let mut info = MaybeUninit::<libc::proc_bsdinfo>::uninit();
        // SAFETY: libproc writes at most the supplied byte count into this aligned
        // stack allocation. No pointer is retained. The struct is read only after
        // an exact-size success; its C representation contains integer/byte fields.
        let count = unsafe {
            libc::proc_pidinfo(
                pid,
                libc::PROC_PIDTBSDINFO,
                0,
                info.as_mut_ptr().cast(),
                size_of::<libc::proc_bsdinfo>() as i32,
            )
        };
        if count != size_of::<libc::proc_bsdinfo>() as i32 {
            return Err(Error::ProcessIdentity);
        }
        // SAFETY: exact-size PROC_PIDTBSDINFO success initialized every field.
        let info = unsafe { info.assume_init() };
        if info.pbi_pid != pid as u32 || info.pbi_start_tvusec >= 1_000_000 {
            return Err(Error::ProcessIdentity);
        }
        Ok(format!(
            "{}:{}",
            info.pbi_start_tvsec, info.pbi_start_tvusec
        ))
    }

    impl ProcessWatch {
        pub(crate) fn register(process: &ExtensionProcess) -> Result<Self> {
            super::super::snapshot::uuid(&process.launch_nonce)?;
            if start_identity(process.pid)? != process.start_identity {
                return Err(Error::ProcessIdentity);
            }
            let queue = Kqueue::new().map_err(std::io::Error::from)?;
            let change = KEvent::new(
                process.pid as usize,
                EventFilter::EVFILT_PROC,
                EvFlags::EV_ADD | EvFlags::EV_ENABLE | EvFlags::EV_ONESHOT | EvFlags::EV_RECEIPT,
                FilterFlag::NOTE_EXIT,
                0,
                0,
            );
            let mut receipt = [change];
            let count = queue
                .kevent(
                    &[change],
                    &mut receipt,
                    Some(libc::timespec {
                        tv_sec: 0,
                        tv_nsec: 0,
                    }),
                )
                .map_err(std::io::Error::from)?;
            if count != 1
                || !receipt[0].flags().contains(EvFlags::EV_ERROR)
                || receipt[0].data() != 0
            {
                return Err(Error::ProcessIdentity);
            }
            // PID reuse/exit between the first query and registration is an error.
            // No session has been published, so it cannot release any native work.
            if start_identity(process.pid)? != process.start_identity {
                return Err(Error::ProcessIdentity);
            }
            // A kqueue descriptor supports EVFILT_READ only. AsyncFd::new also
            // registers EVFILT_WRITE, which Darwin rejects with EINVAL.
            Ok(Self {
                queue: AsyncFd::with_interest(Queue(queue), Interest::READABLE)?,
                pid: process.pid,
            })
        }

        pub(crate) async fn wait_exited(self) -> Result<()> {
            loop {
                let mut ready = self.queue.readable().await?;
                let mut events = [KEvent::new(
                    0,
                    EventFilter::EVFILT_PROC,
                    EvFlags::empty(),
                    FilterFlag::empty(),
                    0,
                    0,
                )];
                let count = self
                    .queue
                    .get_ref()
                    .0
                    .kevent(
                        &[],
                        &mut events,
                        Some(libc::timespec {
                            tv_sec: 0,
                            tv_nsec: 0,
                        }),
                    )
                    .map_err(std::io::Error::from)?;
                if count == 0 {
                    ready.clear_ready();
                    continue;
                }
                let event = events[0];
                if event.ident() != self.pid as usize
                    || event.filter().ok() != Some(EventFilter::EVFILT_PROC)
                    || !event.fflags().contains(FilterFlag::NOTE_EXIT)
                    || event.flags().contains(EvFlags::EV_ERROR)
                {
                    return Err(Error::ProcessIdentity);
                }
                return Ok(());
            }
        }
    }

    pub(crate) fn verify_mount(path: &Path, expected: &FileSystemType) -> Result<()> {
        if !path.is_absolute()
            || std::fs::symlink_metadata(path)?.file_type().is_symlink()
            || std::fs::canonicalize(path)? != path
        {
            return Err(Error::Invalid("mount path"));
        }
        let name =
            CString::new(path.as_os_str().as_bytes()).map_err(|_| Error::Invalid("mount path"))?;
        let mut stat = MaybeUninit::<libc::statfs>::uninit();
        // SAFETY: name is NUL terminated; stat is aligned writable storage for
        // exactly statfs. The synchronous syscall retains neither pointer.
        if unsafe { libc::statfs(name.as_ptr(), stat.as_mut_ptr()) } != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        // SAFETY: a successful statfs initialized the output C struct.
        let stat = unsafe { stat.assume_init() };
        let bytes: Vec<u8> = stat.f_mntonname.iter().map(|c| *c as u8).collect();
        let mount = CStr::from_bytes_until_nul(&bytes).map_err(|_| Error::ProcessIdentity)?;
        if mount.to_bytes() != path.as_os_str().as_bytes() {
            return Err(Error::Invalid("path is not an OS mount point"));
        }
        let bytes: Vec<u8> = stat.f_fstypename.iter().map(|c| *c as u8).collect();
        let kind = CStr::from_bytes_until_nul(&bytes).map_err(|_| Error::ProcessIdentity)?;
        verify_mount_type(kind.to_bytes(), expected)
    }
}

#[cfg(target_os = "macos")]
pub(super) use macos::{ProcessWatch, verify_mount};

#[cfg(not(target_os = "macos"))]
pub(super) struct ProcessWatch;
#[cfg(not(target_os = "macos"))]
impl ProcessWatch {
    pub(super) fn register(_: &ExtensionProcess) -> Result<Self> {
        Err(Error::ProcessIdentity)
    }
    pub(super) async fn wait_exited(self) -> Result<()> {
        Err(Error::ProcessIdentity)
    }
}
#[cfg(not(target_os = "macos"))]
pub(super) fn verify_mount(_: &Path, _: &FileSystemType) -> Result<()> {
    Err(Error::Invalid("FSKit requires macOS"))
}

#[cfg(test)]
mod type_tests {
    use super::*;

    #[test]
    fn mount_type_must_match_the_explicit_host_configuration() {
        for name in ["weftfs", "weftvq3"] {
            let expected = FileSystemType::parse(name.into()).unwrap();
            assert!(verify_mount_type(name.as_bytes(), &expected).is_ok());
            for other in ["weftfs", "weftvq3", "apfs", "WEFTVQ3", ""] {
                if other != name {
                    assert!(matches!(
                        verify_mount_type(other.as_bytes(), &expected),
                        Err(Error::Invalid("OS mount filesystem type mismatch"))
                    ));
                }
            }
        }
    }
}

#[cfg(all(test, target_os = "macos"))]
mod tests {
    use super::*;
    #[tokio::test]
    async fn real_process_exit_is_bound_before_observation() {
        let mut child = std::process::Command::new("/bin/sleep")
            .arg("60")
            .spawn()
            .unwrap();
        let identity = ExtensionProcess {
            pid: child.id(),
            start_identity: macos::start_identity(child.id()).unwrap(),
            launch_nonce: uuid::Uuid::now_v7().to_string(),
        };
        let watch = ProcessWatch::register(&identity).unwrap();
        let wrong = ExtensionProcess {
            start_identity: "0:0".into(),
            ..identity
        };
        assert!(ProcessWatch::register(&wrong).is_err());
        child.kill().unwrap();
        watch.wait_exited().await.unwrap();
        child.wait().unwrap();
    }
}
