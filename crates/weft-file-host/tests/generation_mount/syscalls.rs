//! Darwin syscall-only observations. No callback, SQL or success emulation.
use nix::{
    fcntl::{AT_FDCWD, OFlag, openat},
    sys::stat::Mode,
};
use std::{
    collections::BTreeSet,
    fs::File,
    io,
    os::{
        fd::{AsFd, AsRawFd},
        unix::fs::{DirEntryExt, MetadataExt},
    },
    path::Path,
};

// macOS SDK sys/syscall.h: SYS_getdirentries64. The public getdirentries symbol
// deliberately rejects the inode64 ABI; call the documented kernel entry with
// the matching sys/dirent.h layout instead. Test-only and macOS-gated.
const GETDIRENTRIES64: libc::c_int = 344;
const BUFFER: usize = 512;

pub struct Page {
    pub names: Vec<String>,
    parent_ino: Option<u64>,
}

pub fn chunk(directory: &File) -> io::Result<Option<Page>> {
    let mut bytes = [0u8; BUFFER];
    let mut base: libc::off_t = 0;
    // SAFETY: directory owns an open FD, both output allocations are initialized
    // and exclusively borrowed for this synchronous call. No pointer escapes.
    // Darwin syscall(2) takes int, fd, user_addr_t, user_size_t, off_t*. A returned
    // byte count cannot exceed the supplied 512-byte buffer; validate it anyway.
    let count = unsafe {
        libc::syscall(
            GETDIRENTRIES64,
            directory.as_raw_fd(),
            bytes.as_mut_ptr(),
            bytes.len(),
            &mut base as *mut libc::off_t,
        )
    };
    if count < 0 {
        return Err(io::Error::last_os_error());
    }
    if count == 0 {
        return Ok(None);
    }
    let count = count as usize;
    if count > bytes.len() {
        return Err(io::Error::other("directory byte count exceeded buffer"));
    }
    let mut names = Vec::new();
    let mut parent_ino = None;
    let mut position = 0;
    while position < count {
        // inode64 dirent has u64 ino, u64 seekoff, u16 reclen, u16 namlen,
        // u8 type, then NUL-terminated bytes. Do not form an unaligned struct.
        if count - position < 22 {
            return Err(io::Error::other("short Darwin dirent"));
        }
        let length =
            u16::from_ne_bytes(bytes[position + 16..position + 18].try_into().unwrap()) as usize;
        let name_length =
            u16::from_ne_bytes(bytes[position + 18..position + 20].try_into().unwrap()) as usize;
        if length < 22
            || length > count - position
            || name_length >= length - 21
            || bytes[position + 21 + name_length] != 0
        {
            return Err(io::Error::other("invalid Darwin dirent bounds"));
        }
        let name = std::str::from_utf8(&bytes[position + 21..position + 21 + name_length])
            .map_err(|_| io::Error::other("non UTF-8 synthetic dirent"))?;
        if name == ".." {
            let ino = u64::from_ne_bytes(bytes[position..position + 8].try_into().unwrap());
            if parent_ino.replace(ino).is_some() {
                return Err(io::Error::other("duplicate .. dirent"));
            }
        } else if name != "." {
            names.push(name.to_owned());
        }
        position += length;
    }
    Ok(Some(Page { names, parent_ino }))
}

pub fn listing_fd(directory: &File) -> io::Result<BTreeSet<String>> {
    let mut names = BTreeSet::new();
    for _ in 0..4096 {
        let Some(page) = chunk(directory)? else {
            return Ok(names);
        };
        for name in page.names {
            if !names.insert(name) {
                return Err(io::Error::other("duplicate directory member"));
            }
        }
    }
    Err(io::Error::other(
        "directory did not reach EOF within bounded pages",
    ))
}

pub fn expected(count: usize) -> BTreeSet<String> {
    (0..count).map(|i| format!("unit-{i:04}.bin")).collect()
}

pub fn open_directory(path: &Path) -> io::Result<File> {
    open_directory_at(AT_FDCWD, path)
}

pub fn open_directory_at(parent: impl AsFd, path: &Path) -> io::Result<File> {
    let flags = OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC;
    Ok(File::from(openat(parent, path, flags, Mode::empty())?))
}

/// Observe the public name itself after settlement, before traversing its contents.
pub fn open_installed_directory(parent: &Path, name: &str, file_id: u64) -> io::Result<File> {
    let path = parent.join(name);
    let metadata = path.symlink_metadata()?;
    if !metadata.is_dir() || metadata.ino() != file_id {
        return Err(io::Error::other(format!(
            "lstat of {name}: expected directory inode {file_id}, got {:?} inode {}",
            metadata.file_type(),
            metadata.ino()
        )));
    }
    let mut seen = false;
    for entry in parent.read_dir()? {
        let entry = entry?;
        if entry.file_name() != name {
            continue;
        }
        if seen {
            return Err(io::Error::other(format!(
                "parent enumeration repeated {name}"
            )));
        }
        let kind = entry.file_type()?;
        let inode = entry.ino();
        if !kind.is_dir() || inode != file_id {
            return Err(io::Error::other(format!(
                "dirent for {name}: expected directory inode {file_id}, got {kind:?} inode {inode}"
            )));
        }
        seen = true;
    }
    if !seen {
        return Err(io::Error::other(format!(
            "parent enumeration omitted {name}"
        )));
    }
    let directory = open_directory(&path)?;
    let inode = directory.metadata()?.ino();
    if inode != file_id {
        return Err(io::Error::other(format!(
            "opened {name}: expected directory inode {file_id}, got {inode}"
        )));
    }
    Ok(directory)
}

/// Return an entire successful traversal's layout. An old FD can fail stale;
/// successful results must be one full generation, never a mixed prefix.
pub fn layout(root: &File) -> io::Result<&'static str> {
    let names = listing_fd(root)?;
    if names == expected(800) {
        return Ok("flat800");
    }
    if names != BTreeSet::from(["provider".to_owned()]) {
        return Err(io::Error::other("mixed generation root"));
    }
    // Keep the child lookup anchored to the generation opened for this traversal.
    let provider = open_directory_at(root, Path::new("provider"))?;
    if listing_fd(&provider)? != expected(801) {
        return Err(io::Error::other("mixed grouped generation"));
    }
    Ok("grouped801")
}

pub fn stale(error: &io::Error) -> bool {
    // FSKit invalidDirectoryCookie is 4506 in the target SDK; some native
    // callers receive POSIX ESTALE. Record the actual code, never accept EIO.
    matches!(error.raw_os_error(), Some(libc::ESTALE | 4506))
}

pub fn finish_held(
    directory: &File,
    first: Vec<String>,
    expected: &BTreeSet<String>,
) -> io::Result<BTreeSet<String>> {
    let mut members = listing_fd(directory)?;
    for name in first {
        if !members.insert(name) {
            return Err(io::Error::other(
                "old cursor repeated a member across cutover",
            ));
        }
    }
    if &members != expected {
        return Err(io::Error::other(
            "old cursor changed generation or ended early",
        ));
    }
    Ok(members)
}

/// Retain the public FD and its openat("provider") child through cursor EOF.
pub struct ProviderCursor {
    public: File,
    child: File,
    public_ino: u64,
    child_ino: u64,
    prefix: Vec<String>,
}

impl ProviderCursor {
    pub fn open(mount: &Path, public_ino: u64) -> io::Result<Self> {
        let public = open_installed_directory(mount, "adaptive", public_ino)?;
        let child = open_directory_at(&public, Path::new("provider"))?;
        let child_ino = child.metadata()?.ino();
        Ok(Self {
            public,
            child,
            public_ino,
            child_ino,
            prefix: Vec::new(),
        })
    }

    pub fn inodes(&self) -> io::Result<(u64, u64, u64)> {
        let public = self.public.metadata()?.ino();
        let child = self.child.metadata()?.ino();
        let parent = open_directory_at(&self.child, Path::new(".."))?
            .metadata()?
            .ino();
        if public != self.public_ino || child != self.child_ino || parent != public {
            return Err(io::Error::other(format!(
                "held provider: captured {}/{}, observed {public}/{child}, .. is {parent}",
                self.public_ino, self.child_ino
            )));
        }
        Ok((public, child, parent))
    }

    pub fn partial_page(&mut self) -> io::Result<usize> {
        let page =
            chunk(&self.child)?.ok_or_else(|| io::Error::other("provider reached EOF early"))?;
        if self.prefix.is_empty() && page.parent_ino != Some(self.public_ino) {
            return Err(io::Error::other(format!(
                "provider .. dirent {:?} differs from captured public inode {}",
                page.parent_ino, self.public_ino
            )));
        }
        let count = page.names.len();
        self.prefix.extend(page.names);
        if count == 0 || self.prefix.len() >= 801 {
            return Err(io::Error::other(
                "expected a nonempty partial provider page",
            ));
        }
        Ok(count)
    }

    pub fn finish(self, expected: &BTreeSet<String>) -> io::Result<BTreeSet<String>> {
        finish_held(&self.child, self.prefix, expected)
    }
}
