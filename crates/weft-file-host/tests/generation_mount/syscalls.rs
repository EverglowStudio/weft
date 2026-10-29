//! Darwin syscall-only observations. No callback, SQL or success emulation.
use std::{collections::BTreeSet, fs::File, io, os::fd::AsRawFd, path::Path};

// macOS SDK sys/syscall.h: SYS_getdirentries64. The public getdirentries symbol
// deliberately rejects the inode64 ABI; call the documented kernel entry with
// the matching sys/dirent.h layout instead. Test-only and macOS-gated.
const GETDIRENTRIES64: libc::c_int = 344;
const BUFFER: usize = 512;

pub fn chunk(directory: &File) -> io::Result<Option<Vec<String>>> {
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
        if name != "." && name != ".." {
            names.push(name.to_owned());
        }
        position += length;
    }
    Ok(Some(names))
}

pub fn listing_fd(directory: &File) -> io::Result<BTreeSet<String>> {
    let mut names = BTreeSet::new();
    for _ in 0..4096 {
        let Some(rows) = chunk(directory)? else {
            return Ok(names);
        };
        for name in rows {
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

/// Return an entire successful traversal's layout. An old FD can fail stale;
/// successful results must be one full generation, never a mixed prefix.
pub fn layout(path: &Path) -> io::Result<&'static str> {
    let root = File::open(path)?;
    let names = listing_fd(&root)?;
    if names == expected(800) {
        return Ok("flat800");
    }
    if names != BTreeSet::from(["provider".to_owned()]) {
        return Err(io::Error::other("mixed generation root"));
    }
    // Resolve from the same directory FD, not a second independent live-link
    // lookup that is allowed to linearize in a different generation.
    let file = nix::fcntl::openat(
        &root,
        "provider",
        nix::fcntl::OFlag::O_RDONLY | nix::fcntl::OFlag::O_DIRECTORY | nix::fcntl::OFlag::O_CLOEXEC,
        nix::sys::stat::Mode::empty(),
    )
    .map_err(io::Error::from)?;
    if listing_fd(&File::from(file))? != expected(801) {
        return Err(io::Error::other("mixed grouped generation"));
    }
    Ok("grouped801")
}

pub fn stale(error: &io::Error) -> bool {
    // FSKit invalidDirectoryCookie is 4506 in the target SDK; some native
    // callers receive POSIX ESTALE. Record the actual code, never accept EIO.
    matches!(error.raw_os_error(), Some(libc::ESTALE | 4506))
}

pub fn require_stale(directory: &File, allowed: &BTreeSet<String>) -> io::Result<i32> {
    // Kernel-buffered rows may precede the next FSKit callback. They must still
    // belong to the original generation. Reaching EOF successfully is not stale.
    for _ in 0..4096 {
        match chunk(directory) {
            Err(error) if stale(&error) => return Ok(error.raw_os_error().unwrap()),
            Err(error) => return Err(error),
            Ok(Some(rows)) if rows.iter().all(|name| allowed.contains(name)) => {}
            Ok(Some(_)) => return Err(io::Error::other("old cursor crossed generations")),
            Ok(None) => {
                return Err(io::Error::other(
                    "old cursor completed instead of becoming stale",
                ));
            }
        }
    }
    Err(io::Error::other("old cursor did not terminate"))
}
