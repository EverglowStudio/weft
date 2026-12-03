//! Cached Darwin mount inventory for native host lifecycle checks.
use crate::{Error, Result};
use std::{
    ffi::{CStr, OsStr},
    os::unix::ffi::OsStrExt,
    path::Path,
};

// Mount source bytes can contain credentials and must stay private.
struct Entry<'a> {
    source: &'a [u8],
    path: &'a Path,
    kind: &'a [u8],
}

fn mount_field(field: &[libc::c_char]) -> Result<&[u8]> {
    // SAFETY: c_char and u8 have size and alignment 1. The field is initialized
    // and this view borrows the same bytes for the lifetime of the slice.
    let bytes = unsafe { std::slice::from_raw_parts(field.as_ptr().cast(), field.len()) };
    CStr::from_bytes_until_nul(bytes)
        .map(CStr::to_bytes)
        .map_err(|_| Error::Invalid("unrecognized OS mount table"))
}

fn entries(table: &[libc::statfs]) -> Result<Vec<Entry<'_>>> {
    table
        .iter()
        .map(|row| {
            let source = mount_field(&row.f_mntfromname)?;
            let path = Path::new(OsStr::from_bytes(mount_field(&row.f_mntonname)?));
            let kind = mount_field(&row.f_fstypename)?;
            if source.is_empty() || !path.is_absolute() || kind.is_empty() {
                return Err(Error::Invalid("unrecognized OS mount table"));
            }
            Ok(Entry { source, path, kind })
        })
        .collect()
}

fn read_table() -> Result<Vec<libc::statfs>> {
    for _ in 0..3 {
        // SAFETY: A null buffer asks Darwin to count mounts without writing.
        let count = unsafe { libc::getfsstat(std::ptr::null_mut(), 0, libc::MNT_NOWAIT) };
        let count = usize::try_from(count).map_err(|_| std::io::Error::last_os_error())?;
        // The extra slot distinguishes a complete snapshot from a full buffer.
        let capacity = count + 1;
        let bytes = capacity
            .checked_mul(size_of::<libc::statfs>())
            .and_then(|bytes| libc::c_int::try_from(bytes).ok())
            .ok_or(Error::Invalid("OS mount table exceeds buffer limit"))?;
        let mut rows = Vec::<libc::statfs>::new();
        rows.try_reserve_exact(capacity)
            .map_err(|_| Error::Invalid("could not allocate OS mount table"))?;
        // SAFETY: rows owns aligned storage of at least bytes bytes. Darwin
        // writes complete statfs records within that buffer and retains no pointer.
        let count = unsafe { libc::getfsstat(rows.as_mut_ptr(), bytes, libc::MNT_NOWAIT) };
        let count = usize::try_from(count).map_err(|_| std::io::Error::last_os_error())?;
        if count == 0 || count >= capacity {
            continue;
        }
        // SAFETY: The reported prefix was initialized by getfsstat.
        unsafe { rows.set_len(count) };
        return Ok(rows);
    }
    Err(Error::Invalid("could not read a complete OS mount table"))
}

async fn table() -> Result<Vec<libc::statfs>> {
    tokio::task::spawn_blocking(read_table).await?
}

/// Reject a mount at or below the given path using the cached OS inventory.
pub async fn require_unmounted(path: &Path) -> Result<()> {
    if entries(&table().await?)?
        .iter()
        .any(|entry| entry.path.starts_with(path))
    {
        return Err(Error::Invalid(
            "mount directory already contains an OS mount",
        ));
    }
    Ok(())
}

/// Validate the complete OS mount identity against the supplied filesystem type
/// and source. Another mount at or below the path is an error.
pub async fn is_owned_mount(path: &Path, kind: &str, source: &str) -> Result<bool> {
    owned(&table().await?, path, kind.as_bytes(), source.as_bytes())
}

fn owned(table: &[libc::statfs], path: &Path, kind: &[u8], source: &[u8]) -> Result<bool> {
    let entries = entries(table)?;
    let mut found = false;
    for entry in entries {
        if entry.path == path {
            if found || entry.source != source || entry.kind != kind {
                return Err(Error::Invalid(
                    "mount directory belongs to another OS mount",
                ));
            }
            found = true;
        } else if entry.path.starts_with(path) {
            return Err(Error::Invalid("mount directory contains another OS mount"));
        }
    }
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mount_row(source: &[u8], path: &[u8], kind: &[u8]) -> libc::statfs {
        // SAFETY: statfs consists of integers and integer arrays, which permit zero.
        let mut row: libc::statfs = unsafe { std::mem::zeroed() };
        for (field, bytes) in [
            (&mut row.f_mntfromname[..], source),
            (&mut row.f_mntonname[..], path),
            (&mut row.f_fstypename[..], kind),
        ] {
            assert!(bytes.len() < field.len());
            for (destination, byte) in field.iter_mut().zip(bytes) {
                *destination = *byte as libc::c_char;
            }
        }
        row
    }

    #[test]
    fn table_identity_requires_exact_resource_path_and_type() {
        let source = b"weftfs://127.0.0.1:1234/?mount=domain&token=fixture";
        let kind = b"weftfs";
        let path = Path::new("/Volumes/Trove Library");
        let target = path.as_os_str().as_bytes();
        let row = mount_row(source, target, b"weftfs");
        let root = mount_row(b"disk", b"/", b"apfs");
        let sibling = mount_row(b"disk", b"/Volumes/Trove Library sibling", b"apfs");
        let nested = mount_row(b"disk", b"/Volumes/Trove Library/nested", b"apfs");
        assert!(owned(&[row, root, sibling], path, kind, source).unwrap());
        assert!(!owned(&[root, sibling], path, kind, source).unwrap());
        assert!(owned(&[row, row], path, kind, source).is_err());
        assert!(owned(&[nested], path, kind, source).is_err());
        assert!(owned(&[row, nested], path, kind, source).is_err());
        assert!(owned(&[mount_row(source, target, b"apfs")], path, kind, source).is_err());
        for wrong in [
            "weftfs://127.0.0.1:1235/?mount=domain&token=fixture",
            "weftfs://127.0.0.1:1234/?mount=other&token=fixture",
            "weftfs://127.0.0.1:1234/?mount=domain&token=other",
        ] {
            let wrong = mount_row(wrong.as_bytes(), target, b"weftfs");
            assert!(owned(&[wrong], path, kind, source).is_err());
        }
        assert!(!owned(&[row], Path::new("/Volumes/Other Library"), kind, source).unwrap());
        assert!(
            !owned(
                &[row],
                Path::new(r"/Volumes/Trove\040Library"),
                kind,
                source
            )
            .unwrap()
        );
    }

    #[test]
    fn mount_fields_keep_raw_bytes_and_require_a_terminator() {
        for path in [
            r"/Volumes/Trove on 归档\040 (video)".as_bytes(),
            b"/Volumes/Trove \xff",
        ] {
            let rows = [mount_row(b"disk", path, b"apfs")];
            assert!(entries(&rows).unwrap()[0].path.as_os_str().as_bytes() == path);
        }
        let mut malformed = mount_row(b"disk", b"/Volumes/Trove Library", b"apfs");
        malformed.f_fstypename.fill(b'x' as libc::c_char);
        assert!(entries(&[malformed]).is_err());
    }

    #[tokio::test]
    async fn native_mount_inventory_includes_root() {
        assert!(matches!(
            require_unmounted(Path::new("/")).await,
            Err(Error::Invalid(
                "mount directory already contains an OS mount"
            ))
        ));
    }
}
