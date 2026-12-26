//! Verify the entire open object and every table entry in the same pass.
//! Positioned reads never move a shared descriptor's cursor. Additional
//! workers use at most seven extra chunk buffers across concurrent callers.

use super::*;
use crate::files::manifest::{HEADER_SIZE, check_chunk};
use blake3::hazmat::{
    HasherExt, Mode, left_subtree_len, merge_subtrees_non_root, merge_subtrees_root,
};
use std::{os::unix::fs::FileExt, sync::OnceLock, thread};

struct Cursor<'a>(&'a File, u64);

impl Read for Cursor<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let count = self.0.read_at(buffer, self.1)?;
        self.1 += count as u64;
        Ok(count)
    }
}

struct Input<'a> {
    object: &'a File,
    table: &'a File,
    stop: &'a CancellationToken,
}

impl Input<'_> {
    fn read(
        &self,
        start: u64,
        end: u64,
        failure: &OnceLock<FileError>,
    ) -> FileResult<blake3::Hasher> {
        let mut object = Cursor(self.object, start);
        let mut table = Cursor(self.table, HEADER_SIZE + start / CHUNK_SIZE as u64 * 32);
        let mut whole = blake3::Hasher::new();
        whole.set_input_offset(start);
        let mut buf = vec![0; CHUNK_SIZE];
        while object.1 < end {
            if failure.get().is_some() {
                return Err(FileError::Cancelled);
            }
            check_cancelled(self.stop)?;
            buf.truncate((end - object.1).min(CHUNK_SIZE as u64) as usize);
            Io::new(&mut object, IoKind::Content).read_exact(&mut buf)?;
            let mut expected = [0; 32];
            Io::new(&mut table, IoKind::Manifest).read_exact(&mut expected)?;
            check_chunk(&buf, expected)?;
            whole.update(&buf);
            file_io::record(Counter::WholeHashBytes, buf.len() as u64);
        }
        Ok(whole)
    }

    fn parallel(&self, size: u64, lanes: usize) -> FileResult<blake3::Hash> {
        // Only the final span may be short. Use the library's native
        // subtree boundaries so no lane crosses a chunk or a root split.
        let half = lanes / 2;
        let width = left_subtree_len(size) / half as u64;
        debug_assert!(width.is_multiple_of(CHUNK_SIZE as u64));
        let context = file_io::current();
        // A failing lane stops the other readers at their next chunk. Keep
        // the original error independent of join order and caller cancellation.
        let failure = OnceLock::new();
        let read = |i: usize| {
            let start = width * i as u64;
            let end = size.min(start + width);
            context.scope_sync(|| match self.read(start, end, &failure) {
                Ok(hash) => Some(hash.finalize_non_root()),
                Err(error) => {
                    let _ = failure.set(error);
                    None
                }
            })
        };
        let parts = thread::scope(|scope| {
            let mut workers = Vec::with_capacity(lanes - 1);
            for i in 1..lanes {
                if width * i as u64 >= size {
                    break;
                }
                match thread::Builder::new()
                    .name("file-verify".into())
                    .spawn_scoped(scope, move || read(i))
                {
                    Ok(worker) => workers.push(worker),
                    Err(error) => {
                        let _ = failure.set(FileError::Io(error));
                        break;
                    }
                }
            }
            let mut parts = Vec::with_capacity(lanes);
            parts.extend(read(0));
            for worker in workers {
                match worker.join() {
                    Ok(part) => parts.extend(part),
                    Err(_) => {
                        let _ =
                            failure.set(FileError::Io(io::Error::other("file verifier stopped")));
                    }
                }
            }
            parts
        });
        if let Some(error) = failure.into_inner() {
            return Err(error);
        }
        Ok(merge_subtrees_root(
            &join(&parts[..half]),
            &join(&parts[half..]),
            Mode::Hash,
        ))
    }
}

fn join(parts: &[[u8; 32]]) -> [u8; 32] {
    if let [only] = parts {
        return *only;
    }
    let half = parts.len().next_power_of_two() / 2;
    merge_subtrees_non_root(&join(&parts[..half]), &join(&parts[half..]), Mode::Hash)
}

pub(super) fn digest(
    object: &File,
    table: &File,
    size: u64,
    stop: &CancellationToken,
) -> FileResult<blake3::Hash> {
    static EXTRA_WORKERS: Mutex<()> = Mutex::new(());
    let input = Input {
        object,
        table,
        stop,
    };
    if size >= 32 * CHUNK_SIZE as u64
        && let Ok(_permit) = EXTRA_WORKERS.try_lock()
        && let Ok(cores) = thread::available_parallelism()
        && cores.get() >= 2
    {
        let lanes = match cores.get() {
            8.. => 8,
            4.. => 4,
            _ => 2,
        };
        return input.parallel(size, lanes);
    }
    Ok(input.read(0, size, &OnceLock::new())?.finalize())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn positioned_verification_matches_streaming_for_partial_and_full_subtrees() {
        let mut object = tempfile::tempfile().unwrap();
        let mut table = tempfile::tempfile().unwrap();
        let stop = CancellationToken::new();
        for size in [32 * CHUNK_SIZE, 32 * CHUNK_SIZE + 1, 57 * CHUNK_SIZE - 7] {
            object.rewind().unwrap();
            table.rewind().unwrap();
            let mut writer = ManifestWriter::new(&mut table, size as u64).unwrap();
            for start in (0..size).step_by(CHUNK_SIZE) {
                let bytes = vec![(start / CHUNK_SIZE) as u8; (size - start).min(CHUNK_SIZE)];
                object.write_all(&bytes).unwrap();
                writer.update(&mut table, &bytes).unwrap();
            }
            let expected = writer.finish().unwrap();
            let input = Input {
                object: &object,
                table: &table,
                stop: &stop,
            };
            for lanes in [2, 4, 8] {
                let hash = input.parallel(expected.size, lanes).unwrap();
                assert_eq!(hash.to_hex().as_str(), expected.hash);
            }
            assert_eq!(object.stream_position().unwrap(), expected.size);
        }
        let size = object.metadata().unwrap().len();
        table.write_all_at(&[0; 32], HEADER_SIZE + 29 * 32).unwrap();
        let input = Input {
            object: &object,
            table: &table,
            stop: &stop,
        };
        assert!(matches!(
            input.parallel(size, 8),
            Err(FileError::Integrity("chunk hash"))
        ));
        stop.cancel();
        assert!(matches!(input.parallel(size, 8), Err(FileError::Cancelled)));
    }
}
