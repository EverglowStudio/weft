use super::*;
use crate::files::manifest::HEADER_SIZE;
use std::os::unix::fs::MetadataExt;

const CONTENT: &[u8] = b"original bytes for a duplicate owned stream";

struct Duplicate {
    _root: tempfile::TempDir,
    store: FileStore,
    summary: Manifest,
    object: PathBuf,
    table: PathBuf,
    recovery: PathBuf,
}

impl Duplicate {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let store = FileStore::open(root.path().join("cas")).unwrap();
        let seed = root.path().join("seed");
        fs::write(&seed, CONTENT).unwrap();
        let summary = store.import_file(seed).unwrap();
        Self {
            object: store.ready_path(&summary.hash).unwrap(),
            table: store.manifest_path(&summary.hash).unwrap(),
            recovery: root.path().join("duplicate"),
            _root: root,
            store,
            summary,
        }
    }

    fn seal(&self, fault: Fault) -> FileResult<Manifest> {
        let stop = CancellationToken::new();
        let mut writer = self
            .store
            .create_owned_file(&self.recovery, self.summary.size)?;
        writer.write(CONTENT, &stop)?;
        let mut owned = writer.finish(&stop)?;
        owned.fault = Some(fault);
        let result = self.store.seal_owned_stream_cancellable(owned, &stop);
        assert_eq!(fs::read(&self.recovery).unwrap(), CONTENT);
        assert_eq!(
            fs::read_dir(self.store.root().join("staging"))
                .unwrap()
                .count(),
            0
        );
        assert_eq!(self.store.pin_count(&self.summary.hash).unwrap(), 0);
        result
    }
}

// Change real names at fixed boundaries while the seal holds its writer lock.
#[derive(Clone, Copy)]
pub(super) enum Fault {
    RemoveTable,
    ReplaceCandidate,
    ReplaceTable,
    ReplaceRecovery,
    RaceObject,
    RaceMatchingChunks,
    Cancel,
    Close,
}

impl Fault {
    pub(super) fn before_manifest(self, table: &Path, candidate: &Path) {
        match self {
            Self::RemoveTable => fs::remove_file(table).unwrap(),
            Self::ReplaceCandidate => replace_identical(candidate),
            _ => {}
        }
    }

    pub(super) fn before_object(
        self,
        store: &FileStore,
        owned: &OwnedFile,
        stop: &CancellationToken,
    ) {
        match self {
            Self::RemoveTable | Self::ReplaceCandidate => panic!("invalid table passed comparison"),
            Self::ReplaceTable => {
                replace_identical(&store.manifest_path(&owned.summary.hash).unwrap())
            }
            Self::ReplaceRecovery => replace_identical(&owned.recovery),
            Self::RaceObject | Self::RaceMatchingChunks => {
                let object = store.object_path(&owned.summary.hash).unwrap();
                fs::rename(object.with_extension("winner"), &object).unwrap();
                if matches!(self, Self::RaceMatchingChunks) {
                    // Preserve the expected header but match the wrong object's one chunk.
                    let table = store.manifest_path(&owned.summary.hash).unwrap();
                    let mut bytes = fs::read(&table).unwrap();
                    let digest = blake3::hash(&fs::read(object).unwrap());
                    bytes[HEADER_SIZE as usize..].copy_from_slice(digest.as_bytes());
                    fs::write(table, bytes).unwrap();
                }
            }
            Self::Cancel => {
                stop.cancel();
            }
            Self::Close => {
                owned.lifetime.cancel();
            }
        }
    }
}

fn replace_identical(path: &Path) {
    let copy = path.with_extension("replacement");
    fs::copy(path, &copy).unwrap();
    fs::rename(copy, path).unwrap();
}

#[test]
fn held_manifest_cannot_be_recreated_and_input_identities_cannot_change() {
    let missing = Duplicate::new();
    assert!(missing.seal(Fault::RemoveTable).is_err());
    assert!(!missing.table.exists());
    assert_eq!(fs::read(&missing.object).unwrap(), CONTENT);

    for fault in [
        Fault::ReplaceCandidate,
        Fault::ReplaceTable,
        Fault::ReplaceRecovery,
    ] {
        let cas = Duplicate::new();
        let original = fs::read(&cas.table).unwrap();
        assert!(matches!(
            cas.seal(fault),
            Err(FileError::Integrity("source changed during import"))
        ));
        assert_eq!(fs::read(&cas.table).unwrap(), original);
        assert_eq!(fs::read(&cas.object).unwrap(), CONTENT);
    }
}

#[test]
fn manifest_link_cleanup_cannot_hide_an_in_place_chunk_change() {
    let cas = Duplicate::new();
    let alias = cas.table.with_extension("prior");
    fs::hard_link(&cas.table, &alias).unwrap();
    fs::copy(&cas.table, &cas.recovery).unwrap();
    let mut candidate = ManifestFile::open(&cas.recovery, &cas.summary.hash).unwrap();
    let writer = OpenOptions::new().write(true).open(&alias).unwrap();
    writer.set_modified(std::time::UNIX_EPOCH).unwrap();
    let mut held = File::open(&cas.table).unwrap();
    let mut before = held.metadata().unwrap();

    // Even if length, inode and mtime still match, the page must match too.
    let mut changed = fs::read(&alias).unwrap();
    *changed.last_mut().unwrap() ^= 1;
    fs::write(&alias, &changed).unwrap();
    writer.set_modified(before.modified().unwrap()).unwrap();
    drop(writer);
    fs::remove_file(alias).unwrap();
    assert_eq!(held.metadata().unwrap().nlink(), before.nlink() - 1);
    assert!(matches!(
        recheck_held_manifest(&cas.table, &mut held, &mut before, &mut candidate, None),
        Err(FileError::Integrity("immutable manifest changed"))
    ));
    assert_eq!(fs::read(&cas.table).unwrap(), changed);
    assert_eq!(fs::read(&cas.object).unwrap(), CONTENT);
}

#[test]
fn raced_object_is_reopened_verified_and_never_overwritten() {
    let cas = Duplicate::new();
    fs::remove_file(&cas.object).unwrap();
    let winner = cas.object.with_extension("winner");
    fs::write(&winner, CONTENT).unwrap();
    let inode = fs::metadata(&winner).unwrap().ino();
    assert_eq!(cas.seal(Fault::RaceObject).unwrap(), cas.summary);
    assert_eq!(fs::metadata(&cas.object).unwrap().ino(), inode);
    assert_eq!(cas.store.ready_path(&cas.summary.hash).unwrap(), cas.object);

    for (fault, length, reason) in [
        (Fault::RaceObject, CONTENT.len(), "chunk hash"),
        (
            Fault::RaceObject,
            CONTENT.len() + 1,
            "completed file length",
        ),
        (
            Fault::RaceMatchingChunks,
            CONTENT.len(),
            "whole file hash or length",
        ),
    ] {
        let cas = Duplicate::new();
        let bytes = vec![0; length];
        let winner = cas.object.with_extension("winner");
        fs::write(&winner, &bytes).unwrap();
        let inode = fs::metadata(&winner).unwrap().ino();
        assert!(matches!(cas.seal(fault), Err(FileError::Integrity(why)) if why == reason));
        assert_eq!(fs::metadata(&cas.object).unwrap().ino(), inode);
        assert_eq!(fs::read(&cas.object).unwrap(), bytes);
    }
}

#[test]
fn cancellation_after_table_comparison_retains_recoverable_scratch() {
    for fault in [Fault::Cancel, Fault::Close] {
        let cas = Duplicate::new();
        fs::remove_file(&cas.object).unwrap();
        assert!(matches!(cas.seal(fault), Err(FileError::Cancelled)));
        assert!(!cas.object.exists());
        let reopened = FileStore::open(cas.store.root()).unwrap();
        assert_eq!(reopened.import_file(&cas.recovery).unwrap(), cas.summary);
        assert_eq!(reopened.ready_path(&cas.summary.hash).unwrap(), cas.object);
    }
}
