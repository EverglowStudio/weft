use super::*;
use std::os::unix::fs::PermissionsExt;

#[test]
fn cancellation_at_chunk_and_final_scan_boundaries_leaves_no_completed_header() {
    for cancel_after in [
        super::super::CHUNK_SIZE as u64,
        (super::super::CHUNK_SIZE * 2 + 13) as u64,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let object_path = dir.path().join("object");
        let bytes = vec![41; super::super::CHUNK_SIZE * 2 + 13];
        fs::write(&object_path, &bytes).unwrap();
        let mut object = File::open(&object_path).unwrap();
        let before = object.metadata().unwrap();
        let expected = Manifest {
            hash: blake3::hash(&bytes).to_hex().to_string(),
            size: bytes.len() as u64,
        };
        let mut candidate = tempfile::NamedTempFile::new_in(dir.path()).unwrap();
        let candidate_path = candidate.path().to_owned();
        let cancel = CancellationToken::new();
        let mut scanned = 0;
        let result = write_manifest_with_progress(
            &mut object,
            candidate.as_file_mut(),
            &expected,
            &cancel,
            |done, total| {
                assert_eq!(total, expected.size);
                scanned = done;
                if done >= cancel_after {
                    cancel.cancel();
                }
            },
        );
        assert!(matches!(result, Err(FileError::Cancelled)));
        assert_eq!(scanned, cancel_after);
        let encoded = fs::read(&candidate_path).unwrap();
        assert_eq!(&encoded[..88], &[0; 88]);
        assert!(same_input(&before, &object.metadata().unwrap()).unwrap());
        assert_eq!(fs::read(&object_path).unwrap(), bytes);
        assert!(candidate_path.exists());
        drop(candidate);
        assert!(!candidate_path.exists());
        assert!(object.metadata().is_ok());
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }
}

#[test]
fn changed_source_stat_after_last_chunk_rejects_before_header_completion() {
    let dir = tempfile::tempdir().unwrap();
    let object_path = dir.path().join("object");
    let bytes = vec![11; super::super::CHUNK_SIZE + 1];
    fs::write(&object_path, &bytes).unwrap();
    let mut object = File::open(&object_path).unwrap();
    let before = object.metadata().unwrap();
    let expected = Manifest {
        hash: blake3::hash(&bytes).to_hex().to_string(),
        size: bytes.len() as u64,
    };
    let mut candidate = tempfile::NamedTempFile::new_in(dir.path()).unwrap();
    let result = write_manifest_with_progress(
        &mut object,
        candidate.as_file_mut(),
        &expected,
        &CancellationToken::new(),
        |done, total| {
            if done == total {
                // Simulate an excluded writer without relying on timestamp resolution or sleeps.
                fs::set_permissions(
                    &object_path,
                    fs::Permissions::from_mode(before.mode() ^ 0o100),
                )
                .unwrap();
            }
        },
    );
    assert!(matches!(
        result,
        Err(FileError::Integrity(
            "object changed during manifest generation"
        ))
    ));
    assert_eq!(&fs::read(candidate.path()).unwrap()[..88], &[0; 88]);
    assert_eq!(fs::read(&object_path).unwrap(), bytes);
}
