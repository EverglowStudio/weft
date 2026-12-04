use super::*;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::sync::atomic::{AtomicBool, Ordering};
use weft_core::files::{FileError, Manifest};

fn fixture() -> (tempfile::TempDir, Scratch, FileStore, Manifest) {
    let root = tempfile::tempdir().unwrap();
    let store = FileStore::open(root.path().join("cas")).unwrap();
    let input = root.path().join("source");
    fs::write(&input, b"same CAS source, retained after scratch copy\n").unwrap();
    let manifest = store.import_file(&input).unwrap();
    let scratch = Scratch::open(
        &root.path().join("scratch"),
        &root.path().join("cas"),
        ToolPaths {
            ffmpeg: None,
            ffprobe: None,
            vips: None,
            vipsheader: None,
            ..Default::default()
        },
    )
    .unwrap();
    let independent = FileStore::open(root.path().join("cas")).unwrap();
    (root, scratch, independent, manifest)
}

#[test]
#[ignore = "central queue: real temporary CAS and scratch lifecycle"]
fn copy_completion_keeps_cas_busy_until_worker_cleanup() {
    let (_root, scratch, store, manifest) = fixture();
    assert!(matches!(
        store.try_release_exact(&manifest),
        Err(FileError::Busy)
    ));
    let partial = scratch.root.join(format!("{}.partial", "a".repeat(64)));
    fs::create_dir(&partial).unwrap();
    let input = partial.join("input");
    let source = CasSource {
        hash: manifest.hash.clone(),
        size: manifest.size,
        version: manifest.hash.clone(),
    };
    scratch
        .copy_source(
            &source,
            &input,
            &Stop::standalone(std::time::Duration::from_secs(10)),
        )
        .unwrap();
    let copied = fs::read(&input).unwrap();
    assert_eq!(copied, b"same CAS source, retained after scratch copy\n");
    assert_eq!(blake3::hash(&copied).to_hex().as_str(), manifest.hash);
    // copy_source's reader has already closed; the actual Scratch worker still owns use.
    assert!(matches!(
        store.try_release_exact(&manifest),
        Err(FileError::Busy)
    ));
    scratch.clear_and_unlock().unwrap();
    assert!(!partial.exists());
    assert!(matches!(scratch.file_use(), Err(Error::Closed)));
    drop(store.try_release_exact(&manifest).unwrap());
    // No deletion was performed. Re-open and verify the original exact bytes.
    let mut reader = store.open_reader(&manifest.hash).unwrap();
    assert_eq!(
        reader.read_at(0, manifest.size).unwrap().as_ref(),
        copied.as_slice()
    );
    assert!(
        reader
            .read_at(manifest.size, manifest.size)
            .unwrap()
            .is_empty()
    );
}

#[test]
#[ignore = "central queue: actual scratch failure must retain same-CAS use"]
fn cleanup_failure_keeps_guard_until_successful_cleanup() {
    let (_root, scratch, store, manifest) = fixture();
    let unexpected = scratch.root.join("unexpected-owned-fixture");
    fs::write(&unexpected, b"must not be swept").unwrap();
    assert!(scratch.clear_and_unlock().is_err());
    assert_eq!(fs::read(&unexpected).unwrap(), b"must not be swept");
    assert!(matches!(
        store.try_release_exact(&manifest),
        Err(FileError::Busy)
    ));
    fs::remove_file(unexpected).unwrap();
    scratch.clear_and_unlock().unwrap();
    scratch.clear_and_unlock().unwrap();
    drop(store.try_release_exact(&manifest).unwrap());
    assert_eq!(store.manifest(&manifest.hash).unwrap(), manifest);
}

fn write_tool_script(path: &Path, body: &str) {
    fs::write(path, format!("#!/bin/sh\n{body}\n")).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
}

#[test]
fn verify_tools_pre_catches_modified_tool_binary_after_seed() {
    let root = tempfile::tempdir().unwrap();
    let _store = FileStore::open(root.path().join("cas")).unwrap();
    let ffmpeg = root.path().join("ffmpeg");
    let ffprobe = root.path().join("ffprobe");
    write_tool_script(&ffmpeg, "echo 'ffmpeg version 7.1'");
    write_tool_script(&ffprobe, "echo 'ffprobe version 7.1'");
    let tools = ToolPaths {
        ffmpeg: Some(ffmpeg),
        ffprobe: Some(ffprobe.clone()),
        vips: None,
        vipsheader: None,
        ..Default::default()
    };
    let scratch = Scratch::open(
        &root.path().join("scratch"),
        &root.path().join("cas"),
        tools,
    )
    .unwrap();
    let stop = Stop::standalone(std::time::Duration::from_secs(10));
    let verified = process::inspect_tools_verified(&scratch.tools, &stop).unwrap();
    let expected = verified.identities.video.clone().unwrap();
    scratch.seed_verified_tools(verified);

    let mut handle = OpenOptions::new().append(true).open(&ffprobe).unwrap();
    handle.write_all(b"\n# mutated executable\n").unwrap();
    drop(handle);

    let error = scratch.verify_tools_pre(&expected, &stop).unwrap_err();
    assert!(matches!(error, Error::Changed), "{error:?}");
    scratch.clear_and_unlock().unwrap();
}

#[test]
fn verify_tools_post_catches_unchanged_wrapper_version_output_change() {
    let root = tempfile::tempdir().unwrap();
    let _store = FileStore::open(root.path().join("cas")).unwrap();
    let sidecar = root.path().join("build-detail");
    fs::write(&sidecar, b"configuration: --baseline\n").unwrap();
    let ffmpeg = root.path().join("ffmpeg");
    let ffprobe = root.path().join("ffprobe");
    write_tool_script(&ffmpeg, "echo 'ffmpeg version 7.1'");
    write_tool_script(
        &ffprobe,
        &format!(
            "echo 'ffprobe version 7.1'\ncat '{}'",
            sidecar.to_str().unwrap()
        ),
    );
    let tools = ToolPaths {
        ffmpeg: Some(ffmpeg),
        ffprobe: Some(ffprobe),
        vips: None,
        vipsheader: None,
        ..Default::default()
    };
    let scratch = Scratch::open(
        &root.path().join("scratch"),
        &root.path().join("cas"),
        tools,
    )
    .unwrap();
    let stop = Stop::standalone(std::time::Duration::from_secs(10));
    let verified = process::inspect_tools_verified(&scratch.tools, &stop).unwrap();
    let expected = verified.identities.video.clone().unwrap();
    scratch.seed_verified_tools(verified);

    scratch.verify_tools_pre(&expected, &stop).unwrap();
    fs::write(&sidecar, b"configuration: --alternate-build\n").unwrap();

    let verified = process::inspect_tools_verified(&scratch.tools, &stop).unwrap();
    fs::write(&sidecar, b"configuration: --baseline\n").unwrap();
    let changed_version = verified.identities.video.clone().unwrap();
    scratch.seed_verified_tools(verified);
    assert!(matches!(
        scratch.verify_tools_pre(&changed_version, &stop),
        Err(Error::Changed)
    ));

    fs::write(&sidecar, b"configuration: --alternate-build\n").unwrap();
    let post_error = scratch.verify_tools_post(&expected, &stop).unwrap_err();
    assert!(matches!(post_error, Error::Changed), "{post_error:?}");
    let second_pre_error = scratch.verify_tools_pre(&expected, &stop).unwrap_err();
    assert!(
        matches!(second_pre_error, Error::Changed),
        "{second_pre_error:?}"
    );
    scratch.clear_and_unlock().unwrap();
}

#[test]
fn live_tree_bytes_tolerates_vanishing_entries_and_enforces_root_and_types() {
    let root = tempfile::tempdir().unwrap();
    let work = root.path().join("work");
    fs::create_dir(&work).unwrap();
    let stable = work.join("input");
    fs::write(&stable, b"0123456789").unwrap();

    let stop_churn = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let churn = scope.spawn(|| {
            let mut iter = 0_u64;
            while !stop_churn.load(Ordering::Acquire) {
                let pid = work.join("probe.pid");
                let _ = fs::write(&pid, format!("ffprobe {iter}\n"));
                let _ = fs::remove_file(&pid);
                let subdir = work.join("tmp_sub");
                let _ = fs::create_dir(&subdir);
                let nested = subdir.join("chunk.tmp");
                let _ = fs::write(&nested, b"abcdef");
                let _ = fs::remove_dir_all(&subdir);
                iter = iter.wrapping_add(1);
            }
        });
        for _ in 0..400 {
            let bytes = live_tree_bytes(&work, 32).unwrap();
            assert!(
                bytes >= 10,
                "expected at least stable file bytes, got {bytes}"
            );
        }
        stop_churn.store(true, Ordering::Release);
        churn.join().unwrap();
    });

    let missing = root.path().join("does-not-exist");
    let missing_err = live_tree_bytes(&missing, 32).unwrap_err();
    assert!(
        matches!(missing_err, Error::Io(ref io) if io.kind() == std::io::ErrorKind::NotFound),
        "missing root must still fail with NotFound, got {missing_err:?}"
    );

    let link = work.join("evil");
    symlink(&stable, &link).unwrap();
    let link_err = live_tree_bytes(&work, 32).unwrap_err();
    assert!(
        matches!(link_err, Error::Invalid("nonregular scratch entry")),
        "symlink must still be rejected, got {link_err:?}"
    );
    fs::remove_file(&link).unwrap();

    let root_link = root.path().join("work-link");
    symlink(&work, &root_link).unwrap();
    assert!(matches!(
        live_tree_bytes(&root_link, 32),
        Err(Error::Invalid(_))
    ));
    assert!(matches!(live_tree_bytes(&work, 0), Err(Error::Capacity)));
}
