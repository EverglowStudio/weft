//! Classification and real descriptor checks, not a mounted EAGAIN simulator.
use super::*;
use std::{fs, os::unix::fs::MetadataExt};
use weft_mount_catalog::{CallbackObsoleteReason, FileId};

#[test]
fn only_exact_eagain_and_all_rejected_can_reach_namespace_proof() {
    let reason = CallbackObsoleteReason::DesiredFileChanged;
    assert_eq!(
        joined_step(
            Err(rustix::io::Errno::AGAIN.into()),
            Ok(Disposition::Rejected(reason))
        )
        .unwrap(),
        Disposition::Rejected(reason)
    );
    for called in [
        Ok(()),
        Err(rustix::io::Errno::IO.into()),
        Err(std::io::Error::from(std::io::ErrorKind::WouldBlock).into()),
    ] {
        assert!(joined_step(called, Ok(Disposition::Rejected(reason))).is_err());
    }
    assert!(matches!(
        joined_step(
            Err(rustix::io::Errno::AGAIN.into()),
            Ok(Disposition::Applied)
        ),
        Err(Error::Io(_))
    ));
    assert!(matches!(
        joined_step(Err(rustix::io::Errno::AGAIN.into()), Err(Error::ReplyLost)),
        Err(Error::Cleanup { .. })
    ));
    assert_eq!(
        joined_step(Ok(()), Ok(Disposition::Applied)).unwrap(),
        Disposition::Applied
    );
}

#[test]
fn retained_descriptors_detect_install_and_identity_replacement_but_allow_same_inode_write() {
    let disk = tempfile::tempdir().unwrap();
    fs::write(disk.path().join("temporary"), b"before").unwrap();
    let native = Native::open(
        disk.path(),
        FileId(fs::metadata(disk.path()).unwrap().ino()),
    )
    .unwrap();
    let directory = native.directory(&[]).unwrap();
    let call = Call::Rename {
        source: directory.clone(),
        name: "temporary".into(),
        destination: directory.clone(),
        name_after: "final".into(),
        replace: false,
    };
    let before = call.observe().unwrap();
    fs::write(disk.path().join("temporary"), b"same incarnation, new size").unwrap();
    assert!(same_namespace(&before, &call.observe().unwrap()));
    directory
        .rename("temporary", &directory, "final", false)
        .unwrap();
    assert!(!same_namespace(&before, &call.observe().unwrap()));
    directory
        .create("temporary", EntryKind::File, None)
        .unwrap();
    fs::write(disk.path().join("temporary"), b"before").unwrap();
    assert!(!same_namespace(&before, &call.observe().unwrap()));
}
