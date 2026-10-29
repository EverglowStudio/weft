use super::*;
use std::{fs as disk, os::unix::fs::MetadataExt};

fn root(path: &Path) -> Native {
    Native::open(path, FileId(disk::metadata(path).unwrap().ino())).unwrap()
}

#[test]
fn real_directory_calls_keep_identity_and_never_overwrite_an_absent_precondition() {
    let temporary = tempfile::tempdir().unwrap();
    let native = root(temporary.path());
    let top = native.directory(&[]).unwrap();
    top.create("destination", EntryKind::Directory, None)
        .unwrap();
    let folder = top.observe("destination").unwrap().unwrap();
    let destination = native
        .directory(&[Component {
            name: "destination".into(),
            file_id: folder.file_id,
        }])
        .unwrap();
    top.create("source", EntryKind::File, None).unwrap();
    let before = top.observe("source").unwrap().unwrap();
    top.rename("source", &destination, "final", false).unwrap();
    assert!(top.observe("source").unwrap().is_none());
    assert_eq!(destination.observe("final").unwrap(), Some(before.clone()));
    top.create("other", EntryKind::File, None).unwrap();
    let other = top.observe("other").unwrap().unwrap();
    assert!(top.rename("other", &destination, "final", false).is_err());
    assert_eq!(top.observe("other").unwrap(), Some(other));
    assert_eq!(destination.observe("final").unwrap(), Some(before));
    destination.remove("final", EntryKind::File).unwrap();
    top.remove("destination", EntryKind::Directory).unwrap();
    assert!(top.observe("destination").unwrap().is_none());
}

#[test]
fn cycle_links_are_observed_without_following_them_or_expanding_their_target() {
    let temporary = tempfile::tempdir().unwrap();
    let native = root(temporary.path());
    let top = native.directory(&[]).unwrap();
    top.create("cycle", EntryKind::CycleLink, Some("."))
        .unwrap();
    let before = top.observe("cycle").unwrap().unwrap();
    assert_eq!(before.kind, EntryKind::CycleLink);
    assert_eq!(before.link_target.as_deref(), Some("."));
    assert!(
        native
            .directory(&[Component {
                name: "cycle".into(),
                file_id: before.file_id,
            }])
            .is_err()
    );
    top.rename("cycle", &top, "renamed", false).unwrap();
    assert_eq!(top.observe("renamed").unwrap(), Some(before));
    top.remove("renamed", EntryKind::CycleLink).unwrap();
    assert!(top.observe("renamed").unwrap().is_none());
}

#[test]
fn ancestry_identity_and_component_validation_precede_mutation() {
    let temporary = tempfile::tempdir().unwrap();
    let native = root(temporary.path());
    let top = native.directory(&[]).unwrap();
    top.create("folder", EntryKind::Directory, None).unwrap();
    let folder = top.observe("folder").unwrap().unwrap();
    let wrong = FileId(folder.file_id.0.checked_add(1).unwrap());
    assert!(matches!(
        native.directory(&[Component {
            name: "folder".into(),
            file_id: wrong,
        }]),
        Err(Error::ReconciliationRequired)
    ));
    for component in ["", ".", "..", "folder/escape", "bad\0name"] {
        assert!(matches!(
            top.create(component, EntryKind::File, None),
            Err(Error::Invalid(_))
        ));
    }
    assert!(matches!(
        top.create("bad-link", EntryKind::CycleLink, Some("/outside")),
        Err(Error::Invalid(_))
    ));
    assert!(top.observe("bad-link").unwrap().is_none());
    assert_eq!(disk::read_dir(temporary.path()).unwrap().count(), 1);
}

#[test]
fn real_reproject_changes_inode_and_keeps_old_directory_and_file_descriptors() {
    use std::io::{Read, Seek, SeekFrom};
    use weft_mount_catalog::{TemporarySlot, temporary_name};

    let temporary = tempfile::tempdir().unwrap();
    let native = root(temporary.path());
    let top = native.directory(&[]).unwrap();
    top.create("back", EntryKind::CycleLink, Some("../.."))
        .unwrap();
    let first = top.observe("back").unwrap().unwrap();
    let operation = uuid::Uuid::new_v4().to_string();
    let new = temporary_name(&operation, TemporarySlot::New).unwrap();
    let old = temporary_name(&operation, TemporarySlot::Old).unwrap();
    top.create(&new, EntryKind::Directory, None).unwrap();
    let new_directory = top.observe(&new).unwrap().unwrap();
    assert_ne!(first.file_id, new_directory.file_id);
    top.rename("back", &top, &old, false).unwrap();
    top.rename(&new, &top, "back", false).unwrap();
    top.remove(&old, EntryKind::CycleLink).unwrap();
    assert_eq!(
        top.observe("back").unwrap().unwrap().file_id,
        new_directory.file_id
    );

    let opened = native
        .directory(&[Component {
            name: "back".into(),
            file_id: new_directory.file_id,
        }])
        .unwrap();
    opened.create("child", EntryKind::Directory, None).unwrap();
    let child = opened.observe("child").unwrap().unwrap();
    let nested = native
        .directory(&[
            Component {
                name: "back".into(),
                file_id: new_directory.file_id,
            },
            Component {
                name: "child".into(),
                file_id: child.file_id,
            },
        ])
        .unwrap();
    let path = temporary.path().join("back/child/file");
    disk::write(&path, b"immutable old fd bytes").unwrap();
    let mut old_file = disk::File::open(&path).unwrap();
    disk::hard_link(&path, temporary.path().join("other-alias")).unwrap();
    let file_inode = old_file.metadata().unwrap().ino();
    assert_eq!(
        disk::read_dir(temporary.path().join("back"))
            .unwrap()
            .count(),
        1
    );

    let operation = uuid::Uuid::new_v4().to_string();
    let new = temporary_name(&operation, TemporarySlot::New).unwrap();
    let old = temporary_name(&operation, TemporarySlot::Old).unwrap();
    top.create(&new, EntryKind::CycleLink, Some(".")).unwrap();
    let link = top.observe(&new).unwrap().unwrap();
    assert_ne!(link.file_id, new_directory.file_id);
    top.rename("back", &top, &old, false).unwrap();
    top.rename(&new, &top, "back", false).unwrap();
    assert_eq!(
        top.observe("back").unwrap().unwrap().link_target.as_deref(),
        Some(".")
    );
    assert!(
        native
            .directory(&[Component {
                name: "back".into(),
                file_id: link.file_id
            }])
            .is_err()
    );
    assert_eq!(
        opened.file.metadata().unwrap().ino(),
        new_directory.file_id.0
    );
    assert!(opened.file.metadata().unwrap().is_dir());
    assert!(top.remove(&old, EntryKind::Directory).is_err());
    assert!(opened.observe("child").unwrap().is_some());
    nested.remove("file", EntryKind::File).unwrap();
    opened.remove("child", EntryKind::Directory).unwrap();
    top.remove(&old, EntryKind::Directory).unwrap();
    assert!(top.observe(&old).unwrap().is_none());
    assert!(opened.file.metadata().unwrap().is_dir());
    assert_eq!(old_file.metadata().unwrap().ino(), file_inode);
    old_file.seek(SeekFrom::Start(0)).unwrap();
    let mut bytes = Vec::new();
    old_file.read_to_end(&mut bytes).unwrap();
    assert_eq!(bytes, b"immutable old fd bytes");
    assert_eq!(
        disk::read(temporary.path().join("other-alias")).unwrap(),
        bytes
    );

    // A target-only change also creates a new symlink; rename cannot change it.
    let operation = uuid::Uuid::new_v4().to_string();
    let new = temporary_name(&operation, TemporarySlot::New).unwrap();
    let old = temporary_name(&operation, TemporarySlot::Old).unwrap();
    top.create(&new, EntryKind::CycleLink, Some("..")).unwrap();
    let changed = top.observe(&new).unwrap().unwrap();
    assert_ne!(changed.file_id, link.file_id);
    top.rename("back", &top, &old, false).unwrap();
    top.rename(&new, &top, "back", false).unwrap();
    assert_eq!(
        top.observe("back").unwrap().unwrap().link_target.as_deref(),
        Some("..")
    );
    assert_eq!(
        top.observe(&old).unwrap().unwrap().link_target.as_deref(),
        Some(".")
    );
    top.remove(&old, EntryKind::CycleLink).unwrap();
}

#[test]
fn reproject_before_install_reverts_real_namespace_without_changing_identity() {
    use weft_mount_catalog::{TemporarySlot, temporary_name};
    let temporary = tempfile::tempdir().unwrap();
    let top = root(temporary.path()).directory(&[]).unwrap();
    top.create("source", EntryKind::Directory, None).unwrap();
    let source = top.observe("source").unwrap().unwrap();
    let operation = uuid::Uuid::new_v4().to_string();
    let new = temporary_name(&operation, TemporarySlot::New).unwrap();
    let old = temporary_name(&operation, TemporarySlot::Old).unwrap();
    top.create(&new, EntryKind::CycleLink, Some(".")).unwrap();
    top.rename("source", &top, &old, false).unwrap();
    // Unknown destination is never overwritten, even after old was parked.
    top.create("source", EntryKind::File, None).unwrap();
    assert!(top.rename(&new, &top, "source", false).is_err());
    assert!(top.rename(&old, &top, "source", false).is_err());
    assert_eq!(top.observe(&old).unwrap().unwrap().file_id, source.file_id);
    top.remove("source", EntryKind::File).unwrap();
    top.rename(&old, &top, "source", false).unwrap();
    top.remove(&new, EntryKind::CycleLink).unwrap();
    assert_eq!(top.observe("source").unwrap(), Some(source));
    assert!(top.observe(&new).unwrap().is_none());
    assert!(top.observe(&old).unwrap().is_none());
}

#[test]
fn same_inode_alias_requires_actual_unlink_instead_of_rename_noop() {
    let temporary = tempfile::tempdir().unwrap();
    disk::write(temporary.path().join("temporary"), b"shared bytes").unwrap();
    disk::hard_link(
        temporary.path().join("temporary"),
        temporary.path().join("final"),
    )
    .unwrap();
    let top = root(temporary.path()).directory(&[]).unwrap();
    let before = top.observe("temporary").unwrap().unwrap();
    top.rename("temporary", &top, "final", true).unwrap();
    assert_eq!(top.observe("temporary").unwrap(), Some(before.clone()));
    assert_eq!(top.observe("final").unwrap(), Some(before.clone()));
    top.remove("temporary", EntryKind::File).unwrap();
    assert!(top.observe("temporary").unwrap().is_none());
    assert_eq!(top.observe("final").unwrap(), Some(before));
    assert_eq!(
        disk::read(temporary.path().join("final")).unwrap(),
        b"shared bytes"
    );
}

#[test]
fn generation_link_uses_real_single_rename_over_and_keeps_old_directory_fd() {
    use std::io::Read;
    let temporary = tempfile::tempdir().unwrap();
    let native = root(temporary.path());
    let top = native.directory(&[]).unwrap();
    let g0 = format!(".weft-publish-generation-{}", uuid::Uuid::new_v4());
    let g1 = format!(".weft-publish-generation-{}", uuid::Uuid::new_v4());
    top.create(&g0, EntryKind::Directory, None).unwrap();
    top.create(&g1, EntryKind::Directory, None).unwrap();
    std::fs::write(temporary.path().join(&g0).join("old"), b"old bytes").unwrap();
    std::fs::write(temporary.path().join(&g1).join("new"), b"new bytes").unwrap();
    top.create("current", EntryKind::GenerationLink, Some(&g0))
        .unwrap();
    let mut held = std::fs::File::open(temporary.path().join("current/old")).unwrap();
    let old_directory = std::fs::File::open(temporary.path().join("current")).unwrap();
    let old = top.observe("current").unwrap().unwrap();
    assert!(
        top.create("escape", EntryKind::GenerationLink, Some("../elsewhere"))
            .is_err()
    );
    assert!(
        top.create(
            "missing",
            EntryKind::GenerationLink,
            Some(&format!(
                ".weft-publish-generation-{}",
                uuid::Uuid::new_v4()
            ))
        )
        .is_err()
    );
    top.create("pending", EntryKind::GenerationLink, Some(&g1))
        .unwrap();
    top.rename("pending", &top, "current", true).unwrap();
    assert_ne!(
        top.observe("current").unwrap().unwrap().file_id,
        old.file_id
    );
    assert_eq!(
        top.observe("current")
            .unwrap()
            .unwrap()
            .link_target
            .as_deref(),
        Some(g1.as_str())
    );
    assert_eq!(
        std::fs::read(temporary.path().join("current/new")).unwrap(),
        b"new bytes"
    );
    let mut bytes = Vec::new();
    held.read_to_end(&mut bytes).unwrap();
    assert_eq!(bytes, b"old bytes");
    assert!(old_directory.metadata().unwrap().is_dir());
    assert!(top.observe("pending").unwrap().is_none());
}
