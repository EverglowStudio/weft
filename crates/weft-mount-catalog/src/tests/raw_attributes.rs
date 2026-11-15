//! Raw attribute contracts through the existing public readers and real SQLite rows.
use super::*;
use crate::entities::{attributes, entry, metadata, native_mount};
use sea_orm::{ColumnTrait, DbBackend, IntoActiveModel, QueryFilter, Statement};

const UID: u32 = u32::MAX - 1;
const GID: u32 = 0;

async fn configure(f: &Fixture) {
    f.catalog
        .configure_attributes(&f.config.mount_id, UID, GID)
        .await
        .unwrap();
}

async fn readers(
    f: &Fixture,
    value: &Entry,
) -> [(&'static str, CatalogResult<AttributeSnapshot>); 3] {
    let mount = &f.config.mount_id;
    let key = (value.occurrence_id, value.native_incarnation);
    [
        ("attributes", f.catalog.attributes(mount, key.0).await),
        (
            "attributes_native",
            f.catalog.attributes_native(mount, key.0, key.1).await,
        ),
        (
            "attributes_native_page",
            f.catalog
                .attributes_native_page(mount, &[key])
                .await
                .map(|mut page| {
                    assert_eq!(page.len(), 1);
                    page.pop().unwrap()
                }),
        ),
    ]
}

async fn assert_snapshot(f: &Fixture, expected: &AttributeSnapshot) {
    for (reader, result) in readers(f, &expected.entry).await {
        assert_eq!(result.unwrap(), *expected, "{reader}");
    }
}

async fn assert_error(f: &Fixture, value: &Entry, expected: CatalogError) {
    for (reader, result) in readers(f, value).await {
        let actual = result.unwrap_err();
        assert_eq!(
            std::mem::discriminant(&actual),
            std::mem::discriminant(&expected),
            "{reader}: expected {expected:?}, got {actual:?}",
        );
    }
}

fn stored(mount: &str, file: FileId) -> attributes::Model {
    attributes::Model {
        mount_id: mount.to_owned(),
        file_id: file.0 as i64,
        mode: 0o6754,
        flags: i64::from(SUPPORTED_ATTRIBUTE_FLAGS),
        access_time_ns: -17,
        modify_time_ns: 19,
        change_time_ns: i64::MIN,
        birth_time_ns: -23,
        added_time_ns: 29,
        backup_time_ns: i64::MAX,
        xattr_count: 0,
        xattr_bytes: 0,
    }
}

#[tokio::test]
async fn raw_attributes_preserve_fixed_defaults_and_every_stored_field() {
    let f = Fixture::open(100).await;
    // Realize before configuration so both directory and file have no attrs row.
    let root = f.path(&[]).await;
    let parent = f.path(&["P1"]).await;
    let file = f.path(&["P1", "alias.bin"]).await;
    configure(&f).await;
    let mount = &f.config.mount_id;
    let initialized = -1_234_567_890_i64;
    native_mount::Entity::update_many()
        .col_expr(native_mount::Column::InitializedNs, Expr::val(initialized))
        .filter(native_mount::Column::MountId.eq(mount))
        .exec(f.store.connection())
        .await
        .unwrap();
    let revision = metadata::Entity::find_by_id(1)
        .one(f.store.connection())
        .await
        .unwrap()
        .unwrap();
    let directory = AttributeSnapshot {
        entry: root.clone(),
        parent_file_id: root.file_id,
        attributes: Attributes {
            mode: 0o755,
            uid: UID,
            gid: GID,
            flags: 0,
            link_count: 1,
            access_time_ns: initialized,
            modify_time_ns: initialized,
            change_time_ns: initialized,
            birth_time_ns: initialized,
            added_time_ns: initialized,
            backup_time_ns: 0,
        },
        revision: revision.revision as u64,
    };
    let mut expected = AttributeSnapshot {
        entry: file.clone(),
        parent_file_id: parent.file_id,
        attributes: Attributes {
            mode: 0o644,
            ..directory.attributes.clone()
        },
        revision: directory.revision,
    };
    for snapshot in [&directory, &expected, &directory, &expected] {
        assert_snapshot(&f, snapshot).await;
    }
    assert_eq!(
        attributes::Entity::find()
            .count(f.store.connection())
            .await
            .unwrap(),
        0
    );

    // A same-file-id row in another real mount must not join into root's defaults.
    let other = MountConfig {
        mount_id: id(),
        ..f.config.clone()
    };
    let other_root = f.catalog.create_mount(&other).await.unwrap();
    assert_eq!(other_root.file_id, root.file_id);
    attributes::Entity::insert(stored(&other.mount_id, root.file_id).into_active_model())
        .exec(f.store.connection())
        .await
        .unwrap();
    let row = stored(mount, file.file_id);
    attributes::Entity::insert(row.clone().into_active_model())
        .exec(f.store.connection())
        .await
        .unwrap();
    let revision = metadata::Entity::find_by_id(1)
        .one(f.store.connection())
        .await
        .unwrap()
        .unwrap();
    expected.revision = revision.revision as u64;
    expected.attributes = Attributes {
        mode: 0o6754,
        uid: UID,
        gid: GID,
        flags: SUPPORTED_ATTRIBUTE_FLAGS,
        link_count: 1,
        access_time_ns: -17,
        modify_time_ns: 19,
        change_time_ns: i64::MIN,
        birth_time_ns: -23,
        added_time_ns: 29,
        backup_time_ns: i64::MAX,
    };
    assert_snapshot(&f, &expected).await;
    assert_snapshot(
        &f,
        &AttributeSnapshot {
            revision: expected.revision,
            ..directory
        },
    )
    .await;
    assert_eq!(
        attributes::Entity::find()
            .count(f.store.connection())
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        attributes::Entity::find_by_id((mount.clone(), file.file_id.0 as i64))
            .one(f.store.connection())
            .await
            .unwrap(),
        Some(row),
    );
    assert_eq!(
        metadata::Entity::find_by_id(1)
            .one(f.store.connection())
            .await
            .unwrap(),
        Some(revision)
    );
    f.close().await;
}

#[tokio::test]
async fn raw_attributes_count_only_exact_visible_nonreserved_links() {
    let f = Fixture::open(100).await;
    let value = f.path(&["P1", "alias.bin"]).await;
    let alias = f.path(&["P2", "Shared", "media.bin"]).await;
    let other = f.path(&["save.tmp"]).await;
    assert_eq!(value.file_id, alias.file_id);
    assert_eq!(value.native_incarnation, alias.native_incarnation);
    assert_ne!(value.file_id, other.file_id);
    assert_ne!(value.native_incarnation, other.native_incarnation);
    configure(&f).await;
    let base = entry::Entity::find_by_id((f.config.mount_id.clone(), value.occurrence_id.0 as i64))
        .one(f.store.connection())
        .await
        .unwrap()
        .unwrap();
    let other_mount = MountConfig {
        mount_id: id(),
        ..f.config.clone()
    };
    f.catalog.create_mount(&other_mount).await.unwrap();
    let mut different_mount = base.clone();
    different_mount.mount_id = other_mount.mount_id;
    let mut different_file = base.clone();
    different_file.file_id = other.file_id.0 as i64;
    let mut different_incarnation = base.clone();
    different_incarnation.native_incarnation = other.native_incarnation as i64;
    let mut reserved = base.clone();
    reserved.reserved = true;
    let mut hidden = base;
    hidden.live_name = None;
    // Isolate the five COUNT predicates with SQLite rows; publication/retired
    // incarnation lifecycle contracts already live in native/incarnation.rs.
    for (offset, mut row) in [
        different_mount,
        different_file,
        different_incarnation,
        reserved,
        hidden,
    ]
    .into_iter()
    .enumerate()
    {
        row.occurrence_id = 10_000 + offset as i64;
        row.entry_id = None;
        row.bound_entry_id = None;
        row.name = format!("raw-count-{offset}");
        row.live_name = row.live_name.map(|_| row.name.clone());
        entry::Entity::insert(row.into_active_model())
            .exec(f.store.connection())
            .await
            .unwrap();
    }
    for value in [&value, &alias] {
        for (reader, result) in readers(&f, value).await {
            let snapshot = result.unwrap();
            assert_eq!(snapshot.entry, *value, "{reader}");
            assert_eq!(snapshot.attributes.link_count, 2, "{reader}");
        }
    }
    f.close().await;
}

#[tokio::test]
async fn raw_attributes_validate_config_before_catalog_metadata() {
    let f = Fixture::open(100).await;
    let root = f.path(&[]).await;
    let saved = metadata::Entity::find_by_id(1)
        .one(f.store.connection())
        .await
        .unwrap()
        .unwrap();
    assert_error(&f, &root, CatalogError::Invalid).await;
    metadata::Entity::delete_by_id(1)
        .exec(f.store.connection())
        .await
        .unwrap();
    // Both rows missing still reports config's Invalid, not metadata's Schema.
    assert_error(&f, &root, CatalogError::Invalid).await;
    metadata::Entity::insert(saved.clone().into_active_model())
        .exec(f.store.connection())
        .await
        .unwrap();
    configure(&f).await;
    let mount = &f.config.mount_id;
    for (column, valid) in [
        (native_mount::Column::Uid, UID),
        (native_mount::Column::Gid, GID),
    ] {
        for invalid in [-1, i64::from(u32::MAX), i64::from(u32::MAX) + 1] {
            native_mount::Entity::update_many()
                .col_expr(column, Expr::val(invalid))
                .filter(native_mount::Column::MountId.eq(mount))
                .exec(f.store.connection())
                .await
                .unwrap();
            assert_error(&f, &root, CatalogError::Schema).await;
        }
        native_mount::Entity::update_many()
            .col_expr(column, Expr::val(i64::from(valid)))
            .filter(native_mount::Column::MountId.eq(mount))
            .exec(f.store.connection())
            .await
            .unwrap();
    }
    let saved = metadata::Entity::find_by_id(1)
        .one(f.store.connection())
        .await
        .unwrap()
        .unwrap();
    let mut old = saved.clone();
    old.schema_version -= 1;
    let mut negative = saved.clone();
    negative.revision = -1;
    for broken in [None, Some(old), Some(negative)] {
        metadata::Entity::delete_by_id(1)
            .exec(f.store.connection())
            .await
            .unwrap();
        if let Some(row) = &broken {
            metadata::Entity::insert(row.clone().into_active_model())
                .exec(f.store.connection())
                .await
                .unwrap();
        }
        assert_error(&f, &root, CatalogError::Schema).await;
        assert_eq!(
            metadata::Entity::find_by_id(1)
                .one(f.store.connection())
                .await
                .unwrap(),
            broken
        );
    }
    metadata::Entity::delete_by_id(1)
        .exec(f.store.connection())
        .await
        .unwrap();
    metadata::Entity::insert(saved.into_active_model())
        .exec(f.store.connection())
        .await
        .unwrap();
    for (_, result) in readers(&f, &root).await {
        result.unwrap();
    }
    assert_eq!(
        attributes::Entity::find()
            .count(f.store.connection())
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        native_mount::Entity::find()
            .count(f.store.connection())
            .await
            .unwrap(),
        1
    );
    f.close().await;
}

#[tokio::test]
async fn raw_attributes_reject_corrupt_rows_without_defaulting_or_reordering_errors() {
    let f = Fixture::open(100).await;
    let root = f.path(&[]).await;
    configure(&f).await;
    let mount = &f.config.mount_id;
    let row = stored(mount, root.file_id);
    attributes::Entity::insert(row.clone().into_active_model())
        .exec(f.store.connection())
        .await
        .unwrap();
    let expected = f
        .catalog
        .attributes(mount, root.occurrence_id)
        .await
        .unwrap();
    use attributes::Column::{Flags, Mode, XattrBytes, XattrCount};
    for (column, invalid, valid) in [
        (Mode, -1, i64::from(row.mode)),
        (Mode, 0o10000, i64::from(row.mode)),
        (Flags, -1, row.flags),
        (Flags, i64::from(u32::MAX) + 1, row.flags),
        (Flags, 0x2, row.flags),
        (XattrCount, -1, 0),
        (XattrCount, MAX_XATTR_NAMES as i64 + 1, 0),
        (XattrBytes, -1, 0),
        (XattrBytes, MAX_XATTR_TOTAL_BYTES as i64 + 1, 0),
    ] {
        attributes::Entity::update_many()
            .col_expr(column, Expr::val(invalid))
            .filter(attributes::Column::MountId.eq(mount))
            .filter(attributes::Column::FileId.eq(row.file_id))
            .exec(f.store.connection())
            .await
            .unwrap();
        assert_error(&f, &root, CatalogError::Schema).await;
        attributes::Entity::update_many()
            .col_expr(column, Expr::val(valid))
            .filter(attributes::Column::MountId.eq(mount))
            .filter(attributes::Column::FileId.eq(row.file_id))
            .exec(f.store.connection())
            .await
            .unwrap();
    }
    // SQLite affinity permits this TEXT in the integer column. Baseline model
    // decoding returns DbErr; an optional LEFT JOIN decoder must not hide it.
    f.store.connection().execute_raw(Statement::from_sql_and_values(
        DbBackend::Sqlite,
        "UPDATE weft_mount_attributes SET mode = 'nonnumeric' WHERE mount_id = ? AND file_id = ?",
        [mount.clone().into(), row.file_id.into()],
    )).await.unwrap();
    // This is the baseline load's exact model decoder, independently of the
    // public reader's query shape.
    assert!(matches!(
        attributes::Entity::find_by_id((mount.clone(), row.file_id))
            .one(f.store.connection())
            .await,
        Err(sea_orm::DbErr::Query(_))
    ));
    for (reader, result) in readers(&f, &root).await {
        assert!(
            matches!(result, Err(CatalogError::Database(_))),
            "{reader}: {result:?}"
        );
    }
    native_mount::Entity::update_many()
        .col_expr(native_mount::Column::Uid, Expr::val(-1_i64))
        .filter(native_mount::Column::MountId.eq(mount))
        .exec(f.store.connection())
        .await
        .unwrap();
    // Config's range validation precedes even attrs' database decode error.
    assert_error(&f, &root, CatalogError::Schema).await;
    native_mount::Entity::update_many()
        .col_expr(native_mount::Column::Uid, Expr::val(i64::from(UID)))
        .filter(native_mount::Column::MountId.eq(mount))
        .exec(f.store.connection())
        .await
        .unwrap();
    attributes::Entity::update_many()
        .col_expr(Mode, Expr::val(row.mode))
        .filter(attributes::Column::MountId.eq(mount))
        .filter(attributes::Column::FileId.eq(row.file_id))
        .exec(f.store.connection())
        .await
        .unwrap();
    assert_snapshot(&f, &expected).await;

    attributes::Entity::update_many()
        .col_expr(Mode, Expr::val(-1))
        .filter(attributes::Column::MountId.eq(mount))
        .filter(attributes::Column::FileId.eq(row.file_id))
        .exec(f.store.connection())
        .await
        .unwrap();
    f.store
        .connection()
        .execute_raw(Statement::from_string(
            DbBackend::Sqlite,
            "UPDATE weft_mount_metadata SET revision = 'nonnumeric' WHERE id = 1",
        ))
        .await
        .unwrap();
    // Attrs' Schema must win before metadata is decoded from the joined row.
    assert_error(&f, &root, CatalogError::Schema).await;
    attributes::Entity::update_many()
        .col_expr(Mode, Expr::val(row.mode))
        .filter(attributes::Column::MountId.eq(mount))
        .filter(attributes::Column::FileId.eq(row.file_id))
        .exec(f.store.connection())
        .await
        .unwrap();
    for (reader, result) in readers(&f, &root).await {
        assert!(
            matches!(result, Err(CatalogError::Database(_))),
            "{reader}: {result:?}"
        );
    }
    metadata::Entity::update_many()
        .col_expr(
            metadata::Column::Revision,
            Expr::val(expected.revision as i64),
        )
        .filter(metadata::Column::Id.eq(1))
        .exec(f.store.connection())
        .await
        .unwrap();
    assert_snapshot(&f, &expected).await;
    assert_eq!(
        attributes::Entity::find_by_id((mount.clone(), row.file_id))
            .one(f.store.connection())
            .await
            .unwrap(),
        Some(row),
    );
    f.close().await;
}
