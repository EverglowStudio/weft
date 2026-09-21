use super::*;
use sea_orm::{ColumnTrait, QueryFilter};

mod attributes;
mod create;
mod incarnation;
mod schema;
mod xattrs;

const UID: u32 = 501;
const GID: u32 = 20;

async fn configured(maximum: u64) -> Fixture {
    let f = Fixture::open(maximum).await;
    f.catalog
        .configure_attributes(&f.config.mount_id, UID, GID)
        .await
        .unwrap();
    f
}

fn create_request(
    f: &Fixture,
    parent: OccurrenceId,
    name: &str,
    file: Option<ItemFile>,
) -> CreateEntry {
    CreateEntry {
        operation_id: id(),
        mount_id: f.config.mount_id.clone(),
        parent,
        name: name.into(),
        kind: if file.is_some() {
            EntryKind::File
        } else {
            EntryKind::Directory
        },
        file,
        attributes: AttributeUpdate::default(),
    }
}

fn empty_file(f: &Fixture) -> ItemFile {
    let path = f.dir.path().join("ordinary-empty.input");
    std::fs::File::create(&path).unwrap().sync_all().unwrap();
    let manifest = f.cas.import_file(path).unwrap();
    assert_eq!(manifest.size, 0);
    ItemFile {
        hash: manifest.hash,
        size: manifest.size,
        media_type: "application/octet-stream".into(),
    }
}

fn set_attrs(f: &Fixture, entry: &Entry, update: AttributeUpdate) -> SetAttributes {
    SetAttributes {
        operation_id: id(),
        mount_id: f.config.mount_id.clone(),
        occurrence_id: entry.occurrence_id,
        native_incarnation: entry.native_incarnation,
        update,
    }
}

fn xattr(f: &Fixture, entry: &Entry, name: &str, value: Vec<u8>, policy: XattrPolicy) -> SetXattr {
    SetXattr {
        operation_id: id(),
        mount_id: f.config.mount_id.clone(),
        occurrence_id: entry.occurrence_id,
        native_incarnation: entry.native_incarnation,
        name: name.into(),
        value,
        policy,
    }
}

async fn attrs(f: &Fixture, entry: &Entry) -> AttributeSnapshot {
    f.catalog
        .attributes(&f.config.mount_id, entry.occurrence_id)
        .await
        .unwrap()
}

async fn reopen(f: Fixture) -> Fixture {
    let Fixture {
        dir,
        url,
        store,
        catalog,
        cas,
        config,
        items,
        edges,
        old,
        new,
    } = f;
    drop(catalog);
    store.close().await.unwrap();
    let store = Store::open(&url).await.unwrap();
    let catalog = CatalogStore::open(&store).await.unwrap();
    catalog
        .configure_attributes(&config.mount_id, UID, GID)
        .await
        .unwrap();
    Fixture {
        dir,
        url,
        store,
        catalog,
        cas,
        config,
        items,
        edges,
        old,
        new,
    }
}

// A real final SQL write fails after earlier graph/native writes. No synthetic
// error or rollback-only shortcut stands in for the public operation's path.
async fn reject_receipt(f: &Fixture, operation: Option<&str>) {
    f.store
        .connection()
        .execute(Table::drop().table(entities::receipt::Entity))
        .await
        .unwrap();
    let mut table =
        Schema::new(sea_orm::DbBackend::Sqlite).create_table_from_entity(entities::receipt::Entity);
    if let Some(operation) = operation {
        table.check(Expr::col(entities::receipt::Column::OperationId).ne(operation));
    }
    f.store.connection().execute(&table).await.unwrap();
}

async fn row_count<E: EntityTrait>(f: &Fixture, _entity: E) -> u64
where
    E::Model: Sync + 'static,
{
    E::find().count(f.store.connection()).await.unwrap()
}
