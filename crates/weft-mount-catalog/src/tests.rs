use super::*;
use sea_orm::{
    ConnectionTrait, EntityTrait, PaginatorTrait, Schema,
    sea_query::{Expr, ExprTrait, Table},
};
use std::{collections::BTreeMap, path::PathBuf, time::Duration};
use tempfile::TempDir;
use weft_core::files::FileStore;
use weft_storage::{Store, items::*};

mod derived;
mod directory;
mod generation;
mod native;
mod publication;
mod raw_attributes;
mod read_snapshot;
mod revision;
mod staging;
mod transactions;

const WAIT: Duration = Duration::from_secs(15);
const OLD: &[u8] = b"original immutable file bytes";
const NEW: &[u8] = b"replacement: a different immutable file with a different length";

fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}
fn reference(id: &str) -> ItemRef {
    ItemRef::Id(id.to_owned())
}
fn temp(id: &str) -> ItemRef {
    ItemRef::Temp(id.to_owned())
}
fn create(name: &str, kind: ItemContentKind, file: Option<ItemFile>) -> ItemMutation {
    ItemMutation::Create {
        types: vec![
            match kind {
                ItemContentKind::Metadata => weft_storage::items::DIRECTORY_TYPE,
                ItemContentKind::Text => "weft:document",
                ItemContentKind::Structured => "weft:message",
                ItemContentKind::File => "weft:file",
            }
            .into(),
        ],
        temp_id: name.into(),
        kind,
        title: name.into(),
        properties: BTreeMap::new(),
        file,
    }
}
fn link(name: &str, parent: ItemRef, child: ItemRef, display: &str) -> ItemMutation {
    ItemMutation::Link {
        relation: weft_storage::items::DIRECTORY_RELATION.into(),
        types: vec![],
        temp_id: name.into(),
        parent,
        child,
        name: display.into(),
        properties: BTreeMap::new(),
        order: ItemOrderTarget::End,
    }
}

struct Fixture {
    dir: TempDir,
    url: String,
    store: Store,
    catalog: CatalogStore,
    cas: FileStore,
    config: MountConfig,
    items: BTreeMap<String, String>,
    edges: BTreeMap<String, String>,
    old: ItemFile,
    new: ItemFile,
}

impl Fixture {
    async fn open(maximum: u64) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("catalog.sqlite").display());
        let store = Store::open(&url).await.unwrap();
        let catalog = CatalogStore::initialize(&store).await.unwrap();
        let cas = FileStore::open(dir.path().join("cas")).unwrap();
        let import = |name: &str, bytes: &[u8]| {
            let path = dir.path().join(name);
            std::fs::write(&path, bytes).unwrap();
            let value = cas.import_file(path).unwrap();
            ItemFile {
                hash: value.hash,
                size: value.size,
                media_type: "application/octet-stream".into(),
            }
        };
        let old = import("old.input", OLD);
        let new = import("new.input", NEW);
        let space = ItemSpaceKey {
            app_id: "catalog-contract".into(),
            workspace_id: id(),
        };
        let result = store
            .item_mutate(
                &space,
                &id(),
                None,
                &[
                    create("root", ItemContentKind::Metadata, None),
                    create("p1", ItemContentKind::Metadata, None),
                    create("p2", ItemContentKind::Metadata, None),
                    create("shared", ItemContentKind::Metadata, None),
                    create("old", ItemContentKind::File, Some(old.clone())),
                    create("new", ItemContentKind::File, Some(new.clone())),
                    link("p1", temp("root"), temp("p1"), "P1"),
                    link("p2", temp("root"), temp("p2"), "P2"),
                    link("shared1", temp("p1"), temp("shared"), "Shared"),
                    link("shared2", temp("p2"), temp("shared"), "Shared"),
                    link("media", temp("shared"), temp("old"), "media.bin"),
                    link("alias", temp("p1"), temp("old"), "alias.bin"),
                    link("cycle", temp("shared"), temp("root"), "loop"),
                    link("self", temp("shared"), temp("shared"), "self"),
                    link("temporary", temp("root"), temp("new"), "save.tmp"),
                ],
            )
            .await
            .unwrap();
        let config = MountConfig {
            mount_id: id(),
            space,
            root_item_id: result.created_items["root"].clone(),
            max_realized_entries: maximum,
        };
        catalog.create_mount(&config).await.unwrap();
        Self {
            dir,
            url,
            store,
            catalog,
            cas,
            config,
            items: result.created_items,
            edges: result.created_edges,
            old,
            new,
        }
    }

    async fn path(&self, names: &[&str]) -> Entry {
        let mut value = self
            .catalog
            .get(&self.config.mount_id, OccurrenceId::ROOT)
            .await
            .unwrap();
        for name in names {
            value = self
                .catalog
                .lookup(&self.config.mount_id, value.occurrence_id, name)
                .await
                .unwrap();
        }
        value
    }

    async fn mutate(&self, operations: &[ItemMutation]) -> ItemMutationResult {
        self.store
            .item_mutate(&self.config.space, &id(), None, operations)
            .await
            .unwrap()
    }

    async fn cursor(&self) -> CatalogCursor {
        let state = self.store.item_state(&self.config.space).await.unwrap();
        CatalogCursor {
            epoch: state.epoch,
            through: state.change_head,
        }
    }

    async fn plan(&self, change: PublicationChange) -> PublicationIntent {
        PublicationIntent {
            operation_id: id(),
            mount_id: self.config.mount_id.clone(),
            cursor: self.cursor().await,
            change,
        }
    }

    fn commit(&self) -> FileCommit {
        FileCommit {
            space: self.config.space.clone(),
            operation_id: id(),
            canonical_item_id: self.items["old"].clone(),
            expected_file: self.old.clone(),
            new_file: self.new.clone(),
            dirty_session_id: id(),
            durable_revision: 1,
        }
    }

    async fn set_file(&self, tx: &sea_orm::DatabaseTransaction, request: &FileCommit) {
        self.store
            .item_mutate_in_transaction(
                tx,
                &request.space,
                &request.operation_id,
                None,
                &[ItemMutation::SetFile {
                    item: reference(&request.canonical_item_id),
                    file: request.new_file.clone(),
                }],
            )
            .await
            .unwrap();
        let (fact, _) = self
            .store
            .item_record_file_fact_in_transaction(
                tx,
                &request.space,
                &request.canonical_item_id,
                &LocalFileFact {
                    hash: request.new_file.hash.clone(),
                    size: request.new_file.size,
                    status: LocalFileStatus::Ready,
                    verified_bytes: request.new_file.size,
                },
                false,
            )
            .await
            .unwrap();
        assert_eq!(fact.unwrap().status, LocalFileStatus::Ready);
    }

    async fn close(self) {
        assert_eq!(self.cas.pin_count(&self.old.hash).unwrap(), 0);
        assert_eq!(self.cas.pin_count(&self.new.hash).unwrap(), 0);
        drop(self.catalog);
        self.store.close().await.unwrap();
    }

    fn dirty(&self) -> PathBuf {
        let path = self.dir.path().join("independent-dirty");
        std::fs::write(&path, b"accepted local write, not a download cache").unwrap();
        std::fs::File::open(&path).unwrap().sync_all().unwrap();
        path
    }
}

#[tokio::test]
async fn strict_schema_open_rejects_missing_old_partial_and_wrong_indexes() {
    tokio::time::timeout(WAIT, async {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("db").display());
        let store = Store::open(&url).await.unwrap();
        assert!(matches!(
            CatalogStore::open(&store).await,
            Err(CatalogError::Schema)
        ));
        let catalog = CatalogStore::initialize(&store).await.unwrap();
        CatalogStore::open(&store).await.unwrap();
        store
            .connection()
            .execute(sea_orm::sea_query::Index::drop().name("weft_mount_graph_id"))
            .await
            .unwrap();
        assert!(matches!(
            CatalogStore::open(&store).await,
            Err(CatalogError::Schema)
        ));
        assert!(matches!(
            Store::open_existing(&url).await,
            Err(weft_storage::StoreError::Schema)
        ));
        assert!(matches!(
            Store::check_offline(store.connection()).await,
            Err(weft_storage::StoreError::Schema)
        ));
        assert!(matches!(
            CatalogStore::initialize(&store).await,
            Err(CatalogError::Schema)
        ));
        let wrong = sea_orm::sea_query::Index::create()
            .name("weft_mount_graph_id")
            .table(sea_orm::sea_query::Alias::new("weft_item_edge"))
            .col(sea_orm::sea_query::Alias::new("edge_id"))
            .to_owned();
        store.connection().execute(&wrong).await.unwrap();
        assert!(matches!(
            CatalogStore::open(&store).await,
            Err(CatalogError::Schema)
        ));
        assert!(matches!(
            Store::open_existing(&url).await,
            Err(weft_storage::StoreError::Schema)
        ));
        assert!(matches!(
            Store::check_offline(store.connection()).await,
            Err(weft_storage::StoreError::Schema)
        ));
        store
            .connection()
            .execute(sea_orm::sea_query::Index::drop().name("weft_mount_graph_id"))
            .await
            .unwrap();
        let correct = sea_orm::sea_query::Index::create()
            .name("weft_mount_graph_id")
            .table(sea_orm::sea_query::Alias::new("weft_item_edge"))
            .col(sea_orm::sea_query::Alias::new("space_id"))
            .col(sea_orm::sea_query::Alias::new("parent_key"))
            .col(sea_orm::sea_query::Alias::new("relation_id"))
            .col(sea_orm::sea_query::Alias::new("alive"))
            .col(sea_orm::sea_query::Alias::new("edge_id"))
            .to_owned();
        store.connection().execute(&correct).await.unwrap();
        CatalogStore::open(&store).await.unwrap();
        Store::open_existing(&url)
            .await
            .unwrap()
            .close()
            .await
            .unwrap();
        Store::check_offline(store.connection()).await.unwrap();
        use sea_orm::{ColumnTrait, QueryFilter};
        entities::metadata::Entity::update_many()
            .col_expr(entities::metadata::Column::SchemaVersion, Expr::val(1))
            .filter(entities::metadata::Column::Id.eq(1))
            .exec(store.connection())
            .await
            .unwrap();
        assert!(matches!(
            CatalogStore::open(&store).await,
            Err(CatalogError::Schema)
        ));
        assert!(matches!(
            CatalogStore::initialize(&store).await,
            Err(CatalogError::Schema)
        ));
        drop(catalog);
        store.close().await.unwrap();
        let other = Store::open(&format!("sqlite:{}", dir.path().join("partial").display()))
            .await
            .unwrap();
        other
            .connection()
            .execute(
                &Schema::new(sea_orm::DbBackend::Sqlite)
                    .create_table_from_entity(entities::mount::Entity),
            )
            .await
            .unwrap();
        assert!(matches!(
            CatalogStore::initialize(&other).await,
            Err(CatalogError::Schema)
        ));
        assert!(
            entities::metadata::Entity::find_by_id(1)
                .one(other.connection())
                .await
                .is_err()
        );
        other.close().await.unwrap();
    })
    .await
    .unwrap();
}
