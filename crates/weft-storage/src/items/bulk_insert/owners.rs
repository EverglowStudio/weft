//! The incremental projector and rebuild bind the same owner rows. Only SQLite
//! supplies local IDs; PostgreSQL assigns them and returns the UUID/key pairs.
use super::{
    InsertLadder, OWNER_LADDER, build_insert, build_insert_returning_keys, returned_local_ids,
};
use crate::{
    items::{ItemError, ItemFile, ItemResult, apply_timing::Phase},
    repository::db,
};
use sea_orm::{
    ConnectionTrait, DatabaseTransaction, DbBackend, Value,
    sea_query::{Alias, Expr, Func, Query},
};

pub(in crate::items) const BULK_ROWS: usize = OWNER_LADDER[0];

const ITEM_COLUMNS: [&str; 18] = [
    "local_id",
    "space_id",
    "item_id",
    "shuffle_key",
    "doc_id",
    "created_by",
    "kind",
    "types",
    "alive",
    "file_hash",
    "file_size",
    "media_type",
    "projected_bytes",
    "valid_from",
    "title",
    "title_sort",
    "properties",
    "body_ref",
];

const EDGE_COLUMNS: [&str; 17] = [
    "local_id",
    "space_id",
    "edge_id",
    "doc_id",
    "created_by",
    "parent_id",
    "child_id",
    "parent_key",
    "child_key",
    "relation_id",
    "types",
    "position",
    "alive",
    "projected_bytes",
    "valid_from",
    "name",
    "properties",
];

pub(in crate::items) struct ItemRow {
    pub item_id: [u8; 16],
    pub doc_id: String,
    pub created_by: String,
    pub kind: &'static str,
    pub types_json: String,
    pub alive: bool,
    pub file: Option<ItemFile>,
    pub projected_bytes: i64,
    pub title: String,
    pub properties_json: String,
    pub body_ref: Option<String>,
}

impl ItemRow {
    pub(in crate::items) fn values(
        &self,
        space_id: i64,
        next: i64,
    ) -> [Value; ITEM_COLUMNS.len() - 1] {
        let file = self.file.as_ref();
        [
            space_id.into(),
            self.item_id.to_vec().into(),
            crate::repository::shuffle::base(&self.item_id).into(),
            self.doc_id.clone().into(),
            self.created_by.clone().into(),
            self.kind.into(),
            self.types_json.clone().into(),
            self.alive.into(),
            file.map(|f| f.hash.clone()).into(),
            file.map(|f| f.size as i64).into(),
            file.map(|f| f.media_type.clone()).into(),
            self.projected_bytes.into(),
            next.into(),
            self.title.clone().into(),
            self.title.as_bytes().to_vec().into(),
            self.properties_json.clone().into(),
            self.body_ref.clone().into(),
        ]
    }
}

pub(in crate::items) struct EdgeRow {
    pub edge_id: [u8; 16],
    pub doc_id: String,
    pub created_by: String,
    pub parent_id: [u8; 16],
    pub child_id: [u8; 16],
    pub parent_key: i64,
    pub child_key: i64,
    pub types_json: String,
    pub position: Vec<u8>,
    pub alive: bool,
    pub projected_bytes: i64,
    pub name: String,
    pub properties_json: String,
}

impl EdgeRow {
    pub(in crate::items) fn values(
        &self,
        space_id: i64,
        next: i64,
        relation_id: i64,
    ) -> [Value; EDGE_COLUMNS.len() - 1] {
        [
            space_id.into(),
            self.edge_id.to_vec().into(),
            self.doc_id.clone().into(),
            self.created_by.clone().into(),
            self.parent_id.to_vec().into(),
            self.child_id.to_vec().into(),
            self.parent_key.into(),
            self.child_key.into(),
            relation_id.into(),
            self.types_json.clone().into(),
            self.position.clone().into(),
            self.alive.into(),
            self.projected_bytes.into(),
            next.into(),
            self.name.clone().into(),
            self.properties_json.clone().into(),
        ]
    }
}

pub(in crate::items) struct OwnerInsert<const N: usize> {
    table: &'static str,
    public_id: &'static str,
    sqlite: InsertLadder<5>,
    postgres: InsertLadder<5>,
}

pub(in crate::items) static ITEMS: OwnerInsert<{ ITEM_COLUMNS.len() - 1 }> = OwnerInsert {
    table: "weft_item",
    public_id: "item_id",
    sqlite: InsertLadder::new(OWNER_LADDER, |rows| {
        build_insert(ITEMS.table, ITEM_COLUMNS, rows)
    }),
    postgres: InsertLadder::new(OWNER_LADDER, |rows| {
        let [_, columns @ ..] = ITEM_COLUMNS;
        build_insert_returning_keys(ITEMS.table, ITEMS.public_id, columns, rows)
    }),
};

pub(in crate::items) static EDGES: OwnerInsert<{ EDGE_COLUMNS.len() - 1 }> = OwnerInsert {
    table: "weft_item_edge",
    public_id: "edge_id",
    sqlite: InsertLadder::new(OWNER_LADDER, |rows| {
        build_insert(EDGES.table, EDGE_COLUMNS, rows)
    }),
    postgres: InsertLadder::new(OWNER_LADDER, |rows| {
        let [_, columns @ ..] = EDGE_COLUMNS;
        build_insert_returning_keys(EDGES.table, EDGES.public_id, columns, rows)
    }),
};

impl<const N: usize> OwnerInsert<N> {
    async fn first_local_id(&self, tx: &DatabaseTransaction) -> ItemResult<i64> {
        let query = Query::select()
            .expr_as(
                Func::coalesce([
                    Expr::from(Func::max(Expr::col(Alias::new("local_id")))),
                    Expr::val(0_i64),
                ]),
                Alias::new("max_id"),
            )
            .from(Alias::new(self.table))
            .to_owned();
        db!(tx.query_one(&query))?
            .ok_or(ItemError::Schema)?
            .try_get::<i64>("", "max_id")?
            .checked_add(1)
            .ok_or(ItemError::Capacity)
    }

    pub(in crate::items) async fn insert<T>(
        &self,
        tx: &DatabaseTransaction,
        next_local_id: &mut Option<i64>,
        batch: &[T],
        id: impl Fn(&T) -> [u8; 16],
        values: impl Fn(&T) -> [Value; N],
    ) -> ItemResult<Vec<i64>> {
        if tx.get_database_backend() == DbBackend::Sqlite {
            let mut local_id = match *next_local_id {
                Some(id) => id,
                None => self.first_local_id(tx).await?,
            };
            let end = local_id
                .checked_add(batch.len() as i64)
                .ok_or(ItemError::Capacity)?;
            let ids = (local_id..end).collect();
            self.sqlite
                .execute(tx, batch, N + 1, Phase::OwnerWrite, |row, out| {
                    out.push(local_id.into());
                    local_id += 1;
                    out.extend(values(row));
                })
                .await?;
            *next_local_id = Some(end);
            Ok(ids)
        } else {
            let rows = self
                .postgres
                .query_all(tx, batch, N, Phase::OwnerWrite, |row, out| {
                    out.extend(values(row));
                })
                .await?;
            returned_local_ids(rows, self.public_id, batch.iter().map(id))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::items::entities::{edge, item};
    use sea_orm::{
        IdenStatic, Iterable,
        sea_query::{PostgresQueryBuilder, SqliteQueryBuilder},
    };

    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn assigned_keys_follow_input_uuids_even_when_returning_is_reordered() {
        let store = crate::Store::open("sqlite::memory:").await.unwrap();
        let ids = [
            uuid::Uuid::now_v7().into_bytes(),
            uuid::Uuid::now_v7().into_bytes(),
        ];
        for column in [ITEMS.public_id, EDGES.public_id] {
            let mut rows = Vec::new();
            for (id, key) in [(ids[1], 73_i64), (ids[0], 19_i64)] {
                let query = Query::select()
                    .expr_as(Expr::val(id.to_vec()), Alias::new(column))
                    .expr_as(Expr::val(key), "local_id")
                    .to_owned();
                rows.push(store.connection().query_one(&query).await.unwrap().unwrap());
            }
            assert_eq!(
                returned_local_ids(rows, column, ids.into_iter()).unwrap(),
                [19, 73]
            );
        }
    }

    #[test]
    fn owner_templates_match_entity_columns_and_backend_key_policy() {
        fn check<const N: usize>(insert: &OwnerInsert<N>, columns: Vec<&str>, id: &str) {
            assert_eq!(columns.len(), N + 1);
            assert_eq!(columns[0], "local_id");
            let slot = OWNER_LADDER.len() - 1;
            let mut row = Query::insert();
            row.into_table(Alias::new(insert.table))
                .columns(columns.iter().copied().map(Alias::new))
                .values_panic(vec![Expr::val(0); N + 1]);
            assert_eq!(
                insert.sqlite.template(DbBackend::Sqlite, slot).unwrap(),
                row.build(SqliteQueryBuilder).0,
            );

            let mut generated = Query::insert();
            generated
                .into_table(Alias::new(insert.table))
                .columns(columns.into_iter().skip(1).map(Alias::new))
                .values_panic(vec![Expr::val(0); N])
                .returning(Query::returning().columns([id, "local_id"].map(Alias::new)));
            assert_eq!(
                insert.postgres.template(DbBackend::Postgres, slot).unwrap(),
                generated.build(PostgresQueryBuilder).0,
            );
        }

        check(
            &ITEMS,
            item::Column::iter().map(|c| c.as_str()).collect(),
            "item_id",
        );
        check(
            &EDGES,
            edge::Column::iter().map(|c| c.as_str()).collect(),
            "edge_id",
        );
    }
}
