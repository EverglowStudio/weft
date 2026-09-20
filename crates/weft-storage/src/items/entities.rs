//! Item tables; local availability never changes replicated metadata.
pub(super) mod space {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_item_space")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub app_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub workspace_id: String,
        pub schema_version: i32,
        pub peer_id: String,
        pub head: i64,
        pub applied_version: Vec<u8>,
        pub pending: i32,
        pub raw_bytes: i64,
        pub operations: i64,
        pub projection_bytes: i64,
        pub item_records: i64,
        pub edge_records: i64,
        pub item_count: i64,
        pub edge_count: i64,
        pub checkpoint: Vec<u8>,
        pub checkpoint_hash: Vec<u8>,
        pub checkpoint_head: i64,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(super) mod update {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_item_update")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub app_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub workspace_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub sequence: i64,
        pub batch_id: String,
        pub raw_hash: String,
        pub raw: Vec<u8>,
        pub end_version: Vec<u8>,
        pub applied: bool,
        /// True only when this entire batch is covered by the stored checkpoint.
        pub checkpointed: bool,
        pub command_id: Option<String>,
        pub command_digest: Option<Vec<u8>>,
        #[sea_orm(column_type = "Text")]
        pub created: Option<String>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(super) mod item {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_item")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub app_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub workspace_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub item_id: String,
        pub kind: String,
        #[sea_orm(column_type = "Text")]
        pub title: String,
        #[sea_orm(column_type = "Text")]
        pub properties: String,
        #[sea_orm(column_type = "Text")]
        pub body_ref: Option<String>,
        pub file_hash: Option<String>,
        pub file_size: Option<i64>,
        pub media_type: Option<String>,
        pub alive: bool,
        pub projected_bytes: i64,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(super) mod edge {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_item_edge")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub app_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub workspace_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub edge_id: String,
        pub parent_id: String,
        pub child_id: String,
        pub position: Vec<u8>,
        /// Bounded B-tree key; full positions can exceed PostgreSQL's index tuple limit.
        pub position_prefix: Vec<u8>,
        /// Big-endian peer then counter, matching Loro's immutable EdgeId order.
        pub edge_sort: Vec<u8>,
        pub alive: bool,
        pub visible: bool,
        #[sea_orm(column_type = "Text")]
        pub properties: String,
        pub projected_bytes: i64,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(super) mod local_file {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_item_local_file")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub app_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub workspace_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub item_id: String,
        pub hash: String,
        pub source_pairing_id: Option<String>,
        pub selected: bool,
        pub status: String,
        pub verified_bytes: i64,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(super) mod body_state {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_item_body_state")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub app_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub workspace_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub item_id: String,

        pub schema_version: i32,
        pub peer_id: String,
        pub head: i64,
        pub applied_version: Vec<u8>,
        pub pending: i32,
        pub selected: bool,
        pub initialized: bool,
        pub change_position: i64,
        pub raw_bytes: i64,
        pub operations: i64,
        pub peers: Vec<u8>,
        pub receipt_count: i64,
        pub checkpoint_hash: Vec<u8>,
        pub checkpoint_head: i64,
        // Keep all head fields before potentially overflowing SQLite payloads.
        #[sea_orm(column_type = "Text")]
        pub text: Option<String>,
        #[sea_orm(column_type = "Text")]
        pub structured: Option<String>,
        pub checkpoint: Vec<u8>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(super) mod body_update {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_item_body_update")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub app_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub workspace_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub item_id: String,

        #[sea_orm(primary_key, auto_increment = false)]
        pub sequence: i64,
        pub batch_id: String,
        pub raw: Vec<u8>,
        pub raw_hash: Vec<u8>,
        pub end_version: Vec<u8>,
        pub applied: bool,
        pub checkpointed: bool,
        pub command_id: Option<String>,
        pub command_digest: Option<Vec<u8>>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

/// A transactional publication clock, independent of organization locks and Loro.
pub(super) mod body_clock {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_item_body_clock")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub app_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub workspace_id: String,
        pub epoch: String,
        pub position: i64,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}
