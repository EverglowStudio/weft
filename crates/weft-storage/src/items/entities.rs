//! Shard journals and incremental projections. Body headers precede large payload columns.
pub(super) mod space {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, sea_orm_macros::DeriveEntityModel)]
    #[sea_orm(table_name = "weft_item_space")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub app_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub workspace_id: String,
        pub schema_version: i32,
        pub epoch: String,
        pub peer_id: String,
        pub head: i64,
        pub change_head: i64,
        pub applied_version: Vec<u8>,
        pub pending: i32,
        pub recover_after: String,
        pub raw_bytes: i64,
        pub projection_bytes: i64,
        pub item_records: i64,
        pub edge_records: i64,
        pub item_count: i64,
        pub edge_count: i64,
        #[sea_orm(default_value = false)]
        pub rebuild_required: bool,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(super) mod shard {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, sea_orm_macros::DeriveEntityModel)]
    #[sea_orm(table_name = "weft_item_shard")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub app_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub workspace_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub doc_id: String,
        pub kind: String,
        pub allocation_owner: String,
        pub allocation_bucket: Option<i32>,
        pub records: i32,
        pub revision: i64,
        pub checkpoint_sequence: i64,
        pub checkpoint_version: Vec<u8>,
        pub snapshot_bytes: i32,
        pub snapshot_hash: Vec<u8>,
        pub tail_batches: i32,
        pub tail_bytes: i32,
        pub heads: Vec<u8>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(super) mod shard_checkpoint {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, sea_orm_macros::DeriveEntityModel)]
    #[sea_orm(table_name = "weft_item_shard_checkpoint")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub app_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub workspace_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub doc_id: String,
        pub snapshot: Vec<u8>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(super) mod shard_tail {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, sea_orm_macros::DeriveEntityModel)]
    #[sea_orm(table_name = "weft_item_shard_tail")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub app_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub workspace_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub doc_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub change_sequence: i64,
        pub batch_id: String,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(super) mod operation {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, sea_orm_macros::DeriveEntityModel)]
    #[sea_orm(table_name = "weft_item_operation")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub app_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub workspace_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub batch_id: String,
        pub sequence: Option<i64>,
        pub change_sequence: Option<i64>,
        #[sea_orm(column_type = "Blob", nullable)]
        pub change_summary: Option<Vec<u8>>,
        pub writer: Option<String>,
        pub counter: Option<i32>,
        pub command_id: Option<String>,
        pub command_digest: Option<Vec<u8>>,
        /// Outcome of a local no-op. Replicated commands carry theirs in the manifest.
        pub noop_outcome: Option<Vec<u8>>,
        pub manifest_bytes: i32,
        pub doc_ids: Vec<u8>,
        pub durable: bool,
        pub applied: bool,
        pub manifest: Option<Vec<u8>>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(super) mod chunk {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, sea_orm_macros::DeriveEntityModel)]
    #[sea_orm(table_name = "weft_item_fragment_chunk")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub app_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub workspace_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub batch_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub doc_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub offset: i32,
        pub total_bytes: i32,
        pub hash: String,
        pub raw: Vec<u8>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(super) mod item {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, sea_orm_macros::DeriveEntityModel)]
    #[sea_orm(table_name = "weft_item")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub local_id: i64,
        pub space_id: i64,
        pub item_id: Vec<u8>,
        pub shuffle_key: i64,
        pub doc_id: String,
        pub created_by: String,
        pub kind: String,
        #[sea_orm(column_type = "Text")]
        pub types: String,
        pub alive: bool,
        pub file_hash: Option<String>,
        pub file_size: Option<i64>,
        pub media_type: Option<String>,
        pub projected_bytes: i64,
        #[sea_orm(default_value = 0)]
        pub valid_from: i64,
        #[sea_orm(column_type = "Text")]
        pub title: String,
        pub title_sort: Vec<u8>,
        #[sea_orm(column_type = "Text")]
        pub properties: String,
        #[sea_orm(column_type = "Text")]
        pub body_ref: Option<String>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(super) mod edge {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, sea_orm_macros::DeriveEntityModel)]
    #[sea_orm(table_name = "weft_item_edge")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub local_id: i64,
        pub space_id: i64,
        pub edge_id: Vec<u8>,
        pub doc_id: String,
        pub created_by: String,
        pub parent_id: Vec<u8>,
        pub child_id: Vec<u8>,
        pub parent_key: i64,
        pub child_key: i64,
        pub relation_id: i64,
        #[sea_orm(column_type = "Text")]
        pub types: String,
        pub position: Vec<u8>,
        pub alive: bool,
        pub projected_bytes: i64,
        #[sea_orm(default_value = 0)]
        pub valid_from: i64,
        #[sea_orm(column_type = "Text")]
        pub name: String,
        #[sea_orm(column_type = "Text")]
        pub properties: String,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(super) mod local_file {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, sea_orm_macros::DeriveEntityModel)]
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

pub(super) mod file_revocation {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, sea_orm_macros::DeriveEntityModel)]
    #[sea_orm(table_name = "weft_item_file_revocation")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub app_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub workspace_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub hash: String,
        pub epoch: i64,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(super) mod body_state {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, sea_orm_macros::DeriveEntityModel)]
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
    #[derive(Clone, Debug, PartialEq, Eq, sea_orm_macros::DeriveEntityModel)]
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
    #[derive(Clone, Debug, PartialEq, Eq, sea_orm_macros::DeriveEntityModel)]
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
