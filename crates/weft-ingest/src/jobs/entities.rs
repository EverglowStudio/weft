pub(super) mod job {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_ingest_job")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub namespace: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub command_id: String,
        pub request: Option<Vec<u8>>,
        pub publication_scope: String,
        pub plugin_id: String,
        pub app_id: String,
        pub workspace_id: String,
        pub details: String,
        pub result: Option<Vec<u8>>,
        pub request_digest: String,
        pub target_node: String,
        pub state: String,
        pub paused_by_user: bool,
        pub attempt: i64,
        pub claim_token: Option<String>,
        pub worker_id: Option<String>,
        pub lease_started_ms: Option<i64>,
        pub lease_until_ms: Option<i64>,
        pub revision: i64,
        pub root_target: Option<String>,
        pub candidate_checkpoint: Option<Vec<u8>>,
        pub confirmed_skips: i64,
        pub targets: i64,
        pub placements: i64,
        pub published_files: i64,
        pub published_bytes: i64,
        pub bytes_done_total: i64,
        pub bytes_retried: i64,
        pub known_bytes: i64,
        pub files_known: i64,
        pub files_without_size: i64,
        pub directories_pending: i64,
        pub pending_metadata_projections: i64,
        pub failure: Option<Vec<u8>>,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(super) mod target {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_ingest_target")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub namespace: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub command_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub target_key: String,
        pub source: Vec<u8>,
        pub parent_item_id: Option<String>,
        pub name: String,
        pub directory: bool,
        pub projectable: bool,
        pub cursor: Vec<u8>,
        pub enumerated: bool,
        pub item_id: Option<String>,
        pub edge_id: Option<String>,
        pub stage_name: Option<String>,
        pub staged_bytes: i64,
        pub high_water_bytes: i64,
        pub publication: Option<Vec<u8>>,
        pub final_plan: Option<Vec<u8>>,
        pub intent: Option<Vec<u8>>,
        pub file_hash: Option<String>,
        pub sealed: bool,
        pub projected: bool,
        pub excluded: bool,
        pub failure: Option<Vec<u8>>,
        // Big-endian u64 preserves the full provider position range on both SQL backends.
        pub checkpoint_position: Option<Vec<u8>>,
        pub checkpoint_before: Option<Vec<u8>>,
        pub delivery_command: Option<String>,
        pub publication_base: Option<Vec<u8>>,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(super) mod placement {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_ingest_placement")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub namespace: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub command_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub parent_item_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub target_key: String,
        pub name: String,
        pub publication: Option<Vec<u8>>,
        pub final_plan: Option<Vec<u8>>,
        pub edge_id: Option<String>,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(super) mod delivery {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_ingest_delivery")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub command_id: String,
        pub namespace: String,
        pub job_command_id: String,
        pub target_key: String,
        pub digest: String,
        pub source_identity: Option<String>,
        pub receipt: Vec<u8>,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(super) mod quota {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_ingest_quota")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: i32,
        pub schema_version: i32,
        pub accepted: i32,
        pub archived_rows: i32,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(super) mod scope {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_publication_scope")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub namespace: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub publication_scope: String,
        pub plugin_id: String,
        pub target_node: String,
        pub app_id: String,
        pub workspace_id: String,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(super) mod object {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_publication_object")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub namespace: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub publication_scope: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub target_key: String,
        #[sea_orm(column_type = "Text")]
        pub canonical_id: String,
        pub item_id: String,
        pub revision: i64,
        pub source_version: String,
        pub kind: String,
        pub file: Option<Vec<u8>>,
        pub file_hash: Option<String>,
        pub baseline: Vec<u8>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(super) mod publication_placement {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_publication_placement")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub namespace: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub publication_scope: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub parent_item_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub target_key: String,
        pub edge_id: String,
        pub baseline: Vec<u8>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}
