pub(super) mod job {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_ingest_job")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub namespace: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub command_id: String,
        pub request: Vec<u8>,
        pub request_digest: String,
        pub target_node: String,
        pub state: String,
        pub attempt: i64,
        pub claim_token: Option<String>,
        pub worker_id: Option<String>,
        pub lease_until_ms: Option<i64>,
        pub revision: i64,
        pub root_target: Option<String>,
        pub targets: i64,
        pub placements: i64,
        pub published_files: i64,
        pub published_bytes: i64,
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
        pub cursor: Vec<u8>,
        pub enumerated: bool,
        pub item_id: Option<String>,
        pub edge_id: Option<String>,
        pub stage_name: Option<String>,
        pub staged_bytes: i64,
        pub intent: Option<Vec<u8>>,
        pub sealed: bool,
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
        pub intent: Option<Vec<u8>>,
        pub edge_id: Option<String>,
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
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}
