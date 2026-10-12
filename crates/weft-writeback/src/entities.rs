pub(crate) mod root {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_writeback_root")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: String,
        pub format: i32,
        pub node: String,
        pub epoch: String,
        pub charged_bytes: i64,
        pub sessions: i32,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(crate) mod session {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_writeback_session")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub root_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub session_id: String,
        pub app_id: String,
        pub workspace_id: String,
        pub canonical_item_id: String,
        pub snapshot: Vec<u8>,
        pub recovery_source_hash: Option<String>,
        pub recovery_source_size: Option<i64>,
        pub pending_file_hash: Option<String>,
        pub pending_file_size: Option<i64>,
        pub active_operation: Option<String>,
        pub close_operation: Option<String>,
        pub charged_bytes: i64,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(crate) mod operation {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_writeback_operation")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub root_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub session_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub operation_id: String,
        pub mutation: Vec<u8>,
        pub before_revision: i64,
        pub before_size: i64,
        pub after_size: i64,
        pub state: String,
        pub receipt: Option<Vec<u8>>,
        pub payload_removed: bool,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}
