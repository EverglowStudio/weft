pub(crate) mod metadata {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_mount_metadata")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: i32,
        pub schema_version: i32,
        pub revision: i64,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(crate) mod mount {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_mount")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub mount_id: String,
        pub app_id: String,
        pub workspace_id: String,
        pub root_item_id: String,
        pub next_occurrence_id: i64,
        pub realized_entries: i64,
        pub max_realized_entries: i64,
        pub epoch: String,
        pub through: i64,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(crate) mod entry {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_mount_entry")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub mount_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub occurrence_id: i64,
        pub file_id: i64,
        pub parent: i64,
        pub entry_id: Option<String>,
        pub canonical_item_id: String,
        pub name: String,
        /// NULL tombstones preserve identity without reserving a directory name.
        pub live_name: Option<String>,
        pub kind: String,
        pub file_hash: Option<String>,
        pub file_size: Option<i64>,
        pub media_type: Option<String>,
        pub link_target: Option<String>,
        pub revision: i64,
        pub content_revision: Option<i64>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(crate) mod object {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_mount_object")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub mount_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub canonical_item_id: String,
        pub file_id: i64,
        pub file_hash: String,
        pub file_size: i64,
        pub media_type: String,
        pub revision: i64,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(crate) mod intent {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_mount_intent")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub mount_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub operation_id: String,
        pub epoch: String,
        pub through: i64,
        pub source_occurrence_id: Option<i64>,
        pub target_parent: i64,
        pub target_name: String,
        pub settled: bool,
        pub superseded_by: Option<String>,
        #[sea_orm(column_type = "Text")]
        pub payload: String,
        #[sea_orm(column_type = "Text")]
        pub receipt: Option<String>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(crate) mod name_binding {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_mount_name_binding")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub mount_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub entry_id: String,
        pub parent_item_id: String,
        pub graph_name: String,
        pub display_name: String,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(crate) mod receipt {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_mount_receipt")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub scope: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub operation_id: String,
        #[sea_orm(column_type = "Text")]
        pub payload: String,
        #[sea_orm(column_type = "Text")]
        pub result: String,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}
