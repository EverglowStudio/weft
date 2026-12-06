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
        pub next_derived_ordinal: i64,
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
        pub native_incarnation: i64,
        pub parent: i64,
        pub entry_id: Option<String>,
        /// Current logical path binding, separate from immutable edge identity.
        /// Ordinary tombstones remain bound; reservations and retired roots do not.
        pub bound_entry_id: Option<String>,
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
        /// A new staged identity has never been returned by a real callback.
        pub reserved: bool,
        /// Only root creation or an actual filesystem page call sets this.
        pub observed: bool,
        /// Frozen namespace membership; never a live graph query.
        pub generation_id: Option<String>,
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
        pub native_incarnation: i64,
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
        pub pending_slots: i32,
        pub superseded_by: Option<String>,
        #[sea_orm(column_type = "Text")]
        pub payload: String,
        #[sea_orm(column_type = "Text")]
        pub receipt: Option<String>,
        #[sea_orm(column_type = "Text")]
        pub abandonment: Option<String>,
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

pub(crate) mod stage {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_mount_stage")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub mount_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub operation_id: String,
        pub occurrence_id: i64,
        pub old_occurrence_id: Option<i64>,
        pub target_parent: i64,
        pub target_name: String,
        pub target_edge: Option<String>,
        pub source_parent: i64,
        pub source_name: String,
        pub destination_occurrence_id: Option<i64>,
        /// Reverted but unsuperseded intents still reserve their final edge.
        pub active: bool,
        pub phase: String,
        #[sea_orm(column_type = "Text")]
        pub state: String,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(crate) mod native_mount {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_mount_native")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub mount_id: String,
        pub uid: i64,
        pub gid: i64,
        pub initialized_ns: i64,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(crate) mod attributes {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_mount_attributes")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub mount_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub file_id: i64,
        pub mode: i32,
        pub flags: i64,
        pub access_time_ns: i64,
        pub modify_time_ns: i64,
        pub change_time_ns: i64,
        pub birth_time_ns: i64,
        pub added_time_ns: i64,
        pub backup_time_ns: i64,
        pub xattr_count: i32,
        pub xattr_bytes: i64,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(crate) mod xattr {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_mount_xattr")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub mount_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub file_id: i64,
        #[sea_orm(primary_key, auto_increment = false)]
        pub name: String,
        pub value: Vec<u8>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

/// At most one generation per allocated temporary occurrence. Initial file
/// generations use their original FileId. No generation number is recycled.
pub(crate) mod incarnation {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_mount_incarnation")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub mount_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub native_incarnation: i64,
        pub canonical_item_id: String,
        pub file_id: i64,
        pub base_incarnation: i64,
        pub file_hash: String,
        pub file_size: i64,
        pub media_type: String,
        pub revision: i64,
        #[sea_orm(column_type = "Text")]
        pub initial_attributes: Option<String>,
        /// Last same-generation file/attributes at the actual next cutover.
        #[sea_orm(column_type = "Text")]
        pub frozen: Option<String>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

/// Retained native identity, including overwritten aliases and consumed temps.
/// Only an actual callback may create this fact, never a reservation.
pub(crate) mod native_entry {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_mount_native_entry")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub mount_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub occurrence_id: i64,
        #[sea_orm(primary_key, auto_increment = false)]
        pub native_incarnation: i64,
        pub parent_file_id: i64,
        #[sea_orm(column_type = "Text")]
        pub entry: String,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(crate) mod generation {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_mount_generation")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub mount_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub generation_id: String,
        pub boundary_id: String,
        pub root: i64,
        pub parent: i64,
        pub name: String,
        pub nodes: i64,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(crate) mod derived {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_mount_derived")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub mount_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub generation_id: String,
        pub boundary_id: String,
        pub parent: i64,
        pub name: String,
        pub phase: String,
        pub gen_seq: i64,
        pub gen_ordinal: i64,
        pub root_inode: i64,
        pub public_inode: Option<i64>,
        #[sea_orm(column_type = "Text", nullable)]
        pub public_snapshot: Option<String>,
        pub root_access_key: Option<Vec<u8>>,
        pub app_id: String,
        pub workspace_id: String,
        pub input_epoch: String,
        pub input_head: i64,
        #[sea_orm(column_type = "Text")]
        pub plan: String,
        /// The most recently observed applied head, never a publication stamp.
        pub dirty_epoch: String,
        pub dirty_head: i64,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(crate) mod vfs_entry {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_mount_vfs_entry")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub mount_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub child_inode: i64,
        #[sea_orm(column_name = "gen")]
        pub generation_sequence: i64,
        /// Product directory key or exact file member identity at publication.
        pub product_key: Vec<u8>,
        pub parent_inode: i64,
        pub parent_file_id: i64,
        pub sort_order: i64,
        pub name: String,
        pub file_id: i64,
        pub native_incarnation: i64,
        pub kind: i32,
        pub item_key: Option<i64>,
        pub canonical_item_id: String,
        pub entry_id: String,
        pub cas_hash: Option<String>,
        pub size: Option<i64>,
        pub media_type: Option<String>,
        pub mtime_ns: i64,
        pub semantic_mtime: bool,
        pub revision: i64,
        pub link_count: i64,
        /// Backing generation and parent inode holding this directory's children.
        /// Equals `(gen, child_inode)` for freshly compiled directories and points
        /// directly to an immutable backing subtree when shared across generations.
        pub children_gen: i64,
        pub children_parent_inode: i64,
        /// Total logical descendant rows strictly below this directory (0 for files).
        pub subtree_nodes: i64,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

/// Directed copy-on-write subtree reference from a directory row in `owner_gen`
/// to an immutable child directory slice `(source_gen, source_parent_inode)`.
pub(crate) mod vfs_subtree {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_mount_vfs_subtree")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub mount_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub owner_gen: i64,
        #[sea_orm(primary_key, auto_increment = false)]
        pub owner_inode: i64,
        pub source_gen: i64,
        pub source_parent_inode: i64,
        /// Set when `owner_gen` becomes current so abandoned preparations never
        /// shadow committed lineage during ancestor/parent resolution.
        pub committed: bool,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

/// Released backing generation whose `weft_mount_derived` header has been
/// reclaimed while some shared or pending-reclaim `weft_mount_vfs_entry` rows
/// still live under `gen_seq`. Preserves `(app_id, workspace_id)` for item rebuilds.
pub(crate) mod vfs_slab {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_mount_vfs_slab")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub mount_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub gen_seq: i64,
        pub app_id: String,
        pub workspace_id: String,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

/// Bounded top-down reclamation queue for unreferenced `(gen_seq, parent_inode)`
/// slices once their owning generation has been released.
pub(crate) mod vfs_reclaim {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_mount_vfs_reclaim")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub mount_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub gen_seq: i64,
        #[sea_orm(primary_key, auto_increment = false)]
        pub parent_inode: i64,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

/// Per-generation hard-link count override for files inside shared subtrees
/// whose link count in `gen_seq` differs from the immutable count stored on the
/// backing `weft_mount_vfs_entry` row.
pub(crate) mod vfs_link_override {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_mount_vfs_link_override")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub mount_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub gen_seq: i64,
        #[sea_orm(primary_key, auto_increment = false)]
        pub file_id: i64,
        pub link_count: i64,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(crate) mod derived_identity {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_mount_derived_identity")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub mount_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub key_hash: String,
        #[sea_orm(column_type = "Text")]
        pub key: String,
        pub file_id: i64,
        pub access_key: Option<Vec<u8>>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(crate) mod generation_publication {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_mount_generation_publication")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub mount_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub operation_id: String,
        pub boundary_id: String,
        pub generation_id: String,
        pub phase: String,
        #[sea_orm(column_type = "Text")]
        pub state: String,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}
