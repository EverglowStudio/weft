//! Account-scoped private state in the existing Store database.
//!
//! All `*_in` methods borrow the caller's transaction. Acquire
//! `lock_file_lifecycle` immediately after beginning that transaction, before
//! any product metadata locks. Commit before publishing a wakeup or receipt.
//! Private payloads and capability tokens deliberately do not implement Debug.

mod api;
mod causal;
mod entities;
mod grants;
mod persistence;
mod sync;
mod types;

pub use causal::{canonical_payload, merge_states, state_digest};
pub use grants::{
    private_authenticate_in, private_issue_grant_in, private_pair_denied_in, private_pair_list_in,
    private_pair_put_in, private_revoke_grant_in,
};
pub(crate) use persistence::{check_schema, create_schema};
pub use persistence::{
    private_check_schema_in, private_ensure_scope_in, private_merge_in, private_metadata_in,
    private_read_in, private_write_in,
};
pub use sync::{
    private_ack_in, private_page_in, private_pair_checkpoint_in, private_progress_in,
    private_pull_in, private_push_ack_in, private_push_page_in, private_receive_in,
};
pub use types::*;
