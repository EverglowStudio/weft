//! Account-scoped private state in the existing Store database.
//!
//! All `*_in` methods borrow the caller's transaction. Acquire
//! `lock_file_lifecycle` immediately after beginning that transaction, before
//! any product metadata locks. Commit before publishing a wakeup or receipt.
//! Private payloads and capability tokens deliberately do not implement Debug.

mod causal;
mod entities;
mod grants;
mod persistence;
mod pull;
#[cfg(test)]
mod pull_tests;
mod sync;
mod types;

pub use causal::{canonical_payload, merge_states, state_digest};
pub(crate) use grants::{
    PairRouteTrust, private_pair_list_records_in, private_pair_put_trusted_route_checked_in,
};
pub use grants::{
    private_authenticate_in, private_issue_grant_in, private_pair_denied_in, private_pair_list_in,
    private_pair_put_in, private_pair_put_trusted_route_in, private_revoke_grant_in,
};
pub use persistence::{ensure_schema, validate_schema};
pub use persistence::{
    private_ensure_scope_in, private_merge_in, private_metadata_in, private_read_in,
    private_write_in,
};
pub use pull::{
    private_pull_accept_in, private_pull_applied_in, private_pull_binding_in,
    private_pull_revoke_in,
};
pub(crate) use pull::{pull_commit_in, pull_prepare_in};
pub use sync::{
    private_ack_in, private_page_in, private_pair_checkpoint_in, private_progress_in,
    private_pull_in, private_push_ack_in, private_push_page_in, private_receive_in,
};
pub use types::*;
