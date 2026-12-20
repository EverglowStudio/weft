//! Durable native ingest claims, discovery frontiers and publication intents.
//! No provider transport, credentials, worker loop or simulated work lives here.
mod compact;
pub(crate) use compact::UnsuccessfulCompactionPrecheck;
mod delivery;
mod entities;
mod file_obligations;
mod ledger;
pub mod offline;
pub mod paired_publication;
mod placements;
mod projection;
mod publication;
mod records;
pub use delivery::{RecordedDelivery, deliver_with_exclusion, publish_delivered_file};
pub use file_obligations::*;
mod recovery;
mod schema;
mod skips;
pub use skips::pending_skip_counts;
mod store;
mod targets;
mod types;

pub use publication::{
    publish_job_placement, publish_job_target, publish_job_targets, publish_sealed_job_targets,
};
pub use recovery::{recover_offline_job_claims, resume_offline_job_compactions};

impl JobStore {
    /// Provision the ingestion schema within the caller's bootstrap transaction.
    pub async fn ensure_schema(
        db: &impl sea_orm::ConnectionTrait,
    ) -> Result<(), weft_storage::StoreError> {
        schema::create_schema(db).await
    }
    /// Read-only admission, including on PostgreSQL service startup.
    pub async fn validate_schema(
        db: &impl sea_orm::ConnectionTrait,
    ) -> Result<(), weft_storage::StoreError> {
        schema::validate_schema(db).await
    }
}
pub use store::{ClaimInspection, JobStore, validate_lease};
pub use types::*;
pub type Claim = JobClaim;
