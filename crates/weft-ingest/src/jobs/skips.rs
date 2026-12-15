//! The job result holds the current attribution until completion replaces it
//! with the receipt. Both are written under the same claim fence as the total.
use super::{
    entities::job,
    store::job_key,
    types::{ControlRecord, decode, encode},
    *,
};
use sea_orm::{
    ColumnTrait, DatabaseTransaction, EntityTrait, QueryFilter, QuerySelect, sea_query::Expr,
};

const MAX_COUNTS_BYTES: usize = 4096;

/// Read a live result from the same SQL revision as its aggregate.
pub fn pending_skip_counts(total: u64, result: Option<&[u8]>) -> JobResult<SkipCounts> {
    let Some(bytes) = result else {
        return Ok(SkipCounts::unknown(total));
    };
    if bytes.is_empty() || bytes.len() > MAX_COUNTS_BYTES || total == 0 {
        return Err(JobError::Schema);
    }
    let counts: SkipCounts = decode(bytes)?;
    counts.validate(total).map_err(|_| JobError::Schema)?;
    Ok(counts)
}

pub(super) async fn accumulate(
    tx: &DatabaseTransaction,
    key: &JobKey,
    directory: Option<&str>,
    candidate_checkpoint: &[u8],
    total: u64,
    counts: SkipCounts,
) -> JobResult<()> {
    use job::Column as J;
    let mut update = job::Entity::update_many()
        .filter(job_key(key))
        .filter(J::State.eq("running"));
    if let Some(directory) = directory {
        update = update.filter(J::RootTarget.eq(directory));
    }
    if !candidate_checkpoint.is_empty() {
        update = update.col_expr(
            J::CandidateCheckpoint,
            Expr::val(candidate_checkpoint.to_vec()),
        );
    }
    if total > 0 {
        let (previous, result) = job::Entity::find()
            .select_only()
            .columns([J::ConfirmedSkips, J::Result])
            .filter(job_key(key))
            .into_tuple::<(i64, Option<Vec<u8>>)>()
            .one(tx)
            .await?
            .ok_or(JobError::Schema)?;
        let previous = u64::try_from(previous).map_err(|_| JobError::Schema)?;
        let mut merged = pending_skip_counts(previous, result.as_deref())?;
        let next = previous
            .checked_add(total)
            .and_then(|v| i64::try_from(v).ok())
            .ok_or(JobError::Capacity)?;
        merged.merge(&counts).map_err(|_| JobError::Capacity)?;
        merged.validate(next as u64).map_err(|_| JobError::Schema)?;
        update = update
            .col_expr(J::ConfirmedSkips, Expr::val(next))
            .col_expr(J::Result, Expr::val(encode(&merged)?));
    } else if candidate_checkpoint.is_empty() {
        // Checkpoint boundaries alone still require the incremental root.
        update = update.col_expr(J::ConfirmedSkips, Expr::col(J::ConfirmedSkips));
    }
    let updated = update.exec(tx).await?;
    if updated.rows_affected != 1 {
        return Err(JobError::Invalid("invalid root discovery progress"));
    }
    Ok(())
}

// A postcard receipt is the fixed control body plus an optional, canonical
// attribution tail. Human-readable JobRecord projections include it inline.
pub(super) mod receipt_counts {
    use super::SkipCounts;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    pub fn serialize<S: Serializer>(value: &SkipCounts, s: S) -> Result<S::Ok, S::Error> {
        if s.is_human_readable() {
            value.serialize(s)
        } else {
            s.serialize_unit()
        }
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<SkipCounts, D::Error> {
        if d.is_human_readable() {
            SkipCounts::deserialize(d)
        } else {
            <()>::deserialize(d).map(|_| SkipCounts::default())
        }
    }
}

impl ControlRecord for CompletedJobReceipt {
    fn encode_control(&self) -> JobResult<Vec<u8>> {
        self.skip_counts
            .validate(self.confirmed_skips)
            .map_err(|_| JobError::Schema)?;
        let mut bytes = postcard::to_allocvec(self).map_err(|_| JobError::Schema)?;
        if self.skip_counts != SkipCounts::unknown(self.confirmed_skips) {
            bytes.extend(encode(&self.skip_counts)?);
        }
        if bytes.len() > Self::MAX_BYTES {
            return Err(JobError::Invalid("provider record exceeds its budget"));
        }
        Ok(bytes)
    }

    fn decode_control(bytes: &[u8]) -> JobResult<Self> {
        if bytes.len() > Self::MAX_BYTES {
            return Err(JobError::Schema);
        }
        let (mut receipt, tail) =
            postcard::take_from_bytes::<Self>(bytes).map_err(|_| JobError::Schema)?;
        receipt.skip_counts =
            pending_skip_counts(receipt.confirmed_skips, (!tail.is_empty()).then_some(tail))?;
        if receipt.encode_control().map_err(|_| JobError::Schema)? != bytes {
            return Err(JobError::Schema);
        }
        Ok(receipt)
    }
}
