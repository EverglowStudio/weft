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

// Keep the derived, positional postcard representations intact. Only a
// human-readable projection may omit the inline attribution field.
macro_rules! job_serde {
    ($name:ident, $($before:ident),+ ; $($after:ident),+) => {
        impl serde::Serialize for $name {
            fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                use serde::ser::SerializeStruct;
                if !s.is_human_readable() {
                    return Self::serialize(self, s);
                }
                let Self { $($before,)+ skip_counts, $($after,)+ } = self;
                if skip_counts.iter().next().is_some() {
                    skip_counts.validate(self.confirmed_skips).map_err(serde::ser::Error::custom)?;
                    return Self::serialize(self, s);
                }
                let len = [$(stringify!($before),)+ $(stringify!($after),)+].len();
                let mut output = s.serialize_struct(stringify!($name), len)?;
                $(output.serialize_field(stringify!($before), $before)?;)+
                $(output.serialize_field(stringify!($after), $after)?;)+
                output.end()
            }
        }

        impl<'de> serde::Deserialize<'de> for $name {
            fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                let human = d.is_human_readable();
                let mut value = Self::deserialize(d)?;
                if human {
                    if value.skip_counts.iter().next().is_none() {
                        value.skip_counts = SkipCounts::unknown(value.confirmed_skips);
                    } else {
                        value.skip_counts.validate(value.confirmed_skips).map_err(serde::de::Error::custom)?;
                    }
                }
                Ok(value)
            }
        }
    };
}

job_serde!(JobSnapshot, request, request_digest, state, paused_by_user, attempt,
    worker_id, lease_until_ms, revision, root_target, candidate_checkpoint, confirmed_skips;
    targets, placements, published_files, published_bytes, failure);
job_serde!(CompletedJobReceipt, key, request_digest, root, root_item_id, root_object_revision,
    candidate_checkpoint, confirmed_skips; targets, placements, published_files, published_bytes);
job_serde!(SettledJobReceipt, key, request_digest, state, attempt, revision, root_target,
    candidate_checkpoint, confirmed_skips; targets, placements, published_files, published_bytes,
    failure);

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
