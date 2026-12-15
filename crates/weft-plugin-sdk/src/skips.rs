//! Bounded, non-identifying source decisions. An aggregate alone proves no reason.
use crate::{ConnectError, DiscoverySkip, SkipReason, SkipUnit};
use buffa::Enumeration;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SkipCounts(Vec<(SkipUnit, SkipReason, u64)>);

fn invalid() -> ConnectError {
    ConnectError::data_loss("invalid discovery skip counts")
}

impl SkipCounts {
    pub fn unknown(total: u64) -> Self {
        if total == 0 {
            Self::default()
        } else {
            Self(vec![(SkipUnit::Unknown, SkipReason::Unknown, total)])
        }
    }

    pub fn from_page(total: u64, entries: &[DiscoverySkip]) -> Result<Self, ConnectError> {
        if entries.is_empty() {
            return Ok(Self::unknown(total));
        }
        if entries.len() > SkipUnit::values().len() * SkipReason::values().len() {
            return Err(invalid());
        }
        let mut result = Self::default();
        for entry in entries {
            let unit = entry.unit.as_known().ok_or_else(invalid)?;
            let reason = entry.reason.as_known().ok_or_else(invalid)?;
            result.0.push((unit, reason, entry.count));
        }
        result
            .0
            .sort_unstable_by_key(|&(u, r, _)| (u as i32, r as i32));
        result.validate(total)?;
        Ok(result)
    }

    pub fn validate(&self, total: u64) -> Result<(), ConnectError> {
        let mut previous = None;
        let mut sum = 0u64;
        for &(unit, reason, count) in &self.0 {
            let key = (unit as i32, reason as i32);
            if count == 0 || previous.is_some_and(|p| p >= key) {
                return Err(invalid());
            }
            previous = Some(key);
            sum = sum.checked_add(count).ok_or_else(invalid)?;
        }
        if sum != total {
            return Err(invalid());
        }
        Ok(())
    }

    pub fn iter(&self) -> impl Iterator<Item = (SkipUnit, SkipReason, u64)> + '_ {
        self.0.iter().copied()
    }

    pub fn add(
        &mut self,
        unit: SkipUnit,
        reason: SkipReason,
        count: u64,
    ) -> Result<(), ConnectError> {
        if count != 0 {
            match self
                .0
                .binary_search_by_key(&(unit as i32, reason as i32), |&(u, r, _)| {
                    (u as i32, r as i32)
                }) {
                Ok(i) => self.0[i].2 = self.0[i].2.checked_add(count).ok_or_else(invalid)?,
                Err(i) => self.0.insert(i, (unit, reason, count)),
            }
        }
        Ok(())
    }

    pub fn merge(&mut self, other: &Self) -> Result<(), ConnectError> {
        for (u, r, n) in other.iter() {
            self.add(u, r, n)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn totals_are_not_evidence_and_inconsistent_groups_are_rejected() {
        let one = DiscoverySkip {
            unit: SkipUnit::Record.into(),
            reason: SkipReason::NoMedia.into(),
            count: 1,
            ..Default::default()
        };
        let mut counts = SkipCounts::from_page(3, &[]).unwrap();
        counts
            .merge(&SkipCounts::from_page(1, std::slice::from_ref(&one)).unwrap())
            .unwrap();
        assert_eq!(
            counts.iter().collect::<Vec<_>>(),
            [
                (SkipUnit::Unknown, SkipReason::Unknown, 3),
                (SkipUnit::Record, SkipReason::NoMedia, 1)
            ]
        );
        assert!(SkipCounts::from_page(2, std::slice::from_ref(&one)).is_err());
        assert!(SkipCounts::from_page(2, &[one.clone(), one.clone()]).is_err());
        assert!(SkipCounts::from_page(0, &[DiscoverySkip::default()]).is_err());
        assert!(
            SkipCounts::from_page(
                1,
                &[DiscoverySkip {
                    reason: 123.into(),
                    ..one.clone()
                }]
            )
            .is_err()
        );
        assert!(
            SkipCounts::from_page(
                0,
                &[
                    DiscoverySkip {
                        count: u64::MAX,
                        ..Default::default()
                    },
                    one
                ]
            )
            .is_err()
        );
    }
}
