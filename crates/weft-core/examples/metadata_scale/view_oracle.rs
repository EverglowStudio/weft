//! Source-only view expectations. No SQL, Store reads or production calendar helpers.
use super::{Result, fixture::Fixture, model::WORK_START, require};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use weft_storage::items::{DateGroupKey, DateMemberFilter};

pub(super) const FORMULA: &str = "views-input-v1";
pub(super) const DAY_MS: i64 = 86_400_000;
pub(super) const BASE_MS: i64 = 1_577_836_800_000;
pub(super) const DATE_EDIT_WORK: u64 = 3;
pub(super) const FIRST_TAIL: u64 = WORK_START + 799;
pub(super) const SECOND_TAIL: u64 = WORK_START + 800;

pub(super) fn instant(work: u64) -> Option<i64> {
    (work % 17 > 2).then(|| {
        BASE_MS
            + (work % 4096) as i64 * DAY_MS
            + [1_800_000, 59_400_000, 84_600_000][(work / 4096 % 3) as usize]
    })
}

pub(super) fn input_date(work: u64) -> Option<Value> {
    match work % 17 {
        0 => None,
        1 => Some(Value::Null),
        2 => Some(json!("not-a-time")),
        _ => Some(json!(instant(work).expect("known date kind"))),
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) enum Zone {
    Utc,
    Shanghai,
    NewYork,
}

impl Zone {
    pub const ALL: [Self; 3] = [Self::Utc, Self::Shanghai, Self::NewYork];

    pub fn name(self) -> &'static str {
        match self {
            Self::Utc => "UTC",
            Self::Shanghai => "Asia/Shanghai",
            Self::NewYork => "America/New_York",
        }
    }

    pub fn day(self, millis: i64) -> i64 {
        // The fixture has only 2020..2031 UTC instants. Within this domain,
        // Shanghai is UTC+8 and New York follows the post-2007 US DST rule.
        // This deliberately does not call Jiff or DateUnitPlan.
        let offset_hours = match self {
            Self::Utc => 0,
            Self::Shanghai => 8,
            Self::NewYork => {
                let (year, _, _) = civil(millis.div_euclid(DAY_MS));
                let sunday = |month: u8, nth: i64| {
                    let first = epoch_day(year, month, 1);
                    first + (7 - (first + 4).rem_euclid(7)) % 7 + (nth - 1) * 7
                };
                let start = sunday(3, 2) * DAY_MS + 7 * 3_600_000;
                let end = sunday(11, 1) * DAY_MS + 6 * 3_600_000;
                if (start..end).contains(&millis) {
                    -4
                } else {
                    -5
                }
            }
        };
        (millis + offset_hours * 3_600_000).div_euclid(DAY_MS)
    }
}

// Gregorian coordinate conversion, restricted to the small fixture year range.
pub(super) fn epoch_day(year: i16, month: u8, day: u8) -> i64 {
    let year = i64::from(year) - i64::from(month <= 2);
    let era = year.div_euclid(400);
    let y = year - era * 400;
    let m = i64::from(month) + if month > 2 { -3 } else { 9 };
    era * 146_097 + y * 365 + y / 4 - y / 100 + (153 * m + 2) / 5 + i64::from(day) - 1 - 719_468
}

pub(super) fn civil(day: i64) -> (i16, u8, u8) {
    let z = day + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = mp + if mp < 10 { 3 } else { -9 };
    ((y + i64::from(m <= 2)) as i16, m as u8, d as u8)
}

pub(super) fn in_group(day: Option<i64>, key: DateGroupKey) -> bool {
    let Some(day) = day else {
        return key == DateGroupKey::Unknown;
    };
    let (y, m, d) = civil(day);
    match key {
        DateGroupKey::Year { year } => year == y,
        DateGroupKey::Month { year, month } => (year, month) == (y, m),
        DateGroupKey::Day { year, month, day } => (year, month, day) == (y, m, d),
        DateGroupKey::Unknown => false,
    }
}

#[derive(Clone, Copy, Default)]
pub(super) struct State {
    /// None selects every work; Some(n) selects the exact leading n of 801 works.
    pub visible: Option<u64>,
    pub date_edited: bool,
}

pub(super) struct Row {
    pub ordinal: u64,
    pub id: String,
}

pub(super) struct Oracle {
    pub rows: Vec<Row>,
}

impl Oracle {
    pub fn new(fixture: &Fixture) -> Result<Self> {
        let rows = fixture
            .identities()?
            .filter_map(|result| match result {
                Ok((ordinal, id)) if ordinal >= WORK_START => Some(Ok(Row { ordinal, id })),
                Ok(_) => None,
                Err(error) => Some(Err(error)),
            })
            .collect::<Result<Vec<_>>>()?;
        require(
            rows.len() as u64 == fixture.work_count(),
            "view map work count differs",
        )?;
        Ok(Self { rows })
    }

    pub fn time(&self, row: &Row, state: State) -> Option<i64> {
        let work = row.ordinal - WORK_START;
        instant(work).map(|value| {
            value
                + if state.date_edited && work == DATE_EDIT_WORK {
                    32 * DAY_MS
                } else {
                    0
                }
        })
    }

    pub fn selected(&self, row: &Row, state: State) -> bool {
        state.visible.is_none_or(|n| row.ordinal - WORK_START < n)
    }

    pub fn matches(&self, row: &Row, zone: Zone, state: State, filter: &DateMemberFilter) -> bool {
        if !self.selected(row, state) {
            return false;
        }
        let instant = self.time(row, state);
        let day = instant.map(|ms| zone.day(ms));
        match filter {
            DateMemberFilter::All => true,
            DateMemberFilter::Group { key } => in_group(day, *key),
            DateMemberFilter::InstantRange { start_ms, end_ms } => {
                instant.is_some_and(|v| (*start_ms..*end_ms).contains(&v))
            }
            DateMemberFilter::CalendarRange { start_day, end_day } => day.is_some_and(|d| {
                start_day.is_none_or(|lo| d >= lo) && end_day.is_none_or(|hi| d < hi)
            }),
            DateMemberFilter::CivilRange { .. } => false,
        }
    }

    /// UUID order matches an empty public member order; explicit ordinal order
    /// is used only for the bounded threshold/retained witnesses.
    pub fn members(
        &self,
        zone: Zone,
        state: State,
        filter: &DateMemberFilter,
        by_ordinal: bool,
    ) -> Vec<&Row> {
        let mut rows: Vec<_> = self
            .rows
            .iter()
            .filter(|r| self.matches(r, zone, state, filter))
            .collect();
        if !by_ordinal {
            rows.sort_unstable_by(|a, b| a.id.cmp(&b.id));
        }
        rows
    }

    pub fn groups(
        &self,
        zone: Zone,
        state: State,
        parent: Option<DateGroupKey>,
    ) -> Vec<DateGroupKey> {
        let mut coordinates = BTreeSet::new();
        let mut unknown = false;
        for row in &self.rows {
            if !self.selected(row, state) {
                continue;
            }
            let Some(ms) = self.time(row, state) else {
                unknown = true;
                continue;
            };
            let day = zone.day(ms);
            if parent.is_some_and(|p| !in_group(Some(day), p)) {
                continue;
            }
            let (y, m, d) = civil(day);
            coordinates.insert(match parent {
                None => (y, 0, 0),
                Some(DateGroupKey::Year { .. }) => (y, m, 0),
                _ => (y, m, d),
            });
        }
        let mut result: Vec<_> = coordinates
            .into_iter()
            .map(|(year, month, day)| {
                if month == 0 {
                    DateGroupKey::Year { year }
                } else if day == 0 {
                    DateGroupKey::Month { year, month }
                } else {
                    DateGroupKey::Day { year, month, day }
                }
            })
            .collect();
        if parent.is_none() && unknown {
            result.push(DateGroupKey::Unknown);
        }
        result
    }

    pub fn distribution(&self) -> Value {
        let mut kinds = [0u64; 17];
        for row in &self.rows {
            kinds[((row.ordinal - WORK_START) % 17) as usize] += 1;
        }
        json!({"date_kind_counts": kinds, "known": kinds[3..].iter().sum::<u64>(),
            "unknown": kinds[..3].iter().sum::<u64>(), "formula": FORMULA,
            "oracle_calendar": "Gregorian arithmetic; UTC/+08:00/US post-2007 DST rules only for 2020..2031 instants",
            "production_calendar": "Jiff 0.2.37; bundled jiff-tzdb 0.1.9; exact TZif identity is bound by production cursors",
            "oracle_memory": "one existing source UUID map work vector; per-case member reference vector/sort outside query timers"})
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formula_missing_null_text_and_three_utc_times_are_distinct() {
        assert_eq!(input_date(0), None);
        assert_eq!(input_date(1), Some(Value::Null));
        assert_eq!(input_date(2), Some(json!("not-a-time")));
        assert_eq!(instant(3), Some(BASE_MS + 3 * DAY_MS + 1_800_000));
        assert_eq!(instant(4102), Some(BASE_MS + 6 * DAY_MS + 59_400_000));
        assert_eq!(instant(8198), Some(BASE_MS + 6 * DAY_MS + 84_600_000));
    }

    #[test]
    fn independent_calendar_covers_leap_day_and_new_york_dst_boundaries() {
        assert_eq!(civil(0), (1970, 1, 1));
        assert_eq!(civil(epoch_day(2020, 2, 29)), (2020, 2, 29));
        let midnight = epoch_day(2020, 3, 9) * DAY_MS;
        assert_eq!(
            Zone::NewYork.day(midnight + 4 * 3_600_000),
            epoch_day(2020, 3, 9)
        );
        let midnight = epoch_day(2020, 11, 2) * DAY_MS;
        assert_eq!(
            Zone::NewYork.day(midnight + 4 * 3_600_000),
            epoch_day(2020, 11, 1)
        );
        assert_eq!(
            Zone::NewYork.day(midnight + 5 * 3_600_000),
            epoch_day(2020, 11, 2)
        );
        assert_eq!(
            Zone::Shanghai.day(BASE_MS + 59_400_000),
            epoch_day(2020, 1, 2)
        );
        assert_eq!(
            Zone::NewYork.day(BASE_MS + 1_800_000),
            epoch_day(2019, 12, 31)
        );
    }
}
