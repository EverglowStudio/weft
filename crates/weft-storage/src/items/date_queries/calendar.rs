//! Bounded civil constants, intersected with actual UTC offset segments.
use super::*;
use jiff::{
    Timestamp,
    civil::Date,
    tz::{Offset, TimeZone, TimeZoneDatabase},
};

const DAY_MS: i64 = 86_400_000;
pub(super) const MAX_BUCKETS: usize = 32;
pub(super) const MAX_BATCHES: usize = 4;
const MAX_BOUNDARY_TRANSITIONS: usize = 128;

#[derive(Clone)]
pub(super) struct Calendar {
    pub zone: TimeZone,
    pub identity: String,
}

#[derive(Clone, Debug)]
pub(super) struct Bucket {
    pub key: DateGroupKey,
    pub range: CalendarRange,
}

#[derive(Clone, Debug)]
pub(super) struct CalendarRange {
    pub start_day: i64,
    pub end_day: i64,
    pub instants: Vec<(i64, i64)>,
}

impl CalendarRange {
    pub fn intervals(&self) -> impl Iterator<Item = (i32, i64, i64)> {
        std::iter::once((1, self.start_day, self.end_day))
            .chain(self.instants.iter().map(|&(lo, hi)| (0, lo, hi)))
    }
}

impl Calendar {
    pub fn new(zone: &DateTimeZone) -> ItemResult<Self> {
        let (zone, identity) = match zone {
            DateTimeZone::Named { name } => {
                if name.is_empty() || name.len() > 128 {
                    return Err(ItemError::InvalidPage);
                }
                let (canonical, tzif) = jiff_tzdb::get(name).ok_or(ItemError::InvalidPage)?;
                let zone = TimeZoneDatabase::bundled()
                    .get(canonical)
                    .map_err(|_| ItemError::InvalidPage)?;
                (
                    zone,
                    format!(
                        "jiff-0.2.37/tzdb-0.1.9/{}/{}/{}",
                        jiff_tzdb::VERSION.unwrap_or("unspecified"),
                        canonical,
                        blake3::hash(tzif)
                    ),
                )
            }
            DateTimeZone::Fixed { seconds } => {
                let offset = Offset::from_seconds(*seconds).map_err(|_| ItemError::InvalidPage)?;
                (
                    TimeZone::fixed(offset),
                    format!("jiff-0.2.37/fixed/{seconds}"),
                )
            }
        };
        Ok(Self { zone, identity })
    }

    pub fn instant_day(&self, millis: i64) -> ItemResult<i64> {
        let instant = Timestamp::from_millisecond(millis).map_err(|_| ItemError::InvalidPage)?;
        epoch_day(instant.to_zoned(self.zone.clone()).date())
    }

    pub fn instant_extent(&self, millis: i64) -> ItemResult<(i64, i64)> {
        self.instant_day(millis)?;
        // UTC order is not local-date order across midnight/year rollbacks.
        // A constant offset envelope around SQL extrema includes intermediate
        // local dates even when both endpoint dates happen to be later.
        let shifted = |offset: Offset| -> ItemResult<i64> {
            let day = millis
                .checked_add(i64::from(offset.seconds()) * 1000)
                .ok_or(ItemError::InvalidPage)?
                .div_euclid(DAY_MS);
            from_day(day)?;
            Ok(day)
        };
        Ok((shifted(Offset::MIN)?, shifted(Offset::MAX)?))
    }

    pub fn bucket(&self, key: DateGroupKey) -> ItemResult<Bucket> {
        Ok(Bucket {
            key,
            range: self.bucket_range(key)?,
        })
    }

    pub fn bucket_range(&self, key: DateGroupKey) -> ItemResult<CalendarRange> {
        let (start, end) = day_bounds(key)?;
        self.range(Some(start), Some(end))
    }

    pub fn range(&self, start: Option<i64>, end: Option<i64>) -> ItemResult<CalendarRange> {
        if (start.is_none() && end.is_none())
            || matches!((start, end), (Some(lo), Some(hi)) if lo >= hi)
        {
            return Err(ItemError::InvalidPage);
        }
        for boundary in [start, end].into_iter().flatten() {
            from_day(boundary)?;
        }
        let start_day = start.unwrap_or(epoch_day(Date::MIN)?);
        let end_day = end.unwrap_or(epoch_day(Date::MAX)? + 1);
        let civil_lo = start_day
            .checked_mul(DAY_MS)
            .ok_or(ItemError::InvalidPage)?;
        let civil_hi = end_day.checked_mul(DAY_MS).ok_or(ItemError::InvalidPage)?;
        let min_ms = Timestamp::MIN.as_millisecond();
        // Exact integer millisecond instants include the final supported ms.
        // The exclusive sentinel is never converted into a Timestamp.
        let end_ms = Timestamp::MAX.as_millisecond() + 1;
        let clamp = |value: i64| std::cmp::min(end_ms, std::cmp::max(min_ms, value));
        let min_offset = i64::from(Offset::MIN.seconds()) * 1000;
        let max_offset = i64::from(Offset::MAX.seconds()) * 1000;
        // An explicit civil boundary can only be crossed within this offset
        // envelope. Outside it, membership is independent of every transition.
        let (lo, inside_lo) = if start.is_some() {
            (clamp(civil_lo - max_offset), clamp(civil_lo - min_offset))
        } else {
            (min_ms, min_ms)
        };
        let (inside_hi, hi) = if end.is_some() {
            (clamp(civil_hi - max_offset), clamp(civil_hi - min_offset))
        } else {
            (end_ms, end_ms)
        };
        let mut intervals = Vec::new();
        if inside_lo < inside_hi {
            self.intersect_window(&mut intervals, civil_lo, civil_hi, lo, inside_lo)?;
            push_interval(&mut intervals, inside_lo, inside_hi);
            self.intersect_window(&mut intervals, civil_lo, civil_hi, inside_hi, hi)?;
        } else {
            // Overlapping boundary envelopes describe a short range. Traverse
            // their union once, never a long span of intervening history.
            self.intersect_window(&mut intervals, civil_lo, civil_hi, lo, hi)?;
        }
        Ok(CalendarRange {
            start_day,
            end_day,
            instants: intervals,
        })
    }

    fn intersect_window(
        &self,
        intervals: &mut Vec<(i64, i64)>,
        civil_lo: i64,
        civil_hi: i64,
        lo: i64,
        hi: i64,
    ) -> ItemResult<()> {
        if lo >= hi {
            return Ok(());
        }
        let beginning = Timestamp::from_millisecond(lo).map_err(|_| ItemError::InvalidPage)?;
        let mut offset = self.zone.to_offset(beginning);
        let mut lo = lo;
        let mut transitions = 0;
        // following is strictly after `beginning`; to_offset already includes
        // a transition at the window start. Work is bounded by two boundary
        // windows (each <52h, or their <104h union), regardless of span in years.
        for transition in self.zone.following(beginning) {
            let at = transition.timestamp().as_millisecond();
            if at >= hi {
                break;
            }
            transitions += 1;
            if transitions > MAX_BOUNDARY_TRANSITIONS {
                return Err(ItemError::Capacity);
            }
            intersect(intervals, civil_lo, civil_hi, lo, at, offset);
            lo = at;
            offset = transition.offset();
        }
        intersect(intervals, civil_lo, civil_hi, lo, hi, offset);
        Ok(())
    }
}

fn intersect(result: &mut Vec<(i64, i64)>, c0: i64, c1: i64, u0: i64, u1: i64, offset: Offset) {
    let offset = i64::from(offset.seconds()) * 1000;
    let lo = std::cmp::max(u0, c0 - offset);
    let hi = std::cmp::min(u1, c1 - offset);
    push_interval(result, lo, hi);
}

fn push_interval(result: &mut Vec<(i64, i64)>, lo: i64, hi: i64) {
    if lo >= hi {
        return;
    }
    if let Some(last) = result.last_mut().filter(|last| last.1 == lo) {
        last.1 = hi;
    } else {
        result.push((lo, hi));
    }
}

pub(super) fn date(year: i16, month: u8, day: u8) -> ItemResult<Date> {
    let month = i8::try_from(month).map_err(|_| ItemError::InvalidPage)?;
    let day = i8::try_from(day).map_err(|_| ItemError::InvalidPage)?;
    Date::new(year, month, day).map_err(|_| ItemError::InvalidPage)
}

pub(super) fn epoch_day(date: Date) -> ItemResult<i64> {
    // Civil arithmetic covers Date::MIN/MAX without inventing an instant for
    // a date-only fact or narrowing it to the supported Timestamp domain.
    Ok(i64::from(
        date.since(Date::constant(1970, 1, 1))
            .map_err(|_| ItemError::InvalidPage)?
            .get_days(),
    ))
}

pub(super) fn from_day(day: i64) -> ItemResult<Date> {
    Date::constant(1970, 1, 1)
        .checked_add(
            jiff::Span::new()
                .try_days(day)
                .map_err(|_| ItemError::InvalidPage)?,
        )
        .map_err(|_| ItemError::InvalidPage)
}

pub(super) fn bounds(key: DateGroupKey) -> ItemResult<(Date, Date)> {
    let start = match key {
        DateGroupKey::Year { year } => date(year, 1, 1)?,
        DateGroupKey::Month { year, month } => date(year, month, 1)?,
        DateGroupKey::Day { year, month, day } => date(year, month, day)?,
        DateGroupKey::Unknown => return Err(ItemError::InvalidPage),
    };
    use jiff::ToSpan;
    let span = match key {
        DateGroupKey::Year { .. } => 1.year(),
        DateGroupKey::Month { .. } => 1.month(),
        DateGroupKey::Day { .. } => 1.day(),
        DateGroupKey::Unknown => return Err(ItemError::InvalidPage),
    };
    Ok((
        start,
        start
            .checked_add(span)
            .map_err(|_| ItemError::InvalidPage)?,
    ))
}

pub(super) fn day_bounds(key: DateGroupKey) -> ItemResult<(i64, i64)> {
    let (start, end) = bounds(key)?;
    Ok((epoch_day(start)?, epoch_day(end)?))
}

pub(super) fn key_at(day: i64, granularity: DateGranularity) -> ItemResult<DateGroupKey> {
    let date = from_day(day)?;
    Ok(match granularity {
        DateGranularity::Year => DateGroupKey::Year { year: date.year() },
        DateGranularity::Month => DateGroupKey::Month {
            year: date.year(),
            month: date.month() as u8,
        },
        DateGranularity::Day => DateGroupKey::Day {
            year: date.year(),
            month: date.month() as u8,
            day: date.day() as u8,
        },
    })
}

pub(super) fn next(key: DateGroupKey, direction: ItemSortDirection) -> ItemResult<DateGroupKey> {
    let (lo, hi) = bounds(key)?;
    let granularity = match key {
        DateGroupKey::Year { .. } => DateGranularity::Year,
        DateGroupKey::Month { .. } => DateGranularity::Month,
        DateGroupKey::Day { .. } => DateGranularity::Day,
        DateGroupKey::Unknown => return Err(ItemError::InvalidPage),
    };
    let day = if direction == ItemSortDirection::Asc {
        hi
    } else {
        lo.yesterday().map_err(|_| ItemError::InvalidPage)?
    };
    key_at(epoch_day(day)?, granularity)
}

pub(super) fn parent_bounds(request: &DateGroupRequest) -> ItemResult<Option<(i64, i64)>> {
    match (request.granularity, request.parent) {
        (DateGranularity::Year, None) => Ok(None),
        (DateGranularity::Month, Some(key @ DateGroupKey::Year { .. }))
        | (DateGranularity::Day, Some(key @ DateGroupKey::Month { .. })) => {
            let (lo, hi) = day_bounds(key)?;
            Ok(Some((lo, hi - 1)))
        }
        _ => Err(ItemError::InvalidPage),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn zone(name: &str) -> Calendar {
        Calendar::new(&DateTimeZone::Named { name: name.into() }).unwrap()
    }
    fn day(year: i16, month: u8, day: u8) -> DateGroupKey {
        DateGroupKey::Day { year, month, day }
    }
    #[test]
    fn daylight_saving_and_skipped_days_use_real_transitions() {
        let ny = zone("America/New_York");
        for (key, hours) in [(day(2026, 3, 8), 23), (day(2026, 11, 1), 25)] {
            let b = ny.bucket(key).unwrap();
            assert_eq!(
                b.range.instants.iter().map(|(lo, hi)| hi - lo).sum::<i64>(),
                hours * 3_600_000
            );
        }
        let skipped = zone("Pacific/Apia").bucket(day(2011, 12, 30)).unwrap();
        assert!(skipped.range.instants.is_empty());
        assert_eq!(skipped.range.end_day - skipped.range.start_day, 1);
    }
    #[test]
    fn midnight_rollback_intersects_both_sides_and_can_be_disjoint() {
        let calendar = zone("America/St_Johns");
        // In 1988 the 00:01 transition fell back two hours into the previous day.
        let b = calendar.bucket(day(1988, 10, 29)).unwrap();
        assert_eq!(b.range.instants.len(), 2);
        assert!(b.range.instants[0].1 < b.range.instants[1].0);
        assert_eq!(
            b.range.instants.iter().map(|(lo, hi)| hi - lo).sum::<i64>(),
            93_540_000
        );
    }
    fn ordinal(value: &str) -> i64 {
        epoch_day(value.parse::<Date>().unwrap()).unwrap()
    }
    fn ms(value: &str) -> i64 {
        value.parse::<Timestamp>().unwrap().as_millisecond()
    }
    #[test]
    fn calendar_ranges_preserve_skipped_and_repeated_boundary_dates() {
        let apia = zone("Pacific/Apia");
        let skipped = ordinal("2011-12-30");
        assert!(
            apia.range(Some(skipped), Some(skipped + 1))
                .unwrap()
                .instants
                .is_empty()
        );
        assert_eq!(
            apia.range(Some(skipped), None).unwrap().instants,
            vec![(
                ms("2011-12-30T10:00:00Z"),
                Timestamp::MAX.as_millisecond() + 1
            )]
        );
        assert_eq!(
            apia.range(None, Some(skipped)).unwrap().instants,
            vec![(Timestamp::MIN.as_millisecond(), ms("2011-12-30T10:00:00Z"))]
        );

        let rollback = zone("America/St_Johns");
        let boundary = ordinal("1988-10-30");
        assert_eq!(
            rollback.range(Some(boundary), None).unwrap().instants,
            vec![
                (ms("1988-10-30T01:30:00Z"), ms("1988-10-30T01:31:00Z")),
                (
                    ms("1988-10-30T03:30:00Z"),
                    Timestamp::MAX.as_millisecond() + 1
                ),
            ]
        );
        assert_eq!(
            rollback.range(None, Some(boundary)).unwrap().instants,
            vec![
                (Timestamp::MIN.as_millisecond(), ms("1988-10-30T01:30:00Z")),
                (ms("1988-10-30T01:31:00Z"), ms("1988-10-30T03:30:00Z")),
            ]
        );
    }
    #[test]
    fn calendar_ranges_keep_long_interiors_continuous_and_support_domain_edges() {
        let ny = zone("America/New_York");
        let start = ordinal("2026-06-01");
        assert_eq!(
            ny.range(Some(start), None).unwrap().instants,
            vec![(
                ms("2026-06-01T04:00:00Z"),
                Timestamp::MAX.as_millisecond() + 1
            )]
        );
        assert_eq!(
            ny.range(Some(start), Some(ordinal("9999-12-30")))
                .unwrap()
                .instants,
            vec![(ms("2026-06-01T04:00:00Z"), ms("9999-12-30T05:00:00Z"))]
        );
        assert_eq!(
            ny.range(None, Some(start)).unwrap().instants,
            vec![(Timestamp::MIN.as_millisecond(), ms("2026-06-01T04:00:00Z"))]
        );
        let all_supported = ny.range(Some(epoch_day(Date::MIN).unwrap()), None).unwrap();
        assert_eq!(
            all_supported.instants,
            vec![(
                Timestamp::MIN.as_millisecond(),
                Timestamp::MAX.as_millisecond() + 1
            )]
        );
        assert_eq!(all_supported.start_day, epoch_day(Date::MIN).unwrap());
        assert_eq!(all_supported.end_day, epoch_day(Date::MAX).unwrap() + 1);
        for seconds in [Offset::MIN.seconds(), Offset::MAX.seconds()] {
            let fixed = Calendar::new(&DateTimeZone::Fixed { seconds }).unwrap();
            assert_eq!(
                fixed.range(Some(start), None).unwrap().instants,
                vec![(
                    start * DAY_MS - i64::from(seconds) * 1000,
                    Timestamp::MAX.as_millisecond() + 1
                )]
            );
        }
    }
    #[test]
    fn calendar_range_bounds_use_civil_arithmetic_and_reject_invalid_requests() {
        for date in [Date::MIN, Date::MAX, Date::constant(1970, 1, 1)] {
            assert_eq!(from_day(epoch_day(date).unwrap()).unwrap(), date);
        }
        let calendar = zone("Asia/Shanghai");
        for (start, end) in [
            (None, None),
            (Some(1), Some(1)),
            (Some(2), Some(1)),
            (Some(i64::MIN), None),
            (None, Some(i64::MAX)),
            (Some(epoch_day(Date::MIN).unwrap() - 1), None),
            (None, Some(epoch_day(Date::MAX).unwrap() + 1)),
        ] {
            assert!(matches!(
                calendar.range(start, end),
                Err(ItemError::InvalidPage)
            ));
        }
    }
    #[test]
    fn civil_epoch_boundaries_and_overflow_are_explicit() {
        assert_eq!(epoch_day(date(1970, 1, 1).unwrap()).unwrap(), 0);
        assert_eq!(epoch_day(date(1969, 12, 31).unwrap()).unwrap(), -1);
        assert!(from_day(i64::MAX).is_err());
        assert!(zone("Asia/Shanghai").instant_day(i64::MIN).is_err());
        assert!(zone("Asia/Shanghai").bucket(day(9999, 12, 31)).is_err());
        assert_eq!(
            next(day(2024, 2, 29), ItemSortDirection::Asc).unwrap(),
            day(2024, 3, 1)
        );
        assert_eq!(
            next(
                DateGroupKey::Month {
                    year: 2026,
                    month: 12
                },
                ItemSortDirection::Asc
            )
            .unwrap(),
            DateGroupKey::Month {
                year: 2027,
                month: 1
            }
        );
    }
}
