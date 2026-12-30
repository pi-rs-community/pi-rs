use jiff::Timestamp;
use jiff::tz::TimeZone;
use serde::{Deserialize, Serialize};

use crate::{Error, Result};

/// Persist absolute one-shots so reopening never restarts their relative delay.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Schedule {
    Once {
        at: i64,
    },
    Interval {
        milliseconds: i64,
    },
    Cron {
        expression: String,
        timezone: String,
    },
}

impl Schedule {
    pub fn parse(input: &str, timezone: &str, now: i64) -> Result<Self> {
        let input = input.trim();
        let _ = parse_iana_timezone(timezone)?;
        let schedule = if let Some(delay) = input.strip_prefix("in ") {
            Self::Once {
                at: now
                    .checked_add(duration_ms(delay)?)
                    .ok_or_else(|| Error::Invalid("date overflow".into()))?,
            }
        } else if let Some(interval) = input.strip_prefix("every ") {
            Self::Interval {
                milliseconds: duration_ms(interval)?,
            }
        } else if let Ok(at) = input.parse::<Timestamp>() {
            let at_ms = at.as_millisecond();
            if at_ms <= now {
                return Err(Error::Invalid(
                    "one-shot timestamp must be in the future".into(),
                ));
            }
            Self::Once { at: at_ms }
        } else {
            if input.split_whitespace().count() != 5 {
                return Err(Error::Invalid(
                    "use 'in 30m', 'every 2h', an RFC3339 timestamp, or a five-field cron expression"
                        .into(),
                ));
            }
            Self::Cron {
                expression: input.into(),
                timezone: timezone.trim().into(),
            }
        };
        schedule.next(now)?;
        Ok(schedule)
    }

    pub fn next(&self, now: i64) -> Result<i64> {
        match self {
            Self::Once { at } => Ok(*at),
            Self::Interval { milliseconds } if *milliseconds >= 1000 => now
                .checked_add(*milliseconds)
                .ok_or_else(|| Error::Invalid("interval overflow".into())),
            Self::Interval { .. } => Err(Error::Invalid(
                "interval must be at least one second".into(),
            )),
            Self::Cron {
                expression,
                timezone,
            } => {
                let cron = PosixCron::parse(expression)?;
                let tz = parse_iana_timezone(timezone)?;
                cron.next_after_ms(&tz, now)
            }
        }
    }

    pub fn recurring(&self) -> bool {
        !matches!(self, Self::Once { .. })
    }
}

fn parse_iana_timezone(timezone: &str) -> Result<TimeZone> {
    let trimmed = timezone.trim();
    if trimmed.is_empty() {
        return Err(Error::Invalid("invalid IANA timezone".into()));
    }
    TimeZone::get(trimmed).map_err(|_| Error::Invalid("invalid IANA timezone".into()))
}

struct PosixCron {
    minutes: u64,
    hours: u32,
    days_of_month: u32,
    months: u16,
    days_of_week: u8,
    dom_is_wildcard: bool,
    dow_is_wildcard: bool,
}

const MONTH_NAMES: &[(&str, u8)] = &[
    ("jan", 1),
    ("feb", 2),
    ("mar", 3),
    ("apr", 4),
    ("may", 5),
    ("jun", 6),
    ("jul", 7),
    ("aug", 8),
    ("sep", 9),
    ("oct", 10),
    ("nov", 11),
    ("dec", 12),
];

const WEEKDAY_NAMES: &[(&str, u8)] = &[
    ("sun", 0),
    ("mon", 1),
    ("tue", 2),
    ("wed", 3),
    ("thu", 4),
    ("fri", 5),
    ("sat", 6),
];

const MAX_DAYS_PER_MONTH: [u8; 13] = [0, 31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];

impl PosixCron {
    fn parse(expression: &str) -> Result<Self> {
        let fields: Vec<&str> = expression.split_whitespace().collect();
        if fields.len() != 5 {
            return Err(Error::Invalid(
                "cron expression must have exactly five whitespace-separated fields".into(),
            ));
        }

        let minutes = parse_cron_field(fields[0], 0, 59, &[], false, "minute")?;
        let hours = parse_cron_field(fields[1], 0, 23, &[], false, "hour")? as u32;
        let days_of_month = parse_cron_field(fields[2], 1, 31, &[], false, "day-of-month")? as u32;
        let months = parse_cron_field(fields[3], 1, 12, MONTH_NAMES, false, "month")? as u16;
        let days_of_week =
            parse_cron_field(fields[4], 0, 7, WEEKDAY_NAMES, true, "day-of-week")? as u8;

        let dom_is_wildcard = fields[2] == "*";
        let dow_is_wildcard = fields[4] == "*";

        // Reject statically impossible month/day combinations (e.g. `0 0 31 2 *`) when
        // day-of-week cannot independently satisfy POSIX OR semantics.
        if dow_is_wildcard {
            let mut reachable = false;
            for month in 1_u8..=12 {
                if (months & (1_u16 << month)) != 0 {
                    let valid_dom_mask =
                        ((1_u64 << (MAX_DAYS_PER_MONTH[month as usize] + 1)) - 1) & !1_u64;
                    if (u64::from(days_of_month) & valid_dom_mask) != 0 {
                        reachable = true;
                        break;
                    }
                }
            }
            if !reachable {
                return Err(Error::Invalid(
                    "cron day-of-month never occurs in any selected month".into(),
                ));
            }
        }

        Ok(Self {
            minutes,
            hours,
            days_of_month,
            months,
            days_of_week,
            dom_is_wildcard,
            dow_is_wildcard,
        })
    }

    fn matches_date(&self, date: jiff::civil::Date) -> bool {
        if (self.months & (1_u16 << (date.month() as u8))) == 0 {
            return false;
        }
        let dom_match = (self.days_of_month & (1_u32 << (date.day() as u8))) != 0;
        let dow = weekday_sunday_zero(date.weekday());
        let dow_match = (self.days_of_week & (1_u8 << dow)) != 0;
        if !self.dom_is_wildcard && !self.dow_is_wildcard {
            dom_match || dow_match
        } else {
            dom_match && dow_match
        }
    }

    fn next_after_ms(&self, tz: &TimeZone, now_ms: i64) -> Result<i64> {
        let now_ts = Timestamp::from_millisecond(now_ms)
            .map_err(|_| Error::Invalid("timestamp out of range".into()))?;
        let now_date = now_ts.to_zoned_datetime(tz.clone()).date();
        // Start one civil day earlier so negative-offset midnight DST folds cannot be missed.
        let mut date = now_date.yesterday().unwrap_or(now_date);
        let mut best_ms: Option<i64> = None;
        let mut checked_extra_day_after_hit = false;

        // 8 years easily spans non-leap centurial gaps and 4-year Feb 29 cycles.
        for _ in 0..=2_930 {
            if self.matches_date(date) {
                self.collect_day_earliest_after(tz, date, now_ms, &mut best_ms);
            }
            if best_ms.is_some() && date >= now_date {
                if checked_extra_day_after_hit {
                    break;
                }
                checked_extra_day_after_hit = true;
            }
            let Ok(next_date) = date.tomorrow() else {
                break;
            };
            date = next_date;
        }

        best_ms.ok_or_else(|| {
            Error::Invalid("cron expression has no matching occurrence within 8 years".into())
        })
    }

    fn collect_day_earliest_after(
        &self,
        tz: &TimeZone,
        date: jiff::civil::Date,
        now_ms: i64,
        best_ms: &mut Option<i64>,
    ) {
        let mut hours_mask = self.hours;
        while hours_mask != 0 {
            let hour = hours_mask.trailing_zeros() as i8;
            hours_mask &= hours_mask - 1;

            let mut mins_mask = self.minutes;
            while mins_mask != 0 {
                let minute = mins_mask.trailing_zeros() as i8;
                mins_mask &= mins_mask - 1;

                let civil_dt = date.at(hour, minute, 0, 0);
                match tz.to_ambiguous_timestamp(civil_dt).offset() {
                    jiff::tz::AmbiguousOffset::Unambiguous { offset } => {
                        if let Ok(ts) = offset.to_timestamp(civil_dt) {
                            consider_candidate(ts.as_millisecond(), now_ms, best_ms);
                        }
                    }
                    jiff::tz::AmbiguousOffset::Gap { .. } => {
                        // Non-existent local wall-clock minute during spring-forward gap: skip.
                    }
                    jiff::tz::AmbiguousOffset::Fold { before, after } => {
                        if let Ok(ts_before) = before.to_timestamp(civil_dt) {
                            consider_candidate(ts_before.as_millisecond(), now_ms, best_ms);
                        }
                        if let Ok(ts_after) = after.to_timestamp(civil_dt) {
                            consider_candidate(ts_after.as_millisecond(), now_ms, best_ms);
                        }
                    }
                }
            }
        }
    }

    #[cfg(test)]
    fn matches_zoned(&self, zoned: &jiff::ZonedDateTime) -> bool {
        zoned.second() == 0
            && (self.minutes & (1_u64 << (zoned.minute() as u8))) != 0
            && (self.hours & (1_u32 << (zoned.hour() as u8))) != 0
            && self.matches_date(zoned.date())
    }
}

fn consider_candidate(candidate_ms: i64, now_ms: i64, best_ms: &mut Option<i64>) {
    if candidate_ms > now_ms {
        *best_ms = Some(best_ms.map_or(candidate_ms, |cur| cur.min(candidate_ms)));
    }
}

fn weekday_sunday_zero(weekday: jiff::civil::Weekday) -> u8 {
    match weekday {
        jiff::civil::Weekday::Sunday => 0,
        jiff::civil::Weekday::Monday => 1,
        jiff::civil::Weekday::Tuesday => 2,
        jiff::civil::Weekday::Wednesday => 3,
        jiff::civil::Weekday::Thursday => 4,
        jiff::civil::Weekday::Friday => 5,
        jiff::civil::Weekday::Saturday => 6,
    }
}

fn parse_cron_field(
    raw: &str,
    min: u8,
    max: u8,
    names: &[(&str, u8)],
    fold_7_to_0: bool,
    field_label: &str,
) -> Result<u64> {
    if raw.is_empty() {
        return Err(Error::Invalid(format!("empty cron {field_label} field")));
    }
    let mut mask = 0_u64;
    for item in raw.split(',') {
        if item.is_empty() {
            return Err(Error::Invalid(format!(
                "empty list item in cron {field_label} field"
            )));
        }
        let (range_part, step_opt) = match item.split_once('/') {
            Some((lhs, rhs)) => {
                let step: u8 = rhs.parse().ok().filter(|s| *s > 0).ok_or_else(|| {
                    Error::Invalid(format!("invalid step '{rhs}' in cron {field_label} field"))
                })?;
                (lhs, Some(step))
            }
            None => (item, None),
        };
        let (lo, hi) = if range_part == "*" {
            (min, max)
        } else if let Some((start_s, end_s)) = range_part.split_once('-') {
            let start = parse_cron_atom(start_s, min, max, names, field_label)?;
            let end = parse_cron_atom(end_s, min, max, names, field_label)?;
            if start > end {
                return Err(Error::Invalid(format!(
                    "descending range '{range_part}' in cron {field_label} field"
                )));
            }
            (start, end)
        } else {
            let single = parse_cron_atom(range_part, min, max, names, field_label)?;
            if step_opt.is_some() {
                (single, max)
            } else {
                (single, single)
            }
        };
        let step = step_opt.unwrap_or(1);
        let mut cur = lo;
        loop {
            let bit = if fold_7_to_0 && cur == 7 { 0 } else { cur };
            mask |= 1_u64 << bit;
            match cur.checked_add(step) {
                Some(next) if next <= hi => cur = next,
                _ => break,
            }
        }
    }
    if mask == 0 {
        return Err(Error::Invalid(format!(
            "cron {field_label} field matched no values"
        )));
    }
    Ok(mask)
}

fn parse_cron_atom(
    token: &str,
    min: u8,
    max: u8,
    names: &[(&str, u8)],
    field_label: &str,
) -> Result<u8> {
    if token.is_empty() {
        return Err(Error::Invalid(format!(
            "empty value in cron {field_label} field"
        )));
    }
    let val = if let Ok(num) = token.parse::<u8>() {
        num
    } else {
        let lower = token.to_ascii_lowercase();
        names
            .iter()
            .find_map(|(name, v)| (*name == lower).then_some(*v))
            .ok_or_else(|| {
                Error::Invalid(format!(
                    "invalid value '{token}' in cron {field_label} field"
                ))
            })?
    };
    if val < min || val > max {
        return Err(Error::Invalid(format!(
            "value '{token}' out of range {min}..={max} in cron {field_label} field"
        )));
    }
    Ok(val)
}

fn duration_ms(input: &str) -> Result<i64> {
    let input = input.trim();
    let (number, multiplier) = match input.as_bytes().last() {
        Some(b's') => (&input[..input.len() - 1], 1000_i64),
        Some(b'm') => (&input[..input.len() - 1], 60_000),
        Some(b'h') => (&input[..input.len() - 1], 3_600_000),
        Some(b'd') => (&input[..input.len() - 1], 86_400_000),
        _ => {
            return Err(Error::Invalid(
                "duration needs a positive integer and s/m/h/d suffix".into(),
            ));
        }
    };
    number
        .trim()
        .parse::<i64>()
        .ok()
        .filter(|n| *n > 0)
        .and_then(|n| n.checked_mul(multiplier))
        .ok_or_else(|| Error::Invalid("invalid or overflowing duration".into()))
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn ts(rfc3339: &str) -> i64 {
        rfc3339.parse::<Timestamp>().unwrap().as_millisecond()
    }

    #[test]
    fn relative_times_and_cron_timezone_are_unambiguous() {
        let now = ts("2026-09-08T00:00:00Z");
        assert_eq!(
            Schedule::parse("in 30m", "UTC", now)
                .unwrap()
                .next(now)
                .unwrap(),
            now + 1_800_000
        );
        assert_eq!(
            Schedule::parse("every 2h", "UTC", now)
                .unwrap()
                .next(now)
                .unwrap(),
            now + 7_200_000
        );
        assert_eq!(
            Schedule::parse("0 9 * * *", "Asia/Shanghai", now)
                .unwrap()
                .next(now)
                .unwrap(),
            now + 3_600_000
        );
        for input in [
            "in 0m",
            "every -1h",
            "every 999999999999999999d",
            "* * *",
            "2020-01-01T00:00:00Z",
        ] {
            assert!(Schedule::parse(input, "UTC", now).is_err(), "{input}");
        }
        assert!(Schedule::parse("0 9 * * *", "nonsense", now).is_err());
    }

    #[test]
    fn posix_cron_handles_dst_gaps_folds_leap_day_or_semantics_and_named_fields() {
        // 1. DST spring-forward in America/New_York on 2026-03-08 (02:00 -> 03:00 skipped):
        //    `30 2 * * *` has no valid 02:30 wall-clock instant on 2026-03-08, so next is 2026-03-09T02:30:00-04:00.
        let before_gap = ts("2026-03-08T01:00:00-05:00");
        let gap_sched = Schedule::parse("30 2 * * *", "America/New_York", before_gap).unwrap();
        assert_eq!(
            gap_sched.next(before_gap).unwrap(),
            ts("2026-03-09T02:30:00-04:00")
        );

        // 2. DST fall-back in America/New_York on 2026-11-01 (01:30 occurs at -04:00 then -05:00):
        let before_fold = ts("2026-11-01T00:15:00-04:00");
        let fold_sched = Schedule::parse("30 1 * * *", "America/New_York", before_fold).unwrap();
        let first_fold = fold_sched.next(before_fold).unwrap();
        assert_eq!(first_fold, ts("2026-11-01T01:30:00-04:00"));
        let after_first_fold = fold_sched.next(first_fold).unwrap();
        assert_eq!(after_first_fold, ts("2026-11-01T01:30:00-05:00"));

        // 3. Leap-day `0 0 29 2 *` crosses non-leap 2027 to 2028-02-29T00:00:00Z.
        let non_leap = ts("2026-03-01T00:00:00Z");
        let leap_sched = Schedule::parse("0 0 29 2 *", "UTC", non_leap).unwrap();
        assert_eq!(
            leap_sched.next(non_leap).unwrap(),
            ts("2028-02-29T00:00:00Z")
        );
        // Impossible static date `0 0 31 2 *` fails validation cleanly.
        assert!(Schedule::parse("0 0 31 2 *", "UTC", non_leap).is_err());

        // 4. POSIX `dom` + `dow` OR-semantics when neither field is `*`: `0 0 13 * 5` (13th OR Friday).
        //    2026-09-08 is Tuesday -> Friday 2026-09-11 matches via `dow = 5`, then Sunday 2026-09-13 matches via `dom = 13`!
        let tue = ts("2026-09-08T12:00:00Z");
        let or_sched = Schedule::parse("0 0 13 * 5", "UTC", tue).unwrap();
        let fri_11 = or_sched.next(tue).unwrap();
        assert_eq!(fri_11, ts("2026-09-11T00:00:00Z"));
        let sun_13 = or_sched.next(fri_11).unwrap();
        assert_eq!(sun_13, ts("2026-09-13T00:00:00Z"));

        // 5. Named months, named weekdays (`JAN-DEC`, `SUN-SAT`), step ranges, and `7` as Sunday.
        let named = Schedule::parse("*/15 9-17/4 * sep-dec mon,fri,7", "UTC", tue).unwrap();
        assert_eq!(named.next(tue).unwrap(), ts("2026-09-11T09:00:00Z"));
        let sunday_7 = Schedule::parse("0 8 * * 7", "UTC", fri_11).unwrap();
        assert_eq!(sunday_7.next(fri_11).unwrap(), ts("2026-09-13T08:00:00Z"));
    }

    fn arb_cron_field(min: u8, max: u8) -> impl Strategy<Value = String> {
        prop_oneof![
            Just("*".to_owned()),
            (1_u8..=5).prop_map(|step| format!("*/{step}")),
            (min..=max).prop_map(|v| v.to_string()),
            (min..=max, min..=max, 1_u8..=4).prop_map(|(a, b, step)| {
                let (lo, hi) = if a <= b { (a, b) } else { (b, a) };
                format!("{lo}-{hi}/{step}")
            }),
            (min..=max, min..=max).prop_map(|(a, b)| format!("{a},{b}")),
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]
        #[test]
        fn proptest_valid_cron_always_finds_strictly_future_matching_wall_clock_instant(
            min_f in arb_cron_field(0, 59),
            hour_f in arb_cron_field(0, 23),
            dom_f in arb_cron_field(1, 28),
            mon_f in arb_cron_field(1, 12),
            dow_f in arb_cron_field(0, 7),
            tz_name in prop_oneof![
                Just("UTC"),
                Just("Asia/Shanghai"),
                Just("America/New_York"),
                Just("Asia/Kolkata"),
            ],
            offset_mins in 0_i64..600_000,
        ) {
            let expr = format!("{min_f} {hour_f} {dom_f} {mon_f} {dow_f}");
            let base_ms = ts("2026-01-01T00:00:00Z") + offset_mins * 60_000;
            let cron = PosixCron::parse(&expr).unwrap();
            let tz = parse_iana_timezone(tz_name).unwrap();
            let next_ms = cron.next_after_ms(&tz, base_ms).unwrap();
            prop_assert!(next_ms > base_ms, "next_ms ({next_ms}) must exceed base_ms ({base_ms}) for `{expr}`");
            let zoned = Timestamp::from_millisecond(next_ms).unwrap().to_zoned_datetime(tz);
            prop_assert_eq!(zoned.second(), 0);
            prop_assert!(cron.matches_zoned(&zoned), "next zoned instant {zoned} did not match `{expr}`");
        }
    }
}
