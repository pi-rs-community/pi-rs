use jiff::civil::Date;
use jiff::tz::{AmbiguousOffset, Offset, TimeZone};
use jiff::{Span, Timestamp, Unit};

use crate::config::{BudgetRule, WindowRule};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BudgetTimezone {
    Local,
    Iana(TimeZone),
}

impl BudgetTimezone {
    fn to_time_zone(&self) -> TimeZone {
        match self {
            Self::Local => TimeZone::system(),
            Self::Iana(tz) => tz.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActiveCycle {
    pub start_ms: i64,
    pub end_exclusive_ms: i64,
    pub start_label: String,
    pub end_label: String,
    pub window_bounds: Option<(i64, i64)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResolvedCycle {
    Scheduled {
        starts_at_ms: i64,
        start_label: String,
    },
    Active(ActiveCycle),
    Expired {
        starts_at_ms: i64,
        ended_label: String,
    },
}

pub fn resolve_timezone(timezone: Option<&str>) -> Result<BudgetTimezone, String> {
    match timezone {
        None => Ok(BudgetTimezone::Local),
        Some(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Err("timezone must not be empty when specified".to_string());
            }
            TimeZone::get(trimmed)
                .map(BudgetTimezone::Iana)
                .map_err(|_| format!("unknown IANA timezone '{trimmed}'"))
        }
    }
}

pub fn resolve_rule_cycle(
    rule: &BudgetRule,
    tz: &BudgetTimezone,
    now_ms: i64,
) -> Result<ResolvedCycle, String> {
    match (parse_date_only(&rule.start), parse_date_only(&rule.end)) {
        (Some(start_date), Some(end_date)) => resolve_date_only_cycle(
            start_date,
            end_date,
            rule.auto_renew,
            rule.window.as_ref(),
            tz,
            now_ms,
        ),
        (None, None) => resolve_timestamp_cycle(
            &rule.start,
            &rule.end,
            rule.auto_renew,
            rule.window.as_ref(),
            now_ms,
        ),
        _ => Err(format!(
            "start ('{}') and end ('{}') must both be YYYY-MM-DD dates or both be RFC3339 timestamps",
            rule.start, rule.end
        )),
    }
}

fn parse_date_only(raw: &str) -> Option<Date> {
    let trimmed = raw.trim();
    if trimmed.len() != 10
        || trimmed.as_bytes().get(4) != Some(&b'-')
        || trimmed.as_bytes().get(7) != Some(&b'-')
    {
        return None;
    }
    trimmed.parse::<Date>().ok()
}

fn resolve_date_only_cycle(
    start_date: Date,
    end_date: Date,
    auto_renew: bool,
    window: Option<&WindowRule>,
    tz: &BudgetTimezone,
    now_ms: i64,
) -> Result<ResolvedCycle, String> {
    if start_date > end_date {
        return Err(format!(
            "start date ({start_date}) must not be after end date ({end_date})"
        ));
    }
    let end_plus_one = end_date
        .tomorrow()
        .map_err(|_| format!("end date {end_date} overflows calendar range"))?;

    let initial_start_ms = local_midnight_ms(start_date, tz)?;
    let initial_end_excl_ms = local_midnight_ms(end_plus_one, tz)?;
    if initial_start_ms >= initial_end_excl_ms {
        return Err(format!(
            "start ({start_date}) must precede end ({end_date})"
        ));
    }

    if now_ms < initial_start_ms {
        return Ok(ResolvedCycle::Scheduled {
            starts_at_ms: initial_start_ms,
            start_label: format_date(start_date),
        });
    }

    if !auto_renew {
        if now_ms >= initial_end_excl_ms {
            return Ok(ResolvedCycle::Expired {
                starts_at_ms: initial_start_ms,
                ended_label: format_date(end_date),
            });
        }
        return Ok(ResolvedCycle::Active(build_active_cycle(
            initial_start_ms,
            initial_end_excl_ms,
            format_date(start_date),
            format_date(end_date),
            window,
            now_ms,
        )));
    }

    let now_date = local_date_at(now_ms, tz)?;
    let is_calendar_month =
        checked_add_months(start_date, 1).is_some_and(|next_month| next_month == end_plus_one);

    let (cycle_start_date, cycle_end_excl_date, cycle_start_ms, cycle_end_excl_ms) =
        if is_calendar_month {
            resolve_calendar_month_period(start_date, now_date, now_ms, tz)?
        } else {
            let span_days = i64::from(
                start_date
                    .until((Unit::Day, end_plus_one))
                    .map_err(|_| "day span calculation overflow".to_string())?
                    .get_days(),
            );
            resolve_day_span_period(start_date, span_days, now_date, now_ms, tz)?
        };

    let inclusive_end_date = cycle_end_excl_date
        .yesterday()
        .map_err(|_| "cycle end date underflow".to_string())?;

    Ok(ResolvedCycle::Active(build_active_cycle(
        cycle_start_ms,
        cycle_end_excl_ms,
        format_date(cycle_start_date),
        format_date(inclusive_end_date),
        window,
        now_ms,
    )))
}

fn resolve_calendar_month_period(
    anchor_start: Date,
    now_date: Date,
    now_ms: i64,
    tz: &BudgetTimezone,
) -> Result<(Date, Date, i64, i64), String> {
    let approx_months = (i32::from(now_date.year()) - i32::from(anchor_start.year())) * 12
        + (i32::from(now_date.month()) - i32::from(anchor_start.month()));
    let mut k = u32::try_from(approx_months.max(0)).unwrap_or(0);

    loop {
        let start_d = checked_add_months(anchor_start, k)
            .ok_or_else(|| "calendar month rollover overflow".to_string())?;
        let next_k = k
            .checked_add(1)
            .ok_or_else(|| "calendar month rollover overflow".to_string())?;
        let end_excl_d = checked_add_months(anchor_start, next_k)
            .ok_or_else(|| "calendar month rollover overflow".to_string())?;
        let start_ms = local_midnight_ms(start_d, tz)?;
        let end_excl_ms = local_midnight_ms(end_excl_d, tz)?;
        if now_ms < start_ms && k > 0 {
            k -= 1;
            continue;
        }
        if now_ms >= end_excl_ms {
            k = k
                .checked_add(1)
                .ok_or_else(|| "calendar month index overflow".to_string())?;
            continue;
        }
        return Ok((start_d, end_excl_d, start_ms, end_excl_ms));
    }
}

fn resolve_day_span_period(
    anchor_start: Date,
    span_days: i64,
    now_date: Date,
    now_ms: i64,
    tz: &BudgetTimezone,
) -> Result<(Date, Date, i64, i64), String> {
    let elapsed_days = anchor_start
        .until((Unit::Day, now_date))
        .map(|s| i64::from(s.get_days()))
        .unwrap_or(0)
        .max(0);
    let mut k = u64::try_from(elapsed_days / span_days).unwrap_or(0);
    let span_u64 = u64::try_from(span_days).map_err(|_| "invalid day span".to_string())?;

    loop {
        let start_offset = k
            .checked_mul(span_u64)
            .ok_or_else(|| "day span rollover overflow".to_string())?;
        let end_offset = start_offset
            .checked_add(span_u64)
            .ok_or_else(|| "day span rollover overflow".to_string())?;
        let start_d = checked_add_days(anchor_start, start_offset)
            .ok_or_else(|| "day span date overflow".to_string())?;
        let end_excl_d = checked_add_days(anchor_start, end_offset)
            .ok_or_else(|| "day span date overflow".to_string())?;
        let start_ms = local_midnight_ms(start_d, tz)?;
        let end_excl_ms = local_midnight_ms(end_excl_d, tz)?;
        if now_ms < start_ms && k > 0 {
            k -= 1;
            continue;
        }
        if now_ms >= end_excl_ms {
            k = k
                .checked_add(1)
                .ok_or_else(|| "day span index overflow".to_string())?;
            continue;
        }
        return Ok((start_d, end_excl_d, start_ms, end_excl_ms));
    }
}

fn checked_add_months(date: Date, months: u32) -> Option<Date> {
    let total_months =
        i64::from(date.year()) * 12 + i64::from(date.month() - 1) + i64::from(months);
    let year = i16::try_from(total_months.div_euclid(12)).ok()?;
    let month = i8::try_from(total_months.rem_euclid(12) + 1).ok()?;
    let max_day = Date::new(year, month, 1).ok()?.days_in_month();
    let day = date.day().min(max_day);
    Date::new(year, month, day).ok()
}

fn checked_add_days(date: Date, days: u64) -> Option<Date> {
    let days_i64 = i64::try_from(days).ok()?;
    let span = Span::new().try_days(days_i64).ok()?;
    date.checked_add(span).ok()
}

fn resolve_timestamp_cycle(
    raw_start: &str,
    raw_end: &str,
    auto_renew: bool,
    window: Option<&WindowRule>,
    now_ms: i64,
) -> Result<ResolvedCycle, String> {
    let (start_ts, offset) = parse_rfc3339_with_offset(raw_start.trim())
        .map_err(|err| format!("invalid start timestamp '{raw_start}': {err}"))?;
    let (end_ts, _) = parse_rfc3339_with_offset(raw_end.trim())
        .map_err(|err| format!("invalid end timestamp '{raw_end}': {err}"))?;
    let start_ms = start_ts.as_millisecond();
    let end_excl_ms = end_ts.as_millisecond();
    if start_ms >= end_excl_ms {
        return Err(format!(
            "start timestamp ({raw_start}) must precede end timestamp ({raw_end})"
        ));
    }
    if now_ms < start_ms {
        return Ok(ResolvedCycle::Scheduled {
            starts_at_ms: start_ms,
            start_label: raw_start.trim().to_string(),
        });
    }
    if !auto_renew {
        if now_ms >= end_excl_ms {
            return Ok(ResolvedCycle::Expired {
                starts_at_ms: start_ms,
                ended_label: raw_end.trim().to_string(),
            });
        }
        return Ok(ResolvedCycle::Active(build_active_cycle(
            start_ms,
            end_excl_ms,
            raw_start.trim().to_string(),
            raw_end.trim().to_string(),
            window,
            now_ms,
        )));
    }
    let span_ms = end_excl_ms - start_ms;
    let k = (now_ms - start_ms) / span_ms;
    let cycle_start_ms = start_ms
        .checked_add(
            k.checked_mul(span_ms)
                .ok_or("timestamp rollover overflow")?,
        )
        .ok_or("timestamp rollover overflow")?;
    let cycle_end_excl_ms = cycle_start_ms
        .checked_add(span_ms)
        .ok_or("timestamp rollover overflow")?;
    let fixed_tz = TimeZone::fixed(offset);
    let c_start_label = format_rfc3339_at_offset(cycle_start_ms, &fixed_tz)?;
    let c_end_label = format_rfc3339_at_offset(cycle_end_excl_ms, &fixed_tz)?;
    Ok(ResolvedCycle::Active(build_active_cycle(
        cycle_start_ms,
        cycle_end_excl_ms,
        c_start_label,
        c_end_label,
        window,
        now_ms,
    )))
}

fn parse_rfc3339_with_offset(raw: &str) -> Result<(Timestamp, Offset), String> {
    let ts: Timestamp = raw.parse().map_err(|err: jiff::Error| err.to_string())?;
    let offset = parse_trailing_rfc3339_offset(raw)?;
    Ok((ts, offset))
}

fn parse_trailing_rfc3339_offset(raw: &str) -> Result<Offset, String> {
    let without_tz_annotation = raw.split('[').next().unwrap_or(raw);
    if without_tz_annotation.ends_with('Z') || without_tz_annotation.ends_with('z') {
        return Ok(Offset::UTC);
    }
    let sep = without_tz_annotation
        .rfind(['+', '-'])
        .filter(|&idx| idx >= 10)
        .ok_or_else(|| "missing RFC3339 UTC offset".to_string())?;
    let sign = if without_tz_annotation.as_bytes()[sep] == b'-' {
        -1_i32
    } else {
        1_i32
    };
    let rest = &without_tz_annotation[sep + 1..];
    let (hh_s, mm_s) = rest
        .split_once(':')
        .ok_or_else(|| "invalid RFC3339 offset format".to_string())?;
    let hh: i32 = hh_s.parse().map_err(|_| "invalid offset hours")?;
    let mm: i32 = mm_s
        .get(..2)
        .ok_or("invalid offset minutes")?
        .parse()
        .map_err(|_| "invalid offset minutes")?;
    Offset::from_seconds(sign * (hh * 3_600 + mm * 60)).map_err(|e| e.to_string())
}

fn format_rfc3339_at_offset(timestamp_ms: i64, tz: &TimeZone) -> Result<String, String> {
    let ts = Timestamp::from_millisecond(timestamp_ms)
        .map_err(|_| "timestamp out of range".to_string())?;
    let zoned = ts.to_zoned_datetime(tz.clone());
    if zoned.millisecond() == 0 {
        Ok(zoned.strftime("%Y-%m-%dT%H:%M:%S%:z").to_string())
    } else {
        Ok(zoned.strftime("%Y-%m-%dT%H:%M:%S.%3f%:z").to_string())
    }
}

fn build_active_cycle(
    start_ms: i64,
    end_exclusive_ms: i64,
    start_label: String,
    end_label: String,
    window: Option<&WindowRule>,
    now_ms: i64,
) -> ActiveCycle {
    let window_bounds = window.map(|win| {
        let win_end = now_ms.min(end_exclusive_ms);
        let win_start = start_ms.max(win_end.saturating_sub(win.length.ms()));
        (win_start, win_end)
    });
    ActiveCycle {
        start_ms,
        end_exclusive_ms,
        start_label,
        end_label,
        window_bounds,
    }
}

fn format_date(date: Date) -> String {
    date.strftime("%Y-%m-%d").to_string()
}

fn local_date_at(now_ms: i64, tz: &BudgetTimezone) -> Result<Date, String> {
    let ts = Timestamp::from_millisecond(now_ms)
        .map_err(|_| format!("timestamp {now_ms} out of range"))?;
    Ok(ts.to_zoned_datetime(tz.to_time_zone()).date())
}

fn local_midnight_ms(date: Date, tz: &BudgetTimezone) -> Result<i64, String> {
    let zone = tz.to_time_zone();
    for minute_offset in 0..180_i16 {
        let hour = (minute_offset / 60) as i8;
        let minute = (minute_offset % 60) as i8;
        let civil_dt = date.at(hour, minute, 0, 0);
        match zone.to_ambiguous_timestamp(civil_dt).offset() {
            AmbiguousOffset::Unambiguous { offset } => {
                return offset
                    .to_timestamp(civil_dt)
                    .map(|ts| ts.as_millisecond())
                    .map_err(|e| e.to_string());
            }
            AmbiguousOffset::Fold { before, .. } => {
                return before
                    .to_timestamp(civil_dt)
                    .map(|ts| ts.as_millisecond())
                    .map_err(|e| e.to_string());
            }
            AmbiguousOffset::Gap { .. } => continue,
        }
    }
    Err(format!("could not resolve start of day for {date}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{WindowDuration, WindowRule};

    fn ts(rfc3339: &str) -> i64 {
        rfc3339.parse::<Timestamp>().unwrap().as_millisecond()
    }

    fn iana(name: &str) -> BudgetTimezone {
        BudgetTimezone::Iana(TimeZone::get(name).unwrap())
    }

    #[test]
    fn date_only_double_inclusive_converts_to_half_open_midnight() {
        let rule = BudgetRule {
            start: "2026-12-01".into(),
            end: "2026-12-31".into(),
            auto_renew: true,
            limit_usd: 200.0,
            window: None,
        };
        let tz = iana("Asia/Shanghai");
        let resolved = resolve_rule_cycle(&rule, &tz, ts("2026-12-31T23:59:59.999+08:00")).unwrap();
        assert_eq!(
            resolved,
            ResolvedCycle::Active(ActiveCycle {
                start_ms: ts("2026-12-01T00:00:00+08:00"),
                end_exclusive_ms: ts("2027-01-01T00:00:00+08:00"),
                start_label: "2026-12-01".into(),
                end_label: "2026-12-31".into(),
                window_bounds: None,
            })
        );
    }

    #[test]
    fn sliding_window_clamps_to_cycle_start_so_prior_cycle_spend_never_bleeds() {
        let rule = BudgetRule {
            start: "2026-12-01".into(),
            end: "2026-12-31".into(),
            auto_renew: true,
            limit_usd: 200.0,
            window: Some(WindowRule {
                length: WindowDuration::parse("7d").unwrap(),
                limit_usd: 30.0,
            }),
        };
        let tz = iana("Asia/Shanghai");
        let now = ts("2026-12-03T12:00:00+08:00");
        let ResolvedCycle::Active(cycle) = resolve_rule_cycle(&rule, &tz, now).unwrap() else {
            panic!("expected active cycle");
        };
        assert_eq!(
            cycle.window_bounds,
            Some((ts("2026-12-01T00:00:00+08:00"), now))
        );

        let mid_month = ts("2026-12-15T12:00:00+08:00");
        let ResolvedCycle::Active(cycle_mid) = resolve_rule_cycle(&rule, &tz, mid_month).unwrap()
        else {
            panic!("expected active cycle");
        };
        assert_eq!(
            cycle_mid.window_bounds,
            Some((ts("2026-12-08T12:00:00+08:00"), mid_month))
        );
    }

    #[test]
    fn calendar_month_autorenew_preserves_31st_anchor_across_february() {
        let tz = iana("Asia/Shanghai");
        // Case A: 1st..31st full calendar month rolls 01/01..01/31 -> 02/01..02/28 -> 03/01..03/31 -> leap 2028-02-01..2028-02-29
        let full_month = BudgetRule {
            start: "2027-01-01".into(),
            end: "2027-01-31".into(),
            auto_renew: true,
            limit_usd: 200.0,
            window: None,
        };
        let ResolvedCycle::Active(feb) =
            resolve_rule_cycle(&full_month, &tz, ts("2027-02-15T10:00:00+08:00")).unwrap()
        else {
            panic!("expected active feb cycle");
        };
        assert_eq!(feb.start_label, "2027-02-01");
        assert_eq!(feb.end_label, "2027-02-28");
        assert_eq!(feb.end_exclusive_ms, ts("2027-03-01T00:00:00+08:00"));

        let ResolvedCycle::Active(mar) =
            resolve_rule_cycle(&full_month, &tz, ts("2027-03-31T18:00:00+08:00")).unwrap()
        else {
            panic!("expected active mar cycle");
        };
        assert_eq!(mar.start_label, "2027-03-01");
        assert_eq!(mar.end_label, "2027-03-31");
        assert_eq!(mar.end_exclusive_ms, ts("2027-04-01T00:00:00+08:00"));

        let ResolvedCycle::Active(leap_feb) =
            resolve_rule_cycle(&full_month, &tz, ts("2028-02-29T12:00:00+08:00")).unwrap()
        else {
            panic!("expected active leap feb cycle");
        };
        assert_eq!(leap_feb.start_label, "2028-02-01");
        assert_eq!(leap_feb.end_label, "2028-02-29");
        assert_eq!(leap_feb.end_exclusive_ms, ts("2028-03-01T00:00:00+08:00"));

        // Case B: Billing day 31st..Feb 27th -> next period restores 31st (Feb 28..Mar 30 -> Mar 31..Apr 29)
        let anchor_31 = BudgetRule {
            start: "2027-01-31".into(),
            end: "2027-02-27".into(),
            auto_renew: true,
            limit_usd: 200.0,
            window: None,
        };
        let ResolvedCycle::Active(period2) =
            resolve_rule_cycle(&anchor_31, &tz, ts("2027-03-10T00:00:00+08:00")).unwrap()
        else {
            panic!("expected period 2");
        };
        assert_eq!(period2.start_label, "2027-02-28");
        assert_eq!(period2.end_label, "2027-03-30");

        let ResolvedCycle::Active(period3) =
            resolve_rule_cycle(&anchor_31, &tz, ts("2027-04-01T00:00:00+08:00")).unwrap()
        else {
            panic!("expected period 3");
        };
        assert_eq!(period3.start_label, "2027-03-31");
        assert_eq!(period3.end_label, "2027-04-29");
    }

    #[test]
    fn dst_transition_keeps_local_midnight_on_day_span_rollover() {
        let tz = iana("America/New_York");
        let rule = BudgetRule {
            start: "2026-03-05".into(),
            end: "2026-03-11".into(),
            auto_renew: true,
            limit_usd: 50.0,
            window: None,
        };
        // 2026-03-08 springs forward in New_York (-05:00 -> -04:00). Next 7d cycle starts 2026-03-12 00:00 EDT.
        let ResolvedCycle::Active(next) =
            resolve_rule_cycle(&rule, &tz, ts("2026-03-12T00:30:00-04:00")).unwrap()
        else {
            panic!("expected active cycle after DST");
        };
        assert_eq!(next.start_label, "2026-03-12");
        assert_eq!(next.end_label, "2026-03-18");
        assert_eq!(next.start_ms, ts("2026-03-12T00:00:00-04:00"));
        assert_eq!(next.end_exclusive_ms, ts("2026-03-19T00:00:00-04:00"));
    }

    #[test]
    fn one_shot_autorenew_false_fails_closed_as_expired_and_before_start_is_scheduled() {
        let tz = iana("Asia/Shanghai");
        let rule = BudgetRule {
            start: "2026-12-01".into(),
            end: "2026-12-31".into(),
            auto_renew: false,
            limit_usd: 200.0,
            window: None,
        };
        assert_eq!(
            resolve_rule_cycle(&rule, &tz, ts("2026-11-30T23:59:59+08:00")).unwrap(),
            ResolvedCycle::Scheduled {
                starts_at_ms: ts("2026-12-01T00:00:00+08:00"),
                start_label: "2026-12-01".into(),
            }
        );
        assert_eq!(
            resolve_rule_cycle(&rule, &tz, ts("2027-01-01T00:00:00+08:00")).unwrap(),
            ResolvedCycle::Expired {
                starts_at_ms: ts("2026-12-01T00:00:00+08:00"),
                ended_label: "2026-12-31".into(),
            }
        );
    }

    #[test]
    fn rfc3339_timestamps_use_direct_half_open_bounds() {
        let tz = iana("Asia/Shanghai");
        let rule = BudgetRule {
            start: "2026-12-01T09:00:00+08:00".into(),
            end: "2026-12-08T09:00:00+08:00".into(),
            auto_renew: false,
            limit_usd: 50.0,
            window: None,
        };
        assert!(matches!(
            resolve_rule_cycle(&rule, &tz, ts("2026-12-08T08:59:59+08:00")).unwrap(),
            ResolvedCycle::Active(_)
        ));
        assert!(matches!(
            resolve_rule_cycle(&rule, &tz, ts("2026-12-08T09:00:00+08:00")).unwrap(),
            ResolvedCycle::Expired { .. }
        ));
    }
}
