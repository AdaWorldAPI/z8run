//! # Cron schedules
//!
//! Standard five-field cron expressions (`minute hour day-of-month month
//! day-of-week`) and the next times they fire, so a trigger can actually be
//! scheduled rather than only labelled.
//!
//! Each field takes `*`, a value, a range `a-b`, a step `*/n`, `a-b/n` or `a/n`
//! (from `a` to the field's end), and comma-separated lists of those. Months
//! and weekdays also take their three-letter English names (`JAN`, `MON`),
//! in any case. Weekday `0` and `7` are both Sunday.
//!
//! Day matching follows classic (Vixie) cron: when neither day-of-month nor
//! day-of-week starts with `*`, a day matches if **either** matches;
//! otherwise **both** must match. A bare `*` matches every day, so the other
//! field decides; a starred step such as `*/2` still constrains
//! (`0 0 */2 * FRI` is Fridays with an odd date).
//!
//! Times are computed on the wall clock of a time zone. A local time that does
//! not exist (the hour skipped when daylight saving time starts) is skipped; a
//! local time that occurs twice (when it ends) fires once, at its first
//! occurrence.
//!
//! ```
//! use chrono::{TimeZone, Utc};
//! use z8run_core::cron::CronSchedule;
//!
//! // weekdays at 06:30
//! let s: CronSchedule = "30 6 * * MON-FRI".parse().unwrap();
//! let fri = Utc.with_ymd_and_hms(2026, 12, 11, 7, 0, 0).unwrap();
//! let next = s.next_after(fri, chrono_tz::UTC).unwrap();
//! assert_eq!(next, Utc.with_ymd_and_hms(2026, 12, 14, 6, 30, 0).unwrap()); // Monday
//! ```

use std::fmt;
use std::str::FromStr;

use chrono::{
    DateTime, Datelike, Duration, LocalResult, NaiveDate, NaiveDateTime, TimeZone, Timelike, Utc,
};
use chrono_tz::Tz;

/// A parsed five-field cron expression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CronSchedule {
    expr: String,
    minutes: u64,
    hours: u32,
    days: u32,
    months: u16,
    weekdays: u8,
    days_star: bool,
    weekdays_star: bool,
}

/// Why an expression was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CronError {
    /// Not exactly five fields.
    FieldCount(usize),
    /// One field is malformed or out of range.
    Field {
        /// `minute`, `hour`, `day-of-month`, `month` or `day-of-week`.
        field: &'static str,
        /// The field as written.
        value: String,
        /// What is wrong with it.
        reason: &'static str,
    },
}

impl fmt::Display for CronError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::FieldCount(n) => write!(
                f,
                "a cron expression has five fields (minute hour day-of-month month day-of-week), found {n}"
            ),
            Self::Field { field, value, reason } => write!(f, "{field} `{value}`: {reason}"),
        }
    }
}

impl std::error::Error for CronError {}

struct Spec {
    name: &'static str,
    min: u32,
    max: u32,
    names: &'static [&'static str],
}

const MINUTE: Spec = Spec {
    name: "minute",
    min: 0,
    max: 59,
    names: &[],
};
const HOUR: Spec = Spec {
    name: "hour",
    min: 0,
    max: 23,
    names: &[],
};
const DAY: Spec = Spec {
    name: "day-of-month",
    min: 1,
    max: 31,
    names: &[],
};
const MONTH: Spec = Spec {
    name: "month",
    min: 1,
    max: 12,
    names: &[
        "JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC",
    ],
};
// 7 is Sunday as well; it is folded onto 0 after parsing.
const WEEKDAY: Spec = Spec {
    name: "day-of-week",
    min: 0,
    max: 7,
    names: &["SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"],
};

/// The field as a bit set over `spec.min ..= spec.max` (bit `v` for value `v`).
fn field(spec: &Spec, text: &str) -> Result<u64, CronError> {
    let bad = |reason: &'static str| CronError::Field {
        field: spec.name,
        value: text.to_string(),
        reason,
    };
    let value = |s: &str| -> Result<u32, CronError> {
        let v = match s.parse::<u32>() {
            Ok(v) => v,
            Err(_) => spec
                .names
                .iter()
                .position(|n| n.eq_ignore_ascii_case(s))
                .map(|i| i as u32 + spec.min)
                .ok_or_else(|| bad("not a number or a known name"))?,
        };
        if v < spec.min || v > spec.max {
            return Err(bad("value out of range"));
        }
        Ok(v)
    };
    let mut bits = 0u64;
    for part in text.split(',') {
        if part.is_empty() {
            return Err(bad("empty list element"));
        }
        let (range, step) = match part.split_once('/') {
            Some((r, s)) => {
                let n: u32 = s.parse().map_err(|_| bad("step is not a number"))?;
                if n == 0 {
                    return Err(bad("step must be at least 1"));
                }
                (r, n)
            }
            None => (part, 1),
        };
        let (lo, hi) = if range == "*" {
            (spec.min, spec.max)
        } else if let Some((a, b)) = range.split_once('-') {
            let (a, b) = (value(a)?, value(b)?);
            if a > b {
                return Err(bad("range runs backwards"));
            }
            (a, b)
        } else {
            let a = value(range)?;
            // `a/n` runs from a to the field's end; a lone value is itself
            (a, if part.contains('/') { spec.max } else { a })
        };
        let mut v = lo;
        while v <= hi {
            bits |= 1 << v;
            // A step past the field's end stops here instead of wrapping.
            match v.checked_add(step) {
                Some(next) => v = next,
                None => break,
            }
        }
    }
    Ok(bits)
}

impl FromStr for CronSchedule {
    type Err = CronError;

    fn from_str(expr: &str) -> Result<Self, CronError> {
        let f: Vec<&str> = expr.split_whitespace().collect();
        if f.len() != 5 {
            return Err(CronError::FieldCount(f.len()));
        }
        let mut weekdays = field(&WEEKDAY, f[4])?;
        if weekdays & (1 << 7) != 0 {
            weekdays = (weekdays | 1) & 0x7f;
        }
        Ok(Self {
            expr: f.join(" "),
            minutes: field(&MINUTE, f[0])?,
            hours: field(&HOUR, f[1])? as u32,
            days: field(&DAY, f[2])? as u32,
            months: field(&MONTH, f[3])? as u16,
            weekdays: weekdays as u8,
            days_star: f[2].starts_with('*'),
            weekdays_star: f[4].starts_with('*'),
        })
    }
}

impl fmt::Display for CronSchedule {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.expr)
    }
}

impl CronSchedule {
    /// The expression, whitespace normalised.
    #[must_use]
    pub fn expression(&self) -> &str {
        &self.expr
    }

    fn day_matches(&self, d: NaiveDate) -> bool {
        let dom = self.days & (1 << d.day()) != 0;
        let dow = self.weekdays & (1 << d.weekday().num_days_from_sunday()) != 0;
        // Vixie cron: if either field starts with `*` both must match (a bare
        // `*` matches everything, so the other field decides; `*/2` still
        // constrains); only two restricted fields are combined with OR.
        if self.days_star || self.weekdays_star {
            dom && dow
        } else {
            dom || dow
        }
    }

    /// The first time strictly after `after` at which the schedule fires, on
    /// the wall clock of `tz`, or `None` if it never fires within the next
    /// five years (for example `0 0 30 2 *`, the 30th of February).
    #[must_use]
    pub fn next_after(&self, after: DateTime<Utc>, tz: Tz) -> Option<DateTime<Utc>> {
        let local = after.with_timezone(&tz).naive_local();
        let mut t = local.with_second(0)?.with_nanosecond(0)? + Duration::minutes(1);
        let end = local + Duration::days(5 * 366);
        while t <= end {
            if self.months & (1 << t.month()) == 0 {
                // first day of the next month
                let (y, m) = if t.month() == 12 {
                    (t.year() + 1, 1)
                } else {
                    (t.year(), t.month() + 1)
                };
                t = NaiveDate::from_ymd_opt(y, m, 1)?.and_hms_opt(0, 0, 0)?;
                continue;
            }
            if !self.day_matches(t.date()) {
                t = t.date().succ_opt()?.and_hms_opt(0, 0, 0)?;
                continue;
            }
            if self.hours & (1 << t.hour()) == 0 {
                t = next_hour(t)?;
                continue;
            }
            if self.minutes & (1 << t.minute()) == 0 {
                t += Duration::minutes(1);
                continue;
            }
            let at = match tz.from_local_datetime(&t) {
                LocalResult::Single(x) => Some(x),
                LocalResult::Ambiguous(first, _) => Some(first),
                LocalResult::None => None, // skipped by a clock change
            };
            if let Some(at) = at.map(|x| x.with_timezone(&Utc)).filter(|x| *x > after) {
                return Some(at);
            }
            t += Duration::minutes(1);
        }
        None
    }

    /// The next `n` fire times after `after` (fewer if the schedule runs out).
    #[must_use]
    pub fn upcoming(&self, after: DateTime<Utc>, tz: Tz, n: usize) -> Vec<DateTime<Utc>> {
        let mut out = Vec::with_capacity(n);
        let mut t = after;
        while out.len() < n {
            match self.next_after(t, tz) {
                Some(x) => {
                    out.push(x);
                    t = x;
                }
                None => break,
            }
        }
        out
    }
}

fn next_hour(t: NaiveDateTime) -> Option<NaiveDateTime> {
    let base = t.with_minute(0)?;
    Some(base + Duration::hours(1))
}

/// A time zone by its IANA name (`Europe/Berlin`, `UTC`).
///
/// # Errors
///
/// The name is not in the time zone database.
pub fn timezone(name: &str) -> Result<Tz, String> {
    name.parse::<Tz>()
        .map_err(|_| format!("unknown time zone `{name}` (use an IANA name such as Europe/Berlin)"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn utc(y: i32, mo: u32, d: u32, h: u32, mi: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(y, mo, d, h, mi, 0).unwrap()
    }

    fn next(expr: &str, after: DateTime<Utc>, tz: Tz) -> Option<DateTime<Utc>> {
        expr.parse::<CronSchedule>().unwrap().next_after(after, tz)
    }

    #[test]
    fn a_starred_step_in_a_day_field_still_constrains() {
        // Wed 2026-12-09: every other day of the month is 1, 3, ... so the 11th.
        assert_eq!(
            next("0 0 */2 * *", utc(2026, 12, 9, 0, 0), Tz::UTC),
            Some(utc(2026, 12, 11, 0, 0))
        );
        // Thu 2026-12-10: every other weekday from Sunday is Sun, Tue, Thu, Sat.
        assert_eq!(
            next("0 0 * * */2", utc(2026, 12, 10, 0, 0), Tz::UTC),
            Some(utc(2026, 12, 12, 0, 0))
        );
    }

    #[test]
    fn an_oversized_step_does_not_wrap() {
        let c: CronSchedule = "1/4294967295 * * * *".parse().unwrap();
        assert_eq!(c.minutes, 1 << 1);
    }

    #[test]
    fn fields_parse_to_the_values_they_name() {
        let s: CronSchedule = "*/15 6-8 1,15 JAN-mar 1-5".parse().unwrap();
        assert_eq!(s.minutes, (1 << 0) | (1 << 15) | (1 << 30) | (1 << 45));
        assert_eq!(s.hours, 0b1_1100_0000);
        assert_eq!(s.days, (1 << 1) | (1 << 15));
        assert_eq!(s.months, 0b1110);
        assert_eq!(s.weekdays, 0b11_1110);
        // a/n runs to the field's end; 7 is Sunday
        let s: CronSchedule = "5/20 * * * 7".parse().unwrap();
        assert_eq!(s.minutes, (1 << 5) | (1 << 25) | (1 << 45));
        assert_eq!(s.weekdays, 1);
    }

    #[test]
    fn malformed_expressions_are_refused_with_the_field_named() {
        for (expr, field) in [
            ("60 * * * *", "minute"),
            ("* 24 * * *", "hour"),
            ("* * 0 * *", "day-of-month"),
            ("* * * 13 *", "month"),
            ("* * * * 8", "day-of-week"),
            ("*/0 * * * *", "minute"),
            ("5-1 * * * *", "minute"),
            ("1,,2 * * * *", "minute"),
            ("* * * FOO *", "month"),
        ] {
            match expr.parse::<CronSchedule>() {
                Err(CronError::Field { field: f, .. }) => assert_eq!(f, field, "{expr}"),
                other => panic!("{expr}: {other:?}"),
            }
        }
        assert_eq!(
            "* * * *".parse::<CronSchedule>(),
            Err(CronError::FieldCount(4))
        );
        assert_eq!(
            "* * * * * *".parse::<CronSchedule>(),
            Err(CronError::FieldCount(6))
        );
    }

    #[test]
    fn next_fire_is_strictly_after_and_steps_through_every_field() {
        let tz = chrono_tz::UTC;
        // on a matching minute: the next one, not the same one
        assert_eq!(
            next("* * * * *", utc(2026, 12, 9, 10, 0), tz),
            Some(utc(2026, 12, 9, 10, 1))
        );
        assert_eq!(
            next("0 * * * *", utc(2026, 12, 9, 10, 0), tz),
            Some(utc(2026, 12, 9, 11, 0))
        );
        // seconds are ignored, the minute is not repeated
        let mid = Utc.with_ymd_and_hms(2026, 12, 9, 10, 0, 30).unwrap();
        assert_eq!(next("* * * * *", mid, tz), Some(utc(2026, 12, 9, 10, 1)));
        // day rollover, month rollover, year rollover
        assert_eq!(
            next("30 6 * * *", utc(2026, 12, 9, 7, 0), tz),
            Some(utc(2026, 12, 10, 6, 30))
        );
        assert_eq!(
            next("0 0 1 * *", utc(2026, 12, 9, 7, 0), tz),
            Some(utc(2027, 1, 1, 0, 0))
        );
        assert_eq!(
            next("0 0 29 2 *", utc(2026, 3, 1, 0, 0), tz),
            Some(utc(2028, 2, 29, 0, 0))
        );
        // never
        assert_eq!(next("0 0 30 2 *", utc(2026, 1, 1, 0, 0), tz), None);
    }

    #[test]
    fn day_of_month_and_weekday_combine_like_classic_cron() {
        let tz = chrono_tz::UTC;
        // both restricted: either matches (13th, or any Friday). 2026-12-09 is a Wednesday.
        assert_eq!(
            next("0 0 13 * FRI", utc(2026, 12, 9, 1, 0), tz),
            Some(utc(2026, 12, 11, 0, 0))
        );
        assert_eq!(
            next("0 0 13 * FRI", utc(2026, 12, 12, 1, 0), tz),
            Some(utc(2026, 12, 13, 0, 0))
        );
        // only the weekday restricted: the day-of-month star does not admit every day
        assert_eq!(
            next("0 0 * * FRI", utc(2026, 12, 9, 1, 0), tz),
            Some(utc(2026, 12, 11, 0, 0))
        );
        // a starred step makes the fields combine with AND, and the step still
        // counts: odd-dated Fridays. From Saturday the 12th, OR would give the
        // 13th, ignoring the step the 18th; Vixie cron gives the 25th.
        assert_eq!(
            next("0 0 */2 * FRI", utc(2026, 12, 12, 1, 0), tz),
            Some(utc(2026, 12, 25, 0, 0))
        );
    }

    #[test]
    fn wall_clock_time_follows_the_zone_across_daylight_saving() {
        let berlin = timezone("Europe/Berlin").unwrap();
        // winter: 06:00 Berlin is 05:00 UTC; summer: 04:00 UTC
        assert_eq!(
            next("0 6 * * *", utc(2026, 12, 9, 6, 0), berlin),
            Some(utc(2026, 12, 10, 5, 0))
        );
        assert_eq!(
            next("0 6 * * *", utc(2026, 7, 1, 6, 0), berlin),
            Some(utc(2026, 7, 2, 4, 0))
        );
        // 2026-03-29 02:30 does not exist in Berlin: that day is skipped
        assert_eq!(
            next("30 2 * * *", utc(2026, 3, 28, 12, 0), berlin),
            Some(utc(2026, 3, 30, 0, 30))
        );
        // 2026-10-25 02:30 happens twice: it fires once, at the first (CEST, 00:30 UTC)
        let s: CronSchedule = "30 2 * * *".parse().unwrap();
        let fires = s.upcoming(utc(2026, 10, 24, 12, 0), berlin, 2);
        assert_eq!(
            fires,
            vec![utc(2026, 10, 25, 0, 30), utc(2026, 10, 26, 1, 30)]
        );
        assert!(timezone("Mars/Olympus").is_err());
    }
}
