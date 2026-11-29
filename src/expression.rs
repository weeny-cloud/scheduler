use anyhow::{Result, bail, ensure};
use chrono::{
    DateTime, Datelike, Duration, LocalResult, NaiveDate, NaiveDateTime, TimeZone, Timelike, Utc,
};
use chrono_tz::Tz;

#[derive(Clone)]
pub enum Expression {
    At(Option<i64>),
    Rate(i64),
    Cron(Box<Cron>),
}

impl Expression {
    pub fn parse(text: &str, tz: Tz) -> Result<Self> {
        ensure!(text.len() <= 256, "ScheduleExpression exceeds 256 bytes");
        let (kind, fields) = text
            .split_once('(')
            .ok_or_else(|| anyhow::anyhow!("invalid ScheduleExpression"))?;
        let fields = fields
            .strip_suffix(')')
            .ok_or_else(|| anyhow::anyhow!("invalid ScheduleExpression"))?;
        match kind {
            "at" => {
                let local = NaiveDateTime::parse_from_str(fields, "%Y-%m-%dT%H:%M:%S")?;
                ensure!(
                    fields.len() == 19 && (1970..=2199).contains(&local.year()),
                    "at date is outside the supported range"
                );
                Ok(Self::At(resolve(tz, local)))
            }
            "rate" => {
                let parts: Vec<_> = fields.split_ascii_whitespace().collect();
                let [amount, unit] = parts.as_slice() else {
                    bail!("expected rate(value unit)")
                };
                ensure!(
                    amount.bytes().all(|b| b.is_ascii_digit()),
                    "invalid rate value"
                );
                let amount: i64 = amount.parse()?;
                ensure!(
                    amount > 0 && unit.ends_with('s') == (amount != 1),
                    "invalid rate value or unit"
                );
                let seconds = match unit.trim_end_matches('s') {
                    "minute" if matches!(*unit, "minute" | "minutes") => 60,
                    "hour" if matches!(*unit, "hour" | "hours") => 3600,
                    "day" if matches!(*unit, "day" | "days") => 86400,
                    _ => bail!("invalid rate unit"),
                };
                Ok(Self::Rate(
                    amount
                        .checked_mul(seconds)
                        .filter(|v| *v <= i64::MAX / 1000)
                        .ok_or_else(|| anyhow::anyhow!("rate interval is too large"))?
                        * 1000,
                ))
            }
            "cron" => Ok(Self::Cron(Box::new(Cron::parse(fields, tz)?))),
            _ => bail!("unknown ScheduleExpression type"),
        }
    }

    pub fn next(&self, from: i64, anchor: i64, end: Option<i64>) -> Option<i64> {
        let time = match self {
            Self::At(value) => return value.filter(|&v| v >= from),
            Self::Rate(interval) => {
                let elapsed = from.saturating_sub(anchor).max(0);
                anchor.checked_add(
                    (elapsed / interval + i64::from(elapsed % interval != 0))
                        .checked_mul(*interval)?,
                )?
            }
            Self::Cron(cron) => cron.next(from.max(anchor))?,
        };
        end.is_none_or(|v| time <= v).then_some(time)
    }
}

fn resolve(tz: Tz, wall: NaiveDateTime) -> Option<i64> {
    match tz.from_local_datetime(&wall) {
        LocalResult::Single(one) => Some(one.timestamp_millis()),
        LocalResult::Ambiguous(_, later) => Some(later.timestamp_millis()),
        LocalResult::None => None,
    }
}

const MONTHS: &[&str] = &[
    "JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC",
];
const WEEKDAYS: &[&str] = &["SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"];

fn number(s: &str, min: u32, max: u32, names: &[&str]) -> Result<u32> {
    let n = if let Some(index) = names.iter().position(|&v| v == s) {
        min + index as u32
    } else {
        ensure!(
            !s.is_empty() && s.bytes().all(|v| v.is_ascii_digit()),
            "invalid cron value {s}"
        );
        s.parse()?
    };
    ensure!(
        (min..=max).contains(&n),
        "cron value {s} outside {min}–{max}"
    );
    Ok(n)
}

fn values(s: &str, min: u32, max: u32, names: &[&str], wrap: bool) -> Result<Vec<u32>> {
    let mut result = Vec::new();
    for part in s.split(',') {
        let (base, step) = if let Some((base, step)) = part.split_once('/') {
            (base, number(step, 1, max - min + 1, &[])? as usize)
        } else {
            (part, 1)
        };
        let (from, to) = if base == "*" {
            (min, max)
        } else if let Some((from, to)) = base.split_once('-') {
            (number(from, min, max, names)?, number(to, min, max, names)?)
        } else {
            let one = number(base, min, max, names)?;
            (one, if part.contains('/') { max } else { one })
        };
        if from <= to {
            result.extend((from..=to).step_by(step));
        } else {
            ensure!(wrap, "descending cron range");
            result.extend((from..=max).chain(min..=to).step_by(step));
        }
    }
    result.sort_unstable();
    result.dedup();
    Ok(result)
}

#[derive(Clone)]
enum Day {
    Month(Vec<u32>),
    Week(Vec<u32>),
    Last,
    NearestWeekday(u32),
    LastWeekday(u32),
    NthWeekday(u32, u32),
}

impl Day {
    fn parse(month: &str, week: &str) -> Result<Self> {
        ensure!(
            (month == "?") ^ (week == "?"),
            "exactly one of day-of-month or day-of-week must be ?"
        );
        if week == "?" {
            if month == "L" {
                return Ok(Self::Last);
            }
            if let Some(day) = month.strip_suffix('W') {
                return Ok(Self::NearestWeekday(number(day, 1, 31, &[])?));
            }
            return Ok(Self::Month(values(month, 1, 31, &[], false)?));
        }
        if let Some((day, nth)) = week.split_once('#') {
            return Ok(Self::NthWeekday(
                number(day, 1, 7, WEEKDAYS)?,
                number(nth, 1, 5, &[])?,
            ));
        }
        if week == "L" {
            return Ok(Self::Week(vec![7]));
        }
        if let Some(day) = week.strip_suffix('L') {
            return Ok(Self::LastWeekday(number(day, 1, 7, WEEKDAYS)?));
        }
        Ok(Self::Week(values(week, 1, 7, WEEKDAYS, false)?))
    }

    fn matches(&self, date: NaiveDate) -> bool {
        let day = date.day();
        let weekday = date.weekday().number_from_sunday();
        match self {
            Self::Month(values) => values.contains(&day),
            Self::Week(values) => values.contains(&weekday),
            Self::Last => date
                .succ_opt()
                .is_some_and(|next| next.month() != date.month()),
            Self::LastWeekday(w) => {
                *w == weekday && (date + Duration::days(7)).month() != date.month()
            }
            Self::NthWeekday(w, nth) => *w == weekday && (day - 1) / 7 + 1 == *nth,
            Self::NearestWeekday(wanted) => {
                let Some(request) = date.with_day(*wanted) else {
                    return false;
                };
                let nearest = match request.weekday().number_from_monday() {
                    6 if *wanted == 1 => 3,
                    6 => wanted - 1,
                    7 if (request + Duration::days(1)).month() != request.month() => wanted - 2,
                    7 => wanted + 1,
                    _ => *wanted,
                };
                day == nearest
            }
        }
    }
}

#[derive(Clone)]
pub struct Cron {
    timezone: Tz,
    times: Vec<u32>,
    days: Day,
    months: Vec<u32>,
    years: Vec<u32>,
}

impl Cron {
    fn parse(text: &str, timezone: Tz) -> Result<Self> {
        let upper = text.to_ascii_uppercase();
        let parts: Vec<_> = upper.split_ascii_whitespace().collect();
        let [minute, hour, dom, month, dow, year] = parts.as_slice() else {
            bail!("expected six AWS cron fields")
        };
        let minutes = values(minute, 0, 59, &[], false)?;
        let times = values(hour, 0, 23, &[], true)?
            .into_iter()
            .flat_map(|h| minutes.iter().map(move |m| h * 60 + m))
            .collect();
        Ok(Self {
            timezone,
            times,
            days: Day::parse(dom, dow)?,
            months: values(month, 1, 12, MONTHS, false)?,
            years: values(year, 1970, 2199, &[], false)?,
        })
    }

    fn next(&self, from: i64) -> Option<i64> {
        let tz = self.timezone;
        let local = DateTime::<Utc>::from_timestamp_millis(from)?.with_timezone(&tz);
        let start = local.date_naive();
        let mut date = start;
        let wall = local.naive_local();
        let early_fold =
            matches!(tz.from_local_datetime(&wall), LocalResult::Ambiguous(a, _) if a == local);
        while date.year() <= *self.years.last()? as i32 {
            if self.years.contains(&(date.year() as u32))
                && self.months.contains(&date.month())
                && self.days.matches(date)
            {
                let first_minute = if date == start && !early_fold {
                    local.hour() * 60 + local.minute()
                } else {
                    0
                };
                let pos = self.times.partition_point(|&m| m < first_minute);
                for &minute in &self.times[pos..] {
                    let wall = date.and_hms_opt(minute / 60, minute % 60, 0)?;
                    if let Some(value) = resolve(tz, wall).filter(|&value| value >= from) {
                        return Some(value);
                    }
                }
            }
            date = date.succ_opt()?;
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ms(s: &str) -> i64 {
        DateTime::parse_from_rfc3339(s).unwrap().timestamp_millis()
    }

    #[test]
    fn aws_dst_skip_and_run_once() {
        let cron = Expression::parse("cron(30 2 * * ? *)", chrono_tz::America::New_York).unwrap();
        assert_eq!(
            cron.next(ms("2026-03-08T00:00:00Z"), 0, None),
            Some(ms("2026-03-09T06:30:00Z"))
        );
        let cron = Expression::parse("cron(30 1 * * ? *)", chrono_tz::America::New_York).unwrap();
        assert_eq!(
            cron.next(ms("2026-11-01T05:45:00Z"), 0, None),
            Some(ms("2026-11-01T06:30:00Z"))
        );
        assert_eq!(
            cron.next(ms("2026-11-01T06:30:01Z"), 0, None),
            Some(ms("2026-11-02T06:30:00Z"))
        );
    }

    #[test]
    fn aws_calendar_selectors() {
        for (pattern, expected) in [
            ("0 1 L JAN ? 2027", "2027-01-31T01:00:00Z"),
            ("0 1 31W JAN ? 2027", "2027-01-29T01:00:00Z"),
            ("0 1 ? JAN MON#2 2027", "2027-01-11T01:00:00Z"),
            ("0 1 ? JAN 2L 2027", "2027-01-25T01:00:00Z"),
            ("0 20-2 * JAN ? 2027", "2027-01-01T00:00:00Z"),
        ] {
            let cron = Expression::parse(&format!("cron({pattern})"), chrono_tz::UTC).unwrap();
            assert_eq!(
                cron.next(ms("2027-01-01T00:00:00Z"), 0, None),
                Some(ms(expected))
            );
        }
        assert!(Expression::parse("cron(0 0 * * MON *)", chrono_tz::UTC).is_err());
    }
}
