/// A parsed cron expression: minutes, hours, days, months, weekdays.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CronSchedule {
    minutes: CronField,
    hours: CronField,
    days_of_month: CronField,
    months: CronField,
    days_of_week: CronField,
}

/// A civil date-time for cron matching.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DateTime {
    /// The calendar year.
    pub year: i32,
    /// Month 1-12.
    pub month: u32,
    /// Day of month 1-31.
    pub day: u32,
    /// Hour 0-23.
    pub hour: u32,
    /// Minute 0-59.
    pub minute: u32,
    /// Second 0-59.
    pub second: u32,
}

impl DateTime {
    /// Builds a date-time from parts.
    pub fn new(year: i32, month: u32, day: u32, hour: u32, minute: u32, second: u32) -> Self {
        DateTime {
            year,
            month,
            day,
            hour,
            minute,
            second,
        }
    }

    /// The weekday index (0 = Sunday).
    pub fn day_of_week(&self) -> u32 {
        weekday_index(self.year, self.month, self.day)
    }
}

fn is_leap(year: i32) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

/// Number of days in the month, leap-year aware.
pub fn days_in_month(year: i32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap(year) {
                29
            } else {
                28
            }
        }
        _ => 30,
    }
}

fn weekday_index(year: i32, month: u32, day: u32) -> u32 {
    let Some(serial) = days_from_civil(year, month, day) else {
        return 0;
    };
    (serial + 4).rem_euclid(7) as u32
}

fn days_from_civil(year: i32, month: u32, day: u32) -> Option<i64> {
    if !(1..=12).contains(&month) || !(1..=days_in_month(year, month)).contains(&day) {
        return None;
    }
    let shifted_year = year - if month <= 2 { 1 } else { 0 };
    let era = shifted_year.div_euclid(400);
    let year_of_era = shifted_year - era * 400;
    let day_of_year = ((153 * (month - if month > 2 { 3 } else { 9 }) + 2) / 5 + day - 1) as i64;
    let day_of_era =
        year_of_era as i64 * 365 + year_of_era as i64 / 4 - year_of_era as i64 / 100 + day_of_year;
    Some(era as i64 * 146097 + day_of_era - 719468)
}

/// A cron field: any value or an explicit value list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CronField {
    /// Matches every value (the star).
    Any,
    /// Matches only the listed values.
    Values(Vec<u32>),
}

impl CronField {
    fn contains(&self, value: u32) -> bool {
        match self {
            CronField::Any => true,
            CronField::Values(values) => values.contains(&value),
        }
    }
}

fn parse_field(raw: &str, low: u32, high: u32, wrap_week: bool) -> Result<CronField, String> {
    let mut values = Vec::new();
    for part in raw.split(',') {
        let (range_part, step) = match part.split_once('/') {
            Some((range, step)) => {
                let step: u32 = step
                    .parse()
                    .map_err(|_| format!("invalid step in {part:?}"))?;
                if step == 0 {
                    return Err(format!("zero step in {part:?}"));
                }
                (range, step)
            }
            None => (part, 1),
        };
        let (start, end) = if range_part == "*" {
            (low, high)
        } else if let Some((from, to)) = range_part.split_once('-') {
            let from: u32 = from
                .parse()
                .map_err(|_| format!("invalid field {range_part:?}"))?;
            let to: u32 = to
                .parse()
                .map_err(|_| format!("invalid field {range_part:?}"))?;
            (from, to)
        } else {
            let single: u32 = range_part
                .parse()
                .map_err(|_| format!("invalid field {range_part:?}"))?;
            if single < low || single > high {
                return Err(format!("value {single} outside {low}-{high}"));
            }
            if step == 1 {
                values.push(single);
                continue;
            }
            (single, high)
        };
        if start < low || end > high || start > end {
            return Err(format!("range {start}-{end} outside {low}-{high}"));
        }
        let mut cursor = start;
        while cursor <= end {
            values.push(if wrap_week { cursor % 7 } else { cursor });
            cursor += step;
        }
    }
    if values.is_empty() {
        return Err(format!("empty field {raw:?}"));
    }
    values.sort_unstable();
    values.dedup();
    let covers_all =
        (high - low + 1) == 7 && values.len() == 7 || values.len() == (high - low + 1) as usize;
    if raw == "*" || covers_all {
        Ok(CronField::Any)
    } else {
        Ok(CronField::Values(values))
    }
}

impl CronSchedule {
    /// Parses a five-field cron expression.
    pub fn parse(spec: &str) -> Result<CronSchedule, String> {
        let parts: Vec<&str> = spec.split_whitespace().collect();
        if parts.len() != 5 {
            return Err(format!("expected 5 fields, got {}", parts.len()));
        }
        Ok(CronSchedule {
            minutes: parse_field(parts[0], 0, 59, false)?,
            hours: parse_field(parts[1], 0, 23, false)?,
            days_of_month: parse_field(parts[2], 1, 31, false)?,
            months: parse_field(parts[3], 1, 12, false)?,
            days_of_week: parse_field(parts[4], 0, 7, true)?,
        })
    }

    /// Whether the date-time satisfies every field.
    pub fn matches(&self, date: &DateTime) -> bool {
        self.minutes.contains(date.minute)
            && self.hours.contains(date.hour)
            && self.months.contains(date.month)
            && self.dom_dow_match(date)
    }

    fn dom_dow_match(&self, date: &DateTime) -> bool {
        let dom = self.days_of_month.contains(date.day);
        let dow = self.days_of_week.contains(date.day_of_week() % 7);
        match (
            self.days_of_month == CronField::Any,
            self.days_of_week == CronField::Any,
        ) {
            (true, true) => true,
            (false, true) => dom,
            (true, false) => dow,
            (false, false) => dom || dow,
        }
    }

    /// The next matching date-time strictly after the given one.
    pub fn next_fire_after(&self, after: &DateTime) -> Option<DateTime> {
        let mut cursor = *after;
        for _ in 0..(366 * 24 * 60) {
            cursor = next_minute(&cursor)?;
            if self.matches(&cursor) {
                return Some(cursor);
            }
        }
        None
    }
}

fn next_minute(date: &DateTime) -> Option<DateTime> {
    let total = date.hour * 60 + date.minute + 1;
    let day_carry = total / (24 * 60);
    let hour = (total % (24 * 60)) / 60;
    let minute = (total % (24 * 60)) % 60;
    if day_carry == 0 {
        return Some(DateTime {
            hour,
            minute,
            second: 0,
            ..*date
        });
    }
    let mut next_day = DateTime {
        hour: 0,
        minute: 0,
        second: 0,
        ..*date
    };
    let (mut year, mut month, mut day) = (next_day.year, next_day.month, next_day.day + 1);
    for _ in 0..2 {
        if day <= days_in_month(year, month) {
            break;
        }
        day = 1;
        month += 1;
        if month > 12 {
            month = 1;
            year += 1;
        }
    }
    next_day.year = year;
    next_day.month = month;
    next_day.day = day;
    Some(next_day)
}
