use chrono::{Datelike, FixedOffset, NaiveDateTime, Timelike};
use datafusion_common::Result;

use super::locale::LocaleData;
use super::pattern::{
    DateTimeField, DateTimeFieldSpec, DateTimeFormat, DateTimeItem, FieldStyle, FractionField,
    FractionSpec, ZoneField, ZoneSpec,
};

#[derive(Debug, Clone, Copy)]
pub struct TimeZoneDisplay<'a> {
    pub offset: FixedOffset,
    pub name: Option<&'a str>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimestampKind {
    Normal,
    LocalTimestamp,
    NonlocalTimestamp,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimePrecision {
    Second,
    Millisecond,
    Microsecond,
    Nanosecond,
}

#[derive(Debug, Clone, Copy)]
pub struct DateTimeFormatInput<'a> {
    pub datetime: NaiveDateTime,
    pub timezone: Option<TimeZoneDisplay<'a>>,
    pub zone_id: Option<&'a str>,
    pub timestamp_kind: TimestampKind,
    pub precision: TimePrecision,
}

impl DateTimeFormat {
    pub fn format(&self, input: DateTimeFormatInput<'_>) -> Result<String> {
        let mut output = String::with_capacity(32);
        self.format_to(input, &mut output)?;
        Ok(output)
    }

    /// Appends the text of a timestamp.
    pub fn format_to(&self, input: DateTimeFormatInput<'_>, output: &mut String) -> Result<()> {
        format_items(&self.items, input, self.locale.data(), output)
    }
}

fn format_items(
    items: &[DateTimeItem],
    input: DateTimeFormatInput<'_>,
    locale: &LocaleData,
    output: &mut String,
) -> Result<()> {
    for item in items {
        match item {
            DateTimeItem::Literal(value) => output.push_str(value),
            DateTimeItem::Field(field_spec) => {
                format_field_spec(field_spec, input, locale, output);
            }
            DateTimeItem::Fraction(fraction_spec) => {
                format_fraction_spec(fraction_spec, input, output);
            }
            DateTimeItem::Zone(zone_spec) => {
                format_zone_spec(zone_spec, input, output);
            }
            DateTimeItem::Optional(items) => {
                format_items(items, input, locale, output)?;
            }
        }
    }
    Ok(())
}

fn format_year(year: i32, count: usize, output: &mut String) {
    if count == 4 && (0..10_000).contains(&year) {
        push_two_digits(year as usize / 100, output);
        push_two_digits(year as usize % 100, output);
    } else if count == 2 {
        push_padded((year % 100).abs() as i64, 2, output);
    } else {
        if count >= 4 && year > 0 && year.ilog10() as usize >= count {
            output.push('+');
        }
        push_padded(year as i64, if count == 1 { 0 } else { count }, output);
    }
}

fn format_month(month: u32, count: usize, locale: &LocaleData, output: &mut String) {
    match count {
        1 => push_padded(month as i64, 0, output),
        2 => push_padded(month as i64, 2, output),
        3 => output.push_str(locale.months_short[(month - 1) as usize]),
        4 => output.push_str(locale.months_full[(month - 1) as usize]),
        _ => output.push_str(first_char(locale.months_full[(month - 1) as usize])),
    }
}

fn format_weekday_text(weekday: usize, count: usize, locale: &LocaleData, output: &mut String) {
    match count {
        4 => output.push_str(locale.weekdays_full[weekday]),
        5.. => output.push_str(first_char(locale.weekdays_full[weekday])),
        _ => output.push_str(locale.weekdays_short[weekday]),
    }
}

fn first_char(value: &str) -> &str {
    value
        .char_indices()
        .nth(1)
        .map(|(index, _)| &value[..index])
        .unwrap_or(value)
}

fn format_quarter(quarter: u32, count: usize, locale: &LocaleData, output: &mut String) {
    match count {
        1 => output.push_str(&quarter.to_string()),
        2 => push_padded(quarter as i64, 2, output),
        3 => output.push_str(locale.quarters_short[(quarter - 1) as usize]),
        4 => output.push_str(locale.quarters_full[(quarter - 1) as usize]),
        5 => output.push_str(&quarter.to_string()), // narrow style
        _ => output.push_str(&quarter.to_string()),
    }
}

fn format_fraction(nanos: u32, count: usize, output: &mut String) {
    let count = count.min(9);
    if count > 0 {
        push_padded(
            i64::from(nanos / 10_u32.pow(9 - count as u32)),
            count,
            output,
        );
    }
}

fn format_era(is_bc: bool, count: usize, locale: &LocaleData, output: &mut String) {
    let index = usize::from(!is_bc);
    match count {
        1..=3 => output.push_str(locale.eras_short[index]),
        4 => output.push_str(locale.eras_full[index]),
        5 => output.push_str(locale.eras_narrow[index]),
        _ => output.push_str(locale.eras_short[index]),
    }
}

fn format_offset(
    timezone: Option<TimeZoneDisplay<'_>>,
    count: usize,
    zero_as_z: bool,
    output: &mut String,
) {
    let seconds = timezone.map(|tz| tz.offset.local_minus_utc()).unwrap_or(0);
    if zero_as_z && seconds == 0 {
        output.push('Z');
        return;
    }
    let minutes = seconds.abs() % 3600 / 60;
    let offset_seconds = seconds.abs() % 60;
    match count {
        1 => push_offset(seconds, false, minutes != 0, false, output),
        2 => push_offset(seconds, false, true, false, output),
        3 => push_offset(seconds, true, true, false, output),
        4 => push_offset(seconds, false, true, offset_seconds != 0, output),
        5 => push_offset(seconds, true, true, offset_seconds != 0, output),
        _ => unreachable!("offset pattern width is validated when the pattern is parsed"),
    }
}

fn format_localized_offset(
    timezone: Option<TimeZoneDisplay<'_>>,
    count: usize,
    output: &mut String,
) {
    let seconds = timezone.map(|tz| tz.offset.local_minus_utc()).unwrap_or(0);
    output.push_str("GMT");
    if seconds == 0 {
        return;
    }
    push_offset(
        seconds,
        count == 4,
        true,
        count == 4 && seconds % 60 != 0,
        output,
    );
}

fn push_offset(
    seconds: i32,
    colon: bool,
    include_minutes: bool,
    include_seconds: bool,
    output: &mut String,
) {
    let sign = if seconds < 0 { '-' } else { '+' };
    let seconds = seconds.abs();
    let hours = seconds / 3600;
    let minutes = seconds % 3600 / 60;
    let seconds = seconds % 60;
    output.push(sign);
    push_padded(hours as i64, 2, output);
    if include_minutes {
        if colon {
            output.push(':');
        }
        push_padded(minutes as i64, 2, output);
    }
    if include_seconds {
        if colon {
            output.push(':');
        }
        push_padded(seconds as i64, 2, output);
    }
}

/// Appends a number below 100.
fn push_two_digits(number: usize, output: &mut String) {
    const NUMBERS: &str = "\
        0001020304050607080910111213141516171819\
        2021222324252627282930313233343536373839\
        4041424344454647484950515253545556575859\
        6061626364656667686970717273747576777879\
        8081828384858687888990919293949596979899";
    output.push_str(&NUMBERS[2 * number..2 * number + 2]);
}

/// Appends a number with zeros in front up to `width` digits.
fn push_padded(value: i64, width: usize, output: &mut String) {
    if width == 2 && (0..100).contains(&value) {
        return push_two_digits(value as usize, output);
    }
    if value < 0 {
        output.push('-');
    }
    let mut digits = [b'0'; 20];
    let mut start = digits.len();
    let mut rest = value.unsigned_abs();
    while rest > 0 || start == digits.len() {
        start -= 1;
        digits[start] = b'0' + (rest % 10) as u8;
        rest /= 10;
    }
    for _ in digits.len() - start..width {
        output.push('0');
    }
    output.extend(digits[start..].iter().map(|digit| char::from(*digit)));
}

// New formatting functions for typed field specifications

fn format_field_spec(
    spec: &DateTimeFieldSpec,
    input: DateTimeFormatInput<'_>,
    locale: &LocaleData,
    output: &mut String,
) {
    let datetime = input.datetime;
    match spec.kind {
        DateTimeField::Era => {
            format_era(datetime.year() <= 0, spec.width, locale, output);
        }
        DateTimeField::ProlepticYear => {
            format_year(datetime.year(), spec.width, output);
        }
        DateTimeField::YearOfEra => {
            let year = datetime.year();
            let year_of_era = if year <= 0 { 1 - year } else { year };
            format_year(year_of_era, spec.width, output);
        }
        DateTimeField::WeekBasedYear => {
            format_year(datetime.iso_week().year(), spec.width, output);
        }
        DateTimeField::QuarterOfYear => {
            format_quarter((datetime.month0() / 3) + 1, spec.width, locale, output);
        }
        DateTimeField::MonthOfYear => {
            format_month(datetime.month(), spec.width, locale, output);
        }
        DateTimeField::DayOfMonth => {
            push_padded(
                datetime.day() as i64,
                if spec.width == 1 { 0 } else { spec.width },
                output,
            );
        }
        DateTimeField::DayOfYear => {
            push_padded(datetime.ordinal() as i64, spec.width, output);
        }
        DateTimeField::DayOfWeek => match spec.style {
            FieldStyle::Numeric | FieldStyle::LocalizedNumeric => {
                push_padded(
                    datetime.weekday().number_from_monday() as i64,
                    if spec.width == 1 { 0 } else { spec.width },
                    output,
                );
            }
            _ => {
                format_weekday_text(
                    datetime.weekday().num_days_from_monday() as usize,
                    spec.width,
                    locale,
                    output,
                );
            }
        },
        DateTimeField::WeekOfWeekBasedYear => {
            push_padded(
                datetime.iso_week().week() as i64,
                if spec.width == 1 { 0 } else { spec.width },
                output,
            );
        }
        DateTimeField::WeekOfMonth => {
            push_padded(
                ((datetime.day() - 1) / 7 + 1) as i64,
                if spec.width == 1 { 0 } else { spec.width },
                output,
            );
        }
        DateTimeField::AlignedWeekOfMonth => {
            push_padded(
                ((datetime.day() - 1) % 7 + 1) as i64,
                if spec.width == 1 { 0 } else { spec.width },
                output,
            );
        }
        DateTimeField::AmPmOfDay => {
            output.push_str(locale.am_pm[usize::from(datetime.hour() >= 12)]);
        }
        DateTimeField::HourOfDay => {
            push_padded(
                datetime.hour() as i64,
                if spec.width == 1 { 0 } else { spec.width },
                output,
            );
        }
        DateTimeField::ClockHourOfDay => {
            let hour = if datetime.hour() == 0 {
                24
            } else {
                datetime.hour()
            };
            push_padded(
                hour as i64,
                if spec.width == 1 { 0 } else { spec.width },
                output,
            );
        }
        DateTimeField::HourOfAmPm => {
            push_padded(
                (datetime.hour() % 12) as i64,
                if spec.width == 1 { 0 } else { spec.width },
                output,
            );
        }
        DateTimeField::ClockHourOfAmPm => {
            let hour = datetime.hour() % 12;
            push_padded(
                if hour == 0 { 12 } else { hour } as i64,
                if spec.width == 1 { 0 } else { spec.width },
                output,
            );
        }
        DateTimeField::MinuteOfHour => {
            push_padded(
                datetime.minute() as i64,
                if spec.width == 1 { 0 } else { spec.width },
                output,
            );
        }
        DateTimeField::SecondOfMinute => {
            push_padded(
                datetime.second() as i64,
                if spec.width == 1 { 0 } else { spec.width },
                output,
            );
        }
        DateTimeField::MilliOfDay => {
            let millis = ((((datetime.hour() * 60) + datetime.minute()) * 60 + datetime.second())
                * 1000)
                + datetime.nanosecond() / 1_000_000;
            push_padded(
                millis as i64,
                if spec.width == 1 { 0 } else { spec.width },
                output,
            );
        }
        DateTimeField::NanoOfSecond => {
            push_padded(
                datetime.nanosecond() as i64,
                if spec.width == 1 { 0 } else { spec.width },
                output,
            );
        }
        DateTimeField::NanoOfDay => {
            let nanos = (((datetime.hour() as u64 * 60 + datetime.minute() as u64) * 60
                + datetime.second() as u64)
                * 1_000_000_000)
                + datetime.nanosecond() as u64;
            push_padded(
                nanos as i64,
                if spec.width == 1 { 0 } else { spec.width },
                output,
            );
        }
    }
}

fn format_fraction_spec(spec: &FractionSpec, input: DateTimeFormatInput<'_>, output: &mut String) {
    let datetime = input.datetime;
    match spec.field {
        FractionField::NanoOfSecond => {
            format_fraction(datetime.nanosecond(), spec.min_width, output)
        }
    }
}

fn format_zone_spec(spec: &ZoneSpec, input: DateTimeFormatInput<'_>, output: &mut String) {
    match spec.kind {
        ZoneField::IsoOffset => {
            format_offset(input.timezone, spec.width, spec.zero_as_z, output);
        }
        ZoneField::Rfc822Offset => {
            let seconds = input
                .timezone
                .map(|tz| tz.offset.local_minus_utc())
                .unwrap_or(0);
            push_offset(seconds, false, true, false, output);
        }
        ZoneField::LocalizedOffset => {
            format_localized_offset(input.timezone, spec.width, output);
        }
        ZoneField::ZoneId => {
            output.push_str(
                input
                    .zone_id
                    .or_else(|| input.timezone.and_then(|tz| tz.name))
                    .unwrap_or("UTC"),
            );
        }
        ZoneField::ZoneName => {
            output.push_str(input.timezone.and_then(|tz| tz.name).unwrap_or("UTC"));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_are_padded_with_zeros() {
        for (value, width, expected) in [
            (0, 0, "0"),
            (0, 2, "00"),
            (7, 2, "07"),
            (12, 0, "12"),
            (123, 2, "123"),
            (-5, 4, "-0005"),
            (i64::MIN, 0, "-9223372036854775808"),
            (5, 25, "0000000000000000000000005"),
        ] {
            let mut output = String::new();
            push_padded(value, width, &mut output);
            assert_eq!(output, expected);
        }
        for number in 0..10_100 {
            let (mut padded, mut year) = (String::new(), String::new());
            push_padded(number, 2, &mut padded);
            format_year(number as i32, 4, &mut year);
            assert_eq!(padded, format!("{number:02}"));
            let sign = if number > 9999 { "+" } else { "" };
            assert_eq!(year, format!("{sign}{number:04}"));
        }
        let mut output = String::new();
        format_fraction(1_234_567, 6, &mut output);
        format_fraction(1_234_567, 0, &mut output);
        format_fraction(999_999_999, 12, &mut output);
        assert_eq!(output, "001234999999999");
    }
}
