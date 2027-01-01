use chrono::NaiveDate;
use lakeserve_common::utils::string::is_spark_whitespace_or_iso_control;

/// The pattern of the dates that [`plain_date`] reads.
pub(crate) const PLAIN_DATE_PATTERN: &str = "yyyy-MM-dd";

/// The number that `N` digits write.
fn number<const N: usize>(digits: &[u8; N]) -> Option<u32> {
    let mut number = 0;
    let mut valid = true;
    for byte in digits {
        let digit = byte.wrapping_sub(b'0');
        valid &= digit < 10;
        number = number * 10 + u32::from(digit);
    }
    valid.then_some(number)
}

/// The year, the month and the day of a text like `2024-01-31`, whether or not there is that day.
fn date_parts(text: &[u8; 10]) -> Option<[u32; 3]> {
    let [y0, y1, y2, y3, b'-', m0, m1, b'-', d0, d1] = *text else {
        return None;
    };
    Some([
        number(&[y0, y1, y2, y3])?,
        number(&[m0, m1])?,
        number(&[d0, d1])?,
    ])
}

/// The date that a text writes with just 4, 2 and 2 digits, as most do. `None` says nothing about
/// any other text.
pub(crate) fn plain_date(text: &str) -> Option<NaiveDate> {
    let [year, month, day] = date_parts(text.as_bytes().try_into().ok()?)?;
    NaiveDate::from_ymd_opt(year as i32, month, day)
}

/// The segments of a text like `2024-01-31 23:59:59.123`, with or without a fraction. `None` says
/// nothing about any other text.
fn plain_timestamp(text: &[u8]) -> Option<ParsedTimestamp> {
    let (date, time) = text.split_first_chunk()?;
    let (time, fraction) = time.split_first_chunk()?;
    let [b' ' | b'T', h0, h1, b':', m0, m1, b':', s0, s1] = *time else {
        return None;
    };
    let [year, month, day] = date_parts(date)?;
    let (hour, minute, second) = (number(&[h0, h1])?, number(&[m0, m1])?, number(&[s0, s1])?);
    let micros = match fraction {
        [] => 0,
        [b'.', digits @ ..] if digits.len() <= 6 => {
            let mut micros = [b'0'; 6];
            micros[..digits.len()].copy_from_slice(digits);
            number(&micros)?
        }
        _ => return None,
    };
    let segments = [year, month, day, hour, minute, second, micros, 0, 0].map(i64::from);
    Some(ParsedTimestamp {
        segments,
        timezone: None,
        just_time: false,
    })
}

/// The parsed pieces of a timestamp string: nine integer segments
/// (year, month, day, hour, minute, second, microsecond, and two spare zone
/// segments), an optional timezone string, and whether only a time was given.
#[derive(Debug, PartialEq)]
pub(crate) struct ParsedTimestamp {
    pub(crate) segments: [i64; 9],
    pub(crate) timezone: Option<String>,
    pub(crate) just_time: bool,
}

fn is_valid_timestamp_digits(segment: usize, digits: usize) -> bool {
    const MAX_DIGITS_YEAR: usize = 6;
    segment == 6
        || (segment == 0 && (4..=MAX_DIGITS_YEAR).contains(&digits))
        || (segment == 7 && digits <= 2)
        || (segment != 0 && segment != 6 && segment != 7 && (1..=2).contains(&digits))
}

/// Splits a Spark timestamp string into numeric and timezone components.
pub(crate) fn parse_timestamp_string(value: &str) -> Option<ParsedTimestamp> {
    plain_timestamp(value.as_bytes()).or_else(|| parse_any_timestamp(value))
}

fn parse_any_timestamp(value: &str) -> Option<ParsedTimestamp> {
    let bytes = value.as_bytes();
    let mut segments: [i64; 9] = [1, 1, 1, 0, 0, 0, 0, 0, 0];
    let mut segment = 0usize;
    let mut current_value = 0i64;
    let mut current_digits = 0usize;

    let mut start = 0;
    while start < bytes.len() && is_spark_whitespace_or_iso_control(bytes[start]) {
        start += 1;
    }
    let mut end = bytes.len();
    while end > start && is_spark_whitespace_or_iso_control(bytes[end - 1]) {
        end -= 1;
    }
    if start == end {
        return None;
    }

    let mut fractional_digits = 0usize;
    let mut just_time = false;
    let mut timezone = None;
    let mut year_sign = None;
    let mut position = start;
    if bytes[position] == b'-' || bytes[position] == b'+' {
        year_sign = Some(if bytes[position] == b'-' { -1 } else { 1 });
        position += 1;
    }

    while position < end {
        let byte = bytes[position];
        if byte.is_ascii_digit() {
            let parsed = i64::from(byte - b'0');
            if segment == 6 {
                fractional_digits += 1;
            }
            if segment != 6 || current_digits < 6 {
                current_value = current_value.checked_mul(10)?.checked_add(parsed)?;
            }
            current_digits += 1;
        } else if position == 0 && byte == b'T' {
            just_time = true;
            segment += 3;
        } else if segment < 2 {
            if byte == b'-' {
                if !is_valid_timestamp_digits(segment, current_digits) {
                    return None;
                }
                segments[segment] = current_value;
                current_value = 0;
                current_digits = 0;
                segment += 1;
            } else if segment == 0 && byte == b':' && year_sign.is_none() {
                just_time = true;
                if !is_valid_timestamp_digits(3, current_digits) {
                    return None;
                }
                segments[3] = current_value;
                current_value = 0;
                current_digits = 0;
                segment = 4;
            } else {
                return None;
            }
        } else if segment == 2 {
            if byte == b' ' || byte == b'T' {
                if !is_valid_timestamp_digits(segment, current_digits) {
                    return None;
                }
                segments[segment] = current_value;
                current_value = 0;
                current_digits = 0;
                segment += 1;
            } else {
                return None;
            }
        } else if segment == 3 || segment == 4 {
            if byte == b':' {
                if !is_valid_timestamp_digits(segment, current_digits) {
                    return None;
                }
                segments[segment] = current_value;
                current_value = 0;
                current_digits = 0;
                segment += 1;
            } else {
                return None;
            }
        } else if segment == 5 || segment == 6 {
            if byte == b'.' && segment == 5 {
                if !is_valid_timestamp_digits(segment, current_digits) {
                    return None;
                }
                segments[segment] = current_value;
                current_value = 0;
                current_digits = 0;
                segment += 1;
            } else {
                if !is_valid_timestamp_digits(segment, current_digits) {
                    return None;
                }
                segments[segment] = current_value;
                current_value = 0;
                current_digits = 0;
                segment += 1;
                timezone = Some(String::from_utf8_lossy(&bytes[position..end]).into_owned());
                position = end - 1;
            }
            if segment == 6 && byte != b'.' {
                segment += 1;
            }
        } else if segment < segments.len() && (byte == b':' || byte == b' ') {
            if !is_valid_timestamp_digits(segment, current_digits) {
                return None;
            }
            segments[segment] = current_value;
            current_value = 0;
            current_digits = 0;
            segment += 1;
        } else {
            return None;
        }
        position += 1;
    }

    if segment >= segments.len() || !is_valid_timestamp_digits(segment, current_digits) {
        return None;
    }
    segments[segment] = current_value;

    while fractional_digits < 6 {
        segments[6] *= 10;
        fractional_digits += 1;
    }

    segments[0] *= year_sign.unwrap_or(1);
    Some(ParsedTimestamp {
        segments,
        timezone,
        just_time,
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    use super::*;

    #[test]
    fn leading_whitespace_before_time_only_t_is_invalid() {
        assert!(parse_timestamp_string("T12:34:56").is_some());
        assert!(parse_timestamp_string(" T12:34:56 ").is_none());
        assert!(parse_timestamp_string(" 12:34:56 ").is_some());
    }

    /// Texts like those of dates and timestamps, most of them wrong in one or two characters.
    pub(crate) fn hostile_timestamps() -> impl Iterator<Item = String> {
        let mut rng = StdRng::seed_from_u64(7);
        (0..60_000).map(move |_| {
            let mut field = |max: u32| rng.random_range(0..=max);
            let mut text = format!("{:04}-{:02}-{:02}", field(9999), field(13), field(32));
            if field(3) > 0 {
                let separator = [' ', 'T'][field(1) as usize];
                let (hour, minute, second) = (field(25), field(61), field(61));
                text.push_str(&format!("{separator}{hour:02}:{minute:02}:{second:02}"));
                let digits = field(8) as usize;
                if digits > 0 {
                    text.push_str(&format!(".{:08}", field(99_999_999))[..=digits]);
                }
            }
            for _ in 0..field(2) {
                let at = field(text.len() as u32 - 1) as usize;
                let other = b"0129-:. T+Zz/\t\0"[field(14) as usize] as char;
                match field(2) {
                    0 => text.insert(at, other),
                    1 => text.replace_range(at..=at, other.encode_utf8(&mut [0; 4])),
                    _ => drop(text.remove(at)),
                }
            }
            text
        })
    }

    #[test]
    fn plain_timestamps_are_read_as_any_other() {
        let mut plain = 0;
        for text in hostile_timestamps()
            .chain(["", "é024-01-01", "2024-01-01 00:00:00.é"].map(String::from))
        {
            if let Some(timestamp) = plain_timestamp(text.as_bytes()) {
                plain += 1;
                assert_eq!(Some(timestamp), parse_any_timestamp(&text), "{text:?}");
            }
        }
        assert!(plain > 10_000);
    }
}
