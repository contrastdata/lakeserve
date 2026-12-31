use std::sync::OnceLock;

use arrow::datatypes::TimeUnit;
use iana_time_zone::get_timezone;

pub const MICROS_PER_SECOND: i64 = 1_000_000;

pub const MICROS_PER_MINUTE: i64 = 60 * 1_000_000;

pub const MICROS_PER_HOUR: i64 = 3_600 * 1_000_000;

pub const MICROS_PER_DAY: i64 = 24 * 3_600 * 1_000_000;

// The largest absolute offset that `SET TIME ZONE INTERVAL ...` accepts.
pub const MAX_TIME_ZONE_OFFSET_MICROS: u64 = (18 * MICROS_PER_HOUR) as u64;

/// The default session time zone, resolved once the way the JVM picks its default zone:
/// the `TZ` environment variable, then the host's configured zone, then UTC.
pub fn get_system_timezone() -> &'static str {
    static SYSTEM_TIMEZONE: OnceLock<String> = OnceLock::new();
    SYSTEM_TIMEZONE.get_or_init(|| {
        if let Ok(tz) = std::env::var("TZ") {
            let tz = tz.trim_start_matches(':');
            if !tz.is_empty() && !tz.starts_with('/') {
                return tz.to_string();
            }
        }
        get_timezone().unwrap_or_else(|e| {
            log::warn!("cannot determine the system time zone ({e}); using UTC");
            "UTC".to_string()
        })
    })
}

/// A word that Spark reads as a date or a time where a query has it as a constant string, as in
/// `DATE 'today'`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpecialDatetime {
    Epoch,
    Now,
    Today,
    Tomorrow,
    Yesterday,
}

impl SpecialDatetime {
    /// Splits `text` into such a word, in any case, and the name of a time zone, which may follow it
    /// except after `now`. The zone has no effect on the value, but must exist.
    pub fn parse(text: &str) -> Option<(Self, &str)> {
        let text = text.trim_matches(|c| c <= ' ');
        let end = text
            .find(|c: char| !c.is_ascii_alphabetic())
            .unwrap_or(text.len());
        let (word, zone) = text.split_at(end);
        let special = [
            ("epoch", Self::Epoch),
            ("now", Self::Now),
            ("today", Self::Today),
            ("tomorrow", Self::Tomorrow),
            ("yesterday", Self::Yesterday),
        ]
        .into_iter()
        .find_map(|(name, special)| word.eq_ignore_ascii_case(name).then_some(special))?;
        let zone = zone.trim_start_matches([' ', '\t']);
        (zone.is_empty() || special != Self::Now).then_some((special, zone))
    }
}

pub const fn time_unit_to_multiplier(time_unit: &TimeUnit) -> i64 {
    match time_unit {
        TimeUnit::Second => 1i64,
        TimeUnit::Millisecond => 1000i64,
        TimeUnit::Microsecond => 1_000_000i64,
        TimeUnit::Nanosecond => 1_000_000_000i64,
    }
}

// Zones whose local microseconds equal UTC, including outside Chrono's date range.
pub fn is_fixed_zero_offset_timezone(timezone: &str) -> bool {
    matches!(
        timezone,
        "Z" | "UT" | "+00" | "-00" | "+0000" | "-0000" | "+00:00" | "-00:00"
    ) || matches!(
        timezone.strip_prefix("Etc/").unwrap_or(timezone),
        "GMT" | "GMT+0" | "GMT-0" | "GMT0" | "Greenwich" | "UCT" | "UTC" | "Universal" | "Zulu"
    )
}

// Convert an epoch day in the timestamp range to its proleptic Gregorian date.
pub fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let days = days + 719_468;
    let era = days.div_euclid(146_097);
    let day_of_era = days - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let mut year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted_month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * shifted_month + 2) / 5 + 1;
    let month = shifted_month + if shifted_month < 10 { 3 } else { -9 };
    year += if month <= 2 { 1 } else { 0 };
    (year, month as u32, day as u32)
}

pub fn timezone_alias_to_timezone(value: &str) -> &str {
    match value {
        "ACT" => "Australia/Darwin",
        "AET" => "Australia/Sydney",
        "AGT" => "America/Argentina/Buenos_Aires",
        "ART" => "Africa/Cairo",
        "AST" => "America/Anchorage",
        "BET" => "America/Sao_Paulo",
        "BST" => "Asia/Dhaka",
        "CAT" => "Africa/Harare",
        "CNT" => "America/St_Johns",
        "CST" => "America/Chicago",
        "CTT" => "Asia/Shanghai",
        "EAT" => "Africa/Addis_Ababa",
        "ECT" => "Europe/Paris",
        "IET" => "America/Indiana/Indianapolis",
        "IST" => "Asia/Kolkata",
        "JST" => "Asia/Tokyo",
        "MIT" => "Pacific/Apia",
        "NET" => "Asia/Yerevan",
        "NST" => "Pacific/Auckland",
        "PLT" => "Asia/Karachi",
        "PNT" => "America/Phoenix",
        "PRT" => "America/Puerto_Rico",
        "PST" => "America/Los_Angeles",
        "SST" => "Pacific/Guadalcanal",
        "VST" => "Asia/Ho_Chi_Minh",
        "EST" => "-05:00",
        "MST" => "-07:00",
        "HST" => "-10:00",
        _ => value,
    }
}
