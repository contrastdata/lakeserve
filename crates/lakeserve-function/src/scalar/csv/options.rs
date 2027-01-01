use datafusion::arrow::array::{Array, MapArray};
use datafusion::error::Result;
use datafusion_common::exec_err;

use crate::scalar::text_format::TextOptions;

/// Which CSV expression function is reading the options.
///
/// Spark validates almost every option identically in all three, but not quite: only the writer
/// rejects an empty `lineSep`, and only `from_csv` rejects the `DROPMALFORMED` parse mode.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum CsvFunction {
    From,
    To,
    SchemaOf,
    /// A read of files.
    Read,
}

impl CsvFunction {
    fn name(self) -> &'static str {
        match self {
            Self::From => "from_csv",
            Self::To => "to_csv",
            Self::SchemaOf => "schema_of_csv",
            Self::Read => "read_csv",
        }
    }
}

/// The boolean options that Spark's `CSVOptions` parses with `getBool`, which reports
/// `<option> flag can be true or false.` on a non-boolean value.
const BOOL_OPTIONS: [&str; 9] = [
    "header",
    "inferSchema",
    "ignoreLeadingWhiteSpace",
    "ignoreTrailingWhiteSpace",
    "escapeQuotes",
    "quoteAll",
    "enforceSchema",
    "preferDate",
    "columnPruning",
];

/// Boolean options Spark reads with Scala's `String.toBoolean` instead of `getBool`, so a bad
/// value is reported as `For input string: "<value>"`. `multiLine` is one of these; the rest are
/// inherited from the file-source options and validated just as eagerly.
const TO_BOOLEAN_OPTIONS: [&str; 4] = [
    "multiLine",
    "enableDateTimeParsingFallback",
    "ignoreCorruptFiles",
    "ignoreMissingFiles",
];

/// Options Spark reads with `CSVOptions.getChar`. An empty value means "no character" and is
/// accepted; anything longer than one character is rejected.
const SINGLE_CHAR_OPTIONS: [&str; 4] = ["quote", "escape", "comment", "charToEscapeQuoteEscaping"];

/// Integer options Spark reads with `getInt`, reporting `<option> should be an integer. Found <v>.`.
const INT_OPTIONS: [&str; 2] = ["maxColumns", "maxCharsPerColumn"];
/// Integer options Spark reads with a bare `.toInt`, reporting `For input string: "<value>"`.
const TO_INT_OPTIONS: [&str; 1] = ["inputBufferSize"];
const SAMPLING_RATIO_OPTION: &str = "samplingRatio";
const UNESCAPED_QUOTE_HANDLING_OPTION: &str = "unescapedQuoteHandling";
const UNESCAPED_QUOTE_HANDLING_VALUES: [&str; 5] = [
    "STOP_AT_CLOSING_QUOTE",
    "BACK_TO_DELIMITER",
    "STOP_AT_DELIMITER",
    "SKIP_VALUE",
    "RAISE_ERROR",
];
const LINE_SEP_OPTION: &str = "lineSep";
const MODE_OPTION: &str = "mode";
const DROP_MALFORMED_MODE: &str = "DROPMALFORMED";

/// The charset values Spark's `CSVOptions` accepts. Spark reads `encoding`, falling back to its
/// alias `charset`, and validates only the effective value against this set (reporting
/// `[INVALID_PARAMETER_VALUE.CHARSET]` otherwise). The set is narrower than Java's: `Shift_JIS`,
/// for one, is rejected.
const VALID_CHARSETS: [&str; 7] = [
    "iso-8859-1",
    "us-ascii",
    "utf-16",
    "utf-16be",
    "utf-16le",
    "utf-32",
    "utf-8",
];

/// The codecs Spark accepts for `compression` (and its fallback alias `codec`), validating only
/// the effective value and reporting `[CODEC_NOT_AVAILABLE]` otherwise. There is no `gz` alias and
/// `zstd` is not among them.
const VALID_CODECS: [&str; 7] = [
    "bzip2",
    "deflate",
    "uncompressed",
    "snappy",
    "none",
    "lz4",
    "gzip",
];

/// The options in the argument of a function.
///
/// Spark reads CSV options through a `CaseInsensitiveMap`, so `SEP` selects the same option as
/// `sep` and a later case-variant of a key shadows an earlier one: the last match wins.
pub(super) fn options_of(map: Option<&MapArray>) -> TextOptions {
    let mut entries = TextOptions::from_map(map).entries().to_vec();
    entries.reverse();
    TextOptions::new(entries)
}

/// Returns the text between two values, which is a comma by default. As in Spark's
/// `CSVExprUtils.toDelimiterStr`, a backslash and a letter such as `\\t` can stand for a character.
pub(super) fn separator(options: &TextOptions) -> Result<String> {
    let text = options.get("sep").or(options.get("delimiter"));
    let text = text.unwrap_or(",");
    if text.is_empty() {
        return exec_err!("Delimiter cannot be empty");
    }
    let mut separator = String::with_capacity(text.len());
    let mut chars = text.chars();
    while let Some(c) = chars.next() {
        separator.push(match c {
            '\\' => match chars.next() {
                Some('t') => '\t',
                Some('r') => '\r',
                Some('b') => '\u{8}',
                Some('f') => '\u{c}',
                Some(c @ ('"' | '\'' | '\\')) => c,
                _ => {
                    return exec_err!(
                        "[INVALID_DELIMITER_VALUE.UNSUPPORTED_SPECIAL_CHARACTER] Invalid value for delimiter. Unsupported special character for delimiter: {text}."
                    );
                }
            },
            c => c,
        });
    }
    Ok(separator)
}

/// Rejects a structurally invalid options map (a NULL key or value) the way Spark does during
/// map conversion, before any input row is evaluated.
///
/// This is the only part of option handling that is eager: Spark fails the call for a NULL entry
/// even when the input is NULL and even under a key it does not know, because the failure happens
/// while building the options, not while parsing a row. Value validation, by contrast, is lazy
/// (see [`validate_options`]).
pub(super) fn reject_null_entries(map: &MapArray, function: CsvFunction) -> Result<()> {
    if map.is_empty() || map.is_null(0) {
        return Ok(());
    }
    // The map is the same in all rows.
    if map
        .value(0)
        .columns()
        .iter()
        .any(|column| column.null_count() > 0)
    {
        return exec_err!(
            "Failed preparing of the function `{}` for call. Please, double check function's arguments.",
            function.name()
        );
    }
    Ok(())
}

/// Rejects an invalid value for any CSV option present in `options`.
///
/// Read-driven, matching Spark: each canonical option is validated by reading its effective value
/// from the case-insensitive map (last case-variant wins, via [`options_of`]), not by scanning raw
/// entries. A shadowed value (an earlier case-variant, or the losing side of an alias such as
/// `delimiter` when `sep` is present) is never read and therefore never validated.
///
/// Spark builds `CSVOptions` eagerly relative to other options (so `from_csv` rejects a bad
/// `quoteAll` and `to_csv` rejects a bad `header`) but lazily relative to the input: a bad value is
/// not seen when every input row is NULL. Callers therefore invoke this only when the input has at
/// least one non-null row; the structural NULL-entry check ([`reject_null_entries`]) runs
/// unconditionally instead. Unknown keys are ignored, also matching Spark.
pub(super) fn validate_options(options: &TextOptions, function: CsvFunction) -> Result<()> {
    for option in BOOL_OPTIONS {
        if let Some(value) = options.get(option) {
            parse_bool_option(Some(value), option, false)?;
        }
    }
    // Read with Scala's `String.toBoolean`, which quotes the value instead of naming the option.
    for option in TO_BOOLEAN_OPTIONS {
        if let Some(value) = options.get(option)
            && !fold_eq(value, "true")
            && !fold_eq(value, "false")
        {
            return exec_err!("For input string: \"{value}\"");
        }
    }
    // Spark measures the value with Java's `String.length`, which counts UTF-16 code units:
    // an emoji is two units and is rejected, while `ñ` is one and is accepted.
    for option in SINGLE_CHAR_OPTIONS {
        if let Some(value) = options.get(option)
            && value.encode_utf16().count() > 1
        {
            return exec_err!("{option} cannot be more than one character.");
        }
    }
    // Spark reads `sep`, falling back to `delimiter`; only the value it would read is validated.
    separator(options)?;
    for option in INT_OPTIONS {
        if let Some(value) = options.get(option)
            && value.parse::<i32>().is_err()
        {
            return exec_err!("{option} should be an integer. Found {value}.");
        }
    }
    // `inputBufferSize` (`.toInt`) and `samplingRatio` (`.toDouble`) both report the raw value.
    for option in TO_INT_OPTIONS {
        if let Some(value) = options.get(option)
            && value.parse::<i32>().is_err()
        {
            return exec_err!("For input string: \"{value}\"");
        }
    }
    if let Some(value) = options.get(SAMPLING_RATIO_OPTION)
        && value.parse::<f64>().is_err()
    {
        return exec_err!("For input string: \"{value}\"");
    }
    if let Some(value) = options.get(UNESCAPED_QUOTE_HANDLING_OPTION)
        && !UNESCAPED_QUOTE_HANDLING_VALUES
            .iter()
            .any(|x| fold_eq(value, x))
    {
        // Spark upper-cases the value before the lookup, so it surfaces the failure of the
        // underlying parser's `valueOf` with the upper-cased name.
        let value = value.to_uppercase();
        return exec_err!(
            "No enum constant com.univocity.parsers.csv.UnescapedQuoteHandling.{value}"
        );
    }
    // Files have at most one Unicode character, which Spark measures as at most two UTF-16 code
    // units, so `ab` (two units) is accepted but `abc` (three) is not. The functions that read a text
    // ignore it, and a reader of files takes an empty one for its default.
    if matches!(function, CsvFunction::To | CsvFunction::Read)
        && let Some(value) = options.get(LINE_SEP_OPTION)
    {
        if value.is_empty() && function == CsvFunction::To {
            return exec_err!("requirement failed: '{LINE_SEP_OPTION}' cannot be an empty string.");
        }
        if value.encode_utf16().count() > 2 {
            return exec_err!(
                "requirement failed: '{LINE_SEP_OPTION}' can contain only 1 character."
            );
        }
    }
    // An unrecognized mode is not an error: Spark warns and falls back to PERMISSIVE. Only
    // `from_csv` rejects `DROPMALFORMED`.
    if function == CsvFunction::From
        && let Some(value) = options.get(MODE_OPTION)
        && fold_eq(value, DROP_MALFORMED_MODE)
    {
        return exec_err!(
            "The function `from_csv` doesn't support the {DROP_MALFORMED_MODE} mode. Acceptable modes are PERMISSIVE and FAILFAST."
        );
    }
    // Spark reads `encoding`, falling back to its alias `charset`; only the value it would read is
    // validated, so a bad `charset` is ignored when `encoding` is present. Matched
    // case-insensitively (Spark lower-cases with `Locale.ROOT`) against a set narrower than Java's.
    if let Some(value) = options.get("encoding").or(options.get("charset"))
        && !VALID_CHARSETS.iter().any(|c| value.eq_ignore_ascii_case(c))
    {
        return exec_err!(
            "[INVALID_PARAMETER_VALUE.CHARSET] The value of parameter(s) `charset` in `CSVOptions` is invalid: expects one of the iso-8859-1, us-ascii, utf-16, utf-16be, utf-16le, utf-32, utf-8, but got {value}."
        );
    }
    // Spark reads `compression`, falling back to its alias `codec`; only the effective value is
    // validated against the registered codecs, case-insensitively.
    if let Some(value) = options.get("compression").or(options.get("codec"))
        && !VALID_CODECS.iter().any(|c| value.eq_ignore_ascii_case(c))
    {
        return exec_err!(
            "[CODEC_NOT_AVAILABLE.WITH_AVAILABLE_CODECS_SUGGESTION] The codec {value} is not available. Available codecs are bzip2, deflate, uncompressed, snappy, none, lz4, gzip."
        );
    }
    Ok(())
}

/// Case-insensitive comparison matching Java's `String.equalsIgnoreCase`, which folds non-ASCII
/// letters too: Spark accepts `multiLine='falſe'` because `ſ` (U+017F) upper-cases to `S`. The
/// ASCII fast path keeps the common value allocation-free; only a non-ASCII value pays the fold.
fn fold_eq(value: &str, target: &str) -> bool {
    value.eq_ignore_ascii_case(target)
        || (!value.is_ascii() && value.to_uppercase() == target.to_uppercase())
}

/// Parses a boolean CSV option the way Spark's `CSVOptions.getBool` does: it lower-cases with
/// `Locale.ROOT` and compares to `true`/`false`. That is ASCII-only folding: `ſ` (U+017F) does
/// not lower-case to `s`, so `header='falſe'` is rejected, unlike the `toBoolean` options, which
/// upper-case-fold and accept it. `eq_ignore_ascii_case`, not [`fold_eq`], matches this.
pub(super) fn parse_bool_option(
    value: Option<&str>,
    option_name: &str,
    default: bool,
) -> Result<bool> {
    match value {
        None => Ok(default),
        Some(value) if value.eq_ignore_ascii_case("true") => Ok(true),
        Some(value) if value.eq_ignore_ascii_case("false") => Ok(false),
        Some(_) => exec_err!("{option_name} flag can be true or false."),
    }
}
