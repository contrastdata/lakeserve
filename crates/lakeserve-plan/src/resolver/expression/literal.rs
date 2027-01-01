use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;

use arrow::array::timezone::Tz;
use arrow::datatypes::{DataType, Date32Type, TimeUnit};
use chrono::{NaiveTime, Timelike};
use datafusion_common::ScalarValue;
use datafusion_expr::expr::{self, FieldMetadata};
use lakeserve_common::spec;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::formatter::{
    SparkDayTimeIntervalFormatter, SparkYearMonthIntervalFormatter,
};
use lakeserve_common_datafusion::session::plan::PlanService;
use lakeserve_common_datafusion::utils::datetime::{localize_with_fallback, special_datetime};
use lakeserve_sql_analyzer::parser::{parse_date, parse_time, parse_timestamp};

use crate::config::DefaultTimestampType;
use crate::error::PlanResult;
use crate::resolver::PlanResolver;
use crate::resolver::expression::NamedExpr;
use crate::resolver::state::PlanResolverState;

/// An interval in its units, as in `INTERVAL '1' DAY`.
fn interval_text(
    value: &ScalarValue,
    units: Option<spec::SparkIntervalMetadata>,
) -> Option<String> {
    use spec::SparkIntervalMetadata::{DayTime, YearMonth};

    match (value, units?) {
        (
            ScalarValue::DurationMicrosecond(Some(value)),
            DayTime {
                start_field,
                end_field,
            },
        ) => Some(SparkDayTimeIntervalFormatter(*value, start_field, end_field).to_string()),
        (
            ScalarValue::IntervalYearMonth(Some(value)),
            YearMonth {
                start_field,
                end_field,
            },
        ) => Some(SparkYearMonthIntervalFormatter(*value, start_field, end_field).to_string()),
        _ => None,
    }
}

impl PlanResolver<'_> {
    pub(super) fn resolve_expression_literal(
        &self,
        literal: spec::Literal,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let units = literal.spark_interval_metadata()?;
        let field_metadata = match units {
            Some(units) => Some(FieldMetadata::from(HashMap::from([(
                spec::SPARK_INTERVAL_METADATA_KEY.to_string(),
                units.to_json()?,
            )]))),
            None => None,
        };
        let literal = self.resolve_literal(literal, state)?;
        let name = match interval_text(&literal, units) {
            Some(text) => text,
            None => self
                .ctx
                .extension::<PlanService>()?
                .plan_formatter()
                .literal_to_string(&literal, &self.config.session_timezone)?,
        };
        Ok(NamedExpr::new(
            vec![name],
            expr::Expr::Literal(literal, field_metadata),
        ))
    }

    pub(super) fn resolve_expression_date(
        &self,
        value: String,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let timezone = &self.config.session_timezone;
        let days = match special_datetime(&value, &DataType::Date32, timezone)? {
            Some(ScalarValue::Date32(days)) => days,
            _ => Some(Date32Type::from_naive_date(parse_date(&value)?.try_into()?)),
        };
        let literal = spec::Literal::Date32 { days };
        self.resolve_expression_literal(literal, state)
    }

    pub(super) fn resolve_expression_timestamp(
        &self,
        value: String,
        timestamp_type: spec::TimestampType,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        if let Some(literal) = self.special_timestamp(&value, timestamp_type.clone())? {
            return self.resolve_expression_literal(literal, state);
        }
        let (datetime, timezone) = parse_timestamp(&value).and_then(|x| x.into_naive())?;
        let timezone = if timezone.is_empty() {
            None
        } else {
            Some(timezone.parse::<Tz>()?)
        };
        let (datetime, timestamp_type) = match (timestamp_type, timezone, self.config.default_timestamp_type) {
            (spec::TimestampType::Configured, None, DefaultTimestampType::TimestampLtz)
            | (spec::TimestampType::WithLocalTimeZone, None, _) => {
                let tz = Tz::from_str(&self.config.session_timezone)?;
                let datetime = localize_with_fallback(&tz, &datetime)?;
                (datetime, spec::TimestampType::WithLocalTimeZone)
            }
            (spec::TimestampType::Configured, Some(tz), _)
            | (spec::TimestampType::WithLocalTimeZone, Some(tz), _) => {
                let datetime = localize_with_fallback(&tz, &datetime)?;
                (datetime, spec::TimestampType::WithLocalTimeZone)
            }
            (spec::TimestampType::Configured, None, DefaultTimestampType::TimestampNtz)
            // If the timestamp type is explicitly `TIMESTAMP_NTZ`, the time zone in the literal
            // is ignored.
            | (spec::TimestampType::WithoutTimeZone, _, _) => {
                (datetime.and_utc(), spec::TimestampType::WithoutTimeZone)
            }
        };
        // Convert to microseconds.
        // The parser accepts up to 9 digits (nanoseconds) for compatibility with Spark SQL syntax,
        // but Spark stores timestamps with microsecond precision (6 digits).
        // Nanoseconds beyond microsecond precision are truncated to match Spark behavior.
        let literal = spec::Literal::TimestampMicrosecond {
            microseconds: Some(datetime.timestamp_micros()),
            timestamp_type,
        };
        self.resolve_expression_literal(literal, state)
    }

    /// The timestamp that a word such as `today` stands for.
    fn special_timestamp(
        &self,
        value: &str,
        timestamp_type: spec::TimestampType,
    ) -> PlanResult<Option<spec::Literal>> {
        let timestamp_type = match (timestamp_type, self.config.default_timestamp_type) {
            (spec::TimestampType::Configured, DefaultTimestampType::TimestampLtz) => {
                spec::TimestampType::WithLocalTimeZone
            }
            (spec::TimestampType::Configured, DefaultTimestampType::TimestampNtz) => {
                spec::TimestampType::WithoutTimeZone
            }
            (timestamp_type, _) => timestamp_type,
        };
        let timezone = &self.config.session_timezone;
        let label = (timestamp_type == spec::TimestampType::WithLocalTimeZone)
            .then(|| Arc::clone(timezone));
        let to = DataType::Timestamp(TimeUnit::Microsecond, label);
        Ok(match special_datetime(value, &to, timezone)? {
            Some(ScalarValue::TimestampMicrosecond(microseconds, _)) => {
                Some(spec::Literal::TimestampMicrosecond {
                    microseconds,
                    timestamp_type,
                })
            }
            _ => None,
        })
    }

    pub(super) fn resolve_expression_time(
        &self,
        value: String,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let time = parse_time(&value)?;

        // Convert to NaiveTime which validates hour (0-23), minute/second (0-59)
        let naive_time: NaiveTime = time.try_into()?;

        // Convert to microseconds since midnight.
        // The parser accepts up to 9 digits (nanoseconds) for compatibility with Spark SQL syntax,
        // but Spark stores timestamps with microsecond precision (6 digits).
        // Nanoseconds beyond microsecond precision are truncated to match Spark behavior.
        let seconds_from_midnight = naive_time.num_seconds_from_midnight() as i64;
        let nanoseconds = naive_time.nanosecond() as i64;
        let microseconds = seconds_from_midnight * 1_000_000 + nanoseconds / 1_000;

        let literal = spec::Literal::Time64Microsecond {
            microseconds: Some(microseconds),
        };
        self.resolve_expression_literal(literal, state)
    }
}
