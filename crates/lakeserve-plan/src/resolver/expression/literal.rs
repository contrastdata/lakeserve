use std::collections::HashMap;
use std::str::FromStr;

use arrow::array::timezone::Tz;
use arrow::datatypes::Date32Type;
use chrono::{NaiveTime, Timelike};
use datafusion_common::ScalarValue;
use datafusion_expr::expr::{self, FieldMetadata};
use lakeserve_common::spec;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::session::plan::PlanService;
use lakeserve_common_datafusion::utils::datetime::localize_with_fallback;
use lakeserve_sql_analyzer::parser::{parse_date, parse_time, parse_timestamp};

use crate::config::DefaultTimestampType;
use crate::error::PlanResult;
use crate::kept::template;
use crate::resolver::PlanResolver;
use crate::resolver::expression::NamedExpr;
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    pub(super) fn resolve_expression_literal(
        &self,
        literal: spec::Literal,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let field_metadata = literal
            .spark_interval_metadata()?
            .map(|metadata| {
                let metadata = metadata.to_json()?;
                Ok::<_, crate::error::PlanError>(FieldMetadata::from(HashMap::from([(
                    spec::SPARK_INTERVAL_METADATA_KEY.to_string(),
                    metadata,
                )])))
            })
            .transpose()?;
        let literal = self.resolve_literal(literal, state)?;
        let service = self.ctx.extension::<PlanService>()?;
        let name = service
            .plan_formatter()
            .literal_to_string(&literal, &self.config.session_timezone)?;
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
        self.resolve_expression_literal(Self::date_literal(&value)?, state)
    }

    pub(crate) fn date_literal(value: &str) -> PlanResult<spec::Literal> {
        let date = parse_date(value)?;
        Ok(spec::Literal::Date32 {
            days: Some(Date32Type::from_naive_date(date.try_into()?)),
        })
    }

    pub(super) fn resolve_expression_timestamp(
        &self,
        value: String,
        timestamp_type: spec::TimestampType,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        self.resolve_expression_literal(self.timestamp_literal(&value, timestamp_type)?, state)
    }

    pub(crate) fn timestamp_literal(
        &self,
        value: &str,
        timestamp_type: spec::TimestampType,
    ) -> PlanResult<spec::Literal> {
        let (datetime, timezone) = parse_timestamp(value).and_then(|x| x.into_naive())?;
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
        Ok(spec::Literal::TimestampMicrosecond {
            microseconds: Some(datetime.timestamp_micros()),
            timestamp_type,
        })
    }

    /// The parameter of the number `index` that stands for any value of the type of `like`.
    pub(super) fn resolve_expression_parameter(
        &self,
        index: usize,
        like: spec::Literal,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let data_type = self.resolve_literal(like, state)?.data_type();
        let parameter = template::parameter(index, data_type);
        Ok(NamedExpr::new(
            vec![parameter.id.clone()],
            expr::Expr::Placeholder(parameter),
        ))
    }

    /// The value of the constant `literal`.
    pub(crate) fn constant(&self, literal: spec::Literal) -> PlanResult<ScalarValue> {
        self.resolve_literal(literal, &mut PlanResolverState::new())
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
