//! The statistics of Spark's DataFrame API (`df.summary`, `df.stat`). Each is a query with
//! Spark's own functions, as in Spark, so that the values are those of the same query in SQL.

use datafusion::arrow::datatypes::DataType;
use datafusion_common::{ExprSchema, ScalarValue};
use datafusion_expr::{Expr, LogicalPlan, LogicalPlanBuilder, lit};
use lakeserve_common::spec;
use lakeserve_common_datafusion::session::plan::PlanFormatter;
use lakeserve_sql_analyzer::expression::from_ast_expression;
use lakeserve_sql_analyzer::parser::parse_expression;

use crate::error::{PlanError, PlanResult};
use crate::formatter::SparkPlanFormatter;
use crate::resolver::PlanResolver;
use crate::resolver::command::quote_identifier;
use crate::resolver::expression::NamedExpr;
use crate::resolver::query::pivoting::count_rows_matching;
use crate::resolver::state::PlanResolverState;

const SUMMARY: [&str; 8] = ["count", "mean", "stddev", "min", "25%", "50%", "75%", "max"];
const DESCRIBE: [&str; 5] = ["count", "mean", "stddev", "min", "max"];

/// The least support that `freqItems` takes, and the one it has by default.
const LEAST_SUPPORT: f64 = 1e-4;
const DEFAULT_SUPPORT: f64 = 0.01;

/// A statistic of `summary`.
enum Statistic {
    Count,
    CountDistinct,
    ApproxCountDistinct,
    Mean,
    StandardDeviation,
    Min,
    Max,
    /// The value that this fraction of the values does not exceed.
    Percentile(f64),
}

impl Statistic {
    fn parse(name: &str) -> PlanResult<Self> {
        if let Some(percentage) = name.strip_suffix('%')
            && let Ok(percentage) = percentage.trim().parse::<f64>()
        {
            return if (0.0..=100.0).contains(&percentage) {
                Ok(Self::Percentile(percentage / 100.0))
            } else {
                Err(PlanError::invalid(
                    "Percentiles must be in the range [0, 1]",
                ))
            };
        }
        match name.to_lowercase().as_str() {
            "count" => Ok(Self::Count),
            "count_distinct" => Ok(Self::CountDistinct),
            "approx_count_distinct" => Ok(Self::ApproxCountDistinct),
            "mean" => Ok(Self::Mean),
            "stddev" => Ok(Self::StandardDeviation),
            "min" => Ok(Self::Min),
            "max" => Ok(Self::Max),
            _ => Err(PlanError::invalid(format!(
                "[UNRECOGNIZED_STATISTIC] The statistic '{name}' is not recognized. Valid \
                 statistics include `count`, `count_distinct`, `approx_count_distinct`, `mean`, \
                 `stddev`, `min`, `max`, and percentile values. Percentile must be a numeric value \
                 followed by '%', within the range 0% to 100%."
            ))),
        }
    }
}

/// A column that a statistic is of.
struct StatColumn {
    name: String,
    /// The column in SQL.
    sql: String,
    data_type: DataType,
}

impl StatColumn {
    fn new(name: String, data_type: &DataType) -> Self {
        Self {
            sql: quote_identifier(&name),
            name,
            data_type: data_type.clone(),
        }
    }

    fn is_string(&self) -> bool {
        matches!(
            self.data_type,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        )
    }

    /// The column as the function of one of its numbers takes it. Strings that are no numbers
    /// count as NULL.
    fn number(&self) -> String {
        match &self.data_type {
            _ if self.is_string() => format!("try_cast({} AS DOUBLE)", self.sql),
            data_type if data_type.is_decimal() => format!("CAST({} AS DOUBLE)", self.sql),
            _ => self.sql.clone(),
        }
    }

    /// The column as a DOUBLE, if it has numbers.
    fn double(&self) -> Option<String> {
        let is_numeric = self.data_type.is_numeric();
        is_numeric.then(|| format!("CAST({} AS DOUBLE)", self.sql))
    }

    fn type_name(&self) -> PlanResult<String> {
        Ok(SparkPlanFormatter.data_type_to_simple_string(&self.data_type)?)
    }
}

/// The unresolved `expression` in SQL, with the names of the columns it has.
fn sql(expression: &str, names: &[&str]) -> PlanResult<spec::Expr> {
    Ok(spec::Expr::Alias {
        expr: Box::new(from_ast_expression(parse_expression(expression)?)?),
        name: names.iter().map(|name| (*name).into()).collect(),
        metadata: None,
    })
}

fn string_literal(text: &str) -> String {
    format!("'{}'", text.replace('\\', "\\\\").replace('\'', "\\'"))
}

fn array(items: impl IntoIterator<Item = String>) -> String {
    let items = items.into_iter().collect::<Vec<_>>();
    format!("array({})", items.join(", "))
}

impl PlanResolver<'_> {
    /// The column of `input` that a method names, maybe with backticks around the name.
    fn stat_column(
        &self,
        input: &LogicalPlan,
        name: &spec::Identifier,
        state: &PlanResolverState,
    ) -> PlanResult<StatColumn> {
        let name = name.as_ref();
        let quoted = name.strip_prefix('`').and_then(|x| x.strip_suffix('`'));
        let name = quoted.map_or_else(|| name.to_string(), |x| x.replace("``", "`"));
        let column = self.resolve_one_column(input.schema(), &name, state)?;
        let field = input.schema().field_from_column(&column)?;
        Ok(StatColumn::new(name, field.data_type()))
    }

    fn stat_columns<'n>(
        &self,
        input: &LogicalPlan,
        names: impl IntoIterator<Item = &'n spec::Identifier>,
        state: &PlanResolverState,
    ) -> PlanResult<Vec<StatColumn>> {
        names
            .into_iter()
            .map(|name| self.stat_column(input, name, state))
            .collect()
    }

    /// A row for each of `statistics` with the statistic of each column of numbers or strings.
    pub(super) async fn resolve_query_stat_summary(
        &self,
        input: spec::QueryPlan,
        columns: Vec<spec::Identifier>,
        statistics: Vec<String>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let input = self.resolve_query_plan(input, state).await?;
        let mut columns = if columns.is_empty() {
            let names = Self::get_field_names(input.schema(), state)?;
            let fields = input.schema().fields().iter();
            fields
                .zip(names)
                .map(|(field, name)| StatColumn::new(name, field.data_type()))
                .collect()
        } else {
            self.stat_columns(&input, &columns, state)?
        };
        columns.retain(|column| column.data_type.is_numeric() || column.is_string());
        let statistics = if statistics.is_empty() {
            SUMMARY.map(str::to_string).to_vec()
        } else {
            statistics
        };
        let parsed = statistics
            .iter()
            .map(|name| Ok((name, Statistic::parse(name)?)))
            .collect::<PlanResult<Vec<_>>>()?;

        // One function finds all percentiles of a column.
        let percentiles = array(parsed.iter().filter_map(|(_, statistic)| match statistic {
            Statistic::Percentile(fraction) => Some(format!("{fraction:?}D")),
            _ => None,
        }));
        let mut percentile = 0;
        let mut values = vec![parsed.len().to_string()];
        for (name, statistic) in &parsed {
            values.push(string_literal(name));
            for column in &columns {
                let (c, x) = (&column.sql, column.number());
                let value = match statistic {
                    Statistic::Count => format!("count({c})"),
                    Statistic::CountDistinct => format!("count(DISTINCT {c})"),
                    Statistic::ApproxCountDistinct => format!("approx_count_distinct({c})"),
                    // The mean of DECIMALs is one.
                    Statistic::Mean if column.data_type.is_decimal() => format!("avg({c})"),
                    Statistic::Mean => format!("avg({x})"),
                    Statistic::StandardDeviation => format!("stddev_samp({x})"),
                    Statistic::Min => format!("min({c})"),
                    Statistic::Max => format!("max({c})"),
                    Statistic::Percentile(_) => {
                        format!("percentile_approx({x}, {percentiles})[{percentile}]")
                    }
                };
                values.push(format!("CAST({value} AS STRING)"));
            }
            percentile += usize::from(matches!(statistic, Statistic::Percentile(_)));
        }
        let names = columns.iter().map(|column| column.name.as_str());
        let names = std::iter::once("summary").chain(names).collect::<Vec<_>>();
        let rows = sql(&format!("stack({})", values.join(", ")), &names)?;
        // Only aggregates make one row of those of the input.
        let input = match columns.is_empty() {
            true => LogicalPlanBuilder::empty(true).build()?,
            false => input,
        };
        self.project(input, vec![rows], None, state).await
    }

    pub(super) async fn resolve_query_stat_describe(
        &self,
        input: spec::QueryPlan,
        columns: Vec<spec::Identifier>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let statistics = DESCRIBE.map(str::to_string).to_vec();
        self.resolve_query_stat_summary(input, columns, statistics, state)
            .await
    }

    /// The number of rows with each pair of values of two columns: a row for each value of the
    /// left one, and a column for each of the right one.
    pub(super) async fn resolve_query_stat_cross_tab(
        &self,
        input: spec::QueryPlan,
        left_column: spec::Identifier,
        right_column: spec::Identifier,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let input = self.resolve_query_plan(input, state).await?;
        let columns = self.stat_columns(&input, [&left_column, &right_column], state)?;
        let key = format!("{}_{}", left_column.as_ref(), right_column.as_ref());
        let text =
            |column: &StatColumn| format!("coalesce(CAST({} AS STRING), 'null')", column.sql);
        let (row, column) = (text(&columns[0]), text(&columns[1]));
        let column = sql(&format!("replace({column}, '`', '')"), &["column"])?;
        let input = self
            .project(input, vec![sql(&row, &[&key])?, column], None, state)
            .await?;
        let [row, column] = input.schema().columns().try_into().map_err(|_| {
            PlanError::internal("a cross tabulation takes the values of two columns")
        })?;
        let (row, column) = (Expr::Column(row), Expr::Column(column));
        let values = self
            .infer_pivot_values(&input, &column, &columns[1].sql)
            .await?;
        let row = NamedExpr::new(vec![key], row);
        let counts = values.into_iter().map(|value| {
            let name = match &value {
                ScalarValue::Utf8(Some(name))
                | ScalarValue::LargeUtf8(Some(name))
                | ScalarValue::Utf8View(Some(name)) => name.clone(),
                other => other.to_string(),
            };
            let of_value = column.clone().eq(lit(value));
            NamedExpr::new(vec![name], count_rows_matching(&of_value))
        });
        let projections = std::iter::once(row.clone()).chain(counts).collect();
        self.rewrite_aggregate(input, projections, vec![row], None, false, state)
    }

    pub(super) async fn resolve_query_stat_cov(
        &self,
        input: spec::QueryPlan,
        left_column: spec::Identifier,
        right_column: spec::Identifier,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let columns = [left_column, right_column];
        self.resolve_query_stat_of_pairs(input, columns, "covariance", ("covar_samp", "0D"), state)
            .await
    }

    pub(super) async fn resolve_query_stat_corr(
        &self,
        input: spec::QueryPlan,
        left_column: spec::Identifier,
        right_column: spec::Identifier,
        method: String,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        if !method.eq_ignore_ascii_case("pearson") {
            return Err(PlanError::unsupported(format!(
                "Unsupported correlation method: {method}. Currently only Pearson is supported.",
            )));
        }
        let (columns, function) = ([left_column, right_column], ("corr", "double('NaN')"));
        self.resolve_query_stat_of_pairs(input, columns, "correlation", function, state)
            .await
    }

    /// The value of a function of pairs of numbers, or another if it has none. NULL counts as 0,
    /// unlike in the function itself.
    async fn resolve_query_stat_of_pairs(
        &self,
        input: spec::QueryPlan,
        columns: [spec::Identifier; 2],
        statistic: &str,
        (function, otherwise): (&str, &str),
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let input = self.resolve_query_plan(input, state).await?;
        let numbers = self
            .stat_columns(&input, &columns, state)?
            .iter()
            .map(|column| match column.double() {
                Some(x) => Ok(format!("coalesce({x}, 0D)")),
                None => Err(PlanError::invalid(format!(
                    "Currently {statistic} calculation for columns with dataType {} not supported.",
                    column.type_name()?
                ))),
            })
            .collect::<PlanResult<Vec<_>>>()?;
        let value = format!("coalesce({function}({}), {otherwise})", numbers.join(", "));
        let value = sql(&value, &[function])?;
        self.project(input, vec![value], None, state).await
    }

    /// One row with an array, which has an array of the quantiles of each column.
    pub(super) async fn resolve_query_stat_approx_quantile(
        &self,
        input: spec::QueryPlan,
        columns: Vec<spec::Identifier>,
        probabilities: Vec<f64>,
        relative_error: f64,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        if probabilities.iter().any(|p| !(0.0..=1.0).contains(p)) {
            return Err(PlanError::invalid(
                "percentile should be in the range [0.0, 1.0]",
            ));
        }
        if relative_error.is_nan() || relative_error < 0.0 {
            return Err(PlanError::invalid(format!(
                "Relative Error must be non-negative but got {relative_error}"
            )));
        }
        let input = self.resolve_query_plan(input, state).await?;
        let probabilities = array(probabilities.iter().map(|p| format!("{p:?}D")));
        let accuracy = (1.0 / relative_error)
            .ceil()
            .clamp(1.0, f64::from(i32::MAX));
        let (mut numbers, mut quantiles) = (vec![], vec![]);
        for (index, column) in self
            .stat_columns(&input, &columns, state)?
            .iter()
            .enumerate()
        {
            let Some(x) = column.double() else {
                return Err(PlanError::invalid(format!(
                    "Quantile calculation for column {} with data type {} is not supported.",
                    column.name,
                    column.type_name()?
                )));
            };
            let present = format!("FILTER (WHERE NOT isnan({x}))");
            let name = format!("c{index}");
            let (of_all, of_probabilities) = if relative_error == 0.0 {
                (
                    format!("sort_array(collect_list({x}) {present})"),
                    format!(
                        "if(size({name}) = 0, array(), transform({probabilities}, p -> \
                         element_at({name}, greatest(1, CAST(ceil(p * size({name})) AS INT)))))"
                    ),
                )
            } else {
                (
                    format!("percentile_approx({x}, {probabilities}, {accuracy:.0}) {present}"),
                    format!("coalesce({name}, array())"),
                )
            };
            numbers.push(sql(&of_all, &[&name])?);
            quantiles.push(of_probabilities);
        }
        let quantiles = sql(&array(quantiles), &["approx_quantile"])?;
        let numbers = self.project(input, numbers, None, state).await?;
        self.project(numbers, vec![quantiles], None, state).await
    }

    /// One row with the values of each column that at least this part of the rows have.
    pub(super) async fn resolve_query_stat_freq_items(
        &self,
        input: spec::QueryPlan,
        columns: Vec<spec::Identifier>,
        support: Option<f64>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let support = support.unwrap_or(DEFAULT_SUPPORT);
        if !(LEAST_SUPPORT..=1.0).contains(&support) {
            return Err(PlanError::invalid(format!(
                "Support must be in [1e-4, 1], but got {support}."
            )));
        }
        let input = self.resolve_query_plan(input, state).await?;
        // No more values than these can be that frequent. The sketch counts a value too often by
        // at most a small part of the rows, and never too rarely.
        let most = (1.0 / support).floor();
        let tracked = most.max(1000.0) * 10.0;
        let columns = self.stat_columns(&input, &columns, state)?;
        let mut counts = vec![sql("count(1)", &["rows"])?];
        let mut items = vec![];
        for (index, column) in columns.iter().enumerate() {
            let name = format!("c{index}");
            let count = format!("approx_top_k({}, {most:.0}, {tracked:.0})", column.sql);
            counts.push(sql(&count, &[&name])?);
            let frequent = format!(
                "coalesce(transform(filter({name}, x -> x.count >= {support:?}D * rows), \
                 x -> x.item), array())"
            );
            items.push(sql(&frequent, &[&format!("{}_freqItems", column.name)])?);
        }
        let counts = self.project(input, counts, None, state).await?;
        self.project(counts, items, None, state).await
    }

    /// The rows that are picked by chance, where the value of `column` gives the chance.
    pub(super) async fn resolve_query_stat_sample_by(
        &self,
        input: spec::QueryPlan,
        column: spec::Expr,
        fractions: Vec<spec::Fraction>,
        seed: Option<i64>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let call = |name: &str, arguments| {
            spec::Expr::UnresolvedFunction(spec::UnresolvedFunction::built_in(name, arguments))
        };
        let number = |value| spec::Expr::Literal(spec::Literal::Float64 { value: Some(value) });
        let mut cases = vec![];
        for spec::Fraction { stratum, fraction } in fractions {
            if !(0.0..=1.0).contains(&fraction) {
                return Err(PlanError::invalid(format!(
                    "Fractions must be in [0, 1], but got {fraction}."
                )));
            }
            let stratum = spec::Expr::Literal(stratum);
            cases.push(call("<=>", vec![column.clone(), stratum]));
            cases.push(number(fraction));
        }
        cases.push(number(0.0));
        let seed = seed.map(|seed| spec::Expr::Literal(spec::Literal::Int64 { value: Some(seed) }));
        let random = call("rand", seed.into_iter().collect());
        let filter = spec::QueryNode::Filter {
            input: Box::new(input),
            condition: call("<", vec![random, call("when", cases)]),
        };
        self.resolve_query_plan(spec::QueryPlan::new(filter), state)
            .await
    }
}
