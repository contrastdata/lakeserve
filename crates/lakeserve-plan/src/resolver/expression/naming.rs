//! The names that Spark gives to the columns of expressions that are more than a call of a function.

use datafusion_expr::expr;
use lakeserve_common::spec;

/// The name of a predicate or, if it is negated, that of its negation.
pub(super) fn negated_name(name: String, negated: bool) -> String {
    match negated {
        true => format!("(NOT {name})"),
        false => name,
    }
}

/// The text of sort keys, each of which comes with that of its value.
fn sort_text(sorts: &[(String, expr::Sort)]) -> String {
    let key = |(value, sort): &(String, expr::Sort)| {
        let direction = if sort.asc { "ASC" } else { "DESC" };
        let nulls = if sort.nulls_first { "FIRST" } else { "LAST" };
        format!("{value} {direction} NULLS {nulls}")
    };
    sorts.iter().map(key).collect::<Vec<_>>().join(", ")
}

/// The clauses behind the arguments of an aggregate function.
#[derive(Debug, Default)]
pub(super) struct AggregateClauses {
    ignores_nulls: bool,
    within_group: Option<String>,
    filter: Option<String>,
}

impl AggregateClauses {
    /// The clauses of a call of `function`, whose values `within_group` orders.
    pub fn new(
        function: &str,
        ignore_nulls: Option<bool>,
        within_group: Option<&[(String, expr::Sort)]>,
        filter: Option<String>,
    ) -> Self {
        let within_group = within_group.map(|sorts| match sorts {
            // Spark takes the value that a percentile orders for its argument.
            [(value, sort)] if matches!(function, "percentile_cont" | "percentile_disc") => {
                let direction = if sort.asc { "" } else { " DESC" };
                format!("{value}{direction}")
            }
            sorts => sort_text(sorts),
        });
        Self {
            ignores_nulls: ignore_nulls == Some(true),
            within_group,
            filter,
        }
    }

    /// The function that Spark names, which is not the one that the query calls for some synonyms
    /// with a clause.
    pub fn function<'a>(&self, name: &'a str) -> &'a str {
        match name.to_ascii_lowercase().as_str() {
            "first_value" if self.ignores_nulls => "first",
            "last_value" if self.ignores_nulls => "last",
            "string_agg" if self.within_group.is_some() => "listagg",
            _ => name,
        }
    }

    /// The name of a `call` with these clauses.
    pub fn add_to(self, mut call: String) -> String {
        if let Some(order) = self.within_group {
            call.push_str(&format!(" WITHIN GROUP (ORDER BY {order})"));
        }
        if let Some(condition) = self.filter {
            call.push_str(&format!(" FILTER (WHERE {condition})"));
        }
        call
    }
}

/// The text of a window.
pub(super) struct WindowText {
    pub partition_by: Vec<String>,
    pub order_by: String,
    /// The frame that the query gives.
    pub frame: Option<String>,
}

impl WindowText {
    pub fn new(
        partition_by: Vec<String>,
        sorts: &[(String, expr::Sort)],
        frame: Option<String>,
    ) -> Self {
        Self {
            partition_by,
            order_by: sort_text(sorts),
            frame,
        }
    }

    /// The name of a `call` of `function`, given in lower case, with `arguments` over the window.
    pub fn over(self, function: &str, arguments: &[String], call: &str) -> String {
        let frame = self
            .frame
            .unwrap_or_else(|| default_frame(function, arguments, !self.order_by.is_empty()));
        let mut window = vec![];
        if !self.partition_by.is_empty() {
            window.push(format!("PARTITION BY {}", self.partition_by.join(", ")));
        }
        if !self.order_by.is_empty() {
            window.push(format!("ORDER BY {}", self.order_by));
        }
        window.push(frame);
        format!("{call} OVER ({})", window.join(" "))
    }
}

/// The frame that Spark gives a window function without one.
fn default_frame(function: &str, arguments: &[String], is_ordered: bool) -> String {
    let (units, lower, upper) = match function {
        "lag" | "lead" => {
            let offset = arguments.get(1).map_or("1", String::as_str);
            let offset = match (function, offset.parse::<i64>()) {
                ("lead", _) => offset.to_string(),
                (_, Ok(offset)) => offset.wrapping_neg().to_string(),
                (_, Err(_)) => format!("(- {offset})"),
            };
            let row = format!("{offset} FOLLOWING");
            return frame_text("ROWS", &row, &row);
        }
        "row_number" | "rank" | "dense_rank" | "percent_rank" | "ntile" => {
            ("ROWS", UNBOUNDED_PRECEDING, CURRENT_ROW)
        }
        "cume_dist" => ("RANGE", UNBOUNDED_PRECEDING, CURRENT_ROW),
        _ if is_ordered => ("RANGE", UNBOUNDED_PRECEDING, CURRENT_ROW),
        _ => ("ROWS", UNBOUNDED_PRECEDING, UNBOUNDED_FOLLOWING),
    };
    frame_text(units, lower, upper)
}

const UNBOUNDED_PRECEDING: &str = "UNBOUNDED PRECEDING";
const UNBOUNDED_FOLLOWING: &str = "UNBOUNDED FOLLOWING";
const CURRENT_ROW: &str = "CURRENT ROW";

fn frame_text(units: &str, lower: &str, upper: &str) -> String {
    format!("{units} BETWEEN {lower} AND {upper}")
}

/// The text of a frame whose bounds have the values of the texts.
pub(super) fn window_frame_text(frame: &spec::WindowFrame, values: [Option<String>; 2]) -> String {
    use spec::{WindowFrameBoundary as Bound, WindowFrameType};

    let bound = |bound: &Bound, value: Option<String>| {
        let value = value.unwrap_or_default();
        match bound {
            Bound::UnboundedPreceding => UNBOUNDED_PRECEDING.to_string(),
            Bound::UnboundedFollowing => UNBOUNDED_FOLLOWING.to_string(),
            Bound::CurrentRow => CURRENT_ROW.to_string(),
            Bound::Preceding(_) => format!("{value} PRECEDING"),
            Bound::Following(_) => format!("{value} FOLLOWING"),
            // The DataFrame API has numbers of rows, negative ones for those before the current.
            Bound::Value(_) => match value.parse::<i64>() {
                Ok(0) => CURRENT_ROW.to_string(),
                Ok(i64::MIN) => UNBOUNDED_PRECEDING.to_string(),
                Ok(i64::MAX) => UNBOUNDED_FOLLOWING.to_string(),
                _ => format!("{value} FOLLOWING"),
            },
        }
    };
    let units = match frame.frame_type {
        WindowFrameType::Row => "ROWS",
        WindowFrameType::Range => "RANGE",
    };
    let [lower, upper] = values;
    frame_text(
        units,
        &bound(&frame.lower, lower),
        &bound(&frame.upper, upper),
    )
}
