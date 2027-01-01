//! What the columns of a query say about themselves besides their types: the comment of a table's
//! column, and the metadata that a DataFrame gives one.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::{Field, FieldRef, Metadata};
use datafusion_common::metadata::FieldMetadata;
use datafusion_common::{DFSchema, JoinType, Result};
use datafusion_expr::expr::Alias;
use datafusion_expr::{Distinct, Expr, LogicalPlan, Projection};
use lakeserve_common::spec::SPARK_METADATA_JSON_KEY;

/// The metadata in which a field keeps the comment of its column. Iceberg calls it a doc.
const COMMENT_KEYS: [&str; 2] = ["comment", "doc"];

/// The metadata of a column as Spark shows it, which is a JSON object. What a DataFrame gave the
/// column replaces the comment that it had.
pub fn metadata_json(field: &Field) -> Option<String> {
    let metadata = field.metadata();
    metadata.get(SPARK_METADATA_JSON_KEY).cloned().or_else(|| {
        let comment = COMMENT_KEYS.iter().find_map(|key| metadata.get(key))?;
        Some(serde_json::json!({ "comment": comment }).to_string())
    })
}

/// The comment of a column.
pub fn column_comment(field: &Field) -> Option<String> {
    let metadata = serde_json::from_str::<serde_json::Value>(&metadata_json(field)?).ok()?;
    Some(metadata.get("comment")?.as_str()?.to_string())
}

/// The columns of `plan`. As in Spark, only a column that the query reads as it is, or a field of
/// a struct, keeps its comment and metadata; what the query computes from it has none, although
/// the fields of its plan repeat those of what they are computed from.
pub fn output_fields(plan: &LogicalPlan) -> Vec<FieldRef> {
    let describe = |(index, field): (usize, &FieldRef)| {
        if !says_something(field.metadata()) {
            return Arc::clone(field);
        }
        let mut metadata = field.metadata().clone();
        for key in described_keys() {
            metadata.remove(key);
        }
        let read = read_metadata(plan, index);
        for (key, value) in described_keys().filter_map(|key| Some((key, read?.get(key)?))) {
            metadata.insert(key.to_string(), value.clone());
        }
        Arc::new(field.as_ref().clone().with_metadata(metadata))
    };
    let fields = plan.schema().fields();
    fields.iter().enumerate().map(describe).collect()
}

fn described_keys() -> impl Iterator<Item = &'static str> {
    COMMENT_KEYS.into_iter().chain([SPARK_METADATA_JSON_KEY])
}

fn says_something(metadata: &Metadata) -> bool {
    described_keys().any(|key| metadata.contains_key(key))
}

/// The metadata of what the column `index` of `plan` reads; none if the query computes it.
fn read_metadata(mut plan: &LogicalPlan, mut index: usize) -> Option<&Metadata> {
    loop {
        let metadata = plan.schema().field(index).metadata();
        if !says_something(metadata) {
            return None;
        }
        (plan, index) = match plan {
            LogicalPlan::Projection(projection) => {
                match read_column(projection.expr.get(index)?, projection.input.schema()) {
                    Read::Column(column) => (&projection.input, column),
                    Read::Described => return Some(metadata),
                    Read::Computed => return None,
                }
            }
            LogicalPlan::Aggregate(aggregate) => {
                let group = match aggregate.group_expr.as_slice() {
                    // The columns of grouping sets are those that it groups by.
                    [Expr::GroupingSet(sets)] => sets.distinct_expr().get(index).copied(),
                    groups => groups.get(index),
                };
                match read_column(group?, aggregate.input.schema()) {
                    Read::Column(column) => (&aggregate.input, column),
                    Read::Described => return Some(metadata),
                    Read::Computed => return None,
                }
            }
            LogicalPlan::Window(window) => {
                if index >= window.input.schema().fields().len() {
                    return None;
                }
                (&window.input, index)
            }
            LogicalPlan::Union(union) => (union.inputs.first()?, index),
            LogicalPlan::Join(join) => {
                let left = join.left.schema().fields().len();
                match join.join_type {
                    JoinType::RightSemi | JoinType::RightAnti => (&join.right, index),
                    _ if index < left => (&join.left, index),
                    JoinType::LeftMark | JoinType::RightMark => return None,
                    _ => (&join.right, index - left),
                }
            }
            LogicalPlan::Filter(filter) => (&filter.input, index),
            LogicalPlan::SubqueryAlias(alias) => (&alias.input, index),
            LogicalPlan::Sort(sort) => (&sort.input, index),
            LogicalPlan::Limit(limit) => (&limit.input, index),
            LogicalPlan::Repartition(repartition) => (&repartition.input, index),
            LogicalPlan::Distinct(Distinct::All(input)) => (input, index),
            // The fields of a table and of whatever else makes rows are its own.
            _ => return Some(metadata),
        };
    }
}

enum Read {
    /// The column of the input with this index.
    Column(usize),
    /// Something with metadata of its own, which its field has.
    Described,
    Computed,
}

fn read_column(mut expression: &Expr, input: &DFSchema) -> Read {
    loop {
        expression = match expression {
            Expr::Alias(alias) => {
                let metadata = alias.metadata.as_ref();
                if metadata.is_some_and(|x| described_keys().any(|key| x.inner().contains_key(key)))
                {
                    return Read::Described;
                }
                &alias.expr
            }
            Expr::Column(column) => {
                return input
                    .maybe_index_of_column(column)
                    .map_or(Read::Described, Read::Column);
            }
            Expr::ScalarFunction(function) if function.name() == "get_field" => {
                return Read::Described;
            }
            _ => return Read::Computed,
        };
    }
}

/// `plan` with the comments in `comments` on its columns; a column without one there keeps its own.
pub fn with_column_comments(plan: LogicalPlan, comments: &[Option<String>]) -> Result<LogicalPlan> {
    let fields = output_fields(&plan);
    let new = comments.iter().zip(&fields).map(|(comment, field)| {
        let comment = comment.as_ref()?;
        (column_comment(field).as_ref() != Some(comment)).then_some(comment)
    });
    let new = new.collect::<Vec<_>>();
    if new.iter().all(Option::is_none) {
        return Ok(plan);
    }
    let columns = plan.schema().columns();
    let expressions = columns.into_iter().zip(new).map(|(column, comment)| {
        let Some(comment) = comment else {
            return Expr::Column(column);
        };
        let json = serde_json::json!({ "comment": comment }).to_string();
        let metadata = HashMap::from([(SPARK_METADATA_JSON_KEY.to_string(), json)]);
        let (relation, name) = (column.relation.clone(), column.name.clone());
        Expr::Alias(
            Alias::new(Expr::Column(column), relation, name)
                .with_metadata(Some(FieldMetadata::from(metadata))),
        )
    });
    let expressions = expressions.collect();
    Projection::try_new(expressions, Arc::new(plan)).map(LogicalPlan::Projection)
}
