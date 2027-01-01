//! A scalar function returns the same value for the same arguments however the batch that holds
//! them is laid out. Functions read literals once for a batch, take paths of their own for
//! literals and for one row, and see the string encodings of a scan, so each can be wrong for
//! batches that its own tests do not try. As DuckDB does when it verifies vectors, this evaluates
//! every example of every function over batches of several layouts of the same values.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Range;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, RecordBatch, RecordBatchOptions, new_null_array};
use datafusion::arrow::compute::{cast, concat};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::common::ScalarValue;
use datafusion::common::cast::as_string_array;
use datafusion::common::tree_node::TreeNode;
use datafusion::datasource::{MemTable, provider_as_source};
use datafusion::logical_expr::{
    ColumnarValue, Expr, LogicalPlan, LogicalPlanBuilder, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Volatility,
};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::prelude::col;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_catalog::provider::CreateTemporaryViewOptions;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_plan::config::PlanConfig;
use lakeserve_sql_analyzer::parser::parse_one_statement;
use serde::Deserialize;

use super::functions::examples;
use super::tables::{Result, Tables, rows_of};

/// The type of a Parquet column: strings are views, any value but a map's key can be NULL, and
/// every nested field has the metadata of its column.
fn scanned(data_type: &DataType) -> DataType {
    let field = |field: &Field, nullable: bool| {
        let id = HashMap::from([("PARQUET:field_id".to_string(), "7".to_string())]);
        Field::new(field.name(), scanned(field.data_type()), nullable).with_metadata(id)
    };
    match data_type {
        DataType::Utf8 => DataType::Utf8View,
        DataType::Binary => DataType::BinaryView,
        DataType::List(item) => DataType::List(Arc::new(field(item, true))),
        DataType::Struct(fields) => {
            DataType::Struct(fields.iter().map(|item| field(item, true)).collect())
        }
        DataType::Map(entries, sorted) => {
            let DataType::Struct(fields) = entries.data_type() else {
                return data_type.clone();
            };
            let fields = (fields.iter().enumerate())
                .map(|(at, item)| field(item, at > 0))
                .collect();
            let entries = Field::new(entries.name(), DataType::Struct(fields), false);
            DataType::Map(Arc::new(entries), *sorted)
        }
        other => other.clone(),
    }
}

/// A constant in a statement that a column can replace.
struct Constant {
    at: Range<usize>,
    value: ArrayRef,
    field: Field,
}

/// The places in the text of the literals of a statement and of its function calls.
fn candidates(sql: &str) -> Vec<Range<usize>> {
    let bytes = sql.as_bytes();
    let is_word = |byte: &u8| byte.is_ascii_alphanumeric() || *byte == b'_';
    let (mut found, mut calls) = (vec![], vec![]);
    let (mut at, mut word) = (0, None::<Range<usize>>);
    while let Some(&byte) = bytes.get(at) {
        let start = at;
        match byte {
            b'\'' | b'"' | b'`' => {
                at += 1;
                while bytes.get(at).is_some_and(|end| *end != byte) {
                    at += if bytes[at] == b'\\' { 2 } else { 1 };
                }
                at += 1;
                // The word before a string can be the type of a literal.
                let typed = word.take().filter(|word| {
                    let typed = ["x", "r", "date", "time", "timestamp", "timestamp_ntz"];
                    typed.contains(&sql[word.clone()].to_ascii_lowercase().as_str())
                });
                if byte != b'`' {
                    found.push(typed.map_or(start, |word| word.start)..at);
                }
            }
            b'0'..=b'9' => {
                while bytes
                    .get(at)
                    .is_some_and(|byte| is_word(byte) || *byte == b'.')
                {
                    at += 1;
                }
                // A minus after another value subtracts.
                let before = sql[..start].trim_end();
                let is_sign = before.strip_suffix('-').is_some_and(|before| {
                    before
                        .trim_end()
                        .ends_with(['(', ',', '-', '+', '*', '/', '%', '='])
                });
                found.push(if is_sign { before.len() - 1 } else { start }..at);
                word = None;
            }
            byte if is_word(&byte) => {
                while bytes.get(at).is_some_and(is_word) {
                    at += 1;
                }
                word = Some(start..at);
            }
            b'(' => {
                calls.push(word.take().map(|word| word.start));
                at += 1;
            }
            b')' => {
                at += 1;
                found.extend(calls.pop().flatten().map(|start| start..at));
                word = None;
            }
            b' ' => at += 1,
            _ => {
                word = None;
                at += 1;
            }
        }
    }
    found.sort_by_key(|at| (at.start, std::cmp::Reverse(at.end)));
    found
}

/// The literals of a statement that are not NULL, and its arrays, maps and structs of constants.
async fn constants(tables: &Tables, sql: &str) -> Vec<Constant> {
    let mut constants = vec![];
    for at in candidates(sql) {
        let text = &sql[at.clone()];
        if sql["SELECT ".len()..].trim() == text {
            continue;
        }
        let Ok(batches) = tables.sql(&format!("SELECT {text}")).await else {
            continue;
        };
        if let [batch] = batches.as_slice()
            && (batch.num_rows(), batch.num_columns()) == (1, 1)
            && batch.column(0).is_valid(0)
            && (!text.ends_with(')') || batch.column(0).data_type().is_nested())
        {
            constants.push(Constant {
                at,
                value: Arc::clone(batch.column(0)),
                field: batch.schema().field(0).clone(),
            });
        }
    }
    constants
}

/// The constants that are not in another one.
fn outermost(constants: &[Constant]) -> Vec<&Constant> {
    let mut end = 0;
    let mut outermost = vec![];
    for constant in constants {
        if constant.at.start >= end {
            end = constant.at.end;
            outermost.push(constant);
        }
    }
    outermost
}

/// Columns `c0`, `c1` and so on, each with a value and then a NULL.
fn scan(fields: &[Field], values: &[ArrayRef]) -> Result<LogicalPlan> {
    // The planner replaces a table without rows, and may a column of one value.
    let columns = values
        .iter()
        .map(|value| {
            let null = new_null_array(value.data_type(), 1);
            Ok(concat(&[value.as_ref(), null.as_ref()])?)
        })
        .collect::<Result<Vec<_>>>()?;
    let schema = Arc::new(Schema::new(fields.to_vec()));
    let batch = RecordBatch::try_new(Arc::clone(&schema), columns)?;
    let table = provider_as_source(Arc::new(MemTable::try_new(schema, vec![vec![batch]])?));
    Ok(LogicalPlanBuilder::scan("t", table, None)?.build()?)
}

/// The projections of a plan over a scan, from the scan up.
struct Projections {
    scanned: Arc<Schema>,
    projections: Vec<Arc<dyn ExecutionPlan>>,
}

impl Projections {
    fn new(mut plan: Arc<dyn ExecutionPlan>) -> Option<Self> {
        let mut projections = vec![];
        while plan.downcast_ref::<ProjectionExec>().is_some() {
            let input = Arc::clone(plan.children()[0]);
            projections.push(std::mem::replace(&mut plan, input));
        }
        projections.reverse();
        (plan.children().is_empty() && !projections.is_empty()).then(|| Self {
            scanned: plan.schema(),
            projections,
        })
    }

    /// The values for each row of `columns`, which are those of the table, or what went wrong.
    fn evaluate(
        &self,
        table: &[Field],
        columns: &[ArrayRef],
        rows: usize,
    ) -> std::result::Result<ArrayRef, String> {
        let options = RecordBatchOptions::new().with_row_count(Some(rows));
        let scanned = (self.scanned.fields().iter())
            .filter_map(|field| {
                table
                    .iter()
                    .position(|column| column.name() == field.name())
            })
            .map(|column| Arc::clone(&columns[column]))
            .collect();
        let mut batch =
            RecordBatch::try_new_with_options(Arc::clone(&self.scanned), scanned, &options)
                .map_err(|e| e.to_string())?;
        for projection in &self.projections {
            let expressions = projection
                .downcast_ref::<ProjectionExec>()
                .map(|projection| projection.expr())
                .unwrap_or_default();
            let values = expressions
                .iter()
                .map(|expr| evaluate(&expr.expr, &batch, rows))
                .collect::<std::result::Result<Vec<_>, _>>()?;
            batch = RecordBatch::try_new_with_options(projection.schema(), values, &options)
                .map_err(|e| e.to_string())?;
        }
        Ok(Arc::clone(batch.column(0)))
    }
}

fn evaluate(
    expr: &Arc<dyn PhysicalExpr>,
    batch: &RecordBatch,
    rows: usize,
) -> std::result::Result<ArrayRef, String> {
    let values = std::panic::catch_unwind(AssertUnwindSafe(|| {
        expr.evaluate(batch).and_then(|v| v.into_array(rows))
    }))
    .map_err(|_| "PANIC".to_string())?
    .map_err(|e| e.to_string())?;
    let declared = expr
        .return_field(batch.schema_ref())
        .map_err(|e| e.to_string())?;
    if values.len() != rows {
        return Err(format!("{} values for {rows} rows", values.len()));
    }
    if values.data_type() != declared.data_type() {
        return Err(format!(
            "TYPE {} declared as {}",
            values.data_type(),
            declared.data_type()
        ));
    }
    if !declared.is_nullable() && values.logical_null_count() > 0 {
        return Err("NULLABLE a NULL in a column declared without".to_string());
    }
    Ok(values)
}

fn shown(values: &dyn Array, row: usize) -> String {
    if values.is_null(row) {
        return "NULL".to_string();
    }
    array_value_to_string(values, row).unwrap_or_else(|_| format!("{:?}", values.slice(row, 1)))
}

/// What a statement does wrong with columns of the values of `replaced` instead of the constants.
/// The columns have the types of literals, or if `scan` those of a scan.
async fn check(
    tables: &Tables,
    sql: &str,
    replaced: &[&Constant],
    is_scan: bool,
    expected: Option<&str>,
) -> Result<Vec<String>> {
    let (mut fields, mut values) = (vec![], vec![]);
    let (mut statement, mut end) = (String::new(), 0);
    for (index, constant) in replaced.iter().enumerate() {
        let data_type = match is_scan {
            true => scanned(constant.value.data_type()),
            false => constant.value.data_type().clone(),
        };
        values.push(cast(&constant.value, &data_type)?);
        fields.push(
            Field::new(format!("c{index}"), data_type, true)
                .with_metadata(constant.field.metadata().clone()),
        );
        statement += &format!("{}c{index}", &sql[end..constant.at.start]);
        end = constant.at.end;
    }
    statement += &sql[end..];
    // A constant can be a part of the syntax, such as the precision of a type.
    let statement = format!("{statement} FROM batch_shapes");
    if parse_one_statement(&statement).is_err() {
        return Ok(vec![]);
    }
    let view = CreateTemporaryViewOptions {
        input: Arc::new(scan(&fields, &values)?).into(),
        columns: vec![],
        if_not_exists: false,
        replace: true,
        comment: None,
        properties: vec![],
        source: None,
    };
    let manager = tables.session.extension::<CatalogManager>()?;
    manager.create_temporary_view("batch_shapes", view).await?;
    let plan = match tables.dataframe(&statement, PlanConfig::default()).await {
        Ok(frame) => frame.create_physical_plan().await,
        // The unit of an interval has to have a literal before it.
        Err(error) if error.to_string().contains("literal expression: ") => return Ok(vec![]),
        Err(error) => return Ok(vec![format!("plan: {error}")]),
    };
    match plan.map(Projections::new) {
        Ok(Some(projections)) => Ok(check_layouts(&projections, &fields, &values, expected)?),
        Ok(None) => Ok(vec!["no projection".to_string()]),
        Err(error) => Ok(vec![format!("plan: {error}")]),
    }
}

/// What projections do wrong over the layouts of columns that hold `values`.
fn check_layouts(
    projections: &Projections,
    fields: &[Field],
    values: &[ArrayRef],
    expected: Option<&str>,
) -> Result<Vec<String>> {
    let one = match projections.evaluate(fields, values, 1) {
        Ok(one) => one,
        Err(error) => return Ok(vec![format!("column: {error}")]),
    };
    let mut wrong = vec![];
    if let Some(expected) = expected
        && shown(&one, 0) != expected
    {
        wrong.push(format!("literal: {} but {expected}", shown(&one, 0)));
    }
    let nulls = values
        .iter()
        .map(|v| new_null_array(v.data_type(), 1))
        .collect::<Vec<_>>();
    let null = projections.evaluate(fields, &nulls, 1);
    if let Err(error) = &null {
        wrong.push(format!("null: {error}"));
    }
    // A layout is the rows of a batch, `true` for the values and `false` for NULL, and the
    // rows of it that a slice keeps.
    for (name, rows, kept) in [
        ("empty", vec![true], 0..0),
        ("repeated", vec![true; 3], 0..3),
        ("null first", vec![false, true, true], 0..3),
        ("null last", vec![true, true, false], 0..3),
        ("sliced", vec![false, true, true, false], 1..3),
        ("null sliced away", vec![true, false, true], 1..3),
    ] {
        if null.is_err() && rows[kept.clone()].contains(&false) {
            continue;
        }
        let columns = (values.iter().zip(&nulls))
            .map(|(value, null)| {
                let parts = rows
                    .iter()
                    .map(|&row| if row { value.as_ref() } else { null.as_ref() })
                    .collect::<Vec<_>>();
                Ok(concat(&parts)?.slice(kept.start, kept.len()))
            })
            .collect::<Result<Vec<_>>>()?;
        match projections.evaluate(fields, &columns, kept.len()) {
            Err(error) => wrong.push(format!("{name}: {error}")),
            Ok(found) => {
                for (row, &value) in rows[kept].iter().enumerate() {
                    let of = if value { Ok(&one) } else { null.as_ref() };
                    let Ok(of) = of else { continue };
                    if found.slice(row, 1).as_ref() != of.as_ref()
                        && shown(&found, row) != shown(of, 0)
                    {
                        wrong.push(format!(
                            "{name}: row {row} is {} not {}",
                            shown(&found, row),
                            shown(of, 0)
                        ));
                        break;
                    }
                }
            }
        }
    }
    Ok(wrong)
}

/// The rows of a statement if it runs and returns them each time, as one that reads the time or
/// random numbers does not.
///
/// A random value can be the same twice: `shuffle` returns one of only 24 orders of four items. The
/// functions that say they are volatile run more often, rather than not at all, as some return the
/// same value each time, such as `aes_decrypt` and those given a seed.
async fn repeatable(tables: &Tables, sql: &str) -> Option<Vec<RecordBatch>> {
    let frame = tables.dataframe(sql, PlanConfig::default()).await.ok()?;
    let is_volatile = (frame.logical_plan())
        .exists(|node| Ok(node.expressions().iter().any(Expr::is_volatile)))
        .ok()?;
    let rows = tables.sql(sql).await.ok()?;
    for _ in 0..if is_volatile { 10 } else { 1 } {
        if tables.sql(sql).await.ok()? != rows {
            return None;
        }
    }
    Some(rows)
}

/// Runs the functions of one of `SHARDS` parts, so that the parts can run at the same time.
async fn check_shard(shard: usize) -> Result<()> {
    let tables = Tables::new()?;
    tables
        .session
        .state_ref()
        .write()
        .config_mut()
        .options_mut()
        .execution
        .target_partitions = 1;
    let mut found = BTreeMap::<String, BTreeSet<String>>::new();
    let mut checks = 0;
    std::panic::set_hook(Box::new(|_| {}));
    let names = rows_of(&tables.sql("SHOW FUNCTIONS").await?)?;
    for name in names.into_iter().skip(shard).step_by(SHARDS) {
        for statement in examples(&tables, &name).await? {
            let sql = statement.as_str();
            if !sql.starts_with("SELECT ") || sql.contains(" FROM ") {
                continue;
            }
            // The rows of a generator are not values.
            let Some(rows) = repeatable(&tables, sql).await else {
                continue;
            };
            let expected = match rows.as_slice() {
                [batch] if (batch.num_rows(), batch.num_columns()) == (1, 1) => {
                    shown(batch.column(0), 0)
                }
                _ => continue,
            };
            let constants = constants(&tables, sql).await;
            let mut replacements = constants.iter().map(|c| vec![c]).collect::<Vec<_>>();
            let together = outermost(&constants);
            if together.len() > 1 {
                replacements.push(together);
            }
            for replaced in replacements {
                for is_scan in [false, true] {
                    checks += 1;
                    for wrong in check(&tables, sql, &replaced, is_scan, Some(&expected)).await? {
                        if is_accepted(&name, &wrong) {
                            continue;
                        }
                        let columns = replaced.iter().map(|c| &sql[c.at.clone()]);
                        found
                            .entry(format!("{name} {wrong}"))
                            .or_default()
                            .insert(format!(
                                "{sql} with {}{}",
                                columns.collect::<Vec<_>>().join(" and "),
                                if is_scan { " scanned" } else { "" }
                            ));
                    }
                }
            }
        }
    }
    let _ = std::panic::take_hook();
    let found = (found.iter())
        .map(|(wrong, at)| format!("{wrong}, such as {:?}", at.first()))
        .collect::<Vec<_>>();
    assert!(found.is_empty(), "{}:\n{}", found.len(), found.join("\n"));
    // As many as there were in the smallest part, so that the test cannot pass without any.
    assert!(checks > 1000, "only {checks} checks");
    Ok(())
}

/// The errors for a column where Spark requires a constant too.
const CONSTANT_REQUIRED: [&str; 15] = [
    "NON_FOLDABLE_ARGUMENT",
    "NON_FOLDABLE_INPUT",
    "must be a foldable",
    "must be a constant",
    "must be a non-null constant string",
    "must be a literal integer",
    "must be a string literal",
    "must be Integer literal",
    "must be literal",
    "must be char string",
    "to be a string literal",
    "requires constant string field names",
    "requires non-empty constant string",
    "Expected a literal value",
    "expects a scalar seed argument",
];

/// Other differences that Spark has too, by the function and the start of what is different.
const ACCEPTED: [(&str, &str); 11] = [
    // A condition without a value is not true.
    (
        "assert_true",
        "null: Execution error: [USER_RAISED_EXCEPTION]",
    ),
    // The fields have the names of the columns.
    ("arrays_zip", "literal: "),
    ("struct", "literal: "),
    // An array of structs with different names, which Spark refuses.
    ("map_from_entries", "literal: "),
    ("map_from_entries", "plan: "),
    (
        "array_sort",
        "null: Execution error: array_sort comparator returned NULL",
    ),
    // Options cannot be NULL.
    (
        "from_csv",
        "null: Execution error: Failed preparing of the function",
    ),
    (
        "to_csv",
        "null: Execution error: Failed preparing of the function",
    ),
    // Constants with errors of their own.
    ("current_time", "plan: "),
    ("randstr", "column: "),
    ("to_json", "null: Execution error: For input string"),
];

fn is_accepted(function: &str, wrong: &str) -> bool {
    CONSTANT_REQUIRED.iter().any(|error| wrong.contains(error))
        || wrong.starts_with("null: ") && wrong.contains("[NULL_MAP_KEY]")
        || (ACCEPTED.iter())
            .any(|(accepted, start)| *accepted == function && wrong.starts_with(start))
}

const SHARDS: usize = 4;

#[tokio::test]
async fn functions_agree_in_every_layout_of_a_batch_0() -> Result<()> {
    check_shard(0).await
}

#[tokio::test]
async fn functions_agree_in_every_layout_of_a_batch_1() -> Result<()> {
    check_shard(1).await
}

#[tokio::test]
async fn functions_agree_in_every_layout_of_a_batch_2() -> Result<()> {
    check_shard(2).await
}

#[tokio::test]
async fn functions_agree_in_every_layout_of_a_batch_3() -> Result<()> {
    check_shard(3).await
}

#[derive(Deserialize)]
struct Call {
    call: String,
    /// The expression in each row of the column `c`, with the value of the call in Spark 4.3.
    rows: Vec<(String, Option<String>)>,
}

/// The rows of a batch have arguments and types of values of their own.
#[tokio::test]
async fn rows_do_not_change_each_other() -> Result<()> {
    let tables = Tables::new()?;
    let calls: Vec<Call> = serde_json::from_str(include_str!("batch_shapes/columns.json"))?;
    let mut wrong = vec![];
    for Call { call, rows } in &calls {
        let values = (rows.iter().enumerate())
            .map(|(row, (value, _))| format!("({row}, {value})"))
            .collect::<Vec<_>>();
        let sql = format!(
            "SELECT CAST({call} AS STRING) FROM VALUES {} AS t(i, c) ORDER BY i",
            values.join(", ")
        );
        let mut found = vec![];
        for batch in tables.sql(&sql).await? {
            let strings = cast(batch.column(0), &DataType::Utf8)?;
            let strings = as_string_array(&strings)?;
            found.extend(strings.iter().map(|value| value.map(str::to_string)));
        }
        let expected = rows
            .iter()
            .map(|(_, value)| value.clone())
            .collect::<Vec<_>>();
        if found != expected {
            wrong.push(format!("{call}: {found:?} not {expected:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// Returns its argument, but only reads the encoding and the batches that literals have.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ReadsLiteralsOnly(Signature);

impl ScalarUDFImpl for ReadsLiteralsOnly {
    fn name(&self) -> &str {
        "reads_literals_only"
    }

    fn signature(&self) -> &Signature {
        &self.0
    }

    fn return_type(&self, arg_types: &[DataType]) -> datafusion::common::Result<DataType> {
        Ok(arg_types[0].clone())
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        let values = args.args[0].to_array(args.number_rows)?;
        let first = ScalarValue::try_from_array(as_string_array(&values)?, 0)?;
        Ok(ColumnarValue::Scalar(first))
    }
}

#[tokio::test]
async fn random_values_are_not_repeatable() -> Result<()> {
    let tables = Tables::new()?;
    for _ in 0..100 {
        let random = repeatable(&tables, "SELECT shuffle(array(1, 20, 3, 5))").await;
        assert!(random.is_none(), "{random:?}");
    }
    for same in ["SELECT upper('a')", "SELECT rand(0)"] {
        assert!(repeatable(&tables, same).await.is_some(), "{same}");
    }
    Ok(())
}

#[tokio::test]
async fn a_function_that_only_reads_literals_is_found() -> Result<()> {
    let tables = Tables::new()?;
    let function = ScalarUDF::from(ReadsLiteralsOnly(Signature::any(1, Volatility::Immutable)));
    let check = async |value: ArrayRef| -> Result<Vec<String>> {
        let fields = [Field::new("c0", value.data_type().clone(), true)];
        let plan = LogicalPlanBuilder::from(scan(&fields, &[Arc::clone(&value)])?)
            .project([function.call(vec![col("c0")])])?
            .build()?;
        let plan = tables.session.state().create_physical_plan(&plan).await?;
        let projections = Projections::new(plan).ok_or("no projection")?;
        check_layouts(&projections, &fields, &[value], Some("a"))
    };
    let strings = check(ScalarValue::Utf8(Some("a".to_string())).to_array()?).await?;
    let layouts = strings.iter().filter_map(|wrong| wrong.split(':').next());
    assert_eq!(
        layouts.collect::<Vec<_>>(),
        ["empty", "null first", "null last", "null sliced away"],
        "{strings:?}"
    );
    let views = check(ScalarValue::Utf8View(Some("a".to_string())).to_array()?).await?;
    assert!(
        matches!(views.as_slice(), [wrong] if wrong.starts_with("column: ")),
        "{views:?}"
    );
    Ok(())
}
