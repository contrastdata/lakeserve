#[cfg(test)]
mod hive_string;

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::thread;

    use datafusion::arrow::array::RecordBatch;
    use datafusion::arrow::datatypes::SchemaRef;
    use futures::stream::TryStreamExt;
    use lakeserve_common::actor::ActorSystem;
    use lakeserve_common::config::AppConfig;
    use lakeserve_common::gold_data::test_gold_set;
    use lakeserve_common::runtime::RuntimeManager;
    use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
    use lakeserve_common_datafusion::session::job::{JobRunner, JobService};
    use lakeserve_common_datafusion::session::user_defined_type::ClientUserDefinedTypes;
    use lakeserve_execution::job_runner::LocalJobRunner;
    use lakeserve_plan::resolve_and_execute_plan;
    use lakeserve_session::error::SessionResult;
    use lakeserve_session::runtime::ServerResources;
    use lakeserve_session::session_factory::SessionJobRunnerFactory;
    use lakeserve_telemetry::telemetry::init_telemetry;
    use serde::{Deserialize, Serialize};

    use super::hive_string::hive_rows;
    use crate::error::{SparkError, SparkResult};
    use crate::proto::data_type_json::{JsonDataType, from_spark_json_data_type};
    use crate::schema::{to_ddl_string, to_spark_schema};
    use crate::service::handle_config_set;
    use crate::session::SparkSession;
    use crate::session_manager::create_spark_session_manager;
    use crate::spark::connect as sc;
    use crate::spark::connect::data_type::Kind;
    use crate::spark::connect::relation::RelType;
    use crate::spark::connect::{KeyValue, Relation, Sql};

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[serde(rename_all = "camelCase")]
    pub(crate) struct FunctionExample {
        query: String,
        result: Vec<String>,
        schema: JsonDataType,
    }

    /// The session time zone of Spark's examples.
    const TIME_ZONE: &str = "America/Los_Angeles";

    /// Functions whose results vary between runs, or by design differ from Spark's for the same
    /// seed. Examples that call them check the schema but not the values.
    const NON_DETERMINISTIC: &[&str] = &[
        "aes_encrypt",
        "curdate",
        "current_date",
        "current_time",
        "current_timestamp",
        "current_timezone",
        "current_user",
        "input_file_name",
        "localtimestamp",
        "now",
        "rand",
        "randn",
        "random",
        "randstr",
        "session_user",
        "shuffle",
        "try_aes_encrypt",
        "uniform",
        "user",
        "uuid",
        "version",
    ];

    /// Functions that Spark lets a query call without parentheses.
    const WITHOUT_PARENTHESES: &[&str] = &[
        "current_date",
        "current_time",
        "current_timestamp",
        "current_user",
        "session_user",
        "user",
    ];

    /// Whether `query` calls any of `functions`, by name outside string literals.
    fn calls_any(query: &str, functions: &[&str]) -> bool {
        let mut words = vec![];
        let mut quote = None;
        let mut word = String::new();
        let mut chars = query.chars();
        while let Some(c) = chars.next() {
            match quote {
                Some(q) if c == q => quote = None,
                Some(_) => {}
                None if c == '\'' || c == '"' => quote = Some(c),
                None if c.is_ascii_alphanumeric() || c == '_' => {
                    word.push(c.to_ascii_lowercase());
                    continue;
                }
                None => {}
            }
            if !word.is_empty() {
                let rest = chars.clone().find(|c| !c.is_whitespace());
                words.push((std::mem::take(&mut word), rest == Some('(') || c == '('));
            }
        }
        if !word.is_empty() {
            words.push((word, false));
        }
        words.iter().any(|(word, call)| {
            functions.contains(&word.as_str())
                && (*call || WITHOUT_PARENTHESES.contains(&word.as_str()))
        })
    }

    /// The message of an error that a Spark example shows as its result, without its class:
    /// `custom error message` for `[USER_RAISED_EXCEPTION] custom error message`.
    fn shown_error(result: &[String]) -> Option<&str> {
        let [line] = result else { return None };
        let rest = line.strip_prefix('[')?;
        let (class, message) = rest.split_once("] ")?;
        class
            .chars()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_' || c == '.')
            .then_some(message)
    }

    /// `data_type` with the differences from Spark that the examples do not check. Every field
    /// and element is nullable, since Lakeserve often marks as nullable what Spark knows is not
    /// null. An interval without fields has the fields that Spark clients read it with: `YEAR TO
    /// MONTH` or `DAY TO SECOND`.
    fn comparable(data_type: &mut sc::DataType) {
        match &mut data_type.kind {
            Some(Kind::YearMonthInterval(interval)) => {
                if interval.start_field.is_none() && interval.end_field.is_none() {
                    interval.start_field = Some(0);
                    interval.end_field = Some(1);
                }
            }
            Some(Kind::DayTimeInterval(interval)) => {
                if interval.start_field.is_none() && interval.end_field.is_none() {
                    interval.start_field = Some(0);
                    interval.end_field = Some(3);
                }
            }
            Some(Kind::Array(array)) => {
                array.contains_null = true;
                if let Some(element) = array.element_type.as_deref_mut() {
                    comparable(element);
                }
            }
            Some(Kind::Map(map)) => {
                map.value_contains_null = true;
                for x in [map.key_type.as_deref_mut(), map.value_type.as_deref_mut()]
                    .into_iter()
                    .flatten()
                {
                    comparable(x);
                }
            }
            Some(Kind::Struct(r#struct)) => {
                for field in &mut r#struct.fields {
                    field.nullable = true;
                    if let Some(x) = field.data_type.as_mut() {
                        comparable(x);
                    }
                }
            }
            _ => {}
        }
    }

    /// Whether `actual` rows match the rows of a Spark example. The examples lost the spaces at
    /// either end of each line and show a value with line breaks as several rows, so the rows
    /// are compared line by line with those spaces trimmed. A query without `ORDER BY` may list
    /// its rows in another order, and floating-point results may differ in the last digits.
    fn same_rows(actual: &[String], expected: &[String]) -> bool {
        fn lines(rows: &[String]) -> Vec<String> {
            rows.join("\n")
                .lines()
                .map(|line| line.trim_matches(' ').to_string())
                .filter(|line| !line.is_empty())
                .collect()
        }
        fn same_line(a: &str, b: &str) -> bool {
            a == b || {
                let (a, b) = (a.split('\t'), b.split('\t'));
                a.clone().count() == b.clone().count()
                    && a.zip(b).all(|(a, b)| {
                        a == b
                            || match (a.parse::<f64>(), b.parse::<f64>()) {
                                (Ok(a), Ok(b)) => (a - b).abs() <= 1e-12 * a.abs().max(b.abs()),
                                _ => false,
                            }
                    })
            }
        }
        fn same(a: &[String], b: &[String]) -> bool {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| same_line(a, b))
        }
        let (mut actual, mut expected) = (lines(actual), lines(expected));
        same(&actual, &expected) || {
            actual.sort();
            expected.sort();
            same(&actual, &expected)
        }
    }

    struct LocalJobRunners;

    impl SessionJobRunnerFactory for LocalJobRunners {
        fn create(&self, session_id: String) -> SessionResult<Box<dyn JobRunner>> {
            Ok(Box::new(LocalJobRunner::new(session_id)))
        }
    }

    #[test]
    fn test_sql_function() -> Result<(), Box<dyn std::error::Error>> {
        let config = Arc::new(AppConfig::load(None)?);
        let runtime = RuntimeManager::try_new(&config.runtime)?;
        let handle = runtime.handle();
        handle
            .primary()
            .block_on(async { init_telemetry(&config.telemetry, &config.catalog.system) })?;
        let mut system = ActorSystem::new();
        let manager = handle.primary().block_on(async {
            create_spark_session_manager(
                config,
                handle.clone(),
                ServerResources::default(),
                Box::new(LocalJobRunners),
                None,
                &mut system,
            )
        })?;
        let context = handle
            .primary()
            .block_on(manager.get_or_create_session_context("test".to_string(), "".to_string()))?;
        let test = move || {
            let execute = |query: String| -> SparkResult<(SchemaRef, Vec<RecordBatch>)> {
                let relation = Relation {
                    common: None,
                    #[expect(deprecated)]
                    rel_type: Some(RelType::Sql(Sql {
                        query,
                        args: HashMap::new(),
                        pos_args: vec![],
                        named_arguments: HashMap::new(),
                        pos_arguments: vec![],
                    })),
                };
                handle.primary().block_on(async {
                    let plan = relation.try_into()?;
                    let spark = context.extension::<SparkSession>()?;
                    let service = context.extension::<JobService>()?;
                    let plan =
                        resolve_and_execute_plan(&context, spark.plan_config()?, plan).await?;
                    let stream = service.runner().execute(&context, plan).await?;
                    let schema = stream.schema();
                    let batches = stream
                        .err_into::<SparkError>()
                        .try_collect::<Vec<_>>()
                        .await?;
                    Ok((schema, batches))
                })
            };
            let time_zone = KeyValue {
                key: "spark.sql.session.timeZone".to_string(),
                value: Some(TIME_ZONE.to_string()),
            };
            handle
                .primary()
                .block_on(handle_config_set(&context, vec![time_zone]))
                .map_err(|e| e.to_string())?;
            test_gold_set(
                "tests/gold_data/function/*.json",
                |example: FunctionExample| -> Result<String, String> {
                    let deterministic = !calls_any(&example.query, NON_DETERMINISTIC)
                        && !example
                            .query
                            .to_ascii_lowercase()
                            .contains("unix_timestamp()");
                    let (schema, batches) = match execute(example.query) {
                        Ok(x) => x,
                        Err(e) => {
                            let error = e.to_string();
                            return match shown_error(&example.result) {
                                Some(message) if error.contains(message) => Ok("ok".to_string()),
                                _ => Err(error),
                            };
                        }
                    };
                    let rows = hive_rows(&batches, TIME_ZONE)?;
                    if deterministic && !same_rows(&rows, &example.result) {
                        return Err(format!(
                            "different result: expected {:?}, got {:?}",
                            example.result, rows
                        ));
                    }
                    let types = ClientUserDefinedTypes::default();
                    let ddl = |mut data_type: sc::DataType| {
                        comparable(&mut data_type);
                        to_ddl_string(&data_type).map_err(|e| e.to_string())
                    };
                    let expected =
                        ddl(from_spark_json_data_type(example.schema).map_err(|e| e.to_string())?)?;
                    let actual = ddl(to_spark_schema(schema, &types).map_err(|e| e.to_string())?)?;
                    if expected != actual {
                        return Err(format!(
                            "different schema: expected {expected}, got {actual}"
                        ));
                    }
                    Ok("ok".to_string())
                },
                |e| e,
            )
        };
        // `Handle::block_on` polls futures on the calling thread, so use a larger stack than the
        // default to avoid stack overflow.
        // Increasing the Tokio runtime stack size has no effect here.
        thread::Builder::new()
            .stack_size(8 * 1024 * 1024)
            .spawn(test)?
            .join()
            .map_err(|_| SparkError::internal("test thread panicked"))?
            .map_err(|e| e.into())
    }
}
