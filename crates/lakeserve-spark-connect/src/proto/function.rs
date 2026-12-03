#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::thread;

    use futures::stream::TryStreamExt;
    use lakeserve_common::actor::ActorSystem;
    use lakeserve_common::config::AppConfig;
    use lakeserve_common::gold_data::test_gold_set;
    use lakeserve_common::runtime::RuntimeManager;
    use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
    use lakeserve_common_datafusion::session::job::{JobRunner, JobService};
    use lakeserve_execution::job_runner::LocalJobRunner;
    use lakeserve_plan::resolve_and_execute_plan;
    use lakeserve_session::error::SessionResult;
    use lakeserve_session::runtime::ServerResources;
    use lakeserve_session::session_factory::SessionJobRunnerFactory;
    use lakeserve_telemetry::telemetry::init_telemetry;
    use serde::{Deserialize, Serialize};

    use crate::error::{SparkError, SparkResult};
    use crate::proto::data_type_json::JsonDataType;
    use crate::session::SparkSession;
    use crate::session_manager::create_spark_session_manager;
    use crate::spark::connect::relation::RelType;
    use crate::spark::connect::{Relation, Sql};

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[serde(rename_all = "camelCase")]
    pub(crate) struct FunctionExample {
        query: String,
        result: Vec<String>,
        schema: JsonDataType,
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
                &mut system,
            )
        })?;
        let context = handle
            .primary()
            .block_on(manager.get_or_create_session_context("test".to_string(), "".to_string()))?;
        let test = move || {
            test_gold_set(
                "tests/gold_data/function/*.json",
                |example: FunctionExample| -> SparkResult<String> {
                    let relation = Relation {
                        common: None,
                        #[expect(deprecated)]
                        rel_type: Some(RelType::Sql(Sql {
                            query: example.query,
                            args: HashMap::new(),
                            pos_args: vec![],
                            named_arguments: HashMap::new(),
                            pos_arguments: vec![],
                        })),
                    };
                    let plan = relation.try_into()?;
                    let result = handle.primary().block_on(async {
                        let spark = context.extension::<SparkSession>()?;
                        let service = context.extension::<JobService>()?;
                        let plan =
                            resolve_and_execute_plan(&context, spark.plan_config()?, plan).await?;
                        let stream = service.runner().execute(&context, plan).await?;
                        stream.err_into().try_collect::<Vec<_>>().await
                    });
                    // TODO: validate the result against the expected output
                    // TODO: handle non-deterministic results and error messages
                    match result {
                        Ok(_) => Ok("ok".to_string()),
                        Err(x) => Err(x),
                    }
                },
                SparkError::internal,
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
