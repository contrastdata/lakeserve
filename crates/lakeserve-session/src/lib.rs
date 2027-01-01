//! The sessions of a server: [`session_factory::ServerSessionFactory`] builds each session's
//! DataFusion state, with its catalogs, data sources, planners, optimizer rules and runtime, and
//! [`session_manager::SessionManager`] keeps the sessions from then on.

pub mod catalog;
pub mod error;
pub mod formats;
pub mod optimizer;
pub mod planner;
pub mod runtime;
pub mod session_factory;
pub mod session_manager;

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use datafusion::execution::SessionStateBuilder;
    use datafusion::prelude::SessionContext;
    use lakeserve_catalog::manager::pins::TablePins;
    use lakeserve_catalog::manager::{CatalogManager, CatalogManagerOptions};
    use lakeserve_catalog::provider::CatalogProvider;
    use lakeserve_catalog_memory::MemoryCatalogProvider;
    use lakeserve_catalog_system::{SYSTEM_CATALOG_NAME, SystemCatalogProvider};
    use lakeserve_common_datafusion::catalog::display::DefaultCatalogDisplay;
    use lakeserve_common_datafusion::session::plan::PlanService;
    use lakeserve_plan::catalog::SparkCatalogObjectDisplay;
    use lakeserve_plan::config::PlanConfig;
    use lakeserve_plan::formatter::SparkPlanFormatter;
    use lakeserve_plan::resolver::PlanResolver;
    use lakeserve_source::datasource::DataSourceRegistry;
    use lakeserve_sql_analyzer::data_type::from_ast_data_type;
    use lakeserve_sql_analyzer::parser::{parse_data_type, parse_one_statement};
    use lakeserve_sql_analyzer::statement::from_ast_statement;
    use lakeserve_system_store::catalog::SystemCatalog;

    mod add_files;
    mod aggregate_arguments;
    mod approx_distinct;
    mod argument_types;
    mod arguments_by_name;
    mod array_items;
    mod avro_files;

    mod altered_views;
    mod batch_shapes;
    mod branch_writes;
    mod cache_table;
    mod case_nullability;
    mod cast_functions;
    mod casts_of_nested_values;
    mod catalog_checks;
    mod catalog_functions;
    mod catalog_statements;
    mod changelog_view;
    mod column_comments;
    mod column_groups;
    mod column_names;
    mod common_types;
    mod computed_nans;
    mod constant_lambdas;
    mod copy_on_write;
    mod create_table_like;

    mod correlated_subqueries;
    mod csv_file_options;
    mod cte_names;
    mod databases;
    mod date_arithmetic;
    mod described_queries;
    mod documented_examples;

    mod dates_and_numbers;
    mod datetime_operands;
    mod empty_inputs;
    mod error_conditions;
    mod execute_immediate;
    mod expire_snapshots;
    mod file_counts;
    mod file_ordering;
    mod files_relation;
    mod fingerprint;

    mod first_snapshot;
    mod formatted_values;
    mod function_argument_types;
    mod function_rows;
    mod functions;
    mod functions_below_joins;
    mod generators_over_aggregates;
    mod geometries;
    mod grouping_sets;
    mod hexadecimal_numbers;
    mod iceberg_changes;
    mod incremental_reads;

    mod guarded_conditions;
    mod having_conditions;
    mod inline_tables;
    mod insert;
    mod insert_into_several_tables;
    mod insert_partition;
    mod interval_units;
    mod joined_ranges;
    mod json_file_options;
    mod kept_plans;
    mod lambda_filters;
    mod lateral_joins;
    mod lateral_views;

    mod listed_grouping_sets;
    mod listing_reads;
    mod live_views;
    mod local_drop;
    mod long_expressions;
    mod manifest_settings;
    mod map_fields;
    mod materialize_index;
    mod math_edges;
    mod merge_names;
    mod merge_on_read;
    mod metadata_cleanup;
    mod metadata_columns;
    mod metadata_tables;

    mod object_errors;
    mod object_storage_layout;
    mod ordered_aggregates_over_windows;
    mod percentile_frequency;
    mod pipe_syntax;

    mod missing_paths;
    mod nested_nullability;
    mod nullable_query_columns;
    mod overlay;
    mod pandas_functions;
    mod partition_types;
    mod partitions;
    mod sorted_groups;
    mod spark_syntax;

    mod modes;

    mod parquet_settings;
    mod partition_overwrite;
    mod pivoting;
    mod pivots_after_aliases;
    mod plan_approval;
    mod pruning;
    mod qualifying_groups;
    mod range_arguments;
    mod recursive_ctes;
    mod register_table;
    mod repartition_hints;
    mod reuse;
    mod rewrite_data_files;
    mod rewrite_manifests;
    mod rewrite_memory;
    mod rewrite_position_deletes;
    mod sentences;

    mod row_samples;
    mod server_plans;

    mod session_variables;

    mod session_windows;
    mod sf100;
    mod sliding_aggregates;
    mod snapshot_properties;
    mod star_arguments;

    mod sql_keywords;

    mod stack_rows;

    mod special_datetimes;
    mod sql_functions;
    mod statistics_on_write;
    mod storage_credentials;
    mod stored_binary;
    mod stored_views;
    mod string_arguments;
    mod string_function_arguments;
    mod struct_comparisons;
    mod table_options;
    mod tables;
    mod tables_by_path;
    mod temporary_view_names;

    mod text_files;
    mod text_of_structs;
    mod text_readers;
    mod time_travel;
    mod try_arithmetic;
    mod unix_time;

    mod variant_casts;

    mod unordered_types;
    mod variant_values;
    mod variant_writes;
    mod view_subquery;
    mod window_filters;
    mod window_keys;
    mod write_audit_publish;
    mod written_tables;
    mod written_text_files;
    mod xml_files;

    fn create_session() -> Result<SessionContext, Box<dyn std::error::Error>> {
        create_session_of(memory_catalog()?, Arc::default())
    }

    /// A catalog as the sessions of a server share it.
    fn memory_catalog() -> Result<Arc<dyn CatalogProvider>, Box<dyn std::error::Error>> {
        Ok(Arc::new(MemoryCatalogProvider::new(
            "spark_catalog".to_string(),
            vec![Arc::from("default")].try_into()?,
            None,
        )))
    }

    /// A session of a server whose sessions share `catalog` and the table states `pins`.
    fn create_session_of(
        catalog: Arc<dyn CatalogProvider>,
        pins: Arc<TablePins>,
    ) -> Result<SessionContext, Box<dyn std::error::Error>> {
        let mut state = SessionStateBuilder::new()
            .with_query_planner(crate::planner::new_query_planner())
            .build();
        state
            .config_mut()
            .set_extension(Arc::new(catalog_manager(catalog, pins)?));
        state.config_mut().set_extension(Arc::new(plan_service()));
        state
            .config_mut()
            .set_extension(Arc::new(DataSourceRegistry::new()));
        Ok(SessionContext::new_with_state(state))
    }

    /// The catalogs of a server whose sessions share `catalog` and the table states `pins`.
    fn catalog_manager(
        catalog: Arc<dyn CatalogProvider>,
        pins: Arc<TablePins>,
    ) -> Result<CatalogManager, Box<dyn std::error::Error>> {
        Ok(CatalogManager::try_new(CatalogManagerOptions {
            catalogs: HashMap::from([
                ("spark_catalog".to_string(), catalog),
                (
                    SYSTEM_CATALOG_NAME.to_string(),
                    Arc::new(SystemCatalogProvider) as Arc<dyn CatalogProvider>,
                ),
            ]),
            default_catalog: "spark_catalog".to_string(),
            default_database: vec!["default".to_string()],
            global_temporary_database: vec!["global_temp".to_string()],
            global_temporary_views: Default::default(),
        })?
        .with_table_pins(pins))
    }

    /// How a Spark server shows plans and catalog objects.
    fn plan_service() -> PlanService {
        PlanService::new(
            Box::new(DefaultCatalogDisplay::<SparkCatalogObjectDisplay>::default()),
            Box::new(SparkPlanFormatter),
        )
    }

    #[test]
    fn test_scalar_subqueries_that_refer_two_queries_up() -> Result<(), Box<dyn std::error::Error>>
    {
        // Planning a query nested three deep takes more than a test thread's stack in a
        // debug build. Run it with the stack size of the server's runtime threads.
        let outcome = std::thread::Builder::new()
            .stack_size(8 << 20)
            .spawn(|| -> Result<(), String> {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|error| error.to_string())?
                    .block_on(scalar_subqueries_that_refer_two_queries_up())
                    .map_err(|error| error.to_string())
            })?
            .join()
            .map_err(|_| "the test thread panicked")?;
        Ok(outcome?)
    }

    async fn scalar_subqueries_that_refer_two_queries_up() -> Result<(), Box<dyn std::error::Error>>
    {
        use datafusion::common::assert_batches_eq;
        use datafusion::prelude::col;

        // Lakeserve's optimizer rules, which the session of the other tests does not use.
        let session = SessionContext::new_with_state(
            SessionStateBuilder::new_from_existing(create_session()?.state())
                .with_analyzer_rules(crate::optimizer::default_analyzer_rules())
                .with_optimizer_rules(crate::optimizer::default_optimizer_rules())
                .build(),
        );
        let resolver = PlanResolver::new(&session, Arc::new(PlanConfig::default()));
        let tables = "WITH opportunity(id, account_id, close_date) AS (VALUES \
            ('o1', 'a1', DATE'2024-07-10'), ('o2', 'a2', DATE'2024-07-01'), \
            ('o3', 'a3', DATE'2024-08-01'), ('o4', 'a1', DATE'2024-06-01')), \
            task(what_id, activity_date) AS (VALUES ('a1', DATE'2024-07-01'), \
            ('a2', DATE'2024-07-05'), ('a3', DATE'2024-07-01'))";
        // The expected rows are DuckDB's.
        for (query, names, expected) in [
            (
                "SELECT o.id FROM opportunity AS o WHERE NOT EXISTS (SELECT 1 FROM task AS t \
                 WHERE t.what_id = o.account_id AND t.activity_date <= \
                 (SELECT c.close_date FROM opportunity AS c WHERE c.id = o.id)) ORDER BY 1",
                vec!["id"],
                vec!["+----+", "| id |", "+----+", "| o2 |", "| o4 |", "+----+"],
            ),
            (
                "SELECT o.id, (SELECT COUNT(*) FROM task AS t \
                 WHERE t.what_id = o.account_id AND t.activity_date <= \
                 (SELECT MAX(c.close_date) FROM opportunity AS c WHERE c.account_id = o.account_id)) \
                 FROM opportunity AS o ORDER BY 1",
                vec!["id", "n"],
                vec![
                    "+----+---+",
                    "| id | n |",
                    "+----+---+",
                    "| o1 | 1 |",
                    "| o2 | 0 |",
                    "| o3 | 1 |",
                    "| o4 | 1 |",
                    "+----+---+",
                ],
            ),
        ] {
            let plan = from_ast_statement(parse_one_statement(&format!("{tables} {query}"))?)?;
            let plan = resolver.resolve_named_plan(plan).await?.plan;
            let dataframe = session.execute_logical_plan(plan).await?;
            let renamed = dataframe
                .schema()
                .columns()
                .into_iter()
                .zip(names)
                .map(|(column, name)| col(column).alias(name))
                .collect::<Vec<_>>();
            let batches = dataframe.select(renamed)?.collect().await?;
            assert_batches_eq!(expected, &batches);
        }
        Ok(())
    }

    // This test is defined in this crate so that `lakeserve-catalog-system` or `lakeserve-common-datafusion`
    // does not need to depend on `lakeserve-plan` or `lakeserve-sql-analyzer`.
    #[test]
    fn test_system_table_schema_validity() -> Result<(), Box<dyn std::error::Error>> {
        let session = create_session()?;
        let resolver = PlanResolver::new(&session, Arc::new(PlanConfig::default()));
        for db in SystemCatalog::databases() {
            for t in db.tables() {
                let columns = t.columns();
                for col in columns.iter() {
                    // In the table definition YAML file, we have a SQL string for the data type
                    // of each column (for documentation purposes). It must match the Arrow data
                    // type used for table row struct serde.
                    let data_type = parse_data_type(col.sql_type).and_then(from_ast_data_type)?;
                    let data_type = resolver.resolve_data_type_for_plan(&data_type)?;
                    assert_eq!(data_type, col.arrow_type);
                }
            }
        }
        Ok(())
    }

    #[test]
    fn test_subqueries_in_joins_and_windows() -> Result<(), Box<dyn std::error::Error>> {
        // Planning these joins takes more than a test thread's stack in a debug build. Run
        // them with the stack size of the server's runtime threads.
        let outcome = std::thread::Builder::new()
            .stack_size(8 << 20)
            .spawn(|| -> Result<(), String> {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|error| error.to_string())?
                    .block_on(subqueries_in_joins_and_windows())
                    .map_err(|error| error.to_string())
            })?
            .join()
            .map_err(|_| "the test thread panicked")?;
        Ok(outcome?)
    }

    async fn subqueries_in_joins_and_windows() -> Result<(), Box<dyn std::error::Error>> {
        use datafusion::common::assert_batches_eq;
        use datafusion::prelude::col;

        // Lakeserve's analyzer and optimizer rules, which the session of the other tests does
        // not use.
        let session = SessionContext::new_with_state(
            SessionStateBuilder::new_from_existing(create_session()?.state())
                .with_analyzer_rules(crate::optimizer::default_analyzer_rules())
                .with_optimizer_rules(crate::optimizer::default_optimizer_rules())
                .build(),
        );
        let resolver = PlanResolver::new(&session, Arc::new(PlanConfig::default()));
        let tables = "WITH f(currency, rate_date, units) AS (VALUES ('USD', DATE'2024-07-02', 1.0), \
            ('EUR', DATE'2024-07-02', 0.9), ('EUR', DATE'2024-07-05', 0.8), \
            ('GBP', DATE'2024-07-01', 0.7)), \
            r(quote_currency, rate_date, rate) AS (VALUES ('EUR', DATE'2024-07-01', 0.9), \
            ('EUR', DATE'2024-07-04', 0.85), ('GBP', DATE'2024-07-02', 0.7))";
        // The expected rows are DuckDB's. The subqueries read the left and the right side.
        for (query, names, expected) in [
            (
                "SELECT f.currency, RANK() OVER (PARTITION BY EXISTS \
                 (SELECT 1 FROM r WHERE r.quote_currency = f.currency) ORDER BY f.rate_date) \
                 FROM f LEFT SEMI JOIN f x ON x.currency = f.currency ORDER BY 1, 2",
                vec!["c", "n"],
                vec![
                    "+-----+---+",
                    "| c   | n |",
                    "+-----+---+",
                    "| EUR | 2 |",
                    "| EUR | 3 |",
                    "| GBP | 1 |",
                    "| USD | 1 |",
                    "+-----+---+",
                ],
            ),
            (
                "SELECT f.currency, f.rate_date, r.rate FROM f LEFT JOIN r \
                 ON r.quote_currency = f.currency AND r.rate_date = (SELECT MAX(r2.rate_date) \
                 FROM r AS r2 WHERE r2.quote_currency = f.currency AND r2.rate_date <= f.rate_date) \
                 ORDER BY 1, 2",
                vec!["c", "d", "rate"],
                vec![
                    "+-----+------------+------+",
                    "| c   | d          | rate |",
                    "+-----+------------+------+",
                    "| EUR | 2024-07-02 | 0.90 |",
                    "| EUR | 2024-07-05 | 0.85 |",
                    "| GBP | 2024-07-01 |      |",
                    "| USD | 2024-07-02 |      |",
                    "+-----+------------+------+",
                ],
            ),
            (
                "SELECT f.currency, f.rate_date, r.rate_date FROM f JOIN r \
                 ON r.quote_currency = f.currency AND f.units >= (SELECT MIN(r2.rate) \
                 FROM r AS r2 WHERE r2.quote_currency = r.quote_currency AND r2.rate_date >= r.rate_date) \
                 ORDER BY 1, 2, 3",
                vec!["c", "d", "r"],
                vec![
                    "+-----+------------+------------+",
                    "| c   | d          | r          |",
                    "+-----+------------+------------+",
                    "| EUR | 2024-07-02 | 2024-07-01 |",
                    "| EUR | 2024-07-02 | 2024-07-04 |",
                    "| GBP | 2024-07-01 | 2024-07-02 |",
                    "+-----+------------+------------+",
                ],
            ),
            (
                "SELECT f.currency, r.quote_currency FROM f LEFT JOIN r \
                 ON f.currency = r.quote_currency AND (r.rate > 0.88 OR NOT EXISTS \
                 (SELECT 1 FROM f x WHERE x.rate_date = r.rate_date)) ORDER BY 1, 2",
                vec!["c", "q"],
                vec![
                    "+-----+-----+",
                    "| c   | q   |",
                    "+-----+-----+",
                    "| EUR | EUR |",
                    "| EUR | EUR |",
                    "| EUR | EUR |",
                    "| EUR | EUR |",
                    "| GBP |     |",
                    "| USD |     |",
                    "+-----+-----+",
                ],
            ),
            (
                "SELECT f.currency FROM f LEFT ANTI JOIN r ON f.currency = r.quote_currency \
                 AND f.currency NOT IN (SELECT k FROM (VALUES ('GBP'), (CAST(NULL AS STRING))) v(k)) \
                 ORDER BY 1",
                vec!["c"],
                vec![
                    "+-----+", "| c   |", "+-----+", "| EUR |", "| EUR |", "| GBP |", "| USD |",
                    "+-----+",
                ],
            ),
        ] {
            let plan = from_ast_statement(parse_one_statement(&format!("{tables} {query}"))?)?;
            let plan = resolver.resolve_named_plan(plan).await?.plan;
            let dataframe = session.execute_logical_plan(plan).await?;
            let renamed = dataframe
                .schema()
                .columns()
                .into_iter()
                .zip(names)
                .map(|(column, name)| col(column).alias(name))
                .collect::<Vec<_>>();
            let batches = dataframe.select(renamed)?.collect().await?;
            assert_batches_eq!(expected, &batches);
        }
        Ok(())
    }

    #[test]
    fn test_in_subqueries_in_projections_are_three_valued() -> Result<(), Box<dyn std::error::Error>>
    {
        // Planning these subqueries takes more than a test thread's stack in a debug build.
        // Run them with the stack size of the server's runtime threads.
        let outcome = std::thread::Builder::new()
            .stack_size(8 << 20)
            .spawn(|| -> Result<(), String> {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|error| error.to_string())?
                    .block_on(in_subqueries_in_projections_are_three_valued())
                    .map_err(|error| error.to_string())
            })?
            .join()
            .map_err(|_| "the test thread panicked")?;
        Ok(outcome?)
    }

    async fn in_subqueries_in_projections_are_three_valued()
    -> Result<(), Box<dyn std::error::Error>> {
        use datafusion::common::assert_batches_eq;
        use datafusion::prelude::col;

        // Lakeserve's analyzer and optimizer rules, which the session of the other tests does
        // not use.
        let session = SessionContext::new_with_state(
            SessionStateBuilder::new_from_existing(create_session()?.state())
                .with_analyzer_rules(crate::optimizer::default_analyzer_rules())
                .with_optimizer_rules(crate::optimizer::default_optimizer_rules())
                .build(),
        );
        let resolver = PlanResolver::new(&session, Arc::new(PlanConfig::default()));
        // IN is NULL when no value equals the operand but a comparison is NULL. The expected
        // rows are DuckDB's, but for the last column: as in Spark, IN of a correlated aggregate is
        // false where a comparison is NULL.
        let query = "WITH o(id, x, d) AS (VALUES (1, 'a', 10), (2, 'b', 1), (3, 'c', 20), \
            (4, 'a', 0), (5, NULL, 2), (6, NULL, 30)), \
            t(y, d) AS (VALUES ('a', 1), ('b', 5), ('c', 1), (NULL, 1)) \
            SELECT o.id, o.x IN (SELECT t.y FROM t), \
            o.x NOT IN (SELECT t.y FROM t WHERE t.y <> 'a'), \
            o.x IN (SELECT t.y FROM t WHERE t.d > o.d), \
            o.x NOT IN (SELECT t.y FROM t WHERE t.d = o.d), \
            o.x IN (SELECT MAX(t.y) FROM t WHERE t.d > o.d) FROM o ORDER BY 1";
        let plan = from_ast_statement(parse_one_statement(query)?)?;
        let plan = resolver.resolve_named_plan(plan).await?.plan;
        let dataframe = session.execute_logical_plan(plan).await?;
        let renamed = dataframe
            .schema()
            .columns()
            .into_iter()
            .zip(["id", "a", "b", "c", "e", "g"])
            .map(|(column, name)| col(column).alias(name))
            .collect::<Vec<_>>();
        let batches = dataframe.select(renamed)?.collect().await?;
        assert_batches_eq!(
            [
                "+----+------+-------+-------+------+-------+",
                "| id | a    | b     | c     | e    | g     |",
                "+----+------+-------+-------+------+-------+",
                "| 1  | true | true  | false | true | false |",
                "| 2  | true | false | true  |      | true  |",
                "| 3  | true | false | false | true | false |",
                "| 4  | true | true  | true  | true | false |",
                "| 5  |      |       |       | true | false |",
                "| 6  |      |       | false | true | false |",
                "+----+------+-------+-------+------+-------+",
            ],
            &batches
        );
        Ok(())
    }

    #[tokio::test]
    async fn isnan_groups_null_with_finite_values() -> Result<(), Box<dyn std::error::Error>> {
        use datafusion::arrow::array::AsArray;
        use datafusion::arrow::datatypes::Int64Type;

        for dtype in ["FLOAT", "DOUBLE"] {
            let sql = format!(
                "SELECT isnan(CAST(v AS {dtype})) AS k, COUNT(*) AS n
                FROM VALUES (NULL), ('NaN'), ('Infinity'), ('-Infinity'), ('-0.0'), ('1.0') AS t(v)
                GROUP BY 1 ORDER BY 1"
            );
            let batches = tables::Tables::new()?.sql(&sql).await?;
            let mut groups = vec![];
            for batch in batches {
                assert!(!batch.schema().field(0).is_nullable());
                let keys = batch.column(0).as_boolean();
                let counts = batch.column(1).as_primitive::<Int64Type>();
                groups.extend(keys.iter().zip(counts.iter()));
            }
            assert_eq!(groups, [(Some(false), Some(5)), (Some(true), Some(1))]);
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_order_by_an_aggregate_only_it_mentions_through_having()
    -> Result<(), Box<dyn std::error::Error>> {
        use datafusion::common::assert_batches_eq;
        use datafusion::prelude::col;

        let session = create_session()?;
        let resolver = PlanResolver::new(&session, Arc::new(PlanConfig::default()));
        let run = async |query: String, names: &[&str]| -> Result<_, Box<dyn std::error::Error>> {
            let plan = from_ast_statement(parse_one_statement(&query)?)?;
            let plan = resolver.resolve_named_plan(plan).await?.plan;
            let dataframe = session.execute_logical_plan(plan).await?;
            let renamed = dataframe
                .schema()
                .columns()
                .into_iter()
                .zip(names)
                .map(|(column, name)| col(column).alias(*name))
                .collect::<Vec<_>>();
            Ok(dataframe.select(renamed)?.collect().await?)
        };
        let rows = "VALUES (1, 1), (1, 0), (2, 1), (2, 1), (3, 0), (4, 0), (4, 0) AS t(g, r)";
        // `sum(r)` appears only in ORDER BY, below a HAVING that reads `count(*)`.
        let query = format!(
            "SELECT g FROM {rows} GROUP BY g HAVING count(*) >= 2 \
            ORDER BY CAST(sum(r) AS DOUBLE) / count(*) DESC, g"
        );
        assert_batches_eq!(
            [
                "+---+", "| g |", "+---+", "| 2 |", "| 1 |", "| 4 |", "+---+"
            ],
            &run(query, &["g"]).await?
        );
        // The same, as the subquery of IN under a limit.
        let query = format!(
            "SELECT g, count(*) AS n FROM {rows} WHERE g IN (SELECT g FROM {rows} GROUP BY g \
            HAVING count(*) >= 2 ORDER BY CAST(sum(r) AS DOUBLE) / count(*) DESC, g LIMIT 2) \
            GROUP BY g ORDER BY g"
        );
        assert_batches_eq!(
            [
                "+---+---+",
                "| g | n |",
                "+---+---+",
                "| 1 | 2 |",
                "| 2 | 2 |",
                "+---+---+"
            ],
            &run(query, &["g", "n"]).await?
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_aggregates_of_expressions_that_differ_only_by_casts()
    -> Result<(), Box<dyn std::error::Error>> {
        use datafusion::common::assert_batches_eq;
        use datafusion::prelude::col;

        let session = create_session()?;
        let resolver = PlanResolver::new(&session, Arc::new(PlanConfig::default()));
        // DataFusion names a cast after its input: each pair would share a column name.
        let query = "SELECT g, max(CAST(a AS BIGINT)) AS x, max(a) AS y, \
            sum(abs(CAST(b AS DECIMAL(38, 2)))) AS z, sum(abs(b)) AS w \
            FROM VALUES (1, 2, 1.25), (1, 5, -2.50), (2, 7, 3.00) AS t(g, a, b) \
            GROUP BY g HAVING max(CAST(a AS BIGINT)) > 4 AND max(a) < 7 ORDER BY g";
        let plan = from_ast_statement(parse_one_statement(query)?)?;
        let plan = resolver.resolve_named_plan(plan).await?.plan;
        let dataframe = session.execute_logical_plan(plan).await?;
        let renamed = dataframe
            .schema()
            .columns()
            .into_iter()
            .zip(["g", "x", "y", "z", "w"])
            .map(|(column, name)| col(column).alias(name))
            .collect::<Vec<_>>();
        let batches = dataframe.select(renamed)?.collect().await?;
        assert_batches_eq!(
            [
                "+---+---+---+------+------+",
                "| g | x | y | z    | w    |",
                "+---+---+---+------+------+",
                "| 1 | 5 | 5 | 3.75 | 3.75 |",
                "+---+---+---+------+------+",
            ],
            &batches
        );
        let query = "SELECT g, max(CAST(a AS BIGINT)) OVER (PARTITION BY g) AS x, \
            max(a) OVER (PARTITION BY g) AS y FROM VALUES (1, 2), (1, 5), (2, 7) AS t(g, a) \
            ORDER BY g, x";
        let plan = from_ast_statement(parse_one_statement(query)?)?;
        let plan = resolver.resolve_named_plan(plan).await?.plan;
        let batches = session.execute_logical_plan(plan).await?.collect().await?;
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 3);
        Ok(())
    }

    #[test]
    fn test_correlated_scalar_subqueries_in_aggregate_arguments() -> tables::Result<()> {
        tables::on_server_stack(correlated_scalar_subqueries_in_aggregate_arguments)
    }

    async fn correlated_scalar_subqueries_in_aggregate_arguments()
    -> Result<(), Box<dyn std::error::Error>> {
        use datafusion::common::assert_batches_eq;
        use datafusion::prelude::col;

        // Lakeserve's optimizer rules, which the session of the other tests does not use.
        let session = SessionContext::new_with_state(
            SessionStateBuilder::new_from_existing(create_session()?.state())
                .with_analyzer_rules(crate::optimizer::default_analyzer_rules())
                .with_optimizer_rules(crate::optimizer::default_optimizer_rules())
                .build(),
        );
        let resolver = PlanResolver::new(&session, Arc::new(PlanConfig::default()));
        let tables = "WITH inv(number, total, status) AS (VALUES ('a', 1, 'x'), ('a', 2, 'y'), \
            ('b', 3, 'x'), ('b', 3, 'x'), ('c', 4, 'z'), (NULL, 5, 'q')), \
            task(acct, d) AS (VALUES ('a', 1), ('a', 5), ('c', 2), (NULL, 7))";
        // The expected rows are DuckDB's. COUNT over no matching rows is 0.
        for (query, names, expected) in [
            (
                "dup AS (SELECT number FROM inv GROUP BY 1 HAVING COUNT(*) > 1) \
                 SELECT COUNT(*), SUM(CAST((SELECT COUNT(DISTINCT status || CAST(total AS STRING)) \
                 FROM inv AS x WHERE x.number = dup.number) > 1 AS INT)) FROM dup",
                vec!["n", "m"],
                vec![
                    "+---+---+",
                    "| n | m |",
                    "+---+---+",
                    "| 2 | 1 |",
                    "+---+---+",
                ],
            ),
            (
                "SELECT status, \
                 SUM((SELECT COUNT(*) FROM task AS t WHERE t.acct = i.number)), \
                 MAX((SELECT MIN(t.d) FROM task AS t WHERE t.acct = i.number AND t.d >= i.total)), \
                 COUNT(*) FILTER (WHERE (SELECT COUNT(*) FROM task AS t WHERE t.acct = i.number) > 0) \
                 FROM inv AS i GROUP BY status ORDER BY status",
                vec!["k", "n", "m", "f"],
                vec![
                    "+---+---+---+---+",
                    "| k | n | m | f |",
                    "+---+---+---+---+",
                    "| q | 0 |   | 0 |",
                    "| x | 2 | 1 | 1 |",
                    "| y | 2 | 5 | 1 |",
                    "| z | 1 |   | 1 |",
                    "+---+---+---+---+",
                ],
            ),
        ] {
            let separator = if query.starts_with("SELECT") {
                " "
            } else {
                ", "
            };
            let plan =
                from_ast_statement(parse_one_statement(&format!("{tables}{separator}{query}"))?)?;
            let plan = resolver.resolve_named_plan(plan).await?.plan;
            let dataframe = session.execute_logical_plan(plan).await?;
            let renamed = dataframe
                .schema()
                .columns()
                .into_iter()
                .zip(names)
                .map(|(column, name)| col(column).alias(name))
                .collect::<Vec<_>>();
            let batches = dataframe.select(renamed)?.collect().await?;
            assert_batches_eq!(expected, &batches);
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_grouping_by_subquery_expressions() -> Result<(), Box<dyn std::error::Error>> {
        use datafusion::common::assert_batches_sorted_eq;
        use datafusion::prelude::col;

        let session = create_session()?;
        let resolver = PlanResolver::new(&session, Arc::new(PlanConfig::default()));
        let tables = "WITH t(a) AS (VALUES (1), (2), (3), (NULL)), s(b) AS (VALUES (1), (3))";
        for (query, expected) in [
            (
                "SELECT CASE WHEN EXISTS (SELECT 1 FROM s WHERE s.b = t.a) THEN 'y' ELSE 'n' END, \
                 COUNT(*) FROM t \
                 GROUP BY CASE WHEN EXISTS (SELECT 1 FROM s WHERE s.b = t.a) THEN 'y' ELSE 'n' END \
                 ORDER BY 1",
                vec![
                    "+---+---+",
                    "| k | n |",
                    "+---+---+",
                    "| n | 2 |",
                    "| y | 2 |",
                    "+---+---+",
                ],
            ),
            (
                "SELECT concat(a IN (SELECT b FROM s), '!'), COUNT(*) FROM t \
                 GROUP BY a IN (SELECT b FROM s) ORDER BY 1",
                vec![
                    "+--------+---+",
                    "| k      | n |",
                    "+--------+---+",
                    "|        | 1 |",
                    "| false! | 1 |",
                    "| true!  | 2 |",
                    "+--------+---+",
                ],
            ),
        ] {
            let plan = from_ast_statement(parse_one_statement(&format!("{tables} {query}"))?)?;
            let plan = resolver.resolve_named_plan(plan).await?.plan;
            let dataframe = session.execute_logical_plan(plan).await?;
            // The expected rows name the result's columns `k` and `n`.
            let renamed = dataframe
                .schema()
                .columns()
                .into_iter()
                .zip(["k", "n"])
                .map(|(column, name)| col(column).alias(name))
                .collect::<Vec<_>>();
            let batches = dataframe.select(renamed)?.collect().await?;
            assert_batches_sorted_eq!(expected, &batches);
        }
        Ok(())
    }

    #[test]
    fn test_correlated_scalar_aggregates_over_joins_with_non_equality_correlations() {
        // Planning the query recurses deeper than the 2 MiB stack of a test thread holds:
        // it runs on a thread with the stack servers give theirs (`runtime.stack_size`).
        let outcome = std::thread::Builder::new()
            .stack_size(8 << 20)
            .spawn(|| {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|e| e.to_string())?
                    .block_on(
                        correlated_scalar_aggregates_over_joins_with_non_equality_correlations(),
                    )
                    .map_err(|e| e.to_string())
            })
            .map(|thread| thread.join());
        assert!(matches!(outcome, Ok(Ok(Ok(())))), "{outcome:?}");
    }

    async fn correlated_scalar_aggregates_over_joins_with_non_equality_correlations()
    -> Result<(), Box<dyn std::error::Error>> {
        use datafusion::common::assert_batches_eq;
        use datafusion::prelude::col;

        // Lakeserve's optimizer rules, which the session of the other tests does not use.
        let session = SessionContext::new_with_state(
            SessionStateBuilder::new_from_existing(create_session()?.state())
                .with_analyzer_rules(crate::optimizer::default_analyzer_rules())
                .with_optimizer_rules(crate::optimizer::default_optimizer_rules())
                .build(),
        );
        let resolver = PlanResolver::new(&session, Arc::new(PlanConfig::default()));
        // The expected rows are DuckDB's.
        let query = "WITH account(id, bcid, dom) AS (VALUES ('a1', 'b1', 'x.com'), \
            ('a2', 'b1', 'y.com'), ('a3', NULL, 'x.com'), ('a4', 'b2', '')), \
            opportunity(id, account_id, close_date) AS (VALUES (1, ' a1', DATE'2024-07-10'), \
            (2, 'a2', DATE'2024-07-01'), (3, 'a3', DATE'2024-08-01'), (4, 'a4', DATE'2024-09-01'), \
            (5, 'a1', DATE'2024-06-01')), \
            task(what_id, activity_date) AS (VALUES ('a1', DATE'2024-07-01'), \
            ('a2', DATE'2024-07-05'), ('a3', DATE'2024-07-01'), ('a4', DATE'2024-07-01'), \
            (NULL, DATE'2024-07-01')), \
            mt AS (SELECT TRIM(what_id) AS acct, activity_date FROM task) \
            SELECT g.id, \
            (SELECT COUNT(*) FROM mt AS m JOIN account AS b ON b.id = m.acct \
             WHERE NOT a.bcid IS NULL AND b.bcid = a.bcid AND m.activity_date <= g.close_date), \
            (SELECT COUNT(*) FROM mt AS m JOIN account AS b ON b.id = m.acct \
             WHERE a.dom <> '' AND b.dom = a.dom AND m.activity_date <= g.close_date), \
            (SELECT COUNT(*) FROM mt AS m WHERE m.acct = g.acct AND m.activity_date <= g.close_date) \
            FROM (SELECT id, TRIM(account_id) AS acct, close_date FROM opportunity) AS g \
            JOIN account AS a ON a.id = g.acct ORDER BY 1";
        let plan = from_ast_statement(parse_one_statement(query)?)?;
        let plan = resolver.resolve_named_plan(plan).await?.plan;
        let dataframe = session.execute_logical_plan(plan).await?;
        let renamed = dataframe
            .schema()
            .columns()
            .into_iter()
            .zip(["id", "sib_bcid", "sib_dom", "own"])
            .map(|(column, name)| col(column).alias(name))
            .collect::<Vec<_>>();
        let batches = dataframe.select(renamed)?.collect().await?;
        assert_batches_eq!(
            [
                "+----+----------+---------+-----+",
                "| id | sib_bcid | sib_dom | own |",
                "+----+----------+---------+-----+",
                "| 1  | 2        | 2       | 1   |",
                "| 2  | 1        | 0       | 0   |",
                "| 3  | 0        | 2       | 1   |",
                "| 4  | 1        | 0       | 1   |",
                "| 5  | 0        | 0       | 0   |",
                "+----+----------+---------+-----+",
            ],
            &batches
        );
        Ok(())
    }

    #[tokio::test]
    async fn listing_statistics_share_the_schema_but_validate_each_file() -> tables::Result<()> {
        use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
        use datafusion::parquet::arrow::ArrowWriter;

        let tables = tables::Tables::new()?;
        let write = |name: &str, rows: i64| -> tables::Result<()> {
            let path = tables.dir.path().join(name);
            let values: ArrayRef = Arc::new(Int64Array::from_iter_values(0..rows));
            let batch = RecordBatch::try_from_iter([("x", values)])?;
            let mut writer =
                ArrowWriter::try_new(std::fs::File::create(path)?, batch.schema(), None)?;
            writer.write(&batch)?;
            writer.close()?;
            Ok(())
        };
        write("a.parquet", 2)?;
        write("b.parquet", 5)?;
        let sql = format!(
            "SELECT count(*) FROM parquet.`{}`",
            tables.dir.path().display()
        );
        assert_eq!(tables::rows_of(&tables.sql(&sql).await?)?, ["7"]);
        let runtime = tables.session.runtime_env();
        let cache = runtime
            .cache_manager
            .get_file_statistic_cache()
            .ok_or("expected a statistics cache")?;
        let entries = cache.list_entries();
        let mut files = entries.values().map(|entry| &entry.value);
        let (Some(a), Some(b), None) = (files.next(), files.next(), files.next()) else {
            return Err("expected two file statistics entries".into());
        };
        assert!(Arc::ptr_eq(&a.schema_fingerprint, &b.schema_fingerprint));
        assert_ne!(a.statistics.num_rows, b.statistics.num_rows);

        write("a.parquet", 500)?;
        // The test session caches directory listings. Refresh only the object metadata
        // so the statistics cache must detect the changed file and still hit the other.
        if let Some(listing) = runtime.cache_manager.get_list_files_cache() {
            listing.clear();
        }
        assert_eq!(tables::rows_of(&tables.sql(&sql).await?)?, ["505"]);
        for (key, previous) in entries {
            let current = cache.get(&key).ok_or("missing file entry")?;
            assert_eq!(
                Arc::ptr_eq(&current.statistics, &previous.value.statistics),
                key.path.filename() == Some("b.parquet")
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_parquet_listing_scan_reads_adaptive_row_filters_from_the_session()
    -> Result<(), Box<dyn std::error::Error>> {
        use datafusion::arrow::array::{Int64Array, RecordBatch};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
        use datafusion::parquet::arrow::ArrowWriter;
        use lakeserve_common_datafusion::scan::parquet_scan;

        let dir = tempfile::tempdir()?;
        let path = dir.path().join("t.parquet");
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from_iter_values(0..10))],
        )?;
        let mut writer = ArrowWriter::try_new(std::fs::File::create(&path)?, schema, None)?;
        writer.write(&batch)?;
        writer.close()?;

        for adaptive_row_filters in [false, true] {
            let session = create_session()?;
            {
                let state = session.state_ref();
                let mut state = state.write();
                let config = state.config_mut();
                config.set_extension(crate::formats::create_data_source_registry()?);
                config.options_mut().execution.parquet.adaptive_row_filters = adaptive_row_filters;
            }
            let resolver = PlanResolver::new(&session, Arc::new(PlanConfig::default()));
            let plan = from_ast_statement(parse_one_statement(&format!(
                "SELECT a FROM parquet.`{}` WHERE a > 5",
                path.display()
            ))?)?;
            let plan = resolver.resolve_named_plan(plan).await?.plan;
            let plan = session
                .execute_logical_plan(plan)
                .await?
                .create_physical_plan()
                .await?;
            let mut scans = vec![];
            plan.apply(|node| {
                if let Some((_, source)) = parquet_scan(node) {
                    scans.push(source.adaptive_row_filters());
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
            assert_eq!(scans, [adaptive_row_filters]);
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_parquet_scan_filters_nan_out_of_a_range_its_bounds_hold()
    -> Result<(), Box<dyn std::error::Error>> {
        use datafusion::arrow::array::{Float64Array, RecordBatch};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::parquet::arrow::ArrowWriter;

        // Parquet's bounds of `x` leave out NaN: 1 to 2, every one of them below 5. NaN orders
        // above every value, as in Spark, so `x < 5` keeps the other two rows only.
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("t.parquet");
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Float64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Float64Array::from(vec![1.0, f64::NAN, 2.0]))],
        )?;
        let mut writer = ArrowWriter::try_new(std::fs::File::create(&path)?, schema, None)?;
        writer.write(&batch)?;
        writer.close()?;

        for adaptive_row_filters in [false, true] {
            let session = create_session()?;
            {
                let state = session.state_ref();
                let mut state = state.write();
                let config = state.config_mut();
                config.set_extension(crate::formats::create_data_source_registry()?);
                config.options_mut().execution.parquet.adaptive_row_filters = adaptive_row_filters;
            }
            let resolver = PlanResolver::new(&session, Arc::new(PlanConfig::default()));
            let plan = from_ast_statement(parse_one_statement(&format!(
                "SELECT x FROM parquet.`{}` WHERE x < 5",
                path.display()
            ))?)?;
            let plan = resolver.resolve_named_plan(plan).await?.plan;
            let batches = session.execute_logical_plan(plan).await?.collect().await?;
            let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
            assert_eq!(rows, 2, "adaptive_row_filters = {adaptive_row_filters}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_parquet_scan_keeps_nan_that_a_filter_above_its_bounds_takes()
    -> Result<(), Box<dyn std::error::Error>> {
        use datafusion::arrow::array::{Float64Array, RecordBatch};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::parquet::arrow::ArrowWriter;

        // Parquet's bounds of `x` leave out NaN: 1 to 1. NaN orders above every value and equals
        // none, as in Spark, so each of these filters keeps the NaN row though the bounds hold no
        // value that passes it.
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("t.parquet");
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Float64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Float64Array::from(vec![1.0, f64::NAN, 1.0]))],
        )?;
        let mut writer = ArrowWriter::try_new(std::fs::File::create(&path)?, schema, None)?;
        writer.write(&batch)?;
        writer.close()?;

        let session = create_session()?;
        session
            .state_ref()
            .write()
            .config_mut()
            .set_extension(crate::formats::create_data_source_registry()?);
        let resolver = PlanResolver::new(&session, Arc::new(PlanConfig::default()));
        for filter in ["x > 5", "x >= 5", "x <> 1"] {
            let plan = from_ast_statement(parse_one_statement(&format!(
                "SELECT x FROM parquet.`{}` WHERE {filter}",
                path.display()
            ))?)?;
            let plan = resolver.resolve_named_plan(plan).await?.plan;
            let batches = session.execute_logical_plan(plan).await?.collect().await?;
            let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
            assert_eq!(rows, 1, "{filter}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_parquet_scan_skips_row_groups_that_count_no_nan()
    -> Result<(), Box<dyn std::error::Error>> {
        use datafusion::arrow::array::{Float64Array, RecordBatch};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::parquet::arrow::ArrowWriter;
        use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        use datafusion::physical_plan::metrics::MetricValue;
        use datafusion::physical_plan::{ExecutionPlan, collect};

        // Two row groups whose bounds of `x` are both below 5. The writer counts the NaN that
        // the bounds leave out: none in the first, which `x > 5` therefore skips, and one in
        // the second, whose NaN row the filter takes.
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("t.parquet");
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Float64, false)]));
        let mut writer =
            ArrowWriter::try_new(std::fs::File::create(&path)?, Arc::clone(&schema), None)?;
        for values in [vec![1.0, 2.0], vec![1.0, f64::NAN, 2.0]] {
            writer.write(&RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Float64Array::from(values))],
            )?)?;
            writer.flush()?;
        }
        writer.close()?;

        let metadata = ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&path)?)?
            .metadata()
            .clone();
        let nan_counts: Vec<_> = metadata
            .row_groups()
            .iter()
            .map(|row_group| {
                row_group
                    .column(0)
                    .statistics()
                    .and_then(|statistics| statistics.nan_count_opt())
            })
            .collect();
        assert_eq!(nan_counts, [Some(0), Some(1)]);

        fn row_groups(plan: &Arc<dyn ExecutionPlan>) -> (usize, usize) {
            let (mut pruned, mut matched) = (0, 0);
            for metric in plan.metrics().iter().flat_map(|metrics| metrics.iter()) {
                if let MetricValue::PruningMetrics {
                    name,
                    pruning_metrics,
                } = metric.value()
                    && name == "row_groups_pruned_statistics"
                {
                    pruned += pruning_metrics.pruned();
                    matched += pruning_metrics.matched();
                }
            }
            for child in plan.children() {
                let (child_pruned, child_matched) = row_groups(child);
                pruned += child_pruned;
                matched += child_matched;
            }
            (pruned, matched)
        }

        let session = create_session()?;
        session
            .state_ref()
            .write()
            .config_mut()
            .set_extension(crate::formats::create_data_source_registry()?);
        let resolver = PlanResolver::new(&session, Arc::new(PlanConfig::default()));
        for filter in ["x > 5", "x >= 5"] {
            let plan = from_ast_statement(parse_one_statement(&format!(
                "SELECT x FROM parquet.`{}` WHERE {filter}",
                path.display()
            ))?)?;
            let plan = resolver.resolve_named_plan(plan).await?.plan;
            let plan = session
                .execute_logical_plan(plan)
                .await?
                .create_physical_plan()
                .await?;
            let batches = collect(Arc::clone(&plan), session.task_ctx()).await?;
            let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
            assert_eq!(rows, 1, "{filter}");
            assert_eq!(row_groups(&plan), (1, 1), "{filter}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_in_list_matches_either_signed_zero() -> Result<(), Box<dyn std::error::Error>> {
        use datafusion::arrow::array::{Float32Array, Float64Array, RecordBatch};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::parquet::arrow::ArrowWriter;

        // 0.0 and -0.0 are equal in Spark. An IN list of more than one value used to hash them
        // apart, so `x IN (-0.0, 9.5)` dropped the rows holding 0.0 (and the reverse), while
        // `x = -0.0` kept them. Snowflake's FLOAT columns, read from Iceberg, are `float`.
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("t.parquet");
        let values = [1.5, 0.0, -0.0, 2.5];
        let schema = Arc::new(Schema::new(vec![
            Field::new("x", DataType::Float64, false),
            Field::new("y", DataType::Float32, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Float64Array::from(values.to_vec())),
                Arc::new(Float32Array::from(
                    values.iter().map(|v| *v as f32).collect::<Vec<_>>(),
                )),
            ],
        )?;
        let mut writer = ArrowWriter::try_new(std::fs::File::create(&path)?, schema, None)?;
        writer.write(&batch)?;
        writer.close()?;

        let session = create_session()?;
        session
            .state_ref()
            .write()
            .config_mut()
            .set_extension(crate::formats::create_data_source_registry()?);
        let resolver = PlanResolver::new(&session, Arc::new(PlanConfig::default()));
        // Past a few values the list is matched through a hash set.
        let long_list: String = (10..50).map(|v| format!(", {v}.5D")).collect();
        for (filter, expected) in [
            ("x IN (CAST('-0.0' AS DOUBLE), 9.5D)".to_string(), 2),
            ("x IN (0.0D, 9.5D)".to_string(), 2),
            ("x NOT IN (CAST('-0.0' AS DOUBLE), 9.5D)".to_string(), 2),
            (format!("x IN (CAST('-0.0' AS DOUBLE){long_list})"), 2),
            (format!("x NOT IN (0.0D{long_list})"), 2),
            ("-x IN (0.0D, 9.5D)".to_string(), 2),
            ("y IN (CAST('-0.0' AS DOUBLE), 9.5D)".to_string(), 2),
            (
                "y IN (CAST('-0.0' AS FLOAT), CAST(9.5 AS FLOAT))".to_string(),
                2,
            ),
            (format!("y IN (0.0D{long_list})"), 2),
        ] {
            let plan = from_ast_statement(parse_one_statement(&format!(
                "SELECT x FROM parquet.`{}` WHERE {filter}",
                path.display()
            ))?)?;
            let plan = resolver.resolve_named_plan(plan).await?.plan;
            let batches = session.execute_logical_plan(plan).await?.collect().await?;
            let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
            assert_eq!(rows, expected, "{filter}");
        }
        Ok(())
    }
}
