# lakeserve-plan

This crate turns a spec plan (`lakeserve_common::spec::Plan`, a `Query` or a `Command`) into a
DataFusion `LogicalPlan`, then into an `ExecutionPlan`. It resolves names, functions and types
against the session's catalogs, and it holds the tables that map Spark's function names to
DataFusion expressions. It does not parse SQL or protobuf: `lakeserve-sql-analyzer` and
`lakeserve-spark-connect/src/proto` build the spec plans. The UDFs themselves live in
`lakeserve-function` and `datafusion-spark`. Extension nodes that DataFusion lacks are in
`lakeserve-logical-plan`, and `lakeserve-session/src/planner.rs` plans them physically. Optimizer
rules are in `lakeserve-logical-optimizer` and `lakeserve-physical-optimizer`.

## Layout

Read in this order:

- `src/lib.rs`: entry points. `resolve_and_execute_plan_replannable`, `resolve_and_execute_plan`
  and `resolve_and_describe_plan` all go through `resolve_plan`.
- `src/config.rs`: `PlanConfig`, the session settings that resolution reads (time zone, ANSI mode,
  store assignment policy, case sensitivity).
- `src/resolver/mod.rs`: `PlanResolver`, a session context and a `PlanConfig`. Its methods are
  spread over the submodules as `impl PlanResolver<'_>` blocks.
- `src/resolver/plan.rs`: `resolve_named_plan`, which dispatches on `Query` or `Command` and
  returns a `NamedPlan`.
- `src/resolver/state.rs`: `PlanResolverState`, the mutable state of one resolution: opaque field
  IDs (`#0`, `#1`, ...) and their user-facing names, hidden fields, CTEs, outer query schemas,
  aggregate state.
- `src/resolver/query/`: one file per `spec::QueryNode` kind. `mod.rs` has the dispatch in
  `resolve_query_plan_with_hidden_fields`. `lookahead.rs` fetches catalog entries of all named
  tables in parallel before a read-only query resolves.
- `src/resolver/expression/`: one file per `spec::Expr` kind, dispatched in
  `resolve_named_expression` in `mod.rs`. `function.rs` resolves function calls.
- `src/resolver/command/`: one file per command family (writes, `DELETE`/`UPDATE`/`MERGE`,
  `CALL`, `EXPLAIN`, `catalog/` for DDL). `mod.rs` has the dispatch in `resolve_command_plan`.
- `src/resolver/tree/`: `PlanRewriter`s that pull expressions out of a projection into plan
  nodes: generators (`explode.rs`), `monotonically_increasing_id`, `spark_partition_id`,
  `EXISTS` and window expressions.
- `src/function/`: the built-in function registry (see below). `common.rs` has the builder
  helpers, `metadata.rs` the generated metadata.
- `data/functions/`: YAML metadata per function, which `build.rs` turns into
  `BUILT_IN_FUNCTION_METADATA` for `SHOW FUNCTIONS` and `DESCRIBE FUNCTION`.
- `src/catalog.rs`: `CatalogCommandNode`, the logical node for catalog commands.
- `src/procedure.rs`: `LakeProcedureNode`, the logical node around a lake procedure call.
- `src/explain.rs`, `src/formatter.rs`: `EXPLAIN` output and `SparkPlanFormatter`, which prints
  types and plans as Spark does.
- `src/kept/`: the optimized logical plans that a server keeps for queries that come again.
- `src/distinct_counts.rs`, `src/window_join.rs`: replanning when a plan would not fit in memory.
- `src/streaming/`: a streaming rewrite that no public API reaches yet.

## How it works

### From spec plan to physical plan

`resolve_plan` in `lib.rs`:

1. `PlanResolver::resolve_named_plan` builds the initial logical plan. For a query it marks the
   state read-only, sets the session's max staleness, runs `look_up_tables_ahead`, then
   `resolve_query_plan`. Every output field gets an opaque ID registered in
   `PlanResolverState`, so that duplicate names and DataFrame `plan_id` references stay
   unambiguous. `NamedPlan::fields` keeps the user-facing names.
2. `execute_logical_plan` hands the plan to DataFusion's `SessionContext`.
3. The session state goes through `planning_state` and `SessionState::optimize`.
4. `planning` picks a `PlanMode` from the session's `CardinalityHistory`, or from
   `lakeserve.optimizer.history_plan` when the session pins it.
5. `physical_plan` calls `sized_plan`. It plans once, then may plan again: with distinct counts
   split by `distinct_counts::serial_counts`, or with `target_partitions = 1` when
   `window_join::use_one_partition` says so.
6. `rename_physical_plan` puts the user-facing field names back on the output.

`plan_executor.rs` in `lakeserve-spark-connect` and `resolve_and_execute_plan_replannable` go
through `statement_plan` and `plan_statement`, which take the result of steps 1 to 3 from the
server's `KeptPlans` when equal queries ran twice before (`src/kept/`). `kept/allowed.rs` names the
queries it may be kept of, `kept::Key` what it depends on, and `resolver/inputs.rs` records the
reads of files that a later run checks. A new spec node or expression must be allowed or refused
there.

`resolve_and_execute_plan_replannable` also returns a `Replan` closure. The job runner calls it
to plan the same final logical plan again, for example after a run ran out of memory.

### Resolving a function call

`resolve_expression_function` in `resolver/expression/function.rs` lowercases the name, resolves
the arguments, then looks the name up in this order:

1. A function registered with the `CatalogManager` (internal callers only).
2. `get_built_in_function`: `BUILT_IN_SCALAR_FUNCTIONS`, then `BUILT_IN_GENERATOR_FUNCTIONS`.
3. `get_built_in_aggregate_function` in `function/aggregate.rs`.
4. An aggregate function that the server registered in the session
   (`Server::with_aggregate_function`).
5. Otherwise `unknown_function_error`. Names in `UNSUPPORTED_SPARK_FUNCTION_NAMES` fail as
   "not supported".

Window functions go through `get_built_in_window_function` from
`resolver/expression/window.rs`. Each table entry is a closure (`ScalarFunction`, `AggFunction`,
`WinFunction`) from the arguments and a `FunctionContextInput` to a DataFusion `Expr`, so one
Spark name can choose a UDF by argument type or config, or expand into other expressions.

### Commands

Most catalog commands become a `CatalogCommandNode` through `resolve_catalog_command`.
`lakeserve-session/src/planner.rs` turns it into a physical plan. Writes, row-level commands and
`CALL` build their own logical plans in `resolver/command/`. `CALL` (`procedure.rs`) asks each lake source in the
`DataSourceRegistry` for a `LakeProcedureProvider` that resolves the name, and wraps the planned
call in `LakeProcedureNode`. The procedures themselves belong to the lake source's crate
(`lakeserve-iceberg`).

## Adding a built-in function

1. Implement the UDF in `lakeserve-function` unless DataFusion or `datafusion-spark` has one.
2. Register the Spark name in the group's `list_built_in_*_functions` in
   `src/function/scalar/<group>.rs`. Use a `ScalarFunctionBuilder` helper (`udf`, `unary`,
   `binary`, `var_arg`, `custom`). Aggregates go in `list_built_in_aggregate_functions` in
   `function/aggregate.rs`, window functions in `list_built_in_window_functions` in
   `function/window.rs`, generators in `function/generator.rs`.
3. Add an entry to `data/functions/<kind>/<group>.yaml` with `scope: "sql_builtin"`, `group`,
   `source`, `signatures`, `usage` and Spark's `examples`. Without a `sql_builtin` entry the
   function works but `SHOW FUNCTIONS` leaves it out. `build.rs` fails the build if a file is not
   sorted by name, a name is not lowercase or appears in two files.
4. Add example queries, with Spark's results and schemas, to
   `crates/lakeserve-spark-connect/tests/gold_data/function/<group>.json`.
5. If the UDF says it is immutable, add it to
   `crates/lakeserve-session/src/tests/reviewed_functions.txt` after the checks that
   `functions.rs` describes. Result reuse trusts that flag.
6. Add unit tests next to the registration for Spark-specific argument handling. Update the
   counts and tables in `docs/sql-functions.md`.

A new spec node is the other common change: add the variant in
`lakeserve-common/src/spec/plan.rs`, produce it in `lakeserve-sql-analyzer` or
`lakeserve-spark-connect/src/proto/plan.rs`, then add a file under `resolver/query/` or
`resolver/command/` and a match arm in the dispatch in its `mod.rs`.

## Tests

- Unit tests sit in `#[cfg(test)]` modules next to the code. There is no `tests/` directory.
  `src/testing.rs` gives them `create_session` (a memory catalog), `resolve_sql`, `execute_sql`
  and `execute_sql_error` to run SQL through the resolver.
- `cargo test -p lakeserve-plan` runs them.
- End to end coverage of resolution is in other crates:
  `cargo test -p lakeserve-spark-connect` runs the gold-data tests in
  `crates/lakeserve-spark-connect/tests/gold_data/` (`function/`, `expression/`, `plan/`), and
  `cargo test -p lakeserve-session` runs `src/tests/`, including `functions.rs`.
- Set `LAKESERVE_UPDATE_GOLD_DATA=1` to rewrite the gold files. The function gold test compares
  each example's rows, column names and types with Spark's, and records any difference.

## Links

- [SQL reference](../../docs/sql-reference.md): statements, queries and `EXPLAIN` modes.
- [SQL functions](../../docs/sql-functions.md): the built-in functions and their status.
- [Spark Connect compatibility](../../docs/spark-connect.md): the relations and commands that
  resolve here.
- [Architecture](../../docs/architecture.md): where this crate sits in a query.
