# lakeserve-function

Spark SQL functions as DataFusion UDFs. This crate holds the scalar, aggregate and window
functions that DataFusion and `datafusion-spark` lack or define differently from Spark: each is a
`ScalarUDFImpl`, `AggregateUDFImpl`, `WindowUDFImpl` or `HigherOrderUDFImpl`. It also holds
DataSketches-compatible sketches (HLL, theta, tuple, KLL, frequent items) and the aggregates that
compute Iceberg column statistics. It does not map names to functions. `lakeserve-plan` owns the
registry that turns a function name and its arguments into a DataFusion `Expr`, and that registry
uses DataFusion's and `datafusion-spark`'s functions directly where they match Spark.
`lakeserve-distributed` encodes these UDFs to send plans to workers.

## Layout

- `src/lib.rs`: the module list. `sketch` re-exports the sketch defaults that planning needs.
- `src/scalar/`: scalar functions, one file per function, grouped by Spark's categories: `array/`,
  `collection/`, `csv/`, `datetime/`, `geo/`, `json/`, `map/`, `math/`, `misc/`, `predicate/`,
  `string/`, `url/`, `variant/`, `vector/`, `xml/`. Higher-order functions (`transform`, `filter`,
  `aggregate`, ...) are in `array/` and `map/`.
- `src/scalar/*.rs` (top level): internal UDFs that the resolver and optimizer rules insert, never
  called by name: `MultiExpr`, `Explode`, `NormalizeFloatKeys`, `MixedNumeric`, `CorrelationCast`,
  casts such as `SparkNumericCast` and struct helpers such as `DropStructField`.
- `src/aggregate/`: aggregate functions, one file each. `iceberg_column_statistics.rs`,
  `iceberg_theta_sketch.rs`, `iceberg_frequent_items.rs` and `iceberg_value.rs` compute Iceberg
  statistics for `lakeserve-iceberg`. `utils.rs` has helpers shared by aggregates.
- `src/window/`: the two window functions that differ from DataFusion's: `SparkNtile` and
  `SparkFirstLastValue`.
- `src/hll_sketch.rs`, `theta_sketch.rs`, `tuple_sketch.rs`, `kll.rs`, `frequent_items.rs`: sketch
  formats, byte-compatible with the DataSketches Java library that Spark uses.
- `src/error.rs`: Spark error messages, such as `ARITHMETIC_OVERFLOW`.
- `src/functions_utils.rs`, `functions_nested_utils.rs`: helpers adapted from DataFusion for
  scalar and array arguments.
- `src/schema_inference.rs`: schema inference shared by `schema_of_json` and `schema_of_variant`.

## How a function name reaches its implementation

1. **Parse.** `lakeserve-sql-analyzer/src/expression.rs` turns `AtomExpr::Function` into a
   `spec::Expr::UnresolvedFunction` with its arguments, `DISTINCT`, `FILTER`, `WITHIN GROUP` and
   null treatment. With an `OVER` clause it wraps it in `spec::Expr::Window`. Operators and special
   syntax become functions too: `a + b` is `+`, `x LIKE p` is `like`, `EXTRACT(...)` is `extract`,
   `SUBSTRING(x FROM ...)` is `substring`. Spark Connect DataFrame calls arrive as the same spec
   type through `lakeserve-spark-connect/src/proto/expression.rs`.
2. **Resolve.** In `lakeserve-plan`, `PlanResolver::resolve_expression`
   (`resolver/expression/mod.rs`) sends functions to `resolve_expression_function`
   (`resolver/expression/function.rs`). It lowercases the name and looks it up in order:
   - functions registered with the `CatalogManager` (internal only);
   - `BUILT_IN_SCALAR_FUNCTIONS`, then `BUILT_IN_GENERATOR_FUNCTIONS` (`get_built_in_function`
     in `function/mod.rs`);
   - `BUILT_IN_AGGREGATE_FUNCTIONS` (`get_built_in_aggregate_function` in `function/aggregate.rs`);
   - otherwise `unknown_function_error`, which reports a name in `UNSUPPORTED_SPARK_FUNCTION_NAMES`
     as not supported.
   `resolve_expression_window` (`resolver/expression/window.rs`) resolves `OVER` calls through
   `get_built_in_window_function` (`function/window.rs`). An aggregate works with `OVER` only if
   it also has an entry in `list_built_in_window_functions`.
3. **Build.** Each registry entry is a closure that gets the resolved arguments and a
   `FunctionContextInput` (plan config, session, schema) and returns an `Expr`. Builders in
   `lakeserve-plan/src/function/common.rs` make them: `ScalarFunctionBuilder::udf` wraps a
   `ScalarUDFImpl` from this crate, `unary`/`binary`/`var_arg` wrap a function on `Expr`s, and
   `custom` gives full control, for example to pass the session time zone or ANSI mode to the
   UDF's constructor. `AggFunctionBuilder::default` and `WinFunctionBuilder::aggregate`/`window`
   wrap a UDAF or UDWF factory.
4. **Execute.** First `TypeCoercion` (`lakeserve-logical-optimizer/src/type_coercion.rs`), which
   replaces DataFusion's rule, casts the arguments to the UDF's `Signature`, calling its
   `coerce_types` for a user-defined signature. Then DataFusion calls the UDF's
   `invoke_with_args`, or the aggregate's accumulators.
5. **Distribute.** To run on workers, `RemoteExecutionCodec` in
   `lakeserve-distributed/src/proto/codec/functions.rs` encodes each UDF (`encode_udf`,
   `encode_udaf`, `encode_udwf`) and rebuilds it on the worker by name (`decode_udf`, ...).
   Workers only have DataFusion's default functions (`lakeserve/src/worker.rs`), so a UDF the
   codec does not know fails to decode, or decodes to a DataFusion function of the same name.

`SHOW FUNCTIONS` and `DESCRIBE FUNCTION` read Spark's metadata from YAML in
`lakeserve-plan/data/functions/`, which `lakeserve-plan/build.rs` compiles. Only entries with
`scope: "sql_builtin"` are listed.

## Adding a function

1. **Check upstream first.** If DataFusion or `datafusion-spark` already matches Spark, register
   that function in step 3 and skip step 2.
2. **Implement it here.** Add a file in the category directory, such as
   `src/scalar/string/my_func.rs`, and declare it in that directory's `mod.rs`. Implement
   `ScalarUDFImpl` (or `AggregateUDFImpl` in `src/aggregate/`) with a `new()` constructor, a
   `Signature`, `return_type` or `return_field_from_args`, and `invoke_with_args`. Handle scalar
   and array arguments, NULLs and each string type (`Utf8`, `LargeUtf8`, `Utf8View`). Put
   settings such as time zone or ANSI mode in the struct, not in globals. Use `src/error.rs` for
   Spark's error messages. Add unit tests in a `#[cfg(test)]` module in the same file.
3. **Register the name.** Add `("my_func", F::udf(MyFunc::new()))` to the category file in
   `lakeserve-plan/src/function/scalar/` (for example `string.rs`), or to
   `list_built_in_aggregate_functions` in `function/aggregate.rs`. For an aggregate that Spark
   allows with `OVER`, also add it to `list_built_in_window_functions` in `function/window.rs`. A
   generator goes in `function/generator.rs`, a lambda function also in `is_higher_order_function`
   (`function/scalar/lambda.rs`).
4. **Teach the codec.** In `lakeserve-distributed/src/proto/codec/functions.rs`, add the type to
   the `is::<...>()` list in `encode_udf` (or `encode_udaf`) and a name arm in `decode_udf` (or
   `decode_udaf`), keyed by the UDF's `name()`. A UDF with fields needs its own message in
   `lakeserve-distributed/proto/lakeserve/plan/physical.proto` and a `UdfKind` variant. Add a
   round trip test to `src/proto/codec/tests.rs` (`round_trip_udf`, `round_trip_udaf`).
5. **Add metadata.** Add the entry to the matching YAML in `lakeserve-plan/data/functions/`, kept
   sorted by name. Use Spark's text for a Spark function. Use `scope: "lakeserve_extension"` for
   one Spark lacks.
6. **Test end to end.** Add the query, Spark's result rows and Spark's schema to the category's
   file in `lakeserve-spark-connect/tests/gold_data/function/`, then rewrite the file's outputs
   (below). For more cases, add a test in the registry file that calls `execute_sql` or
   `execute_sql_error` from `lakeserve-plan/src/testing.rs`, with ANSI mode on and off where it
   matters.
7. **Document it.** List the name in [docs/sql-functions.md](../../docs/sql-functions.md), update
   the section's count and the total, and add a note for any difference from Spark.

## Tests

- Unit tests sit next to the code, in `#[cfg(test)]` modules (`spark_to_csv/tests.rs` is the one
  separate file). There is no `tests/` directory. Run them with
  `cargo test -p lakeserve-function`.
- Resolution and SQL results: `cargo test -p lakeserve-plan`, using `lakeserve-plan/src/testing.rs`.
- Gold data: `test_sql_function` in `lakeserve-spark-connect/src/proto/function.rs` runs every
  example in `lakeserve-spark-connect/tests/gold_data/function/*.json` and compares its rows,
  printed as Spark prints them, and its column names and types with Spark's. Each example's
  `output` records `ok`, the error, or how the result differs from Spark's, so a fix or a
  regression changes the file. Rewrite the outputs with
  `LAKESERVE_UPDATE_GOLD_DATA=1 cargo test -p lakeserve-spark-connect test_sql_function` and
  review the diff.
- Codec: `cargo test -p lakeserve-distributed` runs the round trips in
  `src/proto/codec/tests.rs`.

## Links

- [Built-in functions](../../docs/sql-functions.md): every function, its status and its
  differences from Spark.
- [SQL settings](../../docs/sql-settings.md): settings that change function results, such as
  `spark.sql.ansi.enabled` and `spark.lakeserve.sql.exactSparkCompatibility`.
- [Architecture](../../docs/architecture.md): where this crate sits in a query.
