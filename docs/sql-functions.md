# Built-in functions

Lakeserve implements Spark SQL's built-in functions with Spark's names and semantics, in SQL and
the DataFrame API. ANSI mode follows `spark.sql.ansi.enabled` (default `true`), as in Spark. Notes
mark deliberate differences from Spark.

Functions with a note are in the section's table instead of its list. A section's
[Status](README.md#status) applies to the functions listed in it. Lakeserve registers 575
function names.

`SHOW FUNCTIONS` and `DESCRIBE FUNCTION` cover functions with Spark metadata. Notes name the
exceptions. A Not implemented function is not registered: function listings leave it out, and
calling it fails as not supported.

| Category | Names | Status |
|---|---|---|
| [Aggregate functions](#aggregate-functions) | 65 | Stable |
| [Window functions](#window-functions) | 9 | Stable |
| [Array functions](#array-functions) | 26 | Stable |
| [Collection functions](#collection-functions) | 9 | Stable |
| [Higher-order functions](#higher-order-functions) | 12 | Stable |
| [Map functions](#map-functions) | 9 | Stable |
| [Struct functions](#struct-functions) | 2 | Stable |
| [String functions](#string-functions) | 77 | Stable, Experimental |
| [Date and timestamp functions](#date-and-timestamp-functions) | 88 | Stable |
| [Mathematical functions](#mathematical-functions) | 69 | Stable |
| [Conditional functions](#conditional-functions) | 12 | Stable |
| [Bitwise functions](#bitwise-functions) | 14 | Stable |
| [Conversion functions](#conversion-functions) | 14 | Stable |
| [Hash functions](#hash-functions) | 7 | Stable |
| [JSON functions](#json-functions) | 7 | Stable |
| [CSV functions](#csv-functions) | 3 | Stable |
| [XML functions](#xml-functions) | 12 | Stable |
| [URL functions](#url-functions) | 5 | Stable |
| [Variant functions](#variant-functions) | 11 | Stable |
| [Sketch functions](#sketch-functions) | 61 | Stable, Experimental |
| [Geospatial functions](#geospatial-functions) | 3 | Experimental |
| [Vector functions](#vector-functions) | 7 | Stable |
| [Generator and table-valued functions](#generator-and-table-valued-functions) | 8 | Stable |
| [Predicate functions and operators](#predicate-functions-and-operators) | 23 | Stable |
| [Miscellaneous functions](#miscellaneous-functions) | 23 | Stable |

## Aggregate functions

`any`, `any_value`, `array_agg`, `avg`, `bit_and`, `bit_or`, `bit_xor`, `bitmap_and_agg`,
`bitmap_construct_agg`, `bitmap_or_agg`, `bool_and`, `bool_or`, `collect_list`, `collect_set`,
`corr`, `count`, `count_if`, `covar_pop`, `covar_samp`, `every`, `first`, `first_value`, `grouping`,
`grouping_id`, `histogram_numeric`, `kurtosis`, `last`, `last_value`, `listagg`, `max`, `max_by`,
`mean`, `median`, `min`, `min_by`, `percentile`, `regr_avgx`, `regr_avgy`, `regr_count`,
`regr_intercept`, `regr_r2`, `regr_slope`, `regr_sxx`, `regr_sxy`, `regr_syy`, `skewness`, `some`,
`std`, `stddev`, `stddev_pop`, `stddev_samp`, `string_agg`, `sum`, `try_avg`, `try_sum`, `var_pop`,
`var_samp`, `variance`

| Function | Status | Notes |
|---|---|---|
| `measure` | Not implemented | Spark's metric view measures. |
| `approx_count_distinct` | Stable | The estimate has a relative error of 0.8%, whatever error above that the second argument allows. With a lower one the count is exact. |
| `approx_percentile`, `percentile_approx` | Stable | Matches Spark exactly for groups of up to `1 / (2 * relative error)` values. Larger groups use a t-digest: within the same error, but not always Spark's values. [`spark.lakeserve.sql.exactSparkCompatibility`](sql-settings.md) selects Spark's algorithm. |
| `percentile_cont`, `percentile_disc` | Stable | Not as window functions (with `OVER`). `percentile_cont` rejects interval input. |
| `mode` | Stable | Year-month interval input is rejected. Without `deterministic`, a tie returns the value Spark returns when it reads the rows as one partition. |
| `product` | Stable | Spark has it only in its DataFrame API. `SHOW FUNCTIONS` does not list it. |

## Window functions

`cume_dist`, `dense_rank`, `lag`, `lead`, `nth_value`, `ntile`, `percent_rank`, `rank`, `row_number`

Use these ranking and offset functions with `OVER`, and every aggregate function except:

- `approx_top_k`, `approx_top_k_accumulate` and `approx_top_k_combine`
- the `kll_sketch_agg_*`, `kll_merge_agg_*`, `tuple_sketch_agg_*`, `tuple_union_agg_*` and
  `tuple_intersection_agg_*` families
- `schema_of_variant_agg`, `grouping`, `grouping_id`, `percentile_cont` and `percentile_disc`

As in Spark, these are analysis errors with `OVER`:

- `grouping`, `grouping_id` and scalar functions (`UNSUPPORTED_EXPR_FOR_WINDOW`)
- `DISTINCT` (`DISTINCT_WINDOW_FUNCTION_UNSUPPORTED` for an aggregate function,
  `INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX` for a ranking or offset function)
- `FILTER (WHERE ...)`

## Array functions

`array`, `array_append`, `array_compact`, `array_contains`, `array_distinct`, `array_except`,
`array_insert`, `array_intersect`, `array_join`, `array_max`, `array_min`, `array_position`,
`array_prepend`, `array_remove`, `array_repeat`, `array_size`, `array_union`, `arrays_overlap`,
`arrays_zip`, `flatten`, `get`, `sequence`, `shuffle`, `slice`, `sort_array`

| Function | Status | Notes |
|---|---|---|
| `array_contains_all` | Stable | Lakeserve extension: whether an array contains every element of another. |

`a[i]` and `get(a, i)` count from 0, `element_at(a, i)` and `try_element_at(a, i)` from 1, or from the
end if `i` is negative. Beyond the array, `a[i]` and `element_at` fail with ANSI mode, and the others
give NULL.

## Collection functions

`cardinality`, `concat`, `element_at`, `size`, `try_element_at`, `||`

| Function | Status | Notes |
|---|---|---|
| `reverse` | Stable | A `BINARY` argument is rejected. |
| `array_concat` | Stable | Lakeserve extension: another name for `concat`. |
| `deep_size` | Stable | Lakeserve extension: the element count of a map, or of an array including nested arrays' elements. |

## Higher-order functions

Functions that take SQL lambda arguments, such as `transform(xs, x -> x + 1)`.

`aggregate`, `array_sort`, `exists`, `filter`, `forall`, `map_filter`, `map_zip_with`, `reduce`,
`transform`, `transform_keys`, `transform_values`, `zip_with`

## Map functions

`map`, `map_concat`, `map_contains_key`, `map_entries`, `map_from_arrays`, `map_from_entries`,
`map_keys`, `map_values`, `str_to_map`

## Struct functions

`named_struct`, `struct`

## String functions

The experimental `has_token`, `has_token_prefix` and `has_phrase` predicates
also work with [text indexes](iceberg.md#text-indexes) disabled. They are
absent from Spark's `SHOW FUNCTIONS` and `DESCRIBE FUNCTION` listings.

`ascii`, `base64`, `bit_length`, `btrim`, `char`, `char_length`, `character_length`, `chr`,
`concat_ws`, `contains`, `decode`, `elt`, `encode`, `endswith`, `find_in_set`, `format_number`,
`format_string`, `initcap`, `instr`, `is_valid_utf8`, `lcase`, `left`, `len`, `length`,
`levenshtein`, `locate`, `lower`, `lpad`, `ltrim`, `luhn_check`, `make_valid_utf8`, `mask`,
`octet_length`, `overlay`, `position`, `printf`, `quote`, `regexp_count`, `regexp_extract`,
`regexp_extract_all`, `regexp_instr`, `regexp_replace`, `regexp_substr`, `repeat`, `replace`,
`right`, `rpad`, `rtrim`, `sentences`, `soundex`, `space`, `split`, `split_part`, `startswith`,
`substr`, `substring`, `substring_index`, `to_binary`, `to_char`, `to_number`, `to_varchar`,
`translate`, `trim`, `try_to_binary`, `try_to_number`, `try_validate_utf8`, `ucase`, `unbase64`,
`upper`, `validate_utf8`

| Function | Status | Notes |
|---|---|---|
| `collate`, `collation` | Stable | Only `UTF8_BINARY`. Others are rejected. |
| `has_phrase` | Experimental | Lakeserve extension. `has_phrase(text, phrase)` matches adjacent, case-sensitive Unicode alphanumeric tokens in order. `has_phrase('paid-in-full', 'paid in')` is true and `has_phrase('paid-in-full', 'paid full')` is false. A null argument returns null. A phrase without words returns false. A literal phrase can use a [text index](iceberg.md#text-indexes). |
| `has_token` | Experimental | Lakeserve extension. `has_token(text, token)` checks for a case-sensitive whole token. A token is a run of Unicode alphanumeric characters. For example, `has_token('paid-in-full', 'paid')` is true and `has_token('unpaid', 'paid')` is false. A null argument returns null. Empty or multi-token needles return false. A literal token can use a [text index](iceberg.md#text-indexes). |
| `has_token_prefix` | Experimental | Lakeserve extension. `has_token_prefix(text, prefix)` checks whether any Unicode alphanumeric token starts with the case-sensitive prefix. For example, `has_token_prefix('request-timeout', 'time')` is true and `has_token_prefix('uptime', 'time')` is false. A null argument returns null. Empty prefixes or prefixes containing separators return false. A literal prefix can use a [text index](iceberg.md#text-indexes). |
| `randstr` | Stable | A seed works differently from Spark; see [seeded random functions](#seeded-random-functions). A negative length is an error, and so is one whose strings for a batch of rows exceed 2^31 - 1 bytes. |
| `strpos` | Stable | Lakeserve extension: the 1-based position of a substring, or 0. |

## Date and timestamp functions

`add_months`, `convert_timezone`, `curdate`, `current_date`, `current_time`, `current_timestamp`,
`current_timezone`, `date_add`, `date_diff`, `date_format`, `date_from_unix_date`, `date_part`,
`date_sub`, `date_trunc`, `dateadd`, `datediff`, `datepart`, `day`, `dayname`, `dayofmonth`,
`dayofweek`, `dayofyear`, `extract`, `from_unixtime`, `from_utc_timestamp`, `hour`, `last_day`,
`localtimestamp`, `make_date`, `make_dt_interval`, `make_interval`, `make_time`, `make_timestamp`,
`make_timestamp_ltz`, `make_timestamp_ntz`, `make_ym_interval`, `minute`, `month`, `monthname`,
`months_between`, `next_day`, `now`, `quarter`, `second`, `session_window`, `time_bucket`, `time_diff`,
`time_from_micros`, `time_from_millis`, `time_from_seconds`, `time_to_micros`, `time_to_millis`,
`time_to_seconds`, `time_trunc`, `timestamp_micros`, `timestamp_millis`, `timestamp_seconds`,
`to_date`, `to_time`, `to_timestamp`, `to_timestamp_ltz`, `to_timestamp_ntz`, `to_unix_timestamp`,
`to_utc_timestamp`, `trunc`, `try_make_interval`, `try_make_timestamp`, `try_make_timestamp_ltz`,
`try_make_timestamp_ntz`, `try_to_time`, `try_to_timestamp`, `unix_date`, `unix_micros`,
`unix_millis`, `unix_seconds`, `unix_timestamp`, `weekday`, `weekofyear`, `window`, `window_time`,
`year`

| Function | Status | Notes |
|---|---|---|
| `add_days`, `add_years` | Stable | Lakeserve extensions: a date plus a number of days or years. |
| `timestampadd`, `timestampdiff` | Stable | `SHOW FUNCTIONS` does not list them. |
| `timestamp_add`, `timestamp_diff` | Stable | Spark has them only in PySpark. Same as `timestampadd` and `timestampdiff`. `SHOW FUNCTIONS` does not list them. |
| `years` | Stable | Spark's partition transform, here also a function of a date. `SHOW FUNCTIONS` does not list it. |
| `try_to_date` | Stable | `SHOW FUNCTIONS` and `DESCRIBE FUNCTION` do not list it. |

## Mathematical functions

`%`, `*`, `+`, `-`, `/`, `abs`, `acos`, `acosh`, `asin`, `asinh`, `atan`, `atan2`, `atanh`, `bin`,
`bround`, `cbrt`, `ceil`, `ceiling`, `conv`, `cos`, `cosh`, `cot`, `csc`, `degrees`, `div`, `e`,
`exp`, `expm1`, `factorial`, `floor`, `greatest`, `hex`, `hypot`, `least`, `ln`, `log`, `log10`,
`log1p`, `log2`, `mod`, `negative`, `pi`, `pmod`, `positive`, `pow`, `power`, `radians`, `rint`,
`round`, `sec`, `sign`, `signum`, `sin`, `sinh`, `sqrt`, `tan`, `tanh`, `try_add`, `try_divide`,
`try_mod`, `try_multiply`, `try_subtract`, `unhex`, `width_bucket`

| Function | Status | Notes |
|---|---|---|
| `rand`, `randn`, `random`, `uniform` | Stable | A seed works differently from Spark; see [seeded random functions](#seeded-random-functions). |
| `random_poisson` | Stable | Lakeserve extension: values from a Poisson distribution, with an optional seed (see [seeded random functions](#seeded-random-functions)). |

## Conditional functions

`between`, `case`, `coalesce`, `if`, `ifnull`, `nanvl`, `nullif`, `nullifzero`, `nvl`, `nvl2`,
`when`, `zeroifnull`

## Bitwise functions

`&`, `<<`, `>>`, `>>>`, `^`, `bit_count`, `bit_get`, `getbit`, `shiftleft`, `shiftright`,
`shiftrightunsigned`, `|`, `~`

| Function | Status | Notes |
|---|---|---|
| `bitwise_not` | Stable | Lakeserve extension: the same as `~`. |

## Conversion functions

`bigint`, `binary`, `boolean`, `date`, `decimal`, `double`, `float`, `int`, `smallint`, `string`,
`time`, `timestamp`, `tinyint`

| Function | Status | Notes |
|---|---|---|
| `cast` | Not implemented | As a named function. `CAST(expr AS type)` works, and `SHOW FUNCTIONS` lists `cast`, as in Spark. |

## Hash functions

`crc32`, `hash`, `md5`, `sha`, `sha1`, `sha2`, `xxhash64`

## JSON functions

`from_json`, `get_json_object`, `json_array_length`, `json_object_keys`, `json_tuple`,
`schema_of_json`, `to_json`

## CSV functions

`from_csv`, `schema_of_csv`, `to_csv`

## XML functions

`from_xml`, `schema_of_xml`, `to_xml`, `xpath`, `xpath_boolean`, `xpath_double`, `xpath_float`,
`xpath_int`, `xpath_long`, `xpath_number`, `xpath_short`, `xpath_string`

## URL functions

`parse_url`, `try_parse_url`, `try_url_decode`, `url_decode`, `url_encode`

## Variant functions

`is_variant_null`, `parse_json`, `schema_of_variant`, `schema_of_variant_agg`, `to_variant_object`,
`try_parse_json`, `try_variant_get`, `variant_explode`, `variant_explode_outer`, `variant_get`

| Function | Status | Notes |
|---|---|---|
| `is_valid_variant` | Not implemented |  |
| `variant_to_json` | Stable | Lakeserve extension: a variant as a JSON string. |

## Sketch functions

HyperLogLog (`hll_*`), theta (`theta_*`) and count-min (`count_min_sketch`) sketches are Stable.
Tuple sketches (`tuple_*`) are Experimental.

`hll_sketch_agg`, `hll_sketch_estimate`, `hll_union`, `hll_union_agg`, `theta_difference`,
`theta_intersection`, `theta_intersection_agg`, `theta_sketch_agg`, `theta_sketch_estimate`,
`theta_union`, `theta_union_agg`, `tuple_difference_double`, `tuple_difference_integer`,
`tuple_difference_theta_double`, `tuple_difference_theta_integer`, `tuple_intersection_agg_double`,
`tuple_intersection_agg_integer`, `tuple_intersection_double`, `tuple_intersection_integer`,
`tuple_intersection_theta_double`, `tuple_intersection_theta_integer`, `tuple_sketch_agg_double`,
`tuple_sketch_agg_integer`, `tuple_sketch_estimate_double`, `tuple_sketch_estimate_integer`,
`tuple_sketch_summary_double`, `tuple_sketch_summary_integer`, `tuple_sketch_theta_double`,
`tuple_sketch_theta_integer`, `tuple_union_agg_double`, `tuple_union_agg_integer`,
`tuple_union_double`, `tuple_union_integer`, `tuple_union_theta_double`, `tuple_union_theta_integer`

| Function | Status | Notes |
|---|---|---|
| `approx_top_k`, `approx_top_k_accumulate`, `approx_top_k_combine`, `approx_top_k_estimate` | Experimental | `SHOW FUNCTIONS` and `DESCRIBE FUNCTION` do not list them. The aggregates are not window functions. `approx_top_k_combine` and `approx_top_k_estimate` take the state `approx_top_k_accumulate` returns, and reject sketches beyond Spark's 1,000,000 tracked items. |
| `kll_merge_agg_bigint`, `kll_merge_agg_double`, `kll_merge_agg_float` | Experimental | Not window functions. |
| `count_min_sketch` | Stable | The sketch (`ceil(-ln(1 - confidence) / ln 2)` rows of `ceil(2 / eps)` 8-byte counts) must fit in one BINARY value of 2^31 - 1 bytes. Values of `eps` and `confidence` that need more are an error. |
| `kll_sketch_agg_bigint`, `kll_sketch_agg_double`, `kll_sketch_agg_float`, `kll_sketch_get_n_bigint`, `kll_sketch_get_n_double`, `kll_sketch_get_n_float`, `kll_sketch_get_quantile_bigint`, `kll_sketch_get_quantile_double`, `kll_sketch_get_quantile_float`, `kll_sketch_get_rank_bigint`, `kll_sketch_get_rank_double`, `kll_sketch_get_rank_float`, `kll_sketch_merge_bigint`, `kll_sketch_merge_double`, `kll_sketch_merge_float`, `kll_sketch_to_string_bigint`, `kll_sketch_to_string_double`, `kll_sketch_to_string_float` | Experimental | `SHOW FUNCTIONS` and `DESCRIBE FUNCTION` do not list them. The aggregates are not window functions. |

## Geospatial functions

Geometry and geography values are WKB with an SRID.

`st_geogfromwkb`

| Function | Status | Notes |
|---|---|---|
| `st_setsrid`, `st_srid` | Not implemented |  |
| `st_asbinary` | Experimental | The endianness argument is rejected. |
| `st_geomfromwkb` | Experimental | The SRID argument is rejected. |

## Vector functions

`vector_avg`, `vector_cosine_similarity`, `vector_inner_product`, `vector_l2_distance`,
`vector_norm`, `vector_normalize`, `vector_sum`

## Generator and table-valued functions

Generator functions return rows. Use them in `SELECT`, in `LATERAL VIEW`, or in `FROM`. `range`
and `sql_keywords` work only in `FROM`.

`explode`, `explode_outer`, `inline`, `inline_outer`, `posexplode`, `posexplode_outer`, `range`,
`sql_keywords`, `stack`

## Predicate functions and operators

As in Spark, comparison and logical operators are listed as functions.

`!`, `!=`, `<`, `<=`, `<=>`, `<>`, `=`, `==`, `>`, `>=`, `and`, `equal_null`, `ilike`, `in`,
`isnan`, `isnotnull`, `isnull`, `like`, `not`, `or`, `regexp`, `regexp_like`, `rlike`

## Miscellaneous functions

`aes_decrypt`, `aes_encrypt`, `assert_true`, `bitmap_bit_position`, `bitmap_bucket_number`,
`bitmap_count`, `current_catalog`, `current_database`, `current_schema`, `current_user`,
`input_file_block_length`, `input_file_block_start`, `input_file_name`,
`monotonically_increasing_id`, `raise_error`, `session_user`, `spark_partition_id`,
`try_aes_decrypt`, `typeof`, `user`, `uuid`

| Function | Status | Notes |
|---|---|---|
| `current_path`, `java_method`, `reflect`, `try_reflect` | Not implemented | Spark's SQL path, and calls of JVM methods. |
| `from_avro`, `to_avro`, `schema_of_avro`, `from_protobuf`, `to_protobuf` | Not implemented | [Avro files](sql-data-sources.md#avro) can be read and written. |
| `try_aes_encrypt` | Stable | Lakeserve extension: `aes_encrypt` that returns NULL instead of failing. |
| `version` | Stable | Returns the Lakeserve version. |

## Seeded random functions

With a seed, `rand`, `randn`, `random`, `uniform`, `randstr` and `random_poisson` restart from
the seed at every batch of rows, in every partition. The first batch of the first partition
matches Spark (`random_poisson` is not in Spark). Later batches and other partitions repeat those
values. Spark instead adds the partition index to the seed and continues through the partition.
Without a seed, each batch draws a new random seed.

## User-defined functions

`CREATE FUNCTION` makes a function whose body is SQL. The catalog keeps it, as it does a view, and
`CREATE TEMPORARY FUNCTION` makes one for the session:

```sql
CREATE FUNCTION net(price DECIMAL(10, 2), rate DOUBLE DEFAULT 0.19)
  RETURNS DECIMAL(10, 2) RETURN price / (1 + rate);
CREATE TEMPORARY FUNCTION last_order(customer INT)
  RETURNS DATE RETURN SELECT max(ordered) FROM orders WHERE customer_id = customer;
CREATE TEMPORARY FUNCTION orders_of(customer INT)
  RETURNS TABLE (id INT, ordered DATE)
  RETURN SELECT id, ordered FROM orders WHERE customer_id = customer;

SELECT net(amount), sales.net(amount, 0.07), last_order(customer_id) FROM orders;
SELECT * FROM orders_of(customer => 7);
```

- A call is replaced by the body of the function, so that it costs what the same SQL written out
  costs: filters on tables that it reads still skip files.
- Arguments go by position or by name, and are cast to the types of the parameters.
- A name in the body is a column first and then a parameter. `last_order.customer` is always the
  parameter. The body sees no CTEs or other names of the statement that calls it.
- The body is resolved for each call, and reads what its tables have then. A call of a function
  that was dropped since fails.
- A name without a database is first that of a built-in function or one of the session, and then that
  of one in the current database. `database.name` and `catalog.database.name` are those of a catalog.
- A function of a catalog means the same in every session: the names of tables and functions in its
  body are of the database that was the current one when it was created, and it keeps the settings of
  then, such as `spark.sql.ansi.enabled`. It cannot use temporary functions, views or variables.
  (In Spark, its tables are those of the session that calls it.)
- A catalog keeps a function as the property `lakeserve.function.<name>` of its database, which other
  engines do not read. Catalogs without properties of databases refuse `CREATE FUNCTION`.
- `OR REPLACE` replaces a function. `DESCRIBE FUNCTION [EXTENDED]` shows its parameters, result and
  body, `SHOW USER FUNCTIONS` lists those of the session and of a database, and `DROP [TEMPORARY]
  FUNCTION` drops one.
- A scalar function cannot contain aggregate functions, window functions or generators, but for
  those in a query. A function with a query does not take an aggregate or a subquery as an argument.

Python, Scala and Java user-defined functions, user-defined aggregate and table functions, and
pandas functions are a work in progress. Every API rejects them with an
`UnsupportedOperationException`, such as "Python user-defined functions are a work in progress
in Lakeserve and are not available in this release." Built-in
[higher-order functions](#higher-order-functions) with SQL lambdas work.
