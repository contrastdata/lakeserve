# File data sources

Lakeserve reads and writes plain files, outside Iceberg tables, in the formats below. For Iceberg
tables, see [Iceberg](iceberg.md). See [Status](README.md#status) for the Status column.

```python
df = spark.read.format("csv").option("header", "true").load("s3://bucket/dir/")
df.write.format("parquet").save("s3://bucket/out/")
```

```sql
SELECT * FROM parquet.`s3://bucket/dir`;
SELECT * FROM 'trips/*.parquet';
SELECT * FROM read_csv('s3://bucket/export.csv', sep => ';');
```

You can also use `CREATE TABLE ... USING <format> OPTIONS (...)`. Pass options with
`option(key, value)` or SQL `OPTIONS`. Keys are case-insensitive. Most have a camelCase key and a
snake_case alias.

> **Unknown and unsupported option keys are silently ignored.** This includes keys listed as Not
> implemented, misspelled keys and Spark options Lakeserve lacks (such as `locale` or
> `samplingRatio`). The read uses the default behaviour. An invalid value for an implemented option
> is an error.

## Reading files by path

A query reads files without a table in any of these ways. [Querying files](querying-files.md)
shows them in use with `lakeserve local`. Each takes a file, a directory or a
glob, on the local file system or S3 (see [where files are read from](#where-files-are-read-from)).

| Form | Example | Status |
|---|---|---|
| A path in quotes, whose extension names the format | `SELECT * FROM 'data/*.parquet'` | Experimental |
| `read_files(path, ...)`, with the format from `format => '...'` or the extension | `read_files('data/', format => 'json')` | Experimental |
| `read_parquet`, `read_csv`, `read_json`, `read_xml`, `read_avro`, `read_iceberg` | `read_csv('a.csv', 'b.csv', header => false)` | Experimental |
| ``<format>.`path` `` | ``SELECT * FROM csv.`data/a.csv` `` | Stable |

- The extension names the format: `.parquet` and `.pq` Parquet, `.csv` CSV, `.tsv` CSV separated by
  tabs, `.json`, `.jsonl` and `.ndjson` JSON, `.xml` XML, `.avro` Avro, `.arrow`, `.feather` and
  `.ipc` Arrow, and `.txt`, `.text` and `.log` text. A compression suffix such as `.gz` is passed
  over (`events.csv.gz` is CSV). A path without one of these, such as a directory, needs
  `read_files(path, format => '...')`.
- Each further string argument is another path. Named arguments (`key => value`) are the format's
  read options below, with constant values, and `schema => 'id INT, name STRING'` gives the columns
  instead of reading them from the files.
- Unlike ``<format>.`path` `` and `spark.read`, the functions and quoted paths read CSV with
  `header` and `inferSchema` on, unless their arguments say otherwise.
- `read_iceberg(path)` reads the Iceberg table at `path`, as `spark.read.format("iceberg")` does.

## Formats

| Format name | Read | Write | Status |
|---|---|---|---|
| `parquet` | Yes | Yes | Stable |
| `csv` | Yes | Yes | Stable |
| `json` | Yes | Yes, newline-delimited | Experimental |
| `xml` | Yes | No (error) | Experimental |
| `text` | Yes | Yes | Stable |
| `binaryFile` | Yes | No (error) | Stable |
| `avro` | Yes | Yes | Experimental |
| `arrow` | Yes | Yes | Experimental |
| `noop` | No (error) | Yes, discards the rows | Experimental |

Format names are case-insensitive. Spark's legacy provider names, such as
`org.apache.spark.sql.json` and `com.databricks.spark.avro`, mean `json` and `avro`. Use
`binaryFile`, not `binary`.

## Where files are read from

A path is a URL or a file system path. A path without a scheme, absolute or relative, is a local
server file.

| Location | Example | Status |
|---|---|---|
| Amazon S3 and S3-compatible stores | `s3://bucket/dir/`, `s3a://bucket/dir/`, `https://bucket.s3.us-east-1.amazonaws.com/dir/`, `https://<account>.r2.cloudflarestorage.com/bucket/dir/` | Stable |
| Local files of the server | `file:///data/dir/`, `/data/dir/`, `data/dir` | Stable |
| Google Cloud Storage | `gs://bucket/dir/` | Not implemented |
| Azure Blob Storage and ADLS | `abfss://...`, `az://...`, `https://<account>.blob.core.windows.net/...` | Not implemented |
| Other HTTP and HTTPS URLs, one file each | `https://example.com/file.csv` | Experimental |

Google Cloud Storage and Azure fail with "unsupported object store URL". S3 credentials and
endpoints come from the server's environment, not read options.

A read fails with `PATH_NOT_FOUND` if there is nothing at one of its paths, or no file matches a
pattern, and with `UNABLE_TO_INFER_SCHEMA` if a directory has no files that say which columns there
are. A table can be without files.

### HTTP and HTTPS URLs

A read of a web server's URL takes one file per path, with `GET` and `HEAD` requests, and Range
requests for Parquet: a web server lists no files, so a directory or a glob fails, as does a URL
that answers 404. Redirects are followed. A query string or fragment is not sent, and no
credentials are, so the file must be public. Reads are not kept in the block cache.

```sql
SELECT * FROM 'https://raw.githubusercontent.com/apache/parquet-testing/master/data/alltypes_plain.parquet';
SELECT * FROM read_csv('https://example.com/a.csv', 'https://example.com/b.csv');
```

Because they let any client make the server request any URL it reaches, including private
addresses and cloud metadata endpoints, these reads need `runtime.read_http_urls = true`.
`lakeserve local`, and `lakeserve start` while it listens on this host only, set it; a
coordinator does not. Iceberg reads can reach Google Cloud Storage and Azure with
[storage credentials](iceberg.md#storage-credentials).

This location is for tests only and may change without notice:

| Location | Example | Status |
|---|---|---|
| Server memory | `memory:///dir/` | Internal |

### Local paths on the server

The `file` scheme and paths without a scheme use the server's file system with the server
process's permissions. Any client that can run a query can read any file the server can read
(``SELECT * FROM text.`/etc/passwd` ``) and write into any directory the server can write. An
`overwrite` deletes everything under the target path, whatever its format. Run the server as a
user whose file access is limited to what clients may see and change.

## Paths, partitions and writes

- A read takes one or more paths: directories, files or Hadoop-style globs (`*`, `?`, `[abc]`,
  `[^abc]`, `{a,b}`). Names starting with `.`, or with `_` and no `=`, are skipped, except
  `_metadata` and `_common_metadata`.
- Schema, compression and partition columns are inferred from at most the first 10 non-empty
  files under each path.
- `key=value` directories become partition columns. Without a user-supplied schema, a column gets
  the type that all its values have, as in Spark: `INT`, `BIGINT`, `DECIMAL` for greater integers,
  `DOUBLE`, `DATE` or `TIMESTAMP`, and otherwise `STRING`. With
  `spark.sql.sources.partitionColumnTypeInference.enabled=false` it is always a `STRING`.
- A user-supplied schema matches file columns case-insensitively unless the session is
  case-sensitive.
- A write takes exactly one path, without a glob, and writes a directory of files. `partitionBy`
  writes `key=value` directories. `bucketBy` and partition transforms are rejected.
- Save modes: `errorifexists` (default) fails if the path exists, `ignore` writes nothing if it
  exists, `append` adds files, and `overwrite` writes, then deletes what was under the path
  when it started. So a query may overwrite a path that it reads, and a write that fails keeps
  the old rows. Overwrite is not atomic: a reader may see old and new files for a moment, and
  files that a write finished before it failed stay.
- An overwrite of some partitions of a partitioned table deletes only files in those partitions:
  with `PARTITION (p = 1)` or `REPLACE WHERE` the ones that match, and with
  `spark.sql.sources.partitionOverwriteMode=dynamic` or the option `partitionOverwriteMode` the
  ones it has rows for. `REPLACE WHERE` takes conditions on partition columns only.
- `CREATE TABLE ... USING <format> OPTIONS (k v)` stores each option as the table property
  `option.k`. Options given at read time win.

## Parquet

Option defaults come from the server's `parquet.*` settings. These options apply to Parquet
files used as a data source, not to Iceberg tables.

### Read options

| Property | Default | Meaning | Status |
|---|---|---|---|
| `pathGlobFilter` (`path_glob_filter`) | none | Reads only files whose names match this glob pattern. | Stable |
| `pruning` | `true` | Skips row groups whose minimum and maximum statistics cannot match the query's filter. | Stable |
| `enablePageIndex` (`enable_page_index`) | `true` | Reads the page index, when present, to skip pages that cannot match. | Stable |
| `bloomFilterOnRead` (`bloom_filter_on_read`) | `true` | Uses Bloom filters in the files to skip row groups. | Stable |
| `pushdownFilters` (`pushdown_filters`) | `false` | Evaluates filters while decoding, so non-matching rows are not materialized. | Stable |
| `reorderFilters` (`reorder_filters`) | `false` | With `pushdownFilters`, evaluates the cheapest filters first. `false` keeps the query's order. | Stable |
| `maxPredicateCacheSize` (`max_predicate_cache_size`) | `100 MiB` (104857600) | With `pushdownFilters`, bytes for caching filter results. `0` turns the cache off. | Stable |
| `metadataSizeHint` (`metadata_size_hint`) | `64 KiB` (65536) | Bytes read from each file's end in the first request, to get the footer in one read. `0` or empty reads the footer length first. | Stable |
| `skipMetadata` (`skip_metadata`) | `true` | Ignores key-value metadata in the file schema, so files whose schemas differ only in metadata read together. | Stable |
| `schemaForceViewTypes` (`schema_force_view_types`) | `true` | Reads string and binary columns as Arrow view types. | Stable |
| `binaryAsString` (`binary_as_string`) | `false` | Reads binary columns as strings, for writers that do not mark strings as UTF-8. | Stable |
| `coerceInt96` (`coerce_int96`) | `us` | Unit of INT96 timestamps, read as UTC: `ns`, `us`, `ms` or `s`. Empty turns coercion off. | Stable |

### Sorted files

A query that orders a Parquet path by the sorting columns its files declare, or a prefix of them,
with a `LIMIT`, reads the files in that order and stops after the rows it needs instead of sorting
every row. `ORDER BY ... DESC` over files sorted ascending, or the reverse, reads them backwards.
[Iceberg tables](iceberg.md#sorted-tables) use the same proof. It applies only when the footers
prove the order:

- Every row group of every file declares the same leading sorting columns.
- The row groups' minimum and maximum statistics show that each file is in that order, and the
  files' statistics show the order in which to read them. Files whose keys overlap, such as those
  of appends with interleaved keys, qualify when they form at most as many chains of files that do
  not overlap as the query's target partitions (`datafusion.execution.target_partitions`): the
  scan reads each chain in a partition and merges them.
- A key column that may hold NULLs is ordered with NULLs where the files place them, or where a
  backwards read places them. Spark's default `ORDER BY k` places them first and `ORDER BY k DESC`
  last, while writers such as PyArrow place them last in ascending files.
- Floating-point keys, and keys whose type in the query differs from the files' in a way that
  changes their order, do not qualify.

A `WHERE` clause qualifies when it only bounds the leading sort column, such as
`WHERE ts >= '2024-01-01'`. On a single server any `WHERE` clause qualifies. On a cluster a
query with another filter keeps its sort, since the rows it needs may be anywhere in the files
and an ordered scan runs on the coordinator alone. A sort without a `LIMIT`, or a window, keeps
its sort, since it runs faster in parallel.

`EXPLAIN` shows a forward scan with `output_ordering` and no `SortExec`, and a backwards scan as
a `ReverseRunsExec` over the scan. A backwards read of up to 100,000 rows uses one partition for
each chain of files rather than splitting files across partitions, since each partition decodes a
whole row group before its first row. `SET datafusion.optimizer.enable_sort_pushdown = false` keeps
the sort.

### Write options

| Property | Default | Meaning | Status |
|---|---|---|---|
| `compression` (`codec`) | `zstd(3)` | `uncompressed`, `snappy`, `gzip(level)`, `lzo`, `brotli(level)`, `lz4`, `zstd(level)` or `lz4_raw`, case-insensitive. Without a level, the codec's default level. | Stable |
| `maxRowGroupSize` (`max_row_group_size`) | `1048576` | Target maximum number of rows per row group. | Stable |
| `dataPageSizeLimit` (`data_page_size_limit`) | `1 MiB` (1048576) | Best-effort maximum size of a data page, in bytes. | Stable |
| `dataPageRowCountLimit` (`data_page_row_count_limit`) | `20000` | Best-effort maximum number of rows per data page. | Stable |
| `dictionaryEnabled` (`dictionary_enabled`) | `true` | Writes dictionary-encoded columns. | Stable |
| `dictionaryPageSizeLimit` (`dictionary_page_size_limit`) | `1 MiB` (1048576) | Best-effort maximum size of a dictionary page, in bytes. | Stable |
| `encoding` | empty | Encoding of every column: `plain`, `plain_dictionary`, `rle`, `bit_packed`, `delta_binary_packed`, `delta_length_byte_array`, `delta_byte_array`, `rle_dictionary` or `byte_stream_split`. Empty lets the writer choose. | Stable |
| `statisticsEnabled` (`statistics_enabled`) | `page` | Statistics written for each column: `none`, `chunk` or `page`. | Stable |
| `statisticsTruncateLength` (`statistics_truncate_length`) | `64` | Maximum length of minimum and maximum statistics values. `0` turns truncation off. | Stable |
| `columnIndexTruncateLength` (`column_index_truncate_length`) | `64` | Maximum length of column index values. `0` turns truncation off. | Stable |
| `writerVersion` (`writer_version`) | `1.0` | Parquet format version of the writer: `1.0` or `2.0`. | Stable |
| `skipArrowMetadata` (`skip_arrow_metadata`) | `false` | Leaves the embedded Arrow schema out of the file metadata. | Stable |
| `bloomFilterOnWrite` (`bloom_filter_on_write`) | `false` | Writes a Bloom filter for every column. | Stable |
| `bloomFilterFpp` (`bloom_filter_fpp`) | `0.05` | With `bloomFilterOnWrite`, the filters' false positive probability. | Experimental |
| `bloomFilterNdv` (`bloom_filter_ndv`) | `0` | With `bloomFilterOnWrite`, expected distinct values per row group. `0` sizes from the maximum rows per row group. | Experimental |
| `writeBatchSize` (`write_batch_size`) | `1024` | Number of rows the writer encodes at a time. | Stable |
| `allowSingleFileParallelism` (`allow_single_file_parallelism`) | `true` | Serializes the columns of each file in parallel. | Stable |
| `maximumParallelRowGroupWriters` (`maximum_parallel_row_group_writers`) | `2` | With `allowSingleFileParallelism`, row groups written at once per file. More uses more memory. | Stable |
| `maximumBufferedRecordBatchesPerStream` (`maximum_buffered_record_batches_per_stream`) | `16` | With `allowSingleFileParallelism`, batches buffered per stream. More uses more memory. | Stable |
| `contentDefinedChunkingEnabled` (`content_defined_chunking_enabled`) | `false` | Places data page boundaries by a rolling hash of the values (content-defined chunking). | Experimental |
| `contentDefinedChunkingMinChunkSize` (`content_defined_chunking_min_chunk_size`) | `256 KiB` (262144) | With content-defined chunking, bytes before a boundary may be placed. | Experimental |
| `contentDefinedChunkingMaxChunkSize` (`content_defined_chunking_max_chunk_size`) | `1 MiB` (1048576) | With content-defined chunking, bytes after which a boundary is forced. | Experimental |
| `contentDefinedChunkingNormLevel` (`content_defined_chunking_norm_level`) | `0` | With content-defined chunking, normalization level from `-3` to `3`. Higher deduplicates better and fragments more. | Experimental |

### Not implemented

These options are accepted and ignored.

| Property | Meaning in Spark | Status |
|---|---|---|
| `mergeSchema` (`merge_schema`) | Merges the schemas of all files. Lakeserve always merges the sampled files' schemas. | Not implemented |
| `int96RebaseMode` (`int96_rebase_mode`) | Calendar rebasing of INT96 timestamps. | Not implemented |
| `datetimeRebaseMode` (`datetime_rebase_mode`) | Calendar rebasing of dates and timestamps. | Not implemented |

## CSV

- Without `inferSchema`, every column is a string. Without a header, columns are named `_c0`,
  `_c1`, and so on.
- Empty fields are always read as null.
- Invalid UTF-8 is replaced with U+FFFD.
- Blank lines are skipped.
- With types, from `inferSchema` or a schema, a value that is not one of the type of its column is
  null, and `mode` can have its row left out or the read fail.
- Compressed files are recognized by extension (`.gz`, `.bz2`, `.xz`, `.zst`), as in Spark,
  whatever `compression` says. Mixed compression in one read fails.

### Read options

| Property | Default | Meaning | Status |
|---|---|---|---|
| `sep` (`delimiter`) | `,` | Field separator, of one or more characters. | Stable |
| `header` | `false` | Uses the first line of each file as the column names. | Stable |
| `inferSchema` (`infer_schema`) | `false` | Infers column types as Spark does: `INT`, `BIGINT`, `DECIMAL` (for integers beyond `BIGINT`), `DOUBLE`, `DATE`, `TIMESTAMP`, `BOOLEAN` or `STRING`. `false` reads every column as a string. | Stable |
| `schemaInferMaxRecords` (`schema_infer_max_records`) | all | With `inferSchema`, rows read to infer types. Without it all rows are read, as in Spark, so that the files are read twice. Give a schema or a number for large files. | Stable |
| `quote` | `"` | Quote character, a single character. Empty turns quoting off (the quote becomes NUL, `\u0000`, as in Spark). | Stable |
| `escape` | `\` | In a quoted value, escapes a quote or itself. Elsewhere it is data: `"C:\dir"` reads as `C:\dir`, `"a\"b"` as `a"b`, `"a\\b"` as `a\b`. A doubled quote in a quoted value always reads as one quote (Spark does this only when `escape` is `"`). For RFC 4180 files, set `escape` to `"`. Empty turns escaping off. | Stable |
| `comment` | none | Lines that start with this character are skipped. | Stable |
| `nullValue` (`null_value`) | empty | Values equal to this string read as null, for every type and during inference. Empty values are null too. Cannot be combined with `nullRegex`. | Experimental |
| `nullRegex` (`null_regex`) | none | Lakeserve extension. Values this regular expression matches anywhere read as null (anchor with `^` and `$`). Empty values are null too. Cannot be combined with `nullValue`. An invalid expression is an error. | Experimental |
| `lineSep` (`line_sep`, `terminator`) | none | What ends a line, one or two characters. By default `\r`, `\r\n` and `\n` all end a line. A file with a longer one than an ASCII character is read by one thread. | Stable |
| `multiLine` (`multi_line`) | `false` | `true` lets quoted values contain line breaks, which read as `\n`, and reads each file in one piece. Otherwise each line is a row, as in Spark: an open quoted value ends at the line end, and an escape right before it is dropped (`"a\",x` reads as `a",x`, `"abc` as `abc`). | Stable |
| `allowTruncatedRows` (`allow_truncated_rows`) | `true` | Lakeserve extension. `false` fails the read on a row with too few fields, whatever the `mode`. | Stable |
| `mode` | `PERMISSIVE` | For rows with too few or too many fields, and values that are not of the type of their column. `PERMISSIVE` (or any unknown value) reads what is missing or wrong as null and leaves out extra fields, `DROPMALFORMED` leaves the row out, `FAILFAST` fails. Only the columns that a query reads count, unless `columnPruning` is `false`. | Experimental |
| `columnNameOfCorruptRecord` (`column_name_of_corrupt_record`) | `_corrupt_record` | The column for the text of such rows, if the schema has it. | Experimental |
| `dateFormat` (`date_format`) | as in a cast | Date pattern. | Experimental |
| `timestampFormat` (`timestamp_format`) | as in a cast | Timestamp pattern. | Experimental |
| `timestampNTZFormat` (`timestamp_ntz_format`) | as in a cast | Pattern of timestamps without time zone. | Experimental |
| `timeZone` (`time_zone`) | of the session | The time zone of timestamps that do not name one. | Experimental |
| `preferDate` (`prefer_date`) | `true` | Infers dates as such rather than as timestamps. | Experimental |
| `nanValue` (`nan_value`), `positiveInf` (`positive_inf`), `negativeInf` (`negative_inf`) | `NaN`, `Inf`, `-Inf` | How these numbers are written. | Experimental |
| `emptyValue` (`empty_value`) | empty | What a quoted empty value reads as. | Experimental |
| `ignoreLeadingWhiteSpace` (`ignore_leading_white_space`), `ignoreTrailingWhiteSpace` (`ignore_trailing_white_space`) | `false` | Trims white space around values that are not quoted. | Experimental |
| `charToEscapeQuoteEscaping` (`char_to_escape_quote_escaping`) | as in Spark | Escape for the escape character. | Experimental |
| `enforceSchema` (`enforce_schema`) | `true` | `false` fails if the header of a file has other names than the schema. | Experimental |
| `columnPruning` (`column_pruning`) | `true` | `false` checks the number of fields of each row whatever columns a query reads. | Experimental |
| `encoding` (`charset`) | `UTF-8` | Character set of the files. Any other than UTF-8 is an error. | Experimental |
| `pathGlobFilter` (`path_glob_filter`) | none | Reads only files whose names match this glob pattern. | Stable |

### Write options

Values are written as `to_csv` writes them. Arrays, maps, structs and variants cannot be written. As
in Spark, a timestamp has three digits after the seconds unless `timestampFormat` says otherwise, and
a row of one column that is null has no line.

| Property | Default | Meaning | Status |
|---|---|---|---|
| `sep` (`delimiter`) | `,` | Field separator, of one or more characters. | Stable |
| `header` | `false` | Writes the column names as the first line. | Stable |
| `nullValue` (`null_value`) | empty | String written for null values. | Stable |
| `quote` | `"` | Quote character, a single character. Empty writes NUL (`\u0000`) as the quote, as Spark does. Read such files with an empty `quote`. | Stable |
| `escape` | `\` | Written before a quote or itself in a quoted value: `a"b` becomes `"a\"b"`, `x,\` becomes `"x,\\"`. Set to `"` or empty, quotes are doubled instead (Spark writes NUL as the escape when empty). | Stable |
| `emptyValue` (`empty_value`) | `""` | String written for empty strings. | Experimental |
| `quoteAll` (`quote_all`) | `false` | Quotes every value. Otherwise those with a separator, a quote or a line break are quoted. | Experimental |
| `escapeQuotes` (`escape_quotes`) | `true` | `false` does not quote a value only because it has a quote. | Experimental |
| `charToEscapeQuoteEscaping` (`char_to_escape_quote_escaping`) | `escape` | Written before the escape character in a quoted value. | Experimental |
| `ignoreLeadingWhiteSpace` (`ignore_leading_white_space`), `ignoreTrailingWhiteSpace` (`ignore_trailing_white_space`) | `true` | Trims white space around values, as Spark does for writes. | Experimental |
| `dateFormat` (`date_format`) | `yyyy-MM-dd` | Date pattern. | Experimental |
| `timestampFormat` (`timestamp_format`) | `yyyy-MM-dd'T'HH:mm:ss.SSSXXX` | Timestamp pattern. | Experimental |
| `timestampNTZFormat` (`timestamp_ntz_format`) | `yyyy-MM-dd'T'HH:mm:ss.SSS` | Pattern of timestamps without time zone. | Experimental |
| `timeZone` (`time_zone`) | of the session | The time zone that timestamps are written in. | Experimental |
| `lineSep` (`line_sep`, `terminator`) | `\n` | What ends a line, one or two characters. | Experimental |
| `encoding` (`charset`) | `UTF-8` | Character set of the files. Any other than UTF-8 is an error. | Experimental |
| `extension` | `csv` | File extension of the files, of letters alone. That of the compression follows it. | Experimental |
| `compression` (`codec`) | `uncompressed` | Compression of the written files: `gzip` (`gz`), `bzip2` (`bz2`), `xz`, `zstd` (`zst`) or `uncompressed` (`none`). | Stable |

### Not implemented

These options are accepted and ignored.

| Property | Scope | Meaning in Spark | Status |
|---|---|---|---|
| `locale` | Read | Locale for dates and timestamps. | Not implemented |
| `enableDateTimeParsingFallback` (`enable_date_time_parsing_fallback`) | Read | Legacy date and timestamp parsing. | Not implemented |
| `unescapedQuoteHandling` (`unescaped_quote_handling`) | Read | Handling of unescaped quotes. | Not implemented |
| `maxColumns` (`max_columns`) | Read | Maximum number of columns. | Not implemented |
| `maxCharsPerColumn` (`max_chars_per_column`) | Read | Maximum length of a value. | Not implemented |
| `samplingRatio` (`sampling_ratio`) | Read | Fraction of rows used for inference. | Not implemented |
| `compression` (`codec`) | Read | Ignored: each file's extension gives its compression. Any value is accepted, where Spark rejects unknown codecs. | Not implemented |

## JSON

Reads and writes newline-delimited JSON, one object per line. Compressed files are recognized as
for CSV.

Files are read as Spark reads them. A line with an array has a row for each element, blank lines
have none, and the `mode` says what becomes of a malformed line or of a value that is not of the
type of its column: by default it is NULL, and the column `_corrupt_record` has the text of the
line. Set `mode` to `FAILFAST` for an error instead.

Without a schema, all lines are read for the types of the columns first, which are in the order of
their names. Pass a schema, or set `schemaInferMaxRecords`, to read large files once.

### Read options

| Property | Default | Meaning | Status |
|---|---|---|---|
| `schemaInferMaxRecords` (`schema_infer_max_records`) | all | Number of lines read to infer the schema, from the first files. Spark has no such option. | Stable |
| `dropFieldIfAllNull` (`drop_field_if_all_null`) | `false` | Drops fields whose values are all null or empty arrays from the inferred schema. | Stable |
| `pathGlobFilter` (`path_glob_filter`) | none | Reads only files whose names match this glob pattern. | Stable |
| `mode` | `PERMISSIVE` | For malformed rows, and values that are not of the type of their column. `PERMISSIVE` reads them as NULL, `DROPMALFORMED` leaves the row out, `FAILFAST` fails. | Experimental |
| `columnNameOfCorruptRecord` (`column_name_of_corrupt_record`) | `_corrupt_record` | The column for the text of such rows, if the schema has it. An inferred schema has it when the sampled lines need it. | Experimental |
| `multiLine` (`multi_line`) | `false` | Reads each file as one document: an object, or an array with an object for each row. | Experimental |
| `lineSep` (`line_sep`, `terminator`) | `\n`, `\r` or `\r\n` | What ends a line. A file with a longer one than an ASCII character is read by one thread. | Experimental |
| `primitivesAsString` (`primitives_as_string`) | `false` | Infers numbers and booleans as strings. | Experimental |
| `prefersDecimal` (`prefers_decimal`) | `false` | Infers numbers with a decimal point, and strings that are numbers, as decimals. | Experimental |
| `inferTimestamp` (`infer_timestamp`) | `false` | Infers strings that are timestamps as such. | Experimental |
| `dateFormat` (`date_format`) | as in a cast | Date pattern. | Experimental |
| `timestampFormat` (`timestamp_format`) | as in a cast | Timestamp pattern. | Experimental |
| `timestampNTZFormat` (`timestamp_ntz_format`) | as in a cast | Pattern of timestamps without time zone. | Experimental |
| `timeZone` (`time_zone`) | of the session | The time zone of timestamps that do not name one. | Experimental |
| `allowComments` (`allow_comments`) | `false` | Allows Java and C++ comments. | Experimental |
| `allowUnquotedFieldNames` (`allow_unquoted_field_names`) | `false` | Allows unquoted field names. | Experimental |
| `allowSingleQuotes` (`allow_single_quotes`) | `true` | Allows single quotes. | Experimental |
| `allowNumericLeadingZeros` (`allow_numeric_leading_zeros`) | `false` | Allows leading zeros in numbers. | Experimental |
| `allowBackslashEscapingAnyCharacter` (`allow_backslash_escaping_any_character`) | `false` | Allows a backslash before any character. | Experimental |
| `allowUnquotedControlChars` (`allow_unquoted_control_chars`) | `false` | Allows unescaped control characters in strings. | Experimental |
| `allowNonNumericNumbers` (`allow_non_numeric_numbers`) | `true` | Allows `NaN` and `Infinity` tokens. | Experimental |
| `encoding` | `UTF-8` | Character set of the files. Any other than UTF-8 is an error. | Experimental |

### Write options

Rows are written as `to_json` writes them.

| Property | Default | Meaning | Status |
|---|---|---|---|
| `ignoreNullFields` (`ignore_null_fields`) | `true` | Leaves fields that are null out of the objects. | Experimental |
| `dateFormat` (`date_format`) | `yyyy-MM-dd` | Date pattern. | Experimental |
| `timestampFormat` (`timestamp_format`) | `yyyy-MM-dd'T'HH:mm:ss.SSSXXX` | Timestamp pattern. | Experimental |
| `timestampNTZFormat` (`timestamp_ntz_format`) | `yyyy-MM-dd'T'HH:mm:ss.SSS` | Pattern of timestamps without time zone. | Experimental |
| `timeZone` (`time_zone`) | of the session | The time zone that timestamps are written in. | Experimental |
| `lineSep` (`line_sep`, `terminator`) | `\n` | What ends a line. | Experimental |
| `encoding` | `UTF-8` | Character set of the files. Any other than UTF-8 is an error. | Experimental |
| `compression` (`codec`) | `uncompressed` | Compression of the written files: `gzip` (`gz`), `bzip2` (`bz2`), `xz`, `zstd` (`zst`) or `uncompressed` (`none`). | Stable |

### Not implemented

These options are accepted and ignored.

| Property | Scope | Meaning in Spark | Status |
|---|---|---|---|
| `compression` (`codec`) | Read | Ignored: each file's extension gives its compression. Any value is accepted, where Spark rejects unknown codecs. | Not implemented |
| `locale` | Read | Locale for dates and timestamps. | Not implemented |
| `enableDateTimeParsingFallback` (`enable_date_time_parsing_fallback`) | Read | Legacy date and timestamp parsing. | Not implemented |
| `samplingRatio` (`sampling_ratio`) | Read | Fraction of records used for inference. | Not implemented |
| `useUnsafeRow` (`use_unsafe_row`) | Read | Spark-internal row representation. | Not implemented |

## XML

Reads XML files, or `com.databricks.spark.xml`, which is another name of the format. It cannot write
them. Compressed files are recognized as for CSV.

```python
spark.read.xml("s3://bucket/books/", rowTag="book")
```

Each element with the name in `rowTag` is a row. Its attributes and the elements in it are columns,
and an element that repeats is an array. A document that is malformed has its rows up to there and
one with its text in `_corrupt_record`; a value that is not of the type of its column spoils only
its own row.

Without a schema, all files are read for the types of the columns first, which are in the order of
their names.

| Property | Default | Meaning | Status |
|---|---|---|---|
| `rowTag` (`row_tag`) | required | The name of the elements that are rows, at any depth of the document. | Experimental |
| `multiLine` (`multi_line`) | `true` | Reads each file as one document. If `false`, each line is a document with one row, its root element, whatever its name. | Experimental |
| `inferSchema` (`infer_schema`) | `true` | Infers the types of the columns. If `false`, all values are strings. | Experimental |
| `attributePrefix` (`attribute_prefix`) | `_` | What the name of a column for an attribute starts with. | Experimental |
| `valueTag` (`value_tag`) | `_VALUE` | The column for the text of an element that has attributes or elements too. | Experimental |
| `excludeAttribute` (`exclude_attribute`) | `false` | Leaves attributes out. | Experimental |
| `ignoreNamespace` (`ignore_namespace`) | `false` | Ignores the prefixes of names. | Experimental |
| `ignoreSurroundingSpaces` (`ignore_surrounding_spaces`) | `true` | Leaves out whitespace around values. | Experimental |
| `nullValue` (`null_value`) | none | The text that is read as NULL. | Experimental |
| `mode` | `PERMISSIVE` | For malformed rows, as for [JSON](#json). | Experimental |
| `columnNameOfCorruptRecord` (`column_name_of_corrupt_record`) | `_corrupt_record` | The column for the text of such rows, if the schema has it. An inferred schema has it when a document is malformed. | Experimental |
| `prefersDecimal` (`prefers_decimal`) | `false` | Infers numbers with a fraction as decimals. | Experimental |
| `preferDate` (`prefer_date`) | `true` | Infers only texts in the format of dates as dates, rather than timestamps too. | Experimental |
| `dateFormat` (`date_format`) | `yyyy-MM-dd` | Date pattern. | Experimental |
| `timestampFormat` (`timestamp_format`) | as in a cast | Timestamp pattern. | Experimental |
| `timestampNTZFormat` (`timestamp_ntz_format`) | as in a cast | Pattern of timestamps without time zone. | Experimental |
| `timeZone` (`time_zone`) | of the session | The time zone of timestamps that do not name one. | Experimental |
| `encoding` (`charset`) | `UTF-8` | Character set of the files. Any other than UTF-8 is an error. | Experimental |
| `pathGlobFilter` (`path_glob_filter`) | none | Reads only files whose names match this glob pattern. | Experimental |
| `samplingRatio` (`sampling_ratio`) | `1.0` | Fraction of rows used for inference. | Not implemented |
| `rowValidationXSDPath` (`row_validation_xsd_path`) | none | A schema that rows must conform to. It is an error. | Not implemented |
| `singleVariantColumn` (`single_variant_column`) | none | A VARIANT column for the whole row. It is an error. | Not implemented |

## Text

Reads each line as a row with one string column, `value`. Bytes that are not UTF-8 are read as
`U+FFFD`, and a byte order mark at the start of a file is skipped. Writes a single string column as
lines. More columns fail. Compressed files are recognized as for CSV.

| Property | Scope | Default | Meaning | Status |
|---|---|---|---|---|
| `wholeText` (`whole_text`) | Read | `false` | Reads each file as one row. | Stable |
| `lineSep` (`line_sep`, `terminator`) | Read | none | What ends a line. By default `\r`, `\r\n` and `\n` all end a line. A file with a longer one than an ASCII character is read by one thread. | Stable |
| `pathGlobFilter` (`path_glob_filter`) | Read | none | Reads only files whose names match this glob pattern. | Stable |
| `lineSep` (`line_sep`, `terminator`) | Write | `\n` | What is written after each row. | Stable |
| `compression` (`codec`) | Write | `uncompressed` | Compression of the written files: `gzip` (`gz`), `bzip2` (`bz2`), `xz`, `zstd` (`zst`), `uncompressed` or `none`. | Stable |

## Binary file

`binaryFile` reads each file as one row with columns `path` (string), `modificationTime`
(timestamp in the session time zone), `length` (bigint) and `content` (binary). It cannot write.

| Property | Default | Meaning | Status |
|---|---|---|---|
| `pathGlobFilter` (`path_glob_filter`) | none | Reads only files whose names match this glob pattern. | Stable |

## Avro

Reads and writes Avro's container files, with the types that Spark gives them. Blocks of any codec
of Avro are read, and a large file is read by several threads and servers.

The columns are the fields of the first file's records, which the files after it are matched with by
name. A field that a file lacks is `NULL`. With a [`schema`](#reading-files-by-path) a field can be read
as another type where that loses nothing: `INT` as `BIGINT` or `DOUBLE`, `FLOAT` as `DOUBLE`, a
`DECIMAL` with more digits. Anything else fails with `AVRO_INCOMPATIBLE_READ_TYPE`.

| Avro | Type |
|---|---|
| `int`, `long`, `float`, `double`, `boolean`, `string`, `bytes` | `INT`, `BIGINT`, `FLOAT`, `DOUBLE`, `BOOLEAN`, `STRING`, `BINARY` |
| `date`, `decimal` | `DATE`, `DECIMAL` |
| `timestamp-millis`, `timestamp-micros` | `TIMESTAMP` |
| `local-timestamp-millis`, `local-timestamp-micros` | `TIMESTAMP_NTZ` |
| `enum`, `fixed` | `STRING`, `BINARY` |
| `record`, `array`, `map` | `STRUCT`, `ARRAY`, `MAP<STRING, ...>` |
| A union with `null` | The other type |
| A union of `int` and `long`, or of `float` and `double` | `BIGINT`, `DOUBLE` |
| Another union | A `STRUCT` with a field for each type, of which one is not `NULL` |
| Other logical types, such as `time-millis` and `uuid` | The type that stores them |

A record that contains itself cannot be read. Writes have the schema that Spark writes. `VARIANT`,
calendar intervals, `TIME` and maps whose keys are not strings cannot be written, nor columns whose
names have other characters than letters, digits and `_`.

| Property | Scope | Default | Meaning | Status |
|---|---|---|---|---|
| `avroSchema` (`avro_schema`) | Read, write | none | A schema in JSON. Records are read as it says, with its defaults for fields that a file lacks. A write uses it instead of the schema of the columns, for instance for an `enum`. | Experimental |
| `positionalFieldMatching` (`positional_field_matching`) | Read | `false` | Matches columns with fields by position instead of name. | Experimental |
| `enableStableIdentifiersForUnionType` (`enable_stable_identifiers_for_union_type`) | Read | `false` | Names the fields of a union after their types, as in `member_int`, instead of `member0`. | Experimental |
| `stableIdentifierPrefixForUnionType` (`stable_identifier_prefix_for_union_type`) | Read | `member_` | What these names start with. | Experimental |
| `pathGlobFilter` (`path_glob_filter`) | Read | none | Reads only files whose names match this glob pattern. | Experimental |
| `compression` (`codec`) | Write | `snappy` | The codec of the blocks: `snappy`, `deflate`, `bzip2`, `xz`, `zstandard` or `uncompressed`. | Experimental |
| `recordName` (`record_name`) | Write | `topLevelRecord` | The name of the record in the schema. | Experimental |
| `recordNamespace` (`record_namespace`) | Write | none | The namespace of the record in the schema. | Experimental |

`from_avro`, `to_avro` and `schema_of_avro` are [not implemented](sql-functions.md), nor are
`avroSchemaUrl`, `recursiveFieldMaxDepth`, `mode` and `datetimeRebaseMode`, which are ignored.

## Arrow

Reads Arrow IPC files (file or stream format) and writes Arrow IPC files. Every option,
including `pathGlobFilter`, is ignored.

## noop

A write-only sink that runs the query and discards the rows, to measure a query. It takes no
options. Reads, and writes with `partitionBy` or `bucketBy`, fail as not implemented.
