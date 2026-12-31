CREATE TABLE types USING parquet LOCATION '{home}/types' AS SELECT CAST(l_orderkey AS BIGINT) AS c_bigint, CAST(l_suppkey AS INT) AS c_int, CAST(l_linenumber AS SMALLINT) AS c_smallint, CAST(l_linenumber AS TINYINT) AS c_tinyint, CAST(l_tax AS FLOAT) AS c_float, CAST(l_discount AS DOUBLE) AS c_double, CAST(l_quantity AS DECIMAL(9, 2)) AS c_decimal, l_shipdate AS c_date, CAST(l_shipdate AS TIMESTAMP) AS c_timestamp, l_quantity > 25 AS c_boolean, l_comment AS c_string, CAST(l_shipmode AS BINARY) AS c_binary, CASE WHEN l_linenumber < 4 THEN l_suppkey END AS c_nullable FROM parquet.`/tmp/tpch/lineitem.parquet` LIMIT 60000;
SELECT count(*) FROM types;
SELECT count(*) FROM parquet.`{home}/types/*.parquet`;
SELECT count(*) FROM '{home}/types/*.parquet';
SELECT * FROM read_files('{home}/types/*.parquet') LIMIT 1;
COPY (SELECT 1) TO '{home}/x.parquet';
SELECT c_smallint, count(*) AS n FROM types WHERE c_smallint <> 0 GROUP BY c_smallint ORDER BY n DESC;
SELECT regexp_replace(c_string, '^(?:the )?(?=[a-z])(\\w+) .*$', '$1') FROM types LIMIT 3;
SELECT typeof(CAST('2020-01-01' AS DATE)), CAST('12' AS UNSIGNED INT)
