-- TPC-H as the well-kept Iceberg copy. Variables: db, src (directory of tpchgen-cli Parquet output).
-- Tables are loaded as generated, then lineitem and orders are rewritten in full, sorted on the
-- column Q6 and the date-range queries prune on, at about 256 MB per file (Databricks' size for
-- tables under 2.56 TB). One file group covers the whole table so the sort is global.
CREATE NAMESPACE IF NOT EXISTS bench.${db};

DROP TABLE IF EXISTS bench.${db}.region PURGE;
DROP TABLE IF EXISTS bench.${db}.nation PURGE;
DROP TABLE IF EXISTS bench.${db}.supplier PURGE;
DROP TABLE IF EXISTS bench.${db}.customer PURGE;
DROP TABLE IF EXISTS bench.${db}.part PURGE;
DROP TABLE IF EXISTS bench.${db}.partsupp PURGE;
DROP TABLE IF EXISTS bench.${db}.orders PURGE;
DROP TABLE IF EXISTS bench.${db}.lineitem PURGE;

CREATE TABLE bench.${db}.region USING iceberg TBLPROPERTIES (${props})
AS SELECT * FROM parquet.`${src}/region`;
CREATE TABLE bench.${db}.nation USING iceberg TBLPROPERTIES (${props})
AS SELECT * FROM parquet.`${src}/nation`;
CREATE TABLE bench.${db}.supplier USING iceberg TBLPROPERTIES (${props})
AS SELECT * FROM parquet.`${src}/supplier`;
CREATE TABLE bench.${db}.customer USING iceberg TBLPROPERTIES (${props})
AS SELECT * FROM parquet.`${src}/customer`;
CREATE TABLE bench.${db}.part USING iceberg TBLPROPERTIES (${props})
AS SELECT * FROM parquet.`${src}/part`;
CREATE TABLE bench.${db}.partsupp USING iceberg TBLPROPERTIES (${props})
AS SELECT * FROM parquet.`${src}/partsupp`;
CREATE TABLE bench.${db}.orders USING iceberg TBLPROPERTIES (${props})
AS SELECT * FROM parquet.`${src}/orders`;
CREATE TABLE bench.${db}.lineitem USING iceberg TBLPROPERTIES (${props})
AS SELECT * FROM parquet.`${src}/lineitem`;

ALTER TABLE bench.${db}.lineitem WRITE ORDERED BY l_shipdate;
ALTER TABLE bench.${db}.orders WRITE ORDERED BY o_orderdate;
CALL bench.system.rewrite_data_files(table => 'bench.${db}.lineitem', strategy => 'sort',
  sort_order => 'l_shipdate ASC NULLS LAST',
  options => map('rewrite-all', 'true', 'target-file-size-bytes', '268435456',
                 'max-file-group-size-bytes', '10995116277760'));
CALL bench.system.rewrite_data_files(table => 'bench.${db}.orders', strategy => 'sort',
  sort_order => 'o_orderdate ASC NULLS LAST',
  options => map('rewrite-all', 'true', 'target-file-size-bytes', '268435456',
                 'max-file-group-size-bytes', '10995116277760'));
