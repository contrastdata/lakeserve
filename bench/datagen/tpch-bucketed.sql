-- TPC-H as tpch.sql writes it, but with orders and lineitem bucket-partitioned on the order key
-- into the same number of buckets, so that the order-key joins and aggregations can be planned
-- bucket by bucket instead of over a hash shuffle (storage-partitioned joins). Variables: db, src
-- (directory of tpchgen-cli Parquet output), props, buckets.
-- Every data file of a partitioned table holds one partition, so one bucket. The sort rewrite
-- groups files by partition and sorts each bucket on the same column as tpch.sql does, so min/max
-- pruning within a bucket stays comparable to the unbucketed copy.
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
CREATE TABLE bench.${db}.orders USING iceberg PARTITIONED BY (bucket(${buckets}, o_orderkey))
TBLPROPERTIES (${props})
AS SELECT * FROM parquet.`${src}/orders`;
CREATE TABLE bench.${db}.lineitem USING iceberg PARTITIONED BY (bucket(${buckets}, l_orderkey))
TBLPROPERTIES (${props})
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
