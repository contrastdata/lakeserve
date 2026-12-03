-- TPC-DS as Iceberg tables, loaded as generated. Variables: db, src (one directory of Parquet
-- files per table), props (table properties). The tables back the planner's completeness test
-- (all 99 queries), not a comparison.
CREATE NAMESPACE IF NOT EXISTS bench.${db};

DROP TABLE IF EXISTS bench.${db}.call_center PURGE;
DROP TABLE IF EXISTS bench.${db}.catalog_page PURGE;
DROP TABLE IF EXISTS bench.${db}.catalog_returns PURGE;
DROP TABLE IF EXISTS bench.${db}.catalog_sales PURGE;
DROP TABLE IF EXISTS bench.${db}.customer PURGE;
DROP TABLE IF EXISTS bench.${db}.customer_address PURGE;
DROP TABLE IF EXISTS bench.${db}.customer_demographics PURGE;
DROP TABLE IF EXISTS bench.${db}.date_dim PURGE;
DROP TABLE IF EXISTS bench.${db}.household_demographics PURGE;
DROP TABLE IF EXISTS bench.${db}.income_band PURGE;
DROP TABLE IF EXISTS bench.${db}.inventory PURGE;
DROP TABLE IF EXISTS bench.${db}.item PURGE;
DROP TABLE IF EXISTS bench.${db}.promotion PURGE;
DROP TABLE IF EXISTS bench.${db}.reason PURGE;
DROP TABLE IF EXISTS bench.${db}.ship_mode PURGE;
DROP TABLE IF EXISTS bench.${db}.store PURGE;
DROP TABLE IF EXISTS bench.${db}.store_returns PURGE;
DROP TABLE IF EXISTS bench.${db}.store_sales PURGE;
DROP TABLE IF EXISTS bench.${db}.time_dim PURGE;
DROP TABLE IF EXISTS bench.${db}.warehouse PURGE;
DROP TABLE IF EXISTS bench.${db}.web_page PURGE;
DROP TABLE IF EXISTS bench.${db}.web_returns PURGE;
DROP TABLE IF EXISTS bench.${db}.web_sales PURGE;
DROP TABLE IF EXISTS bench.${db}.web_site PURGE;

CREATE TABLE bench.${db}.call_center USING iceberg TBLPROPERTIES (${props})
AS SELECT * FROM parquet.`${src}/call_center`;
CREATE TABLE bench.${db}.catalog_page USING iceberg TBLPROPERTIES (${props})
AS SELECT * FROM parquet.`${src}/catalog_page`;
CREATE TABLE bench.${db}.catalog_returns USING iceberg TBLPROPERTIES (${props})
AS SELECT * FROM parquet.`${src}/catalog_returns`;
CREATE TABLE bench.${db}.catalog_sales USING iceberg TBLPROPERTIES (${props})
AS SELECT * FROM parquet.`${src}/catalog_sales`;
CREATE TABLE bench.${db}.customer USING iceberg TBLPROPERTIES (${props})
AS SELECT * FROM parquet.`${src}/customer`;
CREATE TABLE bench.${db}.customer_address USING iceberg TBLPROPERTIES (${props})
AS SELECT * FROM parquet.`${src}/customer_address`;
CREATE TABLE bench.${db}.customer_demographics USING iceberg TBLPROPERTIES (${props})
AS SELECT * FROM parquet.`${src}/customer_demographics`;
CREATE TABLE bench.${db}.date_dim USING iceberg TBLPROPERTIES (${props})
AS SELECT * FROM parquet.`${src}/date_dim`;
CREATE TABLE bench.${db}.household_demographics USING iceberg TBLPROPERTIES (${props})
AS SELECT * FROM parquet.`${src}/household_demographics`;
CREATE TABLE bench.${db}.income_band USING iceberg TBLPROPERTIES (${props})
AS SELECT * FROM parquet.`${src}/income_band`;
CREATE TABLE bench.${db}.inventory USING iceberg TBLPROPERTIES (${props})
AS SELECT * FROM parquet.`${src}/inventory`;
CREATE TABLE bench.${db}.item USING iceberg TBLPROPERTIES (${props})
AS SELECT * FROM parquet.`${src}/item`;
CREATE TABLE bench.${db}.promotion USING iceberg TBLPROPERTIES (${props})
AS SELECT * FROM parquet.`${src}/promotion`;
CREATE TABLE bench.${db}.reason USING iceberg TBLPROPERTIES (${props})
AS SELECT * FROM parquet.`${src}/reason`;
CREATE TABLE bench.${db}.ship_mode USING iceberg TBLPROPERTIES (${props})
AS SELECT * FROM parquet.`${src}/ship_mode`;
CREATE TABLE bench.${db}.store USING iceberg TBLPROPERTIES (${props})
AS SELECT * FROM parquet.`${src}/store`;
CREATE TABLE bench.${db}.store_returns USING iceberg TBLPROPERTIES (${props})
AS SELECT * FROM parquet.`${src}/store_returns`;
CREATE TABLE bench.${db}.store_sales USING iceberg TBLPROPERTIES (${props})
AS SELECT * FROM parquet.`${src}/store_sales`;
CREATE TABLE bench.${db}.time_dim USING iceberg TBLPROPERTIES (${props})
AS SELECT * FROM parquet.`${src}/time_dim`;
CREATE TABLE bench.${db}.warehouse USING iceberg TBLPROPERTIES (${props})
AS SELECT * FROM parquet.`${src}/warehouse`;
CREATE TABLE bench.${db}.web_page USING iceberg TBLPROPERTIES (${props})
AS SELECT * FROM parquet.`${src}/web_page`;
CREATE TABLE bench.${db}.web_returns USING iceberg TBLPROPERTIES (${props})
AS SELECT * FROM parquet.`${src}/web_returns`;
CREATE TABLE bench.${db}.web_sales USING iceberg TBLPROPERTIES (${props})
AS SELECT * FROM parquet.`${src}/web_sales`;
CREATE TABLE bench.${db}.web_site USING iceberg TBLPROPERTIES (${props})
AS SELECT * FROM parquet.`${src}/web_site`;
