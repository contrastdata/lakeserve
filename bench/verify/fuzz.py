"""Differential fuzzing: random queries run on Lakeserve and on Spark, and their results are
compared as compare.py compares them.

Queries are built from a dataset's schemas and from values sampled from its tables: filters
(comparisons, ranges, IN lists, null tests, LIKE, combined with AND, OR and NOT), expressions
(arithmetic, CASE, casts, date and string functions), joins along the foreign keys (inner, left,
semi and anti), aggregates with and without grouping and HAVING, ordered limits, and the first rows
of a table in the order of one column. Every query is deterministic: a LIMIT always follows an
ORDER BY over every output column, or one that ends with the table's key. Each query runs in a
session time zone drawn from TIME_ZONES, the same on both engines. A failure prints the query, its
time zone and the seed that generated it.

Datasets (DATASET):
  tpch   TPC-H (DATABASE lakeserve_tpch_sf1)
  tpcds  TPC-DS: its 24 tables and their foreign keys, many of them null (lakeserve_tpcds_sf1)
  edge   one table of values where answers tend to go wrong (lakeserve_verify.fuzz_edge_v1,
         created by Spark when missing): integers at their limits, NaN, infinities and -0.0,
         decimals at precision 38, empty, blank and non-ASCII strings, dates and timestamps at the
         ends of their ranges and around daylight-saving changes, binary, arrays, structs and
         maps; its queries add overflow under ANSI, invalid casts, NaN ordering and grouping, time
         zone conversions and functions of nested values.

A join that would multiply the rows past MAX_JOIN_ROWS, as two fact tables joined through a dimension
of a few rows do, is a semi join instead: Spark does not finish such a join in the time it has.

If Spark times out, retry with repartitioned inputs, and with `x NOT IN (SELECT ...)` as an equivalent
NOT EXISTS: Spark compares every pair of rows for a NOT IN that is part of a larger condition.
Ordered-limit retries disable whole-stage codegen.
The retry reads every row. A retry without an answer makes the run incomplete and exits nonzero.
Spark internal errors on the original query are skipped. A Lakeserve-only timeout fails. If
both engines exceeded their first deadlines, retry the original Lakeserve query once too. The CSV
records which engines needed a retry. A Lakeserve retry that times out still fails.

Usage: python fuzz.py [QUERIES] [SEED]   (defaults 200 and the current time)
Environment: LAKESERVE (sc://localhost:15002), SPARK (sc://localhost:15003), DATASET (tpch),
DATABASE (the dataset's), OUT (fuzz.csv), TIMEOUT (60), SPARK_TIMEOUT (defaults to TIMEOUT),
SPARK_RETRY_TIMEOUT (defaults to the greater of 600 seconds and SPARK_TIMEOUT),
LAKESERVE_RETRY_TIMEOUT (defaults to SPARK_RETRY_TIMEOUT), TIME_ZONES (UTC, America/Los_Angeles,
Asia/Kolkata, Australia/Lord_Howe, Pacific/Kiritimati), KNOWN (a regular expression: failures
whose detail matches it are known gaps, reported as "known" rather than failed).
"""

import csv
import os
import random
import re
import sys
import threading
import time

from pyspark.sql import SparkSession

from compare import compare, run

DATASET = os.environ.get("DATASET", "tpch")
DATABASE = os.environ.get("DATABASE", {"tpch": "lakeserve_tpch_sf1", "tpcds": "lakeserve_tpcds_sf1",
                                       "edge": "lakeserve_verify"}[DATASET])
TIME_ZONES = os.environ.get(
    "TIME_ZONES", "UTC America/Los_Angeles Asia/Kolkata Australia/Lord_Howe Pacific/Kiritimati").split()

# Foreign keys: (table, column) -> (table, column).
TPCH_JOINS = [
    (("lineitem", "l_orderkey"), ("orders", "o_orderkey")),
    (("lineitem", "l_partkey"), ("part", "p_partkey")),
    (("lineitem", "l_suppkey"), ("supplier", "s_suppkey")),
    (("orders", "o_custkey"), ("customer", "c_custkey")),
    (("partsupp", "ps_partkey"), ("part", "p_partkey")),
    (("partsupp", "ps_suppkey"), ("supplier", "s_suppkey")),
    (("customer", "c_nationkey"), ("nation", "n_nationkey")),
    (("supplier", "s_nationkey"), ("nation", "n_nationkey")),
    (("nation", "n_regionkey"), ("region", "r_regionkey")),
]
# The columns that identify a row of each table.
TPCH_KEYS = {"lineitem": ["l_orderkey", "l_linenumber"], "orders": ["o_orderkey"],
        "customer": ["c_custkey"], "part": ["p_partkey"], "partsupp": ["ps_partkey", "ps_suppkey"],
        "supplier": ["s_suppkey"], "nation": ["n_nationkey"], "region": ["r_regionkey"]}
# Tables by how often they are picked: small ones keep queries quick.
TPCH_WEIGHTS = {"lineitem": 2, "orders": 3, "customer": 3, "part": 3, "partsupp": 3, "supplier": 4,
                "nation": 4, "region": 2}


def _fk(*pairs):
    return [((a, b), (c, d)) for a, b, c, d in pairs]


TPCDS_JOINS = _fk(
    ("store_sales", "ss_sold_date_sk", "date_dim", "d_date_sk"),
    ("store_sales", "ss_sold_time_sk", "time_dim", "t_time_sk"),
    ("store_sales", "ss_item_sk", "item", "i_item_sk"),
    ("store_sales", "ss_customer_sk", "customer", "c_customer_sk"),
    ("store_sales", "ss_cdemo_sk", "customer_demographics", "cd_demo_sk"),
    ("store_sales", "ss_hdemo_sk", "household_demographics", "hd_demo_sk"),
    ("store_sales", "ss_addr_sk", "customer_address", "ca_address_sk"),
    ("store_sales", "ss_store_sk", "store", "s_store_sk"),
    ("store_sales", "ss_promo_sk", "promotion", "p_promo_sk"),
    ("store_returns", "sr_returned_date_sk", "date_dim", "d_date_sk"),
    ("store_returns", "sr_item_sk", "item", "i_item_sk"),
    ("store_returns", "sr_customer_sk", "customer", "c_customer_sk"),
    ("store_returns", "sr_store_sk", "store", "s_store_sk"),
    ("store_returns", "sr_reason_sk", "reason", "r_reason_sk"),
    ("catalog_sales", "cs_sold_date_sk", "date_dim", "d_date_sk"),
    ("catalog_sales", "cs_item_sk", "item", "i_item_sk"),
    ("catalog_sales", "cs_bill_customer_sk", "customer", "c_customer_sk"),
    ("catalog_sales", "cs_call_center_sk", "call_center", "cc_call_center_sk"),
    ("catalog_sales", "cs_catalog_page_sk", "catalog_page", "cp_catalog_page_sk"),
    ("catalog_sales", "cs_ship_mode_sk", "ship_mode", "sm_ship_mode_sk"),
    ("catalog_sales", "cs_warehouse_sk", "warehouse", "w_warehouse_sk"),
    ("catalog_sales", "cs_promo_sk", "promotion", "p_promo_sk"),
    ("catalog_returns", "cr_returned_date_sk", "date_dim", "d_date_sk"),
    ("catalog_returns", "cr_item_sk", "item", "i_item_sk"),
    ("catalog_returns", "cr_call_center_sk", "call_center", "cc_call_center_sk"),
    ("catalog_returns", "cr_reason_sk", "reason", "r_reason_sk"),
    ("web_sales", "ws_sold_date_sk", "date_dim", "d_date_sk"),
    ("web_sales", "ws_item_sk", "item", "i_item_sk"),
    ("web_sales", "ws_bill_customer_sk", "customer", "c_customer_sk"),
    ("web_sales", "ws_web_page_sk", "web_page", "wp_web_page_sk"),
    ("web_sales", "ws_web_site_sk", "web_site", "web_site_sk"),
    ("web_sales", "ws_ship_mode_sk", "ship_mode", "sm_ship_mode_sk"),
    ("web_sales", "ws_warehouse_sk", "warehouse", "w_warehouse_sk"),
    ("web_returns", "wr_returned_date_sk", "date_dim", "d_date_sk"),
    ("web_returns", "wr_item_sk", "item", "i_item_sk"),
    ("web_returns", "wr_web_page_sk", "web_page", "wp_web_page_sk"),
    ("web_returns", "wr_reason_sk", "reason", "r_reason_sk"),
    ("inventory", "inv_date_sk", "date_dim", "d_date_sk"),
    ("inventory", "inv_item_sk", "item", "i_item_sk"),
    ("inventory", "inv_warehouse_sk", "warehouse", "w_warehouse_sk"),
    ("customer", "c_current_addr_sk", "customer_address", "ca_address_sk"),
    ("customer", "c_current_cdemo_sk", "customer_demographics", "cd_demo_sk"),
    ("customer", "c_current_hdemo_sk", "household_demographics", "hd_demo_sk"),
    ("household_demographics", "hd_income_band_sk", "income_band", "ib_income_band_sk"),
    ("promotion", "p_item_sk", "item", "i_item_sk"),
)
TPCDS_KEYS = {
    "store_sales": ["ss_item_sk", "ss_ticket_number"], "store_returns": ["sr_item_sk", "sr_ticket_number"],
    "catalog_sales": ["cs_item_sk", "cs_order_number"], "catalog_returns": ["cr_item_sk", "cr_order_number"],
    "web_sales": ["ws_item_sk", "ws_order_number"], "web_returns": ["wr_item_sk", "wr_order_number"],
    "inventory": ["inv_date_sk", "inv_item_sk", "inv_warehouse_sk"], "date_dim": ["d_date_sk"],
    "time_dim": ["t_time_sk"], "item": ["i_item_sk"], "customer": ["c_customer_sk"],
    "customer_address": ["ca_address_sk"], "customer_demographics": ["cd_demo_sk"],
    "household_demographics": ["hd_demo_sk"], "income_band": ["ib_income_band_sk"],
    "store": ["s_store_sk"], "promotion": ["p_promo_sk"], "warehouse": ["w_warehouse_sk"],
    "call_center": ["cc_call_center_sk"], "web_site": ["web_site_sk"], "web_page": ["wp_web_page_sk"],
    "catalog_page": ["cp_catalog_page_sk"], "ship_mode": ["sm_ship_mode_sk"], "reason": ["r_reason_sk"],
}
# Facts are millions of rows at SF1 (inventory 12M): picked less often than dimensions.
TPCDS_WEIGHTS = {
    "store_sales": 2, "store_returns": 2, "catalog_sales": 1, "catalog_returns": 2, "web_sales": 1,
    "web_returns": 2, "inventory": 1, "date_dim": 3, "time_dim": 2, "item": 3, "customer": 3,
    "customer_address": 3, "customer_demographics": 1, "household_demographics": 3,
    "income_band": 2, "store": 3, "promotion": 3, "warehouse": 3, "call_center": 3, "web_site": 3,
    "web_page": 3, "catalog_page": 2, "ship_mode": 3, "reason": 3,
}

# The edge table: (column, type, values). Rows take each column's values in turn, so that every
# value meets many others; the id is the key.
EDGE_TABLE = "fuzz_edge_v1"
EDGE_ROWS = 96
INT_EDGES = [None, 0, 1, -1, 7, -7, 100, 2147483647, -2147483648, 2147483646, 65536, -65536]
LONG_EDGES = [None, 0, -1, 1, 9223372036854775807, -9223372036854775808, 4294967296, 1000000007,
              -1000000007, 86400000000]
DOUBLE_EDGES = [None, 0.0, -0.0, 1.5, -2.25, float("nan"), float("inf"), float("-inf"), 1e308,
                -1e308, 5e-324, 0.1, 1 / 3, 123456789.987654321]
DECIMAL_EDGES = [None, "0", "-0.0000000001", "1.5", "99999999999999999999999999.9999999999",
                 "-99999999999999999999999999.9999999999", "12345678901234567890.1234567890",
                 "0.3333333333", "-1"]
SMALL_DECIMAL_EDGES = [None, "0", "999.99", "-999.99", "0.01", "-0.01", "123.45", "500.00"]
STRING_EDGES = [None, "", " ", "  padded  ", "a", "A", "abc", "ABC", "Ünïcødé ✓", "日本語テキスト",
                "emoji 😀 x", "ß", "İstanbul", "tab\tsep", "50% off_now", "it's", "back\\slash",
                "NaN", "-12", "3.5e2", "2024-02-29", "2024-03-10 02:30:00", "true", "nUlL"]
DATE_EDGES = [None, "0001-01-01", "9999-12-31", "1970-01-01", "1969-12-31", "2000-02-29",
              "2024-02-29", "1582-10-15", "1582-10-04", "2024-03-10", "2024-11-03", "1900-01-01"]
TIMESTAMP_EDGES = [None, "1970-01-01 00:00:00", "2024-03-10 02:30:00", "2024-03-10 10:30:00",
                   "2024-11-03 01:30:00", "2024-11-03 08:59:59.999999", "1900-01-01 00:00:00",
                   "0001-01-01 00:00:00", "9999-12-31 23:59:59.999999", "2000-02-29 12:00:00.5",
                   "2038-01-19 03:14:08", "1969-12-31 23:59:59.999999"]
BINARY_EDGES = [None, "", "00", "FF", "C328", "E29C93", "DEADBEEF", "414243"]
ARRAY_EDGES = [None, "array()", "array(1)", "array(1, NULL, 3)", "array(NULL)",
               "array(2147483647, 1)", "array(-1, -1, 5, 0)", "array(3, 2, 1)"]
STRUCT_EDGES = [None, "named_struct('a', 1, 'b', 'x')", "named_struct('a', NULL, 'b', NULL)",
                "named_struct('a', -2147483648, 'b', '')", "named_struct('a', 7, 'b', 'Ünï')"]
MAP_EDGES = [None, "map()", "map('k', 1)", "map('k', NULL, 'z', 2)", "map('a', 1, 'b', 2, 'c', 3)"]
EDGE_COLUMNS = [
    ("i", "INT", INT_EDGES), ("l", "BIGINT", LONG_EDGES), ("f", "DOUBLE", DOUBLE_EDGES),
    ("d38", "DECIMAL(38,10)", DECIMAL_EDGES), ("d5", "DECIMAL(5,2)", SMALL_DECIMAL_EDGES),
    ("s", "STRING", STRING_EDGES), ("dt", "DATE", DATE_EDGES), ("ts", "TIMESTAMP", TIMESTAMP_EDGES),
    ("tsn", "TIMESTAMP_NTZ", TIMESTAMP_EDGES), ("b", "BOOLEAN", [None, True, False]),
    ("bin", "BINARY", BINARY_EDGES), ("arr", "ARRAY<INT>", ARRAY_EDGES),
    ("st", "STRUCT<a: INT, b: STRING>", STRUCT_EDGES), ("mp", "MAP<STRING, INT>", MAP_EDGES),
]

DATASETS = {
    "tpch": (TPCH_JOINS, TPCH_KEYS, TPCH_WEIGHTS),
    "tpcds": (TPCDS_JOINS, TPCDS_KEYS, TPCDS_WEIGHTS),
    "edge": ([], {EDGE_TABLE: ["id"]}, {EDGE_TABLE: 1}),
}
JOINS, KEYS, WEIGHTS = DATASETS[DATASET]
# By this estimate, Spark finished every join of up to 5e8 rows, and not two of the three of 5e10 or more.
MAX_JOIN_ROWS = 1e9


def edge_literal(value, sql_type):
    """A value of the edge table as Spark SQL."""
    if value is None:
        return f"CAST(NULL AS {sql_type})"
    if sql_type == "DOUBLE":
        if value != value:
            return "CAST('NaN' AS DOUBLE)"
        if value in (float("inf"), float("-inf")):
            return f"CAST('{'-' if value < 0 else ''}Infinity' AS DOUBLE)"
        return f"CAST({value!r} AS DOUBLE)"
    if sql_type.startswith("DECIMAL"):
        return f"CAST('{value}' AS {sql_type})"
    if sql_type == "STRING":
        return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"
    if sql_type == "DATE":
        return f"DATE '{value}'"
    if sql_type == "TIMESTAMP":
        return f"TIMESTAMP '{value}'"
    if sql_type == "TIMESTAMP_NTZ":
        return f"TIMESTAMP_NTZ '{value}'"
    if sql_type == "BINARY":
        return f"X'{value}'"
    if sql_type == "BOOLEAN":
        return "TRUE" if value else "FALSE"
    if sql_type.startswith(("ARRAY", "STRUCT", "MAP")):
        return f"CAST({value} AS {sql_type})"
    return str(value)


# Expressions of an edge column by its type: (form, kind of the result). {c} is the column and {v}
# one of its values.
EDGE_FORMS = {
    "integer": [
        ("{c} + {c}", "int"), ("{c} * 1000003", "int"), ("-{c}", "int"), ("abs({c})", "int"),
        ("{c} - {v}", "int"), ("{c} DIV {v}", "int"), ("{c} % {v}", "int"), ("pmod({c}, 7)", "int"),
        ("{c} / {v}", "num"), ("CAST({c} AS TINYINT)", "int"), ("CAST({c} AS SMALLINT)", "int"),
        ("try_add({c}, {c})", "int"), ("try_multiply({c}, 1000003)", "int"), ("{c} & 255", "int"),
        ("shiftleft({c}, 3)", "int"), ("shiftright({c}, 2)", "int"), ("bit_count({c})", "int"),
        ("CAST({c} AS STRING)", "str"), ("CAST({c} AS DOUBLE)", "num"),
        ("CAST({c} AS DECIMAL(10, 2))", "num"), ("hex({c})", "str"), ("conv(CAST({c} AS STRING), 10, 16)", "str"),
        ("{c} = {v}", "bool"), ("{c} <=> {v}", "bool"),
    ],
    "double": [
        ("{c} / {v}", "num"), ("round({c}, 2)", "num"), ("bround({c}, 1)", "num"), ("floor({c})", "int"),
        ("ceil({c})", "int"), ("CAST({c} AS INT)", "int"), ("CAST({c} AS BIGINT)", "int"),
        ("CAST({c} AS DECIMAL(38, 4))", "num"), ("CAST({c} AS STRING)", "str"), ("isnan({c})", "bool"),
        ("nanvl({c}, -1.0)", "num"), ("{c} * {c}", "num"), ("sqrt(abs({c}))", "num"), ("signum({c})", "num"),
        ("greatest({c}, 0.5)", "num"), ("least({c}, {v})", "num"), ("try_divide({c}, 0)", "num"),
        ("{c} = CAST('NaN' AS DOUBLE)", "bool"), ("{c} > {v}", "bool"), ("{c} = 0.0", "bool"),
    ],
    "decimal": [
        ("{c} * {c}", "num"), ("{c} + {c}", "num"), ("{c} / 3", "num"), ("round({c}, 3)", "num"),
        ("CAST({c} AS INT)", "int"), ("CAST({c} AS DOUBLE)", "num"), ("CAST({c} AS DECIMAL(5, 1))", "num"),
        ("try_cast({c} AS DECIMAL(5, 1))", "num"), ("{c} % 7", "num"), ("abs({c})", "num"), ("-{c}", "num"),
        ("CAST({c} AS STRING)", "str"), ("{c} - {v}", "num"), ("floor({c})", "num"),
    ],
    "string": [
        ("upper({c})", "str"), ("lower({c})", "str"), ("initcap({c})", "str"), ("length({c})", "int"),
        ("octet_length({c})", "int"), ("bit_length({c})", "int"), ("reverse({c})", "str"),
        ("lpad({c}, 12, '*')", "str"), ("rpad({c}, 3, '.')", "str"), ("trim({c})", "str"),
        ("ltrim({c})", "str"), ("rtrim({c})", "str"), ("substring({c}, -3, 2)", "str"),
        ("substring({c}, 2)", "str"), ("instr({c}, 'a')", "int"), ("locate('a', {c}, 2)", "int"),
        ("replace({c}, 'a', 'Z')", "str"), ("split_part({c}, ' ', 1)", "str"),
        ("regexp_replace({c}, '[aeiou]', '#')", "str"), ("concat_ws('|', {c}, {c})", "str"),
        ("repeat({c}, 2)", "str"), ("left({c}, 2)", "str"), ("right({c}, 2)", "str"), ("ascii({c})", "int"),
        ("translate({c}, 'abc', 'xyz')", "str"), ("try_cast({c} AS INT)", "int"), ("CAST({c} AS INT)", "int"),
        ("try_cast({c} AS DOUBLE)", "num"), ("try_cast({c} AS DATE)", "date"),
        ("try_cast({c} AS TIMESTAMP)", "other"), ("md5({c})", "str"), ("sha2({c}, 256)", "str"),
        ("crc32(CAST({c} AS BINARY))", "int"), ("levenshtein({c}, 'abc')", "int"),
        ("format_string('%s-%d', {c}, 1)", "str"), ("{c} || '!'", "str"), ("startswith({c}, 'a')", "bool"),
        ("contains({c}, 'a')", "bool"), ("regexp_extract({c}, '(\\\\d+)', 1)", "str"),
        ("{c} < 'b'", "bool"), ("{c} ILIKE '%a%'", "bool"), ("{c} RLIKE '^[a-z]+$'", "bool"),
    ],
    "date": [
        ("date_add({c}, 1)", "date"), ("add_months({c}, 1)", "date"), ("last_day({c})", "date"),
        ("next_day({c}, 'MO')", "date"), ("datediff({c}, DATE '2000-01-01')", "int"),
        ("date_format({c}, 'yyyy-MM-dd EEE')", "str"), ("CAST({c} AS TIMESTAMP)", "other"),
        ("CAST({c} AS STRING)", "str"), ("weekofyear({c})", "int"), ("dayofyear({c})", "int"),
        ("dayofweek({c})", "int"), ("trunc({c}, 'MM')", "date"), ("year({c})", "int"),
        ("quarter({c})", "int"), ("unix_date({c})", "int"), ("{c} > {v}", "bool"),
    ],
    "timestamp": [
        ("hour({c})", "int"), ("minute({c})", "int"), ("second({c})", "int"),
        ("date_trunc('HOUR', {c})", "other"), ("to_date({c})", "date"), ("unix_timestamp({c})", "int"),
        ("unix_micros({c})", "int"), ("from_utc_timestamp({c}, 'America/New_York')", "other"),
        ("to_utc_timestamp({c}, 'Asia/Kolkata')", "other"),
        ("date_format({c}, 'yyyy-MM-dd HH:mm:ss.SSS')", "str"), ("CAST({c} AS STRING)", "str"),
        ("CAST({c} AS TIMESTAMP_NTZ)", "other"), ("CAST({c} AS DATE)", "date"),
        ("{c} + INTERVAL 1 DAY", "other"), ("{c} - INTERVAL 90 MINUTES", "other"),
        ("timestampadd(HOUR, 3, {c})", "other"),
        ("timestampdiff(MINUTE, {c}, TIMESTAMP '2024-01-01 00:00:00')", "int"),
        ("CAST({c} AS BIGINT)", "int"), ("{c} > {v}", "bool"), ("dayofweek({c})", "int"),
    ],
    "timestamp_ntz": [
        ("hour({c})", "int"), ("date_trunc('DAY', {c})", "other"), ("to_date({c})", "date"),
        ("CAST({c} AS STRING)", "str"), ("CAST({c} AS TIMESTAMP)", "other"), ("CAST({c} AS DATE)", "date"),
        ("{c} + INTERVAL 1 DAY", "other"), ("timestampadd(MONTH, 1, {c})", "other"),
        ("date_format({c}, 'yyyy-MM-dd HH:mm')", "str"), ("{c} > {v}", "bool"),
    ],
    "boolean": [
        ("NOT {c}", "bool"), ("CAST({c} AS INT)", "int"), ("CAST({c} AS STRING)", "str"),
        ("{c} OR NULL", "bool"), ("coalesce({c}, false)", "bool"), ("{c} AND {v}", "bool"),
    ],
    "binary": [
        ("hex({c})", "str"), ("length({c})", "int"), ("base64({c})", "str"), ("CAST({c} AS STRING)", "str"),
        ("substr({c}, 2, 1)", "other"), ("concat({c}, X'00')", "other"), ("md5({c})", "str"),
        ("crc32({c})", "int"), ("{c} = {v}", "bool"),
    ],
    "array": [
        ("size({c})", "int"), ("cardinality({c})", "int"), ("element_at({c}, 1)", "int"), ("{c}[0]", "int"),
        ("try_element_at({c}, 2)", "int"), ("array_contains({c}, 1)", "bool"), ("array_max({c})", "int"),
        ("array_min({c})", "int"), ("array_sort({c})", "other"), ("sort_array({c}, false)", "other"),
        ("array_distinct({c})", "other"), ("array_position({c}, 1)", "int"), ("array_remove({c}, 1)", "other"),
        ("slice({c}, 1, 2)", "other"), ("concat({c}, array(9))", "other"), ("array_join({c}, ',')", "str"),
        ("array_join({c}, ',', 'null')", "str"), ("transform({c}, x -> x + 1)", "other"),
        ("filter({c}, x -> x > 0)", "other"), ("aggregate({c}, 0L, (a, x) -> a + coalesce(x, 0))", "int"),
        ("exists({c}, x -> x IS NULL)", "bool"), ("forall({c}, x -> x > 0)", "bool"), ("reverse({c})", "other"),
        ("flatten(array({c}, {c}))", "other"), ("CAST({c} AS ARRAY<STRING>)", "other"), ("to_json({c})", "str"),
        ("array_union({c}, array(1))", "other"), ("arrays_overlap({c}, array(1, 3))", "bool"),
    ],
    "struct": [
        ("{c}.a", "int"), ("{c}.b", "str"), ("to_json({c})", "str"), ("{c} IS NULL", "bool"),
        ("CAST({c}.a AS STRING)", "str"), ("{c} = named_struct('a', 1, 'b', 'x')", "bool"),
    ],
    "map": [
        ("size({c})", "int"), ("{c}['k']", "int"), ("element_at({c}, 'k')", "int"), ("map_keys({c})", "other"),
        ("map_values({c})", "other"), ("map_contains_key({c}, 'k')", "bool"), ("to_json({c})", "str"),
        ("map_entries({c})", "other"), ("cardinality({c})", "int"),
    ],
}


def edge_family(type_name):
    """The EDGE_FORMS key of a column type."""
    for prefix, family in (("int", "integer"), ("bigint", "integer"), ("decimal", "decimal"),
                           ("array", "array"), ("struct", "struct"), ("map", "map")):
        if type_name.startswith(prefix):
            return family
    return type_name


def ensure_edge_table(spark):
    """Creates the edge table with Spark (in UTC) unless it exists."""
    name = f"{DATABASE}.{EDGE_TABLE}"
    if spark.catalog.tableExists(name):
        return
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DATABASE}")
    columns = ", ".join(f"{c} {t}" for c, t, _ in EDGE_COLUMNS)
    spark.sql(f"CREATE TABLE {name} (id BIGINT, {columns}) USING iceberg")
    rows = []
    for row in range(EDGE_ROWS):
        # Column k takes value (row * (k + 1) + row // len(values)) of its list, so that rows
        # pair values differently in each column.
        values = [edge_literal(vals[(row * (k + 1) + row // len(vals)) % len(vals)], t)
                  for k, (_, t, vals) in enumerate(EDGE_COLUMNS)]
        rows.append(f"({row}, {', '.join(values)})")
    spark.sql(f"INSERT INTO {name} VALUES {', '.join(rows)}")


class Schema:
    def __init__(self, spark):
        self.columns = {}  # table -> [(name, kind)]
        self.types = {}  # (table, column) -> Spark type name
        self.samples = {}  # (table, column) -> [values]
        self.literals = {}  # (table, column) -> [values as SQL]
        self.rows = {}  # table -> number of rows
        if DATASET == "edge":
            ensure_edge_table(spark)
            self.rows[EDGE_TABLE] = EDGE_ROWS
            self.columns[EDGE_TABLE] = [("id", "int")] + [(c, kind(t.lower())) for c, t, _ in EDGE_COLUMNS]
            self.types[(EDGE_TABLE, "id")] = "bigint"
            self.samples[(EDGE_TABLE, "id")] = list(range(EDGE_ROWS))
            self.literals[(EDGE_TABLE, "id")] = [str(i) for i in range(EDGE_ROWS)]
            for c, t, values in EDGE_COLUMNS:
                self.types[(EDGE_TABLE, c)] = t.lower().replace(" ", "")
                present = [v for v in values if v is not None]
                self.samples[(EDGE_TABLE, c)] = present
                self.literals[(EDGE_TABLE, c)] = [edge_literal(v, t) for v in present]
            return
        for table in WEIGHTS:
            self.rows[table] = spark.table(f"{DATABASE}.{table}").count()
            fields = spark.table(f"{DATABASE}.{table}").schema.fields
            self.columns[table] = [(f.name, kind(f.dataType.simpleString())) for f in fields]
            for f in fields:
                self.types[(table, f.name)] = f.dataType.simpleString()
            rows = spark.sql(f"SELECT * FROM {DATABASE}.{table} LIMIT 500").collect()
            for i, (name, k) in enumerate(self.columns[table]):
                values = [r[i] for r in rows if r[i] is not None]
                self.samples[(table, name)] = values or [None]
                self.literals[(table, name)] = [literal(v, k) for v in values] or ["NULL"]


def kind(type_name):
    if type_name.startswith("decimal") or type_name in ("double", "float"):
        return "num"
    if type_name in ("int", "bigint", "smallint", "tinyint"):
        return "int"
    if type_name == "date":
        return "date"
    if type_name == "string":
        return "str"
    if type_name == "boolean":
        return "bool"
    if type_name.startswith("map"):
        return "map"
    return "other"


def literal(value, k):
    if value is None:
        return "NULL"
    if k == "str":
        return "'" + str(value).replace("'", "''") + "'"
    if k == "date":
        return f"DATE '{value.isoformat()}'"
    return str(value)


def not_in(value, column, source):
    """`value NOT IN (SELECT column FROM source)`, NULL where that is NULL, which Spark can run as a
    hash join wherever it stands."""
    return (f"(NOT EXISTS (SELECT 1 FROM {source} AND {column} = {value}) "
            f"AND CASE WHEN (SELECT COUNT(*) FROM {source}) = 0 THEN true "
            f"WHEN {value} IS NULL OR (SELECT COUNT(*) FROM {source} AND {column} IS NULL) > 0 "
            f"THEN CAST(NULL AS BOOLEAN) ELSE true END)")


class Generator:
    def __init__(self, schema, rng, partitions=None, legacy_decimal_sign=False, edge_view=None):
        self.schema = schema
        self.rng = rng
        self.partitions = partitions
        self.legacy_decimal_sign = legacy_decimal_sign
        self.edge_view = edge_view

    def relation(self, table):
        name = self.edge_view if table == EDGE_TABLE and self.edge_view else f"{DATABASE}.{table}"
        if self.partitions is None:
            return name
        return f"(SELECT /*+ REPARTITION({self.partitions}) */ * FROM {name})"

    def pick(self, items):
        return self.rng.choice(items)

    def column(self, scope, kinds=None):
        """A (qualified name, kind, table, column) from the tables in scope."""
        candidates = [
            (f"{alias}.{name}", k, table, name)
            for alias, table in scope
            for name, k in self.schema.columns[table]
            if kinds is None or k in kinds
        ]
        return self.pick(candidates) if candidates else None

    def value(self, table, column, k):
        return self.pick(self.schema.literals[(table, column)])

    def decimal_sign(self, col, dtype, form):
        # SPARK-45438: old Spark rounds wide decimals on negation. The default
        # engine result is exact. Preserve its precision in the reference SQL.
        if (self.legacy_decimal_sign and dtype.startswith("decimal(")
                and int(dtype.removeprefix("decimal(").split(",")[0]) > 34):
            text = f"CAST({col} AS STRING)"
            signed = (f"regexp_replace(concat('-', {text}), '^--', '')" if form == "-{c}"
                      else f"regexp_replace({text}, '^-', '')")
            return f"CAST({signed} AS {dtype})"
        return form.format(c=col)

    def edge_scalar(self, scope, kinds):
        """An expression of one edge column in one of `kinds`, or None."""
        columns = [(f"{alias}.{name}", table, name) for alias, table in scope
                   for name, _ in self.schema.columns[table]]
        self.rng.shuffle(columns)
        for col, table, name in columns:
            dtype = self.schema.types[(table, name)]
            family = edge_family(dtype)
            forms = [(form, k) for form, k in EDGE_FORMS.get(family, [])
                     if k in kinds]
            if forms:
                form, k = self.pick(forms)
                value = self.value(table, name, None)
                if form in ("abs({c})", "-{c}"):
                    return self.decimal_sign(col, dtype, form), k
                return form.format(c=col, v=value), k
        return None

    def scalar(self, scope, kinds=("num", "int", "date", "str")):
        """An expression and its kind."""
        if DATASET == "edge" and self.rng.random() < 0.7:
            found = self.edge_scalar(scope, kinds)
            if found:
                return found
        col, k, table, name = self.column(scope, kinds)
        roll = self.rng.random()
        if k in ("num", "int") and roll < 0.25:
            other, ok, *_ = self.column(scope, ("num", "int"))
            op = self.pick(["+", "-", "*"])
            return f"({col} {op} {other})", "num"
        if k in ("num", "int") and roll < 0.35:
            return f"({col} * {self.rng.randint(-3, 7)})", k
        if k == "date" and roll < 0.3 and "int" in kinds:
            return self.pick([f"year({col})", f"month({col})", f"dayofweek({col})"]), "int"
        if k == "str" and roll < 0.3:
            forms = [
                (f"substring({col}, 1, {self.rng.randint(1, 4)})", "str"),
                (f"upper({col})", "str"),
                (f"length({col})", "int"),
            ]
            return self.pick([(expr, ek) for expr, ek in forms if ek in kinds])
        if roll < 0.5:
            v = self.value(table, name, k)
            forms = {
                "num": [(f"ROUND({col}, {self.rng.randint(0, 2)})", "num"), (self.decimal_sign(col, self.schema.types[(table, name)], "ABS({c})"), "num"),
                        (f"COALESCE(NULLIF({col}, {v}), 0)", "num")],
                "int": [(f"ABS({col})", "int"), (f"COALESCE(NULLIF({col}, {v}), -1)", "int"),
                        (f"CAST({col} AS STRING)", "str")],
                "date": [(f"date_add({col}, {self.rng.randint(-40, 40)})", "date"),
                         (f"datediff({col}, {v})", "int"), (f"date_trunc('MONTH', {col})", "other")],
                "str": [(f"concat({col}, '-', {v})", "str"), (f"trim({col})", "str"),
                        (f"COALESCE(NULLIF({col}, {v}), 'none')", "str")],
            }.get(k, [])
            forms = [(expr, ek) for expr, ek in forms if ek in kinds]
            if forms:
                return self.pick(forms)
        if roll < 0.6:
            cond = self.predicate(scope, depth=1)
            other = self.value(table, name, k)
            return f"CASE WHEN {cond} THEN {col} ELSE {other} END", k
        return col, k

    def predicate(self, scope, depth=0):
        roll = self.rng.random()
        if depth < 2 and roll < 0.2:
            op = self.pick(["AND", "OR"])
            return f"({self.predicate(scope, depth + 1)} {op} {self.predicate(scope, depth + 1)})"
        if depth < 2 and roll < 0.25:
            return f"NOT ({self.predicate(scope, depth + 1)})"
        if depth < 2 and self.rng.random() < 0.12:
            subquery = self.subquery_predicate(scope)
            if subquery:
                return subquery
        if DATASET == "edge" and self.rng.random() < 0.4:
            found = self.edge_scalar(scope, ("bool",))
            if found:
                return found[0]
        col, k, table, name = self.column(scope, ("num", "int", "date", "str"))
        v = lambda: self.value(table, name, k)  # noqa: E731
        form = self.rng.random()
        if form < 0.4:
            return f"{col} {self.pick(['=', '<>', '<', '<=', '>', '>='])} {v()}"
        if form < 0.55:
            return f"{col} BETWEEN {v()} AND {v()}"
        if form < 0.7:
            values = ", ".join(v() for _ in range(self.rng.randint(1, 5)))
            return f"{col} {self.pick(['IN', 'NOT IN'])} ({values})"
        if form < 0.78:
            return f"{col} IS {self.pick(['NULL', 'NOT NULL'])}"
        if k == "str" and form < 0.9:
            sample = str(self.pick(self.schema.samples[(table, name)]) or "")
            piece = sample[: self.rng.randint(1, 3)].replace("'", "''")
            return f"{col} {self.pick(['LIKE', 'NOT LIKE'])} '{self.pick([piece + '%', '%' + piece + '%'])}'"
        return f"{col} {self.pick(['=', '<', '>='])} {v()}"

    def subquery_predicate(self, scope):
        """IN, EXISTS or a scalar comparison against a subquery along a foreign key."""
        tables = {t: alias for alias, t in scope}
        edges = [(a, b) for a, b in JOINS if a[0] in tables] + [(b, a) for a, b in JOINS if b[0] in tables]
        if not edges:
            return None
        (have_table, have_col), (other, other_col) = self.pick(edges)
        outer = f"{tables[have_table]}.{have_col}"
        inner_scope = [("s", other)]
        where = self.predicate(inner_scope, depth=2)
        form = self.rng.random()
        if form < 0.4:
            negated = self.pick(["", "NOT "])
            if negated and self.partitions is not None:
                return not_in(outer, f"s.{other_col}", f"{self.relation(other)} s WHERE ({where})")
            return f"{outer} {negated}IN (SELECT s.{other_col} FROM {self.relation(other)} s WHERE {where})"
        if form < 0.8:
            negated = self.pick(["", "NOT "])
            return (f"{negated}EXISTS (SELECT 1 FROM {self.relation(other)} s "
                    f"WHERE s.{other_col} = {outer} AND {where})")
        col, k, *_ = self.column(inner_scope, ("num", "int"))
        if col is None:
            return None
        outer_col, *_ = self.column(scope, ("num", "int"))
        fn = self.pick(["AVG", "MIN", "MAX", "COUNT"])
        return (f"{outer_col} {self.pick(['<', '>='])} "
                f"(SELECT {fn}({col}) FROM {self.relation(other)} s WHERE {where})")

    def from_clause(self):
        """The FROM clause and the (alias, table) pairs whose columns are in scope."""
        tables = list(WEIGHTS)
        first = self.rng.choices(tables, weights=[WEIGHTS[t] for t in tables])[0]
        scope = [("t0", first)]
        sql = f"{self.relation(first)} t0"
        rows = self.schema.rows[first]
        for i in range(1, self.rng.choice([1, 1, 2, 2, 3])):
            # Foreign keys from a table in scope to one that is not, either way round. Semi and
            # anti joins bring no columns into scope.
            joined = {t for _, t in scope}
            edges = [(a, b) for a, b in JOINS if a[0] in joined and b[0] not in joined]
            edges += [(b, a) for a, b in JOINS if b[0] in joined and a[0] not in joined]
            if not edges:
                break
            (have_table, have_col), (new_table, new_col) = self.pick(edges)
            have_alias = next(al for al, t in scope if t == have_table)
            alias = f"t{i}"
            join = self.pick(["JOIN", "JOIN", "LEFT JOIN", "LEFT SEMI JOIN", "LEFT ANTI JOIN"])
            if "SEMI" not in join and "ANTI" not in join and ((new_table, new_col), (have_table, have_col)) in JOINS:
                # Each row of the referenced table meets the rows that refer to it.
                fan_out = max(1, self.schema.rows[new_table] / max(1, self.schema.rows[have_table]))
                if rows * fan_out > MAX_JOIN_ROWS:
                    join = "LEFT SEMI JOIN"
                else:
                    rows *= fan_out
            on = f"{have_alias}.{have_col} = {alias}.{new_col}"
            if self.rng.random() < 0.3:
                on += f" AND {self.predicate([(alias, new_table)])}"
            sql += f" {join} {self.relation(new_table)} {alias} ON {on}"
            if "SEMI" not in join and "ANTI" not in join:
                scope.append((alias, new_table))
        return sql, scope

    def top_rows(self):
        """The first whole rows of a table in the order of one of its columns, then its key."""
        tables = list(WEIGHTS)
        table = self.rng.choices(tables, weights=[WEIGHTS[t] for t in tables])[0]
        scope = [("t0", table)]
        where = f" WHERE {self.predicate(scope)}" if self.rng.random() < 0.5 else ""
        col, *_ = self.column(scope, ("num", "int", "date", "str"))
        order = ", ".join([col + self.pick(["", " DESC"])] + [f"t0.{key}" for key in KEYS[table]])
        return (f"SELECT * FROM {self.relation(table)} t0{where} "
                f"ORDER BY {order} LIMIT {self.rng.randint(1, 100)}")

    def query(self):
        if self.rng.random() < 0.1:
            return self.top_rows()
        source, scope = self.from_clause()
        where = f" WHERE {self.predicate(scope)}" if self.rng.random() < 0.8 else ""
        if self.rng.random() < 0.65:
            keys = [self.scalar(scope, ("int", "str", "date") + (("num", "bool") if DATASET == "edge" else ()))[0]
                    for _ in range(self.rng.choice([0, 1, 1, 2]))]
            aggs = []
            for _ in range(self.rng.randint(1, 3)):
                expr, k = self.scalar(scope, ("num", "int"))
                fn = self.pick(["SUM", "MIN", "MAX", "AVG", "COUNT", "COUNT(DISTINCT"])
                aggs.append(f"{fn} {expr})" if fn.endswith("DISTINCT") else f"{fn}({expr})")
            if self.rng.random() < 0.3:
                aggs.append("COUNT(*)")
            select = ", ".join(keys + aggs)
            group = f" GROUP BY {', '.join(keys)}" if keys else ""
            having = ""
            if keys and self.rng.random() < 0.25:
                having = f" HAVING COUNT(*) {self.pick(['>', '<='])} {self.rng.randint(1, 20)}"
            outputs = len(keys) + len(aggs)
            order = ", ".join(str(i) for i in range(1, outputs + 1))
            limit = f" ORDER BY {order} LIMIT {self.rng.randint(1, 50)}" if keys and self.rng.random() < 0.4 else ""
            return f"SELECT {select} FROM {source}{where}{group}{having}{limit}"
        kinds = ("num", "int", "date", "str") + (("bool", "other") if DATASET == "edge" else ())
        outputs = [self.scalar(scope, kinds)[0] for _ in range(self.rng.randint(1, 4))]
        if self.rng.random() < 0.2:
            part, _ = self.scalar(scope, ("int", "str", "date"))
            value, _ = self.scalar(scope, ("num", "int"))
            outputs.append(self.pick([
                f"SUM({value}) OVER (PARTITION BY {part})",
                f"COUNT(*) OVER (PARTITION BY {part})",
                f"RANK() OVER (PARTITION BY {part} ORDER BY {value})",
                # The default frame takes peers with the current row: deterministic under ties.
                f"SUM({value}) OVER (PARTITION BY {part} ORDER BY {value})",
            ]))
        order = ", ".join(str(i) for i in range(1, len(outputs) + 1))
        distinct = "DISTINCT " if self.rng.random() < 0.2 else ""
        return (f"SELECT {distinct}{', '.join(outputs)} FROM {source}{where} "
                f"ORDER BY {order} LIMIT {self.rng.randint(1, 100)}")


class Timeout(Exception):
    pass


def timed_run(session, sql, timeout):
    """compare.run, interrupting the session's queries after `timeout` seconds."""
    expired = threading.Event()

    def interrupt():
        expired.set()
        session.interruptAll()

    timer = threading.Timer(timeout, interrupt)
    timer.start()
    try:
        return run(session, sql, edge=DATASET == "edge")
    except Exception:
        if expired.is_set():
            raise Timeout() from None
        raise
    finally:
        timer.cancel()
        # A late interrupt on this session must finish before its next query starts.
        timer.join()


def run_reference_retry(spark, sql, timeout):
    # The generator puts an ordered LIMIT at the end of the statement. Its input
    # can fan out enough to exhaust the heap in a generated join pipeline.
    if not re.search(r" LIMIT [0-9]+$", sql):
        return timed_run(spark, sql, timeout)
    codegen = spark.conf.get("spark.sql.codegen.wholeStage")
    spark.conf.set("spark.sql.codegen.wholeStage", "false")
    try:
        return timed_run(spark, sql, timeout)
    finally:
        spark.conf.set("spark.sql.codegen.wholeStage", codegen)


def main():
    count = int(sys.argv[1]) if len(sys.argv) > 1 else 200
    timeout = float(os.environ.get("TIMEOUT", "60"))
    spark_timeout = float(os.environ.get("SPARK_TIMEOUT", timeout))
    retry_timeout = float(os.environ.get("SPARK_RETRY_TIMEOUT", max(600, spark_timeout)))
    lakeserve_retry_timeout = float(os.environ.get("LAKESERVE_RETRY_TIMEOUT", retry_timeout))
    seed = int(sys.argv[2]) if len(sys.argv) > 2 else int(time.time())
    lakeserve = SparkSession.builder.remote(os.environ.get("LAKESERVE", "sc://localhost:15002")).create()
    spark = SparkSession.builder.remote(os.environ.get("SPARK", "sc://localhost:15003")).create()
    schema = Schema(spark)
    legacy_decimal_sign = DATASET == "edge" and not spark.sql(
        "SELECT abs(CAST('-12345678901234567890123456789012345678' AS DECIMAL(38,0))) = "
        "12345678901234567890123456789012345678BD").first()[0]
    edge_view = None
    if DATASET == "edge":
        # Iceberg can push f > Infinity into file pruning and lose NaNs that Spark SQL
        # orders above Infinity. Evaluate reference predicates on the actual fixture rows.
        edge_view = "fuzz_edge_reference_rows"
        fixture = spark.table(f"{DATABASE}.{EDGE_TABLE}")
        spark.createDataFrame(fixture.toArrow(), fixture.schema).createOrReplaceTempView(edge_view)
    out = os.environ.get("OUT", "fuzz.csv")
    failures = 0
    incomplete = 0
    retries = 0
    with open(out, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["seed", "index", "status", "detail", "time_zone", "sql"])
        for index in range(count):
            query_seed = seed * 1_000_003 + index
            rng = random.Random(query_seed)
            sql = Generator(schema, rng).query()
            reference_sql = (Generator(schema, random.Random(query_seed), legacy_decimal_sign=legacy_decimal_sign,
                                       edge_view=edge_view).query() if edge_view else sql)
            time_zone = rng.choice(TIME_ZONES)
            for session in (spark, lakeserve):
                session.conf.set("spark.sql.session.timeZone", time_zone)
            retried = False
            try:
                expected, _ = timed_run(spark, reference_sql, spark_timeout)
            except Timeout:
                retries += 1
                retried = True
                try:
                    partitions = int(spark.conf.get("spark.sql.shuffle.partitions"))
                    retry_sql = Generator(schema, random.Random(query_seed), partitions, legacy_decimal_sign, edge_view).query()
                    expected, _ = run_reference_retry(spark, retry_sql, retry_timeout)
                except Exception as e:
                    incomplete += 1
                    status = "spark-timeout" if isinstance(e, Timeout) else "spark-retry-error"
                    writer.writerow([seed, index, status, str(e)[:200], time_zone, sql])
                    f.flush()
                    continue
            except Exception as e:
                if type(e) in (OverflowError, ValueError):
                    # The client cannot convert Spark's answer (a timestamp out of Python's range
                    # in the session time zone): nothing to compare with.
                    writer.writerow([seed, index, "spark-client", str(e)[:200], time_zone, sql])
                    continue
                spark_error = str(e).splitlines()[0][:200]
                if "INTERNAL_ERROR" in spark_error:
                    # A Spark bug: no answer to compare with.
                    writer.writerow([seed, index, "spark-internal", spark_error, time_zone, sql])
                    continue
                # Queries Spark rejects (ANSI overflow, invalid casts) say nothing about Lakeserve,
                # unless Lakeserve accepts them, which is checked below.
                expected = None
            retry_detail = "Spark repartitioned retry" if retried else ""
            actual_timeout = timeout
            timed_out = False
            try:
                try:
                    actual, _ = timed_run(lakeserve, sql, actual_timeout)
                except Timeout:
                    if not retried:
                        raise
                    # Both engines exhausted their first budget. Compare the complete answers.
                    actual_timeout = lakeserve_retry_timeout
                    retry_detail += "; Lakeserve retried original SQL"
                    actual, _ = timed_run(lakeserve, sql, actual_timeout)
                error = None
            except Timeout:
                timed_out = True
                actual, error = None, f"no answer within {actual_timeout:g} s"
            except Exception as e:
                # In one line: a planning error lists what differs after its first line.
                actual, error = None, " ".join(str(e).split())[:600]
            if timed_out:
                status, detail = "FAIL", error
            elif expected is None and actual is None:
                status, detail = "both-error", spark_error
            elif expected is None:
                status, detail = "FAIL", f"Spark refused it ({spark_error}); Lakeserve answered"
            elif actual is None:
                status, detail = "FAIL", f"error: {error}"
            else:
                detail = compare(expected, actual)
                status = "pass" if detail is None else "FAIL"
            known = os.environ.get("KNOWN")
            if status == "FAIL" and known and re.search(known, detail or ""):
                status = "known"
            if status == "FAIL":
                failures += 1
                print(f"[{seed}:{index}] FAIL ({time_zone}) {detail}\n  {sql}", flush=True)
            writer.writerow([seed, index, status, "; ".join(filter(None, (detail, retry_detail))), time_zone, sql])
            f.flush()
    print(f"{count} {DATASET} queries, seed {seed}: {failures} failures, "
          f"{retries} Spark retries, {incomplete} incomplete; results in {out}")
    sys.exit(1 if failures or incomplete else 0)


if __name__ == "__main__":
    main()
