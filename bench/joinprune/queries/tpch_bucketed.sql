-- name: cust1
SELECT count(*) AS n, sum(l_extendedprice * (1 - l_discount)) AS revenue
FROM {db}.lineitem JOIN tpch_sf10.orders ON l_orderkey = o_orderkey
WHERE o_custkey <= 1

-- name: cust10
SELECT count(*) AS n, sum(l_extendedprice * (1 - l_discount)) AS revenue
FROM {db}.lineitem JOIN tpch_sf10.orders ON l_orderkey = o_orderkey
WHERE o_custkey <= 10

-- name: cust100
SELECT count(*) AS n, sum(l_extendedprice * (1 - l_discount)) AS revenue
FROM {db}.lineitem JOIN tpch_sf10.orders ON l_orderkey = o_orderkey
WHERE o_custkey <= 100

-- name: cust1000
SELECT count(*) AS n, sum(l_extendedprice * (1 - l_discount)) AS revenue
FROM {db}.lineitem JOIN tpch_sf10.orders ON l_orderkey = o_orderkey
WHERE o_custkey <= 1000

-- name: cust10000
SELECT count(*) AS n, sum(l_extendedprice * (1 - l_discount)) AS revenue
FROM {db}.lineitem JOIN tpch_sf10.orders ON l_orderkey = o_orderkey
WHERE o_custkey <= 10000

-- name: oneday
SELECT count(*) AS n, sum(l_extendedprice * (1 - l_discount)) AS revenue
FROM {db}.lineitem JOIN tpch_sf10.orders ON l_orderkey = o_orderkey
WHERE o_orderdate = DATE '1995-03-15'
