GENERIC = """
SELECT 1
SELECT count(*) FROM lineitem
SELECT count(*) FROM lineitem WHERE l_linenumber <> 1
SELECT sum(l_linenumber), count(*), avg(l_suppkey) FROM lineitem
SELECT min(l_shipdate), max(l_shipdate) FROM lineitem
SELECT count(DISTINCT l_partkey) FROM lineitem
SELECT count(DISTINCT o_clerk) FROM orders
SELECT count(DISTINCT l_comment) FROM lineitem
SELECT l_shipmode, count(*) AS n FROM lineitem WHERE l_shipmode <> 'AIR' GROUP BY l_shipmode ORDER BY n DESC
SELECT l_suppkey, count(DISTINCT l_orderkey) AS n FROM lineitem GROUP BY l_suppkey ORDER BY n DESC LIMIT 10
SELECT l_suppkey, sum(l_quantity), count(*) AS n, avg(l_tax), count(DISTINCT l_partkey) FROM lineitem GROUP BY l_suppkey ORDER BY n DESC LIMIT 10
SELECT o_clerk, count(*) AS n FROM orders WHERE o_clerk <> '' GROUP BY o_clerk ORDER BY n DESC LIMIT 10
SELECT o_orderpriority, o_clerk, count(*) AS n FROM orders GROUP BY o_orderpriority, o_clerk ORDER BY n DESC LIMIT 10
SELECT l_orderkey, count(*) AS n FROM lineitem GROUP BY l_orderkey ORDER BY n DESC LIMIT 10
SELECT o_custkey, o_comment, count(*) AS n FROM orders GROUP BY o_custkey, o_comment ORDER BY n DESC LIMIT 10
SELECT o_custkey, o_comment, count(*) FROM orders GROUP BY o_custkey, o_comment LIMIT 10
SELECT l_comment, count(*) AS n FROM lineitem GROUP BY l_comment ORDER BY n DESC LIMIT 10
SELECT l_partkey, l_suppkey, count(*) AS n, sum(l_linenumber), avg(l_quantity) FROM lineitem GROUP BY l_partkey, l_suppkey ORDER BY n DESC LIMIT 10
SELECT o_orderkey FROM orders WHERE o_orderkey = 4711
SELECT count(*) FROM lineitem WHERE l_comment LIKE '%special%'
SELECT o_clerk, min(o_comment), count(*) AS n FROM orders WHERE o_comment LIKE '%requests%' AND o_clerk <> '' GROUP BY o_clerk ORDER BY n DESC LIMIT 10
SELECT * FROM orders WHERE o_comment LIKE '%pinto%' ORDER BY o_orderdate LIMIT 10
SELECT o_comment FROM orders WHERE o_comment <> '' ORDER BY o_orderdate LIMIT 10
SELECT o_comment FROM orders WHERE o_comment <> '' ORDER BY o_orderdate, o_comment LIMIT 10
SELECT o_custkey, avg(length(o_comment)) AS l, count(*) AS n FROM orders WHERE o_comment <> '' GROUP BY o_custkey HAVING count(*) > 5 ORDER BY l DESC LIMIT 25
SELECT regexp_replace(p_name, '^([a-z]+) .*$', '$1') AS k, avg(length(p_name)) AS l, count(*) AS n, min(p_name) FROM part GROUP BY 1 ORDER BY l DESC LIMIT 25
SELECT l_partkey, l_partkey - 1, l_partkey - 2, count(*) AS n FROM lineitem GROUP BY l_partkey, l_partkey - 1, l_partkey - 2 ORDER BY n DESC LIMIT 10
SELECT l_shipdate, count(*) AS n FROM lineitem WHERE l_suppkey = 17 AND l_shipdate >= DATE '1994-01-01' AND l_shipdate <= DATE '1995-12-31' GROUP BY l_shipdate ORDER BY n DESC LIMIT 10
SELECT CASE WHEN l_returnflag = 'R' THEN l_shipmode ELSE '' END AS s, l_shipinstruct, count(*) AS n FROM lineitem WHERE l_suppkey IN (3, 5, 7, 11) GROUP BY 1, 2 ORDER BY n DESC LIMIT 10 OFFSET 5
SELECT date_trunc('month', l_shipdate) AS m, count(*) FROM lineitem GROUP BY 1 ORDER BY 1
SELECT o_orderkey, o_totalprice, row_number() OVER (PARTITION BY o_custkey ORDER BY o_orderdate) FROM orders ORDER BY o_totalprice DESC LIMIT 100
""".strip().splitlines()
