"""Writes the hand rewrites of TPC-H queries that the upside estimate times: each table of a
query's FROM list that predicate transfer's forward pass, rooted at lineitem, would reduce is
replaced by a derived table of its rows whose keys are in the reducing tables' keys
(`key IN (SELECT ...)`), so that the reduction applies to the table before it joins, whatever the
join order. Each IN subquery reads one table, so the sweep permutes the same FROM lists as in the
original queries.

Usage: python make.py   (writes qN.sql beside this file from bench/tpch/queries)
"""

import pathlib
import re

HERE = pathlib.Path(__file__).resolve().parent
SOURCE = HERE.parents[1] / "tpch" / "queries"


def nations_of(region):
    return (f"select n_nationkey from nation where n_regionkey in "
            f"(select r_regionkey from region where r_name = '{region}')")


def customers_of(region):
    return f"select c_custkey from customer where c_nationkey in ({nations_of(region)})"


ASIA_ORDERS = ("select o_orderkey from orders where o_orderdate >= date '1994-01-01' and "
               "o_orderdate < date '1994-01-01' + interval '1' year and "
               f"o_custkey in ({customers_of('ASIA')})")
AMERICA_ORDERS = ("select o_orderkey from orders where o_orderdate between date '1995-01-01' "
                  f"and date '1996-12-31' and o_custkey in ({customers_of('AMERICA')})")
BUILDING = "select c_custkey from customer where c_mktsegment = 'BUILDING'"

# For each query: (table as written in the FROM list, alias, reduction of its rows).
REDUCTIONS = {
    3: [("orders", "orders", f"o_custkey in ({BUILDING})"),
        ("lineitem", "lineitem",
         "l_orderkey in (select o_orderkey from orders where o_orderdate < date '1995-03-15' "
         f"and o_custkey in ({BUILDING}))")],
    5: [("nation", "nation", "n_regionkey in (select r_regionkey from region where r_name = 'ASIA')"),
        ("customer", "customer", f"c_nationkey in ({nations_of('ASIA')})"),
        ("orders", "orders", f"o_custkey in ({customers_of('ASIA')})"),
        ("lineitem", "lineitem", f"l_orderkey in ({ASIA_ORDERS})")],
    8: [("nation n1", "n1",
         "n_regionkey in (select r_regionkey from region where r_name = 'AMERICA')"),
        ("customer", "customer", f"c_nationkey in ({nations_of('AMERICA')})"),
        ("orders", "orders", f"o_custkey in ({customers_of('AMERICA')})"),
        ("lineitem", "lineitem",
         "l_partkey in (select p_partkey from part where p_type = 'ECONOMY ANODIZED STEEL') "
         f"and l_orderkey in ({AMERICA_ORDERS})")],
    9: [("lineitem", "lineitem",
         "l_partkey in (select p_partkey from part where p_name like '%green%')")],
    10: [("lineitem", "lineitem",
          "l_orderkey in (select o_orderkey from orders where o_orderdate >= date '1993-10-01' "
          "and o_orderdate < date '1993-10-01' + interval '3' month)")],
}


def main():
    for number, reductions in REDUCTIONS.items():
        sql = (SOURCE / f"q{number}.sql").read_text()
        for table, alias, predicate in reductions:
            base = table.split()[0]
            pattern = re.compile(rf"^(\s*){re.escape(table)}(,?)$", re.M)
            sql, count = pattern.subn(
                lambda m: f"{m.group(1)}(select * from {base} where {predicate}) {alias}{m.group(2)}",
                sql)
            assert count == 1, (number, table)
        (HERE / f"q{number}.sql").write_text(sql)
        print(f"q{number}.sql")


if __name__ == "__main__":
    main()
