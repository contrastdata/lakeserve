"""Runs the statements of a load file, separated by lines holding only `;;`, in order on
BENCH_GEN2_WH, printing each one's time; suspends the warehouse at the end, also after an error.

Usage: python load.py FILE.sql
Environment: SF_ACCOUNT (the Snowflake account identifier).
"""

import os
import sys
import time

import snowflake.connector

from run_queries import private_key


def main() -> None:
    text = open(sys.argv[1]).read()
    statements = [s.strip() for s in text.split("\n;;") if s.strip()]
    con = snowflake.connector.connect(
        account=os.environ["SF_ACCOUNT"],
        user=os.environ["SF_USER"],
        private_key=private_key(),
        warehouse="BENCH_GEN2_WH",
        login_timeout=60,
    )
    cur = con.cursor()
    try:
        for statement in statements:
            lines = [l for l in statement.splitlines() if not l.startswith("--")]
            if not lines:
                continue
            start = time.time()
            cur.execute("\n".join(lines))
            print(f"{time.time() - start:8.1f} s  {lines[0][:100]}", flush=True)
    finally:
        try:
            cur.execute("ALTER WAREHOUSE BENCH_GEN2_WH SUSPEND")
        except snowflake.connector.errors.ProgrammingError:
            pass  # already suspended


if __name__ == "__main__":
    main()
