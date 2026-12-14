"""Checks `lakeserve start`: the local database it runs, with its tables kept in Iceberg in the data
directory, its HTTP endpoint and web UI, its password, and `lakeserve client`.

Starts `lakeserve start` with data directories of its own, runs the checks against them, and exits
non-zero on a failure. Needs only the binary and Python's standard library; with pyspark importable
it also checks the password over Spark Connect.

Usage: python local.py BINARY [--keep]
"""

import base64
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

MAX_ROWS = 10_000


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Server:
    def __init__(self, binary, data, host="127.0.0.1", password=None, args=()):
        self.binary, self.data, self.host, self.args = binary, data, host, list(args)
        self.http, self.spark = free_port(), free_port()
        self.process = None
        self.env = dict(os.environ)
        self.env.pop("LAKESERVE_PASSWORD", None)
        if password is not None:
            self.env["LAKESERVE_PASSWORD"] = password
        self.authorization = None

    def command(self):
        return [self.binary, "start", "--data-dir", self.data,
                "--http-address", f"{self.host}:{self.http}", "--address", f"{self.host}:{self.spark}",
                *self.args]

    def start(self):
        log = open(os.path.join(self.data, "server.log"), "a")
        self.process = subprocess.Popen(self.command(), stdout=log, stderr=subprocess.STDOUT,
                                        stdin=subprocess.DEVNULL, env=self.env)
        deadline = time.time() + 120
        while time.time() < deadline:
            if self.process.poll() is not None:
                raise RuntimeError(f"the server exited with {self.process.returncode}; see {log.name}")
            try:
                urllib.request.urlopen(f"http://127.0.0.1:{self.http}/", timeout=1).read()
                return
            except urllib.error.HTTPError:
                return
            except OSError:
                time.sleep(0.2)
        raise RuntimeError("the server did not start within two minutes")

    def stop(self):
        if self.process and self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(30)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()

    def request(self, method, path, body=None, content_type="application/json", authorization=None):
        request = urllib.request.Request(f"http://127.0.0.1:{self.http}{path}", data=body, method=method)
        if body is not None:
            request.add_header("content-type", content_type)
        if authorization or self.authorization:
            request.add_header("authorization", authorization or self.authorization)
        try:
            with urllib.request.urlopen(request, timeout=300) as response:
                self.headers = response.headers
                return response.status, response.headers.get("content-type"), response.read()
        except urllib.error.HTTPError as e:
            self.headers = e.headers
            return e.code, e.headers.get("content-type"), e.read()

    def query(self, sql, session=None):
        status, _, body = self.request("POST", "/v1/query", json.dumps({"sql": sql, "session": session}).encode())
        return status, json.loads(body)

    def ok(self, sql, session=None):
        status, result = self.query(sql, session)
        if status != 200 or "error" in result:
            raise AssertionError(f"{sql!r} failed with {status}: {result.get('error')}")
        return result

    def one_row(self, sql):
        result = self.ok(sql)
        if len(result["rows"]) != 1:
            raise AssertionError(f"{sql!r} did not return one row: {result}")
        return dict(zip((column["name"] for column in result["columns"]), result["rows"][0]))


failures = []


def check(name, condition, detail=""):
    print(("ok    " if condition else "FAIL  ") + name + (f": {detail}" if detail and not condition else ""))
    if not condition:
        failures.append(name)


def checks(server):
    status, content_type, body = server.request("GET", "/")
    check("the page is served at /", status == 200 and content_type.startswith("text/html") and b"Lakeserve" in body)
    status, _, _ = server.request("GET", "/missing")
    check("other paths are not found", status == 404)

    result = server.ok("SELECT 1 AS answer, 'a' AS letter")
    check("a query returns its columns", [c["name"] for c in result["columns"]] == ["answer", "letter"], result)
    check("a query returns its rows as text", result["rows"] == [["1", "a"]], result)
    check("a query is not truncated", result["truncated"] is False)

    result = server.ok("SELECT CAST(NULL AS INT) AS n, 1.50BD AS d, DATE'2024-02-29' AS day, "
                       "TIMESTAMP_NTZ'2024-01-01 12:34:56' AS ts, array(1, 2) AS a, map('k', 1) AS m, true AS b")
    row = result["rows"][0]
    check("nulls are null", row[0] is None, row)
    check("decimals keep their scale", row[1] == "1.50", row)
    check("dates are ISO dates", row[2] == "2024-02-29", row)
    check("timestamps keep their time", row[3].startswith("2024-01-01") and "12:34:56" in row[3], row)
    check("arrays and maps are rendered", row[4] == "[1, 2]" and "k" in row[5], row)
    check("booleans are rendered", row[6] == "true", row)
    check("types are named", result["columns"][1]["type"].startswith("Decimal"), result["columns"])

    result = server.ok("SELECT CAST('10:00:01' AS TIME(0)) AS t0, CAST('10:00:01.5' AS TIME(3)) AS t3, "
                       "CAST('10:00:01.5' AS TIME(6)) AS t6")
    types = [c["type"] for c in result["columns"]]
    check("times are rendered", result["rows"][0][0].startswith("10:00:01"), result["rows"])
    check("time types keep their precision", types[0].startswith("Time32") and types[1].startswith("Time32")
          and types[0] != types[1] and types[2].startswith("Time64"), types)

    result = server.ok("SELECT id FROM range(10) WHERE id > 100")
    check("an empty result keeps its columns", [c["name"] for c in result["columns"]] == ["id"] and result["rows"] == [], result)

    result = server.ok(f"SELECT id FROM range({MAX_ROWS * 5})")
    check("a large result is truncated", len(result["rows"]) == MAX_ROWS and result["truncated"] is True,
          (len(result["rows"]), result["truncated"]))
    check("a truncated result keeps its first rows in order",
          [r[0] for r in result["rows"][:3]] == ["0", "1", "2"], result["rows"][:3])

    status, result = server.query("SELECT * FROM no_such_table")
    check("an unknown table is a client error", status == 400 and "no_such_table" in result.get("error", "").lower(),
          (status, result))
    status, result = server.query("SELEC 1")
    check("a syntax error is a client error", status == 400 and result.get("error"), (status, result))
    status, _, body = server.request("POST", "/v1/query", b"{not json")
    check("a malformed request is a client error", status == 400 and b"invalid request" in body, body)
    status, _, _ = server.request("POST", "/v1/query", json.dumps({"sql": "SELECT '" + "x" * (2 << 20) + "'"}).encode())
    check("a request over 1 MiB is refused", status == 413, status)

    first = server.ok("CREATE TEMPORARY VIEW answer AS SELECT 42 AS a")
    session = first["session"]
    result = server.ok("SELECT a FROM answer", session)
    check("a session keeps its temporary views", result["rows"] == [["42"]], result)
    check("the response names the session", result["session"] == session)
    status, result = server.query("SELECT a FROM answer")
    check("a new session does not see them", status == 400, (status, result))
    server.ok("SET spark.sql.session.timeZone = UTC", session)
    result = server.ok("SELECT current_timezone()", session)
    check("a session keeps its settings", result["rows"] == [["UTC"]], result)
    status, result = server.query("SELECT 1", "not-a-uuid")
    check("an invalid session id starts a new session", status == 200 and result["session"] != "not-a-uuid", result)

    sql = "SELECT sum(id) FROM range(1000000)"
    with ThreadPoolExecutor(16) as pool:
        results = list(pool.map(lambda _: server.query(sql), range(64)))
    check("concurrent queries all succeed",
          all(status == 200 and result["rows"] == [["499999500000"]] for status, result in results),
          [r for r in results if r[0] != 200][:2])

    check("the block cache lives in the data directory", os.path.isdir(os.path.join(server.data, "cache")))
    check("a local server has no password", not os.path.exists(os.path.join(server.data, "password")))


def table_checks(binary, data):
    os.makedirs(data, exist_ok=True)
    server = Server(binary, data)
    files = "SELECT file_path FROM local.db.events.files WHERE content = 0"
    snapshots = "SELECT snapshot_id, operation FROM local.db.events.snapshots"
    rows = "SELECT id, s FROM db.events ORDER BY id"
    expected = [[str(event_id), f"event {event_id}"] for event_id in range(1, 13)]
    try:
        server.start()
        server.ok("CREATE TABLE plain (x INT) USING iceberg")
        server.ok("INSERT INTO plain VALUES (1), (2)")
        check("tables are created in the default database",
              server.ok("SELECT sum(x) FROM default.plain")["rows"] == [["3"]])
        server.ok("CREATE NAMESPACE db")
        server.ok("CREATE TABLE db.events (id BIGINT, s STRING) USING iceberg "
                  "TBLPROPERTIES ('lakeserve.maintenance.enabled' = 'false')")
        for event_id, label in expected:
            server.ok(f"INSERT INTO db.events VALUES ({event_id}, '{label}')")
        before = {row[0] for row in server.ok(files)["rows"]}
        check("each insert writes a data file", len(before) == len(expected), before)
        check("the rows are written", server.ok(rows)["rows"] == expected)
        original = server.ok(snapshots)["rows"]

        rewrite = server.one_row("CALL local.system.rewrite_data_files(table => 'db.events', "
                                 "options => map('rewrite-all', 'true'))")
        after = {row[0] for row in server.ok(files)["rows"]}
        check("rewrite_data_files compacts the data files",
              0 < len(after) < len(before) and after.isdisjoint(before)
              and rewrite["rewritten_data_files_count"] == str(len(before))
              and rewrite["added_data_files_count"] == str(len(after)) and rewrite["failed_data_files_count"] == "0",
              (before, after, rewrite))
        history = server.ok(snapshots)["rows"]
        replacement = [row for row in history if row[1] == "replace"]
        check("rewrite_data_files adds one replace snapshot",
              original and len(replacement) == 1 and sorted(history) == sorted(original + replacement), history)
        check("rewrite_data_files preserves the rows", server.ok(rows)["rows"] == expected)

        expiry = server.one_row("CALL local.system.expire_snapshots(table => 'db.events', "
                                "older_than => TIMESTAMP '2999-01-01', retain_last => 1)")
        remaining = server.ok(snapshots)["rows"]
        check("expire_snapshots keeps only the replacement snapshot", remaining == replacement, remaining)
        check("expire_snapshots deletes the replaced files", expiry["deleted_data_files_count"] == str(len(before)), expiry)
        check("expire_snapshots preserves the rows", server.ok(rows)["rows"] == expected)
        check("new files are not orphan candidates",
              server.ok("CALL local.system.remove_orphan_files(table => 'db.events', dry_run => true)")["rows"] == [])
        server.stop()
        server.start()
        check("tables and rows survive a restart", server.ok(rows)["rows"] == expected)
        tables = {row[1] for row in server.ok("SHOW TABLES IN db")["rows"]}
        check("the catalog survives a restart", tables == {"events"}, tables)
        table = os.path.join(data, "warehouse", "db", "events")
        check("the warehouse is in the Hadoop catalog layout",
              os.path.exists(os.path.join(table, "metadata", "version-hint.text")))
    finally:
        server.stop()


def client(server, *args, stdin=None, env=None):
    result = subprocess.run([server.binary, "client", "--host", f"127.0.0.1:{server.http}", *args],
                            input=stdin or "", capture_output=True, text=True, timeout=300,
                            env={k: v for k, v in {**os.environ, **(env or {})}.items() if v is not None})
    return result.returncode, result.stdout, result.stderr


def client_checks(server):
    code, out, _ = client(server, "-q", "SELECT 1 AS a, 'x' AS b, CAST(NULL AS INT) AS c")
    check("the client prints tab-separated rows to a pipe", code == 0 and out == "1\tx\tNULL\n", (code, out))
    code, out, _ = client(server, stdin="CREATE TEMPORARY VIEW v AS SELECT 7 AS a;\nSELECT a\n  FROM v;\nSELECT a + 1 FROM v")
    check("the client runs statements of its input in one session", code == 0 and out.endswith("7\n8\n"), (code, out))
    code, _, err = client(server, "-q", "SELECT * FROM no_such_table")
    check("the client fails on a failing statement", code != 0 and "no_such_table" in err.lower(), (code, err))
    code, out, _ = client(server, stdin="SELECT 1;\nSELECT * FROM no_such_table;\nSELECT 3;")
    check("a script stops at its first failure", code != 0 and out == "1\n", (code, out))


def password_checks(binary, data):
    plain = "s3cret:pw"
    os.makedirs(data, exist_ok=True)
    refused = Server(binary, data, host="0.0.0.0")
    result = subprocess.run(refused.command(), capture_output=True, text=True, timeout=120,
                            stdin=subprocess.DEVNULL, env=refused.env)
    check("listening beyond this host without a password is refused",
          result.returncode != 0 and "password" in result.stderr, result.stderr[-300:])

    server = Server(binary, data, host="0.0.0.0", password=plain)
    try:
        server.start()
        stored = open(os.path.join(data, "password")).read()
        mode = os.stat(os.path.join(data, "password")).st_mode & 0o777
        check("the password is stored hashed, readable by its owner only",
              stored.startswith("$pbkdf2-sha256$i=600000$") and plain not in stored and mode == 0o600, (stored, oct(mode)))
        status, _, _ = server.request("GET", "/")
        check("the page asks for the password", status == 401 and "Basic" in server.headers.get("www-authenticate", ""),
              status)
        basic = "Basic " + base64.b64encode(f"anyone:{plain}".encode()).decode()
        status, _, _ = server.request("GET", "/", authorization=basic)
        check("the page opens with the password", status == 200, status)
        status, _, _ = server.request("POST", "/v1/query", json.dumps({"sql": "SELECT 1"}).encode())
        check("a query without the password is refused", status == 401, status)
        status, _, _ = server.request("POST", "/v1/query", json.dumps({"sql": "SELECT 1"}).encode(),
                                      authorization="Bearer wrong")
        check("a query with a wrong password is refused", status == 401, status)
        server.authorization = f"Bearer {plain}"
        result = server.ok("SELECT 1 AS a")
        check("a query with the password runs", result["rows"] == [["1"]], result)
        code, out, err = client(server, "-q", "SELECT 2", env={"LAKESERVE_PASSWORD": plain})
        check("the client presents the password", code == 0 and out == "2\n", (code, out, err))
        code, _, err = client(server, "-q", "SELECT 2", env={"LAKESERVE_PASSWORD": None})
        check("the client without the password is refused", code != 0 and "password" in err, (code, err))
        spark_checks(server, plain)
        server.stop()

        server.env.pop("LAKESERVE_PASSWORD")
        server.authorization = None
        server.start()
        status, _, _ = server.request("POST", "/v1/query", json.dumps({"sql": "SELECT 1"}).encode())
        check("a restarted server keeps its password", status == 401, status)
    finally:
        server.stop()


def spark_checks(server, plain):
    try:
        from pyspark.sql import SparkSession
    except ImportError:
        print("skip  Spark Connect password checks: pyspark is not importable")
        return
    url = f"sc://127.0.0.1:{server.spark}"
    spark = SparkSession.builder.remote(f"{url}/;password={plain}").getOrCreate()
    check("Spark Connect runs with the password", spark.sql("SELECT 41 + 1 AS a").collect()[0].a == 42)
    spark.stop()
    try:
        SparkSession.builder.remote(f"{url}/;password=wrong").getOrCreate().sql("SELECT 1").collect()
        refused = False
    except Exception as e:
        refused = "password" in str(e).lower() or "unauthenticated" in str(e).lower()
    check("Spark Connect without the password is refused", refused)


def main():
    binary = os.path.abspath(sys.argv[1])
    keep = "--keep" in sys.argv
    data = tempfile.mkdtemp(prefix="lakeserve-local-")
    server = Server(binary, os.path.join(data, "local"))
    os.makedirs(server.data)
    try:
        try:
            server.start()
            checks(server)
            client_checks(server)
        finally:
            server.stop()
        table_checks(binary, os.path.join(data, "tables"))
        password_checks(binary, os.path.join(data, "password"))
    finally:
        if not keep and not failures:
            shutil.rmtree(data, ignore_errors=True)
    print(f"{len(failures)} failed" if failures else "all passed")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
