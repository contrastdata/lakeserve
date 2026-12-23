import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import Row

import checks
import run
import scenarios


class ParquetFooterTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name) / "my warehouse"
        self.root.mkdir()
        args = SimpleNamespace(footers=3, timeout=10, mode="one")
        self.runner = run.ScenarioRun(SimpleNamespace(args=args), scenarios.Scenario("test/footers", []))
        self.runner.spark_session = None

    def files(self, engine, *rows):
        copy = run.Copy(engine, SimpleNamespace(names={"t": "db.table"}), None)
        metadata = {"location": f"file:{self.root}", "current-schema-id": 0,
                    "schemas": [{"schema-id": 0, "fields": []}]}
        with patch.object(run, "execute", side_effect=[run.Outcome(rows=rows), run.Outcome(rows=[]), run.Outcome(rows=[])]):
            return self.runner.files(copy, "t", metadata)

    def parquet(self, name, codec="zstd", content=0):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.table({"id": [1]}), path, compression=codec)
        return Row(file_format="PARQUET", content=content, file_path=f"{self.root.as_uri()}/{name}",
                   file_size_in_bytes=path.stat().st_size)

    def test_partition_escapes_are_literal_but_warehouse_spaces_are_not(self):
        for partition in ("name_trunc=%C3%BCn", "x=%E6%97%A5+%E6%9C%AC", "key=a%2Fb%3D%2520"):
            with self.subTest(partition=partition):
                row = self.parquet(f"{partition}/data.parquet")
                files = self.files("spark", row)
                self.assertFalse(self.runner.failures)
                self.assertEqual(files["outside"], [])
                self.assertIn("id", files["parquet"]["data"])

    def test_bad_footer_does_not_hide_a_codec_difference_in_the_next_file(self):
        bad = self.parquet("bad.parquet")
        (self.root / "bad.parquet").write_bytes(b"!" * bad.file_size_in_bytes)
        spark = self.files("spark", self.parquet("reference.parquet"))
        lake = self.files("lakeserve", bad, self.parquet("good.parquet", "snappy"))
        differences = checks.parquet_checks(spark["parquet"], lake["parquet"])
        self.assertTrue(differences["parquet.codec"])
        self.assertFalse(differences["parquet.types"])
        detail, = self.runner.failures["parquet.footer"]
        self.assertIn(f"t, lakeserve, data {bad.file_path}:", detail)
        self.assertRegex(detail, r"ArrowInvalid: .+")

    def test_missing_delete_file_is_a_failure_even_on_both_copies(self):
        missing = self.parquet("missing.parquet", content=1)
        (self.root / "missing.parquet").unlink()
        for engine in ("spark", "lakeserve"):
            files = self.files(engine, missing)
            self.assertEqual(files["parquet"], {})
            self.assertIn(("position-deletes", "PARQUET", None), files["kinds"])
            detail = self.runner.failures["parquet.footer"][-1]
            self.assertIn(f"t, {engine}, position-deletes {missing.file_path}:", detail)
            self.assertIn("FileNotFoundError", detail)
        with patch.object(self.runner, "execute_scenario"):
            result = self.runner.result()
        self.assertEqual(result["status"], "FAIL")
        self.assertEqual(result["unexpected"], ["parquet.footer"])
        self.assertEqual(len(result["failing"]["parquet.footer"]), 2)
