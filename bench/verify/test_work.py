import unittest

from work import scanned


class ScannedTest(unittest.TestCase):
    def test_sums_every_scan_in_its_units(self):
        plan = (
            "DataSourceExec: metrics=[output_rows=10, bytes_scanned=1.46 B, x=1]\n"
            "  DataSourceExec: metrics=[bytes_scanned=52.18 M, y=2]\n"
            "  DataSourceExec: metrics=[bytes_scanned=984 K]\n"
            "  DataSourceExec: metrics=[bytes_scanned=123]"
        )
        self.assertEqual(scanned(plan), 1_460_000_000 + 52_180_000 + 984_000 + 123)

    def test_a_plan_without_scans_reads_nothing(self):
        self.assertEqual(scanned("ProjectionExec: metrics=[output_rows=1]"), 0)


if __name__ == "__main__":
    unittest.main()
