import unittest

from work import scanned


class ScannedTest(unittest.TestCase):
    def test_sums_every_scan_in_its_units(self):
        plan = (
            "DataSourceExec: metrics=[output_rows=10, bytes_scanned=1.5 GB, x=1]\n"
            "  DataSourceExec: metrics=[bytes_scanned=52.2 MB, y=2]\n"
            "  DataSourceExec: metrics=[bytes_scanned=984.0 KB]\n"
            "  DataSourceExec: metrics=[bytes_scanned=123.0 B]\n"
            "  DataSourceExec: metrics=[bytes_scanned=2.0 TB]"
        )
        self.assertEqual(
            scanned(plan),
            round(1.5 * 2**30) + round(52.2 * 2**20) + 984 * 2**10 + 123 + 2 * 2**40,
        )

    def test_a_plan_without_scans_reads_nothing(self):
        self.assertEqual(scanned("ProjectionExec: metrics=[output_rows=1]"), 0)


if __name__ == "__main__":
    unittest.main()
