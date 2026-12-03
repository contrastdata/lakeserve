import copy
import types
import unittest

import checks


class VariantMetricsTests(unittest.TestCase):
    def setUp(self):
        schema = """<pyarrow._parquet.ParquetSchema object>
required group field_id=-1 schema {
  optional int64 field_id=1 id;
  optional group field_id=2 v (Variant) {
    required binary field_id=-1 metadata;
    required binary field_id=-1 value;
  }
}
"""
        def chunk(path, size, count, nulls):
            return types.SimpleNamespace(path_in_schema=path, total_compressed_size=size,
                                         num_values=count, is_stats_set=True, compression="ZSTD",
                                         statistics=types.SimpleNamespace(has_null_count=True, null_count=nulls))
        groups = [[chunk("id", 100, 3, 0), chunk("v.metadata", 20, 3, 1), chunk("v.value", 30, 3, 1)],
                  [chunk("id", 120, 2, 0), chunk("v.metadata", 40, 2, 0), chunk("v.value", 50, 2, 0)]]
        groups = [types.SimpleNamespace(num_columns=len(group), column=group.__getitem__) for group in groups]
        self.footer = types.SimpleNamespace(schema=schema, num_row_groups=2, row_group=groups.__getitem__)
        self.row = {"file_path": "data.parquet", "column_sizes": {1: 220, 2: 140},
                    "value_counts": {1: 5, 2: 5}, "null_value_counts": {1: 0, 2: 1}}

    def file_summary(self, sizes, valid=()):
        return {"kinds": set(), "sort_orders": set(), "outside": [],
                "metrics": {"column_sizes": set(sizes)}, "validated_variant_sizes": set(valid)}

    def test_only_footer_validated_variant_size_presence_is_allowed(self):
        errors, evidence, valid = checks.variant_metrics_checks(self.row, {2}, self.footer)
        self.assertEqual(errors, [])
        self.assertEqual(valid, {2})
        self.assertEqual(evidence[0]["footer"], {"column_sizes": 140, "value_counts": 5, "null_value_counts": 1})
        self.assertEqual(evidence[0]["raw_metrics"]["column_sizes"], {1: 220, 2: 140})
        self.assertEqual(len(evidence[0]["chunks"]), 4)
        spark = self.file_summary([1])
        lake = self.file_summary([1, 2], valid)
        self.assertEqual(checks.files_checks(spark, lake)["metrics"], [])
        self.assertTrue(checks.files_checks(spark, self.file_summary([1, 2]))["metrics"])
        self.assertTrue(checks.files_checks(spark, self.file_summary([1, 2, 99], valid))["metrics"])

    def test_wrong_sizes_and_counts_remain_failures(self):
        for metric in ["column_sizes", "value_counts", "null_value_counts"]:
            row = copy.deepcopy(self.row)
            row[metric][2] += 1
            errors, evidence, valid = checks.variant_metrics_checks(row, {2}, self.footer)
            self.assertTrue(errors, metric)
            self.assertFalse(valid, metric)
            self.assertEqual(evidence[0]["manifest"][metric], row[metric][2])

    def test_wrong_parquet_field_identity_is_rejected(self):
        self.footer.schema = self.footer.schema.replace("field_id=2 v", "field_id=99 v")
        errors, _, valid = checks.variant_metrics_checks(self.row, {2}, self.footer)
        self.assertTrue(errors)
        self.assertFalse(valid)

    def test_variant_group_without_chunks_is_rejected(self):
        self.footer.row_group(1).column(1).path_in_schema = "different.metadata"
        errors, _, valid = checks.variant_metrics_checks(self.row, {2}, self.footer)
        self.assertTrue(errors)
        self.assertFalse(valid)


if __name__ == "__main__":
    unittest.main()
