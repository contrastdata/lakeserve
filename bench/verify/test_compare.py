import random
import unittest
from decimal import Decimal
from unittest import mock

import pyarrow as pa
from pyspark.sql.types import DecimalType, DoubleType, LongType, StringType, StructField, StructType

import compare
from compare import ArrowAnswer


class DecimalComparisonTests(unittest.TestCase):
    def test_wide_decimal_keys(self):
        below = Decimal("99999999999999999999999999.9999999999")
        above = Decimal("100000000000000000000000000.0000000000")
        self.assertIsNotNone(compare.compare([(below,)], [(above,)]))
        self.assertIsNone(compare.compare([(below,), (above,)], [(above,), (below,)]))

    def test_equivalent_scales_and_signed_zero(self):
        self.assertIsNone(compare.compare([(Decimal("-0.00"),), (Decimal("1.000"),)],
                                          [(Decimal("1"),), (Decimal("0"),)]))


def large_answer(rows, decimal_type=pa.decimal128(38, 2)):
    """An ArrowAnswer of (key, total, ratio, label) rows."""
    names = ["key", "total", "ratio", "label"]
    types = [pa.int64(), decimal_type, pa.float64(), pa.string()]
    table = pa.table([pa.array(column, t) for column, t in zip(zip(*rows), types)], names=names)
    schema = StructType([StructField("key", LongType()),
                         StructField("total", DecimalType(decimal_type.precision, decimal_type.scale)),
                         StructField("ratio", DoubleType()), StructField("label", StringType())])
    return ArrowAnswer(table, schema)


class LargeAnswerTests(unittest.TestCase):
    """Answers above PYTHON_ROWS are compared in sorted slices; the outcome is compare()'s."""

    def setUp(self):
        patch = mock.patch.object(compare, "PYTHON_ROWS", 7)
        patch.start()
        self.addCleanup(patch.stop)
        rng = random.Random(1)
        self.rows = [(rng.randint(0, 9), Decimal(rng.randint(-500, 500)).scaleb(-2),
                      rng.choice([rng.random(), float("nan"), None]), rng.choice(["a", "b", None]))
                     for _ in range(50)]
        self.shuffled = rng.sample(self.rows, len(self.rows))

    def test_same_rows_in_another_order(self):
        self.assertIsNone(compare.compare(large_answer(self.rows), large_answer(self.shuffled)))

    def test_floats_within_tolerance_and_other_decimal_scales(self):
        close = [(k, t, r * (1 + 1e-12) if r is not None else None, s) for k, t, r, s in self.shuffled]
        self.assertIsNone(compare.compare(large_answer(self.rows),
                                          large_answer(close, pa.decimal128(38, 6))))

    def test_a_different_value(self):
        changed = list(self.shuffled)
        k, t, r, s = changed[30]
        changed[30] = (k, t + Decimal("0.01"), r, s)
        reason = compare.compare(large_answer(self.rows), large_answer(changed))
        self.assertRegex(reason, r"^row \d+: ")

    def test_a_missing_row(self):
        reason = compare.compare(large_answer(self.rows), large_answer(self.shuffled[1:]))
        self.assertEqual(reason, "49 rows, expected 50")

    def test_same_outcome_as_python_rows(self):
        changed = list(self.shuffled)
        changed[3] = (changed[3][0] + 1,) + changed[3][1:]
        for actual in (self.shuffled, changed):
            large = compare.compare(large_answer(self.rows), large_answer(actual))
            small = compare.compare(self.rows, actual)
            self.assertEqual(large is None, small is None)

    def test_rows_are_those_of_collect(self):
        # repr: NaN is not equal to itself.
        self.assertEqual(repr(large_answer(self.rows).rows()), repr(self.rows))


if __name__ == "__main__":
    unittest.main()
