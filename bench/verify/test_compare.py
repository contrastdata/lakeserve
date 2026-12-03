import unittest
from decimal import Decimal

from compare import compare


class DecimalComparisonTests(unittest.TestCase):
    def test_wide_decimal_keys(self):
        below = Decimal("99999999999999999999999999.9999999999")
        above = Decimal("100000000000000000000000000.0000000000")
        self.assertIsNotNone(compare([(below,)], [(above,)]))
        self.assertIsNone(compare([(below,), (above,)], [(above,), (below,)]))

    def test_equivalent_scales_and_signed_zero(self):
        self.assertIsNone(compare([(Decimal("-0.00"),), (Decimal("1.000"),)],
                                  [(Decimal("1"),), (Decimal("0"),)]))


if __name__ == "__main__":
    unittest.main()
