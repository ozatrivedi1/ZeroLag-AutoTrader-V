import unittest

from app import MAX_LIVE_SHARE_QTY, parse_share_quantity


class ShareQuantitySafetyTests(unittest.TestCase):
    def test_live_ceiling_is_twenty_shares(self):
        self.assertEqual(MAX_LIVE_SHARE_QTY, 20)

    def test_twenty_shares_is_accepted(self):
        self.assertEqual(parse_share_quantity({"size": 20}), (20, None))

    def test_twenty_one_shares_is_rejected(self):
        quantity, error = parse_share_quantity({"size": 21})

        self.assertIsNone(quantity)
        self.assertEqual(
            error,
            "qty exceeds the maximum permitted live quantity of 20 shares",
        )


if __name__ == "__main__":
    unittest.main()
