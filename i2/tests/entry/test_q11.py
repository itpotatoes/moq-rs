"""Lifecycle A acceptance and the two Q11 boundaries, never an entry point."""
import unittest
from i2.entry import q11


class Gate(unittest.TestCase):
    def test_timeout(self):
        self.assertEqual(q11.remaining(1000, 87751000), 0)
        with self.assertRaisesRegex(ValueError, "begin deadline"):
            q11.remaining(1000, 87751001)

    def test_budget(self):
        with self.assertRaisesRegex(ValueError, "settlement margin"):
            q11.remaining(1000, 69751001, 0, 18000000)
