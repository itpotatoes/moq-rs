"""Post-guard allocations and transition reservations, no payload writes."""
import shutil
import unittest

from i2.capture.storage import Caps, LIMITS
from i2.entry import retention
from i2.tests.entry import support as s


class Retention(unittest.TestCase):
    def setUp(self):
        self.path = s.root()
        self.addCleanup(shutil.rmtree, self.path)

    def test_setup_and_media(self):
        payload = self.path/"v0"
        payload.mkdir()
        with (payload/"00000.i1").open("xb") as f:
            f.truncate(Caps().setup-1)
        retention.check(self.path)
        with self.assertRaises(ValueError):
            retention.check(self.path, reserve=(("guard.end", 1),))
        (self.path/"release.staged").touch()
        retention.check(self.path, reserve=(("guard.end", 1),))
        with (payload/"00001.i1").open("xb") as f:
            f.truncate(Caps().media-Caps().setup)
        with self.assertRaises(ValueError):
            retention.check(self.path, reserve=(("w8.review.rows", 1),))

    def test_category_and_suite(self):
        with (self.path/"guard.samples").open("xb") as f:
            f.truncate(LIMITS["guard"])
        with self.assertRaisesRegex(ValueError, "category"):
            retention.check(self.path, reserve=(("guard.end", 1),))
        with (self.path/"stage").open("xb") as f:
            f.truncate(Caps().suite-LIMITS["guard"])
        with self.assertRaisesRegex(ValueError, "cap"):
            retention.check(self.path, suite=True, reserve=(("settled", 1),))
