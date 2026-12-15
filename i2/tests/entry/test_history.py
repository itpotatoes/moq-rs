"""Independent restart checks against durable files."""
import shutil
import unittest

from i1.common import digest
from i2 import cursor, order
from i2.entry import readiness
from i2.tests.entry import support as s


class Restore(unittest.TestCase):
    def setUp(self):
        tmp, self.root, self.series = s.series()
        self.addCleanup(shutil.rmtree, tmp)

    def test_cursor_prefix(self):
        c = cursor.Cursor(self.series)
        before = c.journal.read_bytes()
        p = cursor.Permission(c.identity, c.status().head, order.comparison()[0].slot.stable_id,
                              1, s.RUN, 1_000_000, "aa"*32, True)
        c.step(p, lambda _: None)
        c.journal.write_bytes(before)
        with self.assertRaises(ValueError):
            c.status()

    def test_empty_freeze(self):
        path = self.root/readiness.FREEZE
        path.parent.mkdir()
        path.write_bytes(b"{}\n")
        with self.assertRaises(ValueError):
            readiness.frozen_inventory(self.root, digest(path.read_bytes()))
