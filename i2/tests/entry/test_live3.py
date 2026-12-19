"""RECORD 22. Synthetic byte counts, with the production admission and ledger."""
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from i1.launch import immutable
from i2 import cursor, order
from i2.capture.storage import Caps, LIMITS, MIB, RESERVE, Remaining, Storage, worksheet
from i2.entry import live, readiness, retention, series
from i2.tests.entry import support as s


MEDIA = 2_243_952_640
FULL = dict(relay=935, shared=216, v0=230, v1=181, v2=181)
KINDS = (
    (s.LIFE, 1_897_910_272, dict(relay=889, shared=216, v0=284, v1=209, v2=209)),
    (s.PRESSURE, 1_830_842_368, dict(relay=837, v0=908)),
    (s.FULL, 1_830_518_784, FULL),
    (order.comparison()[0].slot, 1_830_518_784, FULL),
)


class Media(TestCase):
    def test_default(self):
        self.assertEqual(Caps().media, MEDIA, "RECORD 22 media default")
        self.assertEqual(series.CAPS, Caps(320*MIB, MEDIA, 512*MIB, 256*MIB))
        self.assertEqual((RESERVE, LIMITS["export"]), (9*MIB, 1536*MIB))

    def test_upper(self):
        self.assertEqual(Caps(media=MEDIA).media, MEDIA)
        with self.assertRaises(ValueError):
            Caps(media=MEDIA+1)

    def test_disk(self):
        first = series.remaining(cursor.State("00"*32))
        for rest, required in [(Remaining(), 491_267_293_184), (first, 468_982_956_032)]:
            self.assertEqual(worksheet(remaining=rest)["required_free_B"], required)
            store = Storage(series.CAPS)
            with self.assertRaisesRegex(ValueError, "insufficient capacity"):
                store.quota(rest, required-1, 4 << 30, 0)
            store.quota(rest, required, 4 << 30, 0)

    def test_retained(self):
        with TemporaryDirectory() as tmp:
            (Path(tmp)/"release.staged").touch()
            # A staged publication consumes a media slot. Count its empty marker
            # separately from the reserved journal, without allocating a large file.
            reserve = [("relay/00000.i1", MEDIA)]
            with self.assertRaisesRegex(ValueError, "retained attempt"):
                retention.check(tmp, caps=Caps(media=1536*MIB), reserve=reserve)
            self.assertEqual(retention.check(tmp, reserve=reserve), MEDIA)
            with self.assertRaisesRegex(ValueError, "retained attempt"):
                retention.check(tmp, reserve=reserve+[("v0/00000.i1", 1)])

    def test_shares(self):
        for slot, avail, mib in KINDS:
            with self.subTest(slot=slot):
                b = live.admit(slot)
                self.assertEqual(b["media_avail_B"], avail)
                storage = Storage(series.CAPS)
                storage.quota(Remaining(), *s.host())
                docs = live.reserve(storage, slot, s.RUN, b)
                storage.quota(Remaining(), *s.host(), release=True)
                for role, doc in docs.items():
                    storage.extend_native(role, doc["media_B"])
                self.assertEqual(storage.pending, {r: m*MIB for r, m in mib.items()})
                self.assertLessEqual(storage.charged+RESERVE, MEDIA)

    def test_half(self):
        b = live.admit(s.FULL)
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            for role, x in b["native"].items():
                immutable(root/(role+".reserved"), live.reserved_doc(role, s.RUN, x))
            for delta in (0, 1):
                def held(_, role):
                    return dict(held=FULL[role]*MIB//2 + (delta if role == "shared" else 0))
                with patch("i2.entry.ledger.native_inventory", held):
                    usage = readiness.native_usage(root)
                self.assertIs(usage["over"], bool(delta), "half the new share")
                ledger = SimpleNamespace(storage=[], results={
                    n: [dict(entry="yes", storage=usage)] for n in readiness.STORAGE_ROWS})
                expected = [f"row {n} native bytes above half of the media share"
                            for n in readiness.STORAGE_ROWS] if delta else []
                self.assertEqual(readiness.storage_open(ledger), expected)
