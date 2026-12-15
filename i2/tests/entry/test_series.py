"""156-slot runner: ceilings, Q13 storage, authorization binding, veto, fresh identities."""
from pathlib import Path
import shutil
import unittest

from i1.common import digest, encode
from i2 import cursor, order, schema as c
from i2.capture.storage import Caps, RESERVE, Remaining, Storage
from i2.entry import authority, series
from i2.entry.authority import Authorization
from i2.validity import EntryFacts
from i2.tests.entry.support import root

INPUTS = "ee"*32
HOST = lambda: (10**15, 8 << 30, 1 << 30)   # noqa: E731  free, available, rss


def clean(reservation):
    p, ctx = reservation.permission, reservation.context
    a = c.Attempt(ctx.slot, p.number, p.run, "cd"*32)
    d = c.Disposition(cursor.WHOLE_SLOT, (), "yes", "verified", "valid", (), (), (), "CLEAN", "CLEAN",
                      "advance", True)
    return cursor.AttemptResult(p.stable_id, a, d, "33"*32, True, True, False, False, False, False,
                                p.launch_us+40_000_000, 14_000_000, ())


def setup_failure(reservation):
    p, ctx = reservation.permission, reservation.context
    a = c.Attempt(ctx.slot, p.number, p.run, "cd"*32)
    d = c.Disposition(cursor.WHOLE_SLOT, (), "no", "verified", "NA", (), (), (), "SETUP_RETRY", "SETUP_RETRY",
                      "retry", True)
    return cursor.AttemptResult(p.stable_id, a, d, "33"*32, True, True, False, True, True, True,
                                p.launch_us+19_000_000, 0, ())


class Series(unittest.TestCase):
    def setUp(self):
        tmp = root()
        self.addCleanup(shutil.rmtree, tmp)
        self.series = cursor.Series(str(tmp/"series"), "11"*32, "22"*32, "33"*32, digest(encode(order.document())))
        cursor.Cursor(self.series).initialize()
        self.root = Path(self.series.root)
        self.n = 0

    def permission(self, runner, veto=False):
        state = runner.cursor.status()
        self.n += 1
        slot = order.comparison()[state.index].slot
        review = f"{self.n:064x}"
        p = cursor.Permission(self.series.stable_id, state.head, slot.stable_id, state.number,
                              f"{self.n:016x}", 1_000+self.n*100_000_000, review, veto)
        sha = authority.record(self.root, Authorization("comparison_step", self.series.stable_id, slot.stable_id,
                                                        state.number, INPUTS, review, "coordinator", 0, 2**63))
        return p, sha

    def test_ceilings(self):
        self.assertEqual(series.ceilings(), dict(slots=156, references=18, tries=468, scheduled_s=2184,
                                                 readiness_s=62, total_s=2246))
        self.assertEqual(series.CAPS, Caps(134217728, 1610612736, 536870912, 268435456))
        # Q13 append: 322S + 163M + 6U + C for the whole campaign.
        self.assertEqual(Remaining((161, 0, 0), 2, 6).bound(series.CAPS), 309_237_645_312)

    def test_remaining(self):
        state = cursor.State("00"*32)
        self.assertEqual(series.remaining(state), Remaining((156, 0, 0), 0, 0))
        state.number = 2
        self.assertEqual(series.remaining(state), Remaining((155, 1, 0), 0, 0))
        state.index, state.number = 155, 3
        self.assertEqual(series.remaining(state), Remaining((0, 0, 1), 0, 0))
        state.stopped = "veto"
        self.assertEqual(series.remaining(state), Remaining((0, 0, 0), 0, 0))

    def test_steps(self):
        runner = series.Runner(self.series)
        p, sha = self.permission(runner)
        state = runner.step(p, sha, INPUTS, lambda r, storage, rest: clean(r), HOST)
        self.assertEqual((state.index, state.stopped), (1, None))
        with self.assertRaisesRegex(ValueError, "already used"):
            runner.step(p, sha, INPUTS, lambda r, storage, rest: clean(r), HOST)
        p, sha = self.permission(runner)
        state = runner.step(p, sha, INPUTS, lambda r, storage, rest: setup_failure(r), HOST)
        self.assertEqual((state.index, state.number), (1, 2))
        p2, sha2 = self.permission(runner)
        self.assertNotEqual(p2.run, p.run)
        inv = runner.inventory()
        self.assertEqual((inv["attempts"], inv["entered"], inv["tries_left"]), (2, 1, 466))
        self.assertEqual(len(inv["unstarted"]), 154)

    def test_review_binding(self):
        runner = series.Runner(self.series)
        p, sha = self.permission(runner)
        other = cursor.Permission(p.series_id, p.previous, p.slot_id, p.number, p.run, p.launch_us,
                                  "99"*32, False)
        with self.assertRaisesRegex(ValueError, "review binding"):
            runner.step(other, sha, INPUTS, lambda r, storage, rest: clean(r), HOST)
        self.assertEqual(runner.cursor.status().attempted, [])

    def test_capacity(self):
        runner = series.Runner(self.series)
        p, sha = self.permission(runner)
        with self.assertRaisesRegex(ValueError, "insufficient capacity"):
            runner.step(p, sha, INPUTS, lambda r, storage, rest: clean(r), lambda: (14 << 30, 8 << 30, 1 << 30))
        self.assertEqual(runner.cursor.status().attempted, [])

    def test_storage_cap(self):
        caps = Caps(RESERVE, RESERVE, RESERVE, 0)
        runner = series.Runner(self.series, caps)
        p, sha = self.permission(runner)

        def big(r, storage, rest):
            (r.context.directory/"blob").write_bytes(b"\0"*(RESERVE+1))
            return clean(r)
        state = runner.step(p, sha, INPUTS, big, HOST)
        self.assertEqual(state.stopped, "veto_or_safety")
        self.assertIn("storage_cap", state.results[-1].deviations)

    def test_veto(self):
        runner = series.Runner(self.series)
        authority.veto(self.root, "stop the series", "student")
        p, sha = self.permission(runner)
        with self.assertRaisesRegex(ValueError, "vetoed"):
            runner.step(p, sha, INPUTS, lambda r, storage, rest: clean(r), HOST)
        v, _ = self.permission(runner, veto=True)
        state = runner.veto(v)
        self.assertEqual(state.stopped, "veto")
        self.assertIsNone(state.next_slot)



class Release(unittest.TestCase):
    def test_release_check(self):
        rest = Remaining((156, 0, 0), 0, 0)
        storage = Storage(series.CAPS)
        storage.quota(rest, *HOST())
        check = series.release_check(storage, rest, HOST)
        self.assertEqual(check()["attempt_limit_B"], 12 << 30)
        self.assertEqual(storage.stage, "media")
        with self.assertRaisesRegex(ValueError, "release reservation"):
            check()
        low = series.release_check(Storage(series.CAPS), rest, lambda: (14 << 30, 8 << 30, 1 << 30))
        with self.assertRaisesRegex(ValueError, "insufficient capacity"):
            low()


if __name__ == "__main__":
    unittest.main()
