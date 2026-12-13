"""Run offline tests with a sealed, positive, three-viewer recording."""
from pathlib import Path
import sys
import unittest

from check import audit, key, load, pairs
from fixture import FRAMES, HEADER, make_plan

RUN = None


class FixtureTests(unittest.TestCase):
    def plan(self, n, allocation):
        return make_plan("test", 123, n, allocation, "bbr", True, False, "bind", False)

    def test_equal_offers_different_tiles(self):
        for n in (1, 3):
            a, b = (self.plan(n, arm) for arm in ("fixed", "swap"))
            for v in a["ledger"]:
                fixed, changed = ([plan["objects"][i] for i in plan["ledger"][v]]
                                  for plan in (a, b))
                self.assertEqual([(r["ref_us"], r["size"]) for r in fixed],
                                 [(r["ref_us"], r["size"]) for r in changed])
                if v in ("v0", "v1"):
                    self.assertTrue(all(x["tile"] != y["tile"]
                                        for x, y in zip(fixed, changed) if x["tier"]))
                if n == 3 and v in ("shared", "v2"):
                    self.assertEqual(fixed, changed)

    def test_header_and_exact_all_tick_schedule(self):
        self.assertEqual(HEADER.size, 32)
        plan = self.plan(3, "fixed")
        ticks = [row for row in plan["objects"] if row["track"] == "tick"]
        self.assertEqual(len(ticks), 90)
        self.assertEqual(sum(r["size"] for r in ticks), 16000)
        for i, tick in enumerate(ticks):
            self.assertEqual(key(tick), ("tick", 0, 0, i))
            self.assertEqual(tick["event"], i//3 + 1 if i % 3 == 0 else 0)

    def test_strict_signed_tails_missing_and_mismatch(self):
        observed = {}
        for i, delta in enumerate((77000, 77001, -118000, -118001)):
            for name, seq, age in (("pc.base", i, 150000 + delta), ("tick", 3*i, 150000)):
                observed[name, seq] = dict(event=i+1, pts_us=i*1_000_000//30,
                                           receipt_us=age, age_us=age)
        rows, totals = pairs({"run":"test"}, "v0", observed)
        self.assertEqual(totals, dict(planned=FRAMES, paired=4, pc_late=1, tick_late=1))
        self.assertIsNone(rows[4]["l1_pc_minus_tick_us"])
        for field in ("event", "pts_us"):
            observed["tick", 0][field] += 1
            with self.assertRaises(ValueError):
                pairs({"run":"test"}, "v0", observed)
            observed["tick", 0][field] -= 1


class RecordingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.plan, cls.logs, _ = load(RUN)
        if cls.plan["n"] != 3 or not cls.plan["controls"]:
            raise ValueError("need positive N=3")
        audit(cls.plan, cls.logs, True)

    def reject(self, victim, **updates):
        # Change a single in-memory event. Preserve the sealed files.
        rows = [r if r is not victim else {**r, **updates}
                for r in self.logs["relay"] if r is not victim or updates]
        with self.assertRaises((ValueError, KeyError)):
            audit(self.plan, {**self.logs, "relay":rows}, True)

    def find(self, viewer, kind, track=None):
        return next(r for r in self.logs["relay"] if r["viewer"] == viewer and
                    r["kind"] == kind and (track is None or (r["track"] == track and
                    r["group"] == 0 and r["object"] == 0)))

    def test_alias_collision_cannot_mask_missing_slow_record(self):
        slow = self.find("v0", "forward", "pc.base")
        fast = self.find("v1", "forward", "pc.base")
        self.assertEqual((key(slow), slow["alias"]), (key(fast), fast["alias"]))
        self.reject(slow)
        self.reject(slow, session=fast["session"], connection=fast["connection"])
        for field in ("stream", "request", "incarnation"):
            self.reject(slow, **{field:slow[field] + 1})

    def test_each_control_on_final_session(self):
        for v in ("v0", "v1", "v2"):
            self.reject(self.find(v, "connection"), cc="unknown")
            self.reject(self.find(v, "terminal"), clean=False)
            tick = self.find(v, "forward", "tick")
            for patch in (dict(tick_exempt=False), dict(visual_charge=1),
                          dict(timeout_us=1), dict(installed=0), dict(priority_us=0)):
                self.reject(tick, **patch)
            part = self.find(v, "forward", "pc.base")
            for patch in (dict(timeout_us=None), dict(gate=None), dict(priority=1),
                          dict(gate={**part["gate"], "outstanding":10**9})):
                self.reject(part, **patch)
            self.reject(self.find(v, "release", "pc.base"), outcome="stopped")

    def test_receiver_header_corruption(self):
        records = self.logs["v0"]
        one = next(r for r in records if r["kind"] == "validated")
        for offset in (0, 1, 2, 4, 8, 16, 20, 28):
            header = list(one["header"])
            header[offset] ^= 1
            changed = [{**r, "header":header} if r is one else r for r in records]
            with self.assertRaises(ValueError):
                audit(self.plan, {**self.logs, "v0":changed}, True)


if __name__ == "__main__":
    RUN = Path(sys.argv.pop(1))
    unittest.main(verbosity=2)
