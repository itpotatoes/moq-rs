"""W5 recommendations -> W8 overall disposition -> W1 cursor, including the 51 I1 cases."""
from dataclasses import replace
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from i2 import cursor, order, schema as c
from i2.entry import progression
from i2.entry.setup import Audit
from i2.validity import Audit as Checks, EntryFacts, reduce_attempt, scope
from i1.checker import Issues

FIRST = order.comparison()[0].slot
RETRY = EntryFacts("no", True, True, True, True)
ENTERED = EntryFacts("yes", False, False, False, True)


def attempt(number=1, slot=FIRST, run="00000000000000b1"):
    return c.Attempt(slot, number, run, "cd"*32)


def recommend(att, facts, checks=None, outcomes=()):
    refs = {c.Ref("audit", i): x for i, x in enumerate(checks or (), 1)}
    return reduce_attempt(att, facts, refs, {scope(): "NA" if facts.entry == "no" else "valid"},
                          outcomes=outcomes)


def settle(number, d, facts, media):
    """One cursor transition on the first comparison slot."""
    state = cursor.State("00"*32)
    state.number = number
    p = cursor.Permission("11"*32, state.head, FIRST.stable_id, number, f"{number:016x}", 100, "22"*32, False)
    state.reserve(p, "11"*32)
    a = attempt(number, run=p.run)
    out = cursor.AttemptResult(p.stable_id, a, d, "33"*32, True, facts.reaped, facts.veto, facts.withheld,
                               facts.zero_production, facts.ordinary_cause, 100+40_000_000, media, ())
    state.settle(out)
    return state


class Progression(unittest.TestCase):
    def test_retry_ceiling(self):
        for n in (1, 2, 3):
            a = attempt(n)
            d = progression.overall(a, recommend(a, RETRY), RETRY)
            self.assertEqual(d.scope, cursor.WHOLE_SLOT)
            if n < 3:
                self.assertEqual((d.verdict, d.next_action, d.permitted), ("SETUP_RETRY", "retry", True))
                self.assertEqual(settle(n, d, RETRY, 0).number, n+1)
            else:
                self.assertEqual((d.verdict, d.next_action, d.permitted), ("SETUP_EXHAUSTED", "stop", False))
                self.assertEqual(settle(n, d, RETRY, 0).stopped, "setup_exhausted")

    def test_no_retry_without_facts(self):
        a = attempt(1)
        recs = recommend(a, RETRY)
        for field in ("possible_release", "veto", "repeated"):
            facts = replace(RETRY, **{field: True})
            d = progression.overall(a, recs, replace(facts, **{field: True}))
            self.assertEqual((d.next_action, d.permitted), ("stop", False), field)
        for field in ("ordinary_cause", "reaped", "zero_production", "withheld"):
            d = progression.overall(a, recs, replace(RETRY, **{field: False}))
            self.assertEqual((d.next_action, d.permitted), ("stop", False), field)

    def test_forged_third_retry(self):
        a = attempt(3)
        forged = {scope(): c.Disposition(scope(), (), "no", "verified", "NA", (), (), (), "SETUP_RETRY",
                                         "SETUP_RETRY", "review_setup_retry", False)}
        d = progression.overall(a, forged, RETRY)
        self.assertEqual((d.next_action, d.permitted), ("stop", False))
        d = progression.overall(attempt(2), forged, RETRY)
        self.assertEqual((d.next_action, d.permitted), ("retry", True))

    def test_lifecycle_once(self):
        a = attempt(1, slot=order.MEDIA_READINESS[0])
        d = progression.overall(a, recommend(a, RETRY), RETRY)
        self.assertEqual((d.verdict, d.next_action, d.permitted), ("SETUP_EXHAUSTED", "stop", False))

    def test_entered_advance(self):
        a = attempt(1)
        d = progression.overall(a, recommend(a, ENTERED), ENTERED)
        self.assertEqual((d.verdict, d.next_action, d.permitted), ("CLEAN", "advance", True))
        self.assertEqual(settle(1, d, ENTERED, 14_000_000).index, 1)
        late = progression.overall(a, recommend(a, ENTERED), replace(ENTERED, reaped=False))
        self.assertEqual((late.next_action, late.permitted), ("stop", False))

    def test_isolated_gap(self):
        a = attempt(1)
        t = Checks()
        t.check("receipt", None, "unjoined_read", c.Ref("v0", 4), affected=scope(0, "relay_to_viewer",
                dependents=("l1",), shared=False))
        recs = recommend(a, ENTERED, t.checks)
        d = progression.overall(a, recs, ENTERED)
        self.assertEqual((d.verdict, d.next_action, d.permitted, d.treatment), ("UNKNOWN", "advance", True, "verified"))

    def test_fault_stops(self):
        a = attempt(1)
        t = Checks()
        t.check("shared", False, "clock", c.Ref("relay", 9))
        d = progression.overall(a, recommend(a, ENTERED, t.checks), ENTERED)
        self.assertEqual((d.verdict, d.next_action, d.permitted, d.treatment), ("FAULT", "stop", False, "fault"))
        self.assertEqual(settle(1, d, ENTERED, 14_000_000).stopped, "fault")

    def test_media_us(self):
        t0, dur = 1_000_000, 14_000_000
        ends = {"relay": dict(generated=5, through_us=t0+dur), "v0": dict(generated=2, through_us=t0+dur+9)}
        self.assertEqual(progression.media_us("yes", ends, t0, dur, ["relay", "v0"]), dur)
        self.assertIsNone(progression.media_us("yes", ends, t0, dur, ["relay", "v0", "v1"]))
        ends["v1"] = dict(generated=1, through_us=t0+dur-1)
        self.assertEqual(progression.media_us("yes", ends, t0, dur, ["relay", "v0", "v1"]), dur-1)
        self.assertEqual(progression.media_us("no", ends, t0, dur, ["relay"]), 0)
        self.assertEqual(progression.media_us("yes", {"v0": dict(generated=0)}, t0, dur, ["v0"]), 0)

    def test_media_us_unknown(self):
        """LD F12, W8-FIXRS item 1: the proxy's media count without a through
        time never enters the minimum, and unknown time is never a number."""
        t0, dur = 1_000_000, 14_000_000
        ends = {"relay": dict(generated=5, through_us=t0+dur), "v0": dict(generated=2, through_us=t0+dur),
                "proxy": dict(generated=7)}
        self.assertEqual(progression.media_us("yes", ends, t0, dur, ["relay", "proxy", "v0"]), dur,
                         "the proxy end entered the media time")
        self.assertIsNone(progression.media_us("unknown", ends, t0, dur, ["relay", "v0"]),
                          "an uncertain entry became a numeric media time")
        missing = dict(ends, v0=dict(generated=2))
        try:
            value = progression.media_us("yes", missing, t0, dur, ["relay", "v0"])
        except Exception as exc:          # the defect raised instead of reporting unknown
            value = type(exc).__name__
        self.assertIsNone(value, "a producing role without a through time was not unknown")

    def test_result_safety(self):
        a = attempt(1)
        d = progression.overall(a, recommend(a, RETRY), RETRY)
        audit = Audit(RETRY, "readiness", Issues())
        p = cursor.Permission("11"*32, "00"*32, FIRST.stable_id, 1, a.run, 100, "22"*32, False)
        ok = progression.result(p, a, d, audit, dict(stop=None, sampler=True, clean=True), "33"*32, t0=0,
                                duration=1, finished_us=200)
        self.assertTrue(ok.safe)
        stopped = progression.result(p, a, d, audit, dict(stop=dict(due=1), sampler=True, clean=True), "33"*32,
                                     t0=0, duration=1, finished_us=200)
        self.assertFalse(stopped.safe)
        self.assertFalse(progression.result(p, a, d, audit, None, "33"*32, t0=0, duration=1,
                                            finished_us=200).safe)

    def test_result_needs_clean_guard(self):
        """LD F6: a failed final port check or reconciliation (clean false) is
        never reported safe, even with a working sampler and no stop."""
        a = attempt(1)
        d = progression.overall(a, recommend(a, RETRY), RETRY)
        audit = Audit(RETRY, "readiness", Issues())
        p = cursor.Permission("11"*32, "00"*32, FIRST.stable_id, 1, a.run, 100, "22"*32, False)
        unclean = dict(stop=None, sampler=True, clean=False, reaped=[], reason="exit", status=1)
        out = progression.result(p, a, d, audit, unclean, "33"*32, t0=0, duration=1, finished_us=200)
        self.assertFalse(out.safe, "an unclean guard end was reported safe")
        out = progression.result(p, a, d, audit, dict(unclean, clean=True), "33"*32, t0=0, duration=1,
                                 finished_us=200)
        self.assertTrue(out.safe)

    def test_inherited_51(self):
        if not sys.flags.isolated:
            code = "import sys,unittest;sys.path.insert(0,'.');unittest.main(module=None)"
            subprocess.run([sys.executable, "-I", "-B", "-c", code,
                            "i2.tests.entry.test_progression.Progression.test_inherited_51"], check=True,
                           cwd=Path(__file__).resolve().parents[3])
            return
        from i1.test_build import expand, RUN, T, D, FOCUS
        from i1.oracle import csv_rows
        from i2.tests.replay.compat import focused
        rows = csv_rows("dispositions")
        self.assertEqual(len(rows), 51)
        seen, overridden = set(), []
        for row in rows:
            with self.subTest(row["case"]), TemporaryDirectory() as tmp:
                expand(Path(tmp), row["signals"], row["release"])
                out, facts, endpoints, outcomes = focused(Path(tmp), RUN, int(row["try"]), FOCUS[2])
                if facts.entry == "yes":
                    # The I1 fixture's generator count predates release. W8 media evidence
                    # (participant end records) is not encoded there: assume a full schedule.
                    if facts.zero_production:
                        overridden.append(row["case"])
                    facts = replace(facts, zero_production=False)
                recs = out.recommend(facts, endpoints, role="audit", outcomes=outcomes)
                a = replace(out.trace.attempt, slot=FIRST)
                d = progression.overall(a, recs, facts)
                self.assertEqual(d.verdict, row["verdict"])
                retry = row["relaunch"] == "1"
                self.assertEqual(d.next_action == "retry", retry)
                self.assertEqual(d.permitted, retry or d.next_action == "advance")
                if d.next_action == "advance":
                    # I2 §7.1 priority 2: an isolated endpoint gap with verified treatment
                    # proceeds in comparison order, where I1 held.
                    isolated = row["gate"] == "hold" and d.verdict == "UNKNOWN" and d.treatment == "verified"
                    self.assertEqual(facts.entry, "yes")
                    self.assertTrue(row["gate"] == "pass" or isolated, row["case"])
                media = 0 if facts.entry != "yes" else 14_000_000
                state = settle(int(row["try"]), d, facts, media)
                if retry:
                    self.assertEqual((state.number, state.stopped), (int(row["try"])+1, None))
                elif d.next_action == "advance":
                    self.assertEqual((state.index, state.stopped), (1, None))
                else:
                    self.assertIsNotNone(state.stopped)
                seen.add(d.next_action)
        self.assertEqual(seen, {"retry", "advance", "stop"})
        self.assertEqual(overridden, ["entered_no_media", "reset", "write_only", "disconnect", "loss",
                                      "unexpected_expiry"])


if __name__ == "__main__":
    unittest.main()
