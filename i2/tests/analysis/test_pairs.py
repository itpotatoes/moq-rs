import unittest
from dataclasses import replace
from fractions import Fraction as F

from i1.score import UNKNOWN, NAN
from i2 import schema as c
from i2.validity import scope, reduce_attempt, EntryFacts, Boundary, FINAL
from i2.analysis.pairs import Measure, Run, Signature, slot, inventory, levels
from i2.analysis.cost import differences, LIMITS

A = c.Arm
M = Measure("sync", "share", "middle", "O")


def fixture():
    runs = {}
    for b in range(1, 7):
        for cell, offset in zip("ABC", (0, 3, 5)):
            for index, arm in enumerate(A):
                if cell == "A" and arm == A.BLIND:
                    continue
                s = slot(b, cell, arm)
                attempt = c.Attempt(s, 1, f"{len(runs)+1:016x}", "a"*64)
                signature = Signature((9,11,14,6,4,1)[b-1], "d"*64, ("c" if cell == "C" else "b")*64)
                values = ((b+offset, 100), (1, 3), (1, 3)) if arm == A.L1 else ((1, 2), (1, 4), (1, 5))
                d = tuple(c.Disposition(scope(v), (), "yes", "verified", "valid", (), (), (),
                                        "CLEAN", "CLEAN", "review", False) for v in range(3))
                data = dict.fromkeys(LIMITS, 20 if arm == A.BLIND else 10)
                runs[b, cell, arm] = Run(attempt, attempt.run, signature, M, values, d,
                    {"middle": {"opened.D": data}}, "LargestObject" if arm == A.SUB else None)
    return runs


def select(rows, cell, arms):
    return [r for r in rows if r["cell"] == cell and r["arms"] == arms]


class Pairs(unittest.TestCase):
    def test_levels(self):
        r = fixture()[1, "A", A.L1]
        x = levels(r, "share")
        self.assertEqual((x["slow"]["value"], x["fast"]["value"], x["all"]["value"]),
                         (1, F(100,3), F(203,9)))
        self.assertEqual(x["minimum"], dict(value=1, identities=[0], unavailable={}))
        y = levels(replace(r, levels=(1, 1, 2)), "share")
        self.assertEqual(y["minimum"]["identities"], [0, 1])
        y = levels(replace(r, measure=replace(M, unit="B"), levels=(1000000, 2000000, 2000000)), "B")
        self.assertEqual(y["maximum"]["identities"], [1, 2])
        self.assertEqual(y["maximum"]["value"], 2)
        self.assertEqual(y["aggregate"]["value"], 5)
        self.assertEqual(levels(replace(r, measure=replace(M, unit="us"), levels=(1001, 80, 100)), "us")["maximum"]["value"], F(1001,1000))
        for missing in (UNKNOWN, NAN, None):
            y = levels(replace(r, measure=replace(M, unit="count"), levels=(1, missing, 2)), "count")
            self.assertEqual(y["slow"]["value"], 1)
            for k in ("all", "fast", "maximum"):
                self.assertIsNone(y[k]["value"])
        with self.assertRaisesRegex(ValueError, "unrounded"):
            levels(replace(r, levels=(0.5, 1, 2)), "share")

    def test_inventory(self):
        runs = fixture()
        out = inventory(runs.values(), M, "minimum")
        pairs, interactions = out["pairs"], out["interactions"]
        self.assertEqual((len(runs), len(pairs), len(interactions)), (156, 174, 72))
        self.assertEqual(len({(r["block"], r["cell"], r["arms"]) for r in pairs}), 174)
        self.assertTrue(all(r["status"] == "complete" for r in pairs+interactions))
        self.assertEqual(sum(r["cell"] == "C-B" for r in interactions), 18)
        self.assertFalse(any(A.BLIND in r["arms"] for r in interactions))
        self.assertEqual(len(set(tuple(r["arms"]) for r in interactions)), 9)
        row = select(pairs, "B", (A.L1, A.ALLBASE))[0]
        self.assertEqual(row["difference"], 4-20)
        self.assertEqual([x["identities"] for x in row["levels"]], [[0], [2]])
        self.assertEqual(len(set(row["runs"])), 2)
        self.assertEqual(len(set(row["slot_ids"])), 2)
        self.assertIn("reactive live-edge", select(pairs, "B", (A.SUB, A.L1))[0]["interpretation"])
        self.assertTrue(select(pairs, "C", (A.L1, A.BLIND))[0]["imbalance"]["middle"]["opened.D"]["flagged"])
        self.assertEqual(select(out["summaries"], "B", (A.L1, A.FULL))[0]["mean_min_max"],
                         [F(-27,2), -16, -11])
        self.assertEqual(select(out["summaries"], "A", (A.FRESH, A.RELAY))[0]["ties"], 6)
        for panel, diff in (("B-A", 3), ("C-B", 2)):
            rows = select(interactions, panel, (A.L1, A.L6))
            self.assertEqual([x["difference"] for x in rows], [diff]*6)
            self.assertEqual(len(rows[0]["constituents"]), 2)
            summary = select(out["interaction_summaries"], panel, (A.L1, A.L6))[0]
            self.assertEqual(summary["mean_min_max"], [diff]*3)
        self.assertEqual(inventory([], replace(M, window="post_warm"), "all")["interactions"], [])

    def test_reference(self):
        runs = fixture()
        lost = runs.pop((1, "B", A.L1))
        key = lost.attempt.slot.stable_id
        repeat = replace(lost, attempt=replace(lost.attempt, run="f"*16))
        out = inventory([repeat, *runs.values()], M, "fast", {key: ("unavailable", "lost first")})
        self.assertEqual(out["deviations"], [repeat.attempt])
        self.assertEqual(sum(r["status"] == "unavailable" for r in out["pairs"]), 7)
        self.assertEqual(sum(r["status"] == "unavailable" for r in out["interactions"]), 8)
        for table in ("summaries", "interaction_summaries"):
            for r in out[table]:
                self.assertEqual(r["mean_min_max"] is None, r["n"] < 6)
        affected = select(out["summaries"], "B", (A.SUB, A.L1))[0]
        self.assertEqual((affected["n"], affected["mean_min_max"]), (5, None))
        incomplete = select(out["interaction_summaries"], "C-B", (A.L1, A.L6))[0]
        self.assertEqual(incomplete["n"], 5)
        self.assertEqual(incomplete["signed"][0], None)
        self.assertEqual(select(out["summaries"], "B", (A.L6, A.L30))[0]["n"], 6)
        self.assertEqual(sum(r["status"] == "unstarted" for r in inventory([], M, "v2")["pairs"]), 174)

    def test_input_scope(self):
        runs = fixture()
        first = runs[1, "A", A.L1]
        for k, r in list(runs.items()):
            if k[:2] == (1, "A"):
                runs[k] = replace(r, signature=replace(r.signature, masks="a"*64))
        out = inventory(runs.values(), M, "all")
        self.assertEqual(sum(r["status"] == "unavailable" for r in out["interactions"]), 9)
        self.assertTrue(all(r["status"] == "complete" for r in out["pairs"]))
        runs[1, "A", A.L1] = first
        self.assertEqual(sum(r["status"] == "unavailable" for r in
                             inventory(runs.values(), M, "v0")["pairs"]), 6)
        with self.assertRaisesRegex(ValueError, "comparison identity"):
            inventory([first, first], M, "v0")
        with self.assertRaisesRegex(ValueError, "mixed measure"):
            inventory([first], replace(M, window="first"), "v0")
        with self.assertRaisesRegex(ValueError, "mixed SUB"):
            inventory([replace(r, branch="AbsoluteStart") if k == (3, "B", A.SUB) else r
                       for k, r in runs.items()], M, "v0")

    def test_identical_audit(self):
        """Equal scores do not certify isolation. Only W5's complete boundary can."""
        runs = fixture()
        key = 2, "C", A.L1
        r = runs[key]
        end = c.Ref("fixture", 1)
        issue = c.Check("w5_link", c.CheckClass.TREATMENT, "timer_outlier", "timer",
                        scope(start=200, boundary=end), "fault", (), "stop")
        proofs = {name: end for name in FINAL}
        facts = EntryFacts(entry="yes")
        def affected(closed):
            result = reduce_attempt(r.attempt, facts, {c.Ref("fixture", 2): issue},
                {d.scope: "valid" for d in r.dispositions},
                boundaries={end: Boundary(199, proofs)},
                certified={(name, end): 190 for name in proofs} if closed else {})
            return replace(r, dispositions=tuple(result.values()))
        clean = inventory(runs.values(), M, "all")
        runs[key] = affected(True)
        self.assertIn("timer_outlier", runs[key].dispositions[0].diagnostic_gaps)
        self.assertEqual(inventory(runs.values(), M, "all")["summaries"], clean["summaries"])
        runs[key] = affected(False)
        affected_panels = inventory(runs.values(), M, "all")["summaries"]
        self.assertEqual(sum(r["n"] != 6 for r in affected_panels), 7)

    def test_metric_run(self):
        from i2.analysis.report import metric_run
        r = fixture()[1, "B", A.L1]
        panels = {v: {"O": {"groups": {"middle": {"pictures": {
            "P_n_min_p01_p50_p95_p99_max": [5, 1, 1, 5, 7+v, 9, 9], "on_rate": [v, 10]}}}}}
                  for v in range(3)}
        report = dict(attempt=r.attempt, score=dict(viewers=panels), signature=r.signature,
                      diagnostic=dict(subscription=None), balance=r.balance,
                      cost=dict(unknown=[dict(path="down1", horizon="O", window="middle", evidence="physical"),
                                         dict(path="down0", horizon="O", window="first", evidence="physical")],
                                scheduled=[dict(path="down0",stage="accepted",bucket=("middle","O"),B=1001)]))
        def extract(name, unit):
            return metric_run(report, replace(M, name=name, unit=unit), r.first_run, r.dispositions)
        self.assertEqual(extract("pictures.on_rate", "share").levels, ([0,10],[1,10],[2,10]))
        self.assertEqual(extract("pictures.P.p95", "us").levels, (7,8,9))
        self.assertEqual(extract("down.accepted.B", "B").levels, (1001,UNKNOWN,0))
        with self.assertRaisesRegex(ValueError, "metric units"):
            extract("pictures.on_rate", "count")
        with self.assertRaisesRegex(ValueError, "cost stage"):
            extract("down.typo.B", "B")
        with self.assertRaisesRegex(ValueError, "mixed units"):
            levels(r, "us")
        with self.assertRaisesRegex(ValueError, "measure class"):
            inventory([], M, "maximum")
        wrong = replace(r.dispositions[0], scope=scope(0, horizon="D"))
        with self.assertRaisesRegex(ValueError, "viewer disposition"):
            levels(replace(r, dispositions=(wrong,*r.dispositions[1:])), "share")
