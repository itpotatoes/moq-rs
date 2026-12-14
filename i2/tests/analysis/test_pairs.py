import unittest
from dataclasses import replace
from fractions import Fraction as F

from i1.score import UNKNOWN, NAN
from i2 import schema as c
from i2.validity import scope, EntryFacts, Boundary, FINAL, first_entries
from i2.analysis.pairs import Measure, Run, Signature, slot, inventory, levels, reduce_metrics, metric_scope
from i2.analysis.cost import differences, LIMITS

A = c.Arm
M = Measure("pictures.sync_rate", "share", "middle", "O")
TIME = c.Timeline(c.Fixture.COMPARISON, 0, 20_000_000, 34_700_000, 37_000_000)


def verdicts(attempt, metric=M, checks=None, **kwargs):
    return reduce_metrics(attempt, TIME, metric, EntryFacts("yes"), checks or {}, ("valid",)*3, **kwargs)


def convert(run, unit, values):
    m = replace(M, unit=unit)
    return replace(run, measure=m, levels=values, dispositions=verdicts(run.attempt, m))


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
                d = verdicts(attempt)
                data = dict.fromkeys(LIMITS, 20 if arm == A.BLIND else 10)
                runs[b, cell, arm] = Run(attempt, attempt.run, signature, M, values, d,
                    {"middle": {"opened.D": data}}, "LargestObject" if arm == A.SUB else None, TIME)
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
        y = levels(convert(r, "B", (1000000, 2000000, 2000000)), "B")
        self.assertEqual(y["maximum"]["identities"], [1, 2])
        self.assertEqual(y["maximum"]["value"], 2)
        self.assertEqual(y["aggregate"]["value"], 5)
        self.assertEqual(levels(convert(r, "us", (1001, 80, 100)), "us")["maximum"]["value"], F(1001,1000))
        for missing in (UNKNOWN, NAN, None):
            y = levels(convert(r, "count", (1, missing, 2)), "count")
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
        self.assertTrue(all(r.get("timeline") == TIME for r in out["runs"]))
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
        self.assertEqual(out["deviation_first_runs"], [lost.attempt.run])
        self.assertEqual(select(out["pairs"], "B", (A.SUB, A.L1))[0]["first_runs"][1], lost.attempt.run)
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
        issue = c.Check("w5_link", c.CheckClass.TREATMENT, "wake", "link",
                        scope(start=200, boundary=end), "fault", (end,), "stop")
        proofs = {name: c.Ref("proof", n) for n, name in enumerate(sorted(FINAL), 1)}
        def affected(closed):
            result = verdicts(r.attempt, checks={c.Ref("fixture", 2): issue},
                boundaries={end: Boundary(199, proofs)},
                certified={(name, address): 190 for name, address in proofs.items()} if closed else {})
            return replace(r, dispositions=result)
        clean = inventory(runs.values(), M, "all")
        runs[key] = affected(True)
        self.assertIn("wake", runs[key].dispositions[0].disposition.diagnostic_gaps)
        self.assertEqual(inventory(runs.values(), M, "all")["summaries"], clean["summaries"])
        runs[key] = affected(False)
        self.assertEqual(levels(runs[key], "share")["v0"]["unavailable"], {"0":"treatment fault"})
        affected_panels = inventory(runs.values(), M, "all")["summaries"]
        self.assertEqual(sum(r["n"] != 6 for r in affected_panels), 7)

    def test_metric_run(self):
        from i2.analysis.report import metric_run
        r = fixture()[1, "B", A.L1]
        panels = {v: {"O": {"groups": {"middle": {"pictures": {
            "P_n_min_p01_p50_p95_p99_max": [5, 1, 1, 5, 7+v, 9, 9], "on_rate": [v, 10]}}}}}
                  for v in range(3)}
        report = dict(attempt=r.attempt, timeline=TIME, score=dict(viewers=panels), signature=r.signature,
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
        report["cost"]["unknown"][0]["path"] = "down0"
        self.assertEqual(extract("down.accepted.B", "B").levels, (UNKNOWN, 0, 0))

    def test_scoped(self):
        runs = fixture()
        key = (1, "B", A.L1)
        r = runs[key]
        proof = r.dispositions[0]
        d = proof.disposition
        def check(bad, reason):
            variant = replace(r, dispositions=(bad, *r.dispositions[1:]))
            out = levels(variant, "share")
            self.assertEqual(out["v0"]["unavailable"], {"0": reason})
            self.assertEqual(out["fast"]["value"], F(100, 3))
            runs[key] = variant
            panel = inventory(runs.values(), M, "all")
            self.assertEqual([sum(x["status"] == "complete" for x in panel[name])
                              for name in ("pairs", "interactions")], [167, 64])
        check(d, "unbound attempt")
        other = replace(r.attempt, run="a"*16)
        check(replace(proof,attempt=other), "unbound attempt")
        check(replace(proof, attempt=runs[2, "B", A.L1].attempt), "unbound attempt")
        check(replace(proof, measure=replace(M, window="first")), "unbound measure")
        for field in (dict(horizon="D"), dict(direction="viewer_to_relay"), dict(viewer=1),
                      dict(start_us=1, through_us=2), dict(dependents=("reverse.accepted.B",))):
            wrong = replace(d, scope=replace(d.scope, **field))
            check(replace(proof, disposition=wrong), "unrelated disposition")
        for state in ("invalid", "unknown", "NA"):
            check(replace(proof, disposition=replace(d, l1=state)), "endpoint "+state)
        check(replace(proof, disposition=replace(d, entry="no")), "unverified first entry")
        issue = c.Check("w5_coverage", c.CheckClass.ENDPOINT, "unknown_endpoint", "coverage",
                        d.scope, "unknown", (), "withhold")
        def with_check(gap, **options):
            return verdicts(r.attempt, checks={c.Ref("fixture", 2): gap}, **options)
        check(with_check(issue)[0], "scoped verdict UNKNOWN")
        obj = "l1.0.visual.96.1.O"
        gap = replace(issue, scope=scope(0, "relay_to_viewer", horizon="O",
                                         dependents=(obj,), shared=False))
        with self.assertRaisesRegex(ValueError, "missing object dependencies"):
            with_check(gap)
        independent = with_check(gap, edges={obj:()})
        self.assertEqual(levels(replace(r, dispositions=independent), "share")["slow"]["value"], 4)
        linked = with_check(gap, edges={obj: (d.scope.dependents[1],)})
        check(linked[0], "scoped verdict UNKNOWN")
        self.assertEqual(linked[1].disposition.worst_attempt, "UNKNOWN")
        self.assertEqual(levels(replace(r, dispositions=linked), "share")["fast"]["value"], F(100,3))
        diag = with_check(replace(issue, hook_id="w5_diagnostic", input_or_action="diagnostic",
                                  witness="missing_shadow", scope=scope()))
        self.assertEqual(levels(replace(r, dispositions=diag), "share")["slow"]["value"], 4)
        absent = reduce_metrics(r.attempt, TIME, M, EntryFacts("yes"), {}, ("absent",)*3)
        check(absent[0], "contradictory absence")
        zero = replace(r, dispositions=absent, levels=(0,0,0))
        self.assertEqual(levels(zero, "share")["all"]["value"], 0)
        self.assertEqual(metric_scope(TIME, replace(M, name="ticks.timely_rate", horizon="deadline"), 0).through_us,
                         20_000_000 + 809*1_000_000//90 + 150_000)
        self.assertEqual(metric_scope(TIME, Measure("reverse.accepted.B","B","middle","D"), 1),
                         scope(1,"viewer_to_relay",23_000_000,37_000_000,"D",
                               ("reverse.accepted.B","work.w7.1.middle.D.reverse.accepted.B"),False))

    def test_source_identity(self):
        runs = fixture()
        r = runs[1, "B", A.L1]
        picked, _ = first_entries([(r.attempt, EntryFacts("yes"))])
        self.assertEqual(replace(r, first_run=picked[r.attempt.slot]).first_run, r.attempt.run)
        with self.assertRaisesRegex(ValueError, "foreign first"):
            replace(r, first_run=runs[1, "A", A.L1].attempt)
        with self.assertRaisesRegex(ValueError, "conflicting first entry"):
            replace(r, first_run=replace(r.attempt, number=2))
        for val, reason in ((NAN, "undefined (NaN)"), (UNKNOWN, "unidentified metric")):
            runs[1, "B", A.L1] = replace(r, levels=(val,1,1))
            row = select(inventory(runs.values(), M, "all")["pairs"], "B", (A.SUB, A.L1))[0]
            self.assertEqual(row["levels"][1]["unavailable"], {"0":reason})

    def test_roster(self):
        runs = fixture()
        cadence = {(A.L1,A.L6), (A.L1,A.L30), (A.L6,A.L30)}
        common = cadence | {(A.FRESH,A.RELAY), (A.RELAY,A.L1), (A.SUB,A.L1),
                            (A.ALLBASE,A.FULL), (A.L1,A.FULL), (A.L1,A.ALLBASE)}
        for k, row in list(runs.items()):
            if k[2] == A.FULL:
                runs[k] = replace(row, levels=((1,8),)*3)
        out = inventory(runs.values(), M, "all")
        def check(kind, roster):
            expected = {(b, cell, p) for b in range(1,7) for cell, pairs in roster.items() for p in pairs}
            self.assertEqual({(row["block"],row["cell"],row["arms"]) for row in out[kind]}, expected)
        step = common | {(A.L1,A.BLIND)}
        check("pairs", {"A":common,"B":step,"C":step})
        check("interactions", {"B-A":common,"C-B":cadence})
        self.assertEqual(select(out["pairs"], "B", (A.ALLBASE,A.FULL))[0]["difference"], F(115,6))
