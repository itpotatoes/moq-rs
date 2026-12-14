from dataclasses import replace
from tempfile import TemporaryDirectory
from pathlib import Path
import sys
import subprocess
import unittest

from i2 import schema as c
from i2.validity import (Audit, Boundary, EntryFacts, FINAL, scope, reduce_attempt, first_entries,
                         FAMILIES)
from i2.tests.replay.support import attempt, Events, T


def reduce(audit, facts=EntryFacts("yes"), entry=None, l1="valid", **kwargs):
    checks = {c.Ref("audit", j+1): row for j, row in enumerate(audit.checks)}
    return reduce_attempt(entry or attempt(), facts, checks, {scope(): l1}, **kwargs)[scope()]


class Validity(unittest.TestCase):
    def test_priority(self):
        a = Audit()
        a.check("diagnostic", None, "missing_shadow")
        r = reduce(a)
        self.assertEqual((r.verdict, r.diagnostic_gaps, r.permitted), ("CLEAN", ("missing_shadow",), False))
        a.check("history", None, "missing_eligibility")
        self.assertEqual((reduce(a).treatment, reduce(a).next_action), ("unknown", "stop"))
        a.check("leak", False, "task")
        r = reduce(a, l1="unknown")
        self.assertEqual((r.verdict, r.l1, len(r.checks)), ("FAULT", "unknown", 3))
        self.assertRaises(ValueError, reduce, a, registry={})
        self.assertEqual(reduce(Audit(), outcomes={"slot"}).verdict, "OUTCOME")
        self.assertEqual(reduce(Audit(), l1="absent").verdict, "OUTCOME")
        self.assertEqual(reduce(Audit(), l1="unknown").next_action, "next_comparison")
        self.assertEqual(reduce(Audit(), EntryFacts("unknown")).next_action, "stop")

    def test_dependencies(self):
        a = Audit()
        local = scope(0, dependents=("a",), shared=False)
        other = scope(1, dependents=("b",), shared=False)
        pair = scope(dependents=("interaction",), shared=False)
        a.check("coverage", None, "validator", affected=local)
        check = {c.Ref("a", 1): a.checks[0]}
        values = {local: "unknown", other: "valid", pair: "NA"}
        edges = {"a": ["pair"], "pair": ["interaction"]}
        rows = reduce_attempt(attempt(), EntryFacts("yes"), check, values, edges=edges)
        self.assertEqual([r.verdict for r in rows.values()], ["UNKNOWN", "CLEAN", "UNKNOWN"])
        self.assertEqual(rows[other].worst_attempt, "UNKNOWN")
        a.check("shared", False, "isolation")
        check[c.Ref("a", 2)] = a.checks[1]
        rows = reduce_attempt(attempt(), EntryFacts("yes"), check, values, edges=edges)
        self.assertTrue(all(r.verdict == "FAULT" and r.next_action == "stop" for r in rows.values()))

    def test_proved_isolation(self):
        target = scope(0, through=80, shared=False)
        key = c.Ref("incident", 1)
        end = Boundary(90, {name: c.Ref("proof", i+1) for i, name in enumerate(sorted(FINAL))})
        pins = {(name, r): 89 for name, r in end.proofs.items()}
        for family, reason in (("leak", "task"), ("integration", "start_review"), ("safety", "watchdog")):
            a = Audit()
            a.check(family, False, reason, key, affected=scope(start=100, boundary=key))
            def verdict(cert):
                return reduce_attempt(attempt(), EntryFacts("yes"), {key: a.checks[0]}, {target: "valid"},
                                      boundaries={key: end}, certified=cert)[target]
            d = verdict(pins)
            self.assertEqual((d.verdict, d.next_action, d.worst_attempt), ("CLEAN", "stop", "FAULT"))
            self.assertEqual(verdict({}).verdict, "FAULT")

    def test_observation_scope(self):
        from i2.replay.evidence import observation_scope, receive_scope
        k = c.OpportunityKey(attempt().slot.stable_id, 1, "tick", 3)
        p = observation_scope(k, "O", 100)
        q = observation_scope(replace(k, index=4), "O", 100)
        other = observation_scope(replace(k, viewer=0), "O", 100)
        a = Audit()
        a.check("coverage", None, "missing_read", affected=p)
        checks = {c.Ref("audit", 1): a.checks[0]}
        endpoints = {p: "unknown", q: "valid", other: "valid"}
        rows = reduce_attempt(attempt(), EntryFacts("yes"), checks, endpoints)
        self.assertEqual([row.verdict for row in rows.values()], ["UNKNOWN", "CLEAN", "CLEAN"])
        a.check("coverage", None, "unsealed", affected=receive_scope((2, "relay_to_viewer")))
        checks[c.Ref("audit", 2)] = a.checks[1]
        rows = reduce_attempt(attempt(), EntryFacts("yes"), checks, endpoints)
        self.assertEqual([row.verdict for row in rows.values()], ["UNKNOWN", "UNKNOWN", "CLEAN"])

    def test_final(self):
        a = Audit()
        ref = c.Ref("final", 1)
        a.check("link", False, "housekeeping", ref, affected=scope(start=101, boundary=ref))
        proofs = {name: c.Ref("audit", i+1) for i, name in enumerate(sorted(FINAL))}
        certified = {(key, value): 100 for key, value in proofs.items()}
        b = {ref: Boundary(100, proofs)}
        self.assertEqual(reduce(a, boundaries=b).verdict, "FAULT")
        self.assertEqual(reduce(a, boundaries=b, certified=certified).verdict, "CLEAN")
        self.assertEqual(reduce(a, boundaries={ref: Boundary(101, proofs)}, certified=certified).verdict,
                         "FAULT")
        certified.pop(("cleanup", proofs["cleanup"]))
        self.assertEqual(reduce(a, boundaries=b, certified=certified).verdict, "FAULT")

    def test_setup(self):
        a = Audit()
        f = EntryFacts("no", True, True, True, True)
        for n in range(1, 4):
            r = reduce(a, f, replace(attempt(), number=n), "NA")
            self.assertEqual(r.verdict, "SETUP_RETRY" if n < 3 else "SETUP_EXHAUSTED")
        self.assertEqual(reduce(a, f, attempt("life"), "NA").verdict, "SETUP_EXHAUSTED")
        for field in ("ordinary_cause", "reaped", "zero_production", "withheld", "possible_release", "veto"):
            r = reduce(a, replace(f, **{field: not getattr(f, field)}), l1="NA")
            self.assertEqual(r.next_action, "stop")
        one = attempt()
        two = replace(one, number=2, run="1111111111111111")
        self.assertIsNone(first_entries([(two, EntryFacts("yes"))])[0][one.slot])
        picked, deviations = first_entries([(two, EntryFacts("yes")), (one, EntryFacts("yes"))])
        self.assertEqual((picked[one.slot], deviations), (one, (two,)))
        a.check("pressure", False, "M6", pending=True)
        self.assertEqual(reduce(a, entry=attempt(None)).next_action, "carry_pressure_pending")
        self.assertEqual(reduce(a, entry=attempt("life")).next_action, "stop")

    def test_inherited(self):
        # i1.oracle authenticates its inputs under -I -B. No expected field is a reducer input.
        if not sys.flags.isolated:
            code = "import sys,unittest;sys.path.insert(0,'.');unittest.main(module=None)"
            subprocess.run([sys.executable, "-I", "-B", "-c", code,
                            "i2.tests.replay.test_validity.Validity.test_inherited"], check=True)
            return
        from i1.test_build import expand, RUN, T, D, FOCUS, expect, Dispositions, Reductions
        from i1.checker import adjudicate
        from i1.oracle import csv_rows
        rows = csv_rows("dispositions")
        self.assertEqual(len(rows), 51)
        for row in rows:
            with self.subTest(row["case"]), TemporaryDirectory() as tmp:
                root = Path(tmp)
                expand(root, row["signals"], row["release"])
                result = adjudicate(root, RUN, int(row["try"]), T, FOCUS, D)
                expect(self, row, "signals", result)
                from i2.tests.replay.compat import focused
                out, facts, endpoints, outcomes = focused(root, RUN, int(row["try"]), FOCUS[2])
                actual = next(iter(out.recommend(facts, endpoints, role="audit", outcomes=outcomes).values()))
                # Exercise the reducer independently with its own Ref map.
                checks = {c.Ref("audit", i): x for i, x in enumerate(out.checks, 1)}
                self.assertEqual(actual, next(iter(reduce_attempt(out.trace.attempt, facts, checks,
                                 endpoints, outcomes=outcomes).values())))
                self.assertEqual((actual.verdict, actual.l1.lower()), (row["verdict"], row["focus_L1"]))
                self.assertFalse(actual.permitted)
                self.assertTrue(all(x.evidence for x in checks.values()))
                case = row["case"]
                if case in ("orphan", "resource_stop", "watchdog", "stop_no_proof"):
                    self.assertIn(c.CheckClass.SAFETY, {x.check_class for x in checks.values()})
                    self.assertEqual(actual.treatment, "verified")
                isolated = case in ("write_unknown", "disconnect_gap", "overflow")
                if isolated:
                    self.assertEqual({x.check_class for x in checks.values()}, {c.CheckClass.ENDPOINT})
                    self.assertEqual(actual.treatment, "verified")
                action = ("review_setup_retry" if row["relaunch"] == "1" else
                          "stop" if row["gate"] == "hold" and not isolated else
                          "stop" if row["gate"] == "pending" else "next_comparison")
                self.assertEqual(actual.next_action, action)
                repeat = out.recommend(replace(facts, repeated=True), endpoints, role="audit")
                self.assertEqual(next(iter(repeat.values())).next_action, "stop")
        self.assertEqual(len(csv_rows("progression")), 16)
        Reductions().test_exposure_and_progression()
        Dispositions().test_no_survivor_pairing()
