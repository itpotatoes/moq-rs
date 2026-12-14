from dataclasses import replace
from fractions import Fraction
from types import SimpleNamespace as NS
import unittest

from i1.common import digest, g, decode
from i1.score import UNKNOWN, NAN
from i2 import schema as c
from i2.replay import Inputs, Frame, replay
from i2.replay.choice import choose, Report
from i2.replay.sub import transitions
from i2.replay.timing import lag_rows
from i2.validity import scope
from i2.analysis.adapter import normalize
from i2.analysis.mechanism import lags, subscription, timing
from i2.analysis.report import analyze, artifact
from i2.tests.replay.support import T, RUN, Events, binding, control
from i2.tests.analysis.support import setup, physical


class ReportTest(unittest.TestCase):
    def test_artifact(self):
        a, b = "a"*64, "b"*64
        raw, old = artifact("pair", dict(delta=Fraction(-9, 10), empty=NAN), scope(), a, b)
        self.assertEqual(decode(raw)["table"], {"delta": [-9,10], "empty":"NaN"})
        self.assertEqual(old.result_sha256, digest(raw))
        raw2, new = artifact("pair", {}, scope(), a, "c"*64, prior=old, review_sha256=b)
        self.assertEqual(new.prior_result_sha256, digest(raw))
        self.assertNotEqual(raw2, raw)
        with self.assertRaisesRegex(ValueError, "changed evidence"):
            artifact("pair", {}, scope(), b, a, prior=old, review_sha256=a)
        with self.assertRaisesRegex(ValueError, "reviewed"):
            artifact("pair", {}, scope(), a, b, prior=old)

    def test_timing(self):
        ledger, _ = setup(c.Arm.FRESH)
        r = ledger.replay
        i = 15
        due = T+g(i)
        frame = ledger.inputs.frames[i]
        at = due+12000
        order = c.Order(at, 2, "relay")
        win = c.CommitRef(c.Ref("fixture", 2), i, c.Order(at, 1, "relay"))
        commit = Report(win, 7)
        histories = dict(viewer=[], relay=[commit])
        choice = choose(c.Arm.FRESH, 0, i, T, frame, histories, order, truth=7)
        intent = replace(ledger.intents[0, i], candidate=win, winner=win, decision=c.Order(at+10, 5, "relay"))
        times = [dict(viewer=0, picture=j, no_anchor=False, anchor_us=at if j==i else None,
                      lags=list(lag_rows(j, T+g(j), order if j==i else None, [commit]))) for j in range(420)]
        r.decisions = NS(choices={(0,j): (choice,intent) if j == i else (None,None) for j in range(420)},
                         timings=times, known_history=True, anchors={(0,i): NS(record=NS(order=order))},
                         shadows={(0,j): dict(freshness=dict(status="lag0" if j==i else UNKNOWN,
                                                             mask_changed=False)) for j in range(420)})
        r.delays = [dict(viewer=0, j=j, domain=domain, uses=[(15,True)] if j==i else [],
                         dated_us=T+g(j+3) if j<417 else None, dated="missing" if j<417 else "tail",
                         commit=win if j==i else None, generation_us=T+g(j)+1, sample_us=T+g(j)+2,
                         due_us=T+g(j), send_us=due+1000, read_us=due+11000, validation_us=at, failures=[],
                         queue_us=None, slip_us=1, send_read_us=10000, send_commit_us=11000, offset_us=12000)
                    for domain in ("viewer", "relay") for j in range(420)]
        result = timing(ledger, 0)
        p = result["pictures"][15]
        self.assertEqual((p["freeze_age_us"], p["scheduled_age_at_freeze_us"], p["hold"]), (12009, 12010, 0))
        self.assertEqual(p["age_drift_us"], 12010)
        self.assertTrue(p["reverse_self_verified"])
        self.assertEqual((result["reports"][15]["executed_indices"], result["reports"][15]["sample_slip_us"]),
                         ([15], 2))
        self.assertEqual(result["groups"]["all"]["relay"]["applicable"], 417)
        self.assertEqual(result["groups"]["all"]["freshness"]["status"]["lag0"], 1)
        self.assertEqual(result["groups"]["all"]["freshness"]["unchanged_masks"], 420)
        self.assertEqual(result["groups"]["all"]["lags"][0]["tied_before"], 1)
        self.assertEqual(result["groups"]["all"]["lags"][3]["applicable"], 417)
        self.assertEqual(result["tail_reports"][-1]["j"], 419)
        after = replace(win, order=c.Order(at, 3, "relay"))
        series = [dict(lags=list(lag_rows(i, due, order, [Report(after, 7)])))]
        self.assertEqual(lags(series)[0]["tied_after"], 1)
        r.delays[435]["send_us"] += 1
        self.assertFalse(timing(ledger, 0)["pictures"][15]["reverse_self_verified"])

    def test_subscription(self):
        ledger, p = setup(c.Arm.SUB)
        r = ledger.replay
        w = r.wire
        k = ledger.keys[p.member("b0")]
        a = physical(k)
        b = a.binding
        x = T+g(15)
        e = Events(c.Arm.SUB)
        for j, (action, stage, at) in enumerate([("add","enqueue",3), ("add","sent",100),
                                                 ("ok","response",13000), ("remove","sent",34000)]):
            e.emit(control(b, 15 if action != "remove" else 16, action, stage,
                           c.Order(x+at, j+1, "viewer")))
        w.controls[b] = e.rows
        w.trace = e.trace()
        w.installs[b] = NS(at_us=x+12000)
        w.fences = {b: NS(at_us=x+48000)}
        w.offers = {b: []}
        intent = ledger.intents[0,15]
        choices = {(0,15):(None, intent), (0,16):(None, replace(intent, decision=c.Order(x+33333,7,"viewer")))}
        useful = c.ReceiptRef(a, 3, c.Ref("fixture", 1), x+10000)
        other = replace(useful, work=physical(k, 6))
        r.adds = (c.AddResult(b, 15, "O", "present", "missing", "missing", "missing",
                              None, None, None, None, other, "superseded", "cancelled"),
                  c.AddResult(b, 15, "D", "present", "present", "present", "present",
                              useful, useful, c.Ref("fixture", 3), intent.version, None, "none", "validated"))
        r.transition_rows = lambda: transitions(w, choices, r.adds)
        r.ideal = dict(occupied=2, retained=1)
        r.changes = [dict(retained=[1], reused=[], retries=[], occupancy_only=[2])]
        table = subscription(r)
        add, remove = table["transitions"]
        self.assertEqual((add["tile"], add["tier"], add["ok_lag_us"]), (0, 1, 12999))
        self.assertEqual(add["horizons"]["D"]["decision_useful_us"], 9999)
        self.assertEqual(add["horizons"]["D"]["validation_us"], x+13000)
        self.assertEqual(remove["change_lag_us"], 14667)
        self.assertEqual(table["counts"][0], dict(tile=0,tier=1,adds=1,removes=1))
        self.assertEqual(table["horizons"]["O"]["other_supplier"], 1)
        self.assertEqual(table["horizons"]["O"]["censor"], {"superseded": 1})
        self.assertEqual(table["horizons"]["D"]["lags"]["scheduled_useful_us"][1], 10000)
        self.assertEqual(table["horizons"]["O"]["lags"]["scheduled_useful_us"][1], NAN)
        self.assertEqual(table["churn"]["occupancy_only"], 1)

    def test_missing_journals(self):
        e = Events(c.Arm.SUB)
        f = Frame({1:50, 2:50}, {0:10})
        inputs = Inputs(e.attempt, e.time, ("fixture",), (f,)*420, {v:(7,)*420 for v in range(3)}, "AbsoluteStart")
        result = replay(inputs, {})
        out = analyze(inputs, result, phase=14)
        self.assertEqual(len(out["score"]["objects"]), 6300)
        for v in range(3):
            scores = out["score"]["viewers"][v]
            self.assertEqual(len(scores["O"]["pictures"]), 420)
            self.assertEqual(len(scores["O"]["ticks"]), 1260)
            for h in ("deadline", "O", "D"):
                groups = scores[h]["groups"]
                for name, n, primary in (("all",420,405), ("post_warm",405,405),
                                        ("warm",15,0), ("first",90,75), ("middle",180,180), ("last",150,150)):
                    group = groups[name]
                    self.assertEqual(group["pictures"]["N"], primary)
                    self.assertEqual(group["pictures"]["on_unknown"], primary)
                    self.assertEqual(group["ticks"]["planned"], n*3)
                    self.assertEqual(group["anchors"]["planned"], n)
                    self.assertEqual(group["anchors"]["received_unknown"], n)
                self.assertEqual(groups["middle"]["pictures"]["on_rate"], UNKNOWN)
            self.assertEqual(scores["D"]["ticks"][-1]["index"], 1259)
            start = out["diagnostic"]["startup"][v]
            self.assertEqual([len(x["arrivals"]["D"]["ticks"]) for x in start["rows"]], [3]*30)
            self.assertEqual([x["source_phase"] for x in start["rows"][:2]], [14,0])
            self.assertEqual([x["planned"] for x in start["groups"].values()], [3,12,15])
            history = out["diagnostic"]["timing"][v]
            self.assertEqual(history["reports"][0]["report_id"], 18 if v == 0 else 66)
            self.assertEqual(history["groups"]["all"]["lags"][0]["reasons"], {UNKNOWN:420})
            self.assertEqual(len(history["tail_reports"]), 6)
        self.assertEqual(out["diagnostic"]["subscription"]["unknown_changes"], 420)
        self.assertTrue(out["diagnostic"]["checks"])
        self.assertTrue(out["cost"]["unknown"])
        self.assertEqual(out["cost"]["physical"]["attempts"], [])
        with self.assertRaisesRegex(ValueError, "phase"):
            normalize(inputs, result, 0)
        for name in ("cost","balance","diagnostic","score"):
            raw, record = artifact(name, out[name], scope(), "a"*64, "d"*64)
            self.assertEqual(record.result_sha256, digest(raw))
        with self.assertRaisesRegex(ValueError, "attempt"):
            normalize(replace(inputs, attempt=replace(e.attempt, run="f"*16)), result, 14)
        with self.assertRaisesRegex(ValueError, "scope"):
            normalize(replace(inputs, frames=(f,)*419), result, 14)
        with self.assertRaisesRegex(ValueError, "schedule inventory"):
            normalize(inputs, replace(result, planned={}), 14)
        with self.assertRaisesRegex(ValueError, "duplicate or foreign proof"):
            normalize(inputs, replace(result, proofs=result.proofs[:1]*2), 14)

    def test_positive_projection(self):
        """Synthetic W5 result vector, independent of the no-journal negative."""
        from i2.analysis.score import viewer
        from i2.tests.analysis.support import proof
        e = Events(c.Arm.L1)
        frame = Frame({1:64, 2:64}, {0:10})
        inputs = Inputs(e.attempt, e.time, ("fixture",), (frame,)*420, {v:(7,)*420 for v in range(3)})
        result = replay(inputs, {})
        i = 15
        partial, _ = setup(tiles=(0,))
        intent = partial.intents[0, i]
        choice = choose(c.Arm.L1, 0, i, T, frame, {"relay":[]}, truth=7)
        result.decisions.choices[0, i] = (choice, intent)
        k = c.OpportunityKey(e.slot, 0, "visual", i, 1)
        receipt = c.ReceiptRef(physical(k), 3, c.Ref("fixture", 1), T+g(i)+130000)
        result.work.rx.positive[k].append((receipt, c.Ref("fixture", 2)))
        rows = []
        for p in result.proofs:
            if p.key == k:
                p = proof(k, e.time, p.horizon, receipt, intent=intent)
            elif p.key.viewer == 0 and p.key.index == i and p.key.media == "visual":
                p = proof(p.key, e.time, p.horizon, intent=intent, reason="transport")
            rows.append(p)
        ledger = normalize(inputs, replace(result, proofs=tuple(rows)), 14)
        out = viewer(ledger, 0)
        r = out["O"]["pictures"][i]
        self.assertEqual((r["P"], r["on"], r["detail_on"], r["full_on"]), (130000, 1, 0, 0))
        self.assertEqual((r["selection_covered"], r["sync"]), (1, UNKNOWN))
        self.assertEqual(out["D"]["pictures"][i]["received_arrival"], "by_deadline")
        self.assertEqual(out["O"]["groups"]["post_warm"]["pictures"]["on_known_success"], 1)
        with self.assertRaisesRegex(ValueError, "proof version"):
            normalize(inputs, result, 14)
