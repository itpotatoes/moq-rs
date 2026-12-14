from dataclasses import replace
from fractions import Fraction
from types import SimpleNamespace as NS
import unittest

from i1.common import digest, g, decode
from i1.score import UNKNOWN, NAN
from i2 import schema as c
from i2.replay import Inputs, Frame
from i2.replay.choice import choose, compare, Report
from i2.replay.sub import Interval, add_results, transitions
from i2.replay.timing import lag_rows
from i2.validity import scope
from i2.analysis.adapter import normalize
from i2.analysis.mechanism import lags, subscription, timing
from i2.analysis.report import analyze, artifact
from i2.tests.replay.support import T, RUN, Events, binding, control
from i2.tests.analysis.support import setup, physical, replay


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
        dated = choose(c.Arm.RELAY, 0, i, T, frame, histories, order, truth=7)
        times = [dict(viewer=0, picture=j, no_anchor=False, anchor_us=at if j==i else None,
                      lags=list(lag_rows(j, T+g(j), order if j==i else None, [commit]))) for j in range(420)]
        r.decisions = NS(choices={(0,j): (choice,intent) if j == i else (None,None) for j in range(420)},
                         timings=times, known_history=True, anchors={(0,i): NS(record=NS(order=order))},
                         shadows={(0,j): dict(freshness=compare(dated, choice) if j == i
                                                             else compare(None, None)) for j in range(420)})
        r.delays = [dict(viewer=0, j=j, domain=domain, uses=[(15,True,at+10,None,15)] if j==i and domain=="relay" else [],
                         dated_us=T+g(j+3) if j<417 else None, dated="missing" if j<417 else "tail",
                         commit=win if j==i else None, generation_us=T+g(j)+1, sample_us=T+g(j)+2,
                         due_us=T+g(j), send_us=due+1000, read_us=due+11000, validation_us=at, failures=[],
                         queue_us=None, slip_us=1, send_read_us=10000, send_commit_us=11000, offset_us=12000)
                    for domain in ("viewer", "relay") for j in range(420)]
        result = timing(ledger, 0)
        p = result["pictures"][15]
        self.assertEqual((p["freeze_age_us"], p["scheduled_age_at_freeze_us"], p["hold"]), (12010, 12010, 0))
        self.assertEqual(p["age_drift_us"], 12010)
        self.assertTrue(p["reverse_self_verified"])
        self.assertEqual((result["reports"][435]["executed_indices"], result["reports"][15]["sample_slip_us"]),
                         ([15], 2))
        self.assertEqual(result["reports"][435]["freeze_age_us"], [12010])
        self.assertEqual(result["reports"][15]["executed_indices"], [])
        self.assertEqual(result["groups"]["all"]["relay"]["applicable"], 417)
        self.assertEqual(result["groups"]["all"]["freshness"]["status"]["lag0"], 1)
        self.assertEqual(result["groups"]["all"]["freshness"]["unchanged_masks"], 0)
        self.assertEqual(result["groups"]["all"]["lags"][0]["tied_before"], 1)
        self.assertEqual(result["groups"]["all"]["lags"][3]["applicable"], 417)
        self.assertEqual(result["tail_reports"][-1]["j"], 419)
        after = replace(win, order=c.Order(at, 3, "relay"))
        series = [dict(lags=list(lag_rows(i, due, order, [Report(after, 7)])))]
        self.assertEqual(lags(series)[0]["tied_after"], 1)
        r.delays[435]["send_us"] += 1
        self.assertFalse(timing(ledger, 0)["pictures"][15]["reverse_self_verified"])
        r.delays[435]["uses"] = [(15,False,at+10,None,15)]
        r.decisions.choices[0,15] = choice, replace(intent, executed=False)
        unexecuted = timing(ledger, 0)["reports"][435]
        self.assertEqual(unexecuted["winning_indices"], [15])
        self.assertEqual(unexecuted["executed_indices"], [])

    def test_policy_lags(self):
        ledger, _ = setup(c.Arm.FRESH)
        r = ledger.replay
        d = r.decisions = NS(anchors={}, timings=[], choices={}, shadows={}, known_history=True)
        r.delays = []
        for i in range(420):
            due = T+g(i)
            order = c.Order(due+150000+int(i == 5), 2, "relay")
            commit = c.CommitRef(c.Ref("fixture",i+1), i, c.Order(due+12000,1,"relay"))
            reports = [Report(commit, 7)]
            choice = choose(c.Arm.FRESH, 0, i, T, ledger.inputs.frames[i], {"relay":reports},
                            order, no_anchor=order.at_us > due+150000, truth=7)
            d.anchors[0,i] = NS(record=NS(order=order))
            d.timings.append(dict(viewer=0, picture=i, anchor_us=order.at_us, no_anchor=choice.shadow_only,
                                  lags=list(lag_rows(i, due, order, reports))))
            d.choices[0,i] = choice, None
            d.shadows[0,i] = dict(freshness=compare(None,choice))
            r.delays.append(dict(viewer=0, j=i, domain="relay", dated_us=None, dated="tail", commit=commit,
                                 uses=[], due_us=due, send_us=None, read_us=None, validation_us=None, sample_us=None,
                                 failures=[], slip_us=None, queue_us=None, send_read_us=None, send_commit_us=None,
                                 offset_us=None))
        result = timing(ledger, 0)
        self.assertEqual(result["groups"]["all"]["lags"][0]["eligible"], 416)
        for i, reason in ((0,"startup"), (3,"before"), (5,"late_anchor")):
            lag = result["pictures"][i]["lags"][0]
            self.assertEqual((lag["eligible"], lag["ordering"], lag["reason"]), (i == 3, "before", reason))
            self.assertEqual(lag["slack_us"], 138000+int(i == 5))
        d.timings[5]["no_anchor"] = False
        self.assertFalse(timing(ledger, 0)["pictures"][5]["lags"][0]["eligible"])
        d.timings[5]["no_anchor"] = True
        del d.anchors[0,5]
        self.assertEqual(timing(ledger, 0)["pictures"][5]["lags"][0]["reason"], "no_anchor")

    def test_subscription(self):
        ledger, p = setup(c.Arm.SUB)
        r = ledger.replay
        w = r.wire
        k = ledger.keys[p.member("b0")]
        a = physical(k)
        b = a.binding
        x = T+g(15)
        e = Events(c.Arm.SUB)
        for j, (action, stage, at) in enumerate([("add","allocate",2), ("add","enqueue",3), ("add","encoded",100),
                                                 ("ok","response",24000), ("remove","encoded",34000)]):
            e.emit(control(b, 15 if action != "remove" else 16, action, stage,
                           c.Order(x+at, j+1, "viewer")))
        w.controls[b] = e.rows
        w.trace = e.trace()
        w.installs[b] = NS(at_us=x+12000)
        w.fences = {b: NS(at_us=x+48000)}
        w.offers = {b: []}
        intent = ledger.intents[0,15]
        w.complete = True
        w.intervals[b] = Interval(b, c.Ref("fixture",1), c.Location(15,0), (x+12000,1), (x+48000,2))
        r.work.physical, r.work.opens, r.work.joined = {k:{}}, {k:[]}, {}
        choices = {(0,15):(NS(layers=intent.layers), intent), (0,16):(None, replace(intent, decision=c.Order(x+33333,7,"viewer")))}
        useful = c.ReceiptRef(a, 3, c.Ref("fixture", 1), x+23000)
        other = replace(useful, work=physical(k, 6))
        r.work.rx.lookup = lambda *_: ("present", useful, None, c.Ref("fixture",9))
        r.decisions = NS(choices=choices)
        r.work.rx.positive[k].append((useful, c.Ref("fixture", 4)))
        def project():
            r.adds = tuple(add_results(w, choices, r.work.rx, r.work))
            return subscription(r)
        r.transition_rows = lambda: transitions(w, choices, r.adds)
        r.ideal = dict(occupied=2, retained=1)
        r.changes = [dict(retained=[1], reused=[], retries=[], occupancy_only=[2])]
        table = project()
        add, remove = table["transitions"]
        self.assertEqual((add["tile"], add["tier"], add["ok_lag_us"]), (0, 1, 23999))
        self.assertTrue(add["horizons"]["D"]["first_any_identified"])
        self.assertEqual(add["horizons"]["D"]["decision_useful_us"], 22999)
        self.assertEqual(add["horizons"]["D"]["validation_us"], x+24000)
        self.assertEqual(remove["change_lag_us"], 14667)
        self.assertEqual(table["counts"][0], dict(tile=0,tier=1,adds=1,removes=1))
        self.assertEqual(table["horizons"]["D"]["lags"]["scheduled_useful_us"][1], 23000)
        self.assertEqual(table["churn"]["occupancy_only"], 1)
        r.work.rx.positive[k] = [(other, c.Ref("fixture",4))]
        table = project()
        self.assertEqual(table["horizons"]["O"]["other_supplier"], 1)
        self.assertEqual(table["horizons"]["O"]["censor"], {"superseded": 1})
        self.assertEqual(table["horizons"]["O"]["lags"]["scheduled_useful_us"][1], NAN)
        self.assertEqual(table["horizons"]["D"]["no_receipt"], 1)
        r.work.rx.lookup = lambda *_: (UNKNOWN, None, None, None)
        r.work.rx.positive.clear()
        table = project()
        for h in ("deadline","O","D"):
            summary = table["horizons"][h]
            self.assertEqual((summary["no_receipt"], summary["unknown_receipt"], summary["unknown_useful"]),
                             (0,1,1))
            self.assertEqual(summary["availability"], [dict(censor=UNKNOWN, first_any=UNKNOWN,
                                                              first_useful=UNKNOWN, n=1)])
        # An unidentified earlier intent prevents an exact first-useful lag.
        later = replace(k, index=16)
        rr = replace(useful, work=physical(later), complete_us=x+47000)
        r.work.rx.positive[later] = [(rr, c.Ref("fixture",5))]
        r.work.rx.positive[k] = [(useful, c.Ref("fixture",4))]
        choices[0,16] = (choices[0,15][0], replace(intent, version=replace(intent.version, picture=16),
                                                  decision=c.Order(x+33333,7,"viewer")))
        choices.pop((0,15))
        r.work.rx.lookup = lambda *_: ("present", useful, None, c.Ref("fixture",9))
        result = project()["transitions"][0]["horizons"]["D"]
        self.assertEqual(result["first_any"], "present")
        self.assertEqual(result["first_useful"], "present")
        self.assertFalse(result["first_useful_identified"])
        self.assertIsNone(result["scheduled_useful_us"])
        self.assertIsNone(result["validation_us"])
        # W5 now withholds the candidate itself. Challenge W7 independently
        # with an otherwise plausible later supplier despite the earlier gap.
        self.assertTrue(all(a.first_useful is None and a.censor == UNKNOWN for a in r.adds))
        r.adds = tuple(replace(a, first_useful=rr, useful_validation=c.Ref("fixture",5),
                               useful_intent=choices[0,16][1].version) for a in r.adds)
        result = subscription(r)["transitions"][0]["horizons"]["D"]
        self.assertFalse(result["first_useful_identified"])
        self.assertIsNone(result["scheduled_useful_us"])
        self.assertIsNone(result["validation_us"])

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
            self.assertEqual(history["reports"][0]["expected_report_id"], 18 if v == 0 else 66)
            self.assertEqual(history["reports"][0]["report_id"], UNKNOWN)
            self.assertEqual(history["groups"]["all"]["lags"][0]["reasons"], {"startup":3, UNKNOWN:417})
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
        with self.assertRaisesRegex(ValueError, "^attempt or timeline$"):
            normalize(replace(inputs, attempt=replace(e.attempt, run="f"*16)), result, 14)
        with self.assertRaisesRegex(ValueError, "scope"):
            normalize(replace(inputs, frames=(f,)*419), result, 14)
        with self.assertRaisesRegex(ValueError, "schedule inventory"):
            normalize(inputs, replace(result, planned={}), 14)
        with self.assertRaisesRegex(ValueError, "duplicate or foreign proof"):
            normalize(inputs, replace(result, proofs=result.proofs[:1]*2), 14)

    def test_positive_projection(self):
        from i2.analysis.score import viewer
        from i2.tests.analysis.test_binding import sealed
        inputs, result, k = sealed(c.Arm.L1)
        i = k.index
        ledger = normalize(inputs, result, 14)
        self.assertEqual(timing(ledger,0)["pictures"][i]["endpoint_actual"],"relay")
        out = viewer(ledger, 0)
        r = out["O"]["pictures"][i]
        self.assertEqual((r["P"], r["on"], r["detail_on"], r["full_on"]), (130000, 1, 0, 0))
        self.assertEqual((r["selection_covered"], r["sync"]), (1, 0))
        self.assertEqual(out["D"]["pictures"][i]["received_arrival"], "by_deadline")
        self.assertEqual(out["O"]["groups"]["post_warm"]["pictures"]["on_known_success"], 1)
        invalid = tuple(replace(p,version=None) if p.key==k else p for p in result.proofs)
        with self.assertRaisesRegex(ValueError, "proof version"):
            normalize(inputs, replace(result, proofs=invalid), 14)
        rr, val = result.work.rx.positive[k][0]
        b = rr.work.binding
        foreign = replace(b, session=replace(b.session,run="f"*16))
        foreign_rr = replace(rr,work=replace(rr.work,binding=foreign))
        result.work.rx.positive[k] = [(foreign_rr,val)]
        result.proofs = tuple(replace(p, receipt=foreign_rr) if p.receipt == rr else p for p in result.proofs)
        with self.assertRaisesRegex(ValueError,"foreign receipt"):
            normalize(inputs,result,14)
