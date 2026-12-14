import unittest
from dataclasses import replace
from types import SimpleNamespace as NS

from i1.common import g, O, D, TIMELY
from i1.score import UNKNOWN, NAN, earliest
from i2 import schema as c
from i2.replay.choice import choose
from i2.replay.sub import Interval
from i2.analysis.adapter import evidence, intent_at, token
from i2.analysis.score import score_picture, picture_group, buckets, members
from i2.tests.replay.support import T
from i2.tests.analysis.support import setup, physical, proof, reads


class Score(unittest.TestCase):
    def test_cuts(self):
        ledger, p = setup()
        for edge in (-1, 0, 1):
            reads(ledger, p, b0=TIMELY+edge, a=TIMELY)
            r = score_picture(ledger, p, "O")
            self.assertEqual((r["on"], r["sync"]), (int(edge <= 0),)*2)
            for bound, tick in ((-118000, 130000), (77000, 30000)):
                reads(ledger, p, b0=tick+bound+edge, a=tick)
                r = score_picture(ledger, p, "O")
                self.assertEqual(r["gap"], bound+edge)
                self.assertEqual(r["sync"], int(-118000 <= bound+edge <= 77000))
                self.assertEqual(r["gap_below"], int(bound+edge < -118000))
                self.assertEqual(r["gap_above"], int(bound+edge > 77000))
            for name, cut in (("deadline", g(p.index)+TIMELY), ("O", O), ("D", D)):
                age = cut+edge-g(p.index)
                reads(ledger, p, b0=age, a=age)
                r = score_picture(ledger, p, name)
                self.assertEqual(r["received"], int(edge <= 0))
                self.assertEqual(r["A"], age if edge <= 0 else None)
                m = next(r for r in members(ledger) if r["key"].tier == 1)
                self.assertEqual(m["presence"][name], int(edge <= 0))
                self.assertEqual(len(m["audit_post_D"]), int(name == "D" and edge == 1))
        for ages, label in [((0, 1, 1), "late_to_O"), ((0, 0, 1), "O_to_D"),
                            ((0, 0, 0), "absent_D"), ((1, 1, 1), "by_deadline"),
                            ((UNKNOWN, 1, 1), UNKNOWN)]:
            self.assertEqual(buckets(dict(zip(("deadline", "O", "D"), ages))), label)

    def test_detail_and_gap(self):
        ledger, p = setup(selected=(1, 9))
        reads(ledger, p, b0=1000, a=120000, e0=150000)
        r = score_picture(ledger, p, "O")
        self.assertEqual((r["full_on"], r["detail_on"], r["on"], r["sync"]), (0, 1, 1, 0))
        self.assertEqual(r["sync_obstruction"], "gap_below")
        reads(ledger, p, b4=50000, a=150001, e0=150001)
        r = score_picture(ledger, p, "O")
        self.assertEqual((r["F"], r["full_on"], r["detail_on"]), (50000, 1, 0))
        self.assertEqual(r["sync_obstruction"], "late_anchor")
        ledger.journal.members[p.member("a")].receipts.clear()
        self.assertEqual(score_picture(ledger, p, "O")["sync_obstruction"], "absent_anchor")
        ledger, p = setup(selected=(9,))
        reads(ledger, p, b4=15000)
        r = score_picture(ledger, p, "O")
        self.assertEqual((r["P"], r["F"], r["gap"], r["on"], r["sync"]), (None, 15000, None, 0, 0))

    def test_denominator(self):
        rows = []
        for i, truth in ((0, 14), (1, 7), (15, 14), (16, 7), (17, 7), (18, 7)):
            ledger, pic = setup(i=i, truth=truth)
            if i in (16, 17):
                reads(ledger, pic, b0=9999)
            if i == 16:
                reads(ledger, pic, a=200000)
            rows.append(score_picture(ledger, pic, "O"))
        result = picture_group(rows, False)
        self.assertEqual([result[k] for k in ("N", "warm", "empty", "warm_empty", "post_warm_empty")],
                         [3, 2, 2, 1, 1])
        self.assertEqual(result["match_rate"], [1, 2])
        self.assertEqual(result["pair_coverage"], [1, 3])
        self.assertEqual(result["covered_failed_on_rate"], [1, 3])
        self.assertEqual(result["covered_failed_sync_rate"], [3, 3])
        self.assertEqual(result["gap_below_rate"], [1, 1])
        self.assertEqual(result["P_n_min_p01_p50_p95_p99_max"], [2]+[9999]*6)
        empty = picture_group(rows[:3], False)
        self.assertEqual(empty["detail_on_rate"], NAN)
        self.assertEqual(empty["gap_n_min_p01_p50_p95_p99_max"], [0]+[NAN]*6)
        self.assertEqual(picture_group(rows[-1:], False)["match_rate"], NAN)

    def test_attestation(self):
        ledger, p = setup()
        k = ledger.keys[p.member("b0")]
        t = ledger.inputs.timeline
        origin = T+g(p.index)
        def receipt(age):
            return c.ReceiptRef(physical(k), 3, c.Ref("fixture", age+1), origin+age)
        rr = receipt(100000)
        late = receipt(200000)
        val = c.Ref("fixture", 2)
        rows = [(late, val), (rr, val)]
        proofs = {(k, "O"): proof(k, t, "O", rr, cover=False)}
        self.assertEqual(evidence(k, t, {}, rows).receipts[0][0], 100000)
        with self.assertRaisesRegex(ValueError, "scope"):
            evidence(k, t, {(k, "O"): replace(proofs[k, "O"], horizon="D")}, rows)
        data = evidence(k, t, proofs, rows)
        self.assertEqual(data.duplicates, 1)
        self.assertEqual(earliest(data, 150000).exact, UNKNOWN)
        self.assertEqual(earliest(data, 150000).test(), 1)
        reads(ledger, p, a=90000)
        ledger.journal.members[p.member("b0")] = data
        row = score_picture(ledger, p, "O")
        self.assertEqual((row["P"], row["gap"], row["on"], row["sync"]), (UNKNOWN, UNKNOWN, 1, 1))
        data.receipts = [(160000, 1)]
        data.holes = [(10000, 140000)]
        data.through = D
        row = score_picture(ledger, p, "O")
        self.assertEqual((row["received"], row["matched"], row["on"], row["sync"]), (1, 1, UNKNOWN, UNKNOWN))
        group = picture_group([row], False)
        self.assertEqual((group["N"], group["on_rate"], group["detail_on"]), (1, UNKNOWN, 0))
        sealed = {(k, "D"): proof(k, t, "D", rr)}
        self.assertEqual(earliest(evidence(k, t, sealed, rows), 150000).exact, 100000)
        with self.assertRaisesRegex(ValueError, "contradictory"):
            evidence(k, t, {(k, "D"): proof(k, t, "D")}, rows)
        with self.assertRaisesRegex(ValueError, "earliest"):
            evidence(k, t, {(k, "O"): proof(k, t, "O", late)}, rows)
        with self.assertRaisesRegex(ValueError, "scope"):
            evidence(k, t, {(k, "O"): proof(k, t, "D", rr)}, rows)
        with self.assertRaisesRegex(ValueError, "positive identity"):
            evidence(k, t, {}, [(replace(rr, complete_us=origin-1), val)])

    def test_causes(self):
        from i1.journal import Evidence
        led, p = setup(tiles=(0,1), selected=(1,2,3,4))
        k, other = [led.keys[p.member(name)] for name in p.required]
        led.proofs[k, "O"] = proof(k, led.inputs.timeline, "O", reason="ingress")
        led.proofs[other, "O"] = proof(other, led.inputs.timeline, "O", cover=False)
        led.ages[other].through = -1
        def cause():
            return score_picture(led,p,"O")["obstruction"]
        self.assertEqual(cause(), "ingress")
        led.proofs[k, "O"] = proof(k, led.inputs.timeline, "O", reason="join")
        self.assertEqual(cause(), UNKNOWN)
        led.ages[replace(other, viewer=None)] = Evidence(receipts=[(1000,1)])
        self.assertEqual(cause(), "join")
        led.replay.work.joined = {(0,15):True}
        led.proofs[k, "O"] = proof(k, led.inputs.timeline, "O", reason="admission")
        self.assertEqual(cause(), "admission")
        led, p = setup(selected=(9,10))
        k = led.keys[p.member("b0")]
        led.proofs[k,"O"] = proof(k, led.inputs.timeline, "O", cover=False)
        led.proofs[k,"D"] = proof(k, led.inputs.timeline, "D", reason="selection")
        led.journal.members[p.member("b0")] = evidence(k, led.inputs.timeline, led.proofs, [])
        self.assertEqual(cause(), "selection")
        self.assertIn("selection", score_picture(led,p,"O")["flags"])
        led, p = setup(c.Arm.RELAY, selected=(9,10), shadow=True)
        k = led.keys[p.member("b0")]
        led.ages[replace(k,viewer=None)] = Evidence(receipts=[(2000,1)])
        led.replay.work.joined = {(0,15):None}
        led.proofs[k,"O"] = replace(proof(k, led.inputs.timeline, "O", intent=led.intents[0,15]),
                                    flags=("selection",))
        self.assertEqual(cause(), "join")
        self.assertNotIn("selection", score_picture(led,p,"O")["flags"])

    def test_tick_limit(self):
        from i2.analysis.score import viewer
        ledger, _ = setup()
        for key, delta in zip(ledger.journal.ticks, (-1,0,1)):
            ledger.journal.members[key].receipts = [(150000+delta, 1)]
        out = viewer(ledger, 0)
        self.assertEqual([r["received"] for r in out["deadline"]["ticks"]], [1,1,0])
        self.assertEqual([r["received"] for r in out["O"]["ticks"]], [1,1,1])

    def test_shadow(self):
        for arm in (c.Arm.RELAY, c.Arm.FRESH):
            for v in range(3):
                for edge in (-1, 0, 1):
                    i = 96
                    due = T+g(i)
                    j = due+150000
                    tiles = (0,1,2,3,8,9,10,11)
                    seed, _ = setup(arm, i, v, tiles=tiles)
                    frame = seed.inputs.frames[i]
                    hist = {"viewer": [], "relay": []}
                    a = c.Order(j+edge, 2, "relay")
                    expected = choose(arm, v, i, T, frame, hist, a, no_anchor=a.at_us > j)
                    missing = expected.shadow_only
                    ledger, p = setup(arm, i, v, expected.layers, 0x700, tiles,
                                      shadow=missing, decision_us=a.at_us+1)
                    intent = ledger.intents[v, i]
                    ledger.replay.decisions = NS(choices={(v,i): (expected, intent)})
                    self.assertEqual(intent_at(ledger.replay, v, i, frame), intent)
                    if missing:
                        ledger.replay.decisions.choices[v,i] = replace(expected, site="anchor"), intent
                        with self.assertRaisesRegex(ValueError, "undated shadow"):
                            intent_at(ledger.replay, v, i, frame)
                    from i1.journal import Evidence
                    for b in p.required:
                        k = ledger.keys[p.member(b)]
                        ledger.ages[replace(k,viewer=None)] = Evidence(receipts=[(1000,1)])
                    ledger.replay.work.joined = {(v,i): True if intent.executed else None}
                    row = score_picture(ledger, p, "O")
                    self.assertEqual(missing, edge == 1)
                    self.assertEqual(row["obstruction"], "selection" if not missing and not v
                                     else "join" if not intent.executed else UNKNOWN)
                    self.assertEqual((row["N"], row["actual"], row["executed"]), (1, int(not missing), edge == -1))
                    self.assertEqual(row["shadow_only"], missing)
        ledger, p = setup(c.Arm.RELAY, shadow=True)
        reads(ledger, p, b0=100, e0=500)
        r = score_picture(ledger, p, "D")
        self.assertEqual((r["selection_covered"], r["shadow_covered"], r["intent_covered"]), (0, 1, 1))
        self.assertEqual((r["shadow_full_received"], r["actual_full_on"], r["full_on"]), (1, 0, 1))
        group = picture_group([r], False)
        self.assertEqual(group["shadow_coverage"], [1, 1])
        self.assertEqual(group["intent_label"], "intent including dated shadows")
        ledger, p = setup(c.Arm.FRESH, selected=None)
        r = score_picture(ledger, p, "O")
        self.assertEqual((r["selection_covered"], r["shadow"], r["shadow_only"]), (UNKNOWN,)*3)

    def test_sub(self):
        self.assertEqual([token(x) for x in (1, 2, 31, 32)], ['b0', 'e0', 'bf', 'ef'])
        ledger, p = setup(c.Arm.SUB, selected=(9, 10))
        reads(ledger, p, b0=9000, a=8000)
        k = ledger.keys[p.member("b0")]
        r = c.ReceiptRef(physical(k), 3, c.Ref("fixture", 1), T+g(p.index)+9000)
        b = r.work.binding
        interval = Interval(b, c.Ref("fixture", 4), c.Location(0, 0), (T, 1), None)
        ledger.replay.wire.installs[b] = NS(record=NS(target=14))
        for h, windows in (("deadline", None), ("O", (interval,)), ("D", (interval,))):
            ledger.proofs[k, h] = proof(k, ledger.inputs.timeline, h, r)
            ledger.replay.work.effective[k, h] = windows
        row = score_picture(ledger, p, "O")
        self.assertEqual([row[x] for x in ("intent_covered", "effective", "older", "rescue", "older_rescue",
                                            "effective_failed_sync", "rescued_sync")], [0, 1, 1, 1, 1, 0, 1])
        self.assertEqual(row["witnesses"]["b0"], (interval,))
        self.assertEqual(next(m for m in members(ledger) if m["key"] == k)["effective"]["O"], (interval,))
        self.assertEqual(picture_group([row], True)["cross"][0]["older_rescue"], 1)
        self.assertEqual(score_picture(ledger, p, "deadline")["effective"], UNKNOWN)
        ledger.replay.work.effective[k, "O"] = (replace(interval, binding=physical(k,6).binding),)
        self.assertEqual(score_picture(ledger, p, "O")["older_rescue"], UNKNOWN)
        ledger.replay.wire.installs[b].record.target = p.index
        self.assertEqual(score_picture(ledger, p, "D")["older_rescue"], 0)
        ledger.journal.members[p.member("b0")].receipts.clear()
        ledger.proofs[k, "D"] = proof(k, ledger.inputs.timeline, "D", reason="transport")
        r = score_picture(ledger, p, "D")
        self.assertEqual((r["effective_miss"], r["obstruction"], r["older"]), (1, "transport", 0))
        blocked = ledger.keys[p.member("b4")]
        ledger.proofs[blocked, "D"] = proof(blocked, ledger.inputs.timeline, "D", reason="admission")
        self.assertEqual(score_picture(ledger, p, "D")["selected_misses"], {"admission": 1, UNKNOWN: 1})
        self.assertEqual(token(32), "ef")
