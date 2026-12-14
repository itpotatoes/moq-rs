import unittest
from fractions import Fraction
from dataclasses import replace

from i1.common import g
from i1.score import UNKNOWN, NAN
from i2 import schema as c
from i2.analysis.cost import Accounting, Reading, costs, burst, differences, LIMITS, native, native_window, sample_digest
from i2.tests.analysis.support import setup, physical, reads, T, Events
from i2.tests.replay.support import control


class Costs(unittest.TestCase):
    def test_imbalance(self):
        a = dict.fromkeys(LIMITS, 100)
        b = {k: 100+x for k, x in LIMITS.items()}
        self.assertEqual(LIMITS, dict(visual_B=5, opens=5, bases=5, enhancements=5, p95_B=10, changed_tiles=10))
        self.assertFalse(differences(a, b)["flagged"])
        for key in LIMITS:
            x = differences(a, b | {key: b[key]+1})
            self.assertTrue(x["flagged"])
            row = x["measures"][key]
            self.assertEqual(row["signed"], -LIMITS[key]-1)
            self.assertEqual(row["absolute"], LIMITS[key]+1)
            self.assertEqual(row["relative"], Fraction(-LIMITS[key]-1, 100))
        zero = dict.fromkeys(LIMITS, 0)
        self.assertFalse(differences(zero, zero)["flagged"])
        self.assertEqual(differences(zero, zero)["measures"]["opens"]["relative"], NAN)
        self.assertTrue(differences(zero, zero | {"opens":1})["flagged"])
        self.assertEqual(differences(a, a | {"bases":UNKNOWN})["flagged"], UNKNOWN)

    def test_burst(self):
        series = [[(1, 20)]]+[[] for _ in range(20)]+[[(5, 50)]]
        series[1:4] = [[(3, 3), (4, 10)], [(4, 7)], [(2, 101)]]
        self.assertEqual(burst(series, 1, 21),
                         dict(visual_B=121, opens=4, bases=1, enhancements=3, changed_tiles=3, p95_B=13))
        series[1] = None
        self.assertEqual(burst(series, 1, 21), dict.fromkeys(LIMITS, UNKNOWN))
        self.assertEqual(burst(series, 4, 20)["p95_B"], 0)

    def test_costs(self):
        ledger, pic = setup()
        e = Events(c.Arm.L1)
        w = ledger.replay.work
        k = ledger.keys[pic.member("b0")]
        k2 = ledger.keys[pic.member("e0")]
        a, b = physical(k), physical(k2, 4)
        due = T+g(15)
        def order(at):
            return c.Order(at, len(e.rows)+1, "relay")
        def poll(key, work, stage, at, size, offset=0):
            result = "acquired" if stage == "Open" else "progress"
            e.emit(c.Poll(work, stage, 3, order(at), at, offset, size, size,
                          result, False, 0), at)
            w.polls[key].append(e.rows[-1])
        e.emit(c.Admission(a, None, None, None, order(due+4)))
        w.admissions[k].append(e.rows[-1])
        poll(k, a, "Open", due+5, 0)
        poll(k, a, "Prefix", due+6, 7)
        poll(k, a, "Framing", due+7, 9)
        poll(k, a, "Application", due+8, 20)
        poll(k, a, "Application", due+9, 30, 20)
        poll(k, a, "Application", due+150001, 14, 50)
        poll(k2, b, "Application", due+10, 48)
        e.emit(c.RangeDelta(b, c.Order(due+11, 1, "transport"), 3, 48, 64, "abandon", None), due+11)
        reads(ledger, pic, b0=160000)
        w.rx.positive[k].append((c.ReceiptRef(a, 3, c.Ref("fixture", 10), due+160000), c.Ref("fixture", 11)))
        for n, (at, direction) in enumerate(((T-1, "up"), (T+14000000, "down"))):
            e.emit(c.Datagram(c.Profile.STEP, "media", direction, n+1, "send", 433, 0, 0, None, None, None, len(e.rows)+1), at)
        e.emit(control(a.binding, 15, "add", "encoded", c.Order(due, 8, "viewer")))
        e.emit(c.Generation(c.Schedule(k, T, g(15), due, 16, due+150000), due, "generated"), due)
        ledger.replay.trace = e.trace()
        out = costs(ledger, Accounting(frozenset({"down0"})))
        rows = {(r["bucket"][1], r["path"], r["kind"], r["stage"]): r for r in out["scheduled"]
                if r["bucket"][0] == "all"}
        def row(stage, h="D", kind="base", path="down0"):
            self.assertIn((h, path, kind, stage), rows)
            return rows[h, path, kind, stage]
        self.assertEqual(row("intended")["B"], 64)
        start = next(x for x in out["startup"] if x["path"] == "down0" and x["i"] == 15)
        self.assertEqual((start["base_opened_objects"], start["base_accepted_objects"]), (1, 1))
        self.assertEqual(row("planned")["objects"], 2)
        self.assertEqual(row("suppressed")["B"], 64)
        for key in ("admitted", "opened", "handed_off", "validated"):
            self.assertEqual(row(key)["B"], 64)
        self.assertEqual(row("accepted")["objects"], 1)
        self.assertEqual(row("accepted")["header_B"], 32)
        self.assertEqual(row("accepted")["payload_B"], 32)
        self.assertEqual(row("accepted", path="replicas")["B"], 64)
        self.assertEqual(row("partial", "deadline")["B"], 50)
        self.assertEqual(row("delayed")["B"], 14)
        self.assertEqual(row("partial", kind="enhancement")["B"], 48)
        self.assertEqual(row("abandoned", kind="enhancement")["payload_B"], 16)
        self.assertEqual(row("accepted_without_D_receipt", kind="enhancement")["B"], 48)
        self.assertEqual((row("WT")["B"], row("MoQT")["B"]), (7, 9))
        self.assertNotIn(("deadline", "down0", "base", "validated"), rows)
        self.assertEqual(out["balance"]["post_warm"]["accepted.deadline"]["visual_B"], 98)
        self.assertEqual(out["balance"]["post_warm"]["validated.O"]["visual_B"], 64)
        self.assertEqual(out["balance"]["post_warm"]["opened.D"]["opens"], 1)
        self.assertEqual(costs(ledger)["balance"]["post_warm"]["opened.D"]["opens"], UNKNOWN)
        self.assertEqual([(r["bucket"], r["path"], r["B"]) for r in out["actual"] if r["kind"] == "UDP"],
                         [(-1, "proxy_up", 433), (140, "proxy_down", 433)])
        self.assertEqual([(r["path"], r["B"]) for r in out["actual"] if r["kind"] == "control"],
                         [("reverse0", 16)])
        self.assertEqual(sum(r["B"] for r in out["actual"] if r["stage"] == "generated" and
                             r["path"] == "down0"), 64)
        self.assertEqual(sum(r["B"] for r in out["actual"] if r["stage"] == "partial" and
                             r["path"] == "down0"), 48)
        grid = {r["bin"]: r["epoch"] for r in out["grid"]}
        self.assertEqual((grid[-1], grid[0], grid[140]), ("setup", "media", "drain"))
        self.assertEqual(sum(r["B"] for r in out["actual"] if r["path"] == "down0" and
                             r["kind"] == "base" and r["stage"] == "accepted" and r["bucket"] == 5), 50)

    def test_native(self):
        ledger, _ = setup()
        e = Events(c.Arm.L1)
        reading = []
        for i in range(2):
            at = T+i*100
            source = c.Ref("fixture", i+1)
            reading.extend([Reading(source, at, "down0", "loss", "packets", i+1),
                            Reading(source, at, "down0", "flight", "B", 30-i, True)])
            e.emit(c.Sample("transport", at, 1, True, sample_digest(reading[-2:]), None), at)
        ledger.replay.trace = e.trace()
        complete = frozenset({("down0","loss","packets"), ("down0","flight","B")})
        account = Accounting(readings=tuple(reading), complete_series=complete)
        rows = native(ledger, account)
        self.assertEqual([(r["name"], r["value"]) for r in rows], [("flight", 30), ("loss", 3)])
        self.assertEqual(rows[1]["bins"], [dict(bin=0, observed=3)])
        self.assertEqual(native(ledger, Accounting(readings=tuple(reading)))[0]["value"], UNKNOWN)
        partial = native(ledger, Accounting(readings=tuple(reading)))[1]
        self.assertEqual(native_window(partial,T,T+100), dict(observed=1, complete=False, value=UNKNOWN))
        self.assertEqual(native_window(rows[1],T,T+100), dict(observed=1, complete=True, value=1))
        self.assertEqual(native_window(rows[0],T,T+200)["observed"], 30)
        self.assertFalse(native_window(rows[0],T+200,T+300)["complete"])
        intervals = frozenset([("down0","loss","packets",T,T+100)])
        local = native(ledger, replace(account, complete_series=frozenset(), complete_intervals=intervals))[1]
        self.assertEqual(native_window(local,T,T+100)["value"], 1)
        self.assertEqual(native_window(local,T,T+101)["value"], UNKNOWN)
        with self.assertRaisesRegex(ValueError, "duplicate"):
            native(ledger, replace(account, readings=tuple(reading*2)))
        ledger.replay.trace.seals.clear()
        with self.assertRaisesRegex(ValueError, "unbound"):
            native(ledger, account)
        with self.assertRaisesRegex(ValueError, "unbound"):
            native(ledger, replace(account, readings=(replace(reading[0], source=c.Ref("wrong", 7)),)))

    def test_native_source(self):
        ledger, _ = setup()
        ref = c.Ref("fixture",1)
        r = Reading(ref, T+6, "down0", "loss", "packets", 11)
        sample = c.Sample("transport", T+5, 1, True, sample_digest([r]), None)
        account = Accounting(readings=(r,), complete_series=frozenset([("down0","loss","packets")]))
        for source, reading in ((replace(sample, valid=False),r), (replace(sample, connection=3),r),
                                (replace(sample, series="socket"),r), (sample,replace(r, value=99)),
                                (sample,replace(r,at_us=T+5)), (sample,replace(r,unit="B")),
                                (sample,replace(r,gauge=True)), (sample,replace(r,path="reverse0")),
                                (c.ReportFailure(0,0,"enqueue","lost",None),r)):
            e = Events(c.Arm.L1)
            e.emit(source, T+6)
            ledger.replay.trace = e.trace()
            table = native(ledger, replace(account, readings=(reading,)))
            self.assertTrue(all(x["value"] == UNKNOWN and not x["complete"] for x in table))
            self.assertFalse(any(x["bins"] for x in table))

        e = Events(c.Arm.L1)
        e.emit(sample,T+6)
        e.rows[0] = replace(e.rows[0], producer="W6")
        ledger.replay.trace = e.trace()
        self.assertFalse(native(ledger, account)[0]["complete"])

    def test_audit(self):
        from i2.analysis.audit import physical as audit
        from i2.replay.sub import Interval
        ledger, p = setup(c.Arm.SUB)
        r = ledger.replay
        k = ledger.keys[p.member("b0")]
        work = physical(k)
        b = work.binding
        r.wire.bindings, r.wire.complete = {b}, True
        r.checks = ()
        x = T+g(15)
        r.wire.intervals[b] = Interval(b, c.Ref("fixture", 4), c.Location(15, 0), (x, 1), (x+160000, 12))
        e = Events(c.Arm.SUB)
        e.emit(c.Poll(work, "Open", 3, c.Order(x+150001, 10, "relay"),
                      x+150002, 0, 0, 0, "acquired", False, 0), x+150002)
        e.emit(c.Poll(work, "Application", 3, c.Order(x+150003, 11, "relay"),
                      x+160001, 0, 24, 24, "progress", False, 12), x+160001)
        e.emit(c.Poll(work, "Application", 3, c.Order(x+160002, 13, "relay"),
                      x+160003, 24, 12, 12, "progress", False, 0), x+160003)
        r.trace = e.trace()
        out = audit(ledger, {"down0"})
        observed = out["observed_by_path"]["down0"]
        self.assertEqual((observed["opens"], observed["late_opens"]), (1, 1))
        self.assertEqual((observed["partial_B"], observed["after_fence_B"]), (36,36))
        self.assertEqual((observed["unauthorized_B"], observed["racing_B"]), (12,12))
        self.assertEqual(out["attempts"][0]["unauthorized"], [c.Ref("fixture", 3)])
        r.wire.intervals.clear()
        r.wire.complete = False
        self.assertEqual(audit(ledger, set())["attempts"][0]["unauthorized"], UNKNOWN)
