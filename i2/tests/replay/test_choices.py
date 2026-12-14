import random
import unittest
from dataclasses import replace

from i2 import schema as c
from i2.replay.choice import Frame, Report, choose, churn, compare, g, select, track
from i2.replay.timing import lag_rows, trigger_matches, intent_matches
from i2.replay.work import obstruction

T = 20_000_000
RUN = "1234567890abcdef"
A = c.Arm
FRAME = Frame(dict.fromkeys(range(1, 33), 64), dict.fromkeys(range(16), 1))


def report(j, at, seq, mask=7, domain="relay"):
    return Report(c.CommitRef(c.Ref(domain, seq), j, c.Order(at, seq, domain)), mask)


def decide(arm, v, i, reports=(), a=None, local=(), frame=FRAME, **opts):
    return choose(arm, v, i, T, frame, dict(viewer=local, relay=reports), a, **opts)


class Choices(unittest.TestCase):
    def test_arms(self):
        for v in range(3):
            i = 15
            due = T+g(i)
            a = c.Order(due+20000+v, 4, "relay")
            old, new = report(12, due, 1), report(14, a.at_us-1, 2, 56)
            for arm in A:
                r = decide(arm, v, i, [new, old], a, [report(12, due, 2, 56, "viewer")])
                self.assertEqual(r.site, "anchor" if arm in (A.RELAY, A.FRESH)
                                 else "viewer_fifo" if not v and arm == A.SUB else "scheduled")
                if v:
                    self.assertEqual(r.layers, (5, 7, 8, 9, 10, 11, 12, 13) if arm == A.FRESH
                                     else (31, 1, 2, 3, 4, 5, 6, 7))
                if v == 0 and arm in (A.RELAY, A.L1, A.L6):
                    self.assertEqual(r.layers, (1, 2, 3, 4, 5, 6))
                if v == 0 and arm in (A.FRESH, A.SUB):
                    self.assertEqual(r.layers, (7, 8, 9, 10, 11, 12))
                for startup in range(3):
                    s = decide(arm, v, startup, [report(0, T, 1)], a=c.Order(T+g(startup), 2, "relay"))
                    self.assertIsNone(s.winner)
                    self.assertEqual(len(s.layers), 32 if v or arm in (A.FULL, A.ALLBASE) else 8)
            self.assertEqual(compare(decide(A.RELAY, v, i, [old, new], a),
                                     decide(A.FRESH, v, i, [old, new], a))["status"], "lag1")

    def test_fixed(self):
        sizes = {1: 9000, 2: 8193, 3: 6000, 4: 4096, 5: 6000, 6: 4096, 7: 50, 8: 50}
        frame = Frame(sizes, {0: 3, 1: 5, 2: 3, 3: 7})
        self.assertEqual(select(frame, 2, "ALLBASE"), (5, 6, 7, 1, 3, 4))
        self.assertEqual(decide(A.BLIND, 0, 3, frame=frame).layers, (7, 8, 1, 2, 3, 4))
        self.assertEqual(decide(A.FULL, 0, 3, frame=frame).visual_B, sum(sizes.values()))
        self.assertEqual(select(Frame({}, {}), 0, "H", 7), ())
        row = decide(A.SUB, 0, 3, local=[report(0, T, 1, 224, "viewer")], frame=frame)
        self.assertEqual((row.layers, row.names([11, 12, 5])), ((7,), (11, 12)))
        self.assertEqual(row.reason, "first_base")

    def test_hold(self):
        for arm, n, last in ((A.L1, 417, 1), (A.L6, 70, 3), (A.L30, 14, 27)):
            rows = [decide(arm, 0, i, [report(0, T, 1)]) for i in range(3, 420)]
            self.assertEqual((sum(r.refresh == r.i for r in rows), 420-rows[-1].refresh), (n, last))
        row = decide(A.L30, 0, 32, [report(0, T, 1), report(3, T+g(3), 2)],
                     frame=Frame({5: 42, 6: 42}, {2: 10}))
        self.assertEqual(g(3), 100000)
        self.assertEqual(row.mask, 7)
        self.assertEqual((row.age, row.refresh, row.layers), (32, 3, (5, 6)))
        self.assertEqual(decide(A.L30, 0, 44, [report(0, T, 1), report(34, T+g(34), 2)]).reason, "stale")
        self.assertEqual(decide(A.L6, 0, 8, [report(1, T+g(4), 1)]).reason, "missing")

    def test_equal_g(self):
        from i2.replay.timing import anchor_fence, reverse_delay
        self.assertIsNone(reverse_delay(None, T, T))
        self.assertFalse(reverse_delay(T, T+9999, T+10000))
        self.assertTrue(reverse_delay(T, T+10000, T+10000))
        due = T+g(15)
        earlier = report(12, due, 1)
        later = report(12, due, 3)
        a = c.Order(due, 2, "relay")
        self.assertFalse(anchor_fence(due, a, [later]))
        self.assertTrue(anchor_fence(due, a, [earlier, report(13, due+1, 4)]))
        for v in range(3):
            for arm in c.Arm:
                r = decide(arm, v, 15, [earlier], a)
                if r.cutoff in (c.Use.F, c.Use.R) or r.cutoff == c.Use.RELAY and r.refresh == 15:
                    self.assertEqual(r.winner, earlier.commit)

    def test_ties(self):
        for v in range(3):
            i = 419
            due = T+g(i)
            a = c.Order(due+12345, 10, "relay")
            for lag in range(3):
                early = report(i-lag, a.at_us, 9)
                late = report(i-lag, a.at_us, 11)
                for row, ok in ((early, True), (late, False)):
                    f = decide(A.FRESH, v, i, [row], a)
                    self.assertEqual(bool(f.winner), ok)
                    self.assertIsNone(decide(A.RELAY, v, i, [row], a).winner)
                    self.assertEqual(list(lag_rows(i, due, a, [row]))[lag]["eligible"], ok)
            for age in (6, 7):
                reports = [report(i-age, due+1, 2), report(i-1, a.at_us+1, 12)]
                r, f = (decide(arm, v, i, reports, a) for arm in (A.RELAY, A.FRESH))
                self.assertIsNone(r.winner)
                self.assertEqual(f.reason, "usable" if age == 6 else "stale")
                if age == 6:
                    self.assertEqual(compare(r, f)["status"], "dated_recovery")
            self.assertEqual(decide(A.FRESH, v, 10, [report(11, due, 1)],
                                    c.Order(T+g(10), 9, "relay")).mask, None)

    def test_endpoints(self):
        due = T+g(15)
        relay = [report(11, due, 1), report(12, due+1, 2)]
        local = [report(12, due, 1, 56, "viewer")]
        a, b = (decide(arm, 0, 15, relay, local=local, truth=56) for arm in (A.L1, A.SUB))
        self.assertIsNotNone(a.winner)
        self.assertIsNotNone(b.winner)
        self.assertEqual((a.winner.index, b.winner.index, b.age_us), (11, 12, 100000))
        self.assertEqual(compare(a, b)["coverage"], (False, True))
        self.assertEqual(b, decide(A.SUB, 0, 15, [], local=local, truth=56))
        self.assertEqual(b.history.eligible_words[0], 1 << 12)
        self.assertEqual(b.history.high_water_seq, 1)

    def test_shadow(self):
        due = T+g(96)
        reports = [report(93, due, 1, 7 << 9)]
        for v in range(3):
            for arm in (A.RELAY, A.FRESH):
                self.assertIsNone(decide(arm, v, 96, reports))
                for offset in (149999, 150000, 150001):
                    anchor = c.Order(due+offset, 2, "relay")
                    for truth in (7 << 8, 7 << 9):
                        s = decide(arm, v, 96, reports, anchor, no_anchor=offset > 150000, truth=truth)
                        self.assertEqual(s.shadow_only, offset > 150000)
                        if not v:
                            self.assertEqual(s.truth_covered, truth == 7 << 9)
        self.assertEqual(obstruction("missing", [("ingress", True), ("join", False),
                         ("admission", False)]), (("join", "admission"), "join"))
        self.assertEqual(obstruction("missing", [("ingress", None), ("join", False)])[1], "unknown")

    def test_trigger(self):
        due = T+g(15)
        a = c.Order(due+1, 2, "relay")
        s = decide(A.RELAY, 0, 15, [report(12, due, 1)], a)
        v = c.IntentVersion(RUN, 0, 15, 1, "actual")
        anchor = c.Ref("r", 2)
        tr = c.DecisionTrigger(v, "anchor", c.Order(due+1, 3, "relay"), due, 15,
                               c.Use.R, due, anchor, s.history)
        self.assertTrue(trigger_matches(s, tr, anchor, due))
        self.assertFalse(trigger_matches(s, replace(tr, site="scheduled"), anchor, due))
        self.assertFalse(trigger_matches(s, replace(tr, history=replace(s.history, high_water_seq=0)),
                                         anchor, due))
        intent = c.Intent(v, c.Ref("r", 3), s.candidate, s.winner, 7, 65535, s.layers, "usable",
                          c.Order(due+150001, 4, "relay"), False, False, None)
        self.assertTrue(intent_matches(s, intent, 65535))
        self.assertFalse(intent_matches(s, replace(intent, layers=(1,)), 65535))


# Reproduce §2.3 arithmetic from the registered generator and q10 metadata, never a live path.
Z = 10000 * int.from_bytes(b"MV/I2/20261214/task_222c30f8eb77/v1", "big")
PHASES = (9, 11, 14, 6, 4, 1)


def masks(block, dwell):
    root = Z+block*100+1
    def stream(n):
        return random.Random(1000*root+n)
    def walk(n):
        rng = stream(n)
        x, path = rng.randrange(16), []
        while len(path) < 432:
            path.extend([x]*rng.randint(*dwell))
            sign = rng.choice((-1, 1))
            for _ in range(3):
                x = (x+sign) % 16
                path.append(x)
        return path
    common, own, cluster = walk(170), walk(0), walk(171)
    shift = stream(180).randrange(-1, 2)
    rng = stream(160)
    mode = rng.randrange(3)
    result = []
    for i in range(420):
        if i and i % 6 == 0:
            a, b = rng.randrange(100), rng.randrange(2)
            if a >= 80:
                mode = (mode+1+b) % 3
        x, y = cluster[i]+shift, own[i]
        ids = ((x, x-1, x+1), (y, y-1, y+1), (common[i], y, y+1, y-1))[mode]
        result.append(sum(1 << t for t in list(dict.fromkeys(v % 16 for v in ids))[:3]))
    return result


class Arithmetic(unittest.TestCase):
    def test_churn(self):
        from i1.plan import read_table
        table = read_table()
        frames = [Frame({t*2+l: 64 for t, (b, _) in enumerate(row) if b for l in (1, 2)},
                        {t: p for t, (b, p) in enumerate(row) if b}) for row in table]
        for dwell, expected in (((6, 24), (2086, 1464, 544)), ((3, 12), (2680, 2142, 434))):
            totals = [0, 0, 0]
            for block, phase in enumerate(PHASES, 1):
                truth = masks(block, dwell)
                choices = []
                for i in range(420):
                    rows = [report(i-3, T+g(i-3), i, truth[i-3], "viewer")] if i >= 3 else []
                    choices.append(decide(A.SUB, 0, i, local=rows, frame=frames[(phase+i)%15]))
                values = churn(choices)
                for j, key in enumerate(("occupied", "retained", "unchanged")):
                    totals[j] += values[key]
            self.assertEqual(tuple(totals), expected)
