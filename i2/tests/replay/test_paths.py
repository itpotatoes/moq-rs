"""Three-viewer histories through the first non-startup decision."""
from types import SimpleNamespace
import unittest

from i1.common import digest, encode, tick_size
from i2 import schema as c
from i2.replay import Frame, Receiver, Decisions, Work
from i2.replay.choice import g
from i2.replay.timing import check_order
from i2.tests.replay.support import Events, T, RUN, binding


def dispatch(arm, propagation=11000):
    f = Events(arm)
    source = c.Session(RUN, 0, 1, 1)
    upstream = c.Incarnation(source, "relay_to_source", "source_to_relay", 1, 1, 1, "tick")
    sessions, bindings, planned = {0: source}, {upstream}, {}
    ticks = {}
    raw = c.RawStream(source, upstream.data_direction, 3)
    f.emit(c.RawIO(raw, 1, "accept", 0, 0, None, "ok"), T)
    cursor = 0
    for j in range(10):
        key = c.OpportunityKey(f.slot, None, "tick", j)
        planned[key] = n = tick_size(j)
        work = c.PhysicalKey(key, upstream, 1, c.Location(0, j))
        at = T+j*1000000//90+20000
        last = f.emit(c.RawIO(raw, j+2, "read", cursor, n, upstream, "ok"), at)
        obj = f.emit(c.ReceiveComplete(raw, work.location, last, at, n), at)
        val = f.emit(c.Validation(c.ReceiptRef(work, 3, obj, at), True, "ok", at+1), at+1)
        ticks[j] = obj, val
        cursor += n
    for v in range(3):
        sessions[v+1] = session = c.Session(RUN, v+1, v+2, v+2)
        local = v == 0 and arm == c.Arm.SUB
        anchored = arm in (c.Arm.RELAY, c.Arm.FRESH)
        fixed = not v and arm in (c.Arm.FULL, c.Arm.ALLBASE, c.Arm.BLIND)
        b = binding(18 if local else 66, f"view.v{v}", session=session)
        bindings.add(b)
        raw = c.RawStream(session, b.data_direction, 7)
        f.emit(c.RawIO(raw, 1, "accept", 0, 0, None, "ok"), T)
        commits = []
        for i in range(4):
            due, seq = T+g(i), 10*i
            k = c.OpportunityKey(f.slot, v, "report", i)
            planned[k] = 32
            s = c.Schedule(k, T, g(i), due, i+1, due+150000)
            gen = f.emit(c.Generation(s, due, "ok"), due)
            sm = f.emit(c.ReportSample(v, i, 7, gen, True, "committed"), due)
            fifo = c.Order(due+1, seq+1, "viewer")
            front = f.emit(c.ReportCommit(v, i, 7, gen, None, sm, fifo, None))
            w = c.PhysicalKey(k, b, 1, c.Location(0, i))
            if not i:
                f.emit(c.Poll(w, "Open", 7, c.Order(due, 1, "transport"), due,
                              0, 0, 0, "acquired", False, 0), due)
            poll = c.Order(due+2, seq+2, "viewer")
            f.emit(c.Poll(w, "Application", 7, poll, due+3, 0, 32, 32, "progress", False, 0), due+3)
            at = due+3+propagation
            read = f.emit(c.RawIO(raw, i+2, "read", i*32, 32, b, "ok"), at)
            obj = f.emit(c.ReceiveComplete(raw, w.location, read, at, 32), at)
            val = f.emit(c.Validation(c.ReceiptRef(w, 7, obj, at), True, "ok", at+1), at+1)
            commit = c.Order(at+2, seq+3, "relay")
            back = f.emit(c.ReportCommit(v, i, 7, gen, obj, val, commit, None))
            commits.append(c.CommitRef(front if local else back, i, fifo if local else commit))
            a = c.Order(due+20002+v, seq+4, "relay")
            anchor = f.emit(c.Anchor(v, i, *ticks[i*3], a))
            ver = c.IntentVersion(RUN, v, i, i+1, "actual")
            site = "anchor" if anchored else "viewer_fifo" if local else "scheduled"
            use = (c.Use.IGNORE if fixed else c.Use.LOCAL if local else c.Use.R if arm == c.Arm.RELAY
                   else c.Use.F if arm == c.Arm.FRESH else c.Use.RELAY)
            fresh = use == c.Use.F
            prefix = commits if fresh else commits[:-1]
            bits = (1 << (i+1))-1 if fresh else int(i >= 3)
            history = None if fixed else c.History(prefix[-1].order.seq if prefix else 0,
                digest(encode([r.as_dict() for r in prefix])), (bits,)+(0,)*13)
            when = a.at_us+1 if anchored else due+5
            domain = "viewer" if local else "relay"
            sequence = seq+5 if anchored or local else seq+1
            trigger = f.emit(c.DecisionTrigger(ver, site, c.Order(when, sequence, domain), due, i,
                              use, a.at_us if fresh else due, anchor if anchored else None, history))
            candidate = None if fixed or i < 3 and not fresh else commits[i if fresh else 0]
            winner = candidate if i >= 3 else None
            reason = (arm.value if fixed and (arm != c.Arm.BLIND or i >= 3) else
                      "startup" if i < 3 else "usable")
            decision = c.Order(when+1, sequence+1, domain)
            logged = f.emit(c.Intent(ver, trigger, candidate, winner, 7 if winner else None, 1, (1,2),
                            reason, decision, True, False, (1,2) if local else None), when+1)
            if local:
                logged = f.emit(c.CatalogueCommit(i, due, 1, c.Order(due+5, seq+1, "relay")))
            f.emit(c.Join(v, i, anchor, logged, "activated", c.Order(a.at_us+3, seq+7, "relay"), due+150000))
    t = f.trace()
    t.spec = SimpleNamespace(arm=arm, pictures=4, fixture=c.Fixture.COMPARISON)
    check_order(t)
    rx = Receiver(t, planned, bindings, sessions)
    d = Decisions(t, [Frame({1: 64, 2: 64}, {0: 5})]*4, {v: (7,)*4 for v in range(3)}, rx)
    wire = SimpleNamespace(sub=arm == c.Arm.SUB, complete=True, bindings=bindings, installs={}, fences={})
    jobs = Work(t, {k: size for k, size in planned.items() if k.media == "report"}, wire, d, rx)
    delays = list(d.delays(jobs.polls, jobs.first_open))
    return t, d, jobs, delays


class Paths(unittest.TestCase):
    def test_nonstartup(self):
        for arm in c.Arm:
            t, d, jobs, delays = dispatch(arm)
            self.assertFalse(t.checks, arm)
            self.assertEqual(len(delays), 24)
            self.assertEqual(len(jobs.joined), 12)
            for v in range(3):
                choice, logged = d.choices[v, 3]
                self.assertTrue(logged.executed)
                if v or arm not in (c.Arm.FULL, c.Arm.ALLBASE, c.Arm.BLIND):
                    self.assertEqual(choice.winner.index, 3 if arm == c.Arm.FRESH else 0)

    def test_live_lag_zero(self):
        t, d, _, delays = dispatch(c.Arm.FRESH, 9999)
        self.assertIn("fresh_self", [x.witness for x in t.checks])
        self.assertTrue(d.timings[3]["lags"][0]["executed"])
        self.assertEqual(next(x for x in delays if x["j"] == 3)["send_read_us"], 9999)
