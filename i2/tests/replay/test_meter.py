from dataclasses import replace
import unittest

from i2 import schema as c
from i2.replay.meter import MeterBin, pressure, totals, settlement
from i2.replay.evidence import inventory
from i2.tests.replay.support import Events, SESSION, T, HASH, binding


def bound_sample(f, at, denials, valid=True):
    from i2.replay.meter import operand_digest
    source = f.emit(c.Sample("writer", at, 1, valid, HASH, None), at)
    pin = operand_digest(source, at, at, HASH, 1, denials, valid)
    sample = f.emit(c.Sample("transport", at, 1, valid, pin, source), at)
    return MeterBin(sample, 1, denials, valid)


def window(blocks=50, service=0, end=3000001, invalid=False, duplicate=False, dead=False, tamper=False):
    f = Events(None)
    bins = []
    for n in range(100):
        at = T+2_000_000+n*10000
        item = bound_sample(f, at, ((at+1, "cc" if n < blocks else "pacing"), (at+1, "local")),
                            not invalid or n < 99)
        bins.append(replace(item, pending_B=10) if tamper else item)
    if duplicate:
        bins.append(bins[17])
    f.emit(c.Datagram(c.Profile.PRESSURE, "media", "down", 1, "queued", 1200, 0, 1200,
                      None, None, None, 1), T+2000000)
    if service:
        f.emit(c.Datagram(c.Profile.PRESSURE, "media", "down", 2, "debit", service, service, 0,
                          None, None, None, 2), T+2999999)
    for kind in ("tick", "report"):
        report = kind == "report"
        key = c.OpportunityKey(f.slot, 0, kind, 59 if report else 180)
        b = binding(66, "view.v0") if report else binding(0, "tick")
        work = c.PhysicalKey(key, b, 1, c.Location(0, key.index))
        at = T+(1999999 if report else 2000001)
        polled = f.emit(c.Poll(work, "Application", 7, c.Order(at, 1, "viewer" if report else "relay"),
                          at, 0, 32, 0, "pending", False, 0), at)
        f.emit(c.WriterExposure(SESSION, b.data_direction, kind, at, T+end if report else at+1,
                                not dead, True, polled, 0, True), at)
    return pressure(f.trace(), bins, {2, 3})


class Meter(unittest.TestCase):
    def test_m6(self):
        self.assertTrue(window()[2]["exercise"])
        self.assertFalse(window(tamper=True)[2]["exercise"])
        self.assertFalse(window(49)[2]["exercise"])
        self.assertTrue(window(0, 1_615_000)[2]["exercise"])
        self.assertFalse(window(49, 1_614_999)[2]["exercise"])
        self.assertFalse(window(end=2000000)[2]["exercise"])
        self.assertFalse(window(invalid=True)[2]["exercise"])
        self.assertFalse(window(duplicate=True)[2]["exercise"])
        self.assertFalse(window(dead=True)[2]["exercise"])
        self.assertEqual(window()[2]["witnesses"]["report"][0][2], (T+2000000, T+3000000))
        self.assertFalse(window()[3]["exercise"])

    def test_link(self):
        from i2.replay.link import media_link
        def verify(slip, before=262144-500, delay=10000, early=False):
            f = Events()
            def timer(at, action, late, rate=None):
                f.emit(c.Timer(c.Profile.STEP, "media", "down", action, "active",
                               at, at+late, rate, 0, len(f.rows)+2,
                               c.PollTiming(1, at-1, at-1, 1, "expired") if action == "wake" else None), at+late)
            timer(T, "wake", slip)
            timer(T+3000000, "edge", -1 if early else 5000, c.LOW_BPS)
            timer(T+9000000, "edge", 0, c.HIGH_BPS)
            for direction in ("down", "up"):
                for action, dt in (("input", 0), ("debit", 0), ("send", delay)):
                    f.emit(c.Datagram(c.Profile.STEP, "media", direction, 1, action, 500, before,
                                      0, None, None, None, len(f.rows)+2), T+dt)
            t = f.trace()
            media_link(t)
            return [r.witness for r in t.checks]
        self.assertFalse(verify(5000))
        self.assertIn("wake", verify(5001))
        self.assertIn("packet_balance", verify(0, before=262144-499))
        self.assertIn("early_send", verify(0, delay=9999))
        self.assertIn("applied_edge", verify(0, early=True))
        f = Events()
        for seq, cause in ((1, "input_ready"), (3, "interrupted"), (5, "expired")):
            action = "interruption" if cause == "interrupted" else "wake"
            at = T + seq*100_000
            poll = c.PollTiming(seq, at-10, at-10, 10, cause)
            f.emit(c.Timer(c.Profile.STEP, "media", "down", action, "active",
                           at, at+30_000, None, 0, seq+1, poll), at+30_000)
        trace = f.trace()
        self.assertEqual(media_link(trace)["down", "wake"], [(30_000, c.Ref("fixture", 3))])
        self.assertEqual([r.witness for r in trace.checks if r.witness == "wake"], ["wake"])

    def test_cut(self):
        f = Events(None)
        k = c.OpportunityKey(f.slot, 0, "report", 59)
        b = binding(66, "view.v0")
        w = c.PhysicalKey(k, b, 1, c.Location(0, 59))
        d = f.time.drain_us
        poll = f.emit(c.Poll(w, "Application", 2, c.Order(d-100, 1, "viewer"), d-99,
                             0, 32, 20, "progress", False, 0), d-99)
        cross = f.emit(c.Poll(w, "Application", 2, c.Order(d, 2, "viewer"), d+2,
                              20, 12, 12, "progress", True, 0), d+2)
        for n, (action, left, right, dt) in enumerate((("offer", 0, 32, -110), ("accept", 0, 20, -99),
            ("send", 0, 10, -50), ("retry", 2, 13, -4), ("ack", 0, 6, 0), ("accept", 20, 32, 2)), 1):
            f.emit(c.RangeDelta(w, c.Order(d+dt, n, "transport"), 2, left, right, action,
                                (poll if n == 2 else cross) if action == "accept" else None))
        t = f.trace()
        rows = t[c.RangeDelta]
        self.assertEqual(totals(t, rows[:-1], {k: 32}), (32, 20, 12, 0, 14))
        self.assertEqual(totals(t, rows, {k: 32}), (32, 32, 0, 0, 26))
        self.assertFalse(t.checks)
        cut = f.emit(c.DCut(SESSION, b.data_direction, "report", d, "sequenced_deltas", 5,
                             inventory(rows[:-1]), 32, 20, 12, 0, 14, (cross,)), d+3)
        fields = ("transport_disposal", "terminal_fence", "socket_fence", "proxy_drain",
                  "producer_close", "child_joins", "releases")
        refs = [f.emit(c.Entry("terminal", "v0", 1, None, ()), d+5) for _ in fields]
        from i2.capture.integrate import disposal_digest
        pin = disposal_digest(SESSION, b.data_direction, refs[0], d+5, inventory(rows[-1:]))
        refs[0] = f.emit(c.Sample("resource", d+5, 1, True, pin, refs[0]), d+5)
        proof = f.emit(c.Settlement(SESSION, b.data_direction, (cut,), inventory(rows[-1:]),
                                    *refs, 0, 0, 0, 0, 0), d+6)
        verified = {x: {r} for x, r in zip(fields, refs)}
        # The other direction remains unproved.
        self.assertEqual(settlement(f.trace(), {1: SESSION}, {k: 32}, verified), {proof})
        self.assertFalse(settlement(f.trace(), {1: SESSION}, {k: 32}, {}))
        bad = f.rows[7]
        f.rows[7] = replace(bad, record=replace(bad.record, end_B=31))
        t = f.trace()
        self.assertFalse(settlement(t, {1: SESSION}, {k: 32}, verified))
        self.assertIn("range_delta", [x.witness for x in t.checks])
        f.rows[7] = bad
        f.rows[-1] = replace(f.rows[-1], record=replace(f.rows[-1].record, live_tasks=1))
        t = f.trace()
        self.assertFalse(settlement(t, {1: SESSION}, {k: 32}, verified))
        self.assertIn("w5_leak", [x.hook_id for x in t.checks])

    def test_append_race(self):
        f = Events(None)
        key = c.OpportunityKey(f.slot, 0, "report", 59)
        w = c.PhysicalKey(key, binding(66, "view.v0"), 1, c.Location(0, 59))
        d = f.time.drain_us
        poll = f.emit(c.Poll(w, "Application", 2, c.Order(d-10, 1, "viewer"), d+1,
                            0, 32, 32, "progress", True, 0), d+1)
        for i, (action, ref) in enumerate((("offer", None), ("unsent", poll), ("send", None),
                                          ("ack", None), ("accept", poll)), 1):
            f.emit(c.RangeDelta(w, c.Order(d-4+i, i, "transport"), 2, 0, 32, action, ref))
        t = f.trace()
        rows = t[c.RangeDelta]
        self.assertEqual(totals(t, rows[:-1], {key: 32}), (32, 0, 32, 0, 0))
        self.assertEqual(totals(t, rows, {key: 32}), (32, 32, 0, 0, 0))
        self.assertFalse(t.checks)
        rows = list(rows)
        rows[1] = replace(rows[1], record=replace(rows[1].record, stream=9))
        totals(t, rows[:-1], {key: 32})
        self.assertIn("range_delta", [x.witness for x in t.checks])
