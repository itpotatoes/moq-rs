"""Synthetic W4 vectors. No launch, workload, recorded traces or qualification."""
from collections import Counter
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
import struct
import unittest

from i1.common import digest, encode
from i2 import schema as c
from i2.capture import receiver as rx, transport as tx, telemetry as tm, storage as st, safety
from i2.capture import quinn

RUN, SHA = "0000000000000001", "a"*64
SESSION = c.Session(RUN, 1, 12, 14)
DOWN, UP = "relay_to_viewer", "viewer_to_relay"
H = c.Header(RUN, "v0", c.Fixture.CONCURRENT, SHA, SHA)
T = 20_000_000
TIME = c.Timeline(H.fixture, 0, T, T+14_700_000, T+17_000_000)
D = TIME.drain_us
M = 1 << 20


def work(media="visual", index=0, alias=23):
    request, direction, track = {"tick": (0, DOWN, "tick"), "report": (18, UP, "view.v0"),
                                 "visual": (2, DOWN, "pc.t0.base")}[media]
    k = c.OpportunityKey(SHA, 0, media, index, 1 if media == "visual" else None)
    binding = c.Incarnation(SESSION, UP, direction, request, alias, 7, track)
    return c.PhysicalKey(k, binding, 1, c.Location(index, 0) if media == "visual" else c.Location(0, index))


def poll(start, end, cursor, n, seq, w=None):
    return c.Poll(w or work(), "Application", 3, c.Order(start, seq, "relay"), end, cursor,
                  max(1, n), n, "progress" if n else "pending", start <= 100 < end, 0)


def vector():
    p = ((1, c.Ref("relay", 2), poll(20, 21, 8, 80, 1)),
         (2, c.Ref("relay", 4), poll(100, 101, 88, 10, 2)))
    job = tx.Job(work(), 10, 120, p, 111)
    rows = ((11, 0, 6, 3, 0, 8, 0, 0), (21, 1, 6, 3, 8, 88, 0, 1),
            (30, 0, 7, 3, 0, 68, 0, 2), (31, 0, 8, 3, 8, 38, 0, 3),
            (32, 0, 8, 3, 18, 48, 0, 4), (33, 0, 9, 3, 0, 18, 0, 5),
            (100, 0, 9, 3, 28, 38, 0, 6), (100, 2, 6, 3, 88, 98, 0, 7),
            (110, 0, 10, 3, 0, 98, 269, 8), (112, 0, 4, 3, 1, 16384, 0, 9))
    return job, rows


def inventory(job=None, rows=None):
    j, r = vector()
    return tx.Inventory(SESSION, DOWN, [job or j], rows if rows is not None else r, 100, 120)


def seal(events):
    counts = Counter(e.record.kind for e in events)
    return c.Seal(H, len(events), len(events), tuple(c.KindCount(k, v, v) for k, v in counts.items()),
                  (), D+30, digest(H.dumps()+b"".join(e.compact() for e in events)), "closed")


def arrival(at):
    w = work()
    raw = c.RawStream(SESSION, DOWN, 3)
    events = []
    def emit(t, record):
        events.append(c.Event(H, len(events)+1, t, "W4", record))
    emit(T, c.RawIO(raw, 1, "accept", 0, 0, None, "ok"))
    emit(T+1, c.RawIO(raw, 2, "read", 0, 8, None, "ok"))
    emit(at, c.RawIO(raw, 3, "read", 8, 120, w.binding, "ok"))
    emit(at, c.ReceiveComplete(raw, w.location, c.Ref("v0", 3), at, 120))
    receipt = c.ReceiptRef(w, 3, c.Ref("v0", 4), at)
    emit(at+1, c.RawIO(raw, 4, "eof", 128, 0, w.binding, "fin"))
    emit(D+3, c.Validation(receipt, True, "valid", D+3))
    return events


FENCE = rx.Fence(T-10, D+20, 4, ((3, 128),), 1, 1, True)
FRAME = rx.Frame(work(), 3, 8, 120)
SCHEDULE = c.Schedule(work().logical, T, 0, T, 1, T+150000)


def receiver(rows, f=FENCE, frames=(FRAME,), s=True):
    return rx.Receiver(SESSION, DOWN, H, rows, seal(rows) if s is True else s, f, frames, (work().binding,))


def window(start=200, denied=50):
    total = 0
    out = []
    for k in range(start, start+101):
        at = T+k*10000
        flag = int(start < k <= start+denied)
        total += flag
        rows = ((at-1, 0, 5, 0, 0, 0, 8, 0),) if flag else ()
        def values(n):
            return (0, 0, 0, n, 0, 0, n)+(0,)*9
        out.append(tm.Batch(at, at, 1, rows, values(total), values(flag)))
    return out


def grid(batches):
    return tm.grid(T, T+2000000, T+3000000, batches)


class Capture(unittest.TestCase):
    def test_delta(self):
        for name, pin in quinn.BASE.items():
            original = (quinn.SOURCE/name).read_bytes()
            if digest(original) != pin:
                original = quinn.render(name, original, True)
            self.assertEqual(digest(original), pin)
            new = quinn.render(name, original)
            self.assertEqual(quinn.render(name, new, True), original)
            if name == "endpoint.rs":
                self.assertIn(b"conn.i2_initial(incoming.i2_datagram_len)", new)
                self.assertIn(b"i2_datagram_len:datagram_len", new)
            if name == "connection/streams/state.rs":
                self.assertLess(new.index(b"send: FxHashMap"), new.index(b"pub(crate) i1:"))

    def test_cut(self):
        inv = inventory()
        cut = inv.cut("visual")
        self.assertEqual((cut.offered_B, cut.accepted_B, cut.outstanding_B, cut.abandoned_B,
                          cut.distinct_unsent_retry_B), (120, 80, 40, 0, 40))
        self.assertEqual(cut.crossing_polls, (c.Ref("relay", 4),))
        self.assertEqual(inv.verify_pending(100, "visual", (40, 20, 20, 80, 1),
                                            [(3, 8, 88, 20, 20)]), 80)
        self.assertEqual(inv.snapshot(32, "visual")[0]["retry"], 40)
        self.assertEqual(inv.snapshot(99, "visual")[0]["retry"], 30)
        self.assertEqual(inv.snapshot(101, "visual")[0]["accepted"], 90)
        self.assertEqual(inv.snapshot(120, "visual")[0]["abandoned"], 30)
        self.assertEqual(inv.snapshot(110, "visual")[1], ())
        actions = [r.action for r in inv.deltas()]
        self.assertEqual(actions, ["offer", "unsent", "accept", "send", "retry", "retry", "ack",
                                   "ack", "unsent", "accept", "reset", "abandon", "dispose"])

    def test_malformed(self):
        j, rows = vector()
        for job, source in [(replace(j, size=79), rows), (j, rows[2:]), (j, rows[::-1]),
                            (replace(j, abandon_us=90), rows)]:
            with self.assertRaises(ValueError):
                inventory(job, source)
        with self.assertRaisesRegex(ValueError, "pending membership"):
            inventory().verify_pending(100, "visual", [40, 20, 20, 80, 2], [(3, 8, 88, 20, 20)])
        with self.assertRaisesRegex(ValueError, "retry/ack"):
            inventory(rows=rows[:3]+((31, 0, 8, 3, 7, 69, 0, 3),)+rows[4:]).cut("visual")
        with self.assertRaisesRegex(ValueError, "noncontiguous"):
            inventory(rows=((11, 0, 6, 3, 1, 8, 0, 0),)+rows[1:]).cut("visual")

    def test_blocked_open(self):
        j = tx.Job(work(), 1, 99, (), 101)
        inv = inventory(j, ())
        self.assertEqual(inv.snapshot(100, "visual")[0]["writer"], 99)
        self.assertEqual(inv.snapshot(101, "visual")[0]["abandoned"], 99)

    def test_settlement(self):
        inv = inventory()
        refs = [c.Ref("relay", i) for i in range(1, 10)]
        cuts = {refs[0]: inv.cut("visual"), refs[1]: inv.cut("tick")}
        s = c.Settlement(SESSION, DOWN, tuple(cuts), SHA, *refs[2:], *([0]*5))
        def status(**kw):
            return tx.settlement(inv, cuts, replace(s, **kw), True)
        self.assertEqual(status(), dict(status="settled", missing=False, backlog_D=True))
        self.assertEqual(status(transport_disposal=None)["status"], "unknown")
        self.assertEqual(status(live_tasks=1, socket_fence=None)["status"], "fault")
        self.assertTrue(status(live_tasks=1, socket_fence=None)["missing"])
        self.assertEqual(status(live_bindings=None)["status"], "unknown")
        self.assertEqual(status(proxy_drain=None)["status"], "unknown")
        cuts[refs[0]] = replace(cuts[refs[0]], distinct_unsent_retry_B=0)
        with self.assertRaisesRegex(ValueError, "wrong D"):
            status()

    def test_branch(self):
        b = (18, 1, 5, 3, 0, 0, 3, 0)
        packed = struct.pack("<8Q", *b).hex()
        self.assertEqual(tx.unpack(packed, 8), (b,))
        with self.assertRaisesRegex(ValueError, "branch sequence"):
            tx.branches([(2, packed)], 1, 1, 20, 0)
        self.assertEqual(tx.branches([(1, packed)], 1, 1, 20, 0), [b])
        for params in [(2, 1, 20, 0), (1, 2, 20, 0), (1, 1, 17, 0), (1, 1, 20, 1)]:
            with self.assertRaises(ValueError):
                tx.branches([(1, packed)], *params)
        with self.assertRaises(ValueError):
            tx.unpack("ff", 8)

    def test_credit(self):
        rows = [(11, 0, 1, 1, 0, 16384, 1, 0), (12, 0, 3, 1, 1, 16384, 16383, 1),
                (13, 0, 4, 3, 1, 16384, 0, 2)]
        audit = tx.credit(rows, True, {}, False)
        self.assertEqual((audit["peak"], audit["infrastructure"], audit["maximum"]),
                         (1, {3}, (16384, 16384)))
        with self.assertRaisesRegex(ValueError, "disposal"):
            tx.credit(rows[:2], True, {}, False)
        with self.assertRaisesRegex(ValueError, "next/max"):
            tx.credit(rows+[rows[0]], True, {}, False)
        with self.assertRaisesRegex(ValueError, "false credit"):
            tx.credit([(0, 0, 2, 1, 0, 16384, 0, 0)], False, {}, False)
        rows = [(n, 0, 1, 1, n, 16384, 0, 0) for n in range(16384)]
        rows += [(17000, 1, 2, 1, 16384, 16384, 0, 0), (17001, 0, 3, 1, 16384, 16384, 16385, 1),
                 (17003, 2, 1, 1, 16384, 16385, 0, 2)]
        audit = tx.credit(rows, False, {1: work(), 2: work()}, True)
        self.assertTrue(audit["pressure"])
        self.assertEqual(audit["waits"], [(work(), 17000, 17003)])

    def test_readbacks(self):
        slot = c.Slot(H.fixture, c.Arm.SUB, c.Profile.STEP, c.Speed.V1, None)
        rows = [c.SessionReadback(replace(SESSION, connection=i), side, 8192, 8192,
                                  *([16384]*4), 0, 0, 0, SHA)
                for i in range(4) for side in ("client", "relay")]
        self.assertEqual(len(tx.readbacks(slot, rows)), 4)
        for bad in [rows[:-1], rows+[rows[0]], [replace(rows[0], peer_bidi=42)]+rows[1:]]:
            with self.assertRaises(ValueError):
                tx.readbacks(slot, bad)
        p = c.Slot(c.Fixture.PRESSURE, None, c.Profile.PRESSURE, None, None)
        self.assertEqual(tx.readbacks(p, rows[2:4]), {1: SESSION})

    def test_horizons(self):
        for key, horizon in [("deadline", T+150000), ("O", TIME.observation_us), ("D", D)]:
            for delta in (-1, 0, 1):
                r = receiver(arrival(horizon+delta))
                evidence, hits, status = r.horizon(SCHEDULE, TIME, key)
                self.assertTrue(evidence.contiguous)
                self.assertEqual(hits[0].complete_us, horizon+delta)
                self.assertEqual(status, "missing" if delta > 0 else "present")
        x = dict(stream=3, io_seq=1, action="accept", cursor=0, length=0, result="ok", actual=T)
        self.assertEqual(rx.raw(SESSION, DOWN, x), (T, arrival(D)[0].record))

    def test_absence(self):
        f = rx.Fence(T, D, 0, (), 0, 0, True)
        def status(fence, s=True):
            return receiver([], fence, (), s).horizon(SCHEDULE, TIME, "D")[2]
        self.assertEqual(status(f), "missing")
        self.assertEqual(status(f, None), "unknown")
        self.assertEqual(status(replace(f, armed=T+1)), "unknown")
        self.assertEqual(status(replace(f, clock_verified=False)), "unknown")
        self.assertEqual(status(replace(f, through=D-1)), "unknown")
        early = replace(f, through=T+15, terminal=c.Ref("v0", 10), irreversible_us=T+10,
                        settled=c.Ref("v0", 11), settled_us=T+15)
        self.assertEqual(status(early), "missing")
        self.assertEqual(status(replace(early, settled=None)), "unknown")
        self.assertEqual(status(replace(early, attempted_io=1)), "unknown")

    def test_pre_alias(self):
        events = arrival(D+1)
        pre = events[:2]
        pre.append(c.Event(H, 3, T+2, "W4", replace(events[4].record, io_seq=3, cursor_B=8, binding=None)))
        f = replace(FENCE, streams=((3, 8),), attempted_io=3, completed=0, validated=0)
        def check(a, f, frames=(FRAME,), s=True):
            return receiver(a, f, frames, s).horizon(SCHEDULE, TIME, "D")
        self.assertEqual(check(pre, f, ())[2], "unknown")
        self.assertEqual(check(events[:-1], replace(FENCE, validated=0))[2], "unknown")
        self.assertEqual(check(events[:-1], FENCE, s=seal(events))[2], "unknown")
        self.assertEqual(check(events, replace(FENCE, streams=()))[2], "unknown")
        self.assertEqual(check(events, FENCE, ())[2], "unknown")
        changed = list(events)
        changed[2] = replace(changed[2], at_us=D)
        self.assertEqual(check(changed, FENCE)[2], "unknown")
        for i, field in [(1, dict(io_seq=7)), (2, dict(cursor_B=7)), (4, dict(cursor_B=7)),
                         (2, dict(binding=work(alias=9).binding)), (3, dict(last_read=c.Ref("v0", 2)))]:
            broken = list(events)
            broken[i] = replace(events[i], record=replace(events[i].record, **field))
            self.assertEqual(check(broken, FENCE)[2], "unknown", field)

    def test_loss_terminal(self):
        events = arrival(D)
        loss = replace(seal(events), status="failed")
        f = replace(FENCE, terminal=c.Ref("v0", 10), irreversible_us=D+1,
                    settled=c.Ref("v0", 11), settled_us=D+5)
        coverage, hits, verdict = receiver(events, f, s=loss).horizon(SCHEDULE, TIME, "D")
        self.assertFalse(coverage.contiguous)
        self.assertEqual((len(hits), verdict), (1, "present"))

    def test_pressure(self):
        a = T+2000000
        tick = tm.exposures(c.Ref("relay", 3), poll(a, a, 0, 1, 1, work("tick")), True, None, True)
        report = tm.exposures(c.Ref("v0", 2), poll(a-1, a-1, 0, 0, 2, work("report", 59)),
                              True, a+1000001, True)
        for count in (49, 50):
            g = grid(window(200, count))
            p = tm.pressure(T, SESSION, g, g, tick+report, [(a, 1615000)], [])
            self.assertTrue(p[2]["pressure"] and p[2]["proxy"] and p[2]["tick"] and p[2]["report"])
            self.assertEqual(p[2]["transport"], count == 50)
            self.assertFalse(p[3]["tick"])
            self.assertTrue(p[3]["report"])
        for bad in [replace(report[1], continuous=False), replace(report[1], live=False),
                    replace(report[1], end_us=a), replace(report[1], application_poll=None)]:
            self.assertFalse(tm.exposed([bad], SESSION, "report", a, a+1000000))
        reset = tm.exposures(c.Ref("v0", 1), poll(T, T, 0, 0, 3, work("report", 29)),
                             True, T+999999, True)
        self.assertFalse(tm.exposed(reset, SESSION, "report", a, a+1000000))

    def test_grid(self):
        b = window(200, 100)
        self.assertIn(299, grid(b)["blocked"])
        self.assertNotIn(300, grid(b)["blocked"])
        for broken in (b[:-1], b[:-1]+[replace(b[-1], delta=(0,)*16)],
                       b[:-1]+[replace(b[-1], lost=1)]):
            g = grid(broken)
            self.assertNotIn(299, g["blocked"])
            self.assertIn(299, g["missing"])
            self.assertIn(300, g["missing"])
        clean = window(200, 0)
        self.assertIn(210, grid(clean[:11]+clean[10:])["missing"])
        self.assertIn(210, grid(b[:10]+b[11:])["missing"])
        self.assertIn(210, grid(b[:11]+b[10:])["duplicate"])
        self.assertIn(210, grid(b[:11]+b[10:])["missing"])
        self.assertIn(210, grid(b[:10]+[replace(b[10], actual=b[11].actual)]+b[11:])["missing"])

    def test_handshake(self):
        row = (1, 0, 11, 0, 0, 1234, 1, 0)
        proof = tm.protocol([row], (650, 2, 1800, 2), (620, 1), (3034, 3), True)
        self.assertEqual(proof["read_minus_dispatched"], (0, 0))
        self.assertEqual(proof["tx_produced_minus_sent"], (30, 1))
        with self.assertRaises(ValueError):
            tm.protocol([], (1, 0, 0, 0), (1, 1), (0, 0), True)
        tm.carrier((127, 3), (100, 1), (20, 1), post_cut=(7, 1))
        with self.assertRaises(ValueError):
            tm.carrier((127, 3), (100, 1), (20, 1), lost=(7, 1))

    def test_bins(self):
        d = {key: [0]*6 for key in tm.COUNTERS}
        d.update(sent=[2410, 3, 1, 3, 1, 10], inode=7, port=47801)
        final = dict(d, stopped=True, drops=0, overflow=False, errors=0, truncated=0)
        arm = dict(inode=7, drops=0, buffers=[8388608]*2)
        row = dict(d, through_D=True, bin=1, D=100000, t0=0)
        self.assertEqual(tm.socket_bins([row], final, arm)["sent", 0], 2410)
        for rows in [[row, row], [], [dict(row, bin=2)], [row, dict(row, bin=0, D=200000, sent=[0]*6)], [dict(row, sent=[1, 1, 2, 0, 0, 0])]]:
            with self.assertRaises(ValueError):
                tm.socket_bins(rows, final, arm)
        with self.assertRaises(ValueError):
            tm.socket_bins([row], dict(final, drops=1), arm)

    def test_quota(self):
        bounds = st.worksheet()
        self.assertLessEqual(bounds["queue_B"], 64*M)
        self.assertLessEqual(bounds["peak_slots"], 32768)
        self.assertEqual(bounds["rows"], 141108)
        self.assertEqual(bounds["encoded_B"]+bounds["margin_B"], 12*1024*M)
        store = st.Storage()
        a = store.append("failed_stage", "try1", b"abc")
        b = store.append("failed_stage", "try1", b"def")
        self.assertEqual((a.sha256, b.previous_sha256, b.sha256, b.total_B),
                         (digest(b"abc"), digest(b"abc"), digest(b"abcdef"), 6))
        store.append("common", "plan", b"plan")
        with self.assertRaisesRegex(ValueError, "artifact type"):
            store.append("journal", "try1", b"")
        free = bounds["series_B"]+st.RESERVE-10
        q = store.quota(491, free, 4096*M, 4096*M)
        self.assertEqual(q.attempt_used_B, 6)
        for n, f, ram, rss in [(491, free-1, 4096*M, 1), (1, 13*1024*M-1, 4096*M, 1),
                               (1, free, 4096*M-1, 1), (1, free, 4096*M, 4096*M+1)]:
            with self.assertRaisesRegex(ValueError, "insufficient capacity"):
                store.quota(n, f, ram, rss)
        store.totals["score"] = st.LIMITS["score"]
        with self.assertRaisesRegex(ValueError, "storage quota"):
            store.append("score", "v2", b"x")

    def test_native(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp)
            identity = ["mv.i2.native.1", RUN, "v0"]
            head = encode(identity+[0, 1, digest(encode(identity))])
            line = encode([1, 98, "i2_raw", "v0", {}])
            end = encode(["end", 1, 1, 98, 98, digest(head+line)])
            shard = path/"00000.i1"
            shard.write_bytes(head+line+end)
            record = dict(id=identity, chain=digest(end), cap=1048576, shards=1, shard=65536,
                          queue=32768, slot_B=1792, last=1, lost=0, first_loss=None, status="closed",
                          attempted=dict(i2_raw=1), persisted=dict(i2_raw=1), high=1, through=99,
                          error=None, bytes_high=len(line), encoded_B=len(line))
            def check(**changes):
                s = dict(record, **changes)
                buf = encode([s, digest(encode(s))])
                (path/"seal").write_bytes(buf)
                st.native(path, RUN, "v0", digest(buf), lambda *x: None)
            check()
            for bad in [dict(lost=1), dict(through=90), dict(attempted=dict(i2_raw=2)),
                        dict(high=32769), dict(encoded_B=1)]:
                with self.assertRaises(ValueError):
                    check(**bad)
            shard.write_bytes(head+line)
            with self.assertRaises(ValueError):
                check()
            shard.write_bytes(head+line+encode(["end", 1, 1, 98, 98, SHA]))
            with self.assertRaisesRegex(ValueError, "trailer"):
                check()

    def test_media(self):
        keys = [work().logical, work("tick").logical, work("report").logical]
        items = list(zip(keys, [262144, 208, 32]))
        self.assertEqual(st.media_plan(items)[0]["visual"], 1)
        for more in [items[:1], [(replace(keys[0], tier=2), 64)]]:
            with self.assertRaises(ValueError):
                st.media_plan(items+more)
        with self.assertRaises(ValueError):
            st.media_plan(items, skips=1)
        with self.assertRaisesRegex(ValueError, "store"):
            st.media_plan([(replace(keys[0], index=i), 262144) for i in range(385)])

    def test_churn(self):
        events, expected = [], {}
        def add(w, resource, i, action):
            order = c.Order(1, len(events)+1, "relay")
            events.append(c.Charge(w, resource, i, action, 1, order))
            expected[w, resource, i] = 1
        for i in range(1, 3361):
            w = work(alias=i)
            add(w, "identity", i, "acquire")
            add(w, "control", i, "acquire")
            add(w, "control", i, "release")
        for i in range(1, 3361):
            add(work(alias=i), "identity", i, "release")
        peaks = st.charges(events, expected)
        self.assertEqual(peaks[("identity", None), "count"], 3360)
        self.assertEqual(peaks[("control", SESSION), "count"], 1)
        with self.assertRaisesRegex(ValueError, "charge inventory"):
            st.charges(events[:-1], expected)
        events, expected = [], {}
        add(work(), "control", 1, "acquire")
        add(work(), "control", 1, "release")
        add(work(), "control", 1, "release")
        with self.assertRaisesRegex(ValueError, "release once"):
            st.charges(events, expected)
        events, expected = [], {}
        for i in range(257):
            add(work(), "control", i+1, "acquire")
        with self.assertRaisesRegex(ValueError, "resource capacity"):
            st.charges(events, expected)
        events, expected = [], {}
        for i in range(6):
            add(work(index=i), "preanchor", i+1, "acquire")
        with self.assertRaisesRegex(ValueError, "pre-anchor pictures"):
            st.charges(events, expected)

    def test_safety(self):
        data = dict(processes=dict(guard=dict(rss_B=4*1024*M)), output_B=st.ATTEMPT-st.RESERVE,
                    free_B=st.RESERVE, loss=False)
        self.assertTrue(safety.safe(data))
        for bad in [dict(loss=True), dict(output_B=st.ATTEMPT-st.RESERVE+1), dict(free_B=st.RESERVE-1),
                    dict(processes={"a": dict(rss_B=4*1024*M), "b": dict(rss_B=1)})]:
            self.assertFalse(safety.safe(dict(data, **bad)))
        for delay in (0, 100000):
            clock = [100]
            emitted, stops = [], []
            def wait(seconds):
                clock[0] += round(seconds*1000000)+delay
            self.assertEqual(safety.sample_loop(100, lambda: 200100, lambda: data,
                lambda s, row: emitted.append((s, row)) is None, lambda *e: stops.append(e),
                lambda: clock[0], wait), not delay)
            self.assertEqual([s.scheduled_us for s, _ in emitted], [100, 200100] if delay else [100, 100100, 200100])
            self.assertEqual(len(stops), int(bool(delay)))
            self.assertEqual(emitted[0][0].inventory_sha256, digest(encode(emitted[0][1])))

    def test_guard(self):
        # Block the calling thread while a virtual guard advances three slots.
        seen, ready, done = [], Event(), Event()
        clock = [0]
        def wait(seconds):
            if clock[0] == 200000:
                ready.set()
                done.wait(2)
            clock[0] += round(seconds*1000000)
        sampler = safety.Sampler(0, lambda: dict(processes=dict(guard=dict(rss_B=M)),
            output_B=0, free_B=st.RESERVE, loss=False),
            lambda s, row: seen.append(s.scheduled_us) is None, lambda *e: None,
            clock=lambda: clock[0], wait=wait)
        self.assertTrue(ready.wait(2))
        self.assertEqual(seen, [0, 100000, 200000])
        sampler.end = clock[0]
        done.set()
        sampler.reap(200000, 2)

    def test_meter(self):
        from i2.capture.native import MeterLog
        def pack(rows):
            return "".join(struct.pack("<"+"Q"*len(r), *r).hex() for r in rows)
        def feed(changes=None, ack=0, ack_first=False, tail_loss=0, session=14, complete=True):
            changes = changes or {}
            m = MeterLog(SESSION, "relay", 100)
            def put(kind, at, **x):
                m.put(m.seen+1, at, kind, dict(connection=1, session=session, actual=at, **x))
            if ack_first:
                put("stopped", ack, status="ack", stream=3)
            rows = [(1, 0, 12, 55, 0, 0, 0, 0)]+list(vector()[1])
            n = 0
            for at, chunk, p in [(100, rows[:9], [40, 20, 20, 80, 1]),
                                 (119, rows[9:], [0]*5)]:
                part = [r[:7]+(j,) for j, r in enumerate(chunk)]
                for a in range(0, len(part), 6):
                    put("i2_branches", at, first=n+1+a, data=pack(part[a:a+6]))
                n += len(part)
                if at == 100:
                    put("i2_pending", at, data=pack([(3, 8, 88, 20, 20)]))
                put("i2_counters", at, last=n, data=pack([(0,)*16]*2))
                stats = dict(ranges=int(at == 100), a6=[16384]*4+[1, 0], scheduled=at,
                             pending=[p, [0]*5, [0]*5], flight=4, cwnd=9, rtt_us=7, lost=0,
                             inventory=at == 119, duplicate=False)
                if at == 119:
                    stats.update(changes)
                put("i2_stats", at, **stats)
                put("writer_interval", at, scheduled=at, classes=[[0, 0, 0]]*3)
            if ack and not ack_first:
                put("stopped", ack, status="ack", stream=3)
            put("i2_tail", 120, observer=55, data=pack([(120, 0, 5, 0, 0, 0, 8, 0)]))
            put("i2_disposal", 120, observer=55, rows=1, lost=tail_loss,
                counters=[0, 0, 0, 1, 0, 0, 1], udp=[0]*4)
            if complete:
                put("i2_disposals", 121, ok=True, overflow=0, expected=1, seen=1)
            return m, m.inventory(DOWN, [vector()[0]])
        m, inv = feed()
        self.assertEqual(m.readings[0].verify(inv).pending, 80)
        self.assertEqual(inv.cut("visual"), inventory().cut("visual"))
        self.assertEqual(m.disposal.rows[0][6], 8)
        cuts = {c.Ref("cuts", 1): inv.cut("visual"), c.Ref("cuts", 2): inv.cut("tick")}
        evidence, result = m.settlement(DOWN, [vector()[0]], cuts, {}, {}, True)
        self.assertEqual(evidence.transport_disposal, m.disposal.ref)
        self.assertEqual(result["status"], "unknown")
        for kw in [dict(ack=100), dict(ack=99, ack_first=True), dict(tail_loss=1),
                   dict(changes=dict(ranges=1)), dict(changes=dict(duplicate=True)),
                   dict(changes=dict(inventory=False)), dict(session=12), dict(complete=False)]:
            with self.assertRaises(ValueError, msg=kw):
                feed(**kw)
        for bad in [replace(m.readings[0], ranges=()), replace(m.readings[0],
                    stats=dict(m.readings[0].stats, pending=[[0]*5]*3))]:
            with self.assertRaises(ValueError):
                bad.verify(inv)

    def test_native_ingress(self):
        from i2.capture.native import Disposal
        rows = [
            (1, T-2, "i2_arm", {}),
            (2, T-1, "io_start", dict(work="uni")),
            (3, T, "raw_accept", dict(stream=3)),
            (4, T, "i2_raw", dict(stream=3, action="accept", actual=T)),
            (5, T+1, "i2_raw", dict(stream=3, action="abort", result="cancel", cursor=0)),
            (6, T+1, "rx_terminal", dict(stream=3, cursor=0)),
            (7, T+2, "io_end", dict(work="uni")),
            (8, T+3, "i2_ingress_end", dict(streams=1, attempted=2, open=0)),
            (9, T+4, "receiver_inventory", dict(readers=0, validations=0, aliases=0, reads=0,
                                              attested=0, clock="CLOCK_MONOTONIC")),
            (10, T+5, "connection_end", dict(closed=True))]
        s = dict(through=D+10, status="closed", lost=0)
        d = Disposal(c.Ref("v0", 11), T+6, (), (0,)*4, SHA)
        f = rx.native_fence("v0", rows, s)
        self.assertEqual(f.ingress_through, T+2)
        accepted = arrival(D)[0]
        r = c.Event(H, 2, T+1, "W4", replace(accepted.record, io_seq=2, action="abort"))
        self.assertEqual(receiver([accepted, r], f, ()).horizon(SCHEDULE, TIME, "D")[2], "unknown")
        f = rx.native_fence("v0", rows, s, d)
        self.assertEqual(receiver([accepted, r], f, ()).horizon(SCHEDULE, TIME, "D")[2], "missing")
        for n in (1, 2, 3, 4, 5, 6, 8, 9):
            with self.assertRaises(ValueError):
                rx.native_fence("v0", rows[:n]+rows[n+1:], s, d)
        with self.assertRaises(ValueError):
            rx.native_fence("v0", rows, dict(s, lost=1), d)

    def test_source(self):
        from i2.capture.native import source_rows
        from i1.records import Recorder
        with TemporaryDirectory() as tmp:
            p = Path(tmp)/"v0"
            recorder = Recorder(p, RUN, "v0")
            self.assertTrue(recorder.put(1, "input_span", "v0", read=1))
            recorder.close(2, {})
            pin = digest((p/"seal").read_bytes())
            facts = []
            source_rows(p, RUN, "v0", pin, lambda *row: facts.append(row))
            self.assertEqual(facts[0][1].shard_sha256, digest((p/"00000.i1").read_bytes()))
            self.assertEqual(facts[0][1].row_sha256, digest(encode([1, 1, "input_span", "v0", {"read": 1}])))
            with self.assertRaisesRegex(ValueError, "original seal"):
                source_rows(p, RUN, "v0", SHA, lambda *x: None)

    def test_correction(self):
        files = st.Storage()
        raw = files.append("journal", "records", b"raw")
        files.append("score", "score1", b"previous")
        with self.assertRaisesRegex(ValueError, "changed raw"):
            files.correction("score1", "score2", {"records": SHA}, SHA, b"x")
        files.correction("score1", "score2", {"records": raw.sha256}, SHA, b"x")
        for name in ["records", "score1", "score2"]:
            with self.assertRaisesRegex(ValueError, "immutable"):
                files.append("journal" if name == "records" else "score", name, b"more")

    def test_identity_and_cursor(self):
        events = arrival(D)
        changed = list(events)
        changed[2] = replace(events[2], record=replace(events[2].record, binding=work(alias=9).binding))
        self.assertEqual(receiver(changed).horizon(SCHEDULE, TIME, "D")[2], "unknown")
        self.assertEqual(receiver(events, replace(FENCE, clock_verified=False)).horizon(
            SCHEDULE, TIME, "D")[2], "unknown")
        job, rows = vector()
        pid, ref, p = job.polls[0]
        for bad in [replace(p, result="pending"), replace(p, offered_B=121)]:
            with self.assertRaisesRegex(ValueError, "application result"):
                inventory(replace(job, polls=((pid, ref, bad),)+job.polls[1:]), rows)

    def test_pressure_ledger(self):
        items = [(replace(work(index=i).logical, tier=tier), 16416)
                 for i in range(30, 120) for tier in range(1, 11)]
        items.extend((work("tick", j).logical, 208 if j % 9 == 0 else 210) for j in range(360))
        items.extend((work("report", i).logical, 32) for i in range(120))
        counts, sizes = st.media_plan(items)
        self.assertEqual(counts, dict(visual=900, tick=360, report=120))
        self.assertEqual(sizes, dict(visual=14774400, tick=75520, report=3840))

    def test_process(self):
        import os
        data = safety.measure(Path.cwd(), lambda: {"guard": os.getpid()},
                              lambda: dict(tasks=3, queue_peak_B=45, output_B=1, loss=False))
        current = data["processes"]["guard"]
        self.assertGreater(current["rss_B"], 0)
        self.assertGreater(current["threads"], 0)
        self.assertGreater(current["cpu_us"], 0)
        self.assertGreaterEqual(data["load_milli"], 0)
        with self.assertRaisesRegex(ValueError, "sampler roster"):
            safety.measure(Path.cwd(), lambda: {}, lambda: {})

    def test_press_exposure(self):
        a = T+2000000
        x = poll(a, a+1, 0, 0, 1, work("tick"))
        rows = tm.exposures(c.Ref("relay", 2), x, True, a+2, True)
        self.assertTrue(tm.exposed(rows[:1], SESSION, "tick", a, a+1))
        self.assertFalse(tm.exposed(rows[:1], SESSION, "report", a, a+1))
        prefix = replace(x, stage="Prefix")
        self.assertEqual(tm.exposures(c.Ref("relay", 2), prefix, True, a+2, True), ())
        pacing = window(200, 0)
        for i in range(1, 101):
            at = pacing[i].actual
            pacing[i] = replace(pacing[i], rows=((at-1, 0, 5, 0, 0, 0, 16, 0),),
                                delta=(0, 0, 0, 0, 1, 0, 1)+(0,)*9,
                                cumulative=(0, 0, 0, 0, i, 0, i)+(0,)*9)
        g = grid(pacing)
        self.assertFalse(g["blocked"])
        self.assertEqual(len(g["positive"]), 101)
