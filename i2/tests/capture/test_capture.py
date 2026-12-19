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
    op = replace(poll(10, 10, 0, 0, 3), stage="Open", result="acquired")
    p = ((1, c.Ref("relay", 1), op),
         (2, c.Ref("relay", 2), poll(20, 21, 8, 80, 6)),
         (3, c.Ref("relay", 4), poll(100, 101, 88, 10, 13)))
    job = tx.Job(work(), 10, 120, p, 111, 1, 15)
    rows = ((11, 0, 6, 3, 0, 8, 0, 0), (21, 2, 6, 3, 8, 88, 0, 1),
            (30, 0, 7, 3, 0, 68, 0, 2), (31, 0, 8, 3, 8, 38, 0, 3),
            (32, 0, 8, 3, 18, 48, 0, 4), (33, 0, 9, 3, 0, 18, 0, 5),
            (100, 0, 9, 3, 28, 38, 0, 6), (100, 3, 6, 3, 88, 98, 0, 7),
            (110, 0, 10, 3, 0, 98, 269, 8), (112, 0, 4, 3, 1, 16384, 0, 9))
    orders = (4,5,7,8,9,10,11,12,14,16)
    return job, tuple((*r[:7], (order<<16)+r[7]) for r, order in zip(rows, orders, strict=True))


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


def facts(events):
    return tuple((c.Ref("v0", 100+e.seq), e.record.io_seq, e.record.raw.stream, e.at_us,
                  e.record.action, e.record.cursor_B, e.record.length_B, e.record.result)
                 for e in events if isinstance(e.record, c.RawIO))


FENCE = rx.Fence(T-10, D+20, 4, ((3, 128),), 1, 1, True, ingress_through=D+10,
                 stop_cause="drain", native=facts(arrival(D)), children_ok=True)
FRAME = rx.Frame(work(), 3, 8, 120)
SCHEDULE = c.Schedule(work().logical, T, 0, T, 1, T+150000)


EMPTY = replace(FENCE, attempted_io=0, streams=(), completed=0, validated=0, native=())
PARTS = (rx.Part(3, 0, 3, "prefix", c.Ref("v0", 21)), rx.Part(3, 3, 8, "header", c.Ref("v0", 22)),
         rx.Part(3, 8, 128, "body", c.Ref("v0", 23), FRAME))


def endpoint(parts=PARTS, bindings=(work().binding,)):
    return rx.Endpoint(SESSION, DOWN, D+30, parts, ((SCHEDULE.key, bindings, c.Ref("v0", 24)),))


def receiver(rows, f=FENCE, frames=(FRAME,), s=True, proof=None, pin=None):
    proof = proof or endpoint(PARTS if frames else ())
    return rx.Receiver(SESSION, DOWN, H, rows, seal(rows) if s is True else s, f, frames,
                       (work().binding,), proof, pin or proof.digest())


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


def meter(changes=None, ack=0, ack_first=False, tail_loss=0, session=14, complete=True,
          before=False, early=False, false_zero=False, lost_reset=False):
    from i2.capture.native import MeterLog
    m = MeterLog(SESSION, "relay", 100)
    def put(kind, at, **x):
        m.put(m.seen+1, at, kind, dict(connection=1, session=session, actual=at, **x))
    def pack(rows):
        return "".join(struct.pack("<"+"Q"*len(r), *r).hex() for r in rows)
    first, last, stop = (60,65,70) if early else (100,119,120)
    op = replace(poll(10, 10, 0, 0, 4), stage="Open", result="acquired")
    jobs = [tx.Job(work(), 5, 16, ((1, c.Ref("relay", 1), op),
                  (2, c.Ref("relay", 2), poll(21, 21, 0, 16, 6))), offer_order=2)]
    put("i2_monitor_start", 1, established=1)
    put("offer", 5, lock_order=2, job=[23,0,0], n=16, **{"class":"visual"})
    for pid, _, p in jobs[0].polls:
        put("poll", p.end_us, poll=pid, stage=p.stage, alias=23, group=0, object=0,
            lock_order=p.start.seq, start=p.start.at_us, end=p.end_us, cursor=p.cursor_B,
            offered=p.offered_B, stream=None if pid == 1 else 3, accepted=1 if pid == 1 else 16,
            result="positive", **{"class":"visual"})
    initial = [(1,0,12,55,0,0,0,1), (10,1,1,1,0,16384,1,3), (21,2,6,3,0,16,0,5)]
    reset = (first,0,10,3,0,16,269,7 if before else 9)
    suffix = [(first,0,4,3,1,16384,0,10)]
    if before:
        initial.append(reset)
    elif not (false_zero or lost_reset):
        suffix.insert(0, reset)
    if false_zero:
        suffix = []
    if ack_first:
        put("stopped", ack, stream=3, status="ack", lock_order=7)
    for at, chunk, fence in [(first, initial, False), (last, suffix, True)]:
        if chunk:
            put("i2_branches", at, first=len(m.rows)+1,
                data=pack([r[:7]+((r[7]<<16)+i,) for i, r in enumerate(chunk)]))
        if not fence:
            put("i2_pending", at, data=pack([(3,0,16,16,0)]))
        put("i2_counters", at, last=len(m.rows)+len(chunk), data=pack([(0,)*16]*2))
        stats = dict(ranges=int(not fence), a6=[16384]*4+[1,0], scheduled=at,
            pending=[[0]*5 if fence else [0,16,0,16,1], [0]*5,[0]*5], flight=4, cwnd=9,
            rtt_us=7, lost=0, inventory=fence, duplicate=False)
        if fence:
            stats.update(changes or {})
        put("i2_stats", at, **stats)
        put("writer_interval", at, scheduled=at, lock_order=12 if fence else 8,
            classes=[[0]*3 if fence else [1,0,16], [0]*3, [0]*3])
    put("i2_monitor_end", last, terminal=last-1)
    if ack and not ack_first:
        put("stopped", ack, stream=3, status="ack", lock_order=13)
    put("i2_tail", stop, observer=55, data=pack([(stop,0,5,0,0,0,8,14<<16)]))
    put("i2_disposal", stop, observer=55, rows=1, lost=tail_loss,
        counters=[0,0,0,1,0,0,1], udp=[0]*4)
    if complete:
        put("i2_disposals", stop+1, ok=True, overflow=0, expected=1, seen=1)
    return m, jobs


def resources():
    guard = dict(pid=42, start=99, cpu_us=27, threads=3, peak_B=4*1024*M, rss_B=4*1024*M)
    return dict(processes=dict(guard=guard), roster=dict(guard=[42,99]), tasks=2, task_peak=3,
                queue_peak_B=M, load_milli=42, available_B=5*1024*M, output_B=st.ATTEMPT-st.RESERVE,
                free_B=st.RESERVE, loss=False)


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
            inventory(rows=rows[:3]+((31, 0, 8, 3, 7, 69, 0, rows[3][7]),)+rows[4:]).cut("visual")
        with self.assertRaisesRegex(ValueError, "noncontiguous"):
            inventory(rows=((11, 0, 6, 3, 1, 8, 0, rows[0][7]),)+rows[1:]).cut("visual")

    def test_blocked_open(self):
        j = tx.Job(work(), 1, 99, (), 101, 1, 2)
        inv = inventory(j, ())
        self.assertEqual(inv.snapshot(100, "visual")[0]["writer"], 99)
        self.assertEqual(inv.snapshot(101, "visual")[0]["abandoned"], 99)

    def test_release(self):
        j, rows = vector()
        with self.assertRaisesRegex(tx.Fault, "release"):
            inventory(j, rows[:8]+rows[-1:]).snapshot(112, "visual")
        with self.assertRaisesRegex(tx.Fault, "release"):
            b = tx.Buffer()
            b.apply(6, 0, 90)
            b.apply(4, 0, 0)
        b = tx.Buffer()
        b.apply(6, 0, 90)
        b.apply(7, 0, 90, 1)
        with self.assertRaisesRegex(tx.Fault, "outside loss"):
            b.apply(7, 8, 30)
        b.apply(8, 8, 30)
        b.apply(7, 8, 30)
        b.apply(9, 50, 90, 1)
        with self.assertRaisesRegex(tx.Fault, "release"):
            b.apply(4, 0, 0)
        b.apply(9, 0, 50)
        b.apply(4, 0, 0)
        self.assertTrue(b.released)
        b = tx.Buffer()
        b.apply(6, 0, 90)
        b.apply(7, 0, 90)
        b.apply(9, 0, 90)
        with self.assertRaises(tx.Fault):
            b.apply(4, 0, 0)

    def test_overload(self):
        j, rows = vector()
        inv = inventory(j, rows[:8])
        refs = [c.Ref("relay", i) for i in range(1, 10)]
        cuts = {refs[0]: inv.cut("visual"), refs[1]: inv.cut("tick")}
        s = c.Settlement(SESSION, DOWN, tuple(cuts), SHA, *refs[2:], *([0]*5))
        result = tx.settlement(inv, cuts, s, True)
        self.assertEqual((result["pending_D_B"], result["queued_at_disposal_B"]), (80, 50))
        self.assertTrue(result["explained_backlog"] and result["gate_complete"])
        cuts[refs[0]] = replace(cuts[refs[0]], method="unknown", last_seq=None, ranges_sha256=None,
            offered_B=None, accepted_B=None, outstanding_B=None, abandoned_B=None, distinct_unsent_retry_B=None)
        result = tx.settlement(inv, cuts, s, True)
        self.assertTrue(result["explained_backlog"])
        self.assertEqual((result["status"], result["terminal"], result["gate_complete"]),
                         ("unknown", "settled", False))
        self.assertIsNone(result["backlog_D"])
        self.assertIsNone(result["pending_D_B"])
        self.assertEqual(tx.settlement(inv, cuts, replace(s, live_tasks=1), True)["status"], "fault")
        incomplete = inventory(replace(j, abandon_us=None), rows[:8])
        self.assertEqual(tx.settlement(incomplete, cuts, s, True)["status"], "fault")

    def test_settlement(self):
        inv = inventory()
        refs = [c.Ref("relay", i) for i in range(1, 10)]
        cuts = {refs[0]: inv.cut("visual"), refs[1]: inv.cut("tick")}
        s = c.Settlement(SESSION, DOWN, tuple(cuts), SHA, *refs[2:], *([0]*5))
        def status(**kw):
            return tx.settlement(inv, cuts, replace(s, **kw), True)
        self.assertEqual((status()["status"], status()["missing"], status()["backlog_D"]), ("settled", False, True))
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
                (12, 0, 10, 3, 0, 0, 269, 2), (13, 0, 4, 3, 1, 16384, 0, 3)]
        audit = tx.credit(rows, True, {}, False, {3})
        self.assertEqual((audit["peak"], audit["infrastructure"], audit["maximum"]),
                         (1, {3}, (16384, 16384)))
        with self.assertRaisesRegex(ValueError, "unregistered"):
            tx.credit(rows, True, {}, False)
        with self.assertRaisesRegex(ValueError, "disposal"):
            tx.credit(rows[:2], True, {}, False, {3})
        with self.assertRaisesRegex(ValueError, "next/max"):
            tx.credit(rows+[rows[0]], True, {}, False, {3})
        with self.assertRaisesRegex(ValueError, "false credit"):
            tx.credit([(0, 0, 2, 1, 0, 16384, 0, 0)], False, {}, False)
        rows = [(n, 0, 1, 1, n, 16384, 0, 0) for n in range(16384)]
        rows += [(17000, 1, 2, 1, 16384, 16384, 0, 0), (17001, 0, 3, 1, 16384, 16384, 16385, 1),
                 (17003, 2, 1, 1, 16384, 16385, 0, 2)]
        infra = set(range(2, 65536, 4))
        p = replace(poll(17000, 17000, 0, 0, 1), stage="Open", stream=None)
        q = replace(poll(17003, 17003, 0, 0, 2), stage="Open", result="acquired", stream=65538)
        audit = tx.credit(rows, False, {1: p, 2: q}, True, infra)
        self.assertTrue(audit["pressure"])
        self.assertEqual(audit["waits"], [(work(), 17000, 17003)])
        with self.assertRaisesRegex(ValueError, "unterminated"):
            tx.credit(rows[:-1], False, {1: p}, True, infra)
        self.assertEqual(tx.credit(rows[:-1], False, {1: p}, True, infra,
                                   {p.work: 17020})["waits"], [(work(), 17000, 17020)])

    def test_open_join(self):
        rows = [(10, 42, 1, 1, 0, 16384, 1, 0), (11, 42, 1, 1, 1, 16384, 1, 1)]
        p = replace(poll(10, 11, 0, 0, 42), stage="Open", result="acquired", stream=3)
        for bad in [replace(p, stream=7), replace(p, result="pending", stream=None)]:
            with self.assertRaisesRegex(ValueError, "open poll"):
                tx.credit(rows[:1], True, {42: bad}, True)
        with self.assertRaisesRegex(ValueError, "open poll"):
            tx.credit(rows, True, {42: p}, True)
        closed = (10,42,0,1,0,16384,1,0)
        with self.assertRaisesRegex(ValueError, "open poll"):
            tx.credit([closed, closed], True, {42:replace(p, result="error", stream=None)}, True)
        with self.assertRaisesRegex(ValueError, "duplicate physical"):
            tx.credit([rows[0], (11, 43, *rows[1][2:])], True, {42: p, 43: replace(p, stream=7)}, True)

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
                r = receiver(arrival(horizon+delta), replace(FENCE, native=facts(arrival(horizon+delta))))
                evidence, hits, status = r.horizon(SCHEDULE, TIME, key)
                self.assertTrue(evidence.contiguous)
                self.assertEqual(hits[0].complete_us, horizon+delta)
                self.assertEqual(status, "missing" if delta > 0 else "present")
        x = dict(stream=3, io_seq=1, action="accept", cursor=0, length=0, result="ok", actual=T)
        self.assertEqual(rx.raw(SESSION, DOWN, x), (T, arrival(D)[0].record))

    def test_absence(self):
        f = replace(EMPTY, armed=T, through=D, ingress_through=D)
        def status(fence, s=True):
            return receiver([], fence, (), s).horizon(SCHEDULE, TIME, "D")[2]
        self.assertEqual(status(f), "missing")
        self.assertEqual(status(f, None), "unknown")
        self.assertEqual(status(replace(f, armed=T+1)), "unknown")
        self.assertEqual(status(replace(f, clock_verified=False)), "unknown")
        self.assertEqual(status(replace(f, ingress_through=D-1, through=D-1)), "unknown")
        early = replace(f, through=T+15, stop_cause="closed", ingress_through=T+10, terminal=c.Ref("v0", 10), irreversible_us=T+10,
                        settled=c.Ref("v0", 11), settled_us=T+15)
        self.assertEqual(status(early), "missing")
        self.assertEqual(status(replace(early, settled=None)), "unknown")
        self.assertEqual(status(replace(early, attempted_io=1)), "unknown")

    def test_receiver_integrity(self):
        events = arrival(D)
        changed = list(events)
        changed[2] = replace(events[2], at_us=D+1)
        self.assertIn("last raw read", receiver(changed).errors)
        self.assertIn("terminal inventory", receiver(events, replace(FENCE, streams=())).errors)
        self.assertIn("unparsed bytes", receiver(events, frames=()).errors)
        self.assertIn("missing validation", receiver(events[:-1]).errors)
        failed = receiver(events, s=replace(seal(events), status="failed"))
        self.assertIn("loss", failed.errors)
        self.assertEqual(failed.horizon(SCHEDULE, TIME, "D")[2], "present")
        for field, reason in [(dict(binding=work(alias=31).binding), "alias"),
                              (dict(io_seq=9), "raw order"), (dict(cursor_B=7), "cursor")]:
            changed[2] = replace(events[2], record=replace(events[2].record, **field))
            self.assertIn(reason, receiver(changed).errors)
        self.assertIn("admission or child gap", receiver(events, replace(FENCE, stop_cause="error")).errors)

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
        scope = c.Scope(UP, 0, D+4, D+5, "D", ("writer",), False, None)
        gap = c.LossRange(7, 7, D+4, D+5, scope, "queue")
        loss = replace(seal(events), attempted=7, status="failed", losses=(gap,),
                       counts=seal(events).counts+(c.KindCount("Sample", 1, 0),))
        f = replace(FENCE, terminal=c.Ref("v0", 10), irreversible_us=D+1,
                    settled=c.Ref("v0", 11), settled_us=D+5)
        coverage, hits, verdict = receiver(events, f, s=loss).horizon(SCHEDULE, TIME, "D")
        self.assertIn("loss", receiver(events, f, s=loss).errors)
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
        peer = "127.0.0.1:47801"
        d.update(sent=[2410, 3, 1, 3, 1, 10], inode=7, port=47801, sequence=4, at=120000)
        final = dict(d, stopped=True, drops=0, overflow=False, errors=0, truncated=0)
        arm = dict(inode=7, drops=0, buffers=[8388608]*2)
        row = dict(d, through_D=True, bin=1, D=100000, t0=0, peer=peer)
        end = dict(row, drops=0, stopped=True, peers=1, bins=1)
        def check(rows, f=final, cut=row, e=end, who=peer, timeline=(0,100000)):
            return tm.socket_bins(rows, f, arm, timeline=timeline, peer=who, subtotal=cut, end=e)
        self.assertEqual(check([row])["sent", 0], 2410)
        for rows in [[row, row], [], [dict(row, bin=2)], [dict(row, D=200000)],
                     [dict(row, through_D=False)], [dict(row, sequence=3)]]:
            with self.assertRaises(ValueError):
                check(rows)
        for sent in [[3,3,2,2,1,1], [33,3,1,3,1,10], [31,3,1,3,1,10], [1000,0,0,0,0,0], [1,1,2,0,0,0], [5,3,1,2,1,1], [2,2,1,2,1,1]]:
            with self.assertRaisesRegex(ValueError, "socket segments"):
                check([dict(row, sent=sent)], dict(final, sent=sent), dict(row, sent=sent))
        with self.assertRaisesRegex(ValueError, "socket end"):
            check([row], who="127.0.0.1:47899")
        for kwargs in [dict(f=dict(final, drops=1)), dict(e=None), dict(e=dict(end, bins=2)),
                       dict(who="127.0.0.1:47802"), dict(timeline=(1,100001))]:
            with self.assertRaises(ValueError):
                check([row], **kwargs)
        with self.assertRaisesRegex(ValueError, "first handshake"):
            tm.protocol([(1,0,11,0,0,1,1,0)], (0,)*4, (0,0), (1,1), True)

    def test_iterators(self):
        g = grid(window(200, 0))
        times = [T+2_000_000, T+3_000_000]
        service = [(at, 1615000) for at in times]
        writers = [tm.exposures(c.Ref("relay", i+1), poll(at, at, 0, 1, i+1, work("tick")),
                                True, None, True)[0] for i, at in enumerate(times)]
        def reduce(convert):
            return tm.pressure(T, SESSION, g, g, convert(writers), convert(service), convert(times))
        self.assertEqual(reduce(list), reduce(iter))
        self.assertEqual(reduce(iter)[3]["service_B"], 1615000)

    def test_shutdown_grid(self):
        a = window(0, 0)[:3]
        fence = replace(a[-1], actual=T+20100, fence=True)
        def audit(b):
            return tm.grid(T, T, T+20100, b+[fence])["missing"]
        self.assertEqual(audit(a), set())
        self.assertEqual(audit(a[:-1]), {2})
        self.assertEqual(audit([a[0],replace(a[1],valid=False),a[2]]), {0,1,2})
        m, jobs = meter()
        inv = m.inventory(DOWN, jobs)
        self.assertEqual(m.grid(inv, 100, 1, 118)["valid"], {0})
        self.assertEqual((m.monitor_start, m.monitor_end), (1,118))
        m.readings[0] = replace(m.readings[0], writers=((0,0,0),)*3)
        self.assertEqual(m.grid(inv, 100, 1, 118)["missing"], {0})
        with self.assertRaisesRegex(ValueError, "shutdown"):
            m.grid(inv, 100, 1, 117)
        m.monitor_end = 120
        with self.assertRaisesRegex(ValueError, "shutdown"):
            m.grid(inv, 100, 1, 120)

    def test_simultaneous(self):
        proof = st.concurrent()
        self.assertEqual(proof["roles"]["relay"]["batch_rows"], 4*(5462*2+1350))
        self.assertLess(proof["roles"]["relay"]["empty_queue_slots"], 32768)
        self.assertEqual(proof["one_byte_polls"], 2268672)
        self.assertLess(proof["remaining_media_B"], 0)
        self.assertFalse(proof["lossless"])
        self.assertLess(proof["outer_B"], 12*st.GIB)
        for name in ("setup", "suite", "media", "common"):
            for delta in (-1, 0, 1):
                store = st.Storage(suite=name == "suite", block=1)
                args = (st.Remaining(), 10**13, 4*st.GIB, 0)
                store.quota(*args)
                if name == "media":
                    store.quota(*args, release=True)
                if name == "common":
                    store.used = store.caps.common-2+delta
                    category = "common"
                else:
                    store.charged = getattr(store.caps, name)-st.RESERVE-2+delta
                    category = "journal"
                if delta > 0:
                    with self.assertRaisesRegex(ValueError, "quota"):
                        store._charge(category, 1, b"x")
                else:
                    store._charge(category, 1, b"x")
                self.assertEqual(store.failed, delta > 0)

    def test_quota(self):
        bounds = st.worksheet()
        self.assertLessEqual(bounds["queue_B"], 64*M)
        self.assertTrue(bounds["combined_burst_proved"])
        self.assertEqual(bounds["encoded_B"]+bounds["margin_B"], 12*1024*M)
        self.assertEqual(bounds["series_B"], 477299212288)
        store = st.Storage()
        with self.assertRaisesRegex(ValueError, "inactive storage"):
            store.append("journal", "unreserved", b"x")
        remaining = st.Remaining()
        free = bounds["required_free_B"]
        self.assertEqual(free, 491267293184)
        with self.assertRaises(ValueError):
            st.Caps(media=2140*M+1)
        store.quota(remaining, free, 4096*M, 1)
        a = store.append("failed_stage", "try1", b"abc")
        b = store.append("failed_stage", "try1", b"def")
        self.assertEqual((a.sha256, b.previous_sha256, b.sha256, b.total_B),
                         (digest(b"abc"), digest(b"abc"), digest(b"abcdef"), 6))
        store.append("common", "plan", b"plan")
        with self.assertRaisesRegex(ValueError, "artifact type"):
            store.append("journal", "try1", b"")
        q = store.quota(remaining, free, 4096*M, 4096*M)
        self.assertEqual(q.attempt_used_B, 16384)
        self.assertEqual(q.common_used_B, 8192)
        self.assertEqual(q.remaining_series_B, bounds["series_B"])
        self.assertEqual(store.quota(remaining, free, 4*st.GIB, 0, allocated_B=8192).remaining_series_B,
                         bounds["series_B"]-8192)
        with self.assertRaises(ValueError):
            store.quota(remaining, free, 4*st.GIB, 0, allocated_B=10**10)
        for f,ram,rss in [(free-1,4096*M,1), (free,4096*M-1,1), (free,4096*M,4096*M+1)]:
            with self.assertRaisesRegex(ValueError, "insufficient capacity"):
                store.quota(remaining, f, ram, rss, release=True)
        store.totals["score"] = st.LIMITS["score"]
        with self.assertRaisesRegex(ValueError, "storage quota"):
            store.append("score", "v2", b"x")

    def test_reservations(self):
        caps = st.Caps(128*M, 1536*M, 512*M, 256*M)  # Explicit historical S, independent of today's default.
        self.assertEqual(st.worksheet(caps)["series_B"], 309237645312)
        with self.assertRaises(ValueError):
            st.Caps(32*M, 31*M)
        remaining = st.Remaining((0, 1, 1), 0, 0)
        self.assertEqual(remaining.bound(caps), 2*caps.media+caps.setup+caps.common)
        caps = st.Caps(st.RESERVE+8192, 16*M, st.RESERVE+8192, 8192)
        host = 13*st.GIB+remaining.bound(caps)+st.RESERVE, 4*st.GIB, 0
        store = st.Storage(caps)
        with self.assertRaisesRegex(ValueError, "insufficient capacity"):
            store.quota(remaining, 13*st.GIB-1, 4*st.GIB, 0)
        store.quota(remaining, *host)
        store.append("common", "cmd", b"one")
        with self.assertRaisesRegex(ValueError, "common quota"):
            store.append("common", "cmd", b"two")
        self.assertTrue(store.failed)
        with self.assertRaisesRegex(ValueError, "remaining inventory"):
            store.quota(remaining, *host, release=True)
        for category in ["journal", "private_archive", "export", "failed_stage", "other"]:
            store = st.Storage(caps)
            store.quota(remaining, *host)
            store.append("journal", "j", b"raw")
            with self.assertRaisesRegex(ValueError, "attempt quota"):
                store.append(category, "new", b"extra")
            self.assertTrue(store.failed)
        store = st.Storage(caps)
        store.quota(remaining, *host)
        store.append("journal", "j", b"raw")
        with self.assertRaisesRegex(ValueError, "remaining inventory"):
            store.quota(st.Remaining((0,0,1), 0, 0), *host, release=True)
        store.quota(remaining, *host, release=True)
        self.assertEqual(store.stage, "media")
        store.append("private_archive", "a", b"zip")
        with self.assertRaisesRegex(ValueError, "attempt quota"):
            store.append("export", "large", bytes(7*M))
        self.assertTrue(store.failed)
        store = st.Storage(caps)
        store.quota(remaining, *host); store.quota(remaining, *host, release=True); kept = scoring_state(store); self.assertEqual((kept["raw"], kept["pending"]), ({}, {}))
        with self.assertRaises(ValueError): store.append("score", "s", b"score")  # no raw, none pending
        with self.assertRaisesRegex(ValueError, "release reservation"):
            store.quota(remaining, *host, release=True)
        self.assertEqual(scoring_state(store), kept); store.reserve_native("v0", 2*M); kept = scoring_state(store); self.assertRaises(ValueError, store.append, "score", "s", b"score"); self.assertEqual((scoring_state(store), kept["raw"], kept["pending"]), (kept, {}, {"v0": 2*M})); store.append("private_archive", "a", b"zip"); kept = scoring_state(store)
        with self.assertRaises(ValueError):  # raw "a" retained, "v0" still pending
            store.append("score", "s", b"score")
        self.assertEqual((scoring_state(store), sorted(kept["raw"]), kept["pending"]), (kept, ["a"], {"v0": 2*M})); store.finish_native("v0", M, SHA)
        self.assertEqual(store.raw_inventory()["v0"], SHA)
        store.reserve_native("v1", M)
        with self.assertRaisesRegex(ValueError, "native growth"):
            store.finish_native("v1", M+1, SHA)
        self.assertTrue(store.failed)
        udp = st.Storage(caps, suite=True)
        udp.quota(st.Remaining((0,0,0),0,1), *host)
        udp.append("failed_stage", "udp1", b"attempt")
        with self.assertRaisesRegex(ValueError, "attempt quota"):
            udp.append("failed_stage", "udp2", b"second")

    def test_upgrade(self):
        caps = st.Caps(12*M, 24*M)
        store = st.Storage(caps)
        args = (st.Remaining(), 10**13, 4*st.GIB, 0)
        store.quota(*args)
        store.reserve_native("relay", 2*M)
        with self.assertRaisesRegex(ValueError, "media reservation"):
            store.extend_native("relay", 5*M)
        store.quota(*args, release=True)
        old = store.charged
        store.extend_native("relay", 5*M)
        self.assertEqual(store.charged-old, 3*M+4096)
        self.assertEqual(store.pending["relay"], 5*M)
        with self.assertRaisesRegex(ValueError, "immutable"):
            store.reserve_native("relay", 3*M)
        self.assertEqual(store.totals["journal"], 5*M)
        with self.assertRaisesRegex(ValueError, "attempt quota"):
            store.extend_native("relay", 16*M)

    def test_partial_write(self):
        store = st.Storage()
        store.quota(st.Remaining(), 10**13, 4*st.GIB, 0)
        calls = []
        def partial(row, offset, data):
            calls.append((store.charged, row.artifact))
            return 1
        with self.assertRaisesRegex(ValueError, "partial storage"):
            store.append("export", "csv", b"ab", write=partial)
        self.assertEqual(calls, [(8192,"csv")])
        with self.assertRaisesRegex(ValueError, "inactive"):
            store.append("private_archive", "x", b"a", write=partial)
        with self.assertRaisesRegex(ValueError, "remaining inventory"):
            store.quota(st.Remaining(), 10**13, 4*st.GIB, 0, release=True)

    def test_burst(self):
        kinds = ("gate", "input_span", "i2_branches", "i2_pending", "i2_counters", "i2_stats", "writer_interval",
                 "i2_tail", "i2_disposal", "poll_totals", "terminal", "control", "shutdown")
        rows = {k: [encode([i+1, D, k, "relay", {}])] for i,k in enumerate(kinds)}
        expected = dict.fromkeys(kinds, 1)
        self.assertEqual(st.burst("relay", 1, rows, expected)["rows"], len(kinds))
        for census, counts, used, error in [(rows, expected, st.SLOTS, "overflow"),
                (rows, dict(expected, gate=2), 0, "multiplicity"),
                (dict(rows, terminal=[b"x"*1793]), expected, 0, "record width"),
                ({}, {}, 0, "census")]:
            with self.assertRaisesRegex(ValueError, error):
                st.burst("relay", used, census, counts)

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
                          error=None, bytes_high=len(line), encoded_B=len(line), reserved_B=2*M)
            def check(**changes):
                s = dict(record, **changes)
                buf = encode([s, digest(encode(s))])
                (path/"seal").write_bytes(buf)
                st.native(path, RUN, "v0", digest(buf), lambda *x: None)
            check()
            for bad in [dict(lost=1, queued_B=len(line), drained_B=len(line)), dict(lost=1), dict(through=90),
                        dict(attempted=dict(i2_raw=2)), dict(high=32769), dict(encoded_B=1), dict(reserved_B=M)]:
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
        for i in range(1024):
            add(work(), "control", i+1, "acquire")
        for i in range(1024):
            add(work(), "control", i+1, "release")
        self.assertEqual(st.charges(events, expected)[("control", SESSION), "count"], 1024)
        events, expected = [], {}
        for i in range(1025):
            add(work(), "control", i+1, "acquire")
        for i in range(1025):
            add(work(), "control", i+1, "release")
        with self.assertRaisesRegex(ValueError, "resource capacity"):
            st.charges(events, expected)
        events, expected = [], {}
        for i in range(6):
            add(work(index=i), "preanchor", i+1, "acquire")
        with self.assertRaisesRegex(ValueError, "pre-anchor pictures"):
            st.charges(events, expected)

    def test_safety(self):
        data = resources()
        self.assertTrue(safety.safe(data))
        r = data["processes"]["guard"]
        for bad in [dict(loss=True), dict(output_B=st.ATTEMPT-st.RESERVE+1), dict(free_B=st.RESERVE-1),
                    dict(roster=dict(guard=[42,100])), dict(tasks=4),
                    dict(processes=dict(guard=r, other=dict(r, pid=43, rss_B=1)), roster=dict(guard=[42,99], other=[43,99]))]:
            self.assertFalse(safety.safe(dict(data, **bad)))
        for field in data:
            self.assertFalse(safety.safe({k:v for k,v in data.items() if k != field}))
        for field in r:
            self.assertFalse(safety.safe(dict(data, processes=dict(guard={k:v for k,v in r.items() if k != field}))))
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
        sampler = safety.Sampler(0, resources,
            lambda s, row: seen.append(s.scheduled_us) is None, lambda *e: None,
            clock=lambda: clock[0], wait=wait)
        self.assertTrue(ready.wait(2))
        self.assertEqual(seen, [0, 100000, 200000])
        # Release the virtual sleep only once reap has published its clock.
        from threading import Timer
        timer = Timer(0.02, done.set)
        timer.start()
        sampler.reap(200000, 2, spawned={}, reaped={})
        timer.join()

    def test_guard_start(self):
        ticks = iter([101])
        with self.assertRaisesRegex(ValueError, "armed late"):
            safety.Sampler(100, resources, lambda *_: True, lambda *_: None, clock=lambda: next(ticks))
        r = resources()
        r["processes"]["guard"]["peak_B"] += 1
        self.assertFalse(safety.safe(r))

    def test_reap(self):
        seen, stops = [], []
        self.assertFalse(safety.sample_loop(100, lambda: 101, resources,
            lambda s, row: seen.append((s,row)) is None, lambda *args: stops.append(args), lambda: 99999))
        self.assertFalse(seen[0][0].valid)
        self.assertEqual(len(stops), 1)
        data = resources()
        safety.exits(data["processes"], data["processes"], data["roster"])
        for bad in [dict(cpu_us=1), dict(peak_B=1), dict(start=98)]:
            with self.assertRaises(ValueError):
                safety.exits(data["processes"], dict(guard=dict(data["processes"]["guard"], **bad)), data["roster"])
        with self.assertRaisesRegex(ValueError, "exit inventory"):
            safety.exits({}, data["processes"], {})
        clock = [100]
        def wait(_):
            clock[0] += 100000
        def read():
            data = resources()
            if clock[0] > 100:
                data["processes"]["guard"]["start"] += 1
                data["roster"]["guard"][1] += 1
            return data
        self.assertFalse(safety.sample_loop(100, lambda: 100100, read, lambda *_: True,
                                           lambda *_: None, lambda: clock[0], wait))

    def test_meter(self):
        from i2.capture.native import MeterLog
        with self.assertRaisesRegex(ValueError, "session scope"):
            isolated = MeterLog(SESSION, "relay", 100)
            isolated.put(1, 1, "i2_pending", dict(session=12, connection=1, actual=1, data="00"*40))
        m, jobs = meter()
        inv = m.inventory(DOWN, jobs)
        try:
            self.assertEqual(m.readings[0].verify(inv).pending, 16)
        except ValueError as exc:
            self.fail(f"valid pre-reset prefix rejected: {exc}")
        self.assertEqual(m.readings[1].verify(inv).pending, 0)
        self.assertEqual(m.disposal.rows[0][6], 8)
        self.assertEqual(inv.cut("visual").distinct_unsent_retry_B, 0)
        first = m.readings[0]
        for bad in (replace(first, ranges=()), replace(first, stats=dict(first.stats, pending=[[0]*5]*3)),
                    replace(first, writers=((123,456,789),)*3)):
            with self.assertRaises(ValueError):
                bad.verify(inv)
        for kw in [dict(ack=99), dict(ack=100, ack_first=True), dict(tail_loss=1),
                   dict(changes=dict(ranges=1)), dict(changes=dict(duplicate=True)),
                   dict(changes=dict(inventory=False)), dict(session=12), dict(complete=False),
                   dict(changes=dict(a6=[16384]*4))]:
            with self.assertRaises(ValueError, msg=kw):
                b, j = meter(**kw)
                b.inventory(DOWN, j)
        for values in ([16384]*4+[0, 0], [16384]*4+[1, 1]):
            b, j = meter(changes=dict(a6=values))
            with self.assertRaisesRegex(ValueError, "peak/refusal"):
                b.readings[-1].verify(b.inventory(DOWN, j))
        with self.assertRaisesRegex(ValueError, "pending summary"):
            b, j = meter(before=True)
            b.readings[0].verify(b.inventory(DOWN, j))

    def test_writer_join(self):
        for pid, key, value, error in [(2,"accepted",15,"progress"), (2,"lock_order",5,"identity"),
                                       (1,"accepted",0,"open"), (2,"result","pending","result")]:
            b, jobs = meter()
            b.polls[pid][key] = value
            with self.assertRaisesRegex(ValueError, error):
                b.inventory(DOWN, jobs)
        b, jobs = meter()
        b.polls[3] = dict(b.polls[1])
        with self.assertRaisesRegex(ValueError, "poll inventory"):
            b.inventory(DOWN, jobs)
        b, jobs = meter()
        b.offers.clear()
        with self.assertRaisesRegex(ValueError, "native offers"):
            b.inventory(DOWN, jobs)
        b, jobs = meter()
        with self.assertRaisesRegex(ValueError, "poll sequence"):
            b.put(b.seen+1, 130, "poll", dict(b.polls[2]))

    def test_terminal(self):
        from i2.capture.native import MeterLog
        m = MeterLog(SESSION, "relay", 100)
        _, verdict = m.settlement(DOWN, [], {}, {}, dict(live_tasks=1), True)
        self.assertEqual((verdict["status"], verdict["missing"]), ("fault", True))
        for opts, expected in (({}, "settled"), (dict(false_zero=True), "unknown"),
                               (dict(early=True), "settled"), (dict(lost_reset=True), "fault")):
            m, jobs = meter(**opts)
            refs = [c.Ref("relay", i) for i in range(50, 58)]
            witnesses = dict(zip(("terminal_fence", "socket_fence", "proxy_drain",
                                  "producer_close", "child_joins", "releases"), refs[2:]))
            balances = dict.fromkeys(("live_tasks", "live_bindings", "live_writers",
                                      "live_permits", "live_leases"), 0)
            cuts = {}
            if opts.get("early"):
                with self.assertRaisesRegex(ValueError, "early disposal"):
                    m.inventory(DOWN, jobs)
                with self.assertRaisesRegex(ValueError, "early disposal"):
                    m.inventory(DOWN, jobs, (c.Ref("v0", 45), 62))
                witnesses["irreversible_us"] = 62
            if expected != "fault":
                inv = m.inventory(DOWN, jobs, (refs[2], 62))
                cuts = {refs[0]: inv.cut("visual"), refs[1]: inv.cut("tick")}
            evidence, verdict = m.settlement(DOWN, jobs, cuts, witnesses, balances, True)
            self.assertEqual(evidence.transport_disposal, m.disposal.ref)
            self.assertEqual(verdict["status"], expected, (opts, verdict))
            if expected == "unknown":
                self.assertIn("pending summary", verdict["error"])

    def test_early_queue(self):
        b, j = meter(early=True, false_zero=True)
        inv = b.inventory(DOWN, j, (c.Ref("relay", 80), 62))
        self.assertEqual(inv.snapshot(70, "visual")[0]["unsent"], 16)
        self.assertEqual(inv.cut("visual").distinct_unsent_retry_B, 0)
        self.assertEqual(inv.cut("visual").accepted_B, 16)

    def test_ties(self):
        jobs, rows = [], []
        for n in range(2):
            w = work(index=n)
            sid, seq = 3+4*n, 10+n*10
            op = replace(poll(10, 10, 0, 0, seq, w), stage="Open", stream=sid, result="acquired")
            p = replace(poll(21, 21, 0, 16, 30+2*n, w), stream=sid)
            jobs.append(tx.Job(w, 5, 16, ((1+n, c.Ref("relay", seq), op),
                        (3+n, c.Ref("relay", seq+1), p)), offer_order=2-n))
            rows.append((21, 3+n, 6, sid, 0, 16, 0, ((29+2*n)<<16)+n))
        def inv(j):
            return tx.Inventory(SESSION, DOWN, j, rows, 100, 120)
        with self.assertRaisesRegex(ValueError, "duplicate lock"):
            inv([replace(jobs[0], offer_order=1), jobs[1]])
        with self.assertRaisesRegex(ValueError, "unbound application"):
            inv([replace(jobs[0], polls=jobs[0].polls[1:]), jobs[1]])
        self.assertEqual(inv(jobs).cut("visual"), inv(reversed(jobs)).cut("visual"))
        events = list(inv(jobs).deltas())
        self.assertEqual([e.work for e in events[:2]], [jobs[1].work, jobs[0].work])
        self.assertEqual([e.stream for e in events[2:]], [3,3,7,7])
        rows[0] = (*rows[0][:-1], 0)
        with self.assertRaisesRegex(ValueError, "Quinn ordinal"):
            inv(jobs)

    def test_native_ingress(self):
        from i2.capture.native import Disposal
        rows = [
            (1, T-2, "i2_arm", {}),
            (2, T-1, "io_start", dict(work="uni")),
            (3, T, "raw_accept", dict(stream=3)),
            (4, T, "i2_raw", dict(stream=3, io_seq=1, action="accept", actual=T,
                                  result="ok", length=0, cursor=0)),
            (5, T+1, "i2_raw", dict(stream=3, io_seq=2, action="eof", result="fin", cursor=0,
                                    actual=T+1, length=0)),
            (6, T+1, "input_span", dict(stream=3, cursor=0, read_at=T+1, read=None, error=False)),
            (7, T+1, "rx_terminal", dict(stream=3, cursor=0)),
            (8, T+2, "connection_end", dict(closed=True)),
            (9, T+3, "i2_accept_stop", dict(actual=T+2, cause="closed")),
            (10, T+3, "io_end", dict(work="uni")),
            (11, T+4, "i2_ingress_end", dict(streams=1, attempted=2, open=0)),
            (12, T+5, "receiver_inventory", dict(readers=0, validations=0, aliases=0, reads=0,
                                                attested=0, clock="CLOCK_MONOTONIC"))]
        s = dict(through=D+10, status="closed", lost=0)
        d = Disposal(c.Ref("v0", 13), D+6, (), (0,)*4, SHA)
        accepted = arrival(D)[0]
        r = c.Event(H, 2, T+1, "W4", replace(accepted.record, io_seq=2, action="eof", result="fin"))
        def check(data, disposal=d):
            f = rx.native_fence("v0", data, s, disposal)
            self.assertEqual(f.ingress_through, T+2)
            obj = receiver([accepted, r], f, ())
            return [obj.horizon(SCHEDULE, TIME, name)[2] for name in ("deadline", "O", "D")]
        self.assertEqual(check(rows, None), ["unknown"]*3)
        self.assertEqual(check(rows), ["missing"]*3)
        from types import SimpleNamespace
        from i2.capture.integrate import Capture as Native
        cap = Native.__new__(Native)
        cap.links = {("v0", 1): rows}
        cap.sources = {"v0": SimpleNamespace(seal=s)}
        cap.sessions, cap.headers, cap.time = {1: SESSION}, {"v0": H}, TIME
        cap.withdrawals, cap.bindings = {("v0", 1): set()}, {}
        cap.rows, cap.native_ref = {"v0": [accepted, r]}, {}
        for meter in (None, (SimpleNamespace(disposal=d),)):
            cap.meters = {("v0", 1): meter}
            ep = cap.endpoint("v0", 1, [(SCHEDULE.key, (), c.Ref("schedule", 1))])
            result = cap.receiver("v0", 1, ep, ep.digest())
            self.assertFalse(result.errors)
            self.assertEqual(result.irreversible, bool(meter))
            cap.coverage("v0", 1, result, [SCHEDULE])
            proof = [e.record for e in cap.rows["v0"] if isinstance(e.record, c.Coverage)]
            self.assertEqual(len(proof), 3 if meter else 0)
        for record in proof:
            self.assertEqual(cap.native_ref[record.irreversible_terminal], c.Ref("v0", 8))
            self.assertEqual(cap.native_ref[record.settled], d.ref)
            self.assertTrue(record.no_future_ingress)
        for i, changes in ((6, dict(cancelled=True)), (8, dict(cause="error")), (9, dict(error="failed"))):
            broken = rows.copy()
            broken[i] = (*rows[i][:3], dict(rows[i][3], **changes))
            self.assertEqual(check(broken), ["unknown"]*3)
        delayed = rows.copy()
        delayed[7] = (8, D+2, "connection_end", dict(closed=True))
        self.assertEqual(check(delayed), ["unknown"]*3)
        broken = rows.copy()
        broken[6] = (*rows[6][:3], dict(rows[6][3], cursor=1))
        with self.assertRaisesRegex(ValueError, "independent raw inventory"):
            rx.native_fence("v0", broken, s, d)
        for n in (1, 2, 3, 4, 5, 6, 7, 9, 10, 11):
            with self.assertRaises(ValueError):
                rx.native_fence("v0", rows[:n]+rows[n+1:], s, d)
        with self.assertRaises(ValueError):
            rx.native_fence("v0", rows, dict(s, lost=1), d)
        with self.assertRaisesRegex(ValueError, "native result"):
            rx.native_fence("v0", rows[:4]+[(*rows[4][:3], dict(rows[4][3], length=1))]+rows[5:], s, d)

    def test_raw_boundary(self):
        events = arrival(D+1)
        rows = []
        def put(at, kind, **data):
            rows.append((len(rows)+1, at, kind, data))
        put(T-5, "i2_arm")
        put(T-1, "io_start", work="uni")
        put(T, "raw_accept", stream=3)
        for _, n, sid, at, action, cursor, size, result in facts(events):
            put(at, "i2_raw", stream=sid, io_seq=n, actual=at, action=action, cursor=cursor,
                length=size, result=result)
            if action != "accept":
                put(at, "input_span", stream=sid, cursor=cursor, read_at=at, read=size or None, error=False)
        put(D+2, "rx_terminal", stream=3, cursor=128)
        put(D+3, "i2_accept_stop", cause="drain", actual=D+3)
        put(D+4, "io_end", work="uni")
        put(D+5, "i2_ingress_end", streams=1, attempted=4, open=0)
        put(D+6, "receiver_inventory", readers=0, validations=0, aliases=0, reads=1,
            attested=1, clock="CLOCK_MONOTONIC")
        f = rx.native_fence("v0", rows, dict(through=D+10, status="closed", lost=0))
        self.assertEqual(receiver(events, f).horizon(SCHEDULE,TIME,"D")[2], "missing")
        shifted = arrival(D)
        shifted[4] = replace(shifted[4], at_us=D+2)
        bad = receiver(shifted, f)
        self.assertEqual(bad.horizon(SCHEDULE,TIME,"D")[2], "unknown")
        self.assertIn("native join", bad.errors)
        damaged = rows.copy()
        i = next(i for i,r in enumerate(rows) if r[2] == "input_span")
        damaged[i] = (*rows[i][:3], dict(rows[i][3], error=True))
        with self.assertRaisesRegex(ValueError, "independent raw"):
            rx.native_fence("v0", damaged, dict(through=D+10, status="closed", lost=0))

    def test_attestation(self):
        def verdict(obj):
            return obj.horizon(SCHEDULE, TIME, "D")[2]
        events = arrival(D)
        self.assertEqual(verdict(receiver(events)), "present")
        self.assertEqual(receiver(events).raw_refs[c.Ref("v0", 3)], c.Ref("v0", 103))
        shifted = list(events)
        shifted[4] = replace(shifted[4], at_us=D+2)
        self.assertEqual(verdict(receiver(shifted, replace(FENCE, native=facts(arrival(D+1))))), "unknown")
        for invalid in (None, replace(seal(events), journal_sha256="0"*64)):
            self.assertEqual(verdict(receiver(events, s=invalid)), "unknown")
        for fields, reason in [(dict(result="read_error"), "impossible return"), (dict(cursor_B=9), "cursor"),
                               (dict(io_seq=7), "raw order")]:
            bad = events.copy()
            bad[2] = replace(bad[2], record=replace(bad[2].record, **fields))
            obj = receiver(bad, replace(FENCE, native=facts(bad)))
            self.assertIn(reason, obj.errors)
            if "io_seq" not in fields:
                self.assertEqual(verdict(obj), "unknown")

    def test_partition(self):
        def verdict(r):
            return r.horizon(SCHEDULE, TIME, "D")[2]
        self.assertEqual(verdict(receiver([], EMPTY, (), proof=endpoint((), ()))), "missing")
        self.assertEqual(verdict(receiver([], EMPTY, (), pin=SHA)), "unknown")
        short = replace(endpoint(()), through=D-1)
        self.assertEqual(verdict(receiver([], EMPTY, (), proof=short)), "unknown")
        self.assertEqual(verdict(rx.Receiver(SESSION, DOWN, H, [], seal([]), EMPTY, (),
                                             (work("tick").binding,))), "unknown")
        bad = replace(endpoint(()), opportunities=())
        self.assertEqual(verdict(receiver([], EMPTY, (), proof=bad)), "unknown")
        wrong = replace(endpoint(()), opportunities=((SCHEDULE.key, (work("tick").binding,), c.Ref("v0", 1)),))
        with self.assertRaisesRegex(ValueError, "opportunity inventory"):
            receiver([], EMPTY, (), proof=wrong)
        self.assertEqual(verdict(receiver(arrival(D), proof=endpoint(PARTS[:1]+
            (replace(PARTS[1], start=4), PARTS[2])))), "unknown")
        events = arrival(D)
        subset = events[:3]+[replace(events[4], seq=4)]
        partial = replace(FRAME, start=128)
        f = replace(FENCE, completed=0, validated=0, native=facts(subset))
        proof = endpoint(PARTS[:2]+(replace(PARTS[2], start=128, kind="partial_body", frame=partial),))
        self.assertEqual(verdict(receiver(subset, f, (partial,), proof=proof)), "unknown")
        self.assertEqual(verdict(receiver(subset, f, (partial,))), "unknown")
        # A parser-sealed pre-alias fragment is independently explainable.
        pre = events[:2]+[replace(events[4], seq=3, record=replace(events[4].record, io_seq=3,
                                                   cursor_B=8, binding=None))]
        f = replace(f, attempted_io=3, streams=((3, 8),), native=facts(pre))
        proof = endpoint((replace(PARTS[0], kind="partial_prefix", end=8),))
        self.assertEqual(verdict(receiver(pre, f, (), proof=proof)), "unknown")
        pre[1] = replace(pre[1], record=replace(pre[1].record, length_B=2))
        pre[2] = replace(pre[2], record=replace(pre[2].record, cursor_B=2))
        f = replace(f, streams=((3, 2),), native=facts(pre))
        proof = endpoint((replace(PARTS[0], kind="partial_prefix", end=2),))
        self.assertEqual(verdict(receiver(pre, f, (), proof=proof)), "missing")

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
        files.quota(st.Remaining(), 10**13, 4*st.GIB, 0)
        raw = files.append("journal", "records", b"raw")
        files.append("score", "score1", b"previous")
        self.assertIn("records", files.frozen)
        with self.assertRaisesRegex(ValueError, "immutable"):
            files.append("journal", "records", b"after")
        with self.assertRaisesRegex(ValueError, "immutable"):
            files.append("input", "added", b"after")
        with self.assertRaisesRegex(ValueError, "changed raw"):
            files.correction("score1", "score2", {"records": SHA}, SHA, b"x")
        files.correction("score1", "score2", {"records": raw.sha256}, SHA, b"x")
        for name in ["records", "score1", "score2"]:
            with self.assertRaisesRegex(ValueError, "immutable"):
                files.append("journal" if name == "records" else "score", name, b"more")

    def test_score_set(self):
        store = st.Storage()
        store.quota(st.Remaining(), 10**13, 4*st.GIB, 0)
        pins = {name: store.append(k, name, b"raw").sha256 for k,name in
                (("input","a"), ("journal","b"), ("private_archive","zip"))}
        first = store.append("score", "s1", b"0")
        self.assertEqual(first.sha256, digest(encode(dict(raw=pins))+b"0"))
        with self.assertRaisesRegex(ValueError, "first score"):
            store.append("score", "unreviewed", b"raw")
        with self.assertRaisesRegex(ValueError, "versioned correction"):
            store.correction("s1", "s2", pins, "bad", b"1")
        with self.assertRaisesRegex(ValueError, "changed raw"):
            store.correction("s1", "s2", {"a":pins["a"]}, SHA, b"1")
        second = store.correction("s1", "s2", pins, SHA, b"1")
        self.assertEqual(second.sha256, digest(encode(dict(previous="s1", previous_sha256=first.sha256,
                                                        raw=pins, review=SHA))+b"1"))

    def test_identity_and_cursor(self):
        events = arrival(D)
        changed = list(events)
        changed[2] = replace(events[2], record=replace(events[2].record, binding=work(alias=9).binding))
        self.assertEqual(receiver(changed).horizon(SCHEDULE, TIME, "D")[2], "unknown")
        self.assertEqual(receiver(events, replace(FENCE, clock_verified=False)).horizon(
            SCHEDULE, TIME, "D")[2], "unknown")
        job, rows = vector()
        pid, ref, p = job.polls[1]
        for bad in [replace(p, result="pending"), replace(p, offered_B=121)]:
            with self.assertRaisesRegex(ValueError, "application result"):
                inventory(replace(job, polls=job.polls[:1]+((pid, ref, bad),)+job.polls[2:]), rows)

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


class Withdrawal(unittest.TestCase):
    def test_partial(self):
        for n in (0, 1, 3, 5, 8):
            raw = c.RawStream(SESSION, DOWN, 3)
            records = [c.RawIO(raw, 1, "accept", 0, 0, None, "ok")]
            if n:
                records.append(c.RawIO(raw, 2, "read", 0, n, None, "ok"))
            records.append(c.RawIO(raw, len(records)+1, "reset", n, 0, None, "withdrawal"))
            events = [c.Event(H, j, T+j, "W4", row) for j, row in enumerate(records, 1)]
            f = replace(EMPTY, native=facts(events), attempted_io=len(events), streams=((3, n),))
            parts = ((replace(PARTS[0], end=n, kind="partial_prefix"),) if n < 3 else
                     (PARTS[0], replace(PARTS[1], end=n, kind="partial_header")))
            proof = endpoint(parts)
            def replay(withdrawals):
                return rx.Receiver(SESSION, DOWN, H, events, seal(events), f, (), (work().binding,),
                                   proof, proof.digest(), withdrawals=withdrawals)
            self.assertIn("unproved withdrawal", replay(()).errors)
            self.assertFalse(replay(((3, n, events[-1].at_us),)).errors)


class SetupCap(unittest.TestCase):
    def test_setup_limits(self):
        self.assertEqual(st.Caps(setup=320*M), st.Caps())
        self.assertRaises(ValueError, st.Caps, setup=320*M+1)
        self.assertRaises(ValueError, st.Caps, setup=st.RESERVE-1)
        self.assertEqual(st.LIMITS["failed_stage"], 128*M)


def scoring_state(store):
    """The first score's inputs and the evidence a refused score must leave
    unchanged (Q13, spec 445-447): retained raw digests, pending native
    reservations, the score inventory, every file, frozen names, charges, the
    ledger digest, the failure latch and the stage. The guards are told apart
    by this state, not by their error wording.
    """
    files = {k: (h if isinstance(h, str) else h.hexdigest(), n, kind) for k, (h, n, kind) in store.files.items()}
    return dict(raw=store.raw_inventory(), pending=dict(store.pending), score=store.raw, files=files,
                frozen=frozenset(store.frozen), charged=store.charged, totals=dict(store.totals),
                ledger=store.inventory.hexdigest(), failed=store.failed, stage=store.stage)
