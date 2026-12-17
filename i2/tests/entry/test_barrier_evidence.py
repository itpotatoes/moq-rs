"""Lifecycle B controls using W4 native ordinals and a sealed launcher log."""
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace as NS
from unittest import TestCase

from i1.common import digest, encode
from i1.launch import immutable
from i2 import schema as c
from i2.capture import storage, transport
from i2.capture.integrate import Native
from i2.entry import decision, review, witnesses
from i2.replay import Frame, Trace, exercises
from i2.tests.replay.support import attempt

B = attempt("barrier")
KEY = c.OpportunityKey(B.slot.stable_id, None, "visual", 3, 7)
CANCEL = c.OpportunityKey(B.slot.stable_id, 1, "visual", 4, 9)
SESSION = c.Session(B.run, 0, 1, 2)
BINDING = c.Incarnation(SESSION, "relay_to_source", "source_to_relay", 15, 15, 16, "pc.t3.base")
WORK = c.PhysicalKey(KEY, BINDING, 1, c.Location(3, 0))
STREAM, START, SIZE = 6, 12, 80


def native(path, role, rows):
    root = path/role
    root.mkdir()
    ident = ["mv.i2.native.1", B.run, role]
    head = encode(ident+[0, 1, digest(encode(ident))])
    body = b"".join(encode([i, at, k, role, x]) for i, at, k, x in rows)
    tail = encode(["end", 1, len(rows), rows[0][1], rows[-1][1], digest(head+body)])
    (root/"00000.i1").write_bytes(head+body+tail)
    counts = Counter(k for _, _, k, _ in rows)
    seal = dict(id=ident, chain=digest(tail), cap=storage.CAP[role], shards=1, shard=storage.SHARD,
                queue=storage.SLOTS, slot_B=storage.WIDTH, last=len(rows), lost=0, first_loss=None,
                attempted=counts, persisted=counts, status="closed", through=20, error=None,
                high=len(rows), bytes_high=len(body), encoded_B=len(body), reserved_B=2*storage.MIB)
    pin = immutable(root/"seal", [seal, digest(encode(seal))])
    return Native.load(root, B, role, pin)


def capture(*, count=33, raw_count=None, read=11, buffered=False, late_sequence=False, finish=False,
            missing=None, shown=10, payload_at=14, size=SIZE, opportunity=KEY, fragments=()):
    """Normalize just the barrier and reader inputs to W8, with one known W4 writer."""
    def barrier(i, name, key=KEY):
        return ("Barrier", dict(dispatch_seq=i, signal=name, opportunity=key.as_dict()))

    def link(kind, **fields):
        return (kind, dict(connection=0, session=2, stream=STREAM, **fields))

    first = count if raw_count is None else raw_count
    raw = (read, *link("i2_raw", cursor=0 if buffered else START, action="read",
                       length=first+START if buffered else first, actual=read, result="ok"))
    relay = [(9, *link("i2_raw", cursor=0, action="read", length=START, actual=9, result="ok")),
             (9, *link("header", object=0, group=3, alias=15, body_start=START, length=SIZE)),
             (10, *barrier(1, "visible")),
             (shown, *link("visible", object=0)),
             (11, *barrier(2, "partial", opportunity)),
             (payload_at, *link("payload", object=0, bytes=count, remaining=SIZE-count, read=read)),
             (15, *barrier(3, "open_before_prefix", CANCEL)),
             (16, *barrier(4, "cancel_v1", CANCEL))]
    if buffered:
        relay[0] = raw
    else:
        relay.insert(5 if late_sequence else 4, raw)
    if fragments:
        prefix = []
        before = 0
        for end in fragments:
            prefix.extend([(10, *link("i2_raw", cursor=START+before, action="read",
                                      length=end-before, actual=10, result="ok")),
                           (10, *link("payload", object=0, bytes=end, remaining=SIZE-end, read=10))])
            before = end
        raw[2].update(cursor=START+before, length=first-before)
        relay[4:4] = prefix
    if finish:
        relay[-2:-2] = [(15, *link("i2_raw", cursor=START+count, action="read",
                                   length=SIZE-count, actual=15, result="ok")),
                        (15, *link("payload", object=0, bytes=SIZE, remaining=0, read=15))]
    cap = object.__new__(witnesses.RetainedCapture)
    cap.attempt, cap.time, cap.losses = B, NS(drain_us=16, fixture=B.slot.fixture), ()
    cap.sessions, cap.native_ref, cap.complete, cap.receipts = {0: SESSION}, {}, {}, {}
    cap.jobs = {("shared", 0): (transport.Job(WORK, 1, size, ()),)}
    cap.physical = {(0, STREAM, 0, "source_to_relay"): WORK}
    cap.sources, cap.headers, cap.rows, cap.dispatch = {}, {}, {}, []
    with TemporaryDirectory() as tmp:
        for role, data in (("relay", relay), ("shared", [(11, *barrier(1, "release_chunk"))])):
            rows = [(at, k, x) for at, k, x in data if k != missing]
            src = native(Path(tmp), role, [(i, *row) for i, row in enumerate(rows, 1)])
            cap.sources[role] = src
            cap.headers[role] = c.Header.for_attempt(B, role)
            events = [(role, *row) for row in src.rows if row[2] == "Barrier"]
            cap.dispatch.extend(events)
            cap.rows[role] = [None]*len(events)
    cap.links = {("relay", 0): [r for r in cap.sources["relay"].rows if "connection" in r[3]]}
    cap.readers()
    cap.decisions()
    return cap


class Partial(TestCase):
    def test_w5_refs(self):
        cap = capture()
        trace = Trace(B, cap.time, cap.rows, cap.journals())
        self.assertEqual(trace.seals.keys(), cap.rows.keys())
        refs = witnesses.barriers(cap)
        frame = Frame({7: SIZE, 8: SIZE}, {3: 1})
        work = NS(rx=NS(positive={}), opens={}, physical={})

        def accepted():
            return exercises(trace, [frame]*30, NS(sub=False), work, NS(choices={}), [], True,
                             {"barrier": refs})["partial_barrier"]

        self.assertTrue(accepted())
        refs.remove(c.Ref("relay", 2))
        self.assertFalse(accepted())

    def test_actual_read(self):
        # The callback precedes payload emission. The actual read can be
        # buffered before visibility or tied with the signal and release.
        try:
            for cap in (capture(finish=True), capture(buffered=True, read=9, count=SIZE-1, finish=True)):
                refs = witnesses.barriers(cap)
                self.assertEqual(len(refs), 5)
                self.assertIn(c.Ref("relay", 2), refs)
        except (KeyError, ValueError, IndexError) as exc:
            self.fail("valid sealed B read refused: "+str(exc))

    def test_first_crossing(self):
        for fragments in ((), (32,), (1, 15, 32)):
            with self.subTest(fragments=fragments):
                try:
                    self.assertEqual(len(witnesses.barriers(capture(fragments=fragments, finish=True))), 5)
                except ValueError as exc:
                    self.fail("first payload byte refused "+str(exc))
        for kwargs in (dict(count=32), dict(count=SIZE), dict(count=34, fragments=(33,)),
                       dict(opportunity=CANCEL), dict(count=SIZE, fragments=(32,))):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                witnesses.barriers(capture(**kwargs))

    def test_split_provenance(self):
        for kind, occurrence, field, value in (
                ("payload", 0, "object", 1), ("payload", 1, "object", 1), ("payload", 0, "bytes", 31),
                ("payload", 0, "read", 9), ("i2_raw", 2, "cursor", START+31),
                ("i2_raw", 1, "actual", 11), ("i2_raw", 2, "actual", 12)):
            cap = capture(fragments=(32,))
            [x for _, _, k, x in cap.links["relay", 0] if k == kind][occurrence][field] = value
            with self.subTest(field=field, occurrence=occurrence), self.assertRaises(ValueError):
                witnesses.barriers(cap)

        cap = capture(fragments=(32,))
        # The same end cursor can hide a repeated byte at the join.
        [x for _, _, k, x in cap.links["relay", 0] if k == "i2_raw"][2].update(cursor=START+31, length=2)
        with self.assertRaises(ValueError):
            witnesses.barriers(cap)

    def test_read_after_release(self):
        cap = capture(read=12, late_sequence=True)
        with self.assertRaises(ValueError):
            witnesses.barriers(cap)

    def test_same_time_wrong_order(self):
        cap = capture(late_sequence=True)
        with self.assertRaises(ValueError):
            witnesses.barriers(cap)

    def test_read_clock(self):
        cap = capture(read=12)
        with self.assertRaises(ValueError):
            witnesses.barriers(cap)

    def test_header_only(self):
        cap = capture(count=32, finish=True)
        with self.assertRaises(ValueError):
            witnesses.barriers(cap)

    def test_full(self):
        cap = capture(count=SIZE)
        with self.assertRaises(ValueError):
            witnesses.barriers(cap)

    def test_byte_disagreement(self):
        cap = capture(raw_count=34)
        with self.assertRaises(ValueError):
            witnesses.barriers(cap)

    def test_writer_length(self):
        cap = capture(size=SIZE+1)
        with self.assertRaises(ValueError):
            witnesses.barriers(cap)

    def test_callback_clocks(self):
        for change in (dict(shown=9), dict(shown=12), dict(payload_at=10)):
            cap = capture(**change)
            with self.subTest(change=change), self.assertRaises(ValueError):
                witnesses.barriers(cap)

    def test_foreign_object(self):
        cap = capture(opportunity=c.OpportunityKey(B.slot.stable_id, None, "visual", 3, 8))
        with self.assertRaises(ValueError):
            witnesses.barriers(cap)

    def test_incomplete(self):
        for missing in ("visible", "payload"):
            cap = capture(missing=missing)
            with self.subTest(missing=missing), self.assertRaises(ValueError):
                witnesses.barriers(cap)

    def test_premature_signal(self):
        # The signalled span must itself cross the application header,
        # even if a subsequent read would complete the visual.
        for fragments in ((), (16,)):
            cap = capture(count=32, fragments=fragments, finish=True)
            with self.subTest(fragments=fragments), self.assertRaisesRegex(ValueError, "barrier partial bytes"):
                witnesses.barriers(cap)


class Endpoints(TestCase):
    def make(self, *, document=True, owners=None, spawn=None, kind="spawn", scope="launcher"):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        path = Path(temp.name)/B.run
        path.mkdir()
        pair = dict(shared=31, relay=37)
        if document:
            immutable(path/"barrier.json", dict(version="mv.i2.barrier.1", slot=B.slot.stable_id,
                      run=B.run, owners=pair if owners is None else owners))
        log = decision.LauncherLog(path/"launcher", B.run)
        for role, inode in (pair.items() if spawn is None else spawn):
            log.put(1, kind, scope, role=role, barrier_inode=inode)
        log.put(1, "spawn", "launcher", role="v0")
        log.close(2, {})
        return path

    def test_pinned(self):
        path = self.make()
        try:
            pins = review.inventory(path, B)
        except (ValueError, OSError, KeyError) as exc:
            self.fail("matching sealed B endpoints refused: "+str(exc))
        self.assertEqual(pins.get("barrier.json"), digest((path/"barrier.json").read_bytes()))
        self.assertIn("launcher/seal", pins)

    def test_substitution(self):
        path = self.make(owners=dict(shared=37, relay=31))
        with self.assertRaises(ValueError):
            review.inventory(path, B)

    def test_missing(self):
        path = self.make(document=False)
        with self.assertRaises(ValueError):
            review.inventory(path, B)

    def test_non_spawn(self):
        for change in (dict(kind="exit"), dict(scope="relay")):
            path = self.make(**change)
            with self.subTest(change=change), self.assertRaises(ValueError):
                review.inventory(path, B)

    def test_unbound(self):
        for spawn in [[("shared", 31)], [("shared", 31), ("relay", 37), ("v1", 41)],
                      [("shared", 31), ("relay", 37), ("relay", 37)], [("shared", 31), ("relay", 31)],
                      [("shared", 0), ("relay", 37)]]:
            path = self.make(owners=dict(spawn), spawn=spawn)
            with self.subTest(spawn=spawn), self.assertRaises(ValueError):
                review.inventory(path, B)
