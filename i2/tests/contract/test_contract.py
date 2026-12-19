"""Entirely synthetic contract vectors, with no launcher, payload files or recorded output."""
from dataclasses import replace
from hashlib import sha256
import json
from pathlib import Path
import unittest

from i1.common import encode
from i2 import schema as c

BASE = Path(c.__file__).parent
HASH = "a"*64
RUN = "1234567890abcde0"
SLOT = c.Slot(c.Fixture.COMPARISON, c.Arm.SUB, c.Profile.STEP, c.Speed.V2, 3)
ATTEMPT = c.Attempt(SLOT, 1, RUN, HASH)
HEADER = c.Header.for_attempt(ATTEMPT, "relay")
KEY = c.OpportunityKey(SLOT.stable_id, 0, "visual", 147, 13)
SCHEDULE = c.Schedule(KEY, 20_000_000, 4_900_000, 24_900_000, 148, 25_050_000)
SESSION = c.Session(RUN, 1, 17, 31)
BINDING = c.Incarnation(SESSION, "viewer_to_relay", "relay_to_viewer", 122, 42, 8, "pc.t6.base")
LOC = c.Location(147, 0)
WORK = c.PhysicalKey(KEY, BINDING, 2, LOC)
VERSION = c.IntentVersion(RUN, 0, 147, 5, "actual")
ORDER = c.Order(95, 5, "relay")
REF = c.Ref("v0", 1)
SCOPE = c.Scope("relay_to_viewer", 0, None, 95, "D", ("l1",), False, None)
RECEIPT = c.ReceiptRef(WORK, 99, REF, 95)
RAW = c.RawStream(SESSION, "relay_to_viewer", 99)
POLL = c.Poll(WORK, "Open", 99, c.Order(90, 5, "relay"), 95, 0, 0, 0, "acquired", False, 0)
INTENT = c.Intent(VERSION, REF, None, None, None, 64, (13,), "missing",
                  replace(ORDER, domain="viewer"), True, False, (13,))
INSTALL = c.Install(BINDING, 147, REF, "LargestObject", LOC, c.Location(147, 1), 2, ORDER, REF)
EVENT = c.Event(HEADER, 1, 95, "W3", POLL)
CUT = c.DCut(SESSION, "relay_to_viewer", "visual", 95, "sequenced_deltas", 9, HASH,
             100, 40, 50, 10, 30, (REF,))


def vectors():
    """Individual shape examples. These records do not claim a coherent run."""
    yield c.Scheduled(SCHEDULE, 99, 64)
    yield c.Generation(SCHEDULE, None, "terminal")
    yield c.ReportSample(0, 144, 7, REF, True, "committed")
    yield c.ReportCommit(0, 144, 7, REF, REF, REF, ORDER, None)
    yield c.ReportFailure(0, 144, "enqueue", "terminal", None)
    yield c.Anchor(0, 147, REF, REF, ORDER)
    yield c.DecisionTrigger(VERSION, "scheduled", ORDER, 90, 147, c.Use.RELAY, 90, None,
                            c.History(3, HASH, (0,)*14))
    yield INTENT
    yield c.CatalogueCommit(147, 90, 64, ORDER)
    yield c.GateInput(KEY, REF, ORDER, True)
    yield c.Join(0, 147, REF, REF, "activated", ORDER, 95)
    yield c.Barrier(KEY, "visible")
    yield c.SessionReadback(SESSION, "relay", 8192, 8192, 16384, 16384, 16384, 16384, 0, 9, 1, HASH)
    yield c.Control(BINDING, 147, VERSION, "add", "decode", ORDER, 10, REF,
                    "LargestObject", None, True, 128, "publisher",
                    c.ControlRef(SESSION, "viewer_to_relay", 122, "viewer_to_relay", 5))
    yield c.Publication(RUN, 13, "visible", 147, LOC, LOC, 1, ORDER)
    yield c.Availability(BINDING, 2, (147,), (147,))
    yield INSTALL
    yield c.Fence(BINDING, "removal", REF, ORDER, 3)
    yield c.GroupOffer(BINDING, 147, "skipped", "range", ORDER)
    yield c.Admission(WORK, REF, REF, REF, ORDER)
    yield c.Charge(WORK, "job", 5, "release", 1234, ORDER)
    yield POLL
    yield c.RawIO(RAW, 1, "accept", 0, 0, None, "ok")
    yield c.ReceiveComplete(RAW, LOC, REF, 95, 123)
    yield c.Validation(RECEIPT, True, "ok", 95)
    yield c.AddResult(BINDING, 147, "O", "present", "present", "present", "present",
                      RECEIPT, RECEIPT, REF, VERSION, None, "none", "ok")
    yield c.SourceRow("mv.i1.records.1", "receipt", HASH, "v0", 7, HASH)
    yield c.Coverage(SESSION, "v0", "O", 15, 95, 14, 14, HASH, HASH, HASH, None, REF, True, True, False)
    yield c.RangeDelta(WORK, c.Order(95, 6, "transport"), 99, 0, 8, "accept", REF)
    yield CUT
    yield c.Settlement(SESSION, "relay_to_viewer", (REF,), HASH, REF, REF, REF, REF, REF, REF, REF,
                       0, 0, 0, 0, 0)
    yield c.WriterExposure(SESSION, "viewer_to_relay", "report", 45, 95, True, True, REF, 0, True)
    yield c.Sample("host", 90, None, True, HASH, None)
    yield c.Storage("guard", "audit", 77, 80, HASH, HASH)
    yield c.Quota(HASH, 99, 1, 100, 100, 1, 0, 0, 0)
    yield c.Suite(c.Profile.STEP, 1, None, "reserved", HASH, None)
    yield c.Datagram(c.Profile.STEP, "media", "up", 1, "tx", 128, 0, 0, None, None, None, None)
    yield c.Timer(c.Profile.AMPLE, "peak", "down", "wake", "missing", 90, None, c.HIGH_BPS, 1200)
    yield c.Check("hook", c.CheckClass.ENDPOINT, "rx", "seal", SCOPE, "unknown", (REF,), "withhold")
    yield c.Exposure(HASH, "review", "no", "unknown", True, "unknown", "unknown", ())
    yield c.Entry("never_started", "v2", 0, None, ())
    yield c.Disposition(SCOPE, (REF,), "yes", "verified", "unknown", ("gap",), (), (),
                        "UNKNOWN", "FAULT", "stop", False)
    yield c.Proof(KEY, "O", "present", RECEIPT, REF, REF, SCOPE, VERSION, False, (), None)
    yield c.Result("score", SCOPE, HASH, HASH, HASH, None, None)


def events():
    for record in vectors():
        header = HEADER
        if isinstance(record, c.Barrier):
            slot = c.Slot(c.Fixture.LIFE_B, c.Arm.L1, None, None, None)
            header = c.Header.for_attempt(replace(ATTEMPT, slot=slot), "relay")
            record = c.Barrier(replace(KEY, slot_id=header.slot_id, index=3), "visible")
        owner = next(w for w, types in c.PRODUCERS.items() if type(record) in types)
        yield c.Event(header, 1, 95, owner, record)


def sealed():
    rows = (EVENT, replace(EVENT, seq=3, at_us=90, record=replace(POLL, end_us=90)))
    raw = HEADER.dumps()+b"".join(e.compact() for e in rows)
    seal = c.Seal(HEADER, 3, 2, (c.KindCount("Poll", 3, 2),),
                  (c.LossRange(2, 2, None, None, SCOPE, "overflow"),), 95,
                  sha256(raw).hexdigest(), "failed")
    return rows, seal


class Contract(unittest.TestCase):
    def test_documents(self):
        root = BASE/"contracts"
        self.assertEqual(json.loads((root/"schema.json").read_bytes()), c.json_schema())
        self.assertEqual(c.Definitions.loads((root/"definitions.json").read_bytes()), c.Definitions())
        self.assertEqual(len(set(c.RECORD_KINDS)), len(c.RECORD_KINDS))
        self.assertEqual({r.__name__ for rows in c.PRODUCERS.values() for r in rows}, set(c.RECORD_KINDS))
        self.assertFalse(set(c.I1_REUSED) & set(c.I1_EXTENDED))

    def test_hook_fragment(self):
        rows = json.loads((BASE/"hooks"/"w1.json").read_bytes())["kept"]
        self.assertTrue(rows)
        self.assertEqual(len(rows), len({r["id"] for r in rows}))
        for r in rows:
            source = (BASE.parent/r["path"]).read_text()
            self.assertEqual(source.count(r["before"]), 1)
            self.assertNotEqual(r["before"], r["after"])
            self.assertEqual(source[:source.index(r["before"])].count("\n")+1, r["line"])
            self.assertTrue(hasattr(self, r["assertion"].split(".")[-1]))
            self.assertIn(r["dependency"]["check_class"], {item.value for item in c.CheckClass})

    def test_roundtrip(self):
        self.assertCountEqual([e.record.kind for e in events()], c.RECORD_KINDS)
        for x in (*events(), ATTEMPT, HEADER, SLOT, KEY, WORK, SCHEDULE, VERSION, sealed()[1]):
            with self.subTest(record=getattr(x, "record", None)):
                self.assertEqual(type(x).loads(x.dumps()), x)
                if isinstance(x, c.Event):
                    self.assertEqual(c.Event.expand(x.header, x.compact()), x)
                    self.assertLessEqual(len(x.compact()), 2048)
                    value = x.as_dict()
                    value["record"]["extra"] = 1
                    with self.assertRaises(ValueError):
                        c.Event.loads(encode(value))

    def test_versions_and_fields(self):
        for path, bad in [
            (("header", "version"), "mv.i1.2"), (("header", "record_version"), "mv.i2.records.1"),
            (("header", "fixture"), "comparison.v2"), (("header", "clock"), "CLOCK_REALTIME"),
            (("seq",), True), (("seq",), 0), (("at_us",), -1), (("producer",), "W1"),
            (("header", "manifest_sha256"), "g"*64), (("record", "kind"), "alien"),
            (("record", "work", "binding", "incarnation"), 0), (("record", "end_us"), 94),
            (("record", "work", "logical", "viewer"), 1),
            (("record", "work", "binding", "session", "run"), "f"*16),
            (("record", "work", "logical", "slot_id"), HASH),
            (("record", "work", "location", "group"), 0),
            (("record", "work", "binding", "extra"), 1),
        ]:
            value = EVENT.as_dict()
            parent = value
            for key in path[:-1]:
                parent = parent[key]
            parent[path[-1]] = bad
            with self.subTest(path=path), self.assertRaises(ValueError):
                c.Event.loads(encode(value))
        value = EVENT.as_dict()
        del value["record"]["stream"]
        for raw in (encode(value), EVENT.dumps().rstrip(), EVENT.dumps().replace(b'"seq":1', b'"seq":1,"seq":1'),
                    EVENT.dumps().replace(b'"seq":1', b'"seq":1.0'),
                    EVENT.dumps().replace(b'"seq":1', b'"seq":NaN')):
            with self.assertRaises(ValueError):
                c.Event.loads(raw)
        with self.assertRaises(ValueError):
            replace(EVENT, seq=True)
        with self.assertRaises(ValueError):
            replace(POLL, crosses_D=0)

    def test_ids(self):
        self.assertEqual(SLOT.stable_id, "1e7a5dfa9d1256f4b78f90243ae11be9efdd73d70ce5d1ba79e942f1d983423f")
        self.assertEqual(KEY.stable_id, "04110612a99fc25d69f211aa695ad989a71e5a9041cedaa3e648bb0f9e4e27ee")
        self.assertEqual(WORK.stable_id, "495f6a835230cba4caf6182226c4dfe180f82cd9165ea611477382c29c00662f")
        retry = replace(ATTEMPT, run="0"*16, number=2)
        self.assertNotEqual(retry.stable_id, ATTEMPT.stable_id)
        self.assertEqual(c.Header.for_attempt(retry, "relay").slot_id, KEY.slot_id)
        for other in (replace(WORK, attempt_seq=3), replace(WORK, binding=replace(BINDING, incarnation=9))):
            self.assertEqual(other.logical, KEY)
            self.assertNotEqual(other.stable_id, WORK.stable_id)
        self.assertNotEqual(replace(VERSION, basis="no_anchor").stable_id, VERSION.stable_id)

    def test_bindings(self):
        self.assertEqual(len(c.BINDINGS), 16)
        self.assertEqual(len(c.RULES), 27)
        for e in c.BINDINGS:
            self.assertEqual(e, c.expectations(e.fixture, e.arm))
            if e.fixture == c.Fixture.I1:
                self.assertIsNone(e.exclusive_max_request_id)
                continue
            if e.fixture == c.Fixture.UDP:
                self.assertFalse(e.bindings)
                self.assertIsNone(e.grant_uni_bidi)
                continue
            pressure = e.fixture == c.Fixture.PRESSURE
            sub = e.arm == c.Arm.SUB
            self.assertEqual(e.sessions, 1 if pressure else 4)
            self.assertEqual(e.dated_count, e.pictures-3)
            self.assertEqual(e.grant_uni_bidi, 16384)
            self.assertEqual(e.endpoint_readbacks, 2*e.sessions)
            self.assertEqual(e.exclusive_max_request_id, 8192 if e.pictures == 420 else 100)
            self.assertEqual(e.setup_requests, 34 if pressure else 112 if sub else 136)
            self.assertEqual(e.media_oks, sum(len(r.media_ids) for r in e.bindings))
            self.assertEqual(e.publish_oks+e.namespace_oks+e.media_oks, e.setup_requests)
            self.assertEqual(len(e.bindings), e.endpoint_readbacks)
            for b in e.bindings:
                if b.initiator == "source_to_relay":
                    self.assertEqual(b.namespace_id, 0)
                elif b.initiator == "relay_to_source":
                    self.assertEqual(b.media_ids, tuple(range(1, 66, 2)))
                elif b.initiator == "relay_to_viewer":
                    self.assertEqual((b.media_ids, b.report_id), ((), None))
                else:
                    dynamic = sub and b.viewer == 0
                    self.assertEqual(b.report_id, 18 if dynamic else 66)
                    self.assertEqual(b.media_ids, tuple(range(0, b.report_id, 2)))
                    self.assertEqual((b.first_dynamic_id, b.last_dynamic_id),
                                     (20, 6722) if dynamic else (None, None))
            self.assertEqual(e.tail_fresh, e.arm == c.Arm.FRESH)
        self.assertEqual([b.report_id for b in c.expectations(c.Fixture.CONCURRENT, c.Arm.SUB).bindings
                          if b.report_id], [18, 66, 66])
        with self.assertRaises(ValueError):
            c.expectations(c.Fixture.CONCURRENT, c.Arm.FRESH)

    def test_rules_and_profiles(self):
        self.assertEqual([r.hold_pictures for r in c.RULES if not r.viewer], [1,1,1,1,1,6,30,1,1])
        for r in c.RULES:
            self.assertEqual(r.trigger == "anchor", r.arm in (c.Arm.RELAY, c.Arm.FRESH))
            self.assertEqual(r.persistent, r.viewer != 0 or r.arm != c.Arm.SUB)
            if r.viewer:
                self.assertEqual((r.selection, r.startup, r.fallback, r.hold_pictures), ("H","W","W",1))
        self.assertEqual([(s.dwell_min, s.dwell_max) for s in c.WALKS], [(6,24),(3,12)])
        ample, step, pressure = c.SERVICES
        self.assertEqual(ample.edges, ())
        self.assertEqual((ample.initial_bps, step.queue_B, pressure.queue_B), (78290712, 262144, 85000))
        self.assertEqual(step.edges, (c.Edge(3000000, 32621130), c.Edge(9000000, 78290712)))
        for changes in (dict(profile=c.Profile.AMPLE), dict(block=0), dict(fixture=c.Fixture.UDP),
                        dict(profile=c.Profile.AMPLE, speed=c.Speed.V1, arm=c.Arm.BLIND)):
            with self.assertRaises(ValueError):
                replace(SLOT, **changes)

    def test_schedule(self):
        t = c.Timeline(c.Fixture.COMPARISON, 0, 20000000, 34700000, 37000000)
        self.assertEqual(c.Timeline.loads(t.dumps()), t)
        tick = replace(KEY, media="tick", tier=None, index=441)
        anchor = replace(SCHEDULE, key=tick)
        self.assertEqual(anchor.pts_us, SCHEDULE.pts_us)
        with self.assertRaises(ValueError):
            replace(anchor, event=0)
        with self.assertRaises(ValueError):
            replace(SCHEDULE, scheduled_us=24900001)
        with self.assertRaises(ValueError):
            replace(t, drain_us=36999999)
        with self.assertRaises(ValueError):
            replace(KEY, index=420)

    def test_sub_and_shadow(self):
        with self.assertRaises(ValueError):
            replace(INSTALL, lower=LOC)
        self.assertEqual(replace(INSTALL, start="AbsoluteStart", lower=LOC).lower, LOC)
        self.assertEqual(replace(INSTALL, high_water=None, lower=c.Location(0, 0)).lower.group, 0)
        c.Publication(RUN, 13, "empty_subgroup", 148, None, LOC, 3, ORDER)
        with self.assertRaises(ValueError):
            c.Publication(RUN, 13, "empty_subgroup", 148, c.Location(148, 0), LOC, 3, ORDER)
        with self.assertRaises(ValueError):
            replace(INTENT, version=replace(VERSION, basis="no_anchor"), shadow_only=True)
        shadow = replace(INTENT, version=replace(VERSION, basis="no_anchor"),
                         shadow_only=True, decision=None, executed=False, desired_names=None)
        with self.assertRaises(ValueError):
            c.Proof(KEY, "D", "missing", None, None, REF, SCOPE, shadow.version, True, (), "selection")
        self.assertEqual(replace(INTENT, desired_names=(), reason="first_base", unreachable=(13,)).layers, (13,))
        with self.assertRaises(ValueError):
            replace(INTENT, layers=(14,), desired_names=(14,))
        add = next(x for x in vectors() if isinstance(x, c.AddResult))
        with self.assertRaises(ValueError):
            replace(add, binding=replace(BINDING, incarnation=9))
        with self.assertRaises(ValueError):
            replace(add, useful_validation=None)

    def test_control_stages(self):
        from typing import get_args, get_type_hints
        fields = get_type_hints(c.Control)
        self.assertEqual(get_args(fields["stage"]), ("allocate", "blocked", "enqueue", "enqueue_failed",
            "dequeue", "encoded", "encode_failed", "decode", "response", "terminal", "tombstone"))
        self.assertIn("namespace", get_args(fields["action"]))
        source = c.Session(RUN, 0, 1, 2)
        namespace = c.ControlRef(source, "source_to_relay", 0, "source_to_relay", 1)
        base = c.Control(None, None, None, "namespace", "allocate", ORDER, 0, None,
                         None, None, None, None, None, namespace)
        refused = c.ControlRef(SESSION, "viewer_to_relay", 66, "viewer_to_relay", 34)
        blocked = replace(base, action="publish", stage="blocked", reference=refused)
        setup = replace(base, action="setup", stage="enqueue", reference=replace(namespace, request=None))
        controls = [base, blocked, setup]
        controls.extend(replace(base, stage=s, order=replace(ORDER, seq=i), wire=REF)
                        for i, s in enumerate(("enqueue", "dequeue", "encoded", "decode"), 6))
        controls.extend(replace(blocked, action="requests_blocked", stage=s, wire=REF)
                        for s in ("enqueue_failed", "encode_failed"))
        self.assertEqual(len({x.stable_id for x in controls}), len(controls))
        for i, row in enumerate(controls, 1):
            event = c.Event(HEADER, i, 95, "W3", row)
            self.assertEqual(c.Event.expand(HEADER, event.journal_row()), event)
        with self.assertRaises(ValueError):
            replace(namespace, initiator="viewer_to_relay")
        with self.assertRaises(ValueError):
            replace(namespace, sender="viewer_to_relay")
        with self.assertRaises(ValueError):
            replace(base, reference=replace(namespace, request=1))
        with self.assertRaises(ValueError):
            replace(base, reference=replace(namespace, initiator="relay_to_source"))
        with self.assertRaises(ValueError):
            replace(setup, reference=namespace)
        live = next(x for x in vectors() if isinstance(x, c.Control))
        with self.assertRaises(ValueError):
            replace(live, stage="blocked")
        with self.assertRaises(ValueError):
            replace(live, action="requests_blocked")
        with self.assertRaises(ValueError):
            replace(live, reference=refused)
        with self.assertRaises(ValueError):
            replace(live, stage="sent")

    def test_timer_evidence(self):
        poll = c.PollTiming(10, 100, 120, 680, "expired")
        timer = c.Timer(c.Profile.STEP, "media", "down", "wake", "active", 800, 805,
                        c.LOW_BPS, 1200, 11, poll)
        ready = replace(timer, poll=replace(poll, cause="input_ready"))
        interrupted = replace(timer, action="interruption", poll=replace(poll, cause="interrupted"))
        due = replace(timer, poll=replace(poll, pre_poll_us=800, timeout_us=None, cause="recheck"))
        edge = replace(timer, action="edge", poll=None, proxy_seq=12)
        packet = c.Datagram(c.Profile.STEP, "media", "down", 1, "debit", 1200,
                            1200, 0, 0, 800, None, 13)
        self.assertEqual([x.slip_us for x in (timer, ready, interrupted, due, edge)],
                         [5, None, None, None, None])
        self.assertEqual([timer.poll.decision_seq, timer.proxy_seq, edge.proxy_seq, packet.proxy_seq],
                         [10, 11, 12, 13])
        for x in (timer, ready, interrupted, due, edge, packet):
            event = c.Event(HEADER, 2, 805, "W6", x)
            self.assertEqual(c.Event.expand(HEADER, event.journal_row()), event)
        self.assertEqual(replace(timer, actual_us=800).slip_us, 0)
        with self.assertRaises(ValueError):
            replace(timer, actual_us=800, poll=replace(poll, timeout_us=700))
        with self.assertRaises(ValueError):
            replace(timer, actual_us=799)
        with self.assertRaises(ValueError):
            replace(timer, proxy_seq=10)
        with self.assertRaises(ValueError):
            replace(timer, proxy_seq=None)
        with self.assertRaises(ValueError):
            replace(edge, proxy_seq=None)
        with self.assertRaises(ValueError):
            replace(packet, proxy_seq=None)
        with self.assertRaises(ValueError):
            replace(timer, poll=None)
        with self.assertRaises(ValueError):
            replace(timer, poll=replace(poll, decision_us=121))
        with self.assertRaises(ValueError):
            replace(ready, actual_us=119)
        with self.assertRaises(ValueError):
            replace(interrupted, action="wake")
        with self.assertRaises(ValueError):
            replace(timer, actual_us=None, poll=None)
        with self.assertRaises(ValueError):
            replace(timer, actual_us=None, exercise="missing")
        with self.assertRaises(ValueError):
            replace(due, poll=replace(due.poll, timeout_us=0))
        with self.assertRaises(ValueError):
            replace(due, poll=replace(due.poll, cause="expired"))
        with self.assertRaises(ValueError):
            replace(timer, poll=replace(poll, cause="recheck"))
        with self.assertRaises(ValueError):
            c.Event(HEADER, 3, 806, "W6", edge)

    def test_visual_bounds(self):
        pub = c.Publication(RUN, 13, "visible", 147, LOC, LOC, 2, ORDER)
        for bad in (c.Location(147, 1), c.Location(420, 0)):
            with self.assertRaises(ValueError):
                replace(pub, high_water=bad)
            with self.assertRaises(ValueError):
                replace(INSTALL, high_water=bad, lower=c.Location(bad.group, bad.object+1))
        last = replace(INSTALL, high_water=c.Location(419, 0), lower=c.Location(419, 1))
        self.assertEqual(c.Install.loads(last.dumps()), last)
        shadow = c.Proof(KEY, "D", "missing", None, None, REF, SCOPE,
                         replace(VERSION, basis="no_anchor"), True, (), "join")
        with self.assertRaises(ValueError):
            replace(shadow, first_obstruction="tile_choice")
        self.assertEqual(c.Proof.loads(shadow.dumps()), shadow)

    def test_hook_checks(self):
        for fragment in ("w1", "w1b"):
            hooks = json.loads((BASE/"hooks"/f"{fragment}.json").read_bytes())["kept"]
            for h in hooks:
                d = h["dependency"]
                check = c.Check.from_hook(h, "verified", (REF,))
                self.assertEqual((check.input_or_action, check.hook_id), (h["id"], h["id"]))
                self.assertTrue(h["reason"])
                self.assertEqual(check.scope, c.Scope(
                    None if d["direction"] == "all" else d["direction"],
                    None if d["viewer"] == "all" else int(d["viewer"][1:]), None, None,
                    "D" if d["interval"] == "through_D" else None, tuple(d["dependents"]), True, None))
                self.assertEqual((check.check_class.value, check.witness, check.status, check.evidence,
                                  check.next_action), (d["check_class"], d["witness"], "verified",
                                                       (REF,), d["next_action"]))
                self.assertEqual(c.Check.loads(check.dumps()), check)
            for field in ("interval", "input_or_action"):
                with self.assertRaises(ValueError):
                    c.Check.from_hook(dict(h, dependency=dict(d, **{field: "other"})), "NA", ())

    def test_dual_supplier(self):
        old = replace(BINDING, alias=120, request=120)
        new = replace(BINDING, alias=122, request=122, incarnation=9)
        g = SCHEDULE.scheduled_us
        work = c.PhysicalKey(replace(KEY, index=148), new, 1, c.Location(148, 0))
        own = c.ReceiptRef(work, 103, c.Ref("v0", 2022), g+52_000)
        prior = c.ReceiptRef(c.PhysicalKey(KEY, old, 1, LOC), 99, c.Ref("v0", 2003), g+18_000)
        intent = replace(VERSION, picture=148, version_seq=149)
        add = c.AddResult(new, 147, "O", "missing", "missing", "missing", "missing", own, own,
                          c.Ref("v0", 2024), intent, prior, "none", "range")
        e = c.Event(replace(HEADER, role="replay"), 1, 37_000_001, "W5", add)
        full = encode([e.seq, e.at_us, e.producer, add.as_dict()])
        self.assertEqual(len(full), 2156)
        self.assertLessEqual(len(e.compact()), 2048)
        self.assertIn(b'"first_useful":"@first_any"', e.compact())
        try:
            restored = c.Event.expand(e.header, e.journal_row())
        except ValueError as exc:
            self.fail(f"could not restore dual-supplier evidence: {exc}")
        self.assertEqual(restored, e)
        with self.assertRaises(ValueError):
            c.Event.expand(e.header, full)
        distinct = replace(e, record=replace(add, first_any=replace(own, stream=101)))
        self.assertGreater(len(distinct.compact()), 2048)
        with self.assertRaises(ValueError):
            distinct.journal_row()
        self.assertEqual(c.Event.expand(e.header, distinct.compact()), distinct)
        exported = e.header.dumps() + distinct.compact()
        charge = c.Storage("export", "dual_supplier", len(exported), len(exported),
                           sha256(exported).hexdigest(), None)
        self.assertEqual(c.Storage.loads(charge.dumps()).growth_B, len(exported))
        self.assertNotIn(b"@first_any", replace(e, record=replace(add, first_any=None, first_useful=None,
                         useful_validation=None, useful_intent=None)).compact())

    def test_cut_and_settlement(self):
        unknown = replace(CUT, method="unknown", outstanding_B=None, ranges_sha256=None)
        self.assertEqual(c.DCut.loads(unknown.dumps()), unknown)
        with self.assertRaises(ValueError):
            replace(CUT, outstanding_B=None)
        with self.assertRaises(ValueError):
            replace(CUT, outstanding_B=0)
        with self.assertRaises(ValueError):
            replace(CUT, distinct_unsent_retry_B=41)
        waiting = replace(POLL, stream=None, result="pending", crosses_D=True)
        with self.assertRaises(ValueError):
            replace(waiting, result="acquired")
        with self.assertRaises(ValueError):
            c.Proof(KEY, "D", "missing", None, None, None, SCOPE, VERSION, False, (), None)

    def test_evidence(self):
        by_type = {type(x): x for x in vectors()}
        with self.assertRaises(ValueError):
            replace(by_type[c.Proof], receipt=replace(RECEIPT, work=replace(
                WORK, logical=replace(KEY, index=146), location=c.Location(146, 0))))
        with self.assertRaises(ValueError):
            c.History(3, HASH, (0,)*13 + (16,))
        with self.assertRaises(ValueError):
            replace(by_type[c.Coverage], persisted=13)
        with self.assertRaises(ValueError):
            replace(by_type[c.Storage], growth_B=81)
        with self.assertRaises(ValueError):
            replace(by_type[c.Result], prior_result_sha256=HASH)
        with self.assertRaises(ValueError):
            replace(by_type[c.SourceRow], native_kind="fake")
        with self.assertRaises(ValueError):
            replace(by_type[c.Validation], validated_us=94)
        with self.assertRaises(ValueError):
            replace(by_type[c.Proof], key=replace(KEY, index=146))
        with self.assertRaises(ValueError):
            replace(by_type[c.Join], bound_us=94)
        with self.assertRaises(ValueError):
            replace(by_type[c.DecisionTrigger], cutoff=c.Use.F)
        with self.assertRaises(ValueError):
            replace(by_type[c.DecisionTrigger], history=None)
        with self.assertRaises(ValueError):
            c.Event(HEADER, 2, 95, "W2", by_type[c.Barrier])
        for name in ("scheduled", "generation", "seal"):
            with self.assertRaises(ValueError):
                c.KindCount(name, 1, 1)

    def test_seal(self):
        rows, seal = sealed()
        self.assertFalse(seal.verify(rows))
        intact = c.Seal(HEADER, 1, 1, (c.KindCount("Poll", 1, 1),), (), 95,
                        sha256(HEADER.dumps()+EVENT.compact()).hexdigest(), "closed")
        self.assertTrue(intact.verify([EVENT]))
        for corrupted in ([], [EVENT, EVENT], [replace(EVENT, seq=2)], [replace(EVENT, record=replace(POLL, stream=2))]):
            with self.assertRaises(ValueError):
                intact.verify(corrupted)
        with self.assertRaises(ValueError):
            replace(seal, losses=())
        with self.assertRaises(ValueError):
            replace(seal, status="closed")
        with self.assertRaises(ValueError):
            replace(seal, losses=seal.losses*2)

    def test_json_schema(self):
        try:
            from jsonschema import Draft202012Validator
        except ImportError:
            self.skipTest("optional offline Draft 2020-12 validator unavailable")
        doc = c.json_schema()
        Draft202012Validator.check_schema(doc)
        validator = Draft202012Validator(doc)
        timing = c.Timer(c.Profile.STEP, "media", "down", "wake", "active", 800, 805,
                         c.LOW_BPS, 1200, 11, c.PollTiming(10, 100, 120, 680, "input_ready"))
        wake = c.Event(HEADER, 2, 805, "W6", timing).as_dict()
        validator.validate(wake)
        del wake["record"]["poll"]["cause"]
        self.assertFalse(validator.is_valid(wake))
        for value in (*events(), SLOT, ATTEMPT, WORK, KEY, VERSION, HEADER, SCHEDULE, c.Definitions(), sealed()[1]):
            validator.validate(value.as_dict())
        for value in events():
            raw = value.as_dict()
            raw["record"]["unknown"] = 0
            self.assertFalse(validator.is_valid(raw))
        raw = EVENT.as_dict()
        raw["header"]["record_version"] = "mv.i1.records.1"
        self.assertFalse(validator.is_valid(raw))

    def test_s3_limit(self):
        self.assertEqual(c.Definitions().tasks_per_session, 1024)
        for bad in (256, 1023, 1025, True, "1024"):
            with self.assertRaises(ValueError):
                replace(c.Definitions(), tasks_per_session=bad)
