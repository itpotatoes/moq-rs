"""Real role owners on disposable loopback connections. No authority, clock sleeps or media run."""
from collections import defaultdict
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
import os
import subprocess

from i1.common import digest, encode
from i2 import integration as api, plan, schema as c
from i2.analysis.adapter import Projection
from i2.capture import receiver
from i2.capture.integrate import Capture, Native
from i2.replay import Inputs, Trace, Wire, Frame, Receiver
from i2.replay.evidence import ledger, path
from i2.replay.meter import settlement
from i2.replay.timing import check_order, Decisions
from i2.replay.work import Work
from i2.tests.replay.support import Events

ROLES = ("relay", "shared", "v0", "v1", "v2")
ROWS = [[[8, 2]]*4+[[0, 0]]*12 for _ in range(15)]
PHASE = 14
FRAMES = (Frame(dict.fromkeys(range(1, 9), 36), dict.fromkeys(range(4), 2)),)*420
TRUTH = {v: (7,)*420 for v in range(3)}
CASES = dict(Full=c.Arm.FULL, AllBase=c.Arm.ALLBASE, Blind=c.Arm.BLIND,
             L1=c.Arm.L1, L6=c.Arm.L6, L30=c.Arm.L30, Relay=c.Arm.RELAY, Fresh=c.Arm.FRESH,
             AbsoluteStart=c.Arm.SUB, LargestObject=c.Arm.SUB)


def fixtures(root, *, reentry=False):
    for name, arm in CASES.items():
        a = Events(arm).attempt
        d = root/name
        d.mkdir()
        (d/"slot").write_text(a.slot.stable_id)
        ctx = plan.Context(a.slot, a.run, 0, d/a.run)
        for role in ROLES:
            masks = list(TRUTH[int(role[1])]) if role.startswith("v") else None
            raw = plan.projection(ctx, role, ROWS, PHASE, masks)
            doc, _ = plan.parse_role(raw, ctx, role, digest(raw))
            (d/(role+".json")).write_bytes(encode(doc))
    subprocess.run(["cargo", "test", "--offline", "--locked", "--features", "i1", "-p", "skew-moq-spike",
                    "--bin", "i1_role", "integrated::tests::all_arms", "--", "--exact"],
                   check=True, env=dict(os.environ, INT2A_SYNTHETIC=str(root), **({"I2_TEST_REENTRY": "1"} if reentry else {})))


def load(root, name):
    f = Events(CASES[name])
    src = {}
    for role in ROLES:
        directory = root/name/role
        pin = digest((directory/"seal").read_bytes())
        src[role] = Native.load(directory, f.attempt, role, pin)
    return Capture(f.attempt, f.time, src)


def pin_endpoints(cap, journal):
    members, permissions, groups = defaultdict(list), {}, defaultdict(list)
    for b in cap.bindings.values():
        members[b.session.connection, b.data_direction, b.track].append(b)
    for e in journal.rows:
        k = e.record.schedule.key
        if k.media != "picture":
            n, way = path(k)
            group = tuple(members[n, way, receiver.track(k)])
            permissions[k] = group, c.Ref("schedule", e.seq)
            groups[n, way].append((k, *permissions[k]))
    pins = {}
    for (n, way), ops in groups.items():
        role = f"v{n-1}" if way == "relay_to_viewer" else "relay"
        pins[n, way] = cap.endpoint(role, n, ops).digest()
    return permissions, pins


class Integrated(TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        cls.root = Path(tmp.name)
        fixtures(cls.root)

    def test_owners(self):
        self.assertEqual(set(CASES.values()), set(c.Arm))
        for name, arm in CASES.items():
            with self.subTest(name=name):
                cap = load(self.root, name)
                self.assertEqual(cap.issues, [])
                self.assertEqual(len(cap.sessions), 4)
                self.assertEqual(len(cap.bindings), 111 if arm == c.Arm.SUB else 135)
                for role, n in cap.links:
                    cap.writer_prefix(role, n)
                journals = cap.journals()
                t = Trace(cap.attempt, cap.time, ROLES, journals)
                wire = Wire(t, FRAMES[0], name if arm == c.Arm.SUB else None)
                check_order(t)
                self.assertTrue(wire.complete)
                self.assertEqual(len(wire.intervals), 8 if arm == c.Arm.SUB else 0)
                self.assertEqual(len(t[c.ReportSample]), 1260)
                self.assertEqual(len(t[c.ReportFailure]), 1257)
                self.assertEqual(len(t[c.ReportCommit]), 6)
                self.assertEqual(len(t[c.Validation]), 11)
                self.assertEqual(sum(e.record.action == "accept" for e in t[c.RangeDelta]), 11)
                planned = ledger(t, FRAMES)
                rx = Receiver(t, planned, wire.bindings, wire.sessions)
                self.assertEqual(len(rx.positive), 11)
                dec = Decisions(t, FRAMES, TRUTH, rx)
                Work(t, planned, wire, dec, rx, {})
                settlement(t, wire.sessions, planned, {}, wire.bindings)
                for viewer in range(3):
                    self.assertIsNotNone(dec.choices[viewer, 0][1])
                    if arm not in (c.Arm.RELAY, c.Arm.FRESH):
                        self.assertIsNotNone(dec.choices[viewer, 3][1])
                # The prefix intentionally lacks the suffix, W1 schedule,
                # disposal and a shaped 10 ms reverse link.
                allowed = {"schedule_missing", "decision_evidence", "final_directions"}
                if arm == c.Arm.SUB:
                    allowed.update(("control_delay", "missing_catalogue"))
                self.assertEqual({x.witness for x in t.checks}, allowed)
                self.assertEqual(sum(x.witness == "decision_evidence" for x in t.checks),
                                 1257 if arm in (c.Arm.RELAY, c.Arm.FRESH) else 1248)

    def test_raw_joins(self):
        from dataclasses import replace
        cap = load(self.root, "AbsoluteStart")
        rows = [e.record for stream in cap.rows.values() for e in stream]
        self.assertEqual(sum(isinstance(r, c.Control) and r.stage == "tombstone" for r in rows), 8)
        self.assertEqual(sum(isinstance(r, c.Control) and r.action == "done" and r.stage == "response"
                             and r.binding.session.connection == 1 and r.binding.request in (14, 16)
                             for r in rows), 2)
        self.assertEqual(sum(isinstance(r, c.WriterExposure) for r in rows), 11)
        self.assertEqual(sum(x["leases"] for x in cap.lifecycle.values()), 100)
        self.assertEqual(sum(x["opens"] for x in cap.lifecycle.values()), 11)
        self.assertEqual(sum(isinstance(r, c.Publication) for r in rows), 5)
        for role, kind, edit, reason in [
            ("relay", "handoff", dict(priority=-1), "handoff"),
            ("relay", "sub_permission", dict(attempt=0), "SUB poll job"),
            ("v0", "sub_fifo", dict(id=66), "FIFO proof"),
            ("relay", "sub_removal", dict(opens=999), "removal fence"),
            ("relay", "task_end", dict(id=100000), "role task join"),
            ("relay", "header", dict(body_start=9000), "raw payload"),
        ]:
            src = cap.sources[role]
            altered = tuple((seq, at, k, dict(x, **edit) if k == kind else x) for seq, at, k, x in src.rows)
            sources = dict(cap.sources, **{role: replace(src, rows=altered)})
            with self.assertRaisesRegex(ValueError, reason):
                Capture(cap.attempt, cap.time, sources)

    def test_omissions(self):
        from dataclasses import replace
        cap = load(self.root, "LargestObject")
        for role, kind, reason in [
            ("relay", "sub_task", "owner permits"), ("relay", "sub_permission", "permission inventory"),
            ("relay", "sub_join", "prerequisite inventory"), ("relay", "sub_charge", "reservation inventory"),
            ("relay", "handoff", "handoff inventory"), ("relay", "PersistentInstall", "persistent inventory"),
            ("v0", "sub_response", "response inventory"), ("v0", "sub_retire", "response inventory")]:
            src = cap.sources[role]
            rows = tuple(row for row in src.rows if row[2] != kind)
            self.assertLess(len(rows), len(src.rows))
            with self.assertRaisesRegex(ValueError, reason):
                Capture(cap.attempt, cap.time, dict(cap.sources, **{role: replace(src, rows=rows)}))

    def test_sub_integrity(self):
        from dataclasses import replace
        cap = load(self.root, "LargestObject")
        src = cap.sources["relay"]
        for kind, stage, reason in [
            ("sub_join", None, "SUB prerequisite|SUB activation"),
            ("sub_permission", None, "permission inventory"),
            ("sub_publication", "validated", "publication stages"),
            ("sub_offer", "offered", "offered inventory"),
            ("stopped", None, "observer roster"),
            ("lease", None, "subscription lease roster"),
            ("sub_task", "visual", "visual child roster")]:
            ids = {x["id"] for _, _, k, x in src.rows if k == "sub_task" and x.get("work") == "visual"}
            rows, live = [], 0
            for seq, at, k, x in src.rows:
                if k == kind:
                    if k == "sub_publication" and x["stage"] == stage:
                        x = dict(x, stage="complete")
                    if k in ("sub_permission", "sub_join"):
                        x = dict(x, order=dict(x["order"], at_us=x["order"]["at_us"]+1))
                    if k == "sub_task" and not x["connection"] and not x["uni"]:
                        if x["id"] in ids:
                            continue
                        live += 1 if x["action"] == "birth" else -1
                        x = dict(x, count=live)
                    if k in ("stopped", "lease") or k == "sub_offer" and x["state"] == stage:
                        continue
                rows.append((seq, at, k, x))
            with self.subTest(kind=kind), self.assertRaisesRegex(ValueError, reason):
                Capture(cap.attempt, cap.time, dict(cap.sources, relay=replace(src, rows=tuple(rows))))

    def test_production_prefix(self):
        from unittest.mock import patch
        from dataclasses import replace
        with TemporaryDirectory() as tmp, patch.dict(os.environ, I2_TEST_PRODUCTION="1"):
            fixtures(Path(tmp), reentry=True)
            for name in ("LargestObject", "AbsoluteStart"):
                cap = load(Path(tmp), name)
                self.assertEqual(cap.issues, [])
                # W8FIX2 physical_charges. integrated/tests.rs::all_arms
                # must finish all six cohorts before jumping its clock to D+1.
                # The SUB viewer has six visuals at 3..5, the two persistent
                # viewers have seven. Check each identity, not a pooled count.
                for viewer, later in enumerate((6, 7, 7)):
                    for index in range(6):
                        events = [e.record for e in cap.rows["relay"] if
                                  isinstance(e.record, (c.Admission, c.Charge))
                                  and e.record.work.logical.viewer == viewer
                                  and e.record.work.logical.index == index
                                  and e.at_us <= cap.time.drain_us]
                        admitted = [r.work for r in events if isinstance(r, c.Admission)]
                        acquired = [r.work for r in events if isinstance(r, c.Charge)
                                    and r.resource == "writer" and r.action == "acquire"]
                        with self.subTest(branch=name, viewer=viewer, picture=index):
                            self.assertEqual(len(admitted), 8 if index < 3 else later)
                            self.assertEqual(set(admitted), set(acquired), "undrained prefix cohort")
                source = cap.sources["v1"]
                fail = dict(source.seal, lost=1, first_loss=[len(source.rows)+1, 1, "v1", "queue"],
                            earliest_loss_us=cap.time.drain_us, status="failed")
                fail["attempted"] = dict(fail["attempted"], attestation=fail["attempted"]["attestation"]+1)
                broken = Capture(cap.attempt,cap.time,dict(cap.sources, v1=replace(source,seal=fail)))
                self.assertIsNone(broken.incomplete)
                schedule = api.schedule(cap.attempt, cap.time, ROWS, PHASE)
                from i2.entry import witnesses
                self.assertEqual(witnesses.endpoints(cap, schedule), pin_endpoints(cap, schedule))
                truth = dict.fromkeys(range(3), (7,14,7,14,7,14)+(7,)*414)
                inputs = Inputs(cap.attempt,cap.time,ROLES+("schedule",),FRAMES,truth,name)
                replay, table, rx = api.derive(broken, inputs, schedule, Projection.capture(inputs).sha256,
                    PHASE, endpoints=pin_endpoints(cap, schedule), meters=dict.fromkeys(broken.links),
                    sections=dict(sockets={},host=[]), certified_seconds=())
                self.assertNotIn("v1", replay.trace.seals)
                self.assertEqual(len(rx), 6)
                self.assertTrue(replay.wire.complete)
                self.assertEqual(len(table["score"]["objects"]), 13860)
                self.assertTrue({"recorder_loss","unsealed","control_delay"} <= {x.witness for x in replay.checks})
                self.assertEqual(sum(p.presence=="present" and p.key.viewer==0 for p in replay.proofs), 192)
                self.assertEqual(sum(e.record.work.logical.viewer == 0
                                     for e in replay.trace[c.Admission]), 42)
                changes = table["diagnostic"]["subscription"]["transitions"]
                self.assertEqual({(r["binding"].request, r["first_eligible"]) for r in changes
                                  if r["binding"].request >= 20 and r["action"] == "add"},
                                 {(20,4), (22,4), (24,5), (26,5)})
                self.assertEqual(len(replay.wire.intervals), 12)
                self.assertFalse({"authorized_admission", "delayed_admission", "physical_charges",
                                  "group_offer", "control_chain", "first_ready"} & {x.witness for x in replay.checks})

    def test_wire(self):
        from dataclasses import replace
        cap = load(self.root, "LargestObject")
        raw = next(x["hex"] for _, _, k, x in cap.links["v0", 1] if k == "control" and
                   x["request"] == 2 and x["name"] == "Subscribe")
        src = {}
        for role, source in cap.sources.items():
            rows = []
            for seq, at, kind, row in source.rows:
                for field in ("hex", "wire"):
                    if row.get(field) == raw:
                        row = dict(row, **{field: "00"*(len(raw)//2)})
                rows.append((seq, at, kind, row))
            src[role] = replace(source, rows=tuple(rows))
        with self.assertRaisesRegex(ValueError, "SUBSCRIBE wire options"):
            Capture(cap.attempt, cap.time, src)
        source = cap.sources["v0"]
        last = max(s for s, _, k, _ in cap.links["v0", 1] if k == "control_progress")
        rows = tuple((s, a, k, dict(x, accepted=x["accepted"]-1) if s == last else x)
                     for s, a, k, x in source.rows)
        partial = Capture(cap.attempt, cap.time, dict(cap.sources, v0=replace(source, rows=rows)))
        trace = Trace(cap.attempt, cap.time, ROLES, partial.journals())
        self.assertFalse(Wire(trace, FRAMES[0], "LargestObject").complete)
        self.assertIn("control_chain", {r.witness for r in trace.checks})

    def test_coverage(self):
        cap = load(self.root, "LargestObject")
        journal = api.schedule(cap.attempt, cap.time, ROWS, PHASE)
        self.assertEqual(len(journal.rows), 21000)
        ops, pins = pin_endpoints(cap, journal)
        result = api.receivers(cap, journal, ops, pins)
        self.assertEqual(len(result), 7)
        self.assertEqual(sum(len(rx.positive) for rx in result.values()), 11)
        self.assertTrue(all(not rx.errors for rx in result.values()))
        ep = cap.endpoint("relay", 1, ())
        self.assertIn("unsealed endpoint", cap.receiver("relay", 1, ep, "0"*64).errors)
        self.assertEqual(sum(isinstance(e.record, c.Coverage) for r in cap.rows.values() for e in r), 21)
        with self.assertRaises(ValueError):
            cap.meter("relay", 1, cap.time.t0_us, cap.time.drain_us, witnesses={}, balances={}, proxied=True)

    def test_analysis(self):
        cap = load(self.root, "Full")
        journal = api.schedule(cap.attempt, cap.time, ROWS, PHASE)
        inputs = Inputs(cap.attempt, cap.time, ROLES+("schedule",), FRAMES, TRUTH)
        with self.assertRaisesRegex(ValueError, "manifest projection"):
            api.analyze(cap, inputs, journal, "e"*64, PHASE)
        replay, table, rx = api.derive(cap, inputs, journal, Projection.capture(inputs).sha256, PHASE,
            endpoints=pin_endpoints(cap, journal), meters=dict.fromkeys(cap.links),
            sections=dict(sockets={}, host=[]), certified_seconds=())
        self.assertEqual(len(rx), 7)
        self.assertEqual(sum(x.witness == "capture" for x in replay.checks), len(cap.links)+1)
        self.assertEqual(len(replay.proofs), 59220)
        self.assertEqual(len(table["score"]["objects"]), 13860)
        self.assertEqual(sum(p.presence == "present" for p in replay.proofs), 33)
        self.assertFalse(any(p.presence == "unknown" for p in replay.proofs))
        self.assertIn("transport", {x.witness for x in replay.checks})
        self.assertFalse({"missing_accept", "missing_job", "schedule_missing"} & {x.witness for x in replay.checks})

    def test_reentry(self):
        # Negative control. Stopping at six pictures against a full ledger
        # and decoding direct loopback controls with no carrier lag must
        # remain detectable. Production.test_joined closes all three gaps.
        from collections import Counter
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            fixtures(root, reentry=True)
            for branch in ("LargestObject", "AbsoluteStart"):
                cap = load(root, branch)
                journal = api.schedule(cap.attempt, cap.time, ROWS, PHASE)
                truth = dict.fromkeys(range(3), (7, 14, 7, 14, 7, 14)+(7,)*414)
                inputs = Inputs(cap.attempt, cap.time, ROLES+("schedule",), FRAMES, truth, branch)
                replay, table, _ = api.derive(cap, inputs, journal, Projection.capture(inputs).sha256, PHASE,
                    endpoints=pin_endpoints(cap, journal), meters=dict.fromkeys(cap.links),
                    sections=dict(sockets={}, host=[]), certified_seconds=())
                self.assertTrue(replay.wire.complete)
                self.assertEqual(len(replay.work.rx.positive), 234)
                self.assertEqual(len(replay.wire.intervals), 12)
                self.assertEqual(Counter(r.witness for r in replay.checks)["control_delay"], 24)
                self.assertEqual(Counter(r.witness for r in replay.checks)["decision_evidence"], 1242)
                self.assertEqual(Counter(r.witness for r in replay.checks)["missing_catalogue"], 414)
                self.assertFalse({"group_offer", "first_ready", "reentry_work", "physical_charges",
                                  "fifo_binding", "control_chain"} & {r.witness for r in replay.checks})
                adds = table["diagnostic"]["subscription"]["transitions"]
                self.assertEqual({(r["binding"].request, r["first_eligible"]) for r in adds
                                  if r["binding"].request >= 20 and r["action"] == "add"},
                                 {(20, 4), (22, 4), (24, 5), (26, 5)})
                costs = [r for r in table["cost"]["scheduled"] if r["kind"] == "control"
                         and r["bucket"][-1] == "D" and r["target"] in (4, 5)]
                self.assertTrue({"ok", "done", "add", "remove"} <= {r["stage"] for r in costs})
                self.assertTrue(all(r["accepted_B"] == r["B"] > 0 for r in costs))

    def test_reader_links(self):
        from collections import defaultdict
        cap = load(self.root, "AbsoluteStart")
        for kind, edits, message in [
            ("lookup", dict(inc=90000), "reader lookup"),
            ("input_span", dict(read_at=0), "reader span"),
            ("rx_terminal", dict(cursor=0), "terminal cursor"),
            ("io_join", dict(work="missing"), "IO joins"),
            ("i2_monitor_end", dict(terminal=1), "monitor terminal"),
            ("setup", dict(limit=8193), "setup identity"),
            ("drained", dict(id=90000), "validator drain"),
            ("visible", dict(object=90000), "object visibility"),
        ]:
            grouped = defaultdict(list)
            for seq, at, tag, x in cap.links["v0", 1]:
                grouped[tag].append((seq, at, dict(x, **edits) if kind == tag else x))
            with self.assertRaisesRegex(ValueError, message):
                cap.check_readers("v0", 1, grouped)

    def test_native_corruption(self):
        from dataclasses import replace
        cap = load(self.root, "LargestObject")
        for role, tag, changes, reason in (
                ("relay", "sub_install", dict(requested=[999, 8]), "SUB installation"),
                ("relay", "sub_join", dict(latched=False), "latch inventory"),
                ("relay", "sub_task", dict(count=99999), "task count"),
                ("v0", "sub_fifo", dict(order=dict(at_us=99999999, seq=1)), "FIFO proof"),
                ("v0", "sub_fifo", dict(bytes=[0]*32), "FIFO proof")):
            src = cap.sources[role]
            altered = tuple((seq, at, kind, dict(x, **changes) if tag == kind else x)
                            for seq, at, kind, x in src.rows)
            self.assertNotEqual(altered, src.rows)
            with self.assertRaisesRegex(ValueError, reason, msg=tag):
                Capture(cap.attempt, cap.time, dict(cap.sources, **{role: replace(src, rows=altered)}))

    def test_retiring_monitor(self):
        from dataclasses import replace
        cap = load(self.root, "LargestObject")
        src = cap.sources["relay"]
        seq = next(i for i, _, kind, x in src.rows if kind == "sub_task" and x.get("work") == "monitor")
        rows = tuple((i, at, kind, dict(x, work="other") if i == seq else x)
                     for i, at, kind, x in src.rows)
        with self.assertRaisesRegex(ValueError, "background task roster"):
            Capture(cap.attempt, cap.time, dict(cap.sources, relay=replace(src, rows=rows)))

    def test_unpaired_response(self):
        from dataclasses import replace
        cap = load(self.root, "LargestObject")
        src = cap.sources["relay"]
        i, at, k, x = next(row for row in src.rows if row[2]=="control"
            and row[3]["stage"]=="enqueue" and row[3]["name"]=="SubscribeOk" and row[3]["connection"]==1)
        # An otherwise legal final response lost before dequeue. No peer
        # decode exists and all previous messages still have matching bytes.
        extra = (len(src.rows)+1, at, k, dict(x, name="RequestError"))
        cap = Capture(cap.attempt, cap.time, dict(cap.sources, relay=replace(src, rows=src.rows+(extra,))))
        self.assertIn(("relay", 1, "control_prefix"), cap.issues)
        t = Trace(cap.attempt, cap.time, ROLES, cap.journals())
        self.assertFalse(Wire(t, FRAMES[0], "LargestObject").complete)
        self.assertIn("control_chain", {r.witness for r in t.checks})
