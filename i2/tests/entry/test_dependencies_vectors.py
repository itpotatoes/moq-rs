"""Independent W8 evidence and scope vectors for the W5/W7 join."""
from collections import defaultdict
from dataclasses import replace
from types import SimpleNamespace as NS
import shutil
import unittest
from unittest.mock import Mock, patch

from i1.common import digest, encode
from i1.launch import immutable
from i2 import plan, schema as c
from i2.entry import dependencies, review, witnesses
from i2.replay.evidence import ref
from i2.tests.entry import support as s
from i2.tests.replay.support import Events, binding
from i2.validity import closure


class Dependencies(unittest.TestCase):
    def test_pairs(self):
        f = Events(c.Arm.L1)
        key = c.OpportunityKey(f.slot, 0, "tick", 270)
        other = replace(key, index=271)
        picture = replace(key, media="picture", index=90)
        def register(*keys):
            return dependencies.register(f.attempt.slot, f.time, NS(rows=[
                NS(record=NS(schedule=NS(key=k))) for k in keys]))
        try:
            graph = register(key, other, picture)
        except (KeyError, IndexError, ValueError) as exc:
            self.fail("valid comparison graph rejected: "+str(exc))
        self.assertEqual({k for k, _ in graph.objects}, {key, other})
        self.assertTrue((key, "D") in graph.objects)
        downstream = closure(graph.objects[key, "D"].dependents, graph.edges)
        for node in ("event.0.90.D.anchors", "panel.0.middle.D.pictures", "panel.minimum.middle.D.pictures",
                     "panel.aggregate.middle.D.down", "panel.slow.middle.D.ticks"):
            self.assertTrue(node in downstream, node)
        self.assertFalse(any(".warm." in n or ".O." in n for n in downstream))
        self.assertFalse(any(".pictures" in n or ".anchors" in n for n in
                             closure(graph.objects[other, "D"].dependents, graph.edges)))
        for prefix in ("pair.3.C.", "interaction.3.C-B.", "summary.C.", "summary.C-B."):
            names = {n.rsplit(".", 1)[-1] for n in downstream if n.startswith(prefix) and ".middle.D.pictures." in n}
            self.assertEqual(sorted(names), ["all", "maximum", "minimum", "slow", "v0"])
        self.assertFalse(any(n.startswith("interaction.3.B-A.") for n in downstream))
        self.assertTrue(all(set(v) for v in graph.edges.values()))
        with self.assertRaises(ValueError):
            register(key, key)

    def test_shared(self):
        f = Events("life")
        key = c.OpportunityKey(f.slot, None, "tick", 0)
        scheduled = NS(rows=[NS(record=NS(schedule=NS(key=key)))])
        try:
            graph = dependencies.register(f.attempt.slot, f.time, scheduled)
        except (ValueError, KeyError) as exc:
            self.fail("shared lifecycle event rejected: "+str(exc))
        nodes = closure(graph.objects[key, "D"].dependents, graph.edges)
        self.assertEqual(sorted(n for n in nodes if n.startswith("event.") and n.endswith("anchors")),
                         ["event.0.0.D.anchors", "event.1.0.D.anchors", "event.2.0.D.anchors"])
        self.assertTrue(any(n.startswith("panel.all.") for n in nodes))
        self.assertFalse(any(n.startswith("pair.") for n in nodes))

    def test_proof(self):
        f = Events()
        key = c.OpportunityKey(f.slot, 0, "report", 3)
        incarnation = binding(66, "view.v0")
        work = c.PhysicalKey(key, incarnation, 1, c.Location(0, 3))
        validation, completion, coverage = [c.Ref("v0", i) for i in (1, 2, 3)]
        receipt = c.ReceiptRef(work, 2, completion, 1000)
        records = {
            validation: NS(valid=True, receipt=receipt),
            completion: NS(complete_us=1000, raw=NS(stream=2, session=incarnation.session), location=work.location),
            coverage: NS(horizon="D", contiguous=True),
        }
        resolved = []
        def resolve(addr, kind):
            resolved.append((addr, kind))
            return NS(record=records[addr])
        trace = NS(resolve=resolve, seals={"v0":True})
        proof = Mock(spec=c.Proof, receipt=receipt, validation=validation, coverage=coverage, horizon="D")
        extra = Mock(spec=c.AddResult, first_any=receipt, first_useful=receipt,
                     useful_validation=validation, other_supplier=None)
        v = NS(trace=trace, sources={"v0":True}, additions=(proof, extra))
        try:
            review.validate_proofs(v)
        except (KeyError, ValueError, AttributeError) as exc:
            self.fail("resolved derivative refused: "+str(exc))
        self.assertEqual(resolved, [(coverage,c.Coverage), (validation,c.Validation), (completion,c.ReceiveComplete),
                                    (validation,c.Validation), (completion,c.ReceiveComplete), (completion,c.ReceiveComplete)])
        records[completion].complete_us += 1
        with self.assertRaises(ValueError):
            review.validate_proofs(v)

    def test_disposal(self):
        f = Events()
        cap = object.__new__(witnesses.RetainedCapture)
        role = "relay"
        addr, witness, native = c.Ref(role, 1), c.Ref("v0", 1), c.Ref(role, 2)
        from i2.tests.replay.support import SESSION
        row = c.Settlement(SESSION, "relay_to_viewer", (addr,), "a"*64, *([addr]*7), 0, 0, 0, 0, 0)
        item = c.Event(f.header, 1, 2, "W4", row)
        cap.rows = {role:[item]}
        cap.links = {(role,1):[]}
        cap.sources = {role:NS(seal=dict(through=5))}
        cap.native_ref = {addr:native}
        cap.cert = defaultdict(set)
        cap.witness_times = {witness:5}
        result = NS(disposal=NS(ref=native)), None, {}, dict(status="settled")
        with patch.object(witnesses.coverage, "terminal", return_value=(1, [])), \
                patch.object(witnesses.Capture, "meter", return_value=result) as meter:
            try:
                cap.meter(role, 1, witnesses=dict(socket=witness))
            except (ValueError, KeyError) as exc:
                self.fail("settlement at last witness rejected: "+str(exc))
            self.assertEqual(meter.call_args.kwargs["witnesses"], dict(socket=witness, irreversible_us=1))
            self.assertEqual(cap.rows[role][-1].at_us, 5)
            self.assertEqual(cap.cert["transport_disposal"], {addr})
            cap.witness_times[witness] = 6
            with self.assertRaises(ValueError):
                cap.meter(role, 1, witnesses=dict(socket=witness))

    def test_legs(self):
        root = s.root()
        self.addCleanup(shutil.rmtree, root)
        directory = root/s.RUN
        folder = directory/"proxy"
        folder.mkdir(parents=True)
        f = Events()
        ctx = plan.Context(f.attempt.slot, s.RUN, 1000, directory)
        files = {"capture": "a"*64}
        immutable(directory/"proxy.inventory", files)
        immutable(folder/"capture", dict(sockets=[[dict(at=10), [1, 0, 100]]]))
        data = encode(dict(binding=dict(protocol="a"*64)))
        totals = {(p,47805):(dict(at=20),dict(at=80),None) for p in (47800,47802)}
        refs = {(47800,47805):c.Ref("relay",1), (47802,47805):c.Ref("v0",1)}
        trace = NS(sent=[(19,0,1,100,0,18), (81,1,2,200,0,80)],
                   totals=[dict(input_B=100, input=1, send_B=100, send=1),
                           dict(input_B=200, input=1, send_B=200, send=1)])
        args = ctx, NS(attempt=f.attempt), data, NS(proxy_sha=digest(encode(files))), totals, refs
        with patch.object(witnesses, "verify_stage", return_value=NS(trace=trace)), \
                patch.object(witnesses.integration, "carrier_legs", return_value={}) as legs, \
                patch.object(witnesses.integration, "link") as link:
            try:
                witnesses.shaped(*args)
            except (ValueError, KeyError) as exc:
                self.fail("unambiguous carrier interval refused: "+str(exc))
            self.assertEqual((legs.call_count, link.call_count), (1,1))
            actual, cuts, pressure = legs.call_args.args
            self.assertFalse(pressure)
            self.assertEqual(actual[47805,47800][1]["sent"], (200,1))
            self.assertEqual(cuts[47805,47802]["pre_arm"], (1,100))
            self.assertEqual(cuts[47805,47800]["post_cut"], (1,200))
            self.assertEqual(cuts[47805,47802]["witness"], c.Ref("v0",1))
            self.assertEqual(link.call_args.kwargs["approved_sha256"], digest(data))
            for at in (20, 80):
                trace.sent = [(at, 0, 1, 100, 0, at-1)]
                with self.assertRaises(ValueError):
                    witnesses.shaped(*args)

    def test_endpoints(self):
        f = Events()
        key = c.OpportunityKey(f.slot, 0, "tick", 3)
        item = NS(header=f.header, seq=1, record=NS(schedule=NS(key=key)))
        picture = NS(header=f.header, seq=2, record=NS(schedule=NS(key=replace(key, media="picture"))))
        selected = []
        def endpoint(role, n, opportunities):
            selected.append((role, n, opportunities))
            return NS(digest=lambda:"e"*64)
        permissions, pins = witnesses.endpoints(NS(bindings={}, endpoint=endpoint), NS(rows=[item, picture]))
        self.assertEqual(permissions, {key:((),ref(item))})
        self.assertEqual(selected, [("v0",1,[(key,(),ref(item))])])
        self.assertEqual(pins, {(1,"relay_to_viewer"):"e"*64})

    def test_terminal(self):
        from i2.entry import records
        from i2.replay import Inputs, Frame, replay
        f = Events("life")
        roles = ("shared", "relay", "v0", "v1", "v2", records.ROLE)
        t = f.time.t0_us
        evidence = c.Ref(records.ROLE, 1)
        journals = {}
        for role in roles:
            h = c.Header.for_attempt(f.attempt, role)
            rows = []
            if role == records.ROLE:
                rows.append(c.Event(h, 1, t, "W8", c.Entry("observe", "terminal", 0, "f"*64, ())))
            journals[role] = records.seal(h, rows)
        inputs = Inputs(f.attempt, f.time, roles, (Frame({1:64, 2:64}, {0:2}),)*30,
                        {v:(7,)*30 for v in range(3)}, certified={"terminal":{evidence}},
                        terminal_us={role:t for role in roles[:-1]})
        try:
            result = replay(inputs, journals)
        except (ValueError, KeyError) as exc:
            self.fail("verified zero-span evidence refused: "+str(exc))
        self.assertEqual(len(result.planned), 690)
        self.assertEqual(result.trace.terminal_us, inputs.terminal_us)
        # The schedule still needs an independent generation attestation.
        # At t0 there is no producer prefix due and hence no second gap.
        self.assertEqual(sum(x.witness == "generation" for x in result.checks), 1)
        missing = [x.witness for x in result.checks if x.status not in ("verified", "NA")]
        for name in ("fifo_evidence", "decision_evidence", "missing_join"):
            self.assertFalse(name in missing, name)
        with self.assertRaises(ValueError):
            replay(replace(inputs, terminal_us={"relay": t+1000000}), journals)

    def test_auxiliary(self):
        from i2.capture.integrate import Capture
        cap = object.__new__(Capture)
        cap.dispatch = [("relay", i, 100+i, name, {"dispatch_seq":i})
                        for i, name in enumerate(("ScheduleClose", "AnchorCoverage"), 1)]
        with patch.object(cap, "put") as put:
            try:
                cap.decisions()
            except (AttributeError, KeyError, ValueError) as exc:
                self.fail("auxiliary dispatch witness refused: "+str(exc))
        self.assertEqual(put.call_count, 2)
        self.assertEqual([x.args[-2:] for x in put.call_args_list], [(1,"W4"), (2,"W4")])

    def test_attestation_digest(self):
        from i2.entry import records
        f = Events()
        row = c.Event(f.header, 1, 100, "W4", c.Sample("safety", 100, None, True, "c"*64, None))
        self.assertTrue(records.stamp("safety", s.RUN, [row]) ==
                        digest(encode(["safety", s.RUN, [digest(row.compact())]])), "unbound sample digest")

    def test_credit(self):
        for packets, size, mask in ((1,0,0), (0,32,0), (0,0,1), (0,0,2), (0,0,4)):
            log = NS(rows=[(0,0,5,0,0,0,mask,0)], readings=[NS(delta=[0]*11+[packets,size])])
            self.assertEqual(review.transport_outcome(log, {"missing":False}), mask != 4)
            self.assertFalse(review.transport_outcome(log, {"missing":True}))
