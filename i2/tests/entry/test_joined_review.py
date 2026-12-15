"""B03/B04 offline controls. Only normalized Python events, no participant stand-ins."""
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from i1.common import digest, encode
from i2 import schema as c
from i2.entry import coverage, records, review
from i2.replay.evidence import observation_scope
from i2.tests.replay.support import attempt, SESSION
from i2.validity import Audit, Boundary, EntryFacts, FINAL, scope


class Joined(TestCase):
    def setUp(self):
        self.att = attempt()
        self.facts = EntryFacts("yes", reaped=True)
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)
        self.span = coverage.Span((), 14_000_000, False)

    def assess(self, checks, endpoints, **metadata):
        values = dict(checks=checks, additions=(), exercises={}, outcomes=(), span=self.span,
                      terminal=None, sources={}, registry={}, deviations=(), edges={}, boundaries={},
                      certified={}, **{})
        values.update(metadata)
        with patch.object(review, "verify", return_value=SimpleNamespace(**values)):
            return review.assess(self.path, self.path.parent, self.att, self.facts, "a"*64,
                                 "b"*64, None, endpoints)

    def test_retained(self):
        # The entire archive, role shards, launcher and proxy evidence remain
        # dependencies even when their enclosing seals still exist.
        for rel in ("archive/master.json", "v0/00000.i1", "proxy/proxy.0000", "launcher/00000.i1"):
            path = self.path/rel
            path.parent.mkdir()
            path.write_bytes(b"input")
        _, d, _, _, sha = self.assess((), {scope(): "valid"})
        for rel in ("archive/master.json", "v0/00000.i1", "proxy/proxy.0000", "launcher/00000.i1"):
            path = self.path/rel
            path.write_bytes(b"drift")
            with self.subTest(rel=rel), self.assertRaises(ValueError):
                review.retained(self.path, sha, self.att, digest(d.dumps()))
            path.write_bytes(b"input")

    def test_foreign_witness(self):
        # Every predicate names a real entry and the right digest, but the
        # alleged role witnesses are all the very same launch intent.
        h = c.Header.for_attempt(self.att, records.ROLE)
        first = c.Event(h, 1, 1, "W8", c.Entry("launch_intent", "launcher", 1, "a"*64, ()))
        rows = [first]
        for name in ("safety", *records.OBSERVATIONS):
            stamp = records.stamp(name, self.att.run, [first])
            rows.append(c.Event(h, len(rows)+1, 2, "W8", c.Entry(
                "observe", name, 0, stamp, (c.Ref(records.ROLE, 1),))))
        with self.assertRaises(ValueError):
            review.observations(records.seal(h, rows), True)

    def test_scope(self):
        key = c.OpportunityKey(self.att.slot.stable_id, 0, "tick", 3)
        source = observation_scope(key, "D", 100)
        other = observation_scope(replace(key, index=4), "D", 100)
        pair = scope(dependents=("paired",), shared=False)
        a = Audit()
        a.check("coverage", None, "unknown_endpoint", affected=source)
        edges = {source.dependents[0]: ("event",), "event": ("paired",)}
        recs, d, _, _, sha = self.assess(tuple(a.checks), {source:"unknown", other:"valid", pair:"NA"},
                                         edges=edges)
        self.assertEqual([x.verdict for x in recs.values()], ["UNKNOWN", "CLEAN", "UNKNOWN"])
        self.assertEqual(d.next_action, "advance")
        doc = review.retained(self.path, sha, self.att, digest(d.dumps()))
        self.assertEqual(doc["dependencies"]["edges"]["event"], ["paired"])

    def test_tail(self):
        a = Audit()
        ref = c.Ref("link.media", 1)
        a.check("link", False, "housekeeping", ref, affected=scope(start=101, boundary=ref))
        named = {n:c.Ref("w8.final", i) for i,n in enumerate(sorted(FINAL), 1)}
        _, d, _, _, sha = self.assess(tuple(a.checks), {scope():"valid"},
            boundaries={ref: Boundary(100, named)}, certified={(n,r):100 for n,r in named.items()})
        self.assertEqual((d.verdict, d.next_action), ("CLEAN", "advance"))
        doc = review.retained(self.path, sha, self.att, digest(d.dumps()))
        self.assertEqual(len(doc["dependencies"]["certified"]), 10)
        self.assertEqual(len(doc["dependencies"]["boundaries"]), 1)

    def test_ordinary_backlog(self):
        # The reconciled inclusive-D cut is a service outcome in §7.1.
        r = c.DCut(SESSION, "relay_to_viewer", "visual", 100, "sequenced_deltas", 4,
                   "a"*64, 100, 20, 80, 0, 0, ())
        ref = c.Ref("relay", 1)
        trace = SimpleNamespace(by_ref={ref: SimpleNamespace(record=r)})
        self.assertEqual(list(review.service_references(trace)), [ref])
        for row in (replace(r, accepted_B=100, outstanding_B=0),
                    replace(r, method="unknown", outstanding_B=None)):
            trace.by_ref[ref].record = row
            self.assertFalse(list(review.service_references(trace)))

    def test_archive(self):
        from i2 import order, plan
        from i2.tests.entry import support as s
        for slot, size in ((s.LIFE, 449145), (order.comparison()[0].slot, 6426698)):
            with self.subTest(fixture=slot.fixture):
                ctx = plan.Context(slot, s.RUN, 10**11, self.path/s.RUN)
                prepared = plan.prepare(ctx, 1, "a"*64, "b"*64, [])
                path = self.path/"opportunities.json"
                path.write_bytes(prepared.documents[path.name])
                self.assertEqual(path.stat().st_size, size)
                self.assertTrue(review.load(path)["catalogue"])

    def test_prepared(self):
        from i2 import plan
        from i2.tests.entry import support as s
        for slot in plan.order.MEDIA_READINESS:
            directory = self.path/slot.stable_id/s.RUN
            folder = directory/"archive"
            folder.mkdir(parents=True)
            ctx = plan.Context(slot, s.RUN, 1000, directory)
            def prepare(context, n):
                return plan.prepare(context, n, "a"*64, "b"*64, [])
            prepared = prepare(ctx, 1)
            for name, data in prepared.documents.items():
                (folder/name).write_bytes(data)
            h = c.Header.for_attempt(prepared.attempt, records.ROLE)
            journal = records.seal(h, [])
            records.persist(directory, records.ROLE, journal)
            args = (directory, slot, 1, s.RUN, journal.seal_sha256, prepare)
            source, endpoints = review.sources(*args)
            self.assertEqual(source.attempt, prepared.attempt)
            self.assertIsNone(endpoints)
            with self.assertRaises(ValueError):
                review.sources(*args[:4], "0"*64, prepare)
            (folder/"truth.json").write_bytes(b"{}\n")
            with self.assertRaises(ValueError):
                review.sources(*args)

    def test_suppressed(self):
        from i2.validity import reduce_attempt
        key = c.OpportunityKey(self.att.slot.stable_id, 0, "visual", 3, 1)
        target = observation_scope(key, "D", 100)
        row = reduce_attempt(self.att, self.facts, {}, {target:"absent"}, suppressed={target})[target]
        self.assertEqual((row.verdict, row.l1), ("CLEAN", "absent"))

    def test_missing_boundary(self):
        a = Audit()
        ref = c.Ref("link.media", 1)
        a.check("link", False, "housekeeping", ref, affected=scope(start=101, through=200, boundary=ref))
        _, d, _, _, _ = self.assess(tuple(a.checks), {scope():"valid"})
        self.assertEqual((d.verdict, d.next_action), ("FAULT", "stop"))

    def test_panel(self):
        from i2.analysis.pairs import Measure, reduce_metrics
        from i2.entry.dependencies import register
        from i2.tests.replay.support import Events
        from i2.validity import closure
        e = Events()
        key = c.OpportunityKey(e.slot, 0, "tick", 3)
        other = replace(key, index=4)
        scheduled = SimpleNamespace(rows=[SimpleNamespace(record=SimpleNamespace(
            schedule=SimpleNamespace(key=k))) for k in [key, other]])
        graph = register(self.att.slot, e.time, scheduled)
        target = graph.objects[key, "D"]
        affected = closure(target.dependents, graph.edges)
        self.assertTrue(any(name.startswith("summary.") for name in affected))
        self.assertNotIn("panel.0.all.D.pictures", closure(graph.objects[other, "D"].dependents, graph.edges))
        a = Audit()
        a.check("coverage", None, "unknown_endpoint", affected=target)
        checks = {c.Ref(review.ROLE, 1): a.checks[0]}
        for window, h, verdict in (("warm","D","UNKNOWN"), ("post_warm","D","CLEAN"), ("warm","O","CLEAN")):
            m = Measure("pictures.sync_rate","share",window,h)
            ds = reduce_metrics(self.att, e.time, m, self.facts, checks, ["valid"]*3, edges=graph.edges)
            self.assertEqual([d.disposition.verdict for d in ds], [verdict, "CLEAN", "CLEAN"])

    def test_unresolved_proof(self):
        key = c.OpportunityKey(self.att.slot.stable_id, 0, "tick", 3)
        state = observation_scope(key, "D", 100)
        p = c.Proof(key, "D", "missing", None, None, c.Ref("v0", 1), state, None, False, (), "transport")
        with self.assertRaises(ValueError):
            self.assess((), {state:"absent"}, additions=(p,))

    def test_ordinary_refusal(self):
        from i2.tests.replay.support import binding, control
        row = control(binding(), None, "error", "decode", c.Order(100,1,"viewer"))
        ref = c.Ref("v0", 1)
        trace = SimpleNamespace(by_ref={ref: SimpleNamespace(record=row)})
        self.assertEqual(list(review.service_references(trace)), [ref])

    def test_cut_requires_fences(self):
        from i2.entry.dependencies import final
        from i2.tests.replay.support import binding, control, Events, HASH
        f = Events()
        d = f.time.drain_us
        key = c.OpportunityKey(f.slot, 0, "report", 59)
        b = binding(66, "view.v0")
        w = c.PhysicalKey(key, b, 1, c.Location(0, 59))
        f.emit(control(b, None, "add", "decode", c.Order(d-20,1,"viewer")))
        f.emit(c.RangeDelta(w,c.Order(d-10,1,"transport"),None,0,32,"offer",None))
        f.emit(c.Poll(w,"Application",2,c.Order(d-3,2,"viewer"),d+1,
                      0,32,32,"progress",True,0),d+1)
        cut = f.emit(c.DCut(SESSION,b.data_direction,"report",d,"sequenced_deltas",1,
                            HASH,32,0,32,0,0,()),d)
        raw = c.RawStream(SESSION,b.data_direction,2)
        read = f.emit(c.RawIO(raw,1,"payload",0,32,b,"ok"),d+3)
        done = f.emit(c.ReceiveComplete(raw,w.location,read,d+3,32),d+3)
        f.emit(c.Validation(c.ReceiptRef(w,2,done,d+3),True,"ok",d+4),d+4)
        f.emit(c.Coverage(SESSION,"relay","D",d-20,d,1,1,HASH,HASH,HASH,None,None,True,True,False),d+5)
        fences = [f.emit(c.Sample("resource",d+6,1,True,HASH,cut),d+6) for _ in range(7)]
        f.emit(c.Settlement(SESSION,b.data_direction,(cut,),HASH,*fences,0,0,0,0,0),d+7)
        trace = f.trace()
        def event(role, seq, at, producer, row):
            header = c.Header.for_attempt(f.attempt, role)
            return c.Event(header, seq, at, producer, row)
        timer = c.Ref("link.media",1)
        rows = [event(records.ROLE,1,d+8,"W8",c.Entry("reap","guard",0,None,())),
                event(records.ROLE,2,d+9,"W8",c.Entry("observe","isolation",0,HASH,(cut,))),
                event(timer.role,1,d+10,"W6",c.Timer(c.Profile.STEP,"media","down","housekeeping",
                                                       "active",d+10,d+10,None,0,1))]
        for e in rows:
            trace.by_ref[c.Ref(e.header.role,e.seq)] = e
            trace.seals[e.header.role] = records.seal(e.header, [x for x in rows if x.header == e.header]).seal
        a = Audit()
        a.check("link",False,"housekeeping",timer,affected=scope(start=d+10,boundary=timer))
        try:
            boundaries, certified = final(trace, a.checks, True)
        except ValueError as exc:
            self.fail("complete terminal fences were refused: "+str(exc))
        self.assertTrue(timer in boundaries, "missing verified time boundary")
        self.assertTrue(boundaries[timer].closed(d+10, certified))
        self.assertFalse(boundaries[timer].closed(d+9, certified))
        self.assertEqual(boundaries[timer].proofs["terminal"], fences[1])
        a.check("coverage", None, "unknown_endpoint")
        self.assertEqual(final(trace, a.checks, True), ({},{}))
        a.checks.pop()
        del trace.by_ref[fences[1]]
        self.assertEqual(final(trace, a.checks, True), ({},{}))

    def test_early_meter(self):
        # Link::i2_accept_stop and connection_end, as in canonical/terminal.row.
        from i2.entry.witnesses import RetainedCapture, Capture
        pair = dict(connection=0, session=11, peer=47801)
        stop = (2,25000000,"i2_accept_stop",dict(**pair,actual=25000000,cause="closed",closed_observed=True))
        close = (3,25000001,"connection_end",dict(**pair,closed=True,terminal=25000001))
        class ReachedMeter(Exception):
            pass
        for rows, expected in (((stop,close),25000000), ((stop,),None)):
            cap = object.__new__(RetainedCapture)
            cap.links = {("relay",0):rows}
            with patch.object(Capture, "meter", side_effect=ReachedMeter) as meter, self.assertRaises(ReachedMeter):
                cap.meter("relay",0,witnesses={"terminal_fence":c.Ref("relay",1)})
            self.assertEqual(meter.call_args.kwargs["witnesses"].get("irreversible_us"),expected)

    def test_record_gap(self):
        from i1.launch import load
        evidence = review.Sources(self.att, self.path, "a"*64)
        args = self.path, self.path.parent, self.att, self.facts, "a"*64, "b"*64, evidence, None
        with self.assertRaises((OSError, ValueError)):
            review.assess(*args)
        self.assertTrue((self.path/"w8.review.gap").is_file())
        gap = load(self.path/"w8.review.gap")
        self.assertEqual((gap["attempt"], gap["entry"]), (self.att.as_dict(), "a"*64))
        self.assertIn("w8.entry.seal", gap["reason"])
        self.assertFalse((self.path/review.FILE).exists())

    def test_ordinary_late_report(self):
        # W5 Decisions.delays uses g(j+3), including ties, and excludes the tail.
        from i1.common import g
        at = 10**11
        addr = c.Ref("relay", 4)
        trace = SimpleNamespace(time=SimpleNamespace(t0_us=at), spec=SimpleNamespace(pictures=420))
        for index, slip, late in ((416, 0, False), (416, 1, True), (417, 1, False)):
            order = c.Order(at+g(index+3)+slip, 1, "relay")
            row = c.ReportCommit(0, index, 7, c.Ref("v0",1), c.Ref("relay",2), c.Ref("relay",3), order, None)
            trace.by_ref = {addr: SimpleNamespace(record=row)}
            self.assertEqual(list(review.service_references(trace)), [addr] if late else [])

    def test_ordinary_loss(self):
        # MeterLog.commit decoded 16-counter deltas from wiring/meter.rs::emit_sample.
        for packets, size, credit, missing, expected in (
                (1, 1280, 0, False, True), (0, 0, 1, False, True), (0, 0, 2, False, True),
                (0, 0, 0, False, False), (1, 1280, 0, True, False)):
            delta = [0]*16
            delta[11:13] = packets, size
            if credit:
                delta[credit-1] = delta[6] = 1
            rows = [(1,1,5,0,0,0,credit,65536)] if credit else []
            meter = SimpleNamespace(rows=rows, readings=[SimpleNamespace(delta=delta)])
            self.assertEqual(review.transport_outcome(meter, {"missing":{1} if missing else set()}), expected)

    def test_paired_viewers(self):
        from i2.entry.dependencies import register
        from i2.tests.replay.support import Events
        from i2.validity import closure
        event = Events(c.Arm.L1)
        for viewer in range(3):
            key = c.OpportunityKey(event.slot, viewer, "tick", 3*90)
            scheduled = SimpleNamespace(rows=[SimpleNamespace(record=SimpleNamespace(
                schedule=SimpleNamespace(key=key)))])
            graph = register(event.attempt.slot, event.time, scheduled)
            downstream = closure(graph.objects[key, "D"].dependents, graph.edges)
            for prefix in ("pair.3.C.", "interaction.3.C-B.", "summary.C.", "summary.C-B."):
                groups = {item.rsplit(".",1)[-1] for item in downstream
                          if item.startswith(prefix) and ".middle.D.pictures." in item}
                self.assertEqual(groups, {"all", "minimum", "maximum", f"v{viewer}",
                                          "slow" if viewer == 0 else "fast"})
