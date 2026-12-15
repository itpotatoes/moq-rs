"""Offline review vectors. Neighbouring producers supply independently fixed records."""
from dataclasses import asdict
import shutil
from types import SimpleNamespace as NS
from unittest import TestCase
from unittest.mock import patch

from i1.common import digest, encode
from i1.launch import immutable
from i2 import plan, schema as c
from i2.entry import coverage, dependencies, ledger, readiness, records, review, timeline
from i2.tests.entry import support as s
from i2.validity import EntryFacts, scope


class Reconstruction(TestCase):
    def setUp(self):
        self.root = s.root()
        self.addCleanup(shutil.rmtree, self.root)
        self.path = self.root/s.RUN
        self.path.mkdir()
        self.ctx = plan.Context(s.LIFE, s.RUN, 10**8, self.path)
        self.d = timeline.deadlines(s.LIFE, self.ctx.launch_us)
        self.attempt = c.Attempt(s.LIFE, 1, s.RUN, "ab"*32)
        self.facts = EntryFacts("yes", reaped=True, possible_release=True)
        self.seal = "cd"*32
        self.auth = "ee"*32

    def test_primary(self):
        ctx, path = self.ctx, self.path
        prepared = plan.prepare(ctx, 1, "a"*64, "b"*64, [])
        attempt = prepared.attempt
        header = c.Header.for_attempt(attempt, records.ROLE)
        journal = records.seal(header, [])
        records.persist(path, records.ROLE, journal)
        immutable(path/records.FACTS, asdict(self.facts))
        (path/"archive").mkdir()
        for name, data in prepared.documents.items():
            (path/"archive"/name).write_bytes(data)
        binding = ledger.binding(ctx, 1)
        immutable(path/"w4.settled", dict(attempt=binding, head=self.seal, roles={}, inventory="d"*64))
        audit = NS(facts=self.facts, journal_intact=True)
        owner = NS(pending={}, failed=False, raw_inventory=lambda: [1], settlement={},
                   inventory=NS(hexdigest=lambda: "d"*64))
        with patch.object(records, "events", return_value=(header, [])), \
                patch.object(review.setup, "reconstruct", return_value=audit) as reconstruction, \
                patch.object(ledger, "recover", return_value=owner) as recover:
            try:
                result = review.primary(path, self.root, attempt, self.facts, journal.seal_sha256,
                                        self.auth, ctx.launch_us)
            except (ValueError, OSError, KeyError) as exc:
                self.fail("consistent review prefix refused: "+str(exc))
        self.assertEqual(result[:4], (ctx, self.d, audit, journal))
        self.assertEqual(result[4]["attempt"], binding)
        self.assertTrue(reconstruction.call_args.kwargs["complete"])
        self.assertEqual(recover.call_args.args, (ctx, 1, self.seal))

    def test_verify(self):
        ctx, path, attempt, d = self.ctx, self.path, self.attempt, self.d
        roles = set(plan.topology(s.LIFE))
        path.joinpath("archive").mkdir()
        immutable(path/"archive/master.json", dict(build_sha256="b"*64, preflight_sha256="a"*64, argv=[]))
        immutable(path/"archive/opportunities.json", dict(catalogue=[]))
        immutable(path/"release.json", dict(id=self.seal))
        identity = NS(stable_id="0"*64, preflight_sha256="a"*64, build_sha256="b"*64)
        record = dict(at=d.join, seal="f"*64)
        settled = dict(roles={r: record for r in roles})
        audit = NS(exits={r: (d.join, 0) for r in roles}, ends=dict.fromkeys(roles), issues=NS(rows=[]), hold=False)
        journal = records.seal(c.Header.for_attempt(attempt, records.ROLE), [])
        proof = c.Ref(records.ROLE, 1)
        seals = dict.fromkeys(roles | {"schedule", records.ROLE}, journal.seal)
        trace = NS(attempt=attempt, time=ctx.timeline, seals=seals, by_ref={proof:NS(record=None)}, external={})
        replay = NS(trace=trace, proofs=[], adds=[], exercises={}, checks=[review.check("service", "verified", [proof])])
        meter = (NS(disposal=proof, rows=[], readings=[]), None, dict(missing=[]), dict(status="settled"))
        peers = {("relay", 0): 47801}
        cap = NS(sources={r:NS(rows=[]) for r in roles}, links=peers, losses=[], incomplete=False, issues=[],
                 meters={("relay", 0):meter}, receiver_fence=lambda *_:NS(children_ok=True, clock_verified=True))
        cert = {name: {proof} for name in ("transport", "terminal", "generation", "safety")}
        graph = NS(edges={}, evaluate=lambda _: ({scope():"valid"}, set()))
        def bind(obj, name, value):
            return self.enterContext(patch.object(obj, name, return_value=value))
        bind(review, "primary", (ctx, d, audit, journal, settled, None))
        bind(readiness, "series_of", identity)
        bind(readiness.Ladder, "ledger", NS(inputs="c"*64))
        bind(review.freeze, "candidate", dict(commands=[]))
        bind(ledger, "native_inventory", record)
        loads = bind(review.Native, "load", NS())
        bind(review.witnesses, "RetainedCapture", cap)
        bind(review.witnesses, "sockets", ({}, peers, {}))
        bind(review, "observations", cert)
        origin = bind(coverage, "record", dict(kind="complete"))
        span = bind(coverage, "combine", coverage.Span((), d.duration, False))
        bind(plan, "workload", (None, {"masks":[]}))
        bind(review, "projection", "f"*64)
        bind(review.integration, "schedule", NS())
        bind(dependencies, "register", graph)
        normal = bind(review.witnesses, "meters", {})
        bind(review.witnesses, "endpoints", ({}, peers))
        bind(review.witnesses, "host", None)
        derive = bind(review.integration, "derive", (replay, {}, peers))
        cut = bind(dependencies, "final", ({}, {}))
        args = (path, self.root, attempt, self.facts, self.seal, self.auth,
                review.Sources(attempt, path, self.seal), None)
        try:
            result = review.verify(*args)
        except (ValueError, OSError, KeyError, TypeError, AttributeError) as exc:
            self.fail("complete retained review rejected: "+str(exc))
        self.assertEqual(loads.call_count, len(roles))
        self.assertEqual(origin.call_count, len(roles))
        self.assertEqual([args.args[6] for args in origin.call_args_list if args.args[1] == "relay"], [[0]])
        self.assertEqual(derive.call_args.args[1].terminal_us, {})
        self.assertIsNone(derive.call_args.args[1].branch)
        self.assertTrue(normal.call_args.args[-1])
        self.assertEqual(derive.call_args.kwargs["extra"], {records.ROLE: journal})
        self.assertEqual(result.checks, tuple(replay.checks))
        self.assertEqual(result.endpoints, {scope():"valid"})
        self.assertEqual(result.outcomes, ())
        self.assertTrue(cut.call_args.args[-1])
        cap.issues.append("unresolved")
        audit.issues.rows.append(("relay", 1, "fault", "loss"))
        incomplete = review.verify(*args)
        self.assertEqual([x.hook_id for x in incomplete.checks[-2:]], ["w8_fault", "w8_shutdown"])
        self.assertEqual(incomplete.deviations, tuple(audit.issues.rows))
        self.assertTrue(all(row["kind"] == "unknown" for row in span.call_args.args[2]))
        self.assertFalse(cut.call_args.args[-1])
        cap.issues.clear()
        audit.issues.rows[:] = [("relay", 1, "service", "terminal")]
        self.assertEqual(review.verify(*args).outcomes, ("slot",))
        audit.issues.rows.clear()
        with patch.object(review, "transport_outcome", return_value=True):
            transport = review.verify(*args)
            self.assertEqual(transport.outcomes, ("slot",))
            self.assertEqual(len(transport.checks), len(replay.checks)+1)
        origin.return_value = dict(role="relay", kind="terminal", covered_until_us=d.t0+1)
        span.return_value = coverage.Span((), 1, True)
        result = review.verify(*args)
        self.assertEqual(result.outcomes, ("slot",))
        self.assertEqual(result.terminal, c.Ref(review.ROLE, len(result.checks)))
        self.assertEqual(derive.call_args.args[1].terminal_us, {"relay": d.t0+1})
        self.assertFalse(normal.call_args.args[-1])

    def test_graph(self):
        key = c.OpportunityKey(s.LIFE.stable_id, 0, "tick", 0)
        target = scope()
        graph = dependencies.Graph({(key, "D"): target}, {}, {})
        point = NS(key=key, horizon="D", scope=target, presence="missing", shadow_only=False,
                   first_obstruction="selection")
        replay = NS(planned={key:True}, proofs=[point])
        try:
            self.assertEqual(graph.evaluate(replay), ({target:"absent"}, {target}))
            point.shadow_only = True
            point.first_obstruction = "wire_reachability"
            self.assertEqual(graph.evaluate(replay), ({target:"absent"}, set()))
        except ValueError as exc:
            self.fail("planned endpoint rejected: "+str(exc))
        replay.proofs *= 2
        with self.assertRaises(ValueError):
            graph.evaluate(replay)

    def test_retained(self):
        from i2.tests.entry.test_joined_review import Joined
        instance = Joined()
        instance.path = self.path
        instance.att = self.attempt
        instance.facts = self.facts
        instance.span = coverage.Span((), self.d.duration, False)
        (self.path/"archive").mkdir()
        (self.path/"archive"/"master.json").write_bytes(b"{}")
        try:
            _, disposition, _, _, pin = instance.assess((), {scope():"valid"})
            doc = review.retained(self.path, pin, self.attempt, digest(disposition.dumps()))
        except (OSError, ValueError, KeyError) as exc:
            self.fail("fresh review did not verify: "+str(exc))
        self.assertIn("archive/master.json", doc["retained"])
        self.assertEqual(doc["actual_media_us"], self.d.duration)
        self.assertEqual(doc["attempt"], self.attempt.as_dict())

    def test_service(self):
        def service(kind, **fields):
            from unittest.mock import Mock
            row = Mock(spec=kind)
            for name, value in fields.items():
                setattr(row, name, value)
            trace = NS(by_ref={"receipt":NS(record=row)}, spec=NS(pictures=30), time=NS(t0_us=0))
            return list(review.service_references(trace))
        for kind, fields in (
            (c.ReportFailure, {}),
            (c.ReportCommit, dict(index=0, order=NS(at_us=100001))),
            (c.Control, dict(action="error", stage="decode")),
            (c.Intent, dict(version=NS(basis="actual"), reason="missing")),
            (c.Join, dict(state="missed_J")),
            (c.DCut, dict(method="sequenced_deltas", outstanding_B=1, abandoned_B=0, distinct_unsent_retry_B=0)),
            (c.RangeDelta, dict(action="abandon")),
            (c.Poll, dict(result="reset")),
            (c.Datagram, dict(action="drop")),
        ):
            self.assertEqual(service(kind, **fields), ["receipt"])
        self.assertFalse(service(c.ReportCommit, index=0, order=NS(at_us=100000)))
        self.assertFalse(service(c.Intent, version=NS(basis="no_anchor"), reason="missing"))
        self.assertFalse(service(c.Control, action="error", stage="encode"))
        self.assertFalse(service(c.DCut, method="unknown", outstanding_B=1))
        self.assertFalse(service(c.DCut, method="sequenced_deltas", outstanding_B=0, abandoned_B=0, distinct_unsent_retry_B=0))
