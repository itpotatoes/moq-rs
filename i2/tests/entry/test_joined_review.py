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
