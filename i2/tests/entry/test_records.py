"""Normalized W8 records and the W5 comparison callback (blockers 5 and 9).

One real inert attempt supplies primary evidence; W5's own Trace and replay
and W7's bound replay read the derivative journal. Temporary roots only.
"""
from dataclasses import replace
import shutil
import unittest
from unittest import mock

from i1.common import digest, encode
from i2 import cursor, plan, schema as c
from i2.analysis.adapter import Projection, replay_bound
from i2.entry import live, progression, records
from i2.replay import Frame, Inputs, Trace, replay
from i2.tests.entry import support as s
from i2.tests.replay.support import Events
from i2.validity import EntryFacts, scope

ROLE = records.ROLE


class Attempted(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.series = s.root()
        directory = cls.series/"attempts"/s.RUN
        directory.parent.mkdir()
        cls.att, cls.d, cls.audit, cls.end = live.attempt(
            directory, s.LIFE, 1, s.RUN, prepare=s.synthetic({}, cls.series), command=s.command,
            series_root=cls.series, ports=(), **s.measured(cls.series))
        cls.dir = directory
        cls.time = plan.Context(s.LIFE, s.RUN, cls.d.B, directory).timeline

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.series)

    def journal(self):
        target = s.root()
        self.addCleanup(shutil.rmtree, target)
        copy = target/s.RUN
        shutil.copytree(self.dir, copy)
        return records.write(self.att, copy, self.series), copy

    def test_entry_events(self):
        self.assertTrue(self.end["clean"])
        journal, copy = self.journal()
        self.assertEqual(records.read(self.att, copy), journal)
        self.assertRaises(records.ExportGap, records.write, self.att, copy, self.series)
        rows = [e.record for e in journal.rows]
        actions = [r.action for r in rows if isinstance(r, c.Entry)]
        roles = {"relay", "shared", "v0", "v1", "v2"}
        self.assertEqual(actions.count("spawn"), 5)
        self.assertEqual({r.participant for r in rows if isinstance(r, c.Entry) and r.action == "spawn"}, roles)
        self.assertEqual(actions[0], "launch_intent")
        self.assertEqual(actions.count("publish"), 1)
        release = records.load(copy/"release.json")["id"]
        self.assertEqual({r.permission_sha256 for r in rows if isinstance(r, c.Entry) and r.action == "observe"
                          and r.participant in roles}, {release})
        self.assertIn("reap", actions)
        self.assertNotIn("withhold", actions)
        (exposure,) = [r for r in rows if isinstance(r, c.Exposure)]
        self.assertEqual((exposure.production, exposure.possible_release, exposure.i1_live, exposure.interference),
                         ("yes", True, "unknown", "unknown"))
        self.assertEqual(exposure.input_sha256, self.att.manifest_sha256)
        safety = [r for r in rows if isinstance(r, c.Entry) and r.participant == "safety"]
        samples = [e for e in journal.rows if isinstance(e.record, c.Sample)]
        self.assertTrue(samples and all(e.record.valid for e in samples))
        self.assertEqual([e.record.scheduled_us for e in samples],
                         [self.d.B+100_000*i for i in range(len(samples))])
        self.assertTrue(samples[-1].record.scheduled_us+100_000 >= self.end["end"])
        self.assertEqual(len(safety), -(-len(samples)//records.ATTEST))
        from i2.entry import review
        certified = review.observations(journal, False)
        self.assertEqual(set(certified), {"safety", *records.OBSERVATIONS} - {"link"})
        self.assertEqual(len(certified["safety"]), len(safety))
        self.assertEqual([r for a in safety for r in a.evidence], [c.Ref(ROLE, e.seq) for e in samples])
        self.assertEqual(safety[0].permission_sha256, records.stamp("safety", self.att.run, samples[:records.ATTEST]))
        self.assertTrue(all(len(e.journal_row()) <= 2048 for e in journal.rows))

    def test_no_attestation_without_guard_proof(self):
        target = s.root()
        self.addCleanup(shutil.rmtree, target)
        copy = target/s.RUN
        shutil.copytree(self.dir, copy)
        (copy/"guard.end").chmod(0o600)
        doc = records.load(copy/"guard.end")
        (copy/"guard.end").write_bytes(encode(dict(doc, clean=False)))
        journal = records.write(self.att, copy, self.series)
        self.assertFalse(any(isinstance(e.record, c.Entry) and e.record.participant == "safety" for e in journal.rows), "attested")

    def inputs(self, certified):
        frames = (Frame({1: 64, 2: 64}, {0: 2}),)*30
        return Inputs(self.att, self.time, (ROLE,), frames, {v: (7,)*30 for v in range(3)}, certified=certified)

    def test_w5_and_w7_accept(self):
        journal, _ = self.journal()
        t = Trace(self.att, self.time, (ROLE,), {ROLE: journal})
        self.assertEqual(t.checks, [])
        self.assertIn(ROLE, t.seals)
        self.assertEqual(len(t[c.Entry]) + len(t[c.Exposure]) + len(t[c.Sample]), len(journal.rows))
        attestations = [e for e in journal.rows if isinstance(e.record, c.Entry) and e.record.participant == "safety"]
        attestation = attestations[-1]
        refs = {c.Ref(ROLE, e.seq) for e in attestations}
        bare = replay(self.inputs({}), {ROLE: journal})
        proved = replay(self.inputs({"safety": refs}), {ROLE: journal})
        unproved = {(x.hook_id, x.witness) for x in bare.checks}
        self.assertIn(("w5_safety", "safety"), unproved)
        self.assertNotIn(("w5_safety", "safety"), {(x.hook_id, x.witness) for x in proved.checks})
        self.assertFalse([x for x in proved.checks if x.hook_id in ("w5_identity", "w5_journal")])
        # A forged stamp or a foreign producer is not an attestation.
        forged = replace(journal, rows=tuple(replace(e, record=replace(e.record, permission_sha256="0"*64))
                                             if e is attestation else e for e in journal.rows))
        forged = records.seal(c.Header.for_attempt(self.att, ROLE), forged.rows)
        self.assertIn(("w5_safety", "safety"),
                      {(x.hook_id, x.witness) for x in replay(self.inputs({"safety": refs}), {ROLE: forged}).checks})
        # W7 reads the same journal through its bound replay.
        inputs = self.inputs({"safety": refs})
        bound = replay_bound(inputs, {ROLE: journal}, projection_sha256=Projection.capture(inputs).sha256)
        self.assertEqual({(x.hook_id, x.witness) for x in bound.checks},
                         {(x.hook_id, x.witness) for x in proved.checks})


class Comparison(unittest.TestCase):
    """For an entered attempt the callback calls W5 Replay.recommend with the W8 facts."""
    def setUp(self):
        f = Events(c.Arm.FULL)
        self.att = f.attempt
        inputs = Inputs(f.attempt, f.time, ("fixture",), (Frame({1: 64, 2: 64}, {0: 1}),)*420,
                        {v: (7,)*420 for v in range(3)})
        self.out = replay(inputs, {})

    def test_recommend(self):
        facts = EntryFacts("yes", reaped=True)
        endpoints = {scope(): "unknown"}
        with mock.patch.object(self.out, "recommend", wraps=self.out.recommend) as spy:
            recs, overall = progression.comparison(self.att, self.out, facts, endpoints)
        spy.assert_called_once_with(facts, endpoints, role=progression.REVIEW)
        self.assertIs(spy.call_args.args[0], facts)
        self.assertEqual(recs, self.out.recommend(facts, endpoints, role=progression.REVIEW))
        self.assertEqual(overall.scope, cursor.WHOLE_SLOT)
        self.assertEqual((overall.next_action, overall.permitted), ("stop", False))
        self.assertEqual(overall.entry, "yes")

    def test_entered_only(self):
        for facts in (EntryFacts("no", withheld=True), EntryFacts("no")):
            with self.subTest(facts), self.assertRaises(ValueError):
                progression.comparison(self.att, self.out, facts, {scope(): "unknown"})
        other = replace(self.att, run="0"*15+"1")
        with self.assertRaisesRegex(ValueError, "replayed attempt"):
            progression.comparison(other, self.out, EntryFacts("yes"), {scope(): "unknown"})


class Synthetic(unittest.TestCase):
    """LD F14-F16 on synthetic primary evidence: in-memory clock, no participant."""
    B = 10**9

    def make(self, manifest=None, bins=(0, 1, 2), unsafe=None):
        from i1.records import Recorder
        tmp = s.root()
        self.addCleanup(shutil.rmtree, tmp)
        att = c.Attempt(s.LIFE, 1, s.RUN, "a"*64)
        path = tmp/s.RUN
        path.mkdir()
        log = Recorder(path/"launcher", s.RUN, "launcher")
        log.put(self.B, "begin", "launcher", B=self.B, t0=self.B+20_000_000, manifest=manifest or att.manifest_sha256,
                slot=s.LIFE.stable_id, number=1)
        log.put(self.B+1, "spawn", "launcher", role="v0", pid=11, start=1, argv="0"*64)
        log.close(self.B+250_000, {})
        (path/"guard.end").write_bytes(encode(dict(B=self.B, end=self.B+250_000, reaped=[], clean=True, sampler=True,
                                                   stop=None, reason="exit", status=0)))
        lines = []
        for n in bins:
            due = self.B+n*100_000
            row = dict(actual_us=due, skipped=0, slip_us=0, end_us=due+7, first_missing_us=None, loss=n == unsafe,
                       processes={"guard": dict(pid=1, start=1, threads=1, cpu_us=1, peak_B=16, rss_B=16)},
                       roster={"guard": [1, 1]}, output_B=0, free_B=10**12, available_B=10**10, load_milli=0,
                       tasks=1, task_peak=1, queue_peak_B=0)
            lines.append(encode([c.Sample("safety", due, None, True, digest(encode(row)), None).as_dict(), row]))
        (path/"guard.samples").write_bytes(b"".join(lines))
        return att, tmp, path

    def attested(self, journal):
        return [e for e in journal.rows if isinstance(e.record, c.Entry) and e.record.participant == "safety"]

    def exposure(self, journal):
        (x,) = [e.record for e in journal.rows if isinstance(e.record, c.Exposure)]
        return x

    def test_truncated_series_not_attested(self):
        att, tmp, path = self.make()
        self.assertEqual(len(self.attested(records.write(att, path, tmp))), 1)
        att, tmp, path = self.make(bins=(0,))
        self.assertEqual(self.attested(records.write(att, path, tmp)), [], "a truncated safety series was attested")

    def test_recomputed_validity(self):
        att, tmp, path = self.make(unsafe=1)
        self.assertEqual(self.attested(records.write(att, path, tmp)), [], "an unsafe row claiming validity was attested")

    def test_foreign_launch_intent(self):
        att, tmp, path = self.make(manifest="b"*64)
        with self.assertRaises(ValueError, msg="records certified another start"):
            records.write(att, path, tmp)

    def test_foreign_authorization(self):
        """Lifecycle A try 1 with row 3's try-2 authorization (another try)."""
        from i2.entry import authority
        att, tmp, path = self.make()
        a = authority.Authorization("readiness_row", "aa"*32, "row-3", 2, "ee"*32, "bb"*32, "student", 0, 2**63)
        sha = authority.record(tmp, a)
        authority.consume(tmp, sha, action=a.action, target=a.target, attempt=2, series_id="aa"*32,
                          inputs_sha256="ee"*32)
        with self.assertRaises(ValueError, msg="records certified another try's authorization"):
            records.write(att, path, tmp, authorization=sha)

    def test_foreign_row_authorization(self):
        """Lifecycle A try 1 with row 4's try-1 authorization (another slot)."""
        from i2.entry import authority
        att, tmp, path = self.make()
        a = authority.Authorization("readiness_row", "aa"*32, "row-4", 1, "ee"*32, "bb"*32, "student", 0, 2**63)
        sha = authority.record(tmp, a)
        authority.consume(tmp, sha, action=a.action, target=a.target, attempt=1, series_id="aa"*32,
                          inputs_sha256="ee"*32)
        with self.assertRaises(ValueError, msg="records certified another slot's authorization"):
            records.write(att, path, tmp, authorization=sha)

    def test_wrong_close(self):
        att, tmp, path = self.make()
        (path/"v0.closed").write_bytes(encode(dict(at=self.B+2, run="9"*16, role="v1", generated=4, released=True)))
        journal = records.write(att, path, tmp)
        self.assertNotEqual(self.exposure(journal).production, "no", "a foreign seal proved zero production")
        self.assertFalse([e for e in journal.rows if isinstance(e.record, c.Entry)
                          and e.record.action == "zero_production"])

    def test_prior_end(self):
        att, tmp, path = self.make()
        (path/"release.json").write_bytes(encode(dict(id="7"*64)))
        (path/"v0.end").write_bytes(encode(dict(run=s.RUN, role="v0", released=True, generated=10)))
        journal = records.write(att, path, tmp)
        self.assertNotEqual(self.exposure(journal).production, "yes", "unproved production certified")

    def test_foreign_end(self):
        from i2.entry.release import VERSION
        att, tmp, path = self.make()
        body = dict(run=s.RUN, t0=self.B+20_000_000, manifest=att.manifest_sha256, version=VERSION, ready={},
                    at=self.B+18_500_000, quota={})
        (path/"release.json").write_bytes(encode(dict(body, id=digest(encode(body)))))
        (path/"v0.end").write_bytes(encode(dict(run="9"*16, role="v1", released=True, generated=10)))
        journal = records.write(att, path, tmp)
        self.assertNotEqual(self.exposure(journal).production, "yes", "a foreign end record certified production")

    def test_failed_export_keeps_entry(self):
        att, tmp, path = self.make(manifest="b"*64)
        facts = EntryFacts("yes", reaped=True)
        with self.assertRaises(Exception) as caught:
            records.write(att, path, tmp, facts=facts)
        self.assertEqual(getattr(caught.exception, "entry", None), "yes", "a failed export erased the entry fact")
        self.assertTrue((path/records.FACTS).is_file(), "the entry fact was not made durable before the export")
        self.assertEqual(records.load(path/records.FACTS)["entry"], "yes")

    def test_seal_digest(self):
        att, tmp, path = self.make()
        journal = records.write(att, path, tmp)
        self.assertEqual(records.read(att, path, journal.seal_sha256), journal)
        self.assertRaisesRegex(ValueError, "derivative seal digest", records.read, att, path, "0"*64)


if __name__ == "__main__":
    unittest.main()
