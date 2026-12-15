"""Release interlock under a fake clock: generations, veto, window, both orders."""
import os
from pathlib import Path
import shutil
import unittest

from i1.checker import Issues
from i1.common import digest, encode
from i1.launch import load
from i1.records import Recorder
from i2 import plan
from unittest import mock

from i1.launch import immutable
from i2.entry import authority, release, setup, timeline
from i2.entry.release import GRANT, Interlock, keys, sessions
from i2.tests.entry.support import Clock, FULL, LIFE, PRESSURE, RUN, SUB, root

B = 1_000_000_000
MANIFEST = "ab"*32


class Base(unittest.TestCase):
    slot = LIFE

    def setUp(self):
        self.series = root()
        self.addCleanup(shutil.rmtree, self.series)
        self.dir = self.series/"attempts"/RUN
        self.dir.mkdir(parents=True)
        self.clock = Clock(B)
        ctx = plan.Context(self.slot, RUN, B, self.dir)
        self.d = timeline.deadlines(self.slot, B)
        self.lock = Interlock(ctx, MANIFEST, self.d, self.series, self.clock)
        self.log = Recorder(self.dir/"launcher", RUN, "launcher")
        self.addCleanup(self.close)

    def close(self):
        if not self.log.closing:
            self.log.close(self.clock(), {})

    def ready_all(self, at=None):
        self.clock.t = at or self.d.ready
        for role in self.lock.roles:
            g = {k: i+1 for i, k in enumerate(keys(self.slot, role))}
            self.lock.ready(role, g, [GRANT]*sessions(self.slot, role))
        return self.lock.references()

    def commit(self, at=None, alive=lambda role: True):
        refs = self.ready_all()
        self.clock.t = at or self.d.publish_from
        return self.lock.commit(refs, alive, self.log, lambda: dict(quota=1))


class Offsets(unittest.TestCase):
    def test_offset_cross_check(self):
        with mock.patch.dict(timeline.TABLE, lifecycle=(1_450_000, 1_700_000, 4_000_000, 6_000_000,
                                                        8_000_000, 10_000_000, 12_000_001)):
            with self.assertRaisesRegex(ValueError, "offset table"):
                timeline.deadlines(LIFE, B)
        with mock.patch.object(timeline, "OBSERVE_US", 19_750_001):
            with self.assertRaisesRegex(ValueError, "release offsets"):
                timeline.deadlines(LIFE, B)

    def test_offsets(self):
        for slot, rel in ((LIFE, timeline.TABLE["lifecycle"]), (PRESSURE, timeline.TABLE["pressure"]),
                          (FULL, timeline.TABLE["concurrent"])):
            d = timeline.deadlines(slot, B)
            self.assertEqual((d.t0-B, d.ready-B, d.publish_from-B, d.publish_to-B, d.observe-B),
                             (20_000_000, 18_000_000, 18_500_000, 19_000_000, 19_750_000))
            self.assertEqual(tuple(getattr(d, f)-d.t0 for f in timeline.FIELDS), rel)
            self.assertEqual(plan.Context(slot, RUN, B, Path("/nonexistent")/RUN).timeline.t0_us, d.t0)
        self.assertEqual(timeline.TABLE["concurrent"],
                         (14_450_000, 14_700_000, 17_000_000, 19_000_000, 21_000_000, 23_000_000, 25_000_000))


class Release(Base):
    def test_generation_keys(self):
        for role in ("relay", "shared", "v0", "v1", "v2"):
            self.assertIn("clock", keys(FULL, role))
            self.assertIn("recorder", keys(FULL, role))
            self.assertIn("resource", keys(FULL, role))
            self.assertIn("writer", keys(FULL, role))
        self.assertEqual(keys(FULL, "proxy"), ("armed", "clock", "qualified", "recorder", "resource"))
        relay = keys(FULL, "relay")
        self.assertTrue({"policy", "namespace", "upload", "0/publish_ok", "0/sink", "2/session"} <= set(relay))
        self.assertEqual(sum(k.startswith("up/") for k in relay), 33)
        oks = lambda ks: sum(k.split("/")[-1].isdigit() for k in ks)  # noqa: E731
        self.assertEqual(oks(relay), 33+99)
        self.assertEqual(oks(keys(SUB, "relay")), 33+75)
        self.assertEqual(oks(keys(SUB, "v0")), 9)
        self.assertEqual(sorted(k for k in keys(FULL, "v1") if k.startswith("1/"))[:3], ["1/0", "1/10", "1/12"])
        self.assertIn("policy", keys(SUB, "v0"))
        self.assertNotIn("policy", keys(FULL, "v0"))
        self.assertEqual(oks(keys(PRESSURE, "relay")), 33)
        self.assertNotIn("policy", keys(PRESSURE, "relay"))
        self.assertEqual(sessions(FULL, "relay"), 4)
        self.assertEqual(sessions(PRESSURE, "relay"), 1)

    def test_ready_deadline(self):
        g = {k: 1 for k in keys(LIFE, "v0")}
        self.clock.t = self.d.ready+1
        with self.assertRaisesRegex(ValueError, "late ready"):
            self.lock.ready("v0", g, [GRANT])
        self.clock.t = self.d.ready
        missing = dict(g)
        missing.pop("writer")
        with self.assertRaisesRegex(ValueError, "bindings"):
            self.lock.ready("v0", missing, [GRANT])
        with self.assertRaisesRegex(ValueError, "grants"):
            self.lock.ready("v0", g, [[16384]*3+[100]])
        self.lock.ready("v0", g, [GRANT])
        self.assertEqual(load(self.dir/"v0.ready")["at"], self.d.ready)

    def test_window_inclusive(self):
        refs = self.ready_all()
        self.clock.t = self.d.publish_from-1
        with self.assertRaisesRegex(ValueError, "release window"):
            self.lock.commit(refs, lambda r: True, self.log, lambda: {})
        self.assertFalse(self.lock.staged.exists())
        self.clock.t = self.d.publish_from
        self.assertTrue(self.lock.commit(refs, lambda r: True, self.log, lambda: {}))

    def test_window_end(self):
        with self.assertRaisesRegex(ValueError, "release window"):
            self.commit(self.d.publish_to+1)
        self.assertFalse(self.lock.staged.exists())

    def test_window_last(self):
        rid = self.commit(self.d.publish_to)
        doc = load(self.lock.release)
        self.assertEqual((doc["id"], doc["at"]), (rid, self.d.publish_to))
        self.assertTrue(self.lock.release.samefile(self.lock.staged))

    def test_revoke_first(self):
        refs = self.ready_all()
        g = load(self.dir/"v1.ready")["generations"]
        self.assertFalse(self.lock.revoke("v1", "1/session", g["1/session"]))
        self.clock.t = self.d.publish_from
        with self.assertRaisesRegex(ValueError, "revoked"):
            self.lock.commit(refs, lambda r: True, self.log, lambda: {})
        self.assertFalse(self.lock.staged.exists() or self.lock.release.exists())
        self.assertIs(load(self.dir/"v1.revoked")["post"], False)

    def test_commit_first(self):
        self.commit()
        g = load(self.dir/"v1.ready")["generations"]
        self.clock.t = self.d.publish_from+5
        self.assertTrue(self.lock.revoke("v1", "1/session", g["1/session"]))
        self.assertIs(load(self.dir/"v1.revoked")["post"], True)
        issues = Issues()
        self.log.close(self.clock(), {})
        for role in self.lock.roles:
            self.clock.t = self.d.observe
            self.lock.observe(role)
        self.assertIs(release.publication(self.lock, issues), True)
        self.assertIn(("v1", self.d.publish_from+5, "service", "post-entry terminal"), issues.rows)

    def test_stale_revocation(self):
        self.ready_all()
        with self.assertRaisesRegex(ValueError, "stale revocation"):
            self.lock.revoke("v1", "1/session", 999)

    def test_veto_before(self):
        refs = self.ready_all()
        authority.veto(self.series, "manual stop", "student", self.clock)
        self.clock.t = self.d.publish_from
        with self.assertRaisesRegex(ValueError, "veto"):
            self.lock.commit(refs, lambda r: True, self.log, lambda: {})
        self.assertFalse(self.lock.staged.exists())

    def test_veto_after(self):
        rid = self.commit()
        authority.veto(self.series, "manual stop", "student", self.clock)
        self.assertEqual(load(self.lock.release)["id"], rid)

    def test_safety_stop(self):
        refs = self.ready_all()
        (self.dir/"safety-stop.json").write_bytes(encode(dict(due=B)))
        self.clock.t = self.d.publish_from
        with self.assertRaisesRegex(ValueError, "safety stop"):
            self.lock.commit(refs, lambda r: True, self.log, lambda: {})
        self.assertFalse(self.lock.staged.exists())

    def test_participant_exit(self):
        with self.assertRaisesRegex(ValueError, "participant exit"):
            self.commit(alive=lambda role: role != "v2")
        self.assertFalse(self.lock.staged.exists())

    def test_resource_readback(self):
        refs = self.ready_all()
        self.clock.t = self.d.publish_from

        def refuse():
            raise ValueError("insufficient capacity")
        with self.assertRaisesRegex(ValueError, "insufficient capacity"):
            self.lock.commit(refs, lambda r: True, self.log, refuse)
        self.assertFalse(self.lock.staged.exists())

    def test_changed_ready(self):
        refs = self.ready_all()
        refs["v2"] = "00"*32
        self.clock.t = self.d.publish_from
        with self.assertRaisesRegex(ValueError, "ready comparison"):
            self.lock.commit(refs, lambda r: True, self.log, lambda: {})

    def test_exit_after_stage(self):
        refs = self.ready_all()
        self.clock.t = self.d.publish_from
        calls = []

        def alive(role):
            calls.append(role)
            return len(calls) <= len(self.lock.roles)
        with self.assertRaisesRegex(ValueError, "late commit"):
            self.lock.commit(refs, alive, self.log, lambda: {})
        self.assertTrue(self.lock.staged.exists())
        self.assertFalse(self.lock.release.exists())
        self.log.close(self.clock(), {})
        issues = Issues()
        self.assertIsNone(release.publication(self.lock, issues))
        self.assertIn((("launcher", None, "gap", "uncertain publication")), issues.rows)
        with self.assertRaisesRegex(ValueError, "possible publication"):
            self.lock.withhold()

    def test_lost_publication_row(self):
        refs = self.ready_all()
        self.clock.t = self.d.publish_from
        lossy = type("Lossy", (), dict(first_loss=None, error=None, put=lambda s, at, kind, scope, **f: kind != "publish"))()
        with self.assertRaisesRegex(ValueError, "publication gap"):
            self.lock.commit(refs, lambda r: True, lossy, lambda: {})
        self.assertTrue(self.lock.release.exists())

    def test_observation(self):
        rid = self.commit()
        self.clock.t = self.d.observe
        self.assertEqual(self.lock.observe("v0"), rid)
        self.clock.t = self.d.observe+1
        with self.assertRaisesRegex(ValueError, "release observation"):
            self.lock.observe("v1")
        self.assertFalse((self.dir/"v1.observed").exists())

    def test_due_gate(self):
        self.commit()
        self.clock.t = self.d.observe
        self.lock.observe("v0")
        self.clock.t = self.d.t0-1
        self.assertFalse(self.lock.due("v0", self.d.t0))
        self.clock.t = self.d.t0
        self.assertTrue(self.lock.due("v0", self.d.t0))
        self.assertFalse(self.lock.due("v1", self.d.t0))

    def test_withheld(self):
        self.ready_all()
        self.lock.withhold()
        self.clock.t = self.d.publish_from
        with self.assertRaisesRegex(ValueError, "settled"):
            self.lock.commit(self.lock.references(), lambda r: True, self.log, lambda: {})
        self.lock.close_generator("v0", "withheld", 0)
        self.assertEqual(load(self.dir/"v0.closed")["generated"], 0)
        self.log.close(self.clock(), {})
        self.assertIs(release.publication(self.lock, Issues()), False)


class Audit(Base):
    """Setup-cause reconstruction from primary evidence only (no attempt.json)."""
    def journal(self, stop, roles=None):
        for i, role in enumerate(roles or self.lock.roles, 1):
            self.log.put(B+i, "spawn", "launcher", role=role, pid=1000+i, start=5000+i, argv="0"*64)
        for i, role in enumerate(roles or self.lock.roles, 1):
            self.log.put(self.d.ready+i, "exit", "launcher", role=role, pid=1000+i, start=5000+i, status=0,
                         cpu_us=1, rss_B=1)
        if stop:
            self.log.put(self.d.ready+50, "stop", "launcher", error=stop)

    def guard(self, **kw):
        doc = dict(reason="exit", status=1, reaped=[], clean=True, sampler=True, stop=None, B=B,
                   end=self.d.reap, reap=self.d.reap)
        doc.update(kw)
        immutable(self.dir/"guard.end", doc)

    def withheld(self, missing=()):
        self.clock.t = self.d.ready
        for role in self.lock.roles:
            if role not in missing:
                g = {k: i+1 for i, k in enumerate(keys(self.slot, role))}
                self.lock.ready(role, g, [GRANT]*sessions(self.slot, role))
        self.clock.t = self.d.ready+10
        self.lock.withhold()
        for role in self.lock.roles:
            self.lock.close_generator(role, "withheld", 0)

    def test_concordant_cause(self):
        self.withheld(missing=("v2",))
        self.journal("readiness")
        self.log.close(self.d.ready+100, {"children": 0})
        self.guard()
        f = setup.reconstruct(self.lock, self.series).facts
        self.assertTrue(f.retry_evidence)

    def test_discordant_cause(self):
        self.withheld()
        self.journal("readiness")
        self.log.close(self.d.ready+100, {"children": 0})
        self.guard()
        audit = setup.reconstruct(self.lock, self.series)
        self.assertFalse(audit.facts.ordinary_cause)
        self.assertIn(("launcher", None, "gap", "unproved setup cause"), audit.issues.rows)

    def test_possible_release(self):
        refs = self.ready_all()
        self.clock.t = self.d.publish_from
        live = iter([True]*len(self.lock.roles)+[False]*len(self.lock.roles))
        with self.assertRaisesRegex(ValueError, "late commit"):
            self.lock.commit(refs, lambda r: next(live), self.log, lambda: {})
        self.journal(None)
        self.log.close(self.d.ready+100, {"children": 0})
        self.guard()
        f = setup.reconstruct(self.lock, self.series).facts
        self.assertEqual((f.entry, f.possible_release, f.retry_evidence), ("unknown", True, False))

    def test_vetoed_withholding(self):
        self.withheld(missing=("v2",))
        self.journal("readiness")
        self.log.close(self.d.ready+100, {"children": 0})
        self.guard()
        authority.veto(self.series, "student veto", "student", self.clock)
        f = setup.reconstruct(self.lock, self.series).facts
        self.assertTrue(f.veto)
        self.assertFalse(f.retry_evidence)

    def test_orphan_reap(self):
        self.withheld(missing=("v2",))
        self.journal("readiness")
        self.log.close(self.d.ready+100, {"children": 0})
        self.guard(reaped=[[4242, -9]], clean=False)
        f = setup.reconstruct(self.lock, self.series).facts
        self.assertFalse(f.reaped)
        self.assertFalse(f.retry_evidence)


class Veto(unittest.TestCase):
    def test_veto_record(self):
        r = root()
        self.addCleanup(shutil.rmtree, r)
        self.assertEqual(authority.vetoes(r), ())
        authority.veto(r, "halt", "coordinator", Clock(5))
        self.assertEqual(len(authority.vetoes(r)), 1)
        with authority.veto_window(r) as vetoed:
            self.assertTrue(vetoed)



class Loss(Base):
    def test_loss_before_commit(self):
        refs = self.ready_all()
        self.clock.t = self.d.publish_from
        self.log.first_loss = [3, B, "launcher", "forced"]
        with self.assertRaisesRegex(ValueError, "recorder loss"):
            self.lock.commit(refs, lambda r: True, self.log, lambda: {})
        self.assertFalse(self.lock.staged.exists())
        self.lock.withhold()



class EarlySpawn(Base):
    journal, guard, withheld = Audit.journal, Audit.guard, Audit.withheld

    def test_spawn_before_b(self):
        self.withheld(missing=("v2",))
        self.log.put(B-1, "spawn", "launcher", role="relay", pid=999, start=1, argv="0"*64)
        self.journal("readiness", roles=("shared", "v0", "v1", "v2"))
        self.log.put(self.d.ready+60, "exit", "launcher", role="relay", pid=999, start=1, status=0, cpu_us=1, rss_B=1)
        self.log.close(self.d.ready+100, {"children": 0})
        self.guard()
        audit = setup.reconstruct(self.lock, self.series)
        self.assertIn(("launcher", B-1, "fault", "child identity"), audit.issues.rows)
        self.assertFalse(audit.facts.retry_evidence)



class Qualified(Base):
    """The proxy's qualified generation names the matching W6 handoff (blocker 2)."""
    slot = PRESSURE

    def setUp(self):
        self.series = root()
        self.addCleanup(shutil.rmtree, self.series)
        self.dir = self.series/"attempts"/RUN
        self.dir.mkdir(parents=True)
        self.clock = Clock(B)
        self.ctx = plan.Context(self.slot, RUN, B, self.dir)
        self.d = timeline.deadlines(self.slot, B)
        self.raw = handoff("I1-pressure")
        self.lock = Interlock(self.ctx, MANIFEST, self.d, self.series, self.clock, self.raw)
        self.log = Recorder(self.dir/"launcher", RUN, "launcher")
        self.addCleanup(self.close)

    def test_golden(self):
        from i2.entry.release import qualified
        # Same canonical document and value as i2_proxy release::tests::forward_after_release.
        self.assertEqual(qualified(handoff("Step")), 294_332_075_124_466_977)
        self.assertRaises(ValueError, qualified, handoff("Step")+b" ")

    def test_ready_names_handoff(self):
        from i2.entry.release import qualified
        refs = self.ready_all()
        self.assertEqual(refs.keys(), set(self.lock.roles))
        good = qualified(self.raw)
        self.assertEqual(self.lock.qualified, good)
        self.assertEqual(load(self.dir/"proxy.ready")["generations"]["qualified"], good)
        # A proxy whose generation names another document cannot be published.
        lock = Interlock(self.ctx, MANIFEST, self.d, self.series, self.clock, handoff("I1-pressure", "2"))
        self.assertRaisesRegex(ValueError, "qualified handoff", lock.references)
        unbound = Interlock(self.ctx, MANIFEST, self.d, self.series, self.clock)
        self.assertRaisesRegex(ValueError, "qualified handoff", unbound.references)
        from i2.entry import setup
        audit = setup.reconstruct(lock, self.series)
        self.assertIn(("proxy", None, "fault", "invalid readiness"), audit.issues.rows)

    def test_profile(self):
        for raw in (handoff("Ample"), handoff("I1-pressure", status="failed")):
            with self.subTest(raw), self.assertRaisesRegex(ValueError, "handoff profile"):
                Interlock(self.ctx, MANIFEST, self.d, self.series, self.clock, raw)
        life = plan.Context(LIFE, RUN, B, self.dir)
        with self.assertRaisesRegex(ValueError, "handoff profile"):
            Interlock(life, MANIFEST, timeline.deadlines(LIFE, B), self.series, self.clock, self.raw)

    def ready_all(self, at=None):
        from i2.entry.release import qualified
        self.clock.t = at or self.d.ready
        for role in self.lock.roles:
            g = {k: i+1 for i, k in enumerate(keys(self.slot, role))}
            if role == "proxy":
                g["qualified"] = qualified(self.raw)
            self.lock.ready(role, g, [GRANT]*sessions(self.slot, role))
        return self.lock.references()


def handoff(profile, outcome="1", status="handoff"):
    return encode(dict(version="mv.i2.handoff.2", binding={}, outcome=outcome*64, review="e"*64,
                       service=dict(profile=profile), event=dict(kind="Suite", profile=profile, status=status)))

if __name__ == "__main__":
    unittest.main()
