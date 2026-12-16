"""Release interlock under a fake clock: generations, veto, window, both orders."""
import os
from pathlib import Path
import shutil
import unittest

from i1.checker import Issues
from i1.common import decode, digest, encode
from i1.launch import load
from i1.records import Recorder
from i2 import plan
from unittest import mock

from i1.launch import immutable
from i2.entry import authority, release, setup, timeline
from i2.entry.release import GRANT, Interlock, keys, sessions
from i2.tests.entry.support import safety_bins, generated, Clock, FULL, LIFE, PRESSURE, RUN, SUB, root

B = 1_000_000_000
MANIFEST = "ab"*32


class Base(unittest.TestCase):
    slot = LIFE

    @staticmethod
    def refused(call):
        """The refusal reason, or None when the call went through."""
        try:
            call()
        except ValueError as exc:
            return str(exc)
        return None

    def setUp(self):
        self.series = root()
        self.addCleanup(shutil.rmtree, self.series)
        self.dir = self.series/"attempts"/RUN
        self.dir.mkdir(parents=True)
        self.clock = Clock(B)
        ctx = plan.Context(self.slot, RUN, B, self.dir)
        self.d = timeline.deadlines(self.slot, B)
        release.decision.create(self.dir)
        self.lock = Interlock(ctx, MANIFEST, self.d, self.series, self.clock)
        self.log = Recorder(self.dir/"launcher", RUN, "launcher")
        self.addCleanup(self.close)

    def close(self):
        if not self.log.closing:
            self.log.close(self.clock(), {})

    def ready_all(self, at=None):
        self.clock.t = at or self.d.ready
        for role in self.lock.roles:
            g = dict.fromkeys(keys(self.slot, role), 1)
            self.lock.ready(role, g, [GRANT]*sessions(self.slot, role))
        return self.lock.references()

    def commit(self, at=None, alive=lambda role: True):
        refs = self.ready_all()
        self.clock.t = at or self.d.publish_from
        return self.lock.commit(refs, alive, self.log, lambda: dict(quota=1))


class Offsets(unittest.TestCase):
    def test_offset_cross_check(self):
        """A drifted constant never yields offsets other than the inherited I1 limits."""
        from i1.schema import limits
        inherited = limits("lifecycle")

        def made(**patch):
            try:
                return timeline.deadlines(LIFE, B)
            except ValueError:
                return None
        with mock.patch.dict(timeline.TABLE, lifecycle=(1_450_000, 1_700_000, 4_000_000, 6_000_000,
                                                        8_000_000, 10_000_000, 12_000_001)):
            d = made()
        self.assertTrue(d is None or d.reap-d.t0 == inherited["reap_us"], "hard reap diverged from the I1 limit")
        with mock.patch.object(timeline, "OBSERVE_US", 19_750_001):
            d = made()
        self.assertTrue(d is None or d.observe-d.B == inherited["observe_us"], "observation diverged from the I1 limit")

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
        error = self.refused(lambda: self.commit(self.d.publish_to+1))
        self.assertFalse(self.lock.staged.exists(), "staged one µs after the release window")
        self.assertEqual(error, "release window")

    def test_window_last(self):
        rid = self.commit(self.d.publish_to)
        self.log.close(self.clock(), {})
        self.assertIs(release.publication(self.lock, Issues()), True, "the publication is not provable")
        doc = load(self.lock.release)
        self.assertEqual((doc["id"], doc["at"]), (rid, self.d.publish_to))
        self.assertTrue(self.lock.release.samefile(self.lock.staged))

    def test_revoke_first(self):
        refs = self.ready_all()
        g = load(self.dir/"v1.ready")["generations"]
        self.assertFalse(self.lock.revoke("v1", "1/session", g["1/session"]))
        self.clock.t = self.d.publish_from
        error = self.refused(lambda: self.lock.commit(refs, lambda r: True, self.log, lambda: {}))
        self.assertFalse(self.lock.staged.exists() or self.lock.release.exists(), "a revoked OK reached staging")
        self.assertEqual(error, "revoked")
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
        error = self.refused(lambda: self.lock.commit(refs, lambda r: True, self.log, lambda: {}))
        self.assertFalse(self.lock.staged.exists(), "staged under a recorded safety stop")
        self.assertEqual(error, "safety stop")

    def test_participant_exit(self):
        error = self.refused(lambda: self.commit(alive=lambda role: role != "v2"))
        self.assertFalse(self.lock.staged.exists(), "staged after a participant exit")
        self.assertEqual(error, "participant exit")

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
    def journal(self, stop, roles=None, starts=None, exit_at=20):
        """Launch intent, spawns, the launcher's stop, then exits after the zero seals."""
        self.log.put(B-1000, "begin", "launcher", B=B, t0=self.d.t0, manifest=MANIFEST,
                     slot=self.slot.stable_id, number=1)
        for i, role in enumerate(roles or self.lock.roles, 1):
            self.log.put(B+i, "spawn", "launcher", role=role, pid=1000+i, start=5000+i, argv="0"*64)
        if stop:
            self.log.put(self.d.ready+5, "stop", "launcher", error=stop)
        for i, role in enumerate(roles or self.lock.roles, 1):
            self.log.put(self.d.ready+exit_at+i, "exit", "launcher", role=role, pid=1000+i,
                         start=(starts or {}).get(role, 5000+i), status=0, cpu_us=1, rss_B=1)

    def guard(self, **kw):
        doc = dict(reason="exit", status=1, reaped=[], clean=True, sampler=True, stop=None, B=B,
                   end=self.d.reap, reap=self.d.reap, owner=[2, 1])
        doc.update(kw)
        safety_bins(self.dir, B, self.d.reap)
        immutable(self.dir/"guard.end", doc)

    def withheld(self, missing=()):
        self.clock.t = self.d.ready
        for role in self.lock.roles:
            if role not in missing:
                g = dict.fromkeys(keys(self.slot, role), 1)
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
        error = self.refused(lambda: self.lock.commit(refs, lambda r: True, self.log, lambda: {}))
        self.assertFalse(self.lock.staged.exists() or self.lock.release.exists(), "published after a lost row")
        self.assertEqual(error, "recorder loss")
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
        release.decision.create(self.dir)
        self.lock = Interlock(self.ctx, MANIFEST, self.d, self.series, self.clock, self.raw)
        self.log = Recorder(self.dir/"launcher", RUN, "launcher")
        self.addCleanup(self.close)

    def test_golden(self):
        from i2.entry.release import qualified
        # Same canonical minimal document and value as i2_proxy
        # release::tests::handoff_structure (`generation(&minimal("Step"))`).
        self.assertEqual(qualified(minimal("Step")), 294_332_075_124_466_977)
        self.assertRaises(ValueError, qualified, minimal("Step")+b" ")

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
        self.assertTrue(("proxy", None, "fault", "invalid readiness") in audit.issues.rows, "foreign handoff")

    def test_profile(self):
        from i1.common import decode
        mixed = decode(handoff("I1-pressure"))
        mixed["service"]["profile"] = "Ample"           # only the served profile differs
        for raw in (handoff("Ample"), handoff("I1-pressure", status="failed"), encode(mixed)):
            with self.subTest(raw), self.assertRaisesRegex(ValueError, "handoff profile"):
                Interlock(self.ctx, MANIFEST, self.d, self.series, self.clock, raw)
        life = plan.Context(LIFE, RUN, B, self.dir)
        with self.assertRaisesRegex(ValueError, "handoff profile"):
            Interlock(life, MANIFEST, timeline.deadlines(LIFE, B), self.series, self.clock, self.raw)

    def test_full_structure(self):
        """W8-FIXRS item 8: the interlock accepts exactly the complete W6
        handoff the Rust proxy accepts, not a profile-labelled fragment."""
        from i1.common import decode
        Interlock(self.ctx, MANIFEST, self.d, self.series, self.clock, self.raw)

        def changed(edit):
            doc = decode(self.raw)
            edit(doc)
            return encode(doc)
        cases = dict(
            minimal=minimal("I1-pressure"),
            extra_key=changed(lambda d: d.update(note="x")),
            binding_key=changed(lambda d: d["binding"].update(extra=1)),
            event_profile=changed(lambda d: d["event"].update(profile="Ample")),
            review=changed(lambda d: d.update(review="E"*64)),
            evidence=changed(lambda d: d["event"].update(evidence_sha256="2"*64)),
            protocol=changed(lambda d: d["event"].update(protocol_sha256="0"*64)),
            stage=changed(lambda d: d["event"].update(stage="light")),
            suite_try=changed(lambda d: d["event"].update(suite_try=3)),
            service=changed(lambda d: d["service"].update(queue_B=d["service"]["queue_B"]+1)),
            noncanonical=self.raw+b" ")
        for name, raw in cases.items():
            with self.subTest(name), self.assertRaisesRegex(ValueError, "handoff profile|canonical handoff"):
                Interlock(self.ctx, MANIFEST, self.d, self.series, self.clock, raw)

    def ready_all(self, at=None):
        from i2.entry.release import qualified
        self.clock.t = at or self.d.ready
        for role in self.lock.roles:
            g = dict.fromkeys(keys(self.slot, role), 1)
            if role == "proxy":
                g["qualified"] = qualified(self.raw)
            self.lock.ready(role, g, [GRANT]*sessions(self.slot, role))
        return self.lock.references()


def minimal(profile, outcome="1", status="handoff"):
    """The minimal document of i2_proxy release::tests::minimal (golden only)."""
    return encode(dict(version="mv.i2.handoff.2", binding={}, outcome=outcome*64, review="e"*64,
                       service=dict(profile=profile), event=dict(kind="Suite", profile=profile, status=status)))


def handoff(profile, outcome="1", status="handoff"):
    """A complete W6 handoff (W8-FIXRS item 8), with the event status replaced."""
    from i2.tests.entry import support
    doc = decode(support.handoff(profile, outcome))
    doc["event"]["status"] = status
    return encode(doc)

class GuardFindings(Base):
    """PY F6 / LD F6: every guard finding blocks an ordinary setup retry."""
    journal, guard, withheld = Audit.journal, Audit.guard, Audit.withheld

    def history(self, **guard):
        self.withheld(missing=("v2",))
        self.journal("readiness")
        self.log.close(self.d.ready+100, {"children": 0})
        self.guard(**guard)
        return setup.reconstruct(self.lock, self.series)

    def test_failed_sampler_holds(self):
        audit = self.history(sampler=False, clean=False)
        self.assertIn(("guard", None, "fault", "safety sampler"), audit.issues.rows)
        self.assertFalse(audit.facts.retry_evidence, "retry after failed sampling")

    def test_unclean_guard_holds(self):
        audit = self.history(clean=False)
        self.assertIn(("guard", None, "fault", "unclean guard end"), audit.issues.rows)
        self.assertFalse(audit.facts.retry_evidence, "retry after a failed guard check")

    def test_worker_fault_holds(self):
        audit = self.history(status=125, clean=False)
        self.assertIn(("guard", None, "fault", "launcher status"), audit.issues.rows)
        self.assertFalse(audit.facts.retry_evidence, "retry after a worker fault")

    def test_guard_fault_holds(self):
        audit = self.history(fault="RuntimeError")
        self.assertIn(("guard", None, "fault", "guard fault"), audit.issues.rows)
        self.assertFalse(audit.facts.retry_evidence, "retry after a guard fault")

    def test_foreign_guard_epoch(self):
        audit = self.history(B=B+1)
        self.assertIn(("guard", None, "fault", "guard epoch"), audit.issues.rows)
        self.assertFalse(audit.facts.retry_evidence, "retry on another attempt's guard record")

    def test_guard_deadline_holds(self):
        audit = self.history(reason="deadline", status=-9, clean=False)
        self.assertIn(("guard", None, "fault", "guard deadline"), audit.issues.rows)
        self.assertFalse(audit.facts.retry_evidence, "retry after the guard deadline")


class Conflicts(Base):
    """PY F7: contradictory production, identity or revocation evidence never proves a retry."""
    journal, guard, withheld = Audit.journal, Audit.guard, Audit.withheld

    def close(self):
        if not self.log.closing:
            self.log.close(self.d.ready+100, {"children": 0})

    def test_positive_end_conflict(self):
        self.withheld(missing=("v2",))
        immutable(self.dir/"v0.end", dict(run=RUN, role="v0", at=self.d.ready+11, released=True, generated=1))
        self.journal("readiness")
        self.close()
        self.guard()
        audit = setup.reconstruct(self.lock, self.series)
        self.assertIn(("v0", None, "fault", "production without release"), audit.issues.rows)
        self.assertFalse(audit.facts.zero_production or audit.facts.retry_evidence, "zero production proved")

    def test_exit_identity_conflict(self):
        self.withheld(missing=("v2",))
        self.journal("readiness", starts={"v0": 999})
        self.close()
        self.guard()
        audit = setup.reconstruct(self.lock, self.series)
        self.assertIn(("launcher", self.d.ready+23, "gap", "incomplete exit"), audit.issues.rows)
        self.assertFalse(audit.facts.retry_evidence, "retry with a foreign exit generation")

    def test_unreadable_ready(self):
        self.withheld(missing=("v2",))
        (self.dir/"v2.ready").write_bytes(b"{")
        self.journal("readiness")
        self.close()
        self.guard()
        audit = setup.reconstruct(self.lock, self.series)
        self.assertIn(("v2", None, "gap", "unreadable readiness"), audit.issues.rows)
        self.assertFalse(audit.facts.retry_evidence, "retry over an unreadable readiness record")

    def test_stale_revocation(self):
        self.withheld()
        immutable(self.dir/"v0.revoked", dict(at=self.d.ready+1, binding="0/session", generation=7_777_777,
                                              post=False))
        self.journal("revoked")
        self.close()
        self.guard()
        audit = setup.reconstruct(self.lock, self.series)
        self.assertIn(("v0", None, "fault", "stale revocation"), audit.issues.rows)
        self.assertFalse(audit.facts.retry_evidence, "retry from a revocation of another generation")

    def test_seal_after_exit(self):
        self.withheld(missing=("v2",))
        self.journal("readiness", exit_at=0)       # every exit before the zero seals at ready+10
        self.close()
        self.guard()
        audit = setup.reconstruct(self.lock, self.series)
        self.assertIn(("v0", None, "fault", "closed generator"), audit.issues.rows)
        self.assertFalse(audit.facts.retry_evidence, "retry with a seal written after the exit")

    def test_foreign_launch_intent(self):
        self.withheld(missing=("v2",))
        self.log.put(B-1000, "begin", "launcher", B=B, t0=self.d.t0, manifest="cd"*32, slot=self.slot.stable_id,
                     number=1)
        for i, role in enumerate(self.lock.roles, 1):
            self.log.put(B+i, "spawn", "launcher", role=role, pid=1000+i, start=5000+i, argv="0"*64)
        self.log.put(self.d.ready+5, "stop", "launcher", error="readiness")
        for i, role in enumerate(self.lock.roles, 1):
            self.log.put(self.d.ready+20+i, "exit", "launcher", role=role, pid=1000+i, start=5000+i, status=0,
                         cpu_us=1, rss_B=1)
        self.close()
        self.guard()
        audit = setup.reconstruct(self.lock, self.series)
        self.assertIn(("launcher", B-1000, "fault", "launch intent"), audit.issues.rows)
        self.assertFalse(audit.facts.retry_evidence, "retry for another start's launch intent")

    def test_launch_intent(self):
        self.withheld(missing=("v2",))
        for i, role in enumerate(self.lock.roles, 1):
            self.log.put(B+i, "spawn", "launcher", role=role, pid=1000+i, start=5000+i, argv="0"*64)
        self.log.put(self.d.ready+5, "stop", "launcher", error="readiness")
        for i, role in enumerate(self.lock.roles, 1):
            self.log.put(self.d.ready+20+i, "exit", "launcher", role=role, pid=1000+i, start=5000+i, status=0,
                         cpu_us=1, rss_B=1)
        self.close()
        self.guard()
        audit = setup.reconstruct(self.lock, self.series)
        self.assertIn(("launcher", None, "gap", "launch intent"), audit.issues.rows)
        self.assertFalse(audit.facts.retry_evidence, "retry without a launch intent")


class Entered(Base):
    """PY F8, F10: faults after entry stay visible as issues and hold progression."""
    def entered(self, skip_end=(), status=None, late_join=False, signal_role=None, launcher=0):
        self.log.put(B-1000, "begin", "launcher", B=B, t0=self.d.t0, manifest=MANIFEST,
                     slot=self.slot.stable_id, number=1)
        for i, role in enumerate(self.lock.roles, 1):
            self.log.put(B+i, "spawn", "launcher", role=role, pid=1000+i, start=5000+i, argv="0"*64)
        self.commit()
        self.clock.t = self.d.observe
        for role in self.lock.roles:
            self.lock.observe(role)
        t = self.d.t0+self.d.duration
        for role in self.lock.roles:
            if role not in skip_end:
                immutable(self.dir/(role+".end"), dict(run=RUN, role=role, at=t, released=True,
                                                       **generated(role, plan.setup(self.slot).pictures, self.d.t0)))
        for role in self.lock.roles:
            if role != "proxy":
                (self.dir/(role+".quiet")).touch()
        (self.dir/"drain").touch()
        self.log.put(self.d.D+1, "drain", "launcher", quiet=sorted(set(self.lock.roles)-{"proxy"}), exited=[])
        safety_bins(self.dir, B, self.d.reap)
        if late_join:
            self.log.put(self.d.join+1, "late_join", "launcher", pending=["v2"])
        if signal_role:
            self.log.put(self.d.watchdog, "signal", "launcher", role=signal_role, sig=15)
        for i, role in enumerate(self.lock.roles, 1):
            code = (status or {}).get(role, -15 if role == signal_role else 0)
            self.log.put((self.d.watchdog if signal_role or late_join else self.d.D)+10+i, "exit", "launcher", role=role, pid=1000+i, start=5000+i,
                         status=code, cpu_us=1, rss_B=1)
        self.log.close(self.d.watchdog+100, {"children": 0})
        immutable(self.dir/"guard.end", dict(reason="exit", status=launcher, reaped=[], clean=True, sampler=True,
                                             stop=None, B=B, end=self.d.reap, reap=self.d.reap, owner=[2, 1]))
        return setup.reconstruct(self.lock, self.series)

    def test_intact_entry(self):
        audit = self.entered()
        self.assertEqual((audit.facts.entry, audit.issues.rows, audit.hold), ("yes", [], False))

    def test_missing_end_holds(self):
        audit = self.entered(skip_end=("v2",))
        self.assertIn(("v2", None, "gap", "missing end"), audit.issues.rows)
        self.assertTrue(audit.hold, "entered start without a role end")

    def test_launcher_failure_holds(self):
        audit = self.entered(launcher=1)
        self.assertIn(("guard", None, "fault", "launcher status"), audit.issues.rows)
        self.assertTrue(audit.hold, "entered start after a launcher failure")

    def test_late_join_fault(self):
        audit = self.entered(late_join=True)
        self.assertTrue(("launcher", self.d.join+1, "fault", "late join") in audit.issues.rows,
                        "missing launcher late-join fault")
        self.assertTrue(audit.hold, "late join without a disposition")

    def test_foreign_end(self):
        audit = self.entered(skip_end=("v2",), status=None)
        immutable(self.dir/"v2.end", dict(run="9"*16, role="v1", at=self.d.t0, released=True, generated=1))
        audit = setup.reconstruct(self.lock, self.series)
        self.assertIn(("v2", None, "fault", "end record"), audit.issues.rows)
        self.assertTrue(audit.hold, "a foreign end record accounted for production")

    def test_watchdog_termination_fault(self):
        audit = self.entered(skip_end=("v2",), signal_role="v2")
        self.assertTrue(("v2", None, "fault", "signalled participant") in audit.issues.rows, "missing signal fault")
        self.assertTrue(audit.hold, "watchdog termination without a disposition")


class Durable(Base):
    """PY F9, F17 and the release document (PY F8)."""
    def test_durable_window(self):
        refs = self.ready_all()
        self.clock.t = self.d.publish_to
        real = release.sync

        def late(path):
            real(path)
            self.clock.t += 1
        with mock.patch.object(release, "sync", late):
            with self.assertRaisesRegex(ValueError, "post-entry deadline breach"):
                self.lock.commit(refs, lambda r: True, self.log, lambda: {})
        self.assertTrue(self.lock.release.exists())
        self.log.close(self.clock(), {})
        issues = Issues()
        self.assertIs(release.publication(self.lock, issues), True)
        self.assertTrue(("launcher", self.d.publish_to, "fault", "publication mismatch") in issues.rows)

    def test_stop_during_readback(self):
        refs = self.ready_all()
        self.clock.t = self.d.publish_from

        def readback():
            immutable(self.dir/"safety-stop.json", dict(at=self.clock(), reason="loss"))
            return {}
        with self.assertRaises(ValueError) as caught:
            self.lock.commit(refs, lambda r: True, self.log, readback)
        self.assertEqual((self.lock.staged.exists() or self.lock.release.exists(), str(caught.exception)), (False, "safety stop"))

    def test_unverifiable_release(self):
        self.commit()
        os.chmod(self.lock.release, 0o600)
        doc = load(self.lock.release)
        self.lock.release.write_bytes(encode(dict(doc, quota=dict(forged=1))))     # same inode, id no longer verifies
        self.log.close(self.clock(), {})
        issues = Issues()
        self.assertIsNone(release.publication(self.lock, issues), "unverifiable release counted as entry")
        self.assertIn(("launcher", None, "fault", "release document"), issues.rows)


class Bound(Base):
    """PY F11: the attempt copy of the qualified handoff stays the bound document."""
    slot = PRESSURE
    setUp, ready_all = Qualified.setUp, Qualified.ready_all

    def test_attempt_copy_bound(self):
        (self.dir/"handoff.json").write_bytes(self.raw)
        refs = self.ready_all()
        from i1.common import decode
        changed = decode(self.raw)
        changed["review"] = "d"*64
        (self.dir/"handoff.json").write_bytes(encode(changed))
        self.clock.t = self.d.publish_from
        error = self.refused(lambda: self.lock.commit(refs, lambda r: True, self.log, lambda: {}))
        self.assertFalse(self.lock.staged.exists(), "staged with a changed attempt copy of the handoff")
        self.assertEqual(error, "handoff document")

    def test_attempt_copy_audit(self):
        (self.dir/"handoff.json").write_bytes(self.raw)
        refs = self.ready_all()
        self.clock.t = self.d.publish_from
        self.lock.commit(refs, lambda r: True, self.log, lambda: {})
        (self.dir/"handoff.json").write_bytes(self.raw+b" ")
        self.log.close(self.clock(), {})
        issues = Issues()
        release.publication(self.lock, issues)
        self.assertIn(("proxy", None, "fault", "handoff document"), issues.rows, "a changed attempt copy passed the audit")

    def test_event_profile(self):
        from i1.common import decode
        doc = decode(self.raw)
        doc["event"]["profile"] = "Ample"
        with self.assertRaisesRegex(ValueError, "handoff profile"):
            Interlock(self.ctx, MANIFEST, self.d, self.series, self.clock, encode(doc))


class Staging(Base):
    """LD F18: each check between staging and exposure, one at a time."""
    def staged(self, change):
        refs = self.ready_all()
        self.clock.t = self.d.publish_from
        real = release.immutable

        def write(path, doc):
            out = real(path, doc)
            change()
            return out
        with mock.patch.object(release, "immutable", write):
            error = self.refused(lambda: self.lock.commit(refs, lambda r: True, self.log, lambda: {}))
        return error

    def test_ready_changed_while_staging(self):
        def change():
            path = self.dir/"v0.ready"
            os.chmod(path, 0o600)
            path.write_bytes(encode(dict(load(path), at=self.d.ready-1)))
        error = self.staged(change)
        self.assertFalse(self.lock.release.exists(), "published over a changed readiness record")
        self.assertEqual(error, "late commit")

    def test_revoked_while_staging(self):
        error = self.staged(lambda: immutable(self.dir/"v1.revoked", dict(at=self.clock(), binding="1/session",
                                                                          generation=1, post=False)))
        self.assertFalse(self.lock.release.exists(), "published over a revocation")
        self.assertEqual(error, "late commit")

    def test_stop_while_staging(self):
        error = self.staged(lambda: immutable(self.dir/"safety-stop.json", dict(at=self.clock(), reason="loss")))
        self.assertFalse(self.lock.release.exists(), "published over a safety stop")
        self.assertEqual(error, "late commit")

    def test_deadline_while_staging(self):
        def change():
            self.clock.t = self.d.publish_to+1
        error = self.staged(change)
        self.assertFalse(self.lock.release.exists(), "published after the release window")
        self.assertEqual(error, "late commit")

    def test_staged_never_withheld(self):
        refs = self.ready_all()
        self.clock.t = self.d.publish_from
        live = iter([True]*len(self.lock.roles)+[False]*len(self.lock.roles))
        self.refused(lambda: self.lock.commit(refs, lambda r: next(live), self.log, lambda: {}))
        immutable(self.dir/"withheld", dict(**self.lock.meta, at=self.clock()))
        self.log.close(self.clock(), {})
        self.assertIsNone(release.publication(self.lock, Issues()), "a staged document was read as a withholding")


class HandoffStaging(Bound):
    def test_handoff_changed_while_staging(self):
        (self.dir/"handoff.json").write_bytes(self.raw)
        error = Staging.staged(self, lambda: (self.dir/"handoff.json").write_bytes(self.raw+b" "))
        self.assertFalse(self.lock.release.exists(), "published over a changed handoff copy")
        self.assertEqual(error, "late commit")

    test_attempt_copy_bound = test_attempt_copy_audit = test_event_profile = None


if __name__ == "__main__":
    unittest.main()
