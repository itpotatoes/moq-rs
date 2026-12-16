"""W8F P01–P28 direct synthetic witnesses. No network or role execution."""
from dataclasses import replace
from types import SimpleNamespace
import shutil
import time
import unittest
from unittest.mock import patch

from i1.checker import Issues
from i1.common import encode
from i1.launch import immutable, load
from i2 import schema as c
from i2.entry import authority, live, progression, readiness, records, runner, series, setup
from i2.tests.entry import support as s, test_release as tr, test_series as ts
from i2.tests.link.fixtures import mock_platform
from i2.validity import Audit, scope



def setUpModule():
    from i2.tests.entry.support import synthetic_inventory
    synthetic_inventory()


class Withheld(tr.Base):
    guard, withheld, journal = tr.Audit.guard, tr.Audit.withheld, tr.Audit.journal

    def evidence(self, status=0):
        put = self.log.put

        def record(at, kind, who, **kw):
            if kind == "exit" and kw["role"] == "v0":
                kw["status"] = status
            return put(at, kind, who, **kw)

        with patch.object(self.log, "put", record):
            self.journal("readiness")
        self.log.close(self.d.ready+100, {"children": 0})
        self.guard()
        return setup.reconstruct(self.lock, self.series)

    def test_signal(self):
        self.withheld(missing=("v2",))
        self.assertFalse(self.evidence(-9).facts.retry_evidence)

    def test_native_loss_before_marker(self):
        # i1_role/decision.rs Trip::trigger latches the source synchronously.
        # i1_role/main.rs can stop the gauge before its next marker poll.
        from i2.entry import decision
        self.withheld(missing=("v2",))
        decision.inhibit(self.dir, s.RUN, "v0", lambda: self.d.ready)
        audit = self.evidence()
        self.assertFalse((self.dir/"v0.loss").exists())
        self.assertEqual(audit.facts.entry, "no")
        self.assertTrue(audit.hold)
        self.assertFalse(audit.facts.retry_evidence)
        self.assertEqual([r for r, _, level, why in audit.blocking
                          if (level, why) == ("fault", "journal loss")], ["v0"])
        (self.dir/"v0.loss").touch(exist_ok=False)
        both = setup.reconstruct(self.lock, self.series)
        self.assertEqual(both.blocking, audit.blocking)

    def test_guard_inhibition_is_not_native_loss(self):
        from i2.entry import decision
        self.withheld(missing=("v2",))
        decision.inhibit(self.dir, s.RUN, "guard", lambda: self.d.ready)
        audit = self.evidence()
        self.assertTrue(audit.hold)
        self.assertNotIn("journal loss", [why for _, _, _, why in audit.blocking])

    def test_post(self):
        self.withheld(missing=("v2",))
        g = load(self.dir/"v1.ready")["generations"]["1/session"]
        immutable(self.dir/"v1.revoked", dict(binding="1/session", at=self.clock(), generation=g, post=True))
        self.assertFalse(self.evidence().facts.retry_evidence)

    def test_empty_ready(self):
        self.withheld(missing=("v2",))
        immutable(self.dir/"v2.ready", {})
        self.assertFalse(self.evidence().facts.retry_evidence)

    def test_empty_end(self):
        self.withheld(missing=("v2",))
        immutable(self.dir/"v1.end", {})
        self.assertFalse(self.evidence().facts.retry_evidence)

    def test_no_bins(self):
        self.withheld(missing=("v2",))
        self.evidence()
        samples = self.dir/"guard.samples"
        if samples.exists():
            samples.unlink()
        self.assertFalse(setup.reconstruct(self.lock, self.series).facts.retry_evidence)

    def test_missing_native(self):
        spec = readiness.ROWS[8]
        for r in readiness.media_roles(spec.slot):
            immutable(self.dir/(r+".reserved"), dict(role=r, run=s.RUN, budget_B=1 << 20, media_B=2 << 20))
        self.assertEqual(runner.storage_usage(spec, self.dir, "yes"), (None, True))

    def test_archive(self):
        immutable(self.dir/"archive.json", dict(status="retained", files=[], bytes=0, bound_B=1, run="other"))
        issues = Issues()
        setup.archived(self.dir, issues)
        self.assertTrue(issues.rows, "accepted foreign empty archive")


class Released(tr.Base):
    entered = tr.Entered.entered

    def test_role_loss(self):
        # i1_role/main.rs creates an empty sticky marker under the role name.
        self.assertNotIn("proxy", self.lock.roles)
        (self.dir/"v0.loss").touch(exist_ok=False)
        audit = self.entered()
        self.assertTrue(audit.hold)
        self.assertEqual([role for role, _, level, why in audit.blocking
                          if (level, why) == ("fault", "journal loss")], ["v0"])

    def test_contradiction(self):
        self.entered()
        immutable(self.dir/"v0.closed", dict(run=s.RUN, role="v0", released=False, at=self.d.ready+1,
                                              generated=0, cause="withheld"))
        a = setup.reconstruct(self.lock, self.series)
        _, rows = records.events(c.Attempt(self.slot, 1, s.RUN, tr.MANIFEST), self.dir, self.series)
        zero = any(getattr(e.record, "action", None) == "zero_production" for e in rows)
        self.assertEqual((a.hold, zero, rows[-1].record.production), (True, False, "unknown"))

    def test_drain_conflict(self):
        self.log.put(self.d.B, "drain_conflict", "launcher")
        self.assertIn("drain conflict", [x[3] for x in self.entered().blocking])

    def test_exit_one_late(self):
        put = self.log.put

        def record(at, kind, who, **kw):
            if kind == "exit" and kw["role"] == "v0":
                at = self.d.join+1
            return put(at, kind, who, **kw)

        with patch.object(self.log, "put", record):
            a = self.entered()
        self.assertIn(("v0", self.d.join+1, "fault", "late join"), a.blocking)


class History(unittest.TestCase):
    setUp, adopt, permission, step, spent = (ts.Series.setUp, ts.Series.adopt, ts.Series.permission,
                                            ts.Series.step, ts.Series.spent)

    def test_wrong_try(self):
        self.adopt()
        r = series.Runner(self.series)
        p, sha = self.permission(r)
        other = authority.record(self.root, replace(authority.load(self.root, sha), attempt=2))
        with self.assertRaises(ValueError):
            self.step(r, replace(p, number=2), other)
        self.assertFalse(self.spent(other), "wrong try spent")

    def test_comparison_epoch(self):
        self.adopt()
        r = series.Runner(self.series)
        p, sha = self.permission(r)
        bind = runner.Bindings(s.command, s.synthetic(), ports=())
        called = []

        def spy(*args, **kw):
            called.append(kw.get("B"))
            raise ValueError("sentinel")

        with patch.object(live, "attempt", spy), patch.object(readiness.Ladder, "handoff_document", return_value=None):
            with self.assertRaisesRegex(ValueError, "sentinel"):
                self.step(r, p, sha, series.media(bind, s.host), None)
        self.assertEqual(called, [p.launch_us])

    def test_hold(self):
        self.adopt()
        r = series.Runner(self.series)
        p, sha = self.permission(r)
        run, replay = ts.fake()

        def fault(*args):
            a, d, audit, end, journal = run(*args)
            audit.issues.add("launcher", d.join+1, "fault", "late join")
            return a, d, audit, end, journal

        state = self.step(r, p, sha, fault, replay)
        self.assertEqual(state.index, 0)
        self.assertIn("audit_hold", state.results[-1].deviations)

    def test_elapsed_unproved(self):
        t0 = 20_000_000
        ends = {r: dict(generated=420, through_us=t0+13_966_666) for r in ("v0", "v1", "v2")}
        ends.update(relay=dict(generated=0), shared=dict(generated=1680, through_us=t0+13_988_888))
        for shift in (0, 100_000):
            for r in ends.values():
                if r["generated"]:
                    r["through_us"] += shift
            with self.subTest(shift=shift):
                self.assertIsNone(progression.media_us("yes", ends, t0, 14_000_000, ends))

    def test_early_waiver(self):
        b = self.b
        b.through(11)
        b.media(12, s.withheld)
        with self.assertRaises(ValueError):
            b.ladder.storage_decision(b.grant("readiness_review", "storage", 1), s.INPUTS, "77"*32, b.clock)

    def test_platform(self):
        self.b.through(4)
        platform = iter((mock_platform(), []))
        state = self.b.suite(5, platform=lambda: next(platform))
        self.assertEqual(state["next"], ("handoff", 5))

    def test_sync_failure(self):
        self.b.through(4)
        with patch("i2.link.suite.sync", side_effect=OSError("after mkdir")):
            state = self.b.suite(5)
        self.assertTrue((self.root/"udp"/"I1-pressure"/"1").exists())
        self.assertEqual((state["starts"][5], self.b.ladder.ledger().results[5][0]["entry"]), ([1], "yes"))

    def test_veto(self):
        self.b.through(4)
        marker = self.root/"after"

        def capture(stage, path, deadline):
            s.capture(stage, path, deadline)
            authority.veto(self.root, "stop", "reviewer")
            time.sleep(.2)
            marker.touch()

        self.b.suite(5, capture=capture, safe=lambda: not authority.vetoes(self.root))
        self.assertTrue(authority.vetoes(self.root))
        self.assertFalse(marker.exists(), "capture continued after veto")

    def test_pending(self):
        b = self.b
        b.through(11)
        q = Audit()
        q.check("exercise", False, "switch_add", pending=True)
        state = b.media(12, checks={c.Ref("w8.review", 1): q.checks[0]}, required=("switch_add",))
        self.assertEqual(state["next"], ("review", 13))
        self.assertIn("switch_add", state["carried"])

    def test_generation_drift(self):
        self.b.offline(1, 2)
        with self.assertRaises(ValueError):
            self.b.start(3, inputs="66"*32)

    def test_prefix(self):
        self.b.offline(1, 2)
        prefix = self.b.ladder.records()
        self.b.media(3)
        with patch.object(self.b.ladder, "records", return_value=prefix):
            with self.assertRaises(ValueError):
                self.b.ladder.state()

    def test_missing_bootstrap(self):
        self.b.offline(1, 2)
        run = self.b.start(3)
        path = self.b.ladder.path/"row-3"/run
        path.mkdir(parents=True)
        (path/"guard.end").write_bytes(encode({"run": run}))
        self.b.ladder.settle(3, 1, s.entered(run), self.b.clock)
        with self.assertRaisesRegex(ValueError, "bootstrap"):
            self.b.ladder.state()

    def test_review_material(self):
        self.b.through(3)
        run = self.b.ladder.ledger().results[3][-1]["run"]
        rows = self.root/"readiness"/"row-3"/run/"w8.review.rows"
        rows.write_bytes(b"[]\n")
        with self.assertRaisesRegex(ValueError, "reviewed file changed"):
            self.b.ladder.state()

    def test_review_replaced(self):
        self.b.offline(1, 2)
        rows = [dict(x, authorization="1"*64) if x["kind"] == "review" else x for x in self.b.ladder.records()]
        with patch.object(self.b.ladder, "records", return_value=rows):
            with self.assertRaises(ValueError):
                self.b.ladder.state()

    def test_no_witnesses(self):
        self.b.offline(1, 2)
        self.b.media(3, review=False)
        run = self.b.ladder.ledger().results[3][-1]["run"]
        att = c.Attempt(readiness.ROWS[2].slot, 1, run, "cd"*32)
        grant = self.b.grant("readiness_review", "row-3", 1)
        with self.assertRaisesRegex(ValueError, "W4 witnesses"):
            self.b.ladder.assess(3, grant, s.INPUTS, s.Replayed(att), {scope(): "valid"}, self.b.clock)
        self.assertFalse(self.spent(grant))
        self.assertEqual(self.b.ladder.state()["next"], ("review", 3))

    def test_unbound_b(self):
        self.b.through(3)
        sha = self.b.grant("readiness_row", "row-4", 1)
        args = SimpleNamespace(action="readiness_row", target="row-4", attempt=1, authorization=sha,
                               inputs=s.INPUTS, root=str(self.root))
        with patch.object(live, "attempt", side_effect=ValueError("unexpected dispatch")):
            try:
                runner.media(args, self.series, runner.Bindings(s.command, s.synthetic(), host=s.host, ports=()), clock=self.b.clock)
            except runner.Refused:
                pass
        self.assertFalse(self.spent(sha), "B spent without capability")

    def test_terminal_ref(self):
        self.adopt()
        r = series.Runner(self.series)
        p, sha = self.permission(r)
        run, _ = ts.fake()
        terminal = c.Ref("w8.review", 1)

        def interrupted(*args):
            a, d, audit, end, journal = run(*args)
            for name, e in audit.ends.items():
                e.clear()
                e.update(generated=0 if name == "relay" else 600 if name == "shared" else 150)
                if e["generated"]:
                    e["through_us"] = d.t0 + (449 if name == "shared" else 447)*10**6//90
            return a, d, audit, end, journal

        def verified(_, a, *args):
            from i2.entry import review
            checked = review.check("terminal", "verified", (c.Ref("w8.entry", 1),))
            data = s.Replayed(a, {terminal: checked})
            data.elapsed, data.terminal, data.outcomes = 5000000, terminal, ("slot",)
            return data, {scope(): "absent"}

        state = self.step(r, p, sha, interrupted, verified)
        self.assertEqual((state.index, state.results[-1].protocol_terminal), (1, terminal))
        self.assertIn(terminal, state.results[-1].disposition.checks)
        doc = load(self.root/"attempts"/p.run/"w8.review.json")
        journal = records.read(state.results[-1].attempt, self.root/"attempts"/p.run, doc["seal"], role="w8.review")
        self.assertEqual(journal.rows[terminal.seq-1].record.hook_id, "w8_terminal")

    def test_terminal_zero(self):
        from i2.entry import review
        from i2.validity import EntryFacts
        self.adopt()
        r = series.Runner(self.series)
        p, sha = self.permission(r)
        raw, _ = ts.fake(EntryFacts("yes", False, True, False, True))

        def stopped(*args):
            a, d, audit, end, journal = raw(*args)
            for x in audit.ends.values():
                x.clear()
                x.update(generated=0)
            return a, d, audit, end, journal

        def verified(_, a, *args):
            terminal = c.Ref("w8.review", 1)
            check = review.check("terminal", "verified", (c.Ref("w8.entry", 1),))
            data = s.Replayed(a, {terminal: check})
            data.elapsed, data.terminal, data.outcomes = 0, terminal, ("slot",)
            return data, {scope(): "absent"}

        state = self.step(r, p, sha, stopped, verified)
        self.assertEqual((state.index, state.results[-1].actual_media_us), (1, 0))

    def test_foreign_terminal(self):
        self.adopt()
        r = series.Runner(self.series)
        p, sha = self.permission(r)
        raw, _ = ts.fake()

        def forged(_, a, *args):
            data = s.Replayed(a)
            data.elapsed, data.terminal, data.outcomes = 5000000, c.Ref("foreign", 1), ("slot",)
            return data, {scope(): "absent"}

        state = self.step(r, p, sha, raw, forged)
        self.assertEqual(state.index, 0)
        self.assertIsNone(state.results[-1].protocol_terminal)

    def test_outcome(self):
        self.adopt()
        r = series.Runner(self.series)
        p, sha = self.permission(r)
        run, _ = ts.fake()

        def reviewed(_, a, *args):
            verified = s.Replayed(a)
            verified.outcomes = ("slot",)
            return verified, {scope(): "valid"}

        state = self.step(r, p, sha, run, reviewed)
        self.assertEqual(state.results[-1].disposition.verdict, "OUTCOME")

    def test_common_tail(self):
        self.adopt()
        r = series.Runner(self.series)
        p, sha = self.permission(r)
        run, replay = ts.fake()

        def grew(*args):
            result = run(*args)
            with (self.root/"extra").open("xb") as f:
                f.truncate(series.CAPS.common)
            return result

        self.assertEqual(self.step(r, p, sha, grew, replay).index, 0)


class Wire(tr.Base):
    guard, withheld, journal = tr.Audit.guard, tr.Audit.withheld, tr.Audit.journal

    def test_arm(self):
        self.clock.t = self.d.ready-1
        immutable(self.dir/"v2.arm.2", dict(version="mv.i2.arm.1", role="v2", binding="2/session",
                                            generation=7, at=self.clock(), run=s.RUN))
        self.lock.revoke("v2", "2/session", 7)
        self.withheld(missing=("v2",))
        self.journal("readiness")
        self.log.close(self.d.ready+100, {"children": 0})
        self.guard()
        audit = setup.reconstruct(self.lock, self.series)
        self.assertTrue(audit.facts.retry_evidence, audit.blocking)

    def test_proxy_loss(self):
        self.withheld(missing=("v2",))
        self.journal("readiness")
        self.log.close(self.d.ready+100, {"children": 0})
        self.guard()
        immutable(self.dir/"guard.failure", ["mv.i2.loss.1", s.RUN, "proxy", self.clock(), [1, 0], [0, 0], 1, 1])
        self.assertTrue(setup.reconstruct(self.lock, self.series).hold)

    def test_proxy_capture_absent(self):
        entered = tr.Entered.entered
        self.slot = s.PRESSURE
        from i2 import plan
        from i2.entry import release, timeline
        self.d = timeline.deadlines(self.slot, tr.B)
        h = s.handoff(self.slot.profile)
        self.lock = release.Interlock(plan.Context(self.slot, s.RUN, tr.B, self.dir), tr.MANIFEST, self.d,
                                      self.series, self.clock, h)
        (self.dir/"handoff.json").write_bytes(h)
        self.ready_all = lambda: tr.Qualified.ready_all(self)
        self.raw = h
        self.assertTrue(any(x[0] == "proxy" for x in entered(self).blocking))

    def test_forked_ledger(self):
        # A sealed caller-side ledger cannot be replaced by a child-side copy.
        from i2.capture.storage import Storage, Remaining
        import os
        self.close()
        storage = Storage()
        storage.quota(Remaining(), *s.host())
        docs = live.reserve(storage, self.slot, s.RUN, s.shares(self.slot))
        from i2.entry import ledger
        owner = ledger.Owner(self.lock.ctx, 1, storage, series.release_check(storage, Remaining(), s.host),
                             docs, 1 << 20)
        pid = os.fork()
        if not pid:
            try:
                prepared = s.synthetic()(self.lock.ctx, 1)
                owner.client.call("archive", manifest=prepared.attempt.manifest_sha256,
                                  documents={k: v.hex() for k, v in prepared.documents.items()})
                owner.client.quota()
                for role, x in sorted(docs.items()):
                    owner.client.extend_native(role, x["media_B"])
            except Exception:
                os._exit(1)
            os._exit(0)
        owner.serve()
        self.assertEqual(os.waitpid(pid, 0)[1], 0)
        recovered = ledger.recover(self.lock.ctx, 1, owner.history.prev)
        self.assertEqual(storage.inventory.hexdigest(), recovered.inventory.hexdigest())
        self.assertEqual(storage.pending["relay"], docs["relay"]["media_B"])
