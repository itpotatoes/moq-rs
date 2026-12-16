"""156-slot runner: adoption, ceilings, Q13 storage, authorization binding, W5 binding, veto."""
from pathlib import Path
import shutil
from types import SimpleNamespace
import unittest

from i1.checker import Issues
from i2 import cursor, order, schema as c
from i2.capture.storage import Caps, RESERVE, Remaining, Storage
from i2.entry import authority, readiness, series, timeline
from i2.entry.authority import Authorization
from i2.entry.setup import Audit
from i2.validity import EntryFacts, scope
from i2.tests.entry import support as s

HOST = lambda: (10**15, 8 << 30, 1 << 30)   # noqa: E731  free, available, rss
ENTERED = EntryFacts("yes", False, False, False, True)
RETRY = EntryFacts("no", True, True, True, True)
GUARD = dict(clean=True, sampler=True, stop=None, reaped=[], reason="exit", fault=None)


def small(slot):
    """Test-only synthetic admission: every media role 1 MiB, far inside M."""
    from i2 import plan
    from i2.entry.supervisor import MEDIA
    roles = [r for r in plan.topology(slot) if r in MEDIA]
    return dict(native={r: dict(rows=1, bound_B=1 << 20, budget_B=1 << 20, media_B=1 << 20) for r in roles}, other={},
                total_B=len(roles) << 20, cap_B=series.CAPS.media, headroom_B=0)


def fake(facts=ENTERED, checks=None, through=True, guard=GUARD):
    """An attempt callback without processes: primary evidence as the audit
    would reconstruct it. The disposition is never supplied by it."""
    seen = {}

    def run(reservation, storage, rest, authorization, reservations):
        p, ctx = reservation.permission, reservation.context
        att = c.Attempt(ctx.slot, p.number, p.run, "cd"*32)
        d = timeline.deadlines(ctx.slot, p.launch_us)
        roles = ("relay", "shared", "v0", "v1", "v2")
        ends = ({r: s.generated(r, 420, d.t0) for r in roles} if facts.entry == "yes"
                else {})
        audit = Audit(facts, None if facts.entry == "yes" else "readiness", Issues(),
                      spawned={r: (1, 1, 1) for r in roles}, ends=ends)
        seen.update(authorization=authorization, reservations=reservations, storage=storage)
        return att, d, audit, dict(guard), SimpleNamespace(seal_sha256="33"*32)
    run.seen = seen

    def replay(reservation, att, audit, journal):
        return s.Replayed(att, checks), {scope(): "valid"}
    return run, replay



def setUpModule():
    from i2.tests.entry.support import synthetic_inventory
    synthetic_inventory()


class Series(unittest.TestCase):
    def setUp(self):
        tmp, self.root, self.series = s.series()
        self.addCleanup(shutil.rmtree, tmp)
        self.b = s.Builder(self.root, self.series.stable_id)
        self.b.ladder.initialize()
        self.n = 0

    def adopt(self):
        self.b.through(13)
        _, self.inputs = self.b.adopt()
        return self.inputs

    def permission(self, runner, veto=False, inputs=None):
        state = runner.cursor.status()
        self.n += 1
        slot = order.comparison()[state.index].slot
        review = f"{self.n+1000:064x}"
        p = cursor.Permission(self.series.stable_id, state.head, slot.stable_id, state.number,
                              f"{self.n+1000:016x}", 1_000+self.n*110_000_000, review, veto)
        sha = authority.record(self.root, Authorization("comparison_step", self.series.stable_id, slot.stable_id,
                                                        state.number, inputs or getattr(self, "inputs", s.INPUTS),
                                                        review, "coordinator", 0, 2**63))
        return p, sha

    def step(self, runner, p, sha, attempt=None, replay=None, host=HOST, inputs=None, **kw):
        run, rep = fake() if attempt is None else (attempt, replay)
        clock = s.Clock(p.launch_us-60_250_000)

        def measured(*args):
            value = run(*args)
            clock.t = p.launch_us+40_000_000
            return value

        from unittest.mock import patch
        with patch("i2.entry.review.verify", s.synthetic_review):
            return runner.step(p, sha, inputs or self.inputs, measured, host, rep, clock=clock,
                               admission=kw.pop("admission", small), **kw)

    def spent(self, sha):
        return (self.root/"authority"/"consumed"/sha).exists()

    def test_ceilings(self):
        self.assertEqual(series.ceilings(), dict(slots=156, references=18, tries=468, scheduled_s=2184,
                                                 readiness_s=62, total_s=2246))
        self.assertEqual(series.CAPS, Caps(335544320, 1610612736, 536870912, 268435456))
        self.assertEqual(series.CAPS, Caps())
        self.assertEqual(Remaining((161, 0, 0), 2, 6).bound(series.CAPS), 374_064_807_936)

    def test_remaining(self):
        state = cursor.State("00"*32)
        self.assertEqual(series.remaining(state), Remaining((156, 0, 0), 0, 0))
        state.number = 2
        self.assertEqual(series.remaining(state), Remaining((155, 1, 0), 0, 0))
        state.index, state.number = 155, 3
        self.assertEqual(series.remaining(state), Remaining((0, 0, 1), 0, 0))
        state.stopped = "veto"
        self.assertEqual(series.remaining(state), Remaining((0, 0, 0), 0, 0))

    def test_tries_left(self):
        """LD F20: only executable starts count."""
        state = cursor.State("00"*32)
        self.assertEqual(series.tries_left(state), 468)
        state.index = 1
        self.assertEqual(series.tries_left(state), 465, "tries left after one entry overstated")
        state.number = 3
        self.assertEqual(series.tries_left(state), 463)
        state.index = 156
        self.assertEqual(series.tries_left(state), 0, "a completed series still reports tries")
        state.index, state.stopped = 0, "setup_exhausted"
        self.assertEqual(series.tries_left(state), 0, "a stopped series still reports tries")

    def test_steps(self):
        self.adopt()
        runner = series.Runner(self.series)
        p, sha = self.permission(runner)
        state = self.step(runner, p, sha)
        self.assertTrue(self.spent(sha), "a step ran without a durable spend")
        self.assertEqual((state.index, state.stopped), (1, None))
        with self.assertRaisesRegex(ValueError, "already used"):
            self.step(runner, p, sha)
        p, sha = self.permission(runner)
        run, rep = fake(RETRY)
        state = self.step(runner, p, sha, run, rep)
        self.assertEqual((state.index, state.number), (1, 2))
        p2, sha2 = self.permission(runner)
        self.assertNotEqual(p2.run, p.run)
        inv = runner.inventory()
        self.assertEqual((inv["attempts"], inv["entered"], inv["tries_left"]), (2, 1, 464))
        self.assertEqual(len(inv["unstarted"]), 154)

    def test_comparison_needs_adoption(self):
        """LD F4: no comparison start before the complete, reviewed and adopted
        readiness ladder of the same root; nothing is spent."""
        runner = series.Runner(self.series)
        p, sha = self.permission(runner)
        with self.assertRaisesRegex(ValueError, "readiness not adopted"):
            self.step(runner, p, sha, inputs=s.INPUTS)
        self.b.offline(1, status="fail")
        with self.assertRaisesRegex(ValueError, "readiness not adopted"):
            self.step(runner, p, sha, inputs=s.INPUTS)
        self.assertFalse(self.spent(sha))
        self.assertEqual(runner.cursor.status().attempted, [], "a comparison started with row 1 held")

    def test_runner_binds_w5(self):
        """LD F4: the runner replays an entered attempt through W5 itself; the
        attempt callback cannot hand back a disposition."""
        self.adopt()
        runner = series.Runner(self.series)
        p, sha = self.permission(runner)
        t = c.Check("w5_identity", c.CheckClass.TREATMENT, "manifest_or_derivative", "identity", scope(), "fault",
                    (), "stop")
        run, rep = fake(checks={c.Ref("relay", 9): t})
        state = self.step(runner, p, sha, run, rep)
        self.assertEqual((state.index, state.stopped), (0, "fault"), "a treatment fault in W5's replay advanced")
        self.assertEqual(state.results[-1].disposition.verdict, "FAULT")

    def test_inputs_are_adopted(self):
        """LD F9: every comparison step, retries included, uses the adopted inputs."""
        self.adopt()
        runner = series.Runner(self.series)
        p, sha = self.permission(runner, inputs="66"*32)
        with self.assertRaisesRegex(ValueError, "inputs are not the adopted freeze"):
            self.step(runner, p, sha, inputs="66"*32)
        self.assertFalse(self.spent(sha))

    def test_review_binding(self):
        self.adopt()
        runner = series.Runner(self.series)
        p, sha = self.permission(runner)
        other = cursor.Permission(p.series_id, p.previous, p.slot_id, p.number, p.run, p.launch_us,
                                  "99"*32, False)
        with self.assertRaisesRegex(ValueError, "review binding"):
            self.step(runner, other, sha)
        self.assertEqual(runner.cursor.status().attempted, [])
        self.assertFalse(self.spent(sha))

    def test_capacity(self):
        self.adopt()
        runner = series.Runner(self.series)
        p, sha = self.permission(runner)
        with self.assertRaisesRegex(ValueError, "insufficient capacity"):
            self.step(runner, p, sha, host=lambda: (14 << 30, 8 << 30, 1 << 30))
        self.assertEqual(runner.cursor.status().attempted, [])
        self.assertFalse(self.spent(sha), "a capacity refusal spent the step")

    def test_budget_refused_before_spend(self):
        """PY F14: insufficient S leaves the same comparison permission usable."""
        self.adopt()
        runner = series.Runner(self.series)
        p, sha = self.permission(runner)
        with s.insufficient_setup():
            with self.assertRaisesRegex(ValueError, "setup budget exceeds the setup attempt cap"):
                self.step(runner, p, sha, admission=None)
        self.assertFalse(self.spent(sha))
        self.assertEqual(runner.cursor.status().attempted, [])
        self.step(runner, p, sha, admission=None)
        self.assertTrue(self.spent(sha))

    def test_common_not_clamped(self):
        """LD F10: common bytes over the common cap refuse; they are never
        clamped so that W4 cannot see the overrun."""
        self.adopt()
        runner = series.Runner(self.series, Caps(series.CAPS.setup, series.CAPS.media, series.CAPS.suite, 4096))
        p, sha = self.permission(runner)
        calls = []
        def host():
            calls.append("capacity")
            return HOST()
        with self.assertRaises(ValueError):
            self.step(runner, p, sha, host=host)
        self.assertEqual(calls, [], "over-cap ledger reached a new quota calculation")
        self.assertFalse(self.spent(sha), "a common overrun was clamped and the step spent")

    def test_attempt_scoped_not_common(self):
        """LD F10: readiness media attempts and UDP suite tries carry their own
        caps; only series-level files count as common."""
        self.adopt()
        before = series.common_used(self.root)
        (self.root/"readiness"/"row-3").mkdir(exist_ok=True)
        run = self.root/"readiness"/"row-3"/"00000000000000a1"
        run.mkdir()
        (run/"blob").write_bytes(b"\0"*4096)
        (self.root/"udp"/"I1-pressure"/"1"/"blob").write_bytes(b"\0"*4096)
        self.assertEqual(series.common_used(self.root), before)
        (self.root/"note").write_bytes(b"\0"*4096)
        self.assertEqual(series.common_used(self.root), before+4096)

    def test_storage_cap(self):
        self.adopt()
        caps = Caps(RESERVE, RESERVE, RESERVE, 1 << 20)
        runner = series.Runner(self.series, caps)
        p, sha = self.permission(runner)
        base, rep = fake()

        def big(reservation, *args):
            (reservation.context.directory/"blob").write_bytes(b"\0"*(RESERVE+1))
            return base(reservation, *args)
        state = self.step(runner, p, sha, big, rep, admission=lambda slot: dict(small(slot), native={}))
        self.assertEqual(state.stopped, "veto_or_safety")
        self.assertIn("storage_cap", state.results[-1].deviations)

    def test_veto(self):
        self.adopt()
        runner = series.Runner(self.series)
        authority.veto(self.root, "stop the series", "student")
        p, sha = self.permission(runner)
        with self.assertRaisesRegex(ValueError, "vetoed"):
            self.step(runner, p, sha)
        v, _ = self.permission(runner, veto=True)
        state = runner.veto(v)
        self.assertEqual(state.stopped, "veto")
        self.assertIsNone(state.next_slot)

    def test_live_comparison_step(self):
        """FIXPY1 deferred 5 and residual 6: the production callback runs one
        inert attempt in the cursor-reserved directory with the pre-spend
        storage, reservations and authorization; the runner replays it."""
        from i1.common import now
        from i2.entry import runner as ladder_runner
        self.adopt()
        runner = series.Runner(self.series)
        state = runner.cursor.status()
        self.n += 1
        slot = order.comparison()[0].slot
        p = cursor.Permission(self.series.stable_id, state.head, slot.stable_id, 1, f"{self.n+1000:016x}", now()+65_000_000,
                              f"{self.n+1000:064x}", False)
        sha = authority.record(self.root, Authorization("comparison_step", self.series.stable_id, slot.stable_id,
                                                        1, self.inputs, p.review_sha256, "coordinator", 0, 2**63))
        bindings = ladder_runner.Bindings(command=s.command, prepare=s.synthetic({}, self.root), ports=())
        attempt = series.media(bindings, HOST, admission=small)
        replay = lambda reservation, att, audit, journal: (s.Replayed(att), {scope(): "valid"})
        state = runner.step(p, sha, self.inputs, attempt, HOST, replay, clock=now, admission=small)
        self.assertEqual(state.index, 0, "inert proxy or absent schedules passed")
        directory = self.root/"attempts"/p.run
        self.assertTrue((directory/"guard.end").exists() and (directory/"w8.entry.seal").exists())
        used = __import__("i1.launch", fromlist=["load"]).load(self.root/"authority"/"bootstrap"/sha)
        self.assertEqual(used["run"], p.run)
        self.assertEqual(sorted(r.stem for r in directory.glob("*.reserved")), sorted(small(slot)["native"]))
        # W8-FIXRS item 6b on the concurrent offsets: drain, then every exit by the join offset.
        from i1.records import replay as journal
        rows = []
        journal(directory/"launcher", p.run, "launcher", rows.append)
        d = timeline.deadlines(slot, next(r[4]["B"] for r in rows if r[2] == "begin"))
        self.assertEqual(d.B, p.launch_us)
        exits = [r[1] for r in rows if r[2] == "exit"]
        self.assertEqual(len([r for r in rows if r[2] == "drain"]), 1,
                         [(r[2], r[4].get("cause"), r[4].get("reason")) for r in rows])
        self.assertTrue(exits and max(exits) <= d.join, "an exit after the join offset")


class Release(unittest.TestCase):
    def test_release_check(self):
        rest = Remaining((156, 0, 0), 0, 0)
        storage = Storage(series.CAPS)
        storage.quota(rest, *HOST())
        check = series.release_check(storage, rest, HOST)
        self.assertEqual(check()["attempt_limit_B"], 12 << 30)
        self.assertEqual(storage.stage, "media")
        with self.assertRaisesRegex(ValueError, "release reservation"):
            check()
        low = series.release_check(Storage(series.CAPS), rest, lambda: (14 << 30, 8 << 30, 1 << 30))
        with self.assertRaisesRegex(ValueError, "insufficient capacity"):
            low()


if __name__ == "__main__":
    unittest.main()
