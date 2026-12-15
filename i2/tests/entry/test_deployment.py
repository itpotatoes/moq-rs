"""B10. Intercept the last dispatch before any authorized operation."""
import contextlib
import io
from dataclasses import replace
import shutil
from unittest import TestCase
from unittest.mock import patch

import i2_run
from i1 import pins
from i1.common import digest, encode, now
from i2 import cursor, plan
from i2.entry import authority, freeze, readiness, runner
from i2.tests.entry import support as s, test_freeze as fixture


class Deployment(TestCase):
    def setUp(self):
        tmp, self.root, self.series = s.series()
        self.addCleanup(shutil.rmtree, tmp)
        repo = tmp/"build"
        repo.mkdir()
        self.recipe = fixture.tree(repo)
        self.recipe.pop("folders")
        for subdir in freeze.SOURCES:
            (repo/subdir).mkdir(exist_ok=True)
        (repo/"i2/entry").mkdir()
        (repo/"i2/entry/records.py").write_text("# instrumentation")
        fixture.git(repo, "add", "i2/entry/records.py")
        fixture.git(repo, "commit", "-q", "-m", "fixture instrumentation")
        self.recipe["git_head"] = fixture.git(repo, "rev-parse", "HEAD")
        self.recipe["reviews"]["sub_lock"] = pins.PLAN/"I2/readiness/SUB_START_LOCK.md"
        self.enterContext(patch.object(pins, "REPO", repo))
        self.pin = self.generate("candidate")
        self.builder = s.Builder(self.root, self.series.stable_id)
        grant = self.builder.grant
        self.builder.grant = lambda a, t, n=1, inputs=None: grant(a, t, n, inputs or self.pin)
        start = self.builder.start
        self.builder.start = lambda row, n=1: start(row, n, self.pin)
        self.builder.ladder.initialize()
        self.builder.offline(1, 2)
        self.bound = None

    def generate(self, name):
        directory = self.root/name
        directory.mkdir()
        sha = freeze.generate(pins.REPO, directory/"inventory.json", **self.recipe)
        self.enterContext(patch.object(s, "INPUTS", sha))
        # Builder helper's default inputs were evaluated at import time.
        return sha

    def call(self, action="readiness_row", target="row-3", *, number=1, pin=None,
             auth=None, permission=None, ok=False):
        pin = pin or self.pin
        auth = auth or self.builder.grant(action, target, number, pin)
        argv = [action, "--root", str(self.root), "--inputs", pin, "--authorization", auth,
                "--target", target, "--attempt", str(number)]
        if permission:
            argv += ["--permission", permission]
        def state():
            return sorted((str(p.relative_to(self.root)), p.read_bytes() if p.is_file() else None)
                          for p in self.root.rglob("*"))
        before = state()
        with patch.object(runner, "dispatch", return_value={"next": ("sentinel",)}) as dispatch, \
                patch("i2.entry.live.attempt") as attempt, patch("os.fork") as fork, \
                contextlib.redirect_stderr(io.StringIO()) as err:
            result = i2_run.main(argv)
        self.assertEqual(state(), before, "gate mutated authority or history")
        fork.assert_not_called()
        attempt.assert_not_called()
        self.assertEqual(dispatch.call_count, int(ok), err.getvalue())
        self.assertEqual(result, 0 if ok else i2_run.REFUSED, err.getvalue())
        if ok:
            self.bound = dispatch.call_args.args[2]
            self.assertIsInstance(self.bound, runner.Bindings)
        return auth

    def test_candidate(self):
        self.call(ok=True)
        b = self.bound
        for role in plan.topology(s.LIFE):
            self.assertEqual(b.command(role), [str(self.recipe["executables"]["i1_role"])])
        with self.assertRaises(ValueError):
            b.command("proxy")
        self.assertTrue(callable(b.replay) and callable(b.prepare))
        ctx = plan.Context(s.LIFE, s.RUN, 1000, self.root/s.RUN)
        self.assertEqual(b.prepare(ctx, 1), plan.prepare(ctx, 1, self.series.preflight_sha256,
            self.series.build_sha256, self.recipe["commands"]))
        self.assertEqual(b.barrier_sha256, freeze._file(self.recipe["executables"]["i1_role"]))

    def test_refuse(self):
        self.call(auth="0"*64)
        self.call(pin="0"*64)
        self.call(number=2)
        self.call(target="row-4")
        self.call(action="udp_suite")
        self.call(action="readiness_review")
        self.call(action="comparison_step")
        self.call(ok=True)
        for path in (self.recipe["executables"]["i2_proxy"], self.recipe["executables"]["i1_role"],
                     self.recipe["preparations"]["quinn"]/"src/lib.rs",
                     self.root/"candidate/inventory.json", pins.REPO/"i2_run.py"):
            with self.subTest(file=path):
                raw = path.read_bytes()
                try:
                    path.write_bytes(raw+b"x")
                    self.call()
                    if path.name == "i2_proxy":
                        path.unlink()
                        self.call()
                finally:
                    path.write_bytes(raw)
                    if path.name == "i2_proxy":
                        path.chmod(0o755)
        with patch.object(pins, "PLAN", self.root):
            self.call()
        old = self.builder.grant("readiness_row", "row-3", 1, self.pin)
        grant = authority.load(self.root, old)
        self.call(auth=authority.record(self.root, replace(grant, not_after_us=1)))
        authority.consume(self.root, old, action=grant.action, target=grant.target, attempt=1,
                          series_id=self.series.stable_id, inputs_sha256=self.pin)
        self.call(auth=old)
        authority.veto(self.root, "stop", "student")
        self.call()

    def test_udp(self):
        self.builder.through(4, first=3)
        self.call("udp_suite", "row-5", ok=True)
        self.assertTrue(callable(self.bound.capture) and callable(self.bound.platform))
        self.assertEqual(len(self.bound.protocol), 64)

    def test_comparison(self):
        # Only prior ladder transitions are synthetic. Use actual verification,
        # adoption and W1 reservation checks at the final command boundary.
        from i2.link import protocol
        proxy = self.recipe["executables"]["i2_proxy"]
        def handoff(row):
            from i2.link import suite
            profile = readiness.ROWS[row-1].slot.profile
            pin = digest(encode(protocol.protocol(profile, proxy, pins.REPO/"i2/entry/records.py", pins.REPO/"i2_run.py")))
            with patch.object(s, "PROTOCOL", pin), patch.object(suite, "verify_stage", side_effect=s.stage_verifier(row)):
                self.builder.suite(row)
                self.builder.handoff(row)
        for n in range(3, 14):
            if n in (5, 7, 8):
                handoff(n)
            else:
                self.builder.through(n, first=n)
        final = self.generate("freeze")
        call = self.builder.grant
        cur = cursor.Cursor(self.series).status()
        slot = cur.next_slot
        args = ("comparison_step", slot.stable_id)
        auth = call(*args, 1, final)
        review = authority.load(self.root, auth).review_sha256
        p = cursor.Permission(self.series.stable_id, cur.head, slot.stable_id, 1, s.RUN, now()+60_000_000,
                              review, False)
        folder = self.root/"permissions"
        folder.mkdir()
        def check(p, ok=False):
            path = folder/(p.stable_id+".json")
            if not path.exists():
                path.write_bytes(p.dumps())
            self.call(*args, pin=final, auth=auth, permission=p.stable_id, ok=ok)
        check(p)
        self.builder.ladder.adopt(call("readiness_review", "adoption", 1, final), final)
        self.call(*args, pin=final, auth=auth)
        for edit in (dict(veto=True), dict(previous="0"*64), dict(launch_us=1), dict(number=2),
                     dict(review_sha256="b"*64), dict(run="0000000000000001")):
            check(replace(p, **edit))
        with patch("i2.link.suite.verify_stage", side_effect=s.stage_verifier(7)):
            check(p, True)
        self.assertEqual(self.bound.permission, p)
        self.assertEqual(self.bound.command("proxy"), [str(proxy)])
