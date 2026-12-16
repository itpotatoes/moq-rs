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
             auth=None, permission=None, ok=False, injected=None):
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
            result = i2_run.main(argv, bindings=injected)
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

    def test_binding_dispatch(self):
        # Exercise both production routes with a real candidate. Even a
        # dispatch that refuses with exactly the normal status must be seen.
        for action, target in (("udp_suite", "row-3"), ("readiness_row", "row-4"),
                               ("readiness_row", "row-3")):
            valid = (action, target) == ("readiness_row", "row-3")
            auth = self.builder.grant(action, target, 1, self.pin)
            argv = [action, "--root", str(self.root), "--inputs", self.pin,
                    "--authorization", auth, "--target", target, "--attempt", "1"]
            def snapshot():
                return {p.relative_to(self.root): p.read_bytes() if p.is_file() else None
                        for p in self.root.rglob("*")}
            before = snapshot()
            with patch.object(runner, "dispatch", side_effect=runner.Refused("row order")) as dispatch, \
                    contextlib.redirect_stderr(io.StringIO()):
                status = i2_run.main(argv)
            self.assertEqual(status, i2_run.REFUSED)
            self.assertEqual(snapshot(), before)
            self.assertFalse((self.root/"authority"/"consumed"/auth).exists())
            self.assertEqual(dispatch.call_count, int(valid))
            if valid:
                bound = dispatch.call_args.args[2]
                self.assertIsInstance(bound, runner.Bindings)
                self.assertEqual(bound.command("v0"), [str(self.recipe["executables"]["i1_role"])])
                self.assertTrue(callable(bound.prepare) and callable(bound.replay))
                self.assertIsNone(bound.capture)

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
        grant = self.call("udp_suite", "row-5", ok=True)
        self.assertTrue(callable(self.bound.capture) and callable(self.bound.platform))
        self.assertEqual(len(self.bound.protocol), 64)
        # Exercise the actual post-reservation callback with a dispatch
        # sentinel. Only this synthetic valid history spends a test grant.
        from i1.launch import immutable
        from i2 import schema as c
        from i2.link import suite
        from i2.tests.link.fixtures import mock_platform
        run = self.builder.run()
        self.builder.ladder.begin(5, 1, grant, self.pin, run, self.builder.clock)
        root = self.root/"udp"
        root.mkdir()
        att = c.Attempt(readiness.ROWS[4].slot, 1, run, self.pin)
        g = suite.Grant(root, att, self.bound.protocol, grant, None, now())
        suite.reserve(g, platform=mock_platform)
        immutable(g.path/"started", dict(at=now(), event=g.event(None, "started")))
        stage = "light"
        path = g.path/stage
        path.mkdir()
        immutable(g.path/"light.intent", dict(at=now(), event=g.event(stage, "started")))
        with patch("i2.entry.deployment.udp_stage") as sentinel:
            self.bound.capture(stage, path, g.work_deadline)
            sentinel.assert_called_once_with(self.recipe["executables"]["i2_proxy"], stage, path,
                                             g.work_deadline, att, self.bound.protocol)
            sentinel.reset_mock()
            with self.assertRaises(ValueError):
                self.bound.capture(stage, path, g.work_deadline+1)
            authority.veto(self.root, "stop", "student")
            with self.assertRaises(ValueError):
                self.bound.capture(stage, path, g.work_deadline)
            sentinel.assert_not_called()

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
        p = cursor.Permission(self.series.stable_id, cur.head, slot.stable_id, 1, s.RUN, now()+120_000_000,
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

    def test_injected_candidate(self):
        (pins.REPO/"target/release/i2_proxy").write_bytes(b"drift")
        self.call(injected=runner.Bindings(s.command, s.synthetic(), ports=()))

    def test_direct_drift(self):
        from types import SimpleNamespace
        self.builder.through(4, first=3)
        sha = self.call("udp_suite", "row-5", ok=True)
        args = SimpleNamespace(action="udp_suite", target="row-5", attempt=1, authorization=sha, inputs=self.pin)
        self.recipe["executables"]["i2_proxy"].write_bytes(b"drift")
        with patch.object(runner, "admitted", side_effect=AssertionError("reached storage")) as admitted, \
                self.assertRaises(runner.Refused):
            runner.dispatch(args, self.series, self.bound)
        admitted.assert_not_called()
        self.assertFalse((self.root/"authority"/"consumed"/sha).exists())

    def test_review_without_archive(self):
        self.builder.media(3, review=False)
        self.call("readiness_review")

    def test_unverified_review(self):
        from i2.entry import review
        from i2 import schema as c
        from i2.validity import scope
        self.builder.media(3, review=False)
        ladder = self.builder.ladder
        run = ladder.ledger().results[3][-1]["run"]
        att = c.Attempt(readiness.ROWS[2].slot, 1, run, "cd"*32)
        path = ladder.path/"row-3"/run
        path.mkdir(parents=True)
        with patch.object(review, "verify", s.synthetic_review), self.assertRaises((ValueError, OSError)):
            ladder.assess(3, "e"*64, self.pin, s.Replayed(att), {scope():"valid"}, self.builder.clock)
        self.assertFalse(list(path.iterdir()), "invalid permission spent review storage")

    def test_injected_dispatch(self):
        from types import SimpleNamespace
        from i2.entry import deployment
        for action, target in (("comparison_step", cursor.Cursor(self.series).status().next_slot.stable_id),
                               ("readiness_row", "row-3")):
            auth = self.builder.grant(action, target, 1, self.pin)
            argv = [action, "--root", str(self.root), "--inputs", self.pin,
                    "--authorization", auth, "--target", target, "--attempt", "1"]
            if action == "comparison_step":
                argv += ["--permission", "a"*64]
            bound = runner.Bindings(s.command, s.synthetic(), ports=())
            with patch.object(runner, "dispatch", return_value=dict(next=())) as dispatch, \
                    contextlib.redirect_stderr(io.StringIO()):
                rc = i2_run.main(argv, bindings=bound)
            valid = action == "readiness_row"
            self.assertEqual((dispatch.call_count, rc), (int(valid), 0 if valid else i2_run.REFUSED))
            if valid:
                self.assertTrue(dispatch.call_args.args[2] is bound, "injected adapter changed")
            self.assertFalse((self.root/"authority"/"consumed"/auth).exists())
        args = SimpleNamespace(action=action, target=target, inputs=self.pin, attempt=1, authorization="e"*64)
        with self.assertRaises(runner.Refused):
            runner.verified(args, self.series)

    def test_review_route(self):
        from i2.entry import review
        self.builder.media(3, review=False)
        auth = self.builder.grant("readiness_review", "row-3", 1, self.pin)
        args = ["readiness_review", "--root", str(self.root), "--inputs", self.pin,
                "--authorization", auth, "--target", "row-3", "--attempt", "1"]
        with patch.object(review, "sources") as sources, patch.object(runner, "dispatch",
                return_value=dict(next=())) as dispatch, contextlib.redirect_stderr(io.StringIO()):
            rc = i2_run.main(args)
        self.assertEqual((rc, sources.call_count, dispatch.call_count), (0, 1, 1))
        self.assertEqual(sources.call_args.args[1:3], (s.LIFE, 1))
        self.assertFalse((self.root/"authority"/"consumed"/auth).exists())


class UDP(TestCase):
    def test_reap(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from subprocess import CompletedProcess, DEVNULL
        from i2.entry import deployment
        from i2.tests.link.fixtures import attempt, PIN
        from i2 import schema as c
        # ff6595a, i2_proxy/udp.rs via udp_tests.rs stage_child, Step.light.
        att = attempt()
        ports = [47810, 47811, 47812]
        arms = [dict(at=20500000, drops=0, inode=20500000+p, overflow=1,
                     port=p, readback=8388608, requested=4194304) for p in ports]
        data = dict(header=c.Header.for_attempt(att, "proxy.light").as_dict(), pin=PIN,
                    start=20500000, stop=22385000, through=22385000, process="14cf6b39cb2d4720",
                    rows=dict(proxy=369, rx=60, tx=60), lost=0, truncated=0, eagain=True,
                    sockets=[[a,[a["inode"],0,22385000]] for a in arms])
        binary = Path("/inert/i2_proxy")
        for change, code in (({}, 1), ({"header":{}}, 0), ({"exit":0}, 0), ({"lost":1}, 0),
                             ({"eagain":False}, 0), ({"pin":"a"*64}, 0), ({"process":""}, 0),
                             ({"sockets":[]}, 0), ({}, 0)):
            with self.subTest(change=change, code=code), TemporaryDirectory() as tmp:
                path = Path(tmp)/"light"
                path.mkdir()
                result = CompletedProcess([], code, encode(dict(data, **change)), b"refused")
                with patch.object(deployment, "now", return_value=20000000), \
                        patch.object(deployment.subprocess, "run", return_value=result) as proc, \
                        self.assertRaises(ValueError):
                    # Even canonical stdout alone must fail without settings and shards.
                    deployment.udp_stage(binary, "light", path, 64500000, att, PIN)
                proc.assert_called_once_with([str(binary), "--i2-udp", "light", "64500000"],
                    cwd=path, stdin=DEVNULL, capture_output=True, check=False, timeout=44.5)
                self.assertFalse((path/"capture").exists())
