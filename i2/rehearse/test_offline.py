"""Use isolated Python under TMPDIR. Nothing here dispatches or binds a port."""
from contextlib import redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import i2_run
from i1 import guard, pins
from i1.common import decode, encode
from i2.entry import authority, deployment, live, runner
from i2.tests.entry import test_freeze as fixture
from . import LABEL, driver, operator, seed, summary, workspace as w


class Offline(unittest.TestCase):
    def setUp(self):
        self.base = Path(tempfile.mkdtemp(prefix="offline-rehearse-")).resolve()
        self.case = w.Case("lifecycle_A", self.base, "test")
        self.enterContext(patch.object(socket.socket, "bind", side_effect=AssertionError("bind")))
        self.enterContext(patch.object(os, "fork", side_effect=AssertionError("fork")))
        self.enterContext(patch.object(runner, "dispatch", side_effect=AssertionError("dispatch")))
        self.enterContext(patch.object(live, "attempt", side_effect=AssertionError("launch")))

    def test_plan(self):
        with patch.object(subprocess, "Popen", side_effect=AssertionError("process")):
            for case in w.CASES:
                with self.subTest(case=case), redirect_stdout(StringIO()) as out:
                    driver.main(["--plan", "--checkout", str(pins.REPO), "--base", str(self.base),
                                 "--case", case, "--tag", "demo"])
                    plan = json.loads(out.getvalue())
                    self.assertEqual(plan["ports"], list(guard.PORTS))
                    self.assertEqual(plan["label"], LABEL)
                    self.assertEqual(plan["required_free_B"], w.FLOOR+plan["bound_B"])
                    self.assertEqual(plan["actions"][0][0], "comparison_step" if case == "comparison"
                                     else "udp_suite" if case.startswith("udp_") else "readiness_row")
            self.assertFalse(list(self.base.iterdir()))

    def test_root_refusals(self):
        for tag in ("../outside", "/", "/absolute", "..", "id/x", ""):
            with self.assertRaises(ValueError):
                w.Case("lifecycle_A", self.base, tag).check_new()
        alias = self.base/"alias"
        alias.symlink_to(self.base)
        for base in (Path("relative"), self.base/"..", alias, alias/"alias", w.W1,
                     Path("/home/yjlee/Skew_offsync/i2_series_TEST/new")):
            with self.assertRaises(ValueError):
                w.Case("lifecycle_A", base, "demo").check_new()
        self.case.home.symlink_to(self.base/"missing")
        with self.assertRaisesRegex(ValueError, "existing"):
            self.case.check_new()
        (self.base/"STOP.now").touch()
        with self.assertRaisesRegex(ValueError, "veto"):
            w.Case("comparison", self.base, "another").check_new()

    def test_exclusive_and_disk(self):
        with w.single_case(), self.assertRaises(BlockingIOError), w.single_case():
            self.fail("two cases")
        for name in w.CASES:
            case = w.Case(name, self.base, "disk")
            needed = w.FLOOR+case.bound
            with patch.object(w.shutil, "disk_usage", return_value=SimpleNamespace(free=needed-1)):
                with self.assertRaisesRegex(ValueError, "disk floor"):
                    w.Scratch(case)
                self.assertFalse(case.home.exists())
            with patch.object(w.shutil, "disk_usage", return_value=SimpleNamespace(free=needed)):
                self.assertEqual(case.capacity(), needed)
        scratch = w.Scratch(self.case)
        with self.assertRaisesRegex(ValueError, "existing"):
            w.Scratch(self.case)
        scratch.root.mkdir()
        with self.assertRaisesRegex(ValueError, "existing series"):
            seed.Session(scratch)
        with self.assertRaisesRegex(ValueError, "scratch allocation"):
            seed.Session(self.base)

    def test_assessment(self):
        with (self.base/"w8.review.rows").open("xb") as f:
            for i, status in enumerate(("unknown", "fault", "verified", "pending", "NA"), 1):
                f.write(encode([i, 100, "W5", dict(kind="Check", status=status, hook_id="hook")]))
        (self.base/"relay.stderr").write_text("participant diagnostic")
        out = {}
        summary.assessment(self.base, out)
        self.assertEqual([x["seq"] for x in out["w5"]["nonpassing_checks"]], [1, 2, 4])
        self.assertEqual(summary.stderr_files(self.base)["relay.stderr"]["tail"], "participant diagnostic")

    def test_read_only_fixtures(self):
        ready = w.RUNS/"i2_ready"
        for case, path in (("lifecycle_A", ready/"tmp_s1_diag/copy"),
                           ("lifecycle_B", ready/"tmp_q11wall/synthetic/expected-wall/series")):
            out = summary.collect(path, w.Case(case, self.base, "fixture"), {})
            self.assertFalse(any(a["errors"] for a in out["attempts"]))
            a = out["attempts"][0]
            self.assertTrue(a["guard_end"]["clean"])
            self.assertGreater(a["margins_us"]["reap"], 0)
            self.assertGreater(a["sampled_sum_peak_B"], 0)
            if case == "lifecycle_A":
                self.assertEqual(out["ladder"]["next"], ("hold", 3))
                self.assertEqual(a["role_exits"]["relay"]["status"], 1)
                self.assertEqual([(x["actor"], x["kind"], x["message"], x["blocking"]) for x in a["issues"]], [
                    ("relay", "service", "post-entry terminal", False),
                    ("shared", "service", "post-entry terminal", False),
                    ("relay", "fault", "unexplained exit", True),
                    ("relay", "gap", "native settlement", True),
                    ("launcher", "gap", "W4 settlement", True)])
                self.assertEqual(a["pending_native_B"], {"relay": 620756992})
                self.assertIsNone(a["w5"]["verdict"])
            else:
                self.assertEqual(out["ladder"]["next"], ("review", 4))
                self.assertEqual(out["lifecycle_active_margin_us"], 66344705)
                self.assertEqual(a["w5"]["verdict"], "CLEAN")
                self.assertFalse(a["issues"] or out["attempts"][1]["issues"])
            folder = self.base/case
            folder.mkdir()
            summary.write(folder, out)
            self.assertEqual(decode((folder/"summary.json").read_bytes())["label"], LABEL)
            self.assertIn(LABEL, (folder/"summary.md").read_text())
            print("fixture diagnostics", folder, flush=True)

    def test_partial_failure(self):
        out = dict(dispatches=[], errors=[], ports_before=None, ports_after=None)
        scratch = w.Scratch(self.case)
        with w.single_case() as lock, patch.object(seed, "preflight", side_effect=ValueError("preflight failure")):
            operator.execute(scratch, out, lock=lock)
        self.assertEqual(out["exit"], 1)
        self.assertIsNone(out["ports_before"])
        self.assertIn("preflight failure", out["errors"][0])
        summary.write(scratch.home, out)
        self.assertTrue((scratch.home/"summary.md").exists())

    def _inventory(self):
        # Match the existing deployment suite's inert committed source fixture.
        repo = self.base/"build"
        repo.mkdir()
        fixture.tree(repo)
        for subdir in seed.freeze.SOURCES:
            (repo/subdir).mkdir(exist_ok=True)
        (repo/"i2/entry").mkdir()
        (repo/"i2/entry/records.py").write_text("# instrumentation")
        fixture.git(repo, "add", "i2/entry/records.py")
        fixture.git(repo, "commit", "-q", "-m", "fixture instrumentation")
        (repo/"target/quinn").rename(repo/"target/quinn-proto-0.11.13")
        self.enterContext(patch.object(pins, "REPO", repo))
        self.enterContext(patch.object(subprocess, "check_output", return_value="fixture version"))

    def test_lifecycle_job(self):
        self._inventory()
        s = seed.Session(w.Scratch(w.Case("lifecycle_B", self.base, "b"))).prepare()
        self.assertEqual(s.ladder.ledger().next(), ("start", 3, 1))
        self.assertEqual(len(s.grants), 4)
        args = i2_run.parse(s.arguments("readiness_row", "row-3"))
        self.assertEqual(i2_run.gates(args), s.identity)
        with patch.object(operator.q11_operator, "chain",
                          return_value=dict(status="HOLD", reason="sentinel")) as chain:
            with w.single_case() as lock, self.assertRaisesRegex(ValueError, "sentinel"):
                operator.Operator(s, {}, operator.Stop(), lock).run()
            self.assertEqual([step[2] for step in chain.call_args.args[0].steps], list(s.grants.values())[:3])
        alias = self.base/"unrelated"
        alias.mkdir()
        s.root = alias
        with self.assertRaisesRegex(ValueError, "scratch"):
            s.issue("readiness_row", "row-3", "must refuse")
        self.assertFalse(list(alias.iterdir()))

    def test_postflight_after_interruption(self):
        self._inventory()
        scratch = w.Scratch(self.case)
        out = dict(dispatches=[], errors=[], ports_before=None, ports_after=None)
        with w.single_case() as lock, patch.object(guard, "ports_free") as probe, \
                patch.object(operator.Operator, "run", side_effect=ValueError("interrupted")):
            operator.execute(scratch, out, lock=lock)
        self.assertEqual([call.args[0][0] for call in probe.call_args_list], list(guard.PORTS)*2)
        self.assertEqual(out["exit"], 1)
        self.assertEqual(out["ports_after"], "free")
        self.assertEqual(out["ladder"]["next"], ("start", 3, 1))

    def test_child_command_and_lock(self):
        self._inventory()
        session = seed.Session(w.Scratch(self.case)).prepare()
        out = dict(dispatches=[])
        with w.single_case() as lock, patch.object(subprocess, "Popen") as launch:
            op = operator.Operator(session, out, operator.Stop(), lock)
            with patch.object(op, "_wait", return_value=2):
                self.assertEqual(op.invoke("readiness_row", "row-3"), 2)
            self.assertEqual(launch.call_args.kwargs["pass_fds"], (lock,))
            self.assertEqual(launch.call_args.kwargs["cwd"], pins.REPO)
            self.assertIn("I2_CONTROLLER", launch.call_args.kwargs["env"])
            argv = launch.call_args.args[0]
            self.assertEqual(argv[1:3], ["-B", "-I"])
            self.assertEqual(i2_run.gates(i2_run.parse(argv[argv.index("readiness_row"):])), session.identity)
        self.assertEqual(out["dispatches"][0]["exit"], 2)

    def test_every_start_through_adoption(self):
        self._inventory()
        s = seed.Session(w.Scratch(w.Case("comparison", self.base, "first")))

        def bind(action, target, sha, permission=None):
            args = [action, "--target", target, "--root", str(s.root), "--attempt", "1",
                    "--inputs", s.inputs, "--authorization", sha]
            if permission:
                args.extend(["--permission", permission])
            parsed = i2_run.parse(args)
            self.assertEqual(i2_run.gates(parsed), s.identity)
            return deployment.bind(parsed, s.identity)

        # Check all ten legal start prefixes before the fixture advances each.
        original = s.ladder.begin
        starts = []

        def begin(n, attempt, sha, *args):
            self.assertEqual(s.ladder.ledger().next(), ("start", n, 1))
            bound = bind("udp_suite" if w.udp(n) else "readiness_row", f"row-{n}", sha)
            self.assertEqual(bound.ports, guard.PORTS)
            if w.udp(n):
                self.assertTrue(callable(bound.capture))
            else:
                self.assertTrue(callable(bound.prepare))
                live.admit(w.slot(n))
            starts.append(n)
            return original(n, attempt, sha, *args)

        with patch.object(s.ladder, "begin", begin):
            s.prepare()
        self.assertEqual(starts, list(range(3, 13)))
        for n in (5, 7, 8):
            result = summary.suite_result(s.root, n, s.ladder.ledger().results[n][-1])
            self.assertTrue(all(x["exit"] == 0 and x["work_margin_us"] > 0 for x in result["stages"].values()))
            self.assertEqual(result["outcome"]["status"], "passed")
        self.assertEqual(s.ladder.ledger().next(), ("adopted", s.inputs))
        args = i2_run.parse(s.arguments(*next(s.case.actions())))
        self.assertEqual(deployment.bind(args, i2_run.gates(args)).permission, s.permission)
        self.assertFalse((s.root/"authority/consumed"/args.authorization).exists())
        for f in (s.root/"authority").glob("*.json"):
            a = authority.load(s.root, f.stem)
            self.assertEqual(a.issuer, "rehearsal")
            doc = s.root/"reviews"/f"scratch-{a.action}-{a.target}.json"
            self.assertEqual(decode(doc.read_bytes())["label"], LABEL)
        out = summary.collect(s.root, s.case, {})
        self.assertEqual(out["actual_media_us"], 0)
        self.assertEqual(out["cursor"]["index"], 0)
        print("all start bindings and scratch adoption", s.root, flush=True)
