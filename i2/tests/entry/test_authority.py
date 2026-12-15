"""Authorization records, one-use consumption, veto and the refusing default entry."""
import os
from pathlib import Path
import shutil
import subprocess
import sys
import unittest

from i1.common import encode
from i2 import cursor, order
from i2.entry import authority
from i2.entry.authority import Authorization
from i2.tests.entry.support import Clock, admitting, root, shares

REPO = Path(__file__).resolve().parents[3]
INPUTS = "ee"*32
SERIES = "aa"*32


def grant(action="readiness_row", target="row-3", attempt=1, **kw):
    fields = dict(action=action, series_id=SERIES, target=target, attempt=attempt, inputs_sha256=INPUTS,
                  review_sha256="bb"*32, issuer="coordinator", issued_us=100, not_after_us=10_000)
    fields.update(kw)
    return Authorization(**fields)



def setUpModule():
    from i2.tests.entry.support import synthetic_inventory
    synthetic_inventory()


class Authority(unittest.TestCase):
    def setUp(self):
        self.root = root()
        self.addCleanup(shutil.rmtree, self.root)
        self.clock = Clock(500)

    def scope(self, **kw):
        s = dict(action="readiness_row", target="row-3", attempt=1, series_id=SERIES, inputs_sha256=INPUTS)
        s.update(kw)
        return s

    def test_consume_once(self):
        sha = authority.record(self.root, grant())
        a = authority.consume(self.root, sha, clock=self.clock, **self.scope())
        self.assertEqual(a.target, "row-3")
        with self.assertRaisesRegex(ValueError, "already used"):
            authority.consume(self.root, sha, clock=self.clock, **self.scope())
        self.assertTrue((self.root/"authority"/"consumed"/sha).exists())

    def test_scope(self):
        sha = authority.record(self.root, grant())
        for field, value in (("action", "udp_suite"), ("target", "row-4"), ("attempt", 2),
                             ("series_id", "cc"*32), ("inputs_sha256", "dd"*32)):
            with self.subTest(field), self.assertRaisesRegex(ValueError, "authorization scope"):
                authority.verify(self.root, sha, clock=self.clock, **self.scope(**{field: value}))
        self.assertFalse((self.root/"authority"/"consumed").exists())

    def test_window(self):
        sha = authority.record(self.root, grant())
        for t in (99, 10_001):
            with self.subTest(t), self.assertRaisesRegex(ValueError, "expired or premature"):
                authority.verify(self.root, sha, clock=Clock(t), **self.scope())
        authority.verify(self.root, sha, clock=Clock(10_000), **self.scope())

    def test_tampered(self):
        sha = authority.record(self.root, grant())
        path = self.root/"authority"/(sha+".json")
        os.chmod(path, 0o600)
        path.write_bytes(grant(issuer="forger").dumps())
        with self.assertRaisesRegex(ValueError, "digest mismatch"):
            authority.verify(self.root, sha, clock=self.clock, **self.scope())
        with self.assertRaises(OSError):
            authority.verify(self.root, "0"*64, clock=self.clock, **self.scope())

    def test_veto_blocks(self):
        sha = authority.record(self.root, grant())
        authority.veto(self.root, "stop", "student", self.clock)
        with self.assertRaisesRegex(ValueError, "vetoed"):
            authority.consume(self.root, sha, clock=self.clock, **self.scope())
        self.assertFalse((self.root/"authority"/"consumed").exists())


class InProcess(unittest.TestCase):
    """The same entry imported in process, so source overlays reach it."""
    def call(self, argv):
        import contextlib
        import importlib
        import io
        sys.path.insert(0, str(REPO))
        try:
            run = importlib.import_module("i2_run")
        finally:
            sys.path.remove(str(REPO))
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            rc = run.main(argv)
        return rc, err.getvalue()

    def test_refusals(self):
        tmp = root()
        self.addCleanup(shutil.rmtree, tmp)
        self.assertEqual(self.call([])[0], 2)
        series = cursor.Series(str(tmp/"series"), "11"*32, "22"*32, "33"*32,
                               __import__("i1.common", fromlist=["digest"]).digest(encode(order.document())))
        cursor.Cursor(series).initialize()
        sha = authority.record(Path(series.root), grant(series_id=series.stable_id, not_after_us=2**63))
        args = ["readiness_row", "--root", series.root, "--authorization", sha, "--inputs", INPUTS,
                "--target", "row-3", "--attempt", "1"]
        rc, err = self.call(args)
        self.assertEqual(rc, 2)
        self.assertTrue("final freeze inventory absent" in err, "freeze inventory refusal")
        # A freeze file whose digest is not the authorized inputs still refuses.
        (Path(series.root)/"freeze").mkdir()
        (Path(series.root)/"freeze"/"inventory.json").write_bytes(b"{}\n")
        rc, err = self.call(args)
        self.assertIn("does not match the inputs", err)
        rc, err = self.call(args[:-1]+["2"])
        self.assertEqual(rc, 2)
        self.assertIn("authorization scope", err)
        self.assertFalse((Path(series.root)/"authority"/"consumed").exists())


class Entry(unittest.TestCase):
    """The default entry refuses with and without arguments and creates nothing."""
    def run_entry(self, *args, cwd):
        return subprocess.run([sys.executable, "-B", str(REPO/"i2_run.py"), *args], cwd=cwd,
                              capture_output=True, text=True, timeout=120)

    def test_default_refuses(self):
        tmp = root()
        self.addCleanup(shutil.rmtree, tmp)
        out = self.run_entry(cwd=tmp)
        self.assertEqual(out.returncode, 2)
        self.assertIn("refused", out.stderr)
        self.assertEqual(list(tmp.iterdir()), [])

    def test_unrecorded_refuses(self):
        tmp = root()
        self.addCleanup(shutil.rmtree, tmp)
        series = cursor.Series(str(tmp/"series"), "11"*32, "22"*32, "33"*32,
                               __import__("i1.common", fromlist=["digest"]).digest(encode(order.document())))
        cursor.Cursor(series).initialize()
        before = sorted(p.relative_to(tmp) for p in tmp.rglob("*"))
        args = ["readiness_row", "--root", series.root, "--authorization", "f"*64, "--inputs", INPUTS,
                "--target", "row-3", "--attempt", "1"]
        out = self.run_entry(*args, cwd=tmp)
        self.assertEqual(out.returncode, 2)
        self.assertIn("refused: FileNotFoundError", out.stderr)
        sha = authority.record(Path(series.root), grant(series_id=series.stable_id, not_after_us=2**63))
        args[4] = sha
        out = self.run_entry(*args, cwd=tmp)
        self.assertEqual(out.returncode, 2)
        self.assertFalse((Path(series.root)/"readiness").exists())
        self.assertFalse((Path(series.root)/"authority"/"consumed").exists())
        args[6] = "dd"*32
        out = self.run_entry(*args, cwd=tmp)
        self.assertIn("authorization scope", out.stderr)
        after = sorted(p.relative_to(tmp) for p in tmp.rglob("*"))
        self.assertEqual(set(after)-set(before),
                         {Path("series/authority"), Path("series/authority")/(sha+".json")})


class Dispatch(unittest.TestCase):
    """With a valid synthetic authorization in a temporary root, i2_run.py
    dispatches one ladder action; inert participants come in as a function
    argument only. It never records an authorization or creates a root."""
    def series(self):
        from i2.tests.entry import support as s
        tmp, path, series = s.series()
        self.addCleanup(shutil.rmtree, tmp)
        self.b = s.Builder(path, series.stable_id)
        self.b.ladder.initialize()
        self.b.offline(1, 2)
        return path, series, self.b.ladder

    def argv(self, root_, sha, target="row-3", attempt=1, action="readiness_row", inputs=INPUTS):
        return [action, "--root", str(root_), "--authorization", sha, "--inputs", inputs,
                "--target", target, "--attempt", str(attempt)]

    def inert(self, path, **kw):
        """Inert participants and a W4 stand-in that records native charges.
        Keep each stand-in in `self.ledgers` to inspect pre-spend ordering
        independently of the release barrier."""
        from i2.entry import runner
        from i2.tests.entry import support as s
        self.ledgers = []

        def storage(*args, **kwargs):
            self.ledgers.append(s.Ledger())
            return self.ledgers[-1]
        from i2.entry.freeze import _file
        kw.setdefault("barrier_sha256", _file(Path(s.command("relay")[0]).resolve()))
        kw.setdefault("storage", storage)
        kw.setdefault("host", s.host)
        return runner.Bindings(command=s.command, prepare=s.synthetic({}, path), ports=(), **kw)

    call = staticmethod(lambda argv, **kw: run_entry(argv, **kw))

    def grant(self, series, target="row-3", attempt=1, action="readiness_row"):
        return authority.record(Path(series.root), grant(action=action, target=target, attempt=attempt,
                                                         series_id=series.stable_id, not_after_us=2**63,
                                                         review_sha256=f"{len(self.b.ladder.records())+9000:064x}"))

    def test_dispatch(self):
        import i2_run
        from i2.entry import readiness, records
        path, series, ladder = self.series()
        from i2.entry import live
        sha = self.grant(series)
        self.assertEqual(i2_run.main(self.argv(path, sha), bindings=self.inert(path)), 0)
        self.assertTrue((path/"authority"/"consumed"/sha).exists())
        [ledger_used] = self.ledgers
        expected = live.admit(readiness.ROWS[2].slot)["native"]
        self.assertEqual(ledger_used.reserved, [(r, x["budget_B"]) for r, x in expected.items()],
                         "the pre-spend native reservations were not charged exactly once")
        self.assertEqual([release for _, release in ledger_used.quotas], [False, True],
                         "no pre-spend quota on the start's ledger")
        result = [r for r in ladder.records() if r["kind"] == "result"][-1]
        self.assertEqual((result["row"], result["status"], result["entry"]), (3, "pending", "yes"))
        self.assertEqual(result["pending"], readiness.REVIEW_ITEMS)
        attempt = path/"readiness"/"row-3"/result["run"]
        self.assertTrue((attempt/"guard.end").exists() and (attempt/records.SEAL).exists())
        self.assertTrue((attempt/records.FACTS).exists(), "the audited entry facts were not made durable")
        quota = __import__("i1.launch", fromlist=["load"]).load(attempt/"release.json")["quota"]
        self.assertEqual(quota.get("attempt_limit_B"), 12 << 30, "the release readback is not the W4 release quota")
        self.assertTrue(digest_of(attempt/records.SEAL) == result["evidence_sha256"], "evidence names the W8 seal")
        self.assertEqual(ladder.state()["next"], ("review", 3))
        # Spent: the same authorization refuses, and nothing new is created.
        before = sorted(path.rglob("*"))
        self.assertEqual(i2_run.main(self.argv(path, sha), bindings=self.inert(path)), 2)
        self.assertEqual(sorted(path.rglob("*")), before)
        # A synthetic summary cannot replace sealed native witnesses for promotion to B.
        from i2 import schema as c
        from i2.tests.entry import support as s
        from i2.validity import scope

        def replay(directory, slot, number, run, seal):
            self.assertEqual((directory, seal), (attempt, result["evidence_sha256"]))
            return s.Replayed(c.Attempt(slot, number, run, "cd"*32)), {scope(): "valid"}
        review = self.grant(series, action="readiness_review")
        rc, _ = self.call(self.argv(path, review, action="readiness_review"), bindings=self.inert(path, replay=replay))
        self.assertEqual(rc, 2)
        self.assertEqual(ladder.state()["next"], ("review", 3))
        self.assertFalse((path/"authority"/"consumed"/review).exists())

    def test_proxy_row_needs_handoff(self):
        from i2.entry import runner
        path, series, ladder = self.series()
        self.b.media(3)
        self.b.media(4)
        self.b.suite(5)
        sha = self.grant(series, target="row-6")
        args = __import__("i2_run").parse(self.argv(path, sha, target="row-6"))
        with self.assertRaisesRegex(ValueError, "qualified handoff"):
            runner.dispatch(args, series, self.inert(path))
        self.assertFalse((path/"authority"/"consumed"/sha).exists())
        self.assertEqual(ladder.state()["next"], ("handoff", 5))

    def test_budget_refused_before_spend(self):
        from i2.entry import live
        from i2.tests.entry import support as s
        self.assertGreater(live.admit(s.FULL)["setup_avail_B"], 0)
        path, series, ladder = self.series()
        self.b.through(8, first=3)
        sha = self.grant(series, target="row-9")
        with s.insufficient_setup():
            rc, _ = self.call(self.argv(path, sha, target="row-9"), bindings=self.inert(path))
        self.assertFalse((path/"authority"/"consumed"/sha).exists(), "an over-budget start spent its authorization")
        self.assertEqual(rc, 2)
        state = ladder.state()
        self.assertEqual(len(state["refusals"]), 1, "the pre-spend refusal was not recorded")
        self.assertEqual(state["next"], ("start", 9, 1))
        self.assertEqual(state["refusals"][-1][:2], (9, 1))
        self.assertIn("setup budget exceeds the setup attempt cap", state["refusals"][-1][2])

    def test_w4_accepts_lifecycle(self):
        """RECORD 6: the real W4 Storage charges the lifecycle setup budgets within
        S before the spend, and the start extends them at its release barrier."""
        import i2_run
        from i2.entry import runner
        from i2.tests.entry import support as s
        path, series, ladder = self.series()
        sha = self.grant(series)
        from i2.entry.freeze import _file
        real = runner.Bindings(command=s.command, prepare=s.synthetic({}, path), host=s.host, ports=(),
                               barrier_sha256=_file(Path(s.command("relay")[0]).resolve()))
        self.assertEqual(i2_run.main(self.argv(path, sha), bindings=real), 0)
        self.assertEqual([(r["row"], r["entry"], r["status"]) for r in ladder.records() if r["kind"] == "result"], [(3, "yes", "pending")])
        attempt = path/"readiness"/"row-3"/ladder.ledger().results[3][-1]["run"]
        self.assertTrue(all((attempt/(r+".extended")).exists() for r in ("relay", "shared", "v0", "v1", "v2")))

    def test_capacity_refused_before_spend(self):
        """LD F10: the start's remaining-series quota is checked before the spend."""
        path, series, ladder = self.series()
        sha = self.grant(series)
        rc, _ = self.call(self.argv(path, sha), bindings=self.inert(path, host=lambda: (14 << 30, 8 << 30, 1 << 30)))
        self.assertFalse((path/"authority"/"consumed"/sha).exists(), "a start without capacity spent its authorization")
        self.assertEqual(rc, 2)
        self.assertEqual([r[2] for r in ladder.state()["refusals"]], ["ValueError: insufficient capacity"])

    def test_begin_refusal_is_prespend(self):
        """A ladder refusal at begin (here a retry with other inputs, LD F9)
        returns REFUSED with nothing spent."""
        from i2.tests.entry import support as s
        path, series, ladder = self.series()
        self.b.through(5, first=3)
        self.b.media(6, s.withheld)
        sha = self.grant(series, target="row-6", attempt=2)
        changed = authority.record(path, grant(target="row-6", attempt=2, series_id=series.stable_id,
                                               not_after_us=2**63, inputs_sha256="66"*32))
        with admitting(shares): rc, err = self.call(self.argv(path, changed, target="row-6", attempt=2, inputs="66"*32),
                                                    bindings=self.inert(path))
        self.assertEqual(rc, 2, "a begin refusal escaped as an error")
        self.assertIn("retry inputs", err)
        self.assertFalse((path/"authority"/"consumed"/changed).exists())
        self.assertFalse((path/"authority"/"consumed"/sha).exists())

    def test_proxy_row_with_handoff(self):
        """The pressure row runs with the ladder's journaled handoff in its attempt."""
        import i2_run
        path, series, ladder = self.series()
        self.b.through(5, first=3)
        sha = self.grant(series, target="row-6")
        self.assertEqual(i2_run.main(self.argv(path, sha, target="row-6"), bindings=self.inert(path)), 0)
        result = [r for r in ladder.records() if r["kind"] == "result"][-1]
        self.assertEqual((result["row"], result["status"], result["entry"]), (6, "hold", "yes"),
                         "a handoff without the inert proxy capture must hold")
        attempt = path/"readiness"/"row-6"/result["run"]
        self.assertEqual((attempt/"handoff.json").read_bytes(), ladder.handoff_document("I1-pressure"))

    def udp_bindings(self, path, **kw):
        from i2.tests.entry import support as s
        from i2.tests.link.fixtures import mock_platform
        return self.inert(path, capture=kw.pop("capture", s.capture), protocol=s.PROTOCOL, platform=mock_platform,
                          **kw)

    def run_udp(self, path, series, bindings):
        from unittest import mock
        from i2.link import suite as w6
        from i2.tests.entry import support as s
        sha = self.grant(series, target="row-5", action="udp_suite")
        with mock.patch.object(w6, "verify_stage", side_effect=s.stage_verifier(5)):
            rc, err = self.call(self.argv(path, sha, target="row-5", action="udp_suite"), bindings=bindings)
        return rc, [r for r in self.b.ladder.records() if r["kind"] == "result"][-1]

    def test_udp_safety_binding(self):
        """LD F10: the suite's safety includes fresh host capacity, not only the veto."""
        path, series, ladder = self.series()
        self.b.through(4, first=3)
        calls = []

        def host():
            calls.append(1)
            return (10**15, 8 << 30, 1 << 30) if len(calls) <= 1 else (14 << 30, 8 << 30, 1 << 30)
        rc, r = self.run_udp(path, series, self.udp_bindings(path, host=host))
        self.assertEqual((rc, r["row"], r["status"], r["safe"]), (0, 5, "fail", False),
                         "a suite without host capacity was safe")
        self.assertEqual(ladder.state()["next"], ("hold", 5))

    def test_udp_suite_cap(self):
        """LD F10: a suite try over its Q13 cap is unsafe."""
        from unittest import mock
        from i2.entry import series as comparison
        from i2.capture.storage import Caps, RESERVE
        from i2.tests.entry import support as s
        path, series, ladder = self.series()
        self.b.through(4, first=3)

        def big(stage, directory, deadline):
            s.capture(stage, directory, deadline)
            with (directory/"sparse").open("wb") as f:
                f.truncate(RESERVE+1)
        with mock.patch.object(comparison, "CAPS", Caps(RESERVE, RESERVE, RESERVE, 1 << 20)):
            rc, r = self.run_udp(path, series, self.udp_bindings(path, capture=big))
        self.assertEqual((rc, r["status"], r["safe"]), (0, "fail", False), "a suite over its cap was safe")

    def test_classify_holds(self):
        """PY F8 and LD F6: a blocking audit finding holds an entered start, and
        an unclean guard end holds a withheld one, whatever the facts say."""
        from i1.checker import Issues
        from i2.entry import readiness, runner
        from i2.entry.setup import Audit
        from i2.validity import EntryFacts
        good = dict(clean=True, sampler=True, stop=None, reaped=[], reason="exit", fault=None)
        retry = Audit(EntryFacts("no", True, True, True, True), "readiness", Issues())
        self.assertEqual(runner.classify(readiness.ROWS[5], 1, retry, good), ("retry", []))
        for field, value in (("clean", False), ("sampler", False), ("reaped", [123]), ("reason", "deadline"),
                             ("fault", "x"), ("stop", dict(at=1))):
            with self.subTest(field):
                self.assertEqual(runner.classify(readiness.ROWS[5], 1, retry, dict(good, **{field: value})),
                                 ("hold", []), "an unsafe guard end granted a setup retry")
        issues = Issues()
        issues.add("v0", None, "gap", "missing end")
        entered = Audit(EntryFacts("yes", False, False, False, True), None, issues)
        self.assertEqual(runner.classify(readiness.ROWS[2], 1, entered, good), ("hold", []),
                         "a blocking audit finding was read as pending")

    def test_export_gap_keeps_entry(self):
        """LD F16: a failed derivative export after a proved entry keeps the
        entry and the export gap in the ladder; the start holds."""
        import i2_run
        from unittest import mock
        from i2.entry import records
        path, series, ladder = self.series()
        sha = self.grant(series)

        def broken(header, rows):
            raise OSError("injected export failure")
        with mock.patch.object(records, "seal", broken):
            self.assertEqual(i2_run.main(self.argv(path, sha), bindings=self.inert(path)), 0)
        result = [r for r in ladder.records() if r["kind"] == "result"][-1]
        self.assertEqual((result["entry"], result["status"], bool(result["export"])), ("yes", "hold", True),
                         "a failed export erased the entry or the export gap")
        self.assertIn("injected export failure", result["export"])
        self.assertEqual(ladder.state()["next"], ("hold", 3))

    def test_no_creation_paths(self):
        import i2_run
        source = (REPO/"i2_run.py").read_text() + (REPO/"i2/entry/runner.py").read_text()
        for forbidden in ("authority.record", ".initialize(", "Authorization(", "cursor.Cursor(", "mkdtemp",
                          "admission="):
            self.assertFalse(forbidden in source, "a creation path or the test-only admission seam: "+forbidden)
        tmp = root()
        self.addCleanup(shutil.rmtree, tmp)
        for target in (tmp/"absent", tmp):
            self.assertEqual(i2_run.main(self.argv(target, "f"*64)), 2)
        self.assertEqual(list(tmp.iterdir()), [])
        path, series, ladder = self.series()
        sha = self.grant(series, action="comparison_step")
        import contextlib
        import io
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            self.assertEqual(i2_run.main(self.argv(path, sha, action="comparison_step")), 2)
        self.assertFalse((path/"authority"/"consumed"/sha).exists())


def run_entry(argv, **kw):
    """i2_run.main with stderr captured; an escaping exception is a return value."""
    import contextlib
    import io
    import i2_run
    err = io.StringIO()
    try:
        with contextlib.redirect_stderr(err):
            rc = i2_run.main(argv, **kw)
    except Exception as exc:
        rc = type(exc).__name__
    return rc, err.getvalue()


def digest_of(path):
    from i1.common import digest
    return digest(path.read_bytes())


class Spend(unittest.TestCase):
    """PY F12: expiry and veto are checked against the recorded spend time."""
    def setUp(self):
        self.root = root()
        self.addCleanup(shutil.rmtree, self.root)
        self.scope = dict(action="readiness_row", target="row-3", attempt=1, series_id=SERIES, inputs_sha256=INPUTS)

    def test_spend_time_is_verified_time(self):
        from i1.launch import load
        sha = authority.record(self.root, grant())
        times = iter((10_000, 10_001))
        authority.consume(self.root, sha, clock=lambda: next(times), **self.scope)
        spent = load(self.root/"authority"/"consumed"/sha)
        self.assertLessEqual(spent["at"], 10_000, "spend recorded outside the authorization window")

    def test_veto_cannot_precede_spend(self):
        from i1.launch import load
        sha = authority.record(self.root, grant())
        calls = []

        def clock():
            calls.append(1)
            if len(calls) == 2:
                authority.veto(self.root, "halt", "student", Clock(102))
                return 103
            return 101
        try:
            authority.consume(self.root, sha, clock=clock, **self.scope)
        except ValueError:
            pass
        spent = self.root/"authority"/"consumed"/sha
        vetoes = [load(self.root/"veto"/n)["at"] for n in authority.vetoes(self.root)]
        if spent.exists():
            self.assertTrue(all(v > load(spent)["at"] for v in vetoes), "a recorded veto precedes the spend")

    def test_veto_lock_spans_spend(self):
        """A veto writer blocks for the whole verification-to-spend interval."""
        import threading
        from unittest import mock
        sha = authority.record(self.root, grant())
        real, seen, threads = authority.immutable, [], []

        def write(path, doc):
            if path.parent.name == "consumed":
                t = threading.Thread(target=authority.veto, args=(self.root, "halt", "student", Clock(101)))
                t.start()
                threads.append(t)
                t.join(.3)
                seen.append(bool(authority.vetoes(self.root)))
            return real(path, doc)
        with mock.patch.object(authority, "immutable", write):
            authority.consume(self.root, sha, clock=Clock(101), **self.scope)
        for t in threads:
            t.join(5)
        self.assertEqual(seen, [False], "a veto landed between verification and spend")

    def test_missing_record_creates_nothing(self):
        with self.assertRaises(OSError):
            authority.consume(self.root, "f"*64, clock=Clock(5), **self.scope)
        self.assertEqual(sorted(p.name for p in self.root.iterdir()), [], "a refused spend created lock files")


class Refusal(unittest.TestCase):
    """PY F15 and the entry's refusal properties: rc 2, nothing created, nothing spent."""
    series = Dispatch.series

    def snapshot(self, path):
        return sorted((str(p.relative_to(path)), p.read_bytes() if p.is_file() else b"") for p in path.rglob("*"))

    def call(self, argv, **kw):
        import contextlib
        import io
        import i2_run
        err = io.StringIO()
        try:
            with contextlib.redirect_stderr(err):
                rc = i2_run.main(argv, **kw)
        except Exception as exc:
            rc = type(exc).__name__
        return rc, err.getvalue()

    def test_matching_inventory_refuses(self):
        from i1.common import digest
        path, series, ladder = self.series()
        (path/"freeze").mkdir()
        (path/"freeze"/"inventory.json").write_bytes(b"{}\n")
        inputs = digest(b"{}\n")
        sha = authority.record(path, grant(series_id=series.stable_id, inputs_sha256=inputs, not_after_us=2**63))
        before = self.snapshot(path)
        rc, err = self.call(["readiness_row", "--root", str(path), "--authorization", sha, "--inputs", inputs,
                             "--target", "row-3", "--attempt", "1"])
        self.assertEqual(rc, 2, "the final refusal did not hold for a matching freeze inventory")
        self.assertTrue(self.snapshot(path) == before, "the refused start changed the series root")
        self.assertFalse((path/"authority"/"consumed"/sha).exists())
        self.assertEqual(ladder.state()["next"], ("start", 3, 1))

    def test_scope_refusal_creates_nothing(self):
        path, series, ladder = self.series()
        sha = authority.record(path, grant(series_id=series.stable_id, not_after_us=2**63))
        inert = Dispatch.inert(self, path)
        before = self.snapshot(path)
        rc, err = self.call(Dispatch.argv(self, path, sha, attempt=2), bindings=inert)
        self.assertTrue(rc == 2 and self.snapshot(path) == before, "an out-of-scope authorization reached the ladder")

    def test_non_ladder_action_refuses(self):
        path, series, ladder = self.series()
        sha = authority.record(path, grant(action="comparison_step", series_id=series.stable_id, not_after_us=2**63))
        inert = Dispatch.inert(self, path)
        before = self.snapshot(path)
        rc, err = self.call(Dispatch.argv(self, path, sha, action="comparison_step"), bindings=inert)
        self.assertTrue(rc == 2 and self.snapshot(path) == before, "a comparison step dispatched from the entry")



class RunnerGate(unittest.TestCase):
    """The runner re-verifies the authorization before anything can be recorded,
    also for a direct `runner.dispatch` caller."""
    series = Dispatch.series
    snapshot = Refusal.snapshot

    def test_unverified_authorization_records_nothing(self):
        from types import SimpleNamespace
        from i2.entry import runner
        from i2.tests.entry import support as s
        path, series, ladder = self.series()
        sha = authority.record(path, grant(series_id=series.stable_id, not_after_us=2**63))
        real = runner.Bindings(command=s.command, prepare=s.synthetic({}, path), host=lambda: (14 << 30, 8 << 30, 1 << 30), ports=())
        before = self.snapshot(path)
        for name, auth, inputs in (("inputs", sha, "66"*32), ("unrecorded", "f"*64, INPUTS)):
            args = SimpleNamespace(action="readiness_row", target="row-3", attempt=1, authorization=auth, inputs=inputs)
            with self.subTest(name):
                with self.assertRaises(runner.Refused):
                    runner.dispatch(args, series, real)
                self.assertTrue(self.snapshot(path) == before, "an unverified authorization left a record")

if __name__ == "__main__":
    unittest.main()
