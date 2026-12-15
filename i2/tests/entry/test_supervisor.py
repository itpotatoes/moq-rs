"""C1 process supervision with inert participants. Real time from B, temporary roots.

Each case runs the production guard, launcher, interlock and audit. The
participants open no socket and carry no media. Every injection is a
participant behaviour or a guard input, never a changed deadline.
"""
from dataclasses import replace
import json
import os
from pathlib import Path
import shutil
import signal
import time
import unittest

from i1.common import encode
from i1.launch import load
from i1.records import replay
from i2 import schema as c
from i2.entry import live, progression, supervisor
from i2.tests.entry import support as s
from i2.validity import reduce_attempt, scope


def journal(directory):
    """Surviving launcher rows, even from an unsealed journal."""
    rows = []
    try:
        replay(directory/"launcher", directory.name, "launcher", rows.append)
    except ValueError:
        pass
    return rows


def recommend(attempt, facts):
    return reduce_attempt(attempt, facts, {}, {scope(): "NA" if facts.entry == "no" else "valid"})


class Attempts(unittest.TestCase):
    def run_attempt(self, behavior=None, slot=s.LIFE, delay=0, **kwargs):
        series = s.root()
        self.addCleanup(shutil.rmtree, series)
        directory = series/"attempts"/s.RUN
        directory.parent.mkdir()
        base = s.synthetic(behavior, series)

        def prepare(ctx, number):
            time.sleep(delay)
            return base(ctx, number)
        att, d, audit, end = live.attempt(directory, slot, kwargs.pop("number", 1), s.RUN, prepare=prepare,
                                          command=s.command, series_root=series, precheck=s.quota,
                                          ports=(), **kwargs)
        return directory, att, d, audit, end

    def test_clean_entry(self):
        directory, att, d, audit, end = self.run_attempt(delay=.6)
        f = audit.facts
        self.assertEqual((f.entry, f.withheld, f.zero_production, f.reaped, f.possible_release),
                         ("yes", False, False, True, False))
        self.assertTrue(end["clean"])
        rows = [json.loads(x) for x in (directory/"guard.samples").read_text().splitlines()]
        grid = [r[0]["scheduled_us"]-d.B for r in rows[:4]]
        self.assertEqual(grid, [0, 100_000, 200_000, 300_000])
        self.assertTrue(all(r[0]["valid"] for r in rows))
        rows = journal(directory)
        self.assertEqual([r[4]["role"] for r in rows if r[2] == "spawn"], ["relay", "shared", "v0", "v1", "v2"])
        begin = next(r for r in rows if r[2] == "begin")
        self.assertTrue(begin[1] > d.B+100_000)
        self.assertEqual(progression.media_us(f.entry, audit.ends, d.t0, d.duration, list(audit.spawned)), d.duration)
        overall = progression.overall(att, recommend(att, f), f)
        self.assertEqual((overall.verdict, overall.next_action, overall.permitted), ("CLEAN", "review", True))

    def test_delayed_last_role(self):
        directory, att, d, audit, end = self.run_attempt({"v2": {"ready_at_us": 18_300_000}})
        f = audit.facts
        self.assertEqual(audit.cause, "readiness")
        self.assertTrue(f.retry_evidence)
        self.assertFalse((directory/"release.staged").exists())
        self.assertEqual(load(directory/"v2.closed")["cause"], "withheld")
        stop = next(r for r in journal(directory) if r[2] == "stop")
        self.assertTrue(d.ready < stop[1] <= d.publish_from)

    def test_crash_setup(self):
        directory, att, d, audit, end = self.run_attempt({"v1": {"crash_after_ready": True}})
        f = audit.facts
        self.assertEqual(f.entry, "no")
        self.assertFalse(f.ordinary_cause)
        self.assertFalse(f.zero_production)
        self.assertIn(("v1", None, "gap", "unsealed participant"), audit.issues.rows)
        overall = progression.overall(att, recommend(att, f), f)
        self.assertEqual((overall.next_action, overall.permitted), ("stop", False))

    def test_setup_cause(self):
        directory, att, d, audit, end = self.run_attempt({"v1": {"setup_exit": 0, "setup_cause": "bind"}})
        f = audit.facts
        self.assertEqual(audit.cause, "setup")
        self.assertTrue(f.retry_evidence)
        self.assertEqual(load(directory/"v1.closed")["cause"], "bind")

    def test_listener_failure(self):
        directory, att, d, audit, end = self.run_attempt({"relay": {"setup_exit": 0, "setup_cause": "bind"}})
        self.assertEqual(audit.never_started, ("shared", "v0", "v1", "v2"))
        self.assertEqual(audit.cause, "setup")
        self.assertTrue(audit.facts.retry_evidence)

    def test_revoked_ok(self):
        directory, att, d, audit, end = self.run_attempt({"v0": {"revoke": "0/0"}})
        f = audit.facts
        self.assertEqual(audit.cause, "revoked")
        self.assertIs(load(directory/"v0.revoked")["post"], False)
        self.assertTrue(f.retry_evidence)
        self.assertFalse((directory/"release.json").exists())

    def test_terminal_before_byte(self):
        everyone = {r: {"terminal": k} for r, k in
                    (("relay", "upload"), ("shared", "upload"), ("v0", "0/session"),
                     ("v1", "1/session"), ("v2", "2/session"))}
        directory, att, d, audit, end = self.run_attempt(everyone)
        f = audit.facts
        self.assertEqual((f.entry, f.zero_production, f.reaped), ("yes", True, True))
        self.assertTrue(all(load(directory/(r+".revoked"))["post"] for r in everyone))
        self.assertEqual(progression.media_us(f.entry, audit.ends, d.t0, d.duration, list(audit.spawned)), 0)
        self.assertIn("service", {x[2] for x in audit.issues.rows})
        self.assertFalse(f.retry_evidence)

    def test_stalled_and_orphan(self):
        directory, att, d, audit, end = self.run_attempt(
            {"v1": {"stall": True}, "v2": {"stall": True, "ignore_term": True, "no_watchdog": True},
             "relay": {"orphan": True}})
        self.assertEqual(end["reason"], "exit")
        rows = journal(directory)
        own = next((r for r in rows if r[2] == "exit" and r[4]["role"] == "v1"), [0, 0, 0, 0, {"status": None}])
        self.assertEqual(own[4]["status"], -int(signal.SIGALRM))
        self.assertTrue(own[1] >= d.watchdog)
        signals = [(r[1], r[4]["sig"]) for r in rows if r[2] == "signal" and r[4]["role"] == "v2"]
        self.assertEqual([sig for _, sig in signals], [int(signal.SIGTERM), int(signal.SIGKILL)])
        self.assertTrue(d.watchdog <= signals[0][0] < d.stop)
        self.assertTrue(d.stop <= signals[1][0] < d.reap)
        exit_ = next((r for r in rows if r[2] == "exit" and r[4]["role"] == "v2"), [0, 0, 0, 0, {"status": None}])
        self.assertEqual(exit_[4]["status"], -9)
        self.assertEqual(audit.facts.entry, "yes")
        self.assertFalse(end["clean"])
        self.assertEqual(len(end["reaped"]), 1)
        self.assertFalse(audit.facts.reaped)
        self.assertIsNone(progression.media_us(audit.facts.entry, audit.ends, d.t0, d.duration, list(audit.spawned)))

    def test_safety_stop(self):
        class Lossy(supervisor.Gauge):
            n = 0

            def read(self):
                row = super().read()
                Lossy.n += 1
                row["loss"] = Lossy.n > 5
                return row
        series = s.root()
        self.addCleanup(shutil.rmtree, series)
        directory = series/"attempts"/s.RUN
        directory.parent.mkdir()
        att, d, audit, end = live.attempt(directory, s.LIFE, 1, s.RUN, prepare=s.synthetic({}, series),
                                          command=s.command, series_root=series, precheck=s.quota, ports=(),
                                          gauge=Lossy(directory))
        self.assertEqual(end["stop"]["reason"], "safety limit or coverage")
        self.assertTrue(end["stop"]["due"] == d.B+500_000)
        self.assertTrue((directory/"safety-stop.json").exists())
        self.assertFalse(end["clean"])
        self.assertTrue((directory/"withheld").exists())
        f = audit.facts
        self.assertEqual(f.entry, "no")
        self.assertFalse(f.ordinary_cause)
        self.assertIn(("guard", end["stop"]["at"], "fault", "safety stop"), audit.issues.rows)

    def test_safety_after_release(self):
        class Late(supervisor.Gauge):
            n = 0

            def read(self):
                row = super().read()
                Late.n += 1
                row["loss"] = Late.n > 197          # first bad bin at B+19.7 s
                return row
        series = s.root()
        self.addCleanup(shutil.rmtree, series)
        directory = series/"attempts"/s.RUN
        directory.parent.mkdir()
        att, d, audit, end = live.attempt(directory, s.LIFE, 1, s.RUN, prepare=s.synthetic({}, series),
                                          command=s.command, series_root=series, precheck=s.quota, ports=(),
                                          gauge=Late(directory))
        rows = journal(directory)
        terms = [r[1] for r in rows if r[2] == "signal" and r[4]["sig"] == int(signal.SIGTERM)]
        self.assertTrue(terms and all(t < d.t0 for t in terms))
        self.assertEqual(sorted({r[4]["status"] for r in rows if r[2] == "exit"}), [-int(signal.SIGTERM)])
        self.assertEqual(audit.facts.entry, "yes")
        self.assertFalse(end["clean"])
        self.assertFalse(any((directory/(r+".end")).exists() for r in ("relay", "shared", "v0", "v1", "v2")))

    def test_unsealed_exit(self):
        directory, att, d, audit, end = self.run_attempt(
            {"v0": {"ready_at_us": 18_300_000, "no_seal": True}})
        f = audit.facts
        self.assertEqual(f.entry, "no")
        self.assertFalse((directory/"v0.closed").exists())
        self.assertFalse(f.zero_production)
        self.assertFalse(f.retry_evidence)


def handoff(profile):
    """A canonical W6 handoff shape for the proxy topology (synthetic, temp roots only)."""
    return encode(dict(version="mv.i2.handoff.2", binding={}, outcome="1"*64, review="e"*64,
                       service=dict(profile=str(profile)), event=dict(kind="Suite", profile=str(profile),
                                                                       status="handoff")))


class Gauges(unittest.TestCase):
    """Role journal loss and W4 queue peaks reach the guard (blocker 7)."""
    def test_journals(self):
        tmp = s.root()
        self.addCleanup(shutil.rmtree, tmp)
        self.assertEqual(supervisor.journals(tmp), (False, 0, False))
        (tmp/"v0.gauge").write_text(json.dumps(dict(role="v0", peak_B=supervisor.QUEUE_B, high=32768, lost=False)))
        (tmp/"v1.gauge").write_text(json.dumps(dict(role="v1", peak_B=5, high=1, lost=False)))
        (tmp/".v2.gauge").write_text("partial")          # a writer's temporary file is not read
        self.assertEqual(supervisor.journals(tmp), (False, supervisor.QUEUE_B+5, False))
        (tmp/"v1.gauge").write_text(json.dumps(dict(role="v1", peak_B=supervisor.QUEUE_B+1, high=1, lost=False)))
        self.assertEqual(supervisor.journals(tmp)[2], True)
        (tmp/"v1.gauge").write_text(json.dumps(dict(role="v1", peak_B=1, high=32769, lost=False)))
        self.assertEqual(supervisor.journals(tmp)[2], True)
        (tmp/"v1.gauge").write_text(json.dumps(dict(role="v2", peak_B=1, high=1, lost=False)))
        self.assertEqual(supervisor.journals(tmp)[2], True)        # misnamed: unsafe
        (tmp/"v1.gauge").write_text("{")
        self.assertEqual(supervisor.journals(tmp)[2], True)        # malformed: unsafe
        (tmp/"v1.gauge").write_text(json.dumps(dict(role="v1", peak_B=1, high=1, lost=True)))
        self.assertEqual(supervisor.journals(tmp)[:1], (True,))
        (tmp/"v1.gauge").unlink()
        (tmp/"proxy.loss").touch()
        self.assertEqual(supervisor.journals(tmp), (True, supervisor.QUEUE_B, False))
        g = supervisor.Gauge(tmp).read()
        self.assertEqual((g["loss"], g["journal_loss"], g["queue_over"], g["queue_peak_B"]),
                         (True, True, False, supervisor.QUEUE_B))

    def stopped(self, behavior):
        series = s.root()
        self.addCleanup(shutil.rmtree, series)
        directory = series/"attempts"/s.RUN
        directory.parent.mkdir()
        att, d, audit, end = live.attempt(directory, s.LIFE, 1, s.RUN, prepare=s.synthetic(behavior, series),
                                          command=s.command, series_root=series, precheck=s.quota, ports=())
        rows = journal(directory)
        self.assertEqual(end["stop"]["reason"], "safety limit or coverage")
        self.assertTrue(d.B <= end["stop"]["due"] < d.publish_from)
        self.assertTrue((directory/"safety-stop.json").exists() and (directory/"withheld").exists())
        self.assertFalse(end["clean"] or (directory/"release.json").exists())
        # Stop safely, no restart: each role spawned once and nothing after the stop.
        spawns = [r for r in rows if r[2] == "spawn"]
        self.assertEqual(sorted(r[4]["role"] for r in spawns), sorted(set(r[4]["role"] for r in spawns)))
        self.assertTrue(all(r[1] < end["stop"]["at"]+supervisor.GRACE_US for r in spawns))
        f = audit.facts
        self.assertEqual(f.entry, "no")
        self.assertFalse(f.ordinary_cause or f.retry_evidence)
        overall = progression.overall(att, recommend(att, f), f)
        self.assertEqual((overall.next_action, overall.permitted), ("stop", False))
        samples = [json.loads(x) for x in (directory/"guard.samples").read_text().splitlines()]
        bad = [r for r in samples if not r[0]["valid"]]
        return bad[0][1]

    def test_loss_stops(self):
        row = self.stopped({"v1": {"loss": True}})
        self.assertEqual((row["loss"], row["journal_loss"], row["queue_over"]), (True, True, False))

    def test_peak_stops(self):
        row = self.stopped({"v1": {"gauge": dict(peak_B=supervisor.QUEUE_B+1, high=1, lost=False)}})
        self.assertEqual((row["loss"], row["journal_loss"], row["queue_over"]), (True, False, True))
        self.assertEqual(row["queue_peak_B"], supervisor.QUEUE_B+1)


class Paths(unittest.TestCase):
    """GAP 185 and 276: the guard's own deadline, a dead launcher, a proxy process."""
    def test_guard_deadline(self):
        series = s.root()
        self.addCleanup(shutil.rmtree, series)
        directory = series/s.RUN
        directory.mkdir()
        from i2.entry import timeline
        from i1.common import now
        d = timeline.deadlines(s.LIFE, now()+live.MARGIN_US)
        calls = directory/"calls"

        def work():
            with calls.open("a") as f:
                f.write("x")
            signal.signal(signal.SIGTERM, signal.SIG_IGN)
            while True:
                time.sleep(1)
        code, end = supervisor.run(directory, d, work, ports=())
        self.assertEqual(end["reason"], "deadline")
        self.assertEqual(end["status"], -int(signal.SIGKILL))
        self.assertFalse(end["clean"])
        self.assertEqual(code, 3)
        self.assertTrue(d.reap-500_000 <= end["end"] <= d.reap)
        self.assertEqual(calls.read_text(), "x")         # never restarted
        self.assertIsNone(end["stop"])

    def test_dead_launcher(self):
        directory, att, d, audit, end = Attempts.run_attempt(self, {"v2": {"kill_launcher": True}})
        # The launcher's unsealed journal may lose its rows; the guard's own
        # samples name every live participant generation independently.
        samples = [json.loads(x) for x in (directory/"guard.samples").read_text().splitlines()]
        seen = {r["pid"] for _, row in samples for name, r in row["processes"].items() if name != "guard"}
        self.assertTrue((directory/"v2.ready").exists())        # v2, spawned last, killed the launcher
        self.assertEqual(end["reason"], "exit")
        self.assertEqual(end["status"], -int(signal.SIGKILL))
        self.assertFalse(end["clean"])
        # The guard (subreaper) reaped every orphaned participant; nothing restarted.
        reaped = {pid for pid, _ in end["reaped"]}
        self.assertEqual(len(reaped), 5)
        self.assertTrue(reaped < seen)
        for pid in seen:
            self.assertFalse(Path(f"/proc/{pid}").exists() and
                             Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0] != "Z")
        f = audit.facts
        # No release file, but the lost launcher journal cannot prove its absence.
        self.assertFalse((directory/"release.json").exists() or (directory/"release.staged").exists())
        self.assertEqual(f.entry, "unknown")
        self.assertFalse(f.reaped or f.retry_evidence)
        self.assertIn(("launcher", None, "gap", "launcher continuity"), audit.issues.rows)
        overall = progression.overall(att, recommend(att, f), f)
        self.assertEqual((overall.next_action, overall.permitted), ("stop", False))
        self.assertFalse((directory/"release.json").exists())

    def test_proxy_process(self):
        raw = handoff(s.PRESSURE.profile)
        directory, att, d, audit, end = Attempts.run_attempt(self, slot=s.PRESSURE, handoff=raw)
        rows = journal(directory)
        self.assertEqual([r[4]["role"] for r in rows if r[2] == "spawn"], ["relay", "proxy", "v0"])
        from i2.entry.release import qualified
        ready = json.loads((directory/"proxy.ready").read_text())
        self.assertEqual(ready["generations"]["qualified"], qualified(raw))
        self.assertEqual(ready["grants"], [])
        self.assertEqual((directory/"handoff.json").read_bytes(), raw)
        self.assertTrue((directory/"proxy.observed").exists() and (directory/"proxy.end").exists())
        self.assertEqual((audit.facts.entry, audit.facts.reaped), ("yes", True))
        self.assertTrue(end["clean"])

    def test_proxy_handoff_required(self):
        series = s.root()
        self.addCleanup(shutil.rmtree, series)
        directory = series/"attempts"/s.RUN
        directory.parent.mkdir()
        for slot, given in ((s.PRESSURE, None), (s.LIFE, handoff("Ample"))):
            with self.subTest(slot.fixture), self.assertRaisesRegex(ValueError, "qualified handoff"):
                live.attempt(directory, slot, 1, s.RUN, prepare=s.synthetic({}, series), command=s.command,
                             series_root=series, precheck=s.quota, ports=(), handoff=given)
            self.assertFalse(directory.exists())


class Tls(unittest.TestCase):
    """A6 ephemeral TLS through the injected material callable (blocker 4)."""
    def test_material(self):
        tmp = s.root()
        self.addCleanup(shutil.rmtree, tmp)
        fd = live.tls_material(tmp)()
        try:
            self.assertGreaterEqual(fd, 3)
            self.assertIn(b"PRIVATE KEY", os.pread(fd, 65536, 0))
            self.assertIn(b"BEGIN CERTIFICATE", (tmp/"loopback.pem").read_bytes())
            self.assertTrue(os.readlink(f"/proc/self/fd/{fd}").startswith("/memfd:disposable-loopback"))
        finally:
            os.close(fd)
        seen = []
        fd = live.tls_material(tmp/"x", helper=lambda cert, key, timeout: seen.append((cert, timeout)))()
        os.close(fd)
        self.assertEqual(seen, [(tmp/"x"/"loopback.pem", live.TLS_TIMEOUT_S)])

        def broken(cert, key, timeout):
            raise OSError("openssl")
        before = set(os.listdir("/proc/self/fd"))
        self.assertRaises(OSError, live.tls_material(tmp, helper=broken))
        self.assertEqual(set(os.listdir("/proc/self/fd")), before)


class Order(unittest.TestCase):
    def test_dependency_order(self):
        self.assertEqual(supervisor.order(s.FULL), (("relay", "listen.ready"), ("proxy", "link.ready"),
                         ("shared", "upload.ready"), ("v0", None), ("v1", None), ("v2", None)))
        self.assertEqual(supervisor.order(s.PRESSURE), (("relay", "listen.ready"), ("proxy", "link.ready"),
                                                        ("v0", None)))
        self.assertEqual([r for r, _ in supervisor.order(s.LIFE)], ["relay", "shared", "v0", "v1", "v2"])

    def test_fresh_directory(self):
        series = s.root()
        self.addCleanup(shutil.rmtree, series)
        directory = series/s.RUN
        directory.mkdir()
        with self.assertRaisesRegex(ValueError, "fresh attempt directory"):
            live.attempt(directory, s.LIFE, 1, s.RUN, prepare=s.synthetic(), command=s.command,
                         series_root=series, precheck=s.quota, ports=())



class Conflict(unittest.TestCase):
    def test_conflicting_port(self):
        import socket
        series = s.root()
        self.addCleanup(shutil.rmtree, series)
        directory = series/s.RUN
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as held:
            held.bind(("127.0.0.1", 0))
            port = held.getsockname()[1]
            with self.assertRaises(OSError):
                live.attempt(directory, s.LIFE, 1, s.RUN, prepare=s.synthetic(), command=s.command,
                             series_root=series, precheck=s.quota, ports=(port,))
        self.assertFalse(directory.exists())



class Projection(unittest.TestCase):
    """Real W1 projections against the fields V/release.rs and X/release.rs check."""
    def test_rust_descriptor_fields(self):
        from i1.common import decode, digest
        from i2 import plan
        from i2.entry import timeline
        B = 5_000_000_000
        for slot in (s.LIFE, s.PRESSURE, s.FULL, s.SUB):
            ctx = plan.Context(slot, s.RUN, B, Path("/nonexistent")/s.RUN)
            prepared = plan.prepare(ctx, 1, "11"*32, "22"*32, ["i2_run.py"])
            d = timeline.deadlines(slot, B)
            for role in plan.topology(slot):
                raw = prepared.documents[role+".json"]
                doc = decode(raw)
                cid = doc.pop("config_id")
                self.assertEqual(cid, digest(encode(doc)))
                self.assertEqual((doc["schema"], doc["clock"], doc["role"], doc["run"], doc["kind"], doc["t0_us"]),
                                 ("mv.i2.1", "CLOCK_MONOTONIC", role, s.RUN, str(slot.fixture), d.t0))
                self.assertEqual(doc["limits"]["watchdog_us"], d.watchdog-d.t0)
                self.assertEqual(doc["release_path"], str(ctx.directory/"release.json"))
                if role == "proxy":
                    self.assertEqual((doc["profile"], doc["server"], doc["client"], doc["ports"]["proxy"]),
                                     (str(slot.profile), 47800, 47802, 47805))
                argv = supervisor.descriptor(["bin"], role, ctx, d, 5, digest(raw),
                                             prepared.attempt.manifest_sha256, 6 if role == "relay" else -1)
                self.assertEqual(argv[1:], ["--i2", role, s.RUN, str(slot.fixture), str(d.t0), "5", digest(raw),
                                            prepared.attempt.manifest_sha256, "6" if role == "relay" else "-1",
                                            str(d.watchdog), slot.stable_id])
                # The Rust role binding needs these W1 fields and the descriptor slot.
                if role != "proxy":
                    self.assertTrue({"ports", "t0_us", "pictures"} <= doc.keys())
                    self.assertEqual("report_masks" in doc, role.startswith("v"))



class Launch(unittest.TestCase):
    run_attempt = Attempts.run_attempt

    def test_spawn_after_b(self):
        directory, att, d, audit, end = self.run_attempt()
        rows = journal(directory)
        begin = next(r for r in rows if r[2] == "begin")
        spawns = [r[1] for r in rows if r[2] == "spawn"]
        self.assertTrue(begin[1] < d.B)
        self.assertTrue(len(spawns) == 5 and all(d.B <= t for t in spawns))
        self.assertEqual(audit.facts.entry, "yes")

    def test_spawn_guard(self):
        series = s.root()
        self.addCleanup(shutil.rmtree, series)
        from i2 import plan
        from i2.entry import timeline
        B = 7_000_000_000
        directory = series/s.RUN
        directory.mkdir()
        ctx = plan.Context(s.LIFE, s.RUN, B, directory)
        clock = s.Clock(B-1)
        launcher = supervisor.Launcher(s.synthetic({}, series)(ctx, 1), timeline.deadlines(s.LIFE, B), series,
                                       s.command, precheck=s.quota, clock=clock)
        self.addCleanup(launcher.log.close, B, {})
        with self.assertRaisesRegex(ValueError, "setup"):
            launcher.spawn("relay")
        self.assertEqual(launcher.children, {})

    def test_prepare_failure(self):
        """A worker that fails synchronous preparation before B still gets the bin at B."""
        import os
        series = s.root()
        self.addCleanup(shutil.rmtree, series)
        directory = series/"attempts"/s.RUN
        directory.parent.mkdir()
        base, me = s.synthetic({}, series), os.getpid()

        def prepare(ctx, number):
            if os.getpid() != me:
                raise ValueError("preparation")
            return base(ctx, number)
        att, d, audit, end = live.attempt(directory, s.LIFE, 1, s.RUN, prepare=prepare, command=s.command,
                                          series_root=series, precheck=s.quota, ports=())
        rows = [json.loads(x) for x in (directory/"guard.samples").read_text().splitlines()]
        self.assertTrue(end["sampler"] is True and end["stop"] is None)
        self.assertEqual([r[0]["scheduled_us"]-d.B for r in rows], [0])
        self.assertEqual((end["reason"], end["status"]), ("exit", 125))
        self.assertFalse(audit.spawned)


if __name__ == "__main__":
    unittest.main()
