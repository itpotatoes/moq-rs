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
        number = kwargs.pop("number", 1)
        att, d, audit, end = live.attempt(directory, slot, number, s.RUN, prepare=prepare,
                                          command=s.command, series_root=series, ports=(), **s.measured(series, number, slot=slot, **kwargs))
        return directory, att, d, audit, end

    def test_clean_entry(self):
        directory, att, d, audit, end = self.run_attempt(delay=.6)
        f = audit.facts
        self.assertEqual((f.entry, f.withheld, f.zero_production, f.reaped, f.possible_release),
                         ("yes", False, False, True, False), (audit.blocking, audit.cause, end.get("stop")))
        self.assertTrue(end["clean"])
        rows = [json.loads(x) for x in (directory/"guard.samples").read_text().splitlines()]
        grid = [r[0]["scheduled_us"]-d.B for r in rows[:4]]
        self.assertEqual(grid, [0, 100_000, 200_000, 300_000])
        self.assertTrue(all(r[0]["valid"] for r in rows))
        rows = journal(directory)
        self.assertEqual([r[4]["role"] for r in rows if r[2] == "spawn"], ["relay", "shared", "v0", "v1", "v2"])
        begin = next(r for r in rows if r[2] == "begin")
        self.assertTrue(begin[1] > d.B+100_000)
        self.assertIsNone(progression.media_us(f.entry, audit.ends, d.t0, d.duration, list(audit.spawned)))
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
        self.assertEqual(f.entry, "no", (end, audit.blocking))
        self.assertTrue(f.withheld and audit.journal_intact)
        self.assertEqual(audit.exits["v1"][1], 3)
        self.assertTrue((directory/"v1.ready").is_file())
        self.assertFalse((directory/"release.staged").exists())
        self.assertFalse(f.ordinary_cause)
        self.assertFalse(f.zero_production)
        self.assertIn(("v1", None, "gap", "unsealed participant"), audit.issues.rows)
        overall = progression.overall(att, recommend(att, f), f)
        self.assertEqual((overall.next_action, overall.permitted), ("stop", False))

    def test_crash_exit_interrupted(self):
        """A guard stop during the v1 exit row must not tear the launcher log."""
        from unittest.mock import patch
        from i1 import records
        from i2.entry import decision
        run, shape = supervisor.Launcher.run, records.shape

        def interrupt(launcher):
            def during_put(seq, at, kind, scope, fields):
                if kind == "exit" and fields["role"] == "v1":
                    # Same order as guard.stop, at a precise recorder boundary
                    # after allocating the sequence but before queue admission.
                    decision.inhibit(launcher.dir, s.RUN, "guard")
                    signal.raise_signal(signal.SIGTERM)
                return shape(seq, at, kind, scope, fields)

            with patch.object(records, "shape", during_put):
                return run(launcher)

        with patch.object(supervisor.Launcher, "run", interrupt):
            directory, _, _, audit, _ = self.run_attempt({"v1": {"crash_after_ready": True}})
        self.assertEqual(audit.facts.entry, "no", audit.blocking)
        self.assertEqual(audit.exits["v1"][1], 3)
        self.assertTrue(audit.journal_intact and audit.hold and audit.facts.withheld)
        self.assertFalse(audit.facts.retry_evidence)
        self.assertEqual(audit.cause, "Stop")
        self.assertFalse((directory/"release.staged").exists())

    def test_stop_in_recorder_lock_entry(self):
        """A signal after acquire must not strand the writer on its condition."""
        import threading
        from unittest.mock import patch
        from i2.entry import decision
        put, enter = supervisor.Launcher.put, threading.Condition.__enter__

        def notify(launcher, kind, **fields):
            if kind != "exit" or fields["role"] != "v1":
                return put(launcher, kind, **fields)

            def acquired(cv):
                result = enter(cv)
                if cv is launcher.log.cv and threading.current_thread() is threading.main_thread():
                    # The writer needs this same lock to flush and seal.
                    decision.inhibit(launcher.dir, s.RUN, "guard")
                    signal.raise_signal(signal.SIGTERM)
                return result

            with patch.object(threading.Condition, "__enter__", acquired):
                return put(launcher, kind, **fields)

        with patch.object(supervisor.Launcher, "put", notify):
            directory, _, _, audit, end = self.run_attempt({"v1": {"crash_after_ready": True}})
        self.assertEqual((end["status"], audit.facts.entry, audit.cause), (1, "no", "Stop"))
        self.assertTrue(audit.facts.withheld and audit.journal_intact and audit.hold)
        self.assertFalse((directory/"release.staged").exists())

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
        self.assertIsNone(progression.media_us(f.entry, audit.ends, d.t0, d.duration, list(audit.spawned)))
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
                                          command=s.command, series_root=series, ports=(), **s.measured(series, gauge=Lossy(directory)))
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
                                          command=s.command, series_root=series, ports=(), **s.measured(series, gauge=Late(directory)))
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
    """A complete synthetic W6 handoff for the proxy topology (temp roots only)."""
    return s.handoff(profile)


class Gauges(unittest.TestCase):
    """Role journal loss and W4 queue peaks reach the guard (blocker 7)."""
    def test_journals(self):
        tmp = s.root()
        self.addCleanup(shutil.rmtree, tmp)
        from i1.common import now
        at = now()
        self.assertEqual(supervisor.journals(tmp, lambda: at), (False, 0, False, []))
        (tmp/"v0.gauge").write_text(json.dumps(dict(role="v0", peak_B=supervisor.QUEUE_B, high=32768, lost=False, at=at)))
        (tmp/"v1.gauge").write_text(json.dumps(dict(role="v1", peak_B=5, high=1, lost=False, at=at)))
        (tmp/".v2.gauge").write_text("partial")          # a writer's temporary file is not read
        self.assertEqual(supervisor.journals(tmp, lambda: at), (False, supervisor.QUEUE_B+5, False, []))
        (tmp/"v1.gauge").write_text(json.dumps(dict(role="v1", peak_B=supervisor.QUEUE_B+1, high=1, lost=False, at=at)))
        self.assertEqual(supervisor.journals(tmp, lambda: at)[2], True)
        (tmp/"v1.gauge").write_text(json.dumps(dict(role="v1", peak_B=1, high=32769, lost=False, at=at)))
        self.assertEqual(supervisor.journals(tmp, lambda: at)[2], True)
        (tmp/"v1.gauge").write_text(json.dumps(dict(role="v2", peak_B=1, high=1, lost=False, at=at)))
        self.assertEqual(supervisor.journals(tmp, lambda: at)[2], True)        # misnamed: unsafe
        (tmp/"v1.gauge").write_text("{")
        self.assertEqual(supervisor.journals(tmp, lambda: at)[2], True)        # malformed: unsafe
        (tmp/"v1.gauge").write_text(json.dumps(dict(role="v1", peak_B=1, high=1, lost=True, at=at)))
        self.assertEqual(supervisor.journals(tmp, lambda: at)[:1], (True,))
        (tmp/"v1.gauge").unlink()
        (tmp/"proxy.loss").touch()
        self.assertEqual(supervisor.journals(tmp, lambda: at), (True, supervisor.QUEUE_B, False, []))
        g = supervisor.Gauge(tmp).read()
        self.assertEqual((g["loss"], g["journal_loss"], g["queue_over"], g["queue_peak_B"]),
                         (True, True, False, supervisor.QUEUE_B))

    def stopped(self, behavior):
        series = s.root()
        self.addCleanup(shutil.rmtree, series)
        directory = series/"attempts"/s.RUN
        directory.parent.mkdir()
        att, d, audit, end = live.attempt(directory, s.LIFE, 1, s.RUN, prepare=s.synthetic(behavior, series),
                                          command=s.command, series_root=series, ports=(), **s.measured(series))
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
        directory, att, d, audit, end = Attempts.run_attempt(self, slot=s.PRESSURE, handoff=raw, admission=small)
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
        """A proxy topology without its qualified handoff, or a direct one with a
        handoff, never reaches supervision even with a spent authorization."""
        for slot, given in ((s.PRESSURE, None), (s.LIFE, handoff("Ample"))):
            series, directory = Bootstrap.series(self)
            seen, error = Bootstrap.call(self, directory, series, slot=slot, handoff=given, **s.bound(series))
            with self.subTest(slot.fixture):
                self.assertTrue(seen == [] and not directory.exists(), "supervised without the matching handoff")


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
                             series_root=series, precheck=s.quota, ports=(port,), **s.bound(series))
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
        from i1.common import now
        # Preparation and archive RPC can finish on either side of B. Check
        # the fixed epoch, the first safety bin and all real process starts.
        # Use equal shares so the separate extension deadline cannot decide
        # the spawn test. test_clean_entry still uses full admission.
        epoch = now() + 2_000_000
        directory, att, d, audit, end = self.run_attempt(B=epoch, admission=small)
        self.assertEqual(d.B, epoch)
        with (directory/"guard.samples").open("rb") as f:
            sample, _ = json.loads(f.readline())
        self.assertEqual((sample["scheduled_us"], sample["valid"]), (epoch, True))
        rows = journal(directory)
        begin, = [r for r in rows if r[2] == "begin"]
        self.assertEqual((begin[4]["B"], begin[4]["t0"]), (epoch, d.t0))
        spawns = [r for r in rows if r[2] == "spawn"]
        self.assertEqual([r[4]["role"] for r in spawns], ["relay", "shared", "v0", "v1", "v2"])
        for seq, at, *_ in spawns:
            self.assertGreater(seq, begin[0])
            self.assertGreaterEqual(at, max(epoch, begin[1]))
        self.assertFalse(any(r[2] == "extend" for r in rows))
        self.assertEqual(audit.facts.entry, "yes", (audit.blocking, audit.cause, end))

    def test_spawn_guard(self):
        """Drive the early launcher through the last microsecond before B."""
        from unittest.mock import patch
        series = s.root()
        self.addCleanup(shutil.rmtree, series)
        from i2 import plan
        from i2.entry import timeline
        B = 7_000_000_000
        directory = series/s.RUN
        directory.mkdir()
        ctx = plan.Context(s.LIFE, s.RUN, B, directory)
        clock = s.Clock(B-1)

        def advance(seconds):
            clock.t += round(seconds*1_000_000)

        launcher = supervisor.Launcher(s.synthetic({}, series)(ctx, 1), timeline.deadlines(s.LIFE, B), series,
                                       s.command, precheck=s.quota, clock=clock, sleep=advance)
        self.addCleanup(signal.signal, signal.SIGTERM, signal.getsignal(signal.SIGTERM))
        with self.assertRaisesRegex(ValueError, "setup"):
            launcher.spawn("relay")
        self.assertEqual(launcher.children, {})
        starts = []

        def stop_at_spawn(*args, **kwargs):
            starts.append(clock())
            raise OSError("intercepted first spawn")

        with patch.object(supervisor.subprocess, "Popen", stop_at_spawn):
            self.assertEqual(launcher.run(), 1)
        self.assertEqual(starts, [B])
        begin, = [r for r in journal(directory) if r[2] == "begin"]
        self.assertEqual(begin[1], B-1)

    def test_prepare_failure(self):
        """A worker that fails synchronous preparation before B still gets the bin at B."""
        import os
        series = s.root()
        self.addCleanup(shutil.rmtree, series)
        directory = series/"attempts"/s.RUN
        directory.parent.mkdir()
        base, me = s.synthetic({}, series), os.getpid()

        def prepare(ctx, number):
            # The sampled worker fails; the audit's bounded recomputation succeeds.
            if os.getpid() != me and not (series/"failed-once").exists():
                (series/"failed-once").touch()
                raise ValueError("preparation")
            return base(ctx, number)
        att, d, audit, end = live.attempt(directory, s.LIFE, 1, s.RUN, prepare=prepare, command=s.command,
                                          series_root=series, ports=(), **s.measured(series))
        rows = [json.loads(x) for x in (directory/"guard.samples").read_text().splitlines()]
        self.assertTrue(end["sampler"] is True and end["stop"] is None)
        self.assertEqual([r[0]["scheduled_us"]-d.B for r in rows], [0])
        self.assertEqual((end["reason"], end["status"]), ("exit", 125))
        self.assertFalse(audit.spawned)


class Sentinel(Exception):
    """Raised by an intercepted guard: nothing past this point runs."""


def intercepted(seen):
    def run(directory, d, work, **kw):
        seen.append(dict(directory=directory, reserved=sorted(p.name for p in directory.glob("*.reserved")),
                         vetoed=kw.get("vetoed")))
        raise Sentinel()
    return run


class Guarded(unittest.TestCase):
    """PY F1, F3 and the guard's veto stop: no child unsupervised, every child reaped and recorded."""
    def directory(self):
        series = s.root()
        self.addCleanup(shutil.rmtree, series)
        directory = series/s.RUN
        directory.mkdir()
        return directory

    def test_log_open_failure_leaves_no_worker(self):
        from i1.common import now
        from i2.entry import timeline
        directory = self.directory()
        (directory/"guard.samples").touch()          # exclusive creation of the sample log fails

        def inert():
            time.sleep(.2)
            (directory/"worker-finished").touch()
            return 0
        code, end = supervisor.run(directory, timeline.deadlines(s.LIFE, now()+live.MARGIN_US), inert, ports=())
        time.sleep(.6)
        self.assertFalse((directory/"worker-finished").exists(), "a worker ran without its guard")
        self.assertEqual((code, end), (125, None))

    def test_guard_fault_reaps_worker(self):
        from i1.common import now
        from i2.entry import timeline
        directory = self.directory()

        def inert():
            time.sleep(.5)
            (directory/"worker-finished").touch()
            return 0

        def broken():
            raise RuntimeError("veto folder")
        code, end = supervisor.run(directory, timeline.deadlines(s.LIFE, now()+live.MARGIN_US), inert, ports=(),
                                   vetoed=broken)
        time.sleep(1)
        self.assertFalse((directory/"worker-finished").exists(), "the worker outlived a guard fault")
        self.assertIsNotNone(end, "a guard fault left no sealed end record")
        self.assertEqual((end["fault"], end["clean"], end["status"]), ("RuntimeError", False, -int(signal.SIGKILL)))

    def test_veto_stops_attempt(self):
        from i1.common import now
        from i2.entry import timeline
        directory = self.directory()
        armed = now()+live.MARGIN_US+300_000

        def inert():
            time.sleep(3)
            (directory/"worker-finished").touch()
            return 0
        code, end = supervisor.run(directory, timeline.deadlines(s.LIFE, now()+live.MARGIN_US), inert, ports=(),
                                   vetoed=lambda: now() >= armed)
        self.assertEqual((end["stop"] or {}).get("reason"), "veto", "a recorded veto did not stop the attempt")
        self.assertEqual(end["status"], -int(signal.SIGTERM))
        self.assertFalse((directory/"worker-finished").exists())

    def test_worker_reaped_helper(self):
        """A sampled helper the worker runs and reaps itself (as the A6 TLS helper)."""
        import subprocess
        from i1.common import now
        from i2.entry import timeline
        directory = self.directory()
        d = timeline.deadlines(s.LIFE, now()+live.MARGIN_US)

        def work():
            while now() < d.B:
                time.sleep(.01)
            subprocess.run(["/bin/sleep", "0.35"], check=True)
            return 0
        code, end = supervisor.run(directory, d, work, ports=())
        rows = [json.loads(x) for x in (directory/"guard.samples").read_text().splitlines()]
        names = {n for _, row in rows for n in row["processes"]} - {"guard"}
        self.assertGreaterEqual(len(names), 2, "the helper was never sampled")       # the worker and its helper
        self.assertEqual((end["sampler"], end["clean"]), (True, True), "a worker-reaped helper broke the exit inventory")

    def test_unsampled_child_in_inventory(self):
        from i1.records import Recorder
        from i2.capture import safety
        directory = self.directory()
        log = Recorder(directory/"launcher", s.RUN, "launcher")
        log.put(1, "spawn", "launcher", role="relay", pid=12345, start=25, argv="0"*64)
        log.put(2, "exit", "launcher", role="relay", pid=12345, start=25, status=0, cpu_us=1, rss_B=4*2**30+1)
        log.close(3, {"children": 0})
        spawned, reaped = supervisor.exits(directory, 999, [], {})
        self.assertIn("p12345", spawned, "a child born and reaped between samples left the inventory")
        self.assertRaises(ValueError, safety.exits, {}, reaped, spawned)


class Fds(unittest.TestCase):
    """PY F2 and F18: a failed TLS helper or spawn leaves no descriptor and one inventory record."""
    def launcher(self):
        from i2 import plan
        from i2.entry import timeline
        series = s.root()
        self.addCleanup(shutil.rmtree, series)
        B = 7_000_000_000
        directory = series/s.RUN
        directory.mkdir()
        ctx = plan.Context(s.LIFE, s.RUN, B, directory)
        return directory, B, ctx

    def test_tls_failure_closes_projection(self):
        from i2.entry import timeline
        directory, B, ctx = self.launcher()

        def broken(cert, key, timeout):
            raise OSError("openssl")
        obj = supervisor.Launcher(s.synthetic({}, directory.parent)(ctx, 1), timeline.deadlines(s.LIFE, B),
                                  directory.parent, s.command, precheck=s.quota, clock=s.Clock(B),
                                  material=live.tls_material(directory, broken))
        self.addCleanup(obj.log.close, B, {})
        before = set(os.listdir("/proc/self/fd"))
        self.assertRaises(OSError, obj.spawn, "relay")
        self.assertEqual(set(os.listdir("/proc/self/fd"))-before, set(), "a projection descriptor leaked")

    def test_spawn_failure_inventory(self):
        from unittest import mock
        from i2.entry import timeline
        directory, B, ctx = self.launcher()
        obj = supervisor.Launcher(s.synthetic({}, directory.parent)(ctx, 1), timeline.deadlines(s.LIFE, B),
                                  directory.parent, s.command, precheck=s.quota, clock=s.Clock(B),
                                  material=lambda: -1)
        old = signal.getsignal(signal.SIGTERM)
        self.addCleanup(signal.signal, signal.SIGTERM, old)

        def refused(*args, **kw):
            raise OSError(11, "injected resource failure")
        with mock.patch.object(supervisor.subprocess, "Popen", refused):
            self.assertEqual(obj.run(), 1)
        rows = journal(directory)
        self.assertEqual([r[4]["role"] for r in rows if r[2] == "spawn_failed"], ["relay"])
        self.assertEqual([r[4]["role"] for r in rows if r[2] == "never_started"], ["shared", "v0", "v1", "v2"],
                         "a failed spawn also recorded as never started")


class Freshness(unittest.TestCase):
    """PY F4 and F5: absent or stale gauges and the Q13 caps fail the safety row."""
    def live_relay(self):
        """A live process carrying the relay's descriptor flag, as the guard scans it."""
        import subprocess
        import sys
        p = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)", "--i2", "relay"])
        self.addCleanup(p.wait)
        self.addCleanup(p.kill)

    def test_absent_and_stale_gauge(self):
        from i1.common import now
        tmp = s.root()
        self.addCleanup(shutil.rmtree, tmp)
        self.live_relay()
        (tmp/"relay.ready").write_bytes(encode(dict(role="relay", at=now())))
        self.assertTrue(supervisor.Gauge(tmp).read()["loss"], "a ready relay without a gauge looked healthy")
        (tmp/"relay.gauge").write_text(json.dumps(dict(role="relay", peak_B=10, high=1, lost=False,
                                                       at=now()-20_000_000)))
        self.assertTrue(supervisor.Gauge(tmp).read()["loss"], "a 20 s old gauge looked healthy")
        (tmp/"relay.gauge").write_text(json.dumps(dict(role="relay", peak_B=10, high=1, lost=False, at=now())))
        row = supervisor.Gauge(tmp).read()
        self.assertEqual((row["loss"], row["gauge_stale"]), (False, []))
        (tmp/"relay.gauge").write_text(json.dumps(dict(role="relay", peak_B=10, high=1, lost=False,
                                                       at=now()-20_000_000)))
        (tmp/"relay.end").write_bytes(b"{}")      # a finished role need not keep its gauge fresh
        self.assertFalse(supervisor.Gauge(tmp).read()["loss"])
        (tmp/"relay.end").unlink()
        self.assertEqual(supervisor.journals(tmp, now, alive=set())[3], [], "a dead role must keep no gauge fresh")

    def test_storage_caps(self):
        from i2.capture.storage import Caps
        tmp = s.root()
        self.addCleanup(shutil.rmtree, tmp)
        with (tmp/"sparse").open("wb") as f:
            f.truncate(Caps().setup+1)
        self.assertTrue(supervisor.Gauge(tmp).read()["loss"], "setup attempt over its Q13 cap looked healthy")
        (tmp/"release.staged").write_bytes(b"{}")
        self.assertFalse(supervisor.Gauge(tmp).read()["loss"])
        with (tmp/"sparse").open("r+b") as f:
            f.truncate(Caps().media+1)
        row = supervisor.Gauge(tmp).read()
        self.assertTrue(row["loss"], "media attempt over its Q13 cap looked healthy")
        self.assertEqual((row["storage_over"], row["storage_cap_B"]), (True, Caps().media))


COMPARISON = __import__("i2.order", fromlist=["comparison"]).comparison()[0].slot


def small(slot):
    """Test-only synthetic admission: every media role 1 MiB, far inside M."""
    from i2 import plan
    roles = [r for r in plan.topology(slot) if r in supervisor.MEDIA]
    return dict(native={r: dict(rows=1, bound_B=1 << 20, budget_B=1 << 20, media_B=1 << 20) for r in roles}, other={},
                total_B=len(roles) << 20, cap_B=live.Caps().media, headroom_B=0)


class Bootstrap(unittest.TestCase):
    """PY F13, F14 and LD F11: proof, reservation and directory before anything runs."""
    def series(self):
        series = s.root()
        self.addCleanup(shutil.rmtree, series)
        (series/"attempts").mkdir()
        return series, series/"attempts"/s.RUN

    def call(self, directory, series, slot=s.LIFE, **kw):
        from unittest import mock
        seen = []
        with mock.patch.object(supervisor, "run", intercepted(seen)):
            try:
                live.attempt(directory, slot, 1, s.RUN, prepare=s.synthetic({}, series), command=s.command,
                             series_root=series, precheck=s.quota, ports=(), **kw)
            except Sentinel:
                return seen, None
            except ValueError as exc:
                return seen, str(exc)
            except Exception as exc:
                return seen, type(exc).__name__
        return seen, "returned"

    def test_unauthorized_bootstrap_refuses(self):
        import inspect
        series, directory = self.series()
        kw = {k: v for k, v in dict(storage=s.Ledger()).items() if k in inspect.signature(live.attempt).parameters}
        seen, error = self.call(directory, series, **kw)
        self.assertEqual(len(seen), 0, "bootstrap reached supervision without an authorized spend")
        self.assertEqual(error, "no authorized reservation for this bootstrap")
        self.assertFalse(directory.exists())

    def test_one_bootstrap_per_spend(self):
        series, directory = self.series()
        sha = s.authorize(series)
        self.assertEqual(len(self.call(directory, series, storage=s.Ledger(), authorization=sha)[0]), 1)
        other = series/"again"/s.RUN
        seen, error = self.call(other, series, storage=s.Ledger(), authorization=sha)
        self.assertEqual((len(seen), error, other.exists()), (0, "no authorized reservation for this bootstrap", False))

    def test_reservation_before_spawn(self):
        series, directory = self.series()
        kw = s.bound(series)
        seen, error = self.call(directory, series, **kw)
        self.assertTrue(bool(seen) and bool(seen[0]["reserved"]), "no native reservation before spawn")
        expected = live.budget(s.LIFE)["native"]
        self.assertEqual(seen[0]["reserved"], sorted(r+".reserved" for r in expected))
        for role, x in expected.items():
            doc = __import__("i1.launch", fromlist=["load"]).load(directory/(role+".reserved"))
            self.assertEqual((doc["role"], doc["budget_B"]), (role, x["budget_B"]))
        self.assertEqual(kw["storage"].reserved, [(r, x["budget_B"]) for r, x in expected.items()])

    def test_bootstrap_sync_lead(self):
        """Charge 40 ms per WAL flush on a deterministic bootstrap clock."""
        from unittest.mock import patch
        from i2 import plan
        from i2.entry import ledger
        series, directory = self.series()
        start = 1_000_000_000
        clock = s.Clock(start)
        ctx = plan.Context(s.LIFE, s.RUN, start+live.MARGIN_US, directory)
        kw = s.bound(series, clock=clock)
        fsync, pending = os.fsync, []

        def sync(fd):
            fsync(fd)
            path = directory/ledger.WAL
            if path.exists() and os.path.samefile(path, fd):
                clock.t += 40_000
                pending.append(ledger.recover(ctx, 1).pending)
                self.assertFalse(list(directory.glob("*.reserved")))

        with patch.object(os, "fsync", sync):
            seen, error = self.call(directory, series, **kw)
        self.assertEqual((len(seen), error), (1, None))
        self.assertLess(clock(), ctx.launch_us)
        self.assertEqual(pending, [kw["storage"].pending])

    def test_bootstrap_sync_failure(self):
        from unittest.mock import patch
        from i2.entry import ledger
        series, directory = self.series()
        kw = s.bound(series)
        fsync = os.fsync

        def fail(fd):
            path = directory/ledger.WAL
            if path.exists() and os.path.samefile(path, fd):
                raise OSError("initial sync")
            fsync(fd)

        with patch.object(os, "fsync", fail):
            self.assertEqual(self.call(directory, series, **kw), ([], "OSError"))
        self.assertFalse(list(directory.glob("*.reserved")))
        self.assertIsNone(kw["storage"].sink)

    def test_budget_refusal(self):
        from fractions import Fraction
        from math import ceil
        from i2.capture import burst
        from i2.capture.storage import LIMITS, MIB, SHARD, WIDTH
        envelope = burst.bounded()
        for role in ("relay", "shared", "v0", "v1", "v2"):
            self.assertEqual(live.census_rows(s.FULL, role), envelope[role]["rows"])
        from i2.entry import release, timeline
        for slot in (s.LIFE, s.PRESSURE, s.FULL):
            d = timeline.deadlines(slot, 10**9)
            grid = ceil((d.reap-d.B)/10_000)+1
            for role in live.budget(slot)["native"]:
                # Three rows per session on every 10 ms monitor slot from B through the hard reap.
                self.assertGreaterEqual(live.planned_rows(slot, role),
                                        live.census_rows(slot, role)+3*release.sessions(slot, role)*grid,
                                        "the monitor's per-sample rows are not planned over the outer time")
        for slot in (s.LIFE, s.PRESSURE, s.FULL):
            for role, x in live.budget(slot)["native"].items():
                # B_r covers W4 `native` (reserve + rows x WIDTH + both shard ends); media_B is the RECORD 6 share.
                self.assertGreaterEqual(x["bound_B"], MIB+x["rows"]*WIDTH+2*WIDTH*ceil(x["rows"]/SHARD))
                self.assertEqual(x["media_B"], Fraction(live.budget(slot)["media_avail_B"]*x["rows"], sum(y["rows"] for y in live.budget(slot)["native"].values()))//MIB*MIB)
        self.assertEqual(live.budget(s.PRESSURE)["other"]["proxy"], LIMITS["proxy"])
        b = live.admit(s.FULL)
        self.assertLessEqual(b["setup_total_B"], b["setup_cap_B"])
        series, directory = self.series()
        options = dict(slot=s.FULL, handoff=handoff(s.FULL.profile), **s.bound(series, slot=s.FULL))
        with s.insufficient_setup():
            self.assertEqual(self.call(directory, series, **options), ([], "setup budget exceeds the setup attempt cap"))
        self.assertFalse(directory.exists())
        seen, error = self.call(directory, series, **options)
        self.assertEqual((len(seen), error, directory.exists()), (1, None, True))
        self.assertLessEqual(live.budget(s.LIFE)["total_B"], live.budget(s.LIFE)["cap_B"])
        self.assertLessEqual(live.budget(s.PRESSURE)["total_B"], live.budget(s.PRESSURE)["cap_B"])

    def test_unbound_ledger_refuses(self):
        series, directory = self.series()
        seen, error = self.call(directory, series, authorization=s.authorize(series))
        self.assertEqual((len(seen), error, directory.exists()), (0, "native reservation ledger not bound", False))

    def test_vetoed_bootstrap_refuses(self):
        from i2.entry import authority
        series, directory = self.series()
        kw = s.bound(series)
        authority.veto(series, "halt", "student")
        seen, error = self.call(directory, series, **kw)
        self.assertEqual((len(seen), error, directory.exists()), (0, "vetoed", False))

    def test_bootstrap_matches_try(self):
        series, directory = self.series()
        sha = s.authorize(series, 1)
        from unittest import mock
        with mock.patch.object(supervisor, "run", intercepted([])):
            try:
                live.attempt(directory, s.LIFE, 2, s.RUN, prepare=s.synthetic({}, series), command=s.command,
                             series_root=series, precheck=s.quota, ports=(), storage=s.Ledger(), authorization=sha)
            except (Sentinel, ValueError) as exc:
                error = str(exc)
        self.assertEqual((error, directory.exists()), ("no authorized reservation for this bootstrap", False))

    def test_bootstrap_matches_slot(self):
        import inspect
        series, directory = self.series()
        sha = s.authorize(series, 1)                 # row 3, lifecycle A
        kw = {k: v for k, v in dict(storage=s.Ledger(), authorization=sha, admission=small).items()
              if k in inspect.signature(live.attempt).parameters}
        seen, error = self.call(directory, series, slot=s.PRESSURE, handoff=handoff(s.PRESSURE.profile), **kw)
        self.assertEqual(len(seen), 0, "a lifecycle authorization bootstrapped the pressure slot")
        self.assertEqual((error, directory.exists()), ("no authorized reservation for this bootstrap", False))

    def test_guard_watches_veto(self):
        from i2.entry import authority
        series, directory = self.series()
        seen, error = self.call(directory, series, **s.bound(series))
        self.assertTrue(bool(seen) and callable(seen[0]["vetoed"]), "the guard does not watch the series veto")
        self.assertFalse(seen[0]["vetoed"]())
        authority.veto(series, "halt", "student")
        self.assertTrue(seen[0]["vetoed"]())

    def test_w4_storage_accepts_setup_budgets(self):
        from i2.capture.storage import GIB, Remaining, Storage
        series, directory = self.series()
        storage = Storage()
        storage.quota(Remaining(), 400*GIB, 16*GIB, 0)
        seen, error = self.call(directory, series, **s.bound(series, storage=storage))
        self.assertEqual((len(seen), error, storage.stage, storage.pending), (1, None, "setup", {r: x["budget_B"] for r, x in live.admit(s.LIFE)["native"].items()}))

    def test_cursor_reserved_directory(self):
        import inspect
        series, directory = self.series()
        directory.mkdir(mode=0o700)               # as i2/cursor.py `step` creates it
        first = COMPARISON
        kw = {k: v for k, v in dict(**s.bound(series, slot=first), reserved=True, admission=small).items()
              if k in inspect.signature(live.attempt).parameters}
        seen, error = self.call(directory, series, slot=first, handoff=handoff(first.profile), **kw)
        self.assertEqual((error, len(seen)), (None, 1), "the cursor's reserved directory was refused")
        other = series/"again"/s.RUN
        other.mkdir(mode=0o700, parents=True)
        (other/"stray").touch()
        seen, error = self.call(other, series, slot=first, handoff=handoff(first.profile),
                                **s.bound(series, slot=first, reserved=True, admission=small))
        self.assertEqual((len(seen), error), (0, "reserved attempt directory"))

    def test_reservations_must_match(self):
        """Pre-spend reservations must name this run and the admitted budget."""
        series, directory = self.series()
        kw = s.bound(series)
        docs = live.reserve(s.Ledger(), s.LIFE, s.RUN, live.admit(s.LIFE))
        for name, bad in (("other run", {r: dict(d, run="00000000000000ff") for r, d in docs.items()}),
                          ("missing role", {r: d for r, d in docs.items() if r != "v2"}),
                          ("extra role", dict(docs, proxy=dict(docs["relay"], role="proxy")))):
            with self.subTest(name):
                seen, error = self.call(directory, series, reservations=bad, **kw)
                self.assertEqual((len(seen), error), (0, "native reservations"))
        seen, error = self.call(directory, series, reservations=docs, **kw)
        self.assertEqual((len(seen), error), (1, None))
        self.assertEqual(kw["storage"].reserved, [], "pre-spend reservations were charged twice")

    def test_bootstrap_names_the_start(self):
        """FIXPY1 residuals (PY F13, LD F11): the spend is bound to the run the
        ladder's begin row or the cursor's pending Permission opened, and a
        reserved directory must be that Permission's attempt directory."""
        series, directory = self.series()
        kw = s.bound(series)
        led = series/"readiness"/"ledger"
        rows = led.read_bytes().splitlines(keepends=True)
        led.write_bytes(rows[0]+rows[1].replace(s.RUN.encode(), b"00000000000000a2"))
        seen, error = self.call(directory, series, **kw)
        self.assertEqual((len(seen), error), (0, "bootstrap names another start"))
        series, directory = self.series()
        first = COMPARISON
        kw = s.bound(series, slot=first, reserved=True, admission=small)
        history = series/"history"
        lines = history.read_bytes().splitlines(keepends=True)
        history.write_bytes(lines[0]+lines[1].replace(s.RUN.encode(), b"00000000000000a3"))
        directory.mkdir(mode=0o700)
        seen, error = self.call(directory, series, slot=first, handoff=handoff(first.profile), **kw)
        self.assertEqual((len(seen), error), (0, "bootstrap names another start"),
                         "a spend bootstrapped a run its Permission does not name")
        series, directory = self.series()
        elsewhere = series/"elsewhere"/s.RUN
        elsewhere.mkdir(mode=0o700, parents=True)
        seen, error = self.call(elsewhere, series, slot=first, handoff=handoff(first.profile),
                                **s.bound(series, slot=first, reserved=True, admission=small))
        self.assertEqual((len(seen), error), (0, "bootstrap names another start"),
                         "a directory other than the cursor's reservation was accepted")


class Recompute(unittest.TestCase):
    """PY F16: after a guard timeout the manifest is recomputed only in a bounded, reaped child."""
    def test_guard_timeout_no_inline_prepare(self):
        from unittest import mock
        series = s.root()
        self.addCleanup(shutil.rmtree, series)
        directory = series/s.RUN
        calls, me = series/"calls", os.getpid()
        base = s.synthetic({}, series)

        def prepare(ctx, number):
            with calls.open("a") as f:
                f.write(f"{os.getpid()}\n")
            if os.getpid() == me:
                raise Sentinel("preparation in the caller")
            time.sleep(5)
            return base(ctx, number)

        def deadline(directory, d, work, **kw):
            return 3, dict(reason="deadline", status=-9, clean=False)
        with mock.patch.object(supervisor, "run", deadline), mock.patch.object(live, "RECOMPUTE_US", 300_000, create=True):
            try:
                live.attempt(directory, s.LIFE, 1, s.RUN, prepare=prepare, command=s.command, series_root=series,
                             ports=(), **s.measured(series))
            except (Sentinel, ValueError):
                pass
        pids = [int(x) for x in calls.read_text().split()] if calls.exists() else []
        self.assertFalse(me in pids, "preparation repeated in the caller without a deadline")
        from i1.launch import load
        doc = load(directory/"recompute.json")
        self.assertEqual((doc["killed"], doc["status"]), (True, -int(signal.SIGKILL)))



class Drain(unittest.TestCase):
    """W8-FIXRS item 6 and 6b: the supervisor creates `drain` once every media
    role has `.quiet` (or was reaped) and the proxy has exited. Released roles
    then settle instead of failing W2 settlement at D+3 s, and every exit,
    the later proxy end included, falls within the join offset."""
    def observe(self, slot, **kw):
        directory, att, d, audit, end = Attempts.run_attempt(self, slot=slot, **kw)
        rows = journal(directory)
        return directory, d, audit, end, rows, [r for r in rows if r[2] == "drain"]

    def check(self, directory, d, audit, end, rows, drains):
        exits = {r[4]["role"]: (r[1], r[4]["status"]) for r in rows if r[2] == "exit"}
        self.assertEqual({r: x[1] for r, x in exits.items()}, dict.fromkeys(exits, 0),
                         "a released role failed W2 settlement")
        media = sorted(r for r in exits if r != "proxy")
        self.assertEqual(drains[0][4]["quiet"], media)
        self.assertTrue(all((directory/(r+".quiet")).exists() for r in media))
        if "proxy" in exits:
            self.assertLess(exits["proxy"][0], drains[0][1], "drain while the proxy lived")
        self.assertTrue(all(at <= d.join for at, _ in exits.values()), "an exit after the join offset")
        self.assertEqual([r for r in rows if r[2] == "late_join"], [])
        self.assertEqual((audit.facts.entry, audit.hold, end["clean"]), ("yes", "proxy" in exits, True))
        if "proxy" in exits:
            self.assertEqual([x[3] for x in audit.blocking], ["proxy capture"])

    def test_lifecycle(self):
        seen = self.observe(s.LIFE)
        self.assertEqual(len(seen[-1]), 1, ("no drain after the released roles went quiet",
                                           seen[2].blocking, seen[2].cause, seen[3].get("stop")))
        self.check(*seen)

    def test_pressure(self):
        seen = self.observe(s.PRESSURE, handoff=handoff(s.PRESSURE.profile), admission=small)
        self.assertEqual(len(seen[-1]), 1, "no drain after the released roles went quiet")
        self.check(*seen)

    def launcher(self):
        from i2 import plan
        from i2.entry import timeline
        series = s.root()
        self.addCleanup(shutil.rmtree, series)
        directory = series/s.RUN
        directory.mkdir()
        B = 7_000_000_000
        ctx = plan.Context(s.PRESSURE, s.RUN, B, directory)
        obj = supervisor.Launcher(s.synthetic({}, series)(ctx, 1), timeline.deadlines(s.PRESSURE, B), series,
                                  s.command, precheck=s.quota, clock=s.Clock(B), material=lambda: -1,
                                  handoff=handoff(s.PRESSURE.profile))
        self.addCleanup(obj.log.close, B, {})
        return directory, obj

    def test_quiescent_waits_for_proxy(self):
        directory, obj = self.launcher()
        obj.children = {r: supervisor.Child(r, None, 1) for r in ("relay", "proxy", "v0")}
        (directory/"relay.quiet").touch()
        (directory/"v0.quiet").touch()
        self.assertFalse(obj.quiescent(), "drain while the proxy lived")
        obj.children["proxy"].status = 0
        self.assertTrue(obj.quiescent())
        (directory/"v0.quiet").unlink()
        self.assertFalse(obj.quiescent(), "drain before a live sender went quiet")
        obj.children["v0"].status = 4                  # a reaped role cannot write its marker
        self.assertTrue(obj.quiescent())

    def test_hurried_stop_never_drains(self):
        import subprocess
        directory, obj = self.launcher()
        obj.clock = live.now
        obj.d = replace(obj.d, stop=live.now()+3_000_000, reap=live.now()+5_000_000)
        child = subprocess.Popen(["/bin/sleep", "30"])
        self.addCleanup(lambda: child.poll() is None and (child.kill(), child.wait()))
        obj.children = {"relay": supervisor.Child("relay", child, 1)}
        (directory/"relay.quiet").touch()
        obj.finish(None, hurry=True)
        self.assertFalse((directory/"drain").exists(), "a hurried safety stop created drain")


class Teardown(unittest.TestCase):
    """W8-FIXRS item 5: a withheld role seals zero production only after its
    teardown (runtime join bounded at 0.5 s). GRACE_US before SIGTERM covers
    that bound; a role still tearing down at SIGTERM leaves no seal and is
    never an ordinary setup failure."""
    def test_grace_covers_teardown(self):
        self.assertGreater(supervisor.GRACE_US, supervisor.TEARDOWN_US)
        slow = supervisor.TEARDOWN_US+300_000
        behavior = {r: {"teardown_us": slow} for r in ("relay", "shared", "v0", "v1")}
        behavior["v2"] = {"ready_at_us": 18_300_000, "teardown_us": slow}
        directory, att, d, audit, end = Attempts.run_attempt(self, behavior)
        self.assertEqual(audit.cause, "readiness")
        self.assertTrue(audit.facts.retry_evidence, "a teardown within the bound lost the ordinary retry")
        self.assertEqual([r for r in journal(directory) if r[2] == "signal"], [])

    def test_teardown_past_grace(self):
        behavior = {"v2": {"ready_at_us": 18_300_000}, "v1": {"teardown_us": supervisor.GRACE_US+1_000_000}}
        directory, att, d, audit, end = Attempts.run_attempt(self, behavior)
        self.assertFalse((directory/"v1.closed").exists())
        self.assertIn(("v1", None, "gap", "signalled participant"), audit.issues.rows)
        self.assertFalse(audit.facts.retry_evidence, "a role killed during teardown earned a retry")


class ProxyBind(unittest.TestCase):
    """W8-FIXRS item 3: the proxy's ordinary bind refusal (zero-production seal
    with cause bind, exit 0, before link.ready) reconstructs as `setup`."""
    def test_proxy_bind_is_setup(self):
        directory, att, d, audit, end = Attempts.run_attempt(
            self, {"proxy": {"setup_exit": 0, "setup_cause": "bind"}}, slot=s.PRESSURE,
            handoff=handoff(s.PRESSURE.profile), admission=small)
        self.assertEqual(load(directory/"proxy.closed")["cause"], "bind")
        self.assertEqual((audit.facts.entry, audit.cause, audit.never_started), ("no", "setup", ("v0",)))
        self.assertTrue(audit.facts.retry_evidence, "the proxy bind refusal was not an ordinary setup cause")
        overall = progression.overall(att, recommend(att, audit.facts), audit.facts)
        self.assertEqual((overall.verdict, overall.next_action), ("SETUP_RETRY", "retry"))


class SetupBoundary(unittest.TestCase):
    def test_setup_edge_and_staging(self):
        from i2.capture.storage import Caps
        tmp = s.root()
        self.addCleanup(shutil.rmtree, tmp)
        for staged in (False, True):
            if staged:
                (tmp/"release.staged").touch()
            for extra in (0, 1):
                with (tmp/"sparse").open("wb") as f:
                    f.truncate(Caps().setup+extra)
                row = supervisor.Gauge(tmp).read()
                self.assertEqual(row["storage_cap_B"], Caps().media if staged else Caps().setup)
                self.assertEqual(row["storage_over"], bool(extra) and not staged)


if __name__ == "__main__":
    unittest.main()
