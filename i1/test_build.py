"""Step 6 offline fixtures. No link, endpoint, emulator or media series."""
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from i1 import accounting as ac, reductions as rd
from i1.checker import adjudicate, pairing, progress
from i1.common import encode, digest, g, u, tick_size
from i1.oracle import csv_rows
from i1.plan import read_table
from i1.records import Recorder, replay, worksheet

RUN = "000000000000001a"
T = 20000000
D = T+17000000
FOCUS = (10, 1, digest(b"bound"), T)


def expect(test, row, through, result):
    keys = list(row)[list(row).index(through)+1:]
    test.assertEqual({k: "-" if result[k] is None else str(result[k]) for k in keys},
                     {k: row[k] for k in keys}, row["case"])


def expand(path, signals, release):
    """Convert §6.1 inputs only. The reducer has no token vocabulary."""
    s = set(signals.split())
    yes = release == "yes"
    a = Recorder(path/"launcher", RUN, "launcher")
    def emit(time, kind, **values):
        assert a.put(time, kind, a.id[2], **values)
    emit(100, "setup", bind_errno=int("bind_busy" in s)*98, publish_ok=3-int("missing_publish_ok" in s),
         enqueued="closed_enqueue" not in s)
    emit(200, "installed", mapping="bad" if "wrong_policy" in s else "moqt-v2", expiry=None, grant=16384)
    emit(18000000+int("late_ready" in s), "ready", generation=1)
    if "ok_then_closed" in s:
        emit(18200000, "revoke", generation=1)
    if "release_journal_lost" not in s:
        emit(18500000, "interlock", published=yes, closed=not yes, generated=0, generation=1)
    emit(D, "host", rss=2**32+int("rss_over" in s), output=0, late_join=int("join_over" in s),
         stop=bool({"stop_sealed", "watchdog_stop"} & s), cause="cause_unsealed" not in s)
    a.close(D, {})
    if release == "no" and "media_before_release" not in s:
        return
    a = Recorder(path/"relay", RUN, "relay")
    grant = 100 if "grant_100" in s else 16384
    emit(T-3000000, "installed", mapping="moqt-v2", expiry=100 if "policy_timer" in s else None, grant=grant)
    emit(T, "path", peer=47801 if "wrong_route" in s else 47802, selected=False, opened="unintended_forward" in s)
    if "open_blocked" in s:
        emit(T, "credit", grant=grant)
        n = next((int(x[5:]) for x in s if x.startswith("next_")), None)
        def branch(index, op):
            emit(T, "open", op=op, max=grant, index=index, member=index, poll=0)
        for index in range(n or 0):
            branch(index, "open")
            branch(index, "release")
        branch(n, "refused")
        if n == grant:
            branch(n, "cancel")
    if s & {"reject_under_cap", "drop_no_balance"}:
        emit(T, "capacity", before=149 if "preanchor_150" in s else None, limit=160, size=1)
    if "tick_age_150001" in s:
        emit(T+150001, "tick", due=T)
    history = "commit12_plus1" in s
    if history or s & {"reports_0_8_end", "reports_0_8_wait", "wire_8_then_10"}:
        for j in range(12 if history else 9):
            emit(T+g(j)+10, "report", index=j, read=T+g(j)+9)
        if history:
            emit(T+g(15)+1, "report", index=12, read=T+g(15)-1)
        elif "wire_8_then_10" in s:
            emit(T+g(10), "report", index=10, read=T+g(10))
        if "reports_0_8_end" in s:
            emit(T+g(11), "terminal", transport="eof")
    if "decision_log_lost" not in s:
        at = T+g(15)+(150001 if "freeze_150001" in s else 5)
        emit(at, "freeze", index=15, cutoff=at if "cutoff_shifted" in s else T+g(15),
             winner=12 if "use12_at15" in s else 11 if "use11_at15" in s else None,
             closed="join_closed" in s or "cutoff_shifted" in s)
        if "use12_at16" in s:
            emit(T+g(16)+5, "freeze", index=16, cutoff=T+g(16), winner=12, closed=False)
    if "tail_drop" in s:
        emit(T+3000000, "proxy", queued=84000, size=1200, drop=True,
             rate=66000000 if "wrong_edge" in s else 13600000, planned=13600000)
    if s & {"disconnect", "disconnect_before_first", "partial_reset", "unexplained_crash"}:
        emit(T, "terminal", transport="reset" if "partial_reset" in s else
             "none" if "unexplained_crash" in s else "disconnect", crash="unexplained_crash" in s, exit=1)
    if "handoff" in s:
        emit(T+1, "handoff", bytes=32)
    emit(D, "schedule", generated="skip_due_no_terminal" not in s, terminal=False)
    post = int("post_terminal_accounted" in s)
    emit(D, "socket", drops=int("socket_overflow" in s), cut=None if "carrier_gap" in s else D-1,
         sent=10+post, post=post, read=10)
    emit(D, "timer", idle=True, slip=20001 if "idle_slip_20001" in s else 0)
    emit(D, "telemetry", cwnd=None if "cwnd_missing" in s else 12000, hist=None if "optional_hist_missing" in s else [])
    a.close(D, {"tasks": int("task_leak" in s)})
    a = Recorder(path/"v0", RUN, "v0", cap=1 if "receiver_overflow" in s else None)
    n = 0 if "closed_coverage" in s else 1+int("duplicate_media" in s)
    for j in range(n):
        at = T-3000000 if "media_before_release" in s else T+1+j
        emit(at, "read", id=j, session=10, ordinal=1)
        a.put(at, "validation", "v0", id=j, read=at, digest=digest(b"x") if "bad_filler" in s else FOCUS[2])
    a.put(D, "receiver", "v0", session=10, clock=True, reads=n, validations=n, readers=0, pending=0)
    a.close(D, {})
    if "receiver_gap" in s:
        (path/"v0"/"seal").rename(path/"v0"/"missing")


class Dispositions(unittest.TestCase):
    def test_all_51_encoded(self):
        for row in csv_rows("dispositions"):
            with self.subTest(row["case"]), TemporaryDirectory() as tmp:
                root = Path(tmp)
                expand(root, row["signals"], row["release"])
                result = adjudicate(root, RUN, int(row["try"]), T, FOCUS, D)
                expect(self, row, "signals", result)

    def test_malformed_release_retains_receiver_and_fault(self):
        for role, part in (("launcher", -1), ("relay", 0)):
            with TemporaryDirectory() as tmp:
                root = Path(tmp)
                expand(root, "ok", "yes")
                f = root/role/"00000.i1"
                raw = f.read_bytes().splitlines(True)
                raw[part] = raw[part].replace(b"end", b"END").replace(b"records.1", b"records.2")
                f.write_bytes(b"".join(raw))
                result = adjudicate(root, RUN, 1, T, FOCUS, D)
                self.assertEqual((result["verdict"], result["focus_L1"], result["relaunch"]), ("UNKNOWN", "valid", 0))
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            expand(root, "release_journal_lost receiver_gap wrong_route", "uncertain")
            result = adjudicate(root, RUN, 1, T, FOCUS, D)
            self.assertEqual((result["verdict"], result["focus_L1"]), ("FAULT", "unknown"))
            self.assertTrue({"release", "continuity", "route or suppression"} <= {x[-1] for x in result["issues"]})

    def test_receiver_terminal_d_and_late_validation(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            expand(root, "ok", "yes")
            self.assertEqual(adjudicate(root, RUN, 1, T, FOCUS, T)["focus_L1"], "absent")
            self.assertEqual(adjudicate(root, RUN, 1, T, FOCUS, T+1)["focus_L1"], "valid")
            self.assertEqual(adjudicate(root, RUN, 1, T, (10, 2, *FOCUS[2:]), D)["verdict"], "FAULT")

    def test_no_survivor_pairing(self):
        plan = [("x", "r"), ("y", "r")]
        xy = [("x", 1, "CLEAN"), ("y", 1, "OUTCOME")]
        for reason, extra in (("SETUP_EXHAUSTED", []), ("UNKNOWN", [("r", 2, "CLEAN")])):
            out = pairing(plan, xy+[("r", 1, reason)]+extra)
            self.assertEqual(out["missing"], {key: {"r": reason} for key in plan})
            self.assertEqual(out["deviations"], [("r", 2)] if extra else [])
        out = pairing(plan, xy[1:]+[("r", 1, "OUTCOME")])
        self.assertEqual(out["complete"], [plan[1]])
        self.assertFalse(out["summary"])

    def test_shard_rotation_and_sticky_loss(self):
        for lost in (True, False):
            with TemporaryDirectory() as tmp:
                root = Path(tmp)/"v0"
                log = Recorder(root, RUN, "v0", cap=3, queue=8, shard=2)
                for i in range(3):
                    self.assertTrue(log.put(i, "validation", "v0", index=i))
                if lost:
                    for kind in ("read", "disconnect"):
                        self.assertFalse(log.put(3, kind, "v0"))
                seal = log.close(4, {})
                rows = []
                def read():
                    replay(root, RUN, "v0", rows.append, cap=3, queue=8, shard=2)
                if lost:
                    self.assertRaises(ValueError, read)
                    self.assertEqual(seal["first_loss"][:3], [4, 3, "v0"])
                    self.assertEqual(seal["lost"], 2)
                else:
                    read()
                self.assertEqual([x[0] for x in rows], [1, 2, 3])
                self.assertEqual(seal["shards"], 2)
                self.assertLessEqual(seal["bytes_high"], 8192)

    def test_storage_and_preanchor(self):
        s = worksheet()
        self.assertEqual(sum(v["rows"] for v in s["roles"].values()), 8454144)
        self.assertGreater(s["margin_B"], 0)
        self.assertRaises(ValueError, worksheet, 2048)
        self.assertEqual(ac.capacity(read_table()), [(150, 7), (1109121, 10)])


class Reductions(unittest.TestCase):
    def test_four_tables(self):
        for name, through in (("boundary", "sealed"), ("proxy", "service"), ("pressure", "history"), ("windows", "service_B")):
            for row in csv_rows(name):
                with self.subTest(row["case"]):
                    values = list(row.values())[1:list(row).index(through)+1]
                    if name == "windows":
                        result = rd.window(*map(rd.ranges, values[:6]), int(values[-1]))
                    elif name == "pressure":
                        result = rd.pending(*map(int, values[:3]), *map(rd.ranges, values[3:5]), int(values[5]))
                    else:
                        result = getattr(rd, name)(*(None if v == "-" else int(v) for v in values))
                    expect(self, row, through, result)

    def test_grid_last_bin_skip_and_duplicate(self):
        rows = [(2000000+i*10000, 2000001+i*10000, 1, True) for i in range(100)]
        denials = [(2999999-i*10000, ["conn", "stream"]) for i in range(50)]+[(2000000, ["pacing", "local"])]
        stats = rd.grid(2, rows, denials, [], [(3000000, 1615000)])
        self.assertEqual((stats["transport"], stats["blocks"], stats["proxy"]), (1, 50, 0))
        self.assertEqual(rd.grid(2, rows+[rows[1]], denials, [], [])["transport"], 0)
        self.assertEqual(rd.grid(2, rows[1:], denials, [], [])["skipped"], [0])

    def test_exposure_and_progression(self):
        for row in csv_rows("progression"):
            script = row["missing"]
            from i1.checker import REQUIRED
            bits = dict.fromkeys(REQUIRED.get(row["slot"], ()), True)
            if script in bits:
                bits[script] = False
            if script in ("report59_wait", "reset_after29"):
                waiting = script == "report59_wait"
                end = 3000001 if waiting else 999999
                reports = [(j, g(j)+1, g(j)+1, 0, 32, 32, False) for j in range(59 if waiting else 30)]
                receipts = {j: g(j)+2 for j in range(len(reports))}
                if waiting:
                    reports.append((59, 1999999, 1999999, 0, 32, 0, True))
                ticks = [(j, u(j)+1, u(j)+1, 0, tick_size(j), tick_size(j), False) for j in range(360)]
                seconds = []
                for sec in (2, 3):
                    positive = set(range(100))
                    stats = rd.window(positive, positive, set(), set(), set(), {9}, 1615000 if sec == 2 else 0)
                    r = rd.exposure("report", sec, reports, end, receipts, True, stats)
                    t = rd.exposure("tick", sec, ticks, 7000000, {j: u(j)+2 for j in range(360)}, True, stats)
                    if sec == 2:
                        self.assertEqual(r["wait_us"], 1000000 if waiting else 0)
                        self.assertEqual(r["first"], [])
                        self.assertEqual(r["scheduled"], list(range(60, 90)))
                        self.assertEqual(len(t["work"]), 90)
                    seconds.append(t["claim"] and r["claim"])
                bits["exercise"] = any(seconds)
            expect(self, row, "missing", dict(zip(("advance", "final_if_rest_pass"), progress(row["slot"], row["local"], bits))))

    def test_proxy_continuous_and_fault(self):
        # Two backlogged packets after the initial burst drains the bucket.
        events = [(0, 1, "input", (1, 4096, False)), (0, 2, "input", (2, 1200, False)),
                  (0, 3, "service", 1), (0, 4, "poll", 706), (706, 5, "timer", None),
                  (706, 6, "service", 2), (10000, 7, "send", 1), (10706, 8, "send", 2)]
        self.assertEqual(rd.proxy_replay(events, [], 13600000)[0]["out"], 5296)
        for i, change in ((3, 1000), (5, 1), (7, 1)):
            bad = list(events)
            bad[i] = (*bad[i][:3], change)
            self.assertRaises(ValueError, rd.proxy_replay, bad, [], 13600000)

    def test_socket_fence_and_final_short(self):
        offers = [((1, 1), 1, 2100, 1200, "pending"), ((1, 2), 1, 2100, 1200, "sent"),
                  ((1, 4), 2, 70, None, "sent")]
        args = [offers, [((1, 3), 1200, None, False, False)], (99, 0), (99, 0), (1, 1), (1, 4), [900]]
        self.assertEqual(rd.segments(2100, 1200), (1200, 900))
        self.assertEqual(rd.carrier(*args)["post_B"], 70)
        for index, change in ((3, (99, 1)), (3, (100, 0)), (6, []), (0, offers+[offers[-1]])):
            bad = args[:]
            bad[index] = change
            self.assertRaises(ValueError, rd.carrier, *bad)


class Launcher(unittest.TestCase):
    def setUp(self):
        from i1.launch import Interlock, bindings
        from i1.schema import Context
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)/RUN
        root.mkdir()
        self.t = 18000000
        self.lock = Interlock(Context("smoke", "step", RUN, T, root), "a"*64, lambda: self.t)
        self.log = Recorder(root/"launcher", RUN, "launcher")
        self.addCleanup(lambda: None if self.log.closing else self.log.close(D, {}))
        self.refs = {}
        for role in self.lock.roles:
            ids = {key: 1 for key in bindings(self.lock.ctx, role)}
            grants = [[16384]*4]*(4 if role == "relay" else 0 if role == "proxy" else 1)
            self.refs[role] = self.lock.ready(role, ids, grants)

    def commit(self):
        return self.lock.commit(self.refs, lambda _: True, self.log)

    def test_revoke_first_and_stale_generation(self):
        self.t = 18500000
        self.assertRaises(ValueError, self.lock.revoke, "relay", "0/sink", 2)
        self.assertFalse(self.lock.revoke("relay", "0/sink", 1))
        self.assertRaises(ValueError, self.commit)
        self.lock.withhold()
        self.assertFalse(self.lock.release.exists())
        self.assertFalse(self.lock.due("v2", T))
        self.assertRaises(FileNotFoundError, self.lock.observe, "v2")

    def test_commit_first_then_loss_and_due_gate(self):
        self.t = 19000000
        release = self.commit()
        self.assertTrue(self.lock.revoke("relay", "0/sink", 1))
        self.assertRaises(ValueError, self.lock.withhold)
        self.assertRaises(ValueError, self.commit)
        self.t = 19750000
        self.assertEqual(release, self.lock.observe("shared"))
        self.assertFalse(self.lock.due("shared", T))
        self.t += 1
        self.assertRaises(ValueError, self.lock.observe, "v1")
        self.t = T
        self.assertTrue(self.lock.due("shared", T))
        self.assertFalse(self.lock.due("shared", T+1))
        self.assertFalse(self.lock.due("relay", T))

    def test_boundaries_and_no_second_release(self):
        for self.t in (18499999, 19000001):
            self.assertRaises(ValueError, self.commit)
        self.t = 18500000
        self.assertRaises(ValueError, self.lock.commit, self.refs, lambda r: r != "v2", self.log)
        self.refs["v0"] = self.refs["v1"]
        self.assertRaises(ValueError, self.commit)

    def test_publication_replay_and_evidence_loss(self):
        from i1.checker import Issues
        from i1.launch import publication
        self.t = 18500000
        self.commit()
        for role in self.lock.roles:
            self.lock.observe(role)
        self.log.close(D, {})
        issues = Issues()
        self.assertTrue(publication(self.lock, issues))
        self.assertFalse(issues.rows)
        (self.lock.path/"v2.observed").rename(self.lock.path/"lost")
        self.assertTrue(publication(self.lock, issues))
        self.assertIn(("v2", None, "gap", "observation"), issues.rows)
        self.lock.release.rename(self.lock.path/"unavailable")
        self.assertIsNone(publication(self.lock, issues))
        self.assertEqual(issues.decide(None, 1, "valid", True)["relaunch"], 0)

    def test_host_and_exclusive(self):
        from i1.launch import exclusive, preflight
        path = self.lock.path
        preflight(path, {}, 4 << 30, 13 << 30)
        self.assertRaises(ValueError, preflight, path, {}, (4 << 30)-1, 13 << 30)
        self.assertRaises(ValueError, preflight, path, {}, 4 << 30, (13 << 30)-1)
        with exclusive(path/"one"), self.assertRaises(BlockingIOError), exclusive(path/"one"):
            self.fail("concurrent")


class Accounting(unittest.TestCase):
    def test_credit_stale_and_release_no_regrant(self):
        c = ac.Credit()
        for i in range(16384):
            c.event(i, "open", i, 16384, i, 0)
            c.event(i, "release", i, 16384)
        self.assertRaises(ValueError, c.event, 16384, "open", 16384, 16384, "late", 1)
        c.event(16385, "refused", 16384, 16384, "late", 2)
        c.event(16386, "update", 100, 16384)
        c.event(16387, "refused", 16384, 16384, "late", 3)
        c.event(16388, "update", 16385, 16384)
        c.event(16389, "open", 16384, 16385, "late", 4)
        c.event(16390, "release", 16384, 16385)
        self.assertEqual(c.finish(), dict(peak=1, refused=2, stalled=1, pressure=True,
                                          waits=[("late", 16385, 16389)]))
        self.assertRaises(ValueError, c.event, 16391, "release", 16384, 16385)
        self.assertRaises(ValueError, ac.Credit, 100)

    def test_unique_charge_replay(self):
        slot = ("relay", "B")
        expected = {(slot, "id"): 5, (slot, "next"): 4}
        rows = [(1, *slot, "id", 8, "add", 5, 0, 5), (2, *slot, "next", 8, "wait", 4, 5, 5),
                (3, *slot, "id", 8, "release", 5, 5, 0), (4, *slot, "next", 8, "add", 4, 0, 4),
                (5, *slot, "next", 8, "release", 4, 4, 0)]
        self.assertEqual(ac.resources(rows, {slot: 8}, expected)[slot], 5)
        for bad in (rows[:-1], rows[:3], [rows[0], (2, *rows[0][1:])],
                    [rows[0], (2, *slot, "next", 8, "wait", 3, 5, 5)],
                    [(1, *slot, "id", 7, "add", 5, 0, 5)]):
            self.assertRaises(ValueError, ac.resources, bad, {slot: 8}, expected)

    def test_writer_ties_and_crossing_D(self):
        for order in ("cancel", "positive", "cross"):
            w = ac.Spans(T, D)
            seq = cursor = 0
            for i, name in enumerate(("control", "prefix", "framing", "application")):
                k = (name, i)
                stamp = T-1000+i*100000
                w.record(seq+1, stamp, stamp, "offer", k, cursor, 10)
                w.record(seq+2, stamp, stamp, "positive", k, cursor, 10, 10 if i < 3 else 5)
                seq += 2
                cursor += 10 if i < 3 else 5
            w.record(9, D-1, D-1, "pending", k, cursor, 5)
            if order == "cancel":
                w.record(10, D, D, "cancel", k, cursor)
                self.assertRaises(ValueError, w.record, 11, D, D, "positive", k, cursor, 5, 1)
            else:
                end = D+int(order == "cross")
                w.record(10, D, end, "positive", k, cursor, 5, 1)
                w.record(11, end, end, "cancel", k, cursor+1)
            self.assertEqual(w.inventory("D")["accepted"], 35+int(order == "positive"))
            self.assertEqual(w.inventory("final")["pending"], 0)
            self.assertEqual(w.inventory("pre")["accepted"], 10)
            self.assertEqual(len(w.crossing), int(order == "cross"))
        self.assertRaises(ValueError, ac.receipts, {1: 12}, [(1, D, "valid", 11)], D)
        data = ac.receipts({1: 12, 2: 5}, [(1, D, "valid", 12), (1, D, "valid", 12), (2, D+1, "valid", 5)], D)
        self.assertEqual((data["duplicate"], data["missing"]), (12, 5))


class NativeJournal(unittest.TestCase):
    def test_rust_writer_python_replay_and_oversize(self):
        import subprocess
        from i1.pins import REPO
        for overflow in (False, True):
            with TemporaryDirectory() as tmp:
                rows = [dict(kind=k, at=T+i, session=1, stream=6, object=0) for i, k in
                        enumerate(("raw_accept", "partial", "receipt", "validated", "terminal"))]
                if overflow:
                    rows.extend([dict(kind="receipt", at=D, error="x"*1024), dict(kind="disconnect", at=D)])
                raw = encode(dict(mode="Record", run=int(RUN, 16), events=rows, through=D))
                subprocess.run([REPO/"target/debug/examples/i1_driver"], cwd=tmp, input=raw,
                               capture_output=True, check=True, timeout=10)
                seen = []
                def read():
                    return replay(Path(tmp)/"v0", RUN, "v0", seen.append)
                if overflow:
                    self.assertRaises(ValueError, read)
                else:
                    self.assertEqual(read()["attempted"]["validated"], 1)
                self.assertEqual([r[2] for r in seen], [r["kind"] for r in rows[:5]])


class NativeBindings(unittest.TestCase):
    """One actual schema from both ends of a pressure-shaped inventory, virtual times only."""
    def setUp(self):
        from i1.schema import Context
        from i1.plan import opportunities
        self.ctx = Context("pressure", "step", RUN, T, Path("/offline")/RUN)
        self.ledger = opportunities(self.ctx, read_table(), 10)
        self.events = {"relay": [], "v0": []}
        def event(role, at, kind, **fields):
            self.events[role].append(dict(kind=kind, at=at, connection=1, peer=47805,
                                         session=17 if role == "relay" else 12, **fields))
        for role in self.events:
            event(role, T-10, "bind", **{"in": role == "v0"}, id=0, inc=1, report=False,
                  track="tick", namespace=f"/i1/{RUN}/media")
        n = tick_size(0)
        event("relay", T, "offer", job=[0, 0, 0], n=n, **{"class": "tick"})
        event("relay", T+1, "open", alias=0, group=0, stream=3)
        cursor = 0
        for poll, (stage, accepted) in enumerate((("Open", 1), ("Prefix", 3), ("Framing", 9),
                                                  ("Application", 100), ("Application", n-100)), 1):
            event("relay", T+poll, "poll", poll=poll, stage=stage, start=T+poll, end=T+poll,
                  result="positive", alias=0, group=0, object=0, stream=3, accepted=accepted,
                  cursor=cursor, offered=n if poll == 4 else accepted)
            if poll != 1:
                cursor += accepted
        event("relay", T+6, "handoff", stream=3, length=n, object=0,priority=255)
        event("relay", T+7, "fin", stream=3, cursor=cursor, ok=True)
        event("relay", T+10, "quinn_branch", seq=1, event=[T+1, 1, 1, 1, 0, 16384, 1, 0])
        event("relay", T+10, "quinn_branch", seq=2, event=[T+9, 0, 4, 3, 1, 16384, 0, 1])
        event("v0", T+2, "raw_accept", stream=3)
        event("v0", T+3, "lookup", stream=3, alias=0, group=0, inc=1)
        event("v0", T+4, "header", stream=3, alias=0, group=0, object=0, length=n,priority=0)
        event("v0", T+5, "payload", stream=3, object=0, bytes=1, remaining=n-1)
        event("v0", T+6, "receipt", stream=3, object=0, read=T+6)
        event("v0", T+6, "payload", stream=3, object=0, bytes=n, remaining=0)
        event("v0", T+7, "attestation", stream=3, object=0, read=T+6, gen=T, error=None)
        event("v0", T+9, "rx_end", stream=3)
        for alias in range(0, 66, 2):
            if alias:
                tier = alias//2
                event("v0", T+9, "bind", **{"in": True}, id=alias, inc=1+tier, report=False,
                      track=f"pc.t{(tier-1)//2}."+("base" if tier%2 else "enh"), namespace=f"/i1/{RUN}/media")
            event("v0", T+10, "retire", id=alias)
        for role in self.events:
            event(role, T+10, "stats", a6=[16384]*4+[1, 0], lost=0, delta=[0]*16, cumulative=[0]*16)

    def replay(self, mutation=None):
        from i1.native import Native
        from i1.pins import REPO
        import subprocess
        state = Native(self.ctx, self.ledger)
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            for role, rows in self.events.items():
                data = [r.copy() for r in rows]
                if mutation and role == mutation[0]:
                    data[mutation[1]].update(mutation[2])
                if role == "v0":
                    raw = encode(dict(mode="Record", run=int(RUN, 16), events=data, through=T+7000000))
                    subprocess.run([REPO/"target/debug/examples/i1_driver"], cwd=tmp, input=raw,
                                   capture_output=True, check=True, timeout=10)
                else:
                    writer = Recorder(root/role, RUN, role)
                    for ev in data:
                        self.assertTrue(writer.put(ev.pop("at"), ev.pop("kind"), role, **ev))
                    writer.close(T+7000000, {})
                state.load(root/role, role)
            state.reconcile()
        return state

    def test_hop_offsets_and_independent_inventory(self):
        state = self.replay()
        rows = list(state.materialize())
        self.assertFalse(state.faults)
        self.assertIn("retirement proof",{gap[-1] for gap in state.gaps})
        self.assertFalse(state.coverage)
        self.assertEqual(len(rows), 1380)
        self.assertEqual((rows[0]["D"], rows[0]["accepted"]), ("valid", tick_size(0)))
        self.assertEqual(rows[1]["D"], "unknown")
        counts = state.counts["relay", 1, "D"]
        self.assertEqual((counts["Application"], counts["Prefix"], counts["Framing"]), (208, 3, 9))

    def test_reject_route_cursor_grant_alias_early_and_content(self):
        for role, index, change in (("v0", 2, {"inc": 12}), ("relay", 2, {"stream": 2}),
                                    ("relay", 4, {"cursor": 90}), ("v0", 0, {"peer": 47800}),
                                    ("relay", -1, {"a6": [100]*6}), ("v0", 7, {"error": "bad_filler"}),
                                    ("relay", 1, {"at": T-1}), ("v0", 5, {"read": T-2}),
                                    ("relay", -2, {"seq": 4})):
            with self.subTest(role=role, index=index):
                self.assertTrue(self.replay((role, index, change)).faults)


class JoinAndScore(unittest.TestCase):
    def test_private_join_missing_viewers_and_late_validation(self):
        from i1.native import Native
        from i1.common import decode
        from i1.plan import create, read_master
        from i1.score import tick
        from i1.journal import Member
        with TemporaryDirectory() as tmp:
            plan, pin = create(Path(tmp), 26, 0, "offline", "test", 1, [])
            master = read_master(plan, pin)
            ledger = decode(plan.documents["opportunities.json"])
            private = decode(plan.documents["truth.json"])
            a = Native(plan.context, ledger)
            a.marks[(1, 0, 0, 0)].update(read=D, validated=D+1, bytes=208)
            a.marks[(2, 0, 0, 0)].update(read=D+1, validated=D+2, bytes=208)
            a.coverage.update({("v0", 1), ("v1", 2)})
            for role in ("v0", "v1"):
                a.seals[role] = {"through": D}
            j = a.score_input(master, private, fixture=True)
            self.assertEqual(len(j.ticks), 3780)
            self.assertEqual(len(j.pictures), 1260)
            self.assertEqual([tick(j, Member(v, 0, "a"), 17000000)["received"] for v in (0, 1)], [1, 0])
            self.assertNotEqual(tick(j, Member(2, 0, "a"), 17000000)["received"], 0)
            private["masks"][0][0] ^= 1
            self.assertRaises(ValueError, a.score_input, master, private)

    def test_attempt_inventory_relaunch_requires_positive_proof(self):
        from i1.checker import attempt
        from i1.launch import Interlock, immutable
        from i1.plan import create
        with TemporaryDirectory() as tmp:
            plan, pin = create(Path(tmp), 26, 0, "offline", "test", 1, [])
            root = plan.context.directory
            lock = Interlock(plan.context, pin, lambda: 18500000)
            log = Recorder(root/"launcher", RUN, "launcher")
            lock.withhold()
            log.put(0,"begin","launcher",manifest=pin)
            log.put(0,"sample","launcher",rss_B=1,output_B=0,slip=0,cpu_us=0,load_milli=1)
            for index,role in enumerate(lock.roles):
                log.put(1,"spawn","launcher",role=role,pid=index+1)
                Interlock(plan.context,pin,lambda:2).close_generator(role,"bind",0)
            log.put(3,"stop","launcher",error="bind")
            for role in lock.roles:
                log.put(4,"exit","launcher",role=role,status=1,rss_B=1,cpu_us=1)
            seal=log.close(T, {"children":0},"reset")
            immutable(root/"attempt.json", dict(run=RUN, slot="test",series="offline",attempt=1,
                unjoined=0, failure="bind",published=False,withheld=True,launcher_chain=seal["chain"]))
            self.assertEqual(attempt(plan, pin)[0]["verdict"], "SETUP_RETRY")
            (root/"launcher"/"seal").rename(root/"missing")
            bad, _ = attempt(plan, pin)
            self.assertEqual((bad["verdict"], bad["relaunch"]), ("UNKNOWN", 0))
            self.assertEqual(bad["opportunities"], 53564)

    def test_early_miss_reasons_and_tail(self):
        from i1.native import summarize
        data = [dict(key=(1, 66, 0, j), schedule=T+g(j), D="absent") for j in range(120)]
        data[0].update(read=T+1, commit=T+g(3), validated=T+2, D="valid")
        data[1].update(read=T+g(4), commit=T+g(4)+1, validated=T+g(4)+1, D="valid")
        data[2]["D"] = "unknown"
        stats = summarize(data, T, 120)[1, 66]
        self.assertEqual(stats["reasons"], dict(available=1, validation=1, unknown=1, absent=114))
        self.assertEqual(stats["commit"]["missing"], 118)
        self.assertRaises(ValueError, summarize, data[:-1], T, 120)

    def test_proxy_reject_phantom_edges_and_preload(self):
        self.assertRaises(ValueError, rd.proxy_replay, [(1, 1, "edge", 66000000)], [])
        self.assertRaises(ValueError, rd.proxy_replay, [(101, 1, "edge", 13600000)], [(100, 66000000)])
        self.assertRaises(ValueError, rd.proxy_replay, [(5101, 1, "edge", 66000000)], [(100, 66000000)])
        self.assertEqual(rd.proxy_replay([(100, 1, "edge", 66000000)], [(100, 66000000)])[0]["out"], 0)
        self.assertRaises(ValueError, rd.proxy_replay, [(0, 1, "input", (0, 1200, True))], [])


class Engineering(unittest.TestCase):
    def test_no_cross_second_join(self):
        ticks = dict(connection=1, end=7000000, receipts={}, covered=True, writer_through=7000000, polls=[
            (j, u(j)+1, u(j)+1, 0, tick_size(j), tick_size(j), False) for j in range(360)])
        reports = dict(connection=1, end=3000001, receipts={}, covered=True, writer_through=3000001,
                       polls=[(0, 1999999, 1999999, 0, 32, 0, True)])
        samples = [(t, t, 1, True) for t in range(2000000, 4000000, 10000)]
        queue = [(2000001, 10), (3000001, 10)]
        def run():
            return rd.pressure_seconds(samples, [], queue, [(3010000, 1615000)], ticks, reports)
        result, ok = run()
        self.assertTrue(ok)
        self.assertEqual(result[3]["report"]["wait_us"], 1)
        reports["end"] = 3000000
        result, ok = run()
        self.assertFalse(ok)
        self.assertTrue(result[2]["report"]["exposed"])
        self.assertFalse(result[3]["report"]["exposed"])
        reports["connection"] = 2
        self.assertRaises(ValueError, run)

    def test_fallback_keeps_all_startup(self):
        pictures = [dict(index=i, viewer=1, row=(i+10)%15, occupied=1) for i in range(31)]
        snapshots = {(1, i): dict(layers=[1, 2], winner=0 if i == 3 else None,
                                  reason="stale" if i >= 30 else "startup") for i in range(31)}
        rows = [dict(key=(2, 2, i, 0), selected=True, size=42, opened=T+g(i)) for i in range(31)]
        table = rd.fallback(1, pictures, rows, snapshots, {}, {})
        self.assertEqual([p["bytes"] for p in table["subtotals"]], [126, 504, 630])
        self.assertEqual((table["first_live"], table["later_stale"]), (3, 1))
        self.assertRaises(ValueError, rd.fallback, 1, pictures[1:], rows, snapshots, {}, {})

    def test_wrong_credit_or_missing_setup_proof_cannot_retry(self):
        from i1.checker import Issues
        issues = Issues()
        self.assertEqual(issues.decide(False, 1, "na", False)["relaunch"], 0)
        issues.add("v0", T, "fault", "grant")
        issues.add("v1", T, "gap", "receipt")
        out = issues.decide(False, 1, "unknown", True)
        self.assertEqual((out["verdict"], out["focus_L1"], out["relaunch"]), ("FAULT", "unknown", 0))
        self.assertEqual(len(out["issues"]), 2)


    def test_shaped_journal_absent_balanced_duplicate(self):
        from i1.checker import Issues
        from i1.schema import Context
        for duplicate in (False, True):
            with TemporaryDirectory() as tmp:
                root = Path(tmp)/RUN
                root.mkdir()
                ctx = Context("pressure", "step", RUN, T, root)
                issues = Issues()
                self.assertFalse(rd.link_inventory(ctx, issues))
                self.assertEqual(issues.rows[0][2], "gap")
                log = Recorder(root/"proxy", RUN, "proxy")
                def put(at, action, data, direction="down"):
                    kind = "datagram" if action in ("input", "send") else "wake"
                    self.assertTrue(log.put(at, kind, "proxy", action=action, data=data, direction=direction))
                put(T, "input", [1, 1200, False])
                if duplicate:
                    put(T, "input", [1, 1200, False])
                put(T, "service", 1)
                put(T, "input", [2, 512], "up")
                put(T, "poll", T+10000)
                put(T+10000, "timer", None)
                put(T+10000, "send", 1)
                put(T+10000, "send", 2, "up")
                log.close(T+7000000, {"queues": 0})
                check = Issues()
                output = rd.link_inventory(ctx, check)
                if duplicate:
                    self.assertEqual(check.rows[0][2], "fault")
                else:
                    self.assertFalse(check.rows)
                    self.assertEqual((output["down"]["out"], output["up"]["out"]), (1200, 512))
