"""Offline regression cases for Phase A review P01–P14 and joint challenge C03."""
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from i1 import replay, score, terminal, test_dispatch as d, test_plan, test_score as s
from i1.common import D, O, TIMELY, g
from i1.journal import Journal
from i1.oracle import CSV, FIX, check_csv
from i1.pins import REPO
from i1.plan import read_table, truth
from i1.schema import Context, projection

T, K = d.T0, (15, 1)
G = T + g(15)
TIE = "11:234:-30:-27 13:345:-22:-20 12:f01:0:0"


def event(dt, op, key=K, **kw):
    return d.event(G+dt, key, op, **kw)


def gate(events, key=K):
    script = d.gates([(0, key, 10071)], events + [d.event(T+D+1, key, "timer")])
    output = d.run(script)
    script["scope"] = dict(kind="gate_fixture", covered=True)
    return script, output


def normal():
    return [event(5, "freeze", layers=[1]), event(10, "visual"), event(20, "anchor"),
            event(25, "open", n=1), event(30, "write", n=1)]


def evidence(events):
    _, p = s.picture_input("15", "0", "012", "b0", "-")
    frames = [s.frame(p.member("b0"), seq, kind, stamp, **extra)
              for seq, (kind, stamp, extra) in enumerate(events + [("seal", D, {})], 1)]
    return Journal(s.RUN, s.T0, [p], [p.member("a")]).read(reversed(frames)), p


class Review(unittest.TestCase):
    def test_P01_episode_without_wakes(self):
        script = d.decisions(0, 15, "0", "12:012:-1:0")
        script["events"] = [d.report(0, 419, 7, T+D-1, T+D)]
        script["scope"] = dict(kind="episode", covered=True)
        self.assertIn("skipped_freeze", replay.audit_snapshots(script, []))
        script["scope"]["covered"] = False
        flags = replay.audit_snapshots(script, [])
        self.assertIn("unknown_coverage", flags)
        self.assertNotIn("skipped_freeze", flags)
        del script["scope"]
        self.assertIn("unknown_coverage", replay.audit_snapshots(script, []))

    def test_P02_first_commit_and_version(self):
        script = d.decisions(0, 15, "f01234", TIE)
        good = d.run(script)["snapshots"]
        self.assertEqual(replay.audit_snapshots(script, good), [])
        for change in ("all", "candidate", "high_water", "seq", "startup"):
            with self.subTest(change=change):
                bad = deepcopy(good)
                if change in ("candidate", "all"):
                    bad[-1]["candidate"]["seq"] = 1
                if change in ("high_water", "all"):
                    bad[-1]["high_water"] = 1
                if change in ("seq", "all"):
                    bad[-1]["seq"] = bad[-2]["seq"]
                if change == "startup":
                    bad[0]["high_water"] = 0
                self.assertTrue(replay.audit_snapshots(script, bad))

    def test_P03_suppressed_forward_without_receipt(self):
        decision = d.decisions(0, 15, "f01234", TIE)
        snaps = d.run(decision)["snapshots"]
        self.assertEqual(replay.audit_snapshots(decision, snaps), [])
        self.assertEqual(snaps[-1]["layers"], [31, 32, 1, 2, 3, 4])
        key = (15, 5)
        script, out = gate([event(5, "freeze", key, layers=[5]), event(30, "anchor", key),
                            event(60, "visual", key), event(65, "open", key, n=1),
                            event(67, "write", key, n=1)], key)
        self.assertEqual(out["final"][0]["state"]["open"], G+65)
        ledger = dict(run=d.RUN, t0=T, clones=((0, key, 10071),))
        script["binding"] = ledger, [(decision, snaps)]
        flags = replay.audit_gates(script, out)
        self.assertIn("unintended_forward", flags)
        self.assertIn("version_layers", flags)

    def test_P04_physical_actions(self):
        row = dict(key=K, selected=True, admit=10, open=None)
        for name, opened, actions in (("unlogged", None, ["open", "open"]),
                                      ("missing", 12, []), ("no_write", 12, ["receive"])):
            with self.subTest(name=name):
                counts = replay.reconcile([K], [dict(row, open=opened)], [(K, a) for a in actions])
                self.assertGreater(sum(counts.values()), 0, counts)

    def test_P05_log_and_state_mutations(self):
        script, good = gate(normal())
        self.assertEqual(replay.audit_gates(script, good), [])
        for path, replacement in (
            (("logs",), []), (("final", 0, "state", "prefix"), 0),
            (("final", 0, "state", "handoff"), G+1), (("logs", 0, "charges", 1, "seq"), 0),
            (("logs", 0, "polls", -1, "cursor"), 912), (("final", 0, "state", "complete"), G+50),
            (("final", 0, "state", "cancel"), G+1), (("final", 0, "join", "first_byte"), None)):
            with self.subTest(path=path):
                bad = deepcopy(good)
                item = bad
                for field in path[:-1]:
                    item = item[field]
                item[path[-1]] = replacement
                flags = replay.audit_gates(script, bad)
                self.assertTrue(flags)
                if path == ("logs",):
                    self.assertIn("unknown_coverage", flags)

    def test_P06_application_before_prefix(self):
        script, out = gate(normal()[:-1]+[event(30, "application", n=10071)])
        state = out["final"][0]["state"]
        self.assertEqual((state["application"], state["handoff"]), (0, None))
        self.assertFalse(out["steps"][-2]["polled"])
        self.assertEqual(replay.audit_gates(script, out), [])
        out["steps"][-2]["polled"] = True
        out["logs"][0]["polls"].append(dict(key=list(K), kind="Application", start=G+30,
            end=G+30, seq=5, cursor=0, accepted=10071, crossing=False))
        state.update(application=10071, handoff=G+30)
        faults = replay.audit_gates(script, out)
        self.assertIn("poll_authority", faults)
        self.assertIn("raw_poll_inventory", faults)
        self.assertIn("clone_state", faults)

    def test_P07_post_d_reset(self):
        script, out = gate([event(5, "freeze", layers=[1]), event(10, "anchor"),
                            event(12, "partial"), d.event(T+D+1, K, "timer"),
                            d.event(T+D+2, K, "reset")])
        self.assertEqual(out["steps"][3]["result"], "drain_stop")
        self.assertEqual(out["final"][0]["result"], "drain_stop")
        self.assertEqual(out["final"][0]["state"]["failed_at"], T+D+2)
        self.assertEqual(replay.audit_gates(script, out), [])

    def test_P08_stage_by_horizon(self):
        j, p = evidence([("stage", g(15)+5, dict(stage="generated")),
                         ("stage", g(15)+50, dict(stage="opened")),
                         ("stage", O+1, dict(stage="reset"))])
        self.assertEqual([score.picture(j, p, h)["selected_misses"]
                          for h in (g(15)+TIMELY, O, D)], [{"opened":1}, {"opened":1}, {"reset":1}])

    def test_P09_receipt_before_generation(self):
        j, p = evidence([("ReceiveComplete", g(15)+5, {}), ("valid", g(15)+6, dict(ref=1)),
                         ("stage", g(15)+20, dict(stage="generated"))])
        self.assertEqual(score.picture(j, p)["P"], 5)
        self.assertIn(("receipt_before_generation", p.member("b0")), j.faults)

    def test_P10_enhancement_alone(self):
        j, p = s.picture_input("15", "0", "012", "e0", "e0@10000 a@10000")
        self.assertIn(("dependency", p.member("e0")), j.faults)
        self.assertNotEqual(score.picture(j, p)["full_on"], 1)
        valid, p = s.picture_input("15", "0", "012", "b0 e0", "e0@10000 a@10000")
        self.assertFalse(valid.faults)
        self.assertEqual(score.picture(valid, p)["full_on"], 0)

    def test_P11_terminal_read_time(self):
        for route, events, n in (("visual", ["D", "forward(5)", "fin(5)"], 0),
                                 ("report", ["stream(0)", "D", "report(0..419)", "fin(0)"], 0),
                                 ("visual", ["read_at_D(5)", "D", "validate(5)", "fin(5)"], 1)):
            with self.subTest(events=events):
                self.assertEqual(terminal.terminal(route, events+["done(1)", "close", "join", "retire"]),
                                 ("OUTCOME", [], n))

    def test_P12_route_and_unfinished_fin(self):
        for route, events in (("report", ["stream(0)", "report(0..419)", "fin(0)",
                                           "stream(1)", "fin(1)", "done(2)"]),
                              ("visual", ["partial(1)", "fin(1)", "done(1)"])):
            with self.subTest(route=route):
                verdict = terminal.terminal(route, events+["close", "join", "retire"])
                self.assertEqual(verdict[0], "FAULT", verdict)

    def test_P13_role_siblings(self):
        with TemporaryDirectory(dir=REPO/"target") as tmp:
            root = Path(tmp)
            test_plan.sample(root)
            run = "0000000000000001"
            ctx = Context("smoke", "step", run, 20000000, root/run)
            for role in ("relay", "shared"):
                doc = projection(ctx, role, read_table(), truth()[0])
                sibling = Path(doc["release_path"]).with_name("truth.json")
                with self.subTest(role=role):
                    with self.assertRaises(FileNotFoundError):
                        sibling.read_bytes()
                    self.assertFalse(list(ctx.directory.rglob("*.json")))

    def test_P14_primary_exclusions(self):
        for args in (("14", "0", "012", "b0", "a@1000 b0@2000"),
                     ("15", "4", "012", "b4", "b4@30000 a@80000"),
                     ("14", "4", "012", "b4", "b4@1234 a@2345")):
            j, _ = s.picture_input(*args)
            export = score.reduce_viewer(j, 0)
            for h in ("closure", "O", "D"):
                with self.subTest(scene=args[:2], horizon=h):
                    row = export[h]["pictures"][0]
                    self.assertEqual(row["N"], 0)
                    self.assertEqual([row[name] for name in ("on", "sync", "full_on", "received",
                                                             "matched")], [None]*5)
                    self.assertEqual(row["raw"]["full_on"], 1)

    def test_C03_joint_slow_mutation_detected(self):
        # Challenge the test itself. A coupled driver changes one fast observation
        # only when it sees the alternate slow history in the same invocation.
        run = d.run
        masks = truth()[1]
        changed = masks[0][:80]+masks[0][80:][::-1]
        def coupled(script):
            out = run(script)
            if script["mode"] == "Catalogue" and [r["mask"] for r in script["reports"][0]] == changed:
                out["viewers"][1]["snapshots"][90]["reason"] = "coupled"
            return out
        with patch.object(d, "run", coupled):
            with self.assertRaisesRegex(AssertionError, "fast evidence changed"):
                d.Dispatch("test_all_clocks_and_isolation").test_all_clocks_and_isolation()

    def test_missing_empty_logs_and_lifetime(self):
        script, good = gate(normal())
        for key in ("charges", "polls", "receives"):
            bad = deepcopy(good)
            del bad["logs"][2][key]
            self.assertIn("unknown_coverage", replay.audit_gates(script, bad))
        bad = deepcopy(good)
        bad["logs"][0]["charges"][1]["at"] += 1
        self.assertIn("reference_lifetime", replay.audit_gates(script, bad))
        bad = deepcopy(good)
        bad["logs"][0]["polls"].reverse()
        self.assertIn("unexplained", replay.audit_gates(script, bad))
        bad = deepcopy(good)
        bad["final"][0]["state"]["job_release_seq"] += 1
        self.assertIn("clone_state", replay.audit_gates(script, bad))
        bad = deepcopy(good)
        del bad["logs"][0]["polls"][0]["cursor"]
        self.assertIn("unknown_coverage", replay.audit_gates(script, bad))
        for field, value in (("version", [99, 0, 15]), ("version", [d.RUN, 1, 15]),
                             ("version", [d.RUN, 0, 14]), ("version_seq", 0)):
            bad = deepcopy(good)
            bad["final"][0]["join"][field] = value
            self.assertIn("version_join", replay.audit_gates(script, bad))

    def test_C04_last_byte_and_crossing(self):
        events = normal()+[event(31, "frame", n=4), event(32, "application", n=50),
                           d.event(T+D, K, "application", n=10020)]
        script, out = gate(events+[d.event(T+D+1, K, "application", n=1)])
        self.assertEqual(replay.audit_gates(script, out), [])
        c = out["final"][0]["state"]
        self.assertEqual((c["application"], c["at_d"]["result"]), (10070, "drain_stop"))
        script, out = gate(events+[d.event(T+D, K, "application", n=1, end=T+D+1)])
        self.assertEqual(replay.audit_gates(script, out), [])
        c = out["final"][0]["state"]
        self.assertEqual((c["application"], c["handoff"]), (10071, T+D+1))
        self.assertEqual((c["at_d"]["cursor"], c["at_d"]["result"]), (10075, "drain_stop"))
        script, out = gate(normal()+[event(31, "reset"), event(32, "frame", n=4),
                                     event(33, "application", n=10071)])
        self.assertEqual(replay.audit_gates(script, out), [])
        self.assertEqual(out["final"][0]["result"], "admit")

    def test_bound_receipt_and_dependency(self):
        # One bounded decision, two ledger clones. The second is suppressed.
        decision = d.decisions(0, 15, "0", "12:123:-10:-5")
        records = d.run(decision)["snapshots"]
        self.assertEqual(records[-1]["layers"], [1])
        run = f"{d.RUN:016x}"
        ledger = dict(run=d.RUN, t0=T, clones=((0, K, 10071), (0, (15,2), 10071)))
        script = d.gates(list(ledger["clones"]), normal()+[event(31, "frame", n=4),
                         event(32, "application", n=10071), d.event(T+D+1, K, "timer")])
        script.update(binding=(ledger, [(decision, records)]), scope=dict(kind="fixture", covered=True))
        out = d.run(script)
        out["logs"][0]["receives"] = [dict(key=list(K), seq=1, at=G+33)]

        def journal(selected, receipt="b0", at=G+33):
            p = s.Picture(0, 15, 1, 7, selected)
            def frame(token, seq, kind, stamp, **kw):
                return dict(s.frame(p.member(token), seq, kind, stamp-s.T0, **kw), run=run)
            return Journal(run, T, [p], [p.member("a")]).read([
                frame(receipt, 1, "ReceiveComplete", at), frame(receipt, 2, "valid", at+1, ref=1),
                frame("b0", 3, "seal", T+D), frame("e0", 4, "seal", T+D)])

        verified = journal(("b0",))
        self.assertEqual(replay.audit_gates(script, out, journal=verified), [])
        faults = replay.audit_gates(script, out, journal=journal(("e0",), "e0"))
        self.assertIn("dependency", faults)
        self.assertIn("unintended_forward", faults)
        early = replay.audit_gates(script, out, journal=journal(("b0",), at=G+31))
        self.assertIn("receipt_without_handoff", early)
        no_receipt = deepcopy(out)
        no_receipt["logs"][0]["receives"] = []
        self.assertIn("unknown_coverage", replay.audit_gates(script, no_receipt, journal=verified))
        out["logs"][0]["receives"] *= 2
        self.assertIn("receipt_inventory", replay.audit_gates(script, out, journal=verified))
        del script["binding"]
        self.assertIn("missing_binding", replay.audit_gates(script, out))

    def test_sequence_gap_and_coverage(self):
        script = d.decisions(0, 15, "f01234", TIE)
        script["events"].insert(0, dict(at=T+g(2)+1))
        records = d.run(script)["snapshots"]
        self.assertEqual(replay.audit_snapshots(script, records), [])
        truncated = deepcopy(script)
        truncated["events"].pop()
        self.assertIn("skipped_freeze", replay.audit_snapshots(truncated, records[:3]))
        script["scope"]["covered"] = False
        self.assertIn("unknown_coverage", replay.audit_snapshots(script, records))
        script["events"].reverse()
        self.assertIn("event_order", replay.audit_snapshots(script, records))

    def test_C01_all_fixture_shapes(self):
        for name in CSV:
            lines = (FIX/(name+".csv")).read_bytes().splitlines(keepends=True)
            columns = lines[0].split(b",")
            for index, replacement in (
                (0, b",".join([columns[1], columns[0], *columns[2:]])),
                (1, b",".join(lines[1].split(b",")[1:])), (1, b"extra,"+lines[1]),
                (2, lines[1]), (2, b""), (2, lines[2]*2)):
                with self.assertRaisesRegex(ValueError, "CSV shape|CSV header|duplicate case"):
                    check_csv(name, b"".join(lines[:index]+[replacement]+lines[index+1:]))

    def test_C02_cutoff_neighbors(self):
        for offset in (-1, 0, 1):
            script = d.decisions(0, 15, "0", "12:012:-1:"+str(offset))
            snapshots = d.run(script)["snapshots"]
            self.assertFalse(replay.audit_snapshots(script, snapshots))
            self.assertEqual(snapshots[-1]["winner"], 12 if offset <= 0 else None)
