"""Phase A second review. All stimuli are offline, with the fixed §1.4 projection."""
from copy import deepcopy
from dataclasses import replace
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from i1 import plan, replay, schema, score, terminal, test_dispatch as d, test_score as s
from i1.common import D, O, decode, encode, g
from i1.journal import Journal
from i1.pins import REPO

T, RUN = d.T0, f"{d.RUN:016x}"
G, K, SIZE = T+g(15), (15, 1), 10071


def seal(journal, receipt=None):
    def frame(k, n, kind, at, **kw):
        return dict(s.frame(k, n, kind, at-s.T0, **kw), run=RUN)
    rows = []
    if receipt is not None:
        key = journal.pictures[0].member("b0")
        rows = [frame(key, 5, "ReceiveComplete", receipt), frame(key, 6, "valid", receipt+1, ref=5)]
    rows.extend(frame(k, n, "seal", T+D) for n, k in enumerate(journal.members, 7))
    return journal.read(rows)


class Catalogue(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.phase, cls.masks, _ = plan.truth()
        cls.table = plan.read_table()
        with TemporaryDirectory(dir=REPO/"target") as tmp:
            prepared, pin = plan.create(Path(tmp), d.RUN, 0, "offline", "test", 1, [])
            cls.master = plan.read_master(prepared, pin)
            cls.ledger = decode(prepared.documents["opportunities.json"])
            cls.private = decode(prepared.documents["truth.json"])
            assert cls.ledger == plan.opportunities(prepared.context, cls.table, cls.phase)
            assert cls.private["masks"] == cls.masks and cls.master["t0_us"] == T
        cls.script = d.catalogue(cls.table, cls.phase, cls.masks)
        cls.out = d.run(cls.script)
        cls.base = cls.journal(cls.out)
        cls.slow = cls.out["viewers"][0]
        cls.suppressed = next(r for r in cls.slow["inventory"] if not r["state"]["selected"])

    @classmethod
    def journal(cls, output):
        choices = {(v, r["index"]): tuple(d.tokens(r["layers"]).split())
                   for v, log in enumerate(output["viewers"]) for r in log["snapshots"]}
        return seal(Journal.from_plan(cls.master, cls.ledger, cls.private, choices))

    def audit(self, script=None, out=None, journal=None):
        return replay.audit_catalogue(self.ledger, self.table, self.phase, script or self.script,
                                      out or self.out, journal=journal)

    def test_N1_independent_mutations(self):
        self.assertFalse(self.base.faults)
        self.assertEqual((len(self.base.pictures), len(self.base.members)), (1260, 39228))
        self.assertEqual(self.audit(journal=self.base), [])
        slow, row = self.slow, self.suppressed
        self.assertEqual(row["key"], [0, 9])
        viewers, offers = self.out["viewers"], self.script["offers"]
        cases = [
            (row["state"], "open", T+D, "unintended_forward"),
            (row["join"], "version", [d.RUN, 2, 0], "version_join"),
            (slow["snapshots"][0], "high_water", 2, "high_water"),
            (slow, "snapshots", slow["snapshots"][:-1], "skipped_freeze"),
            (slow, "polls", slow["polls"]+[deepcopy(slow["polls"][-1])], "unexplained"),
            (self.out, "viewers", [viewers[1], slow, viewers[2]], "log_identity"),
            (self.script, "offers", offers[:-1]+[offers[-1][:-1]], "source_inventory"),
            (slow, "inventory", slow["inventory"][:-1], "clone_inventory"),
        ]
        for obj, key, value, flag in cases:
            with self.subTest(key=key), patch.dict(obj, {key: value}):
                self.assertIn(flag, self.audit())

    def test_N2_partial_reports_preserve_startup_fault(self):
        row = self.suppressed
        polls = self.slow["polls"]
        fake = dict(polls[0], key=row["key"], seq=999)
        with patch.dict(self.slow, polls=polls+[fake]), patch.dict(row["state"], open=fake["end"]):
            for index, covered in ((None, True), (419, True), (419, False), (12, True)):
                with self.subTest(missing=index, covered=covered):
                    script = deepcopy(self.script)
                    script["scope"]["covered"] = covered
                    if index is not None:
                        script["reports"][0].pop(index)
                    flags = self.audit(script)
                    for name in ("unintended_forward", "clone_state", "raw_poll_inventory", "unexplained"):
                        self.assertEqual(flags.count(name), 1, (name, flags[:10]))
                    if index is not None:
                        self.assertIn("report_inventory", flags)
                        self.assertIn("unknown_coverage", flags)

    def test_N3_report_substitution_with_consistent_policy(self):
        other = deepcopy(self.script)
        other["reports"][0][12]["mask"] = 448
        output = d.run(other)
        journal = self.journal(output)
        after = output["viewers"][0]
        self.assertEqual(journal.pictures[36].truth, 4108)
        self.assertEqual(after["snapshots"][15]["winner"], 12)
        self.assertEqual(self.slow["snapshots"][15]["layers"], [5, 6, 7, 8, 25, 26])
        opened = sorted(r["key"][1] for r in after["inventory"]
                        if r["key"][0] == 15 and r["state"]["open"])
        self.assertEqual(opened, [13, 14, 17, 18])
        self.assertEqual(self.audit(out=output, journal=journal).count("unintended_forward"), 4)
        self.assertEqual(self.audit(other, output, journal), ["report_truth"])

    def test_N2_missing_middle_does_not_renumber_later_actions(self):
        script = deepcopy(self.script)
        script["reports"][0].pop(12)
        self.assertCountEqual(self.audit(script, journal=self.base),
                              ["report_inventory", "unknown_coverage"])
        later = next(r for r in self.slow["inventory"]
                     if r["key"][0] == 100 and not r["state"]["selected"])
        with patch.dict(later["state"], open=T+D):
            flags = self.audit(script)
            self.assertEqual(flags.count("unintended_forward"), 1)
            self.assertEqual(flags.count("clone_state"), 1)

    def test_N3_unused_tail_and_duplicate(self):
        for repeat in (False, True):
            other = deepcopy(self.script)
            reports = other["reports"][2]
            if repeat:
                reports.append(dict(reports[-1]))
            reports[-1]["mask"] = 7 if self.masks[2][-1] != 7 else 56
            with self.subTest(repeat=repeat):
                self.assertEqual(self.audit(other, journal=self.base).count("report_truth"), 1)

    def test_N2_lost_viewer_channels_preserve_other_evidence(self):
        script = deepcopy(self.script)
        del script["reports"][1]
        viewers = self.out["viewers"][1:]
        row = next(r for r in viewers[1]["inventory"] if not r["state"]["selected"])
        with patch.dict(row["state"], open=T+D):
            flags = self.audit(script, dict(self.out, viewers=viewers))
            self.assertIn("unknown_coverage", flags)
            self.assertEqual(flags.count("unintended_forward"), 1)
            self.assertNotIn("log_identity", flags)
            self.assertNotIn("report_identity", flags)

    def test_N4_complete_journal_opportunities(self):
        pics = list(self.base.pictures)
        original = pics[3*25]
        pics[3*25] = replace(original, occupied=original.occupied | 32768)
        self.assertEqual((original.required, pics[75].required), (("b0", "be"), ("b0", "be", "bf")))
        larger = seal(Journal(RUN, T, pics, self.base.ticks))
        self.assertEqual(len(larger.members)-len(self.base.members), 2)
        shorter = seal(Journal(RUN, T, self.base.pictures, self.base.ticks[:-1]))
        for j in (larger, shorter):
            with self.subTest(members=len(j.members)):
                self.assertIn("journal_opportunities", self.audit(journal=j))


def event(v, offset, op, **kw):
    return d.event(G+offset, K, op, v, **kw)


def start(v):
    return [event(v, 5, "freeze", layers=[1]), event(v, 8, "anchor")]


def polls(v):
    return [event(v, 15, "open", n=1), event(v, 16, "write", n=1)]


def decision(v, occupied="0"):
    script = d.decisions(v, 15, occupied, "12:123:-10:-5")
    return script, d.run(script)["snapshots"]


def bound(events, viewers=(0, 1), tiers=(1,)):
    catalogue = [(v, (15, t), SIZE) for v in viewers for t in tiers]
    events = [e for v in viewers for e in start(v)] + events
    script = d.gates(catalogue, events+[d.event(T+D+1, K, "timer", v) for v in viewers])
    script.update(scope=dict(kind="fixture", covered=True),
                  binding=(dict(run=d.RUN, t0=T, clones=tuple(catalogue)),
                           [decision(v) for v in viewers]))
    return script


def fixture(bits, receipt=None):
    p = s.Picture(0, 15, bits, 7, ("b0",))
    return seal(Journal(RUN, T, [p], [p.member("a")]), receipt)


class Linked(unittest.TestCase):
    def clean(self, script):
        output = d.run(script)
        self.assertEqual(replay.audit_gates(script, output), [])
        return output

    def test_N5_single_source_transitions(self):
        script = bound([event(0, 10, "visual"), event(1, 10, "attach")]+polls(0)+polls(1))
        out = self.clean(script)
        for op in ("visual", "complete", "validate"):
            bad = deepcopy(script)
            bad["events"][5]["op"] = op
            if op == "visual":
                raw = {k: v for k, v in bad.items() if k not in ("scope", "binding")}
                refused = subprocess.run([d.DRIVER], input=encode(raw), capture_output=True, timeout=10)
                self.assertNotEqual(refused.returncode, 0)
                self.assertIn(b"invalid ingress span", refused.stderr)
            with self.subTest(op=op):
                self.assertIn("ingress_order", replay.audit_gates(bad, out))
        script["events"][4]["at"] -= 1
        self.assertIn("step_evidence", replay.audit_gates(script, out))

    def test_N6_failed_attach_causality(self):
        script = bound([event(0, 9, "partial"), event(0, 100, "reset"), event(1, 101, "attach")])
        out = self.clean(script)
        with self.subTest(case="durable failure time"):
            self.assertEqual([r["state"]["failed_at"]-G for r in out["final"]], [100, 100])
        script["events"][6]["at"] = G+12
        with self.subTest(case="independent replay"):
            self.assertIn("ingress_order", replay.audit_gates(script, out))
        with self.subTest(case="adapter rejection"):
            rejected = d.run(script)
            self.assertIn("ingress_order", replay.audit_gates(script, rejected))
            self.assertTrue(rejected.get("errors"))
        script = bound([event(0, 10, "visual"), event(1, 12, "attach")])
        out = self.clean(script)
        script["events"][5]["at"] = G+9
        self.assertIn("ingress_order", replay.audit_gates(script, out))

    def test_N6_unrelated_clocks_remain_independent(self):
        script = bound([event(0, 100, "partial"), event(1, 110, "timer")])
        script["events"][5]["at"] = G+12
        self.clean(script)

    def test_N7_bind_occupancy_before_selection(self):
        script = bound([event(0, 10, "visual")]+polls(0), (0,), (1, 2, 3, 4))
        oracle = decision(0, "01")
        self.assertEqual(oracle[1][-1]["layers"], [3, 4])
        self.assertEqual(script["binding"][1][0][1][-1]["layers"], [1])
        out = d.run(script)
        self.assertEqual(out["final"][0]["state"]["open"], G+15)
        for journal in (None, fixture(3)):
            with self.subTest(typed=journal is not None):
                flags = replay.audit_gates(script, out, journal=journal)
                self.assertIn("occupancy", flags)
                if journal:
                    self.assertIn("unintended_forward", flags)
        script["binding"][1][0] = oracle
        flags = replay.audit_gates(script, out)
        self.assertIn("version_layers", flags)
        self.assertIn("unintended_forward", flags)

    def test_N7_sparse_clone_still_binds_all_declared_tiles(self):
        script = bound([event(0, 10, "visual")]+polls(0), (0,))
        out = self.clean(script)
        with self.subTest(source="journal"):
            self.assertIn("occupancy", replay.audit_gates(script, out, journal=fixture(3)))
        script["binding"][0]["occupied"] = {15: 3}
        with self.subTest(source="ledger"):
            self.assertIn("occupancy", replay.audit_gates(script, out))
        script = bound([event(0, 10, "visual"), event(1, 10, "attach")])
        script["binding"][1][1] = decision(1, "01")
        with self.subTest(source="viewer"):
            self.assertIn("occupancy", replay.audit_gates(script, d.run(script)))

    def test_N8_nested_integer_types(self):
        script, shots = decision(0)
        self.assertEqual(replay.audit_snapshots(script, shots), [])
        shifted = deepcopy(shots)
        for snap in shifted:
            snap["seq"] += 2
            snap["high_water"] += 2
            if snap["candidate"]:
                snap["candidate"]["seq"] += 2
        self.assertIn("seq", replay.audit_snapshots(script, shifted))
        for field in ("both", "layers", "seq", "viewer"):
            with self.subTest(field=field):
                bad = deepcopy(shots)
                if field in ("both", "layers"):
                    bad[-1]["layers"] = [True]
                if field in ("both", "seq"):
                    bad[-1]["candidate"]["seq"] = True
                if field == "viewer":
                    bad[-1]["candidate"]["record"]["viewer"] = False
                self.assertTrue(replay.audit_snapshots(script, bad))
        gate = bound([event(0, 10, "visual")]+polls(0), (0,))
        out = self.clean(gate)
        out["final"][0]["join"]["version"][1] = False
        out["logs"][0]["polls"][0]["accepted"] = True
        faults = replay.audit_gates(gate, out)
        self.assertIn("version_join", faults)
        self.assertIn("raw_poll_inventory", faults)

    def test_N8_boolean_inputs_cannot_validate_each_other(self):
        script, shots = decision(0)
        script["rows"][15] = shots[-1]["occupied"] = True
        with self.subTest(source="decision"):
            self.assertIn("invalid_integer", replay.audit_snapshots(script, shots))
        gate = bound([event(0, 10, "visual")]+polls(0), (0,))
        out = self.clean(gate)
        for source in ("clone", "declaration", "event"):
            with self.subTest(source=source):
                bad = deepcopy(gate)
                if source == "clone":
                    bad["binding"][0]["clones"] = ((0, (15, True), SIZE),)
                elif source == "declaration":
                    bad["binding"][0]["occupied"] = {15: True}
                else:
                    bad["events"][0]["key"] = (15, True)
                self.assertIn("invalid_integer", replay.audit_gates(bad, out))

    def test_N9_join_receipt_once_even_with_missing_channels(self):
        script = bound([event(0, 10, "visual")]+polls(0), (0,))
        out = self.clean(script)
        self.assertEqual((out["final"][0]["join"]["version_seq"],
                          script["binding"][1][0][1][-1]["seq"]), (1, 17))
        out["logs"][0]["receives"] = [dict(key=list(K), seq=5, at=G+12)]
        journal = fixture(1, G+12)
        for key, covered in ((None, True), ("charges", True), ("charges", False),
                             ("polls", True), ("receives", True), ("jobs", True)):
            with self.subTest(missing=key, covered=covered):
                bad = deepcopy(out)
                script["scope"]["covered"] = covered
                if key:
                    del bad["logs"][0][key]
                flags = replay.audit_gates(script, bad, journal=journal)
                self.assertEqual(flags.count("receipt_without_handoff"), 1, flags)
                self.assertEqual("unknown_coverage" in flags, bool(key))
        del out["logs"][0]["charges"]
        out["logs"][0]["polls"].append(dict(out["logs"][0]["polls"][0]))
        self.assertIn("unexplained", replay.audit_gates(script, out, journal=journal))
        out["logs"][0]["receives"].append(dict(key=list(K), seq=8, at=G+13))
        flags = replay.audit_gates(script, out, journal=journal)
        self.assertEqual(flags.count("receipt_without_handoff"), 2)
        flags = replay.audit_gates(script, dict(out, logs=[]), journal=journal)
        self.assertEqual(flags.count("receipt_without_handoff"), 1)


class Reductions(unittest.TestCase):
    def test_N10_timestamp_and_marker(self):
        tail = ["fin(5)", "done(1)", "close", "join", "retire"]
        def check(prefix, times):
            return terminal.terminal("visual", prefix+tail, timestamps=times+[D+1]*len(tail))
        for t in (D-1, D):
            marked = check(["forward(5)", "D"], [t, D])
            self.assertEqual(marked, ("OUTCOME", [], 1))
            with self.subTest(read=t):
                self.assertEqual(check(["forward(5)"], [t]), marked)
        with self.subTest(case="contradictory order"):
            verdict, faults, n = check(["D", "forward(5)"], [D, D])
            self.assertEqual((verdict, n), ("FAULT", 1))
            self.assertIn("read_order", faults)
        with self.subTest(case="token with exact read stamp"):
            events = ["D", "read_at_D(5)", "validate(5)"]+tail
            self.assertEqual(terminal.terminal("visual", events), ("FAULT", ["read_order"], 1))
        tokens = ["forward(5)"]+tail
        self.assertEqual(terminal.terminal("visual", tokens, timestamps=[D]*6), ("CLEAN", [], 1))
        self.assertEqual(terminal.terminal("visual", tokens, timestamps=[D]*3+[D+1]*3),
                         ("CLEAN", [], 1))

    def test_N10_report_and_late_attestation(self):
        for route, before, after, count in (
                ("report", ["stream(0)", "report(0..419)"], [], 420),
                ("visual", ["read_at_D(0)"], ["validate(0)"], 1)):
            tail = after+["fin(0)", "done(1)", "close", "join", "retire"]
            with self.subTest(route=route):
                self.assertEqual(terminal.terminal(route, before+tail,
                    timestamps=[D]*len(before)+[D+1]*len(tail)), ("OUTCOME", [], count))

    def test_N11_missing_selection_and_isolated_enhancement(self):
        for selected in ("-", "b0", "b0 e0", "?"):
            j, p = s.picture_input("15", "0", "012", selected, "e0@10000 a@10000")
            for horizon in (g(15)+150000, O, D):
                with self.subTest(selected=selected, horizon=horizon):
                    row = score.picture(j, p, horizon)
                    self.assertEqual((row["F"], row["full_received"], row["full_on"], row["P"]),
                                     (None, 0, 0, None))
                    if selected == "?":
                        self.assertEqual(row["nonempty"], "unknown")
        for base, on in (("b0@160000", 0), ("b0@?", "unknown"), ("b0@?160000:170000", 0)):
            with self.subTest(base=base):
                j, p = s.picture_input("15", "0", "012", "?", "e0@10000 "+base)
                row = score.picture(j, p)
                self.assertEqual((row["full_received"], row["full_on"]), ("unknown", on))

    def test_N12_private_projection_stays_off_media_descriptors(self):
        canary = "offline-canary-927"
        with TemporaryDirectory(dir=REPO/"target") as tmp:
            root = Path(tmp)
            prepared, pin = plan.create(root, 8, 0, "offline", "review", 1,
                                        ["fixture", canary], profile="step")
            master = plan.read_master(prepared, pin)
            for name in ("relay", "shared"):
                fd = prepared.role_fd(name)
                self.assertFalse(os.get_inheritable(fd))
                self.assertNotIn(canary.encode(), os.pread(fd, 65537, 0))
                media, producer, _ = schema.read_role(prepared.context, name, master["hashes"][name+".json"], fd)
                self.assertIsNone(producer)
                self.assertFalse({"root_decimal", "streams", "report_masks", "masks",
                                  "argv", "outputs", "truth"} & media.config.keys())
                self.assertFalse([p for p in root.rglob("*") if p.is_file()])
            self.assertEqual(plan.truth()[1], decode(prepared.documents["truth.json"])["masks"])
