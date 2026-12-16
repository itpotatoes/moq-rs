"""Lifecycle A acceptance and the two Q11 boundaries, never an entry point."""
from contextlib import ExitStack, redirect_stdout
from dataclasses import replace
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace as NS
import unittest
from unittest.mock import patch

from i1.common import digest, encode
from i2 import integration, plan, schema as c
from i2.entry import dependencies, progression, q11, q11_dry, q11_paths as paths, records, review
from i2.replay import Inputs, replay
from i2.tests.entry.q11_media import media
from i2.tests.replay.support import Events, RUN
from i2.validity import EntryFacts, reduce_attempt, scope


def rejection(fn, *args):
    try:
        fn(*args)
    except ValueError as exc:
        return str(exc)
    return None


class Gate(unittest.TestCase):
    def test_timeout(self):
        self.assertEqual(q11.remaining(1000, 87751000), 0)
        with self.assertRaisesRegex(ValueError, "begin deadline"):
            q11.remaining(1000, 87751001)

    def test_budget(self):
        with self.assertRaisesRegex(ValueError, "settlement margin"):
            q11.remaining(1000, 69751001, 0, 18000000)

    def test_clock(self):
        for args in ((100, 99), (0, 1, -1), (0, True), (0, 1.0)):
            with self.assertRaises(ValueError):
                q11.remaining(*args)
        self.assertEqual(q11.remaining(0, 10, 11, 12, 13), 87749954)

    def test_bits(self):
        self.assertEqual(len(paths.BITS), 25)
        bits = dict.fromkeys(paths.BITS, True)
        paths.exercise_check(bits)
        for k in sorted(bits):
            with self.assertRaisesRegex(ValueError, k):
                paths.exercise_check({**bits, k: 1})
        with self.assertRaisesRegex(ValueError, "inventory"):
            paths.exercise_check(dict(bits, unknown=True))

    def test_suppression(self):
        proof = NS(presence="missing", first_obstruction="selection", coverage=1, shadow_only=False)
        clean = dict.fromkeys(("admissions", "opens", "polls", "charges", "accepted_B"), 0)
        self.assertTrue(paths.silent(clean, proof, False))
        self.assertFalse(paths.silent(clean, proof, True))
        for k in clean:
            self.assertFalse(paths.silent({**clean, k: 1}, proof, False), k)
        for k, v in dict(coverage=None, presence="unknown", first_obstruction="join", shadow_only=True).items():
            invalid = NS(**{**vars(proof), k: v})
            self.assertFalse(paths.silent(clean, invalid, False), k)

    def test_close(self):
        guard = dict(reason="exit", status=0, reaped=[], sampler=True, clean=True, stop=None, fault=None)
        audit = NS(hold=False, exits=dict.fromkeys(q11.ROLES, (1, 0)))
        recompute = dict(status=0, killed=False)
        with patch.object(review, "load", side_effect=lambda path: guard if path.name == "guard.end" else recompute):
            q11.clean(Path(), audit)
            with patch.dict(guard, status=1), self.assertRaisesRegex(ValueError, "launcher"):
                q11.clean(Path(), audit)
            with patch.dict(recompute, killed=True), self.assertRaisesRegex(ValueError, "recompute"):
                q11.clean(Path(), audit)
            with patch.dict(audit.exits, relay=(1, 1)), self.assertRaisesRegex(ValueError, "participant"):
                q11.clean(Path(), audit)

    def test_rows(self):
        att = Events("life").attempt
        h = c.Header.for_attempt(att, review.ROLE)
        item = review.check("service", "verified", (c.Ref("relay", 1),))
        j = records.seal(h, [c.Event(h, 1, 42, "W5", item)])
        with TemporaryDirectory() as tmp:
            directory = Path(tmp)
            records.persist(directory, review.ROLE, j)
            args = directory, att, j.seal_sha256, [item]
            q11.verify_journal(*args)
            with self.assertRaisesRegex(ValueError, "seal"):
                q11.verify_journal(directory, att, j.seal_sha256, [])
            with (directory/"w8.review.rows").open("ab") as f:
                f.write(b"x")
            with self.assertRaisesRegex(ValueError, "proofs"):
                q11.verify_journal(*args)

    def test_capture(self):
        source = NS(rows=())
        record = dict(at=9, seal="pin")
        fake = NS(hold=False, ends=dict.fromkeys(q11.ROLES), exits=dict.fromkeys(q11.ROLES, (10, 0)))
        primary = NS(timeline=0), None, fake, None, dict(roles=dict.fromkeys(q11.ROLES, record)), None
        log, grid = NS(disposal=1), dict(missing=[])
        meters = {(str(n), 0): (log, None, grid, None) for n in range(8)}
        peers = dict(meters)
        cap = NS(losses=[], incomplete=None, links={}, issues=[], meters=meters,
                 receiver_fence=lambda *_: NS(children_ok=True, clock_verified=True))
        rx = dict.fromkeys(range(7), NS(errors=[]))
        span = NS(elapsed_us=1000000)
        with ExitStack() as stack:
            def stub(module, **calls):
                for k, value in calls.items():
                    stack.enter_context(patch.object(module, k, return_value=value))
            stub(q11, clean=None)
            stub(review, primary=primary, observations={}, load=dict(id=1, catalogue=[]), frames=(), projection=1)
            stub(q11.ledger, native_inventory=record)
            stub(q11.Native, load=source)
            stub(q11.coverage, record=dict(kind="complete"), combine=span)
            stub(q11.witnesses, RetainedCapture=cap, sockets=({}, peers, {}), meters=meters,
                 endpoints=({}, dict(rx)), host=None)
            stub(integration, schedule=None, derive=(None, None, rx))
            stub(dependencies, register=None)
            args = Path(), Path(), None, None, None, None
            q11.rebuild(*args)
            for obj, key, value, msg in ((record, "at", 11, "inventory"), (vars(cap), "losses", [1], "loss"),
                                         (vars(span), "elapsed_us", None, "span"), (rx, 0, NS(errors=[1]), "receiver"),
                                         (peers, ("v", 1), None, "roster"), (grid, "missing", [0], "settlement")):
                with patch.dict(obj, {key: value}):
                    self.assertIn(msg, rejection(q11.rebuild, *args) or "")

    def test_reduction(self):
        att = Events("life").attempt
        t = NS(attempt=att, by_ref={}, external={}, seals={})
        bits = dict.fromkeys(paths.BITS, True)
        sample = NS(trace=t, exercises=dict(bits), checks=(), proofs=())
        audit = NS(facts=EntryFacts("yes", reaped=True), issues=NS(rows=[]))
        cap = NS(meters={}, cert={})
        span = NS(records=[], elapsed_us=1000000)
        k = scope()
        targets = {k: "NA"}
        graph = NS(edges={}, boundaries={}, certified={}, evaluate=lambda r: (targets, set()))
        d = reduce_attempt(att, audit.facts, {}, targets, required=tuple(bits), completed=tuple(bits))
        agg = progression.overall(att, d, audit.facts)
        scoped = [dict(scope=k.as_dict(), endpoint="NA", disposition=d[k].as_dict(), digest=digest(d[k].dumps()))]
        doc = dict(exercises=bits, sources={}, seal="pin", terminal=None, actual_media_us=1000000,
                   coverage=[], deviations=[], outcomes=[], dependencies=dependencies.document(graph),
                   scoped=scoped, aggregate=agg.as_dict())
        with patch.object(q11, "verify_journal"):
            args = doc, None, sample, cap, audit, graph, span
            q11.reconcile(*args)
            for key, value, message in (("sources", {"v0": "bad"}, "source seals"), ("deviations", [1], "deviations"),
                    ("dependencies", {}, "dependencies"), ("outcomes", ["slot"], "unresolved"),
                    ("scoped", [], "scoped"), ("aggregate", {}, "aggregate")):
                with patch.dict(doc, {key: value}):
                    self.assertIn(message, rejection(q11.reconcile, *args) or "")
            with patch.dict(sample.exercises, v1_delay=False):
                self.assertEqual(rejection(q11.reconcile, *args), "W5 disagreement")


class Series(unittest.TestCase):
    """Test the file gate separately from the large W5 event inventory."""
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        root = self.root = Path(stack.enter_context(TemporaryDirectory())).resolve()
        path = self.directory = root/"readiness/row-3"/RUN
        (path/"archive").mkdir(parents=True)
        (root/"candidate").mkdir()
        raw = encode(dict(commands=["synthetic"]))
        (root/"candidate/inventory.json").write_bytes(raw)
        self.master = dict(preflight_sha256="a", build_sha256="b", argv=["synthetic"])
        (path/"archive/master.json").write_bytes(encode(self.master))
        self.journal = root/"readiness/ledger"
        self.journal.write_bytes(b"ledger")
        (root/"authority/consumed").mkdir(parents=True)
        (root/"authority/consumed/test").write_bytes(encode(dict(at=10)))
        self.begin = dict(run=RUN, at=10, authorization="test")
        self.decision = dict(at=30, status="pass", pending=[], carried=[], manifest="c"*64,
                             report="d"*64, disposition="e"*64)
        result = dict(at=20, elapsed_us=10, evidence_sha256="f"*64, facts=dict(entry="yes"))
        self.state = NS(begin_of=lambda *_: self.begin, results={3:[result]}, reviews={3:[self.decision]},
                        next=lambda: ("start", 4, 1), counts=lambda: dict(connections=4), failures=[],
                        deviations=[], carried=[], inputs=digest(raw))
        ladder = NS(path=root/"readiness", records=lambda: [], ledger=lambda *_: self.state)
        identity = NS(stable_id="id", preflight_sha256="a", build_sha256="b")
        self.cursor = NS(used=set())
        for obj, attr, value in ((q11.readiness, "series_of", identity), (q11.readiness, "Ladder", ladder),
                                 (q11.cursor, "Cursor", NS(status=lambda: self.cursor))):
            stack.enter_context(patch.object(obj, attr, return_value=value))
        self.args = root, path, self.journal

    def test_identity(self):
        q11.load_state(*self.args)
        (self.root/"ledger").symlink_to(self.journal)
        (self.directory.parent/"archive").symlink_to(self.directory/"archive", target_is_directory=True)
        with self.assertRaisesRegex(ValueError, "wrong readiness"):
            q11.load_state(self.root, self.directory, self.root/"ledger")
        with self.assertRaisesRegex(ValueError, "wrong row"):
            q11.load_state(self.root, self.directory.parent, self.journal)
        with patch.object(self.cursor, "used", {1}), self.assertRaisesRegex(ValueError, "comparison"):
            q11.load_state(*self.args)
        with patch.object(self.state, "inputs", "x"), self.assertRaisesRegex(ValueError, "digest"):
            q11.load_state(*self.args)
        with patch.dict(self.begin, at=9), self.assertRaisesRegex(ValueError, "spend"):
            q11.load_state(*self.args)
        self.master["argv"] = []
        (self.directory/"archive/master.json").write_bytes(encode(self.master))
        with self.assertRaisesRegex(ValueError, "series pins"):
            q11.load_state(*self.args)

    def test_missing_link(self):
        with patch.object(self.state, "next", lambda: ("pending", 3)):
            result = q11.check(*self.args)
            self.assertEqual(result["verdict"], "HOLD")
            self.assertIn("uncleared", result["reasons"][0])
        with patch.object(self.state, "counts", lambda: dict(connections=3)):
            self.assertIn("uncleared", q11.check(*self.args)["reasons"][0])
        with patch.dict(self.decision, pending=["v2_chain"]):
            self.assertIn("incomplete", q11.check(*self.args)["reasons"][0])

    def test_gap(self):
        (self.directory/"w8.review.gap").touch()
        self.assertIn("w8.review.gap", q11.check(*self.args)["reasons"][0])

    def test_veto(self):
        (self.root/"veto").mkdir()
        (self.root/"veto/stop").touch()
        self.assertIn("series veto", q11.check(*self.args)["reasons"][0])

    def test_dry(self):
        out = StringIO()
        with redirect_stdout(out):
            q11_dry.countdown(self.root, 1, 2, 3, lambda: 20)
            with patch.object(self.state, "next", lambda: ("start", 5, 1)):
                with self.assertRaisesRegex(ValueError, "outside"):
                    q11_dry.countdown(self.root, 1, 2, 3, lambda: 20)
            with patch.object(q11.authority, "vetoes", return_value=("stop",)):
                with self.assertRaisesRegex(ValueError, "veto"):
                    q11_dry.countdown(self.root, 1, 2, 3, lambda: 20)
        self.assertIn("unallocated_us=87749984", out.getvalue())

    def test_final_gate(self):
        doc = dict(exercises={}, dependency_sha256="a", scoped=[])
        value = NS(checks=[], proofs=[]), NS(native_ref={}), None, None, [], 10, NS(elapsed_us=1000000)
        with (patch.object(review, "retained", return_value=doc), patch.object(q11, "rebuild", return_value=value),
              patch.object(q11, "offer"), patch.object(q11, "worksheet", return_value={}), patch.object(q11, "reconcile")):
            self.assertEqual(q11.check(*self.args, clock=lambda: 100)["verdict"], "PASS")
            with patch.object(q11, "reconcile", side_effect=ValueError("replay mismatch")):
                self.assertIn("replay mismatch", " ".join(q11.check(*self.args, clock=lambda: 100)["reasons"]))
            clock = iter((100, 87750011))
            self.assertEqual(q11.check(*self.args, clock=lambda: next(clock))["verdict"], "HOLD")
            with patch.object(q11.authority, "vetoes", side_effect=[(), ("stop",)]):
                self.assertIn("veto during", " ".join(q11.check(*self.args, clock=lambda: 100)["reasons"]))
            with patch.object(q11, "worksheet", side_effect=lambda *_: self.journal.write_bytes(b"x") and {}):
                self.assertIn("changed", " ".join(q11.check(*self.args, clock=lambda: 100)["reasons"]))


class Paths(unittest.TestCase):
    def test_chains(self):
        f = Events("life")
        phase, truth = plan.workload(f.attempt.slot)
        table = plan.original.read_table()
        catalogue = plan.ledger(f.attempt.slot, table, phase, f.time.t0_us)["catalogue"]
        frames = review.frames(f.attempt, catalogue)
        schedule = integration.schedule(f.attempt, f.time, table, phase)
        inp = Inputs(f.attempt, f.time, ("relay", "shared", "v0", "v1", "v2", "schedule"),
                     frames, dict(enumerate(truth["masks"])))
        journals, cert = media(inp, schedule)
        inp.certified.update(cert)
        r = replay(inp, dict(journals, schedule=schedule))
        paths.exercise_check(r.exercises)
        refs = {k: k for k in r.trace.by_ref}
        args = r, frames, refs
        try:
            counts = paths.offer(phase, r)
            sheet = paths.worksheet(*args)
        except (ValueError, KeyError, IndexError, TypeError, AttributeError) as exc:
            self.fail(f"positive path rejected {exc}")
        self.assertEqual(list(counts.values()), [844, 90, 934, 6524226, 2802, 90, 2880])
        self.assertEqual(set(sheet["viewers"]), {"v0", "v1", "v2"})
        self.assertGreaterEqual(len(sheet["shared"]["viewers"]), 2)
        for name, chain in sheet["viewers"].items():
            self.assertEqual([x["j"] for x in chain["reports"]], [0, 1, 29])
            self.assertEqual(chain["winner"]["wire"]["track"], "view."+name)
            self.assertEqual(chain["tick"]["viewer"]["app_B"], chain["tick"]["upload"]["app_B"])
            self.assertEqual(chain["visual"]["app_B"], chain["upload"]["app_B"])
            self.assertIn("relay/", chain["admission"])
        self.assertIn("phase", rejection(paths.offer, 9, r) or "")
        with patch.dict(r.planned, {next(iter(r.planned)): 0}):
            self.assertIn("counts", rejection(paths.offer, phase, r) or "")
        with patch.object(paths, "g", return_value=1):
            self.assertIn("anchor", rejection(paths.offer, phase, r) or "")
        with patch.object(r.wire, "complete", False):
            self.assertIn("sessions", rejection(paths.sessions, r.wire) or "")
        with patch.object(r.wire, "bindings", set()):
            self.assertIn("alias", rejection(paths.sessions, r.wire) or "")
        choices = r.decisions.choices
        ch, intent = choices[0, 0]
        with patch.dict(choices, {(0, 0): (ch, None)}):
            self.assertIn("decision", rejection(paths.worksheet, *args) or "")
        with patch.dict(choices, {(0, 0): (ch, choices[1, 0][1])}):
            self.assertIn("startup", rejection(paths.worksheet, *args) or "")
        with patch.object(paths, "silent", return_value=False):
            self.assertIn("suppression", rejection(paths.worksheet, *args) or "")
        with patch.object(r, "delays", ()):
            self.assertIn("delay", rejection(paths.worksheet, *args) or "")
        positive = r.work.rx.positive
        for viewers, kind, msg in (((1, 2), "visual", "two viewer"), ((2,), "visual", "v2 missing"),
                                   ((None,), "tick", "matching tick")):
            keep = {k: x for k, x in positive.items() if k.viewer not in viewers or k.media != kind}
            with patch.dict(positive, keep, clear=True):
                self.assertIn(msg, rejection(paths.worksheet, *args) or "")
        chain = sheet["viewers"]["v0"]
        i = chain["i"]
        k = c.OpportunityKey(f.attempt.slot.stable_id, 0, "visual", i, chain["tier"])
        ch, actual = choices[0, i]
        with patch.dict(choices, {(0, i): (replace(ch, cutoff_us=0), actual)}):
            self.assertIn("frozen", rejection(paths.worksheet, *args) or "")
        with patch.dict(r.work.admissions, {k: r.work.admissions[replace(k, viewer=None)]}):
            self.assertIn("admission", rejection(paths.worksheet, *args) or "")
        with patch.dict(r.work.polls, {k: []}):
            self.assertIn("writes", rejection(paths.worksheet, *args) or "")
        with patch.dict(positive, {k: positive[replace(k, viewer=None)]}):
            self.assertIn("admission", rejection(paths.worksheet, *args) or "")
        report = replace(k, media="report", index=0, tier=None)
        with patch.dict(positive, {report: positive[replace(report, viewer=1)]}):
            self.assertIn("L1", rejection(paths.worksheet, *args) or "")
