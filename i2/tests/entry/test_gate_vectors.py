"""W8 admission, retry and independent review gates in a temporary series."""
from dataclasses import asdict
import os
import shutil
from types import SimpleNamespace as NS
from unittest import TestCase
from unittest.mock import patch

from i1.common import digest
from i2 import schema as c
from i2.entry import authority, coverage, freeze, readiness, review, runner, supervisor
from i2.link import suite, verify
from i2.tests.entry import support as s
from i2.tests.link import fixtures
from i2.validity import EntryFacts, scope


class Gates(TestCase):
    def setUp(self):
        tmp, self.root, self.series = s.series()
        self.addCleanup(shutil.rmtree, tmp)
        self.builder = s.Builder(self.root, self.series.stable_id)
        self.ladder = self.builder.ladder
        self.ladder.initialize()

    def test_intent(self):
        auth = self.builder.grant("readiness_row", "row-3")
        seen = []
        path = self.root/"authority"/"consumed"/auth
        def observe(grant, at):
            seen.append((grant.target, at, path.exists()))
        try:
            authority.consume(self.root, auth, s.Clock(1000000), intent=observe, action="readiness_row",
                              target="row-3", attempt=1, series_id=self.series.stable_id, inputs_sha256=s.INPUTS)
        except (ValueError, TypeError) as exc:
            self.fail("authorized intent refused "+str(exc))
        self.assertEqual(seen, [("row-3", 1000000, False)])
        self.assertTrue(path.is_file())

    def test_barrier_binding(self):
        args = NS(action="readiness_row", target="row-3", inputs=s.INPUTS, attempt=1, authorization="a"*64)
        path = self.root/"i1_role"
        path.write_bytes(b"inert")
        binary = dict(path=str(path), sha256=digest(path.read_bytes()))
        doc = dict(executables=dict(i1_role=binary))
        bindings = runner.Bindings(lambda role:[str(path)], lambda:None, barrier_sha256=binary["sha256"])
        class Admission(Exception):
            pass
        state = NS(inputs=s.INPUTS)
        with patch.object(authority, "verify", return_value=NS(review_sha256="b"*64)), \
                patch.object(readiness.Ladder, "ledger", return_value=state), \
                patch.object(readiness.Ladder, "records", return_value=[dict(review="e"*64)]), \
                patch.object(freeze, "candidate", return_value=doc) as candidate, \
                patch.object(runner, "admitted", side_effect=Admission) as admitted:
            try:
                with self.assertRaises(Admission):
                    runner.media(args, self.series, bindings)
            except (ValueError, TypeError, AttributeError) as exc:
                self.fail("bound lifecycle refused "+str(exc))
            self.assertEqual(candidate.call_count, 2)
            path.write_bytes(b"changed")
            with self.assertRaises(runner.Refused):
                runner.media(args, self.series, bindings)
            self.assertEqual(admitted.call_count, 1)

    def test_counts(self):
        state = readiness.Ledger()
        state.begins = {3:[dict(start=1, at=100)], 5:[dict(start=1), dict(start=2)]}
        state.results = {3:[dict(start=1, at=223, media_us=None)],
                         5:[dict(start=1, reserved=False), dict(start=2, reserved=True)]}
        state.reviews = {3:[dict(start=1, media_us=123)]}
        with patch.object(state, "next", return_value=("hold",)):
            try:
                row = state.state()
            except (KeyError, ValueError, TypeError) as exc:
                self.fail("complete counts refused "+str(exc))
            self.assertEqual(row["starts"], {3:[1], 5:[2]})
            self.assertEqual(row["media_us"], 123)

    def test_review_spend(self):
        state = readiness.Ledger()
        state.inputs = s.INPUTS
        final = "8"*64
        with patch.object(self.ladder, "ledger", return_value=state), patch.object(authority, "consume") as spend, \
                patch.object(freeze, "same_execution") as checked, patch.object(freeze, "candidate") as candidate:
            try:
                self.ladder._review_spend(3, 1, s.EVIDENCE, s.INPUTS)
                self.ladder._review_spend(3, 1, s.EVIDENCE, final, readiness.ADOPTION)
                state.adopted = final
                self.ladder._review_spend(3, 1, s.EVIDENCE, final)
            except (KeyError, ValueError) as exc:
                self.fail("permitted review refused "+str(exc))
            with self.assertRaises(ValueError):
                self.ladder._review_spend(3, 1, s.EVIDENCE, s.INPUTS)
            self.assertEqual(spend.call_count, 3)
            self.assertEqual(checked.call_count, 2)
            candidate.assert_called_once_with(self.root, s.INPUTS)

    def test_settle(self):
        state = readiness.Ledger()
        state.open = (3,1)
        folder = self.ladder.path/"row-3"/s.RUN
        folder.mkdir(parents=True)
        (folder/"guard.end").write_bytes(b"guard")
        with patch.object(self.ladder, "ledger", return_value=state), patch.object(self.ladder, "_add") as add, \
                patch.object(state, "state", return_value={}):
            try:
                self.ladder.settle(3, 1, dict(run=s.RUN), self.builder.clock)
            except (ValueError, OSError):
                self.fail("open start refused")
            self.assertEqual(add.call_args.args[1]["retained"], {"guard.end":digest(b"guard")})

    def test_assessment(self):
        state = readiness.Ledger()
        state.inputs = s.INPUTS
        facts = EntryFacts("yes", reaped=True)
        att = c.Attempt(s.LIFE, 1, s.RUN, s.INPUTS)
        replay = review.Sources(att, self.root, s.EVIDENCE)
        state.begins = {3:[dict(start=1, inputs=s.INPUTS, authorization="a"*64)]}
        state.results = {3:[dict(start=1, facts=asdict(facts), evidence_sha256=s.EVIDENCE, run=s.RUN)]}
        grant = NS(review_sha256="b"*64)
        class ReviewReached(Exception):
            pass
        with patch.object(self.ladder, "ledger", return_value=state), patch.object(state, "next", return_value=("review", 3)), \
                patch.object(authority, "verify", return_value=grant), patch.object(freeze, "candidate") as candidate, \
                patch.object(self.ladder, "records", return_value=[dict(review="c"*64)]), \
                patch.object(review, "assess", side_effect=ReviewReached) as checked:
            try:
                with self.assertRaises(ReviewReached):
                    self.ladder.assess(3, "d"*64, s.INPUTS, replay, None)
            except (AttributeError, KeyError, ValueError) as exc:
                self.fail("eligible review refused "+str(exc))
            checked.assert_called_once()
            candidate.assert_called_once()
            with self.assertRaises(ValueError):
                self.ladder.assess(3, "d"*64, s.INPUTS, replay, None, extra=True)

    def test_storage_snapshot(self):
        state = readiness.Ledger()
        for n in readiness.STORAGE_ROWS:
            state.results[n] = [dict(entry="yes", storage=s.usage(3, 4), status="pending", at=1,
                                     run=s.RUN, start=1, evidence_sha256=s.EVIDENCE)]
        try:
            snapshot = readiness.storage_snapshot(state)
            state.storage.append(dict(snapshot=snapshot))
            self.assertEqual(readiness.storage_open(state), [])
        except (AttributeError, KeyError, ValueError) as exc:
            self.fail("reviewed storage refused "+str(exc))
        state.results[9][-1]["status"] = "hold"
        self.assertTrue(readiness.storage_open(state))

    def test_time_limit(self):
        with patch.object(readiness.inherited, "children", return_value=[]), patch.object(os, "fork", return_value=7), \
                patch.object(os, "setpgid"), patch.object(os, "wait4", return_value=(7,0,None)) as reaped, \
                patch.object(os, "killpg") as killed, patch.object(readiness, "leftovers") as cleanup:
            with self.assertRaises(ValueError):
                readiness.bounded(None, lambda:10)("light", self.root, 10)
            killed.assert_called_once()
            reaped.assert_called_once()
            cleanup.assert_called_once_with(set())

    def test_leftovers(self):
        with patch.object(readiness, "now", side_effect=[0,1,2,1000001]), \
                patch.object(readiness.inherited, "children", side_effect=[[7,8],[7], [7]]) as children, \
                patch.object(supervisor, "descendants", return_value=[]), patch.object(os, "kill") as killed, \
                patch.object(os, "waitpid"):
            try:
                readiness.leftovers({7})
            except (ValueError, StopIteration):
                self.fail("initial suite child did not reach reap")
            killed.assert_called_once()
            self.assertEqual(children.call_count, 2)
        with patch.object(readiness, "now", side_effect=[0,1000001]), \
                patch.object(readiness.inherited, "children", return_value=[8]):
            with self.assertRaises(ValueError):
                readiness.leftovers({7})

    def test_udp_reserve(self):
        slot = readiness.ROWS[4].slot
        att = c.Attempt(slot, 1, s.RUN, s.INPUTS)
        path = self.root/"udp"
        path.mkdir()
        g = suite.Grant(path, att, fixtures.PIN, s.EVIDENCE, None, 1000)
        seen = []
        try:
            suite.reserve(g, clock=lambda:1001, platform=fixtures.mock_platform,
                          entered=lambda:seen.append((g.path.is_dir(), (g.path/"reserved").exists())))
        except (ValueError, OSError, TypeError) as exc:
            self.fail("first reservation refused "+str(exc))
        self.assertEqual(seen, [(True, False)])

    def test_archive_limits(self):
        from i2.capture.storage import LIMITS
        target = self.root/"opportunities.json"
        target.write_bytes(b"{}\n")
        with patch.object(verify, "read", return_value={}) as read, patch.dict(LIMITS, private_archive=3):
            try:
                self.assertEqual(review.load(target), {})
            except ValueError:
                self.fail("exact archive limit refused")
            read.assert_called_once_with(target)
            target.write_bytes(b"{} \n")
            with self.assertRaises(ValueError):
                review.load(target)

    def test_terminal(self):
        from i2.tests.entry.test_joined_review import Joined
        item = Joined()
        item.path = self.root
        item.facts = EntryFacts("yes", reaped=True)
        item.att = c.Attempt(s.LIFE, 1, s.RUN, s.INPUTS)
        item.span = coverage.Span((), 10, True)
        ref = c.Ref(review.ROLE, 1)
        row = review.check("terminal", "verified", [c.Ref("w8.entry", 1)])
        try:
            recommendations, verdict, _, terminal, pin = item.assess((row,), {scope():"valid"}, terminal=ref)
            doc = review.retained(item.path, pin, item.att, digest(verdict.dumps()))
        except (ValueError, KeyError, OSError, AttributeError, TypeError) as exc:
            self.fail("terminal proof refused "+str(exc))
        self.assertEqual(terminal, ref)
        self.assertTrue(all(rec.checks[-1:] == (ref,) for rec in recommendations.values()))
        self.assertEqual(doc["terminal"], ref.as_dict())
