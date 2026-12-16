"""Readback and dispatch boundaries that do not depend on refusal messages."""
from dataclasses import asdict, replace
import shutil
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from i1.launch import load
from i2 import schema
from i2.entry import authority, freeze, readiness, review, series
from i2.tests.entry import support, test_release, test_series
from i2.validity import EntryFacts


class Published(test_release.Base):
    def test_ready_readback(self):
        self.ready_all()
        path = self.dir/"v0.ready"
        valid = load(path)
        self.assertEqual(valid["at"], self.d.ready)
        for invalid in (dict(valid, at=self.d.ready+1), dict(valid, grants=[[16384]*3+[100]])):
            with self.assertRaises(ValueError):
                self.lock.check_ready("v0", invalid)
        self.assertEqual(load(path), valid)


class BeforeAdmission(TestCase):
    def setUp(self):
        tmp, self.root, self.series = support.series()
        self.addCleanup(shutil.rmtree, tmp)

    def test_review_before_capacity(self):
        action = series.Runner(self.series)
        self.n = 0
        self.inputs = support.INPUTS
        permission, grant = test_series.Series.permission(self, action)
        foreign = replace(permission, review_sha256="99"*32)
        calls = []

        def capacity():
            calls.append("capacity")
            raise ValueError("capacity reached")

        with patch.object(readiness, "adopted", return_value=self.inputs), \
                patch.object(readiness, "storage_check"), self.assertRaises(ValueError):
            test_series.Series.step(self, action, foreign, grant, host=capacity)
        self.assertEqual(calls, [])
        self.assertFalse((self.root/"authority"/"consumed"/grant).exists())
        self.assertEqual(action.cursor.status().attempted, [])

    def test_retry_prefix(self):
        # Check the first start independently of the current series input.
        ledger = readiness.Ledger()
        ledger.inputs = support.INPUTS
        ledger.begins = {6: [dict(start=1, inputs=support.INPUTS)]}
        retry = dict(row=6, start=2, run=support.RUN, authorization="a"*64,
                     review="b"*64, inputs=support.INPUTS, at=100)
        readiness.check_begin(ledger, retry)
        ledger.begins[6][0]["inputs"] = "c"*64
        with self.assertRaises(ValueError):
            readiness.check_begin(ledger, retry)

    def test_wrong_review(self):
        ladder = readiness.Ladder(self.root, self.series.stable_id)
        ladder.initialize()
        state = readiness.Ledger()
        state.inputs = support.INPUTS
        state.begins = {3: [dict(start=1, inputs=support.INPUTS, authorization="a"*64)]}
        state.results = {3: [dict(start=1, facts=asdict(EntryFacts("yes", reaped=True)),
                                  evidence_sha256=support.EVIDENCE, run=support.RUN)]}
        att = schema.Attempt(readiness.ROWS[2].slot, 1, support.RUN, support.INPUTS)
        grant = SimpleNamespace(review_sha256="b"*64)
        initial = ladder.records()
        with patch.object(ladder, "ledger", return_value=state), \
                patch.object(state, "next", return_value=("review", 3)), \
                patch.object(authority, "verify", return_value=grant), \
                patch.object(freeze, "candidate"), \
                patch.object(review, "assess", side_effect=ValueError("refused")) as assessed:
            for pin, start in ((support.INPUTS, replace(att, run="00000000000000ee")), ("c"*64, att)):
                with self.assertRaises(ValueError):
                    ladder.assess(3, "d"*64, pin, review.Sources(start, self.root, support.EVIDENCE), None)
                self.assertEqual(assessed.call_count, 0)
                self.assertEqual(ladder.records(), initial)
            with self.assertRaises(ValueError):
                ladder.assess(3, "d"*64, support.INPUTS,
                              review.Sources(att, self.root, support.EVIDENCE), None)
            self.assertEqual(assessed.call_count, 1)

    def test_observation_fields(self):
        reservations = dict(relay=dict(budget_B=3 << 20, media_B=8 << 20))
        for end in ({}, dict(setup=dict(peak_B=dict(relay=12345), samples=7, before_us=1000))):
            record = readiness.setup_usage(reservations, end)
            self.assertTrue(all(field in record for field in
                                ("roles", "source", "period_us", "samples", "before_us", "limits")))
            self.assertTrue(record["limits"])
