"""Cross-language controls. No packet, subprocess role, launcher or probe is run."""
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

from i1.common import decode, digest, encode
from i2 import schema as c
from i2.link import media, suite
from i2.link.protocol import STAGES
from i2.link.verify import inventory, read, verify_stage
from i2.tests.link.fixtures import (PIN, STEP, T, attempt, capture, generate, grant, guard, mock_platform)


class Saved(TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = TemporaryDirectory()
        cls.addClassCleanup(cls.tmp.cleanup)
        cls.src = Path(cls.tmp.name)
        generate(cls.src)

    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)

    def stage(self, stage, profile=STEP):
        a = attempt(profile, media=stage == "media")
        path = self.path/(profile+"-"+stage)
        path.mkdir()
        capture(self.src, path, a, stage)
        return path, a

    def test_all_twelve_saved_stages(self):
        for profile in c.Profile:
            root = self.path/profile
            root.mkdir()
            g = grant(root, profile)
            suite.reserve(g, clock=lambda: 20_000_100, platform=mock_platform)
            def collect(s, path, deadline):
                self.assertEqual(deadline, 65_000_000)
                capture(self.src, path, g.attempt, s)
            times = iter([20_000_200, *([20_000_300]*8), 34_000_000])
            suite.conduct(g, collect, lambda: True, clock=lambda: next(times))
            outcome = suite.settle(g, guard(g), clock=lambda: 35_000_000)
            doc = read(g.path/"outcome")
            self.assertEqual(doc["status"], "passed", doc["grades"])
            self.assertEqual(sorted(doc["grades"]), sorted(STAGES))
            if profile == STEP:
                proof = suite.handoff(g, outcome, "e"*64)
                self.assertEqual(proof["event"]["status"], "handoff")
                self.assertRaises(ValueError, suite.handoff, g, "a"*64, "e"*64)
                self.assertRaises(ValueError, suite.handoff, replace(g, protocol="1"*64), outcome, "e"*64)
                (g.path/"light"/"rx.0000").write_bytes(b"")
                self.assertRaises(ValueError, suite.handoff, g, outcome, "e"*64)

    def test_media(self):
        for profile in c.Profile:
            path, a = self.stage("media", profile)
            result = verify_stage(path, a, "media", PIN, inventory(path))
            self.assertEqual(list(result.trace.faults)+result.trace.pending, [])
            self.assertEqual(len(result.trace.edges), 2 if profile == STEP else 0)
            event = c.Suite(profile, 1, None, "handoff", PIN, "b"*64)
            proof = dict(version="mv.i2.handoff.1", binding=dict(protocol=PIN), outcome="b"*64,
                         service=next(s.as_dict() for s in c.SERVICES if s.profile == profile), event=event.as_dict())
            duration = 4 if profile == c.Profile.PRESSURE else 14
            timeline = c.Timeline(a.slot.fixture, T-20_000_000, T,
                                  T+duration*1_000_000+700_000, T+duration*1_000_000+3_000_000)
            ref = c.Ref("meter", 2)
            legs = {}
            for pair in media.peers(duration == 4):
                n = 3 if pair in ((47800, 47805), (47805, 47802)) else 1
                legs[pair] = media.Leg((n, n*1200), (0, 0), (0, 0), (n, n*1200),
                                       (0, 0), (0, 0), T-2000, T+18_000_000, True, 0, True, ref)
            trace = media.verify_media(path, a, timeline, PIN, inventory(path), proof, digest(encode(proof)), legs)
            self.assertEqual(trace.totals[0]["service_B"], 3600)
            self.assertEqual(trace.totals[1]["input_B"], 1200)
            self.assertEqual(len(list(trace.rates())), 146 if duration == 4 else 346)

    def test_rehashed_damage_and_normalization(self):
        path, a = self.stage("light")
        baseline = inventory(path)
        events = []
        def emit(at, record):
            events.append(c.Event(c.Header.for_attempt(a, "normalized.light"), len(events)+1, at, "W6", record))
        result = verify_stage(path, a, "light", PIN, baseline, emit)
        self.assertEqual(result.checks["up_us"], [10000]*30)
        self.assertTrue(any(type(e.record) is c.Timer and e.record.action == "interruption" for e in events))
        self.assertEqual(sum(e.record.action == "rx" for e in events), 60)
        raw = path/"capture"
        doc = read(raw)
        for field, val in (("truncated", 1), ("lost", 1), ("eagain", False), ("exit", 1),
                           ("pin", "9"*64), ("through", T)):
            with self.subTest(field=field):
                raw.write_bytes(encode(dict(doc, **{field: val})))
                self.assertRaises(ValueError, verify_stage, path, a, "light", PIN, inventory(path))
        raw.write_bytes(encode(doc))
        for name in ("tx.0000", "rx.0000", "proxy.0000", "settings"):
            f = path/name
            data = f.read_bytes()
            f.write_bytes(b"")
            self.assertRaises(ValueError, verify_stage, path, a, "light", PIN, baseline)
            self.assertRaises(ValueError, verify_stage, path, a, "light", PIN, inventory(path))
            f.write_bytes(data)
        f = path/"proxy.0000"
        rows = f.read_bytes().splitlines(keepends=True)
        turn = next(i for i, line in enumerate(rows) if b'"send"' in line)
        changed = decode(rows[turn])
        # Receiver timestamp precedes the post-syscall stamp by one microsecond.
        changed[1]["send"][1] += 1
        later = decode(rows[turn+1])
        later[1]["poll"][0] += 1
        later[1]["poll"][1] += 1
        later[1]["poll"][2] += 1
        later[1]["poll"][3] += 1
        later[1]["poll"][5] += 1
        # Shift only the next idle poll. The following receive starts on its return.
        second = decode(rows[turn+2])
        second[1]["poll"][0] += 1
        second[1]["poll"][1] += 1
        second[1]["poll"][2] += 1
        second[1]["poll"][3] += 1
        f.write_bytes(b"".join(rows[:turn]+list(map(encode, (changed, later, second)))+rows[turn+3:]))
        self.assertFalse(verify_stage(path, a, "light", PIN, inventory(path)).trace.faults)
        f.write_bytes(b"".join(rows))
        self.assertEqual(inventory(path), baseline)

    def test_run_all_and_damaged_retry(self):
        g = grant(self.path)
        suite.reserve(g, clock=lambda: g.start, platform=mock_platform)
        seen = []
        def collect(stage, path, deadline):
            seen.append(stage)
            if stage == "saturated":
                raise OSError("injected after stage intent")
            capture(self.src, path, g.attempt, stage)
            if stage == "light":
                (path/"rx.0000").write_bytes(b"")
        times = iter([g.start]*9+[35_000_000])
        suite.conduct(g, collect, lambda: True, clock=lambda: next(times))
        self.assertEqual(seen, list(STAGES))
        first = suite.settle(g, guard(g), clock=lambda: 36_000_000)
        grades = read(g.path/"outcome")["grades"]
        self.assertEqual([grades[s]["status"] for s in STAGES], ["failed", "failed", "passed", "passed"])
        retry = grant(self.path, number=2, previous=first, start=37_000_000)
        (g.path/"saturated"/"extra").touch()
        self.assertRaises(ValueError, suite.reserve, retry, clock=lambda: retry.start, platform=mock_platform)
