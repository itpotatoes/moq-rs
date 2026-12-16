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


def stage_clock():
    # Three pre-spawn reads and a post-reap read per capture.
    times = [20_000_200]
    for begin, end in ((20_500_000, 22_800_000), (22_900_000, 30_500_000),
                       (30_800_000, 31_800_000), (31_900_000, 33_500_000)):
        times.extend([begin]*3+[end])
    return iter(times+[34_000_000])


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

    def test_reaped_capture(self):
        # W6 virtual Rust operations, probes and settings via fixtures.capture.
        # Split off the parent-owned exit field per i2_proxy/udp.rs.
        from subprocess import CompletedProcess
        from unittest.mock import patch
        from i2.entry import deployment
        stage = "light"
        att = attempt()
        path = self.path/stage
        path.mkdir()
        expected = {}
        def reaped(*args, **kwargs):
            capture(self.src, path, att, stage)
            doc = path/"capture"
            expected.update(read(doc))
            doc.rename(self.path/"reference")
            raw = encode({k:v for k,v in expected.items() if k != "exit"})
            return CompletedProcess(args, expected["exit"], raw, b"")
        with patch.object(deployment.subprocess, "run", side_effect=reaped), \
                patch.object(deployment, "now", return_value=20_000_000):
            deployment.udp_stage(Path("/inert/i2_proxy"), stage, path, 64_500_000, att, PIN)
        self.assertEqual((path/"capture").read_bytes(), encode(expected))
        self.assertFalse(verify_stage(path, att, stage, PIN, inventory(path)).trace.faults)

    def test_all_twelve_saved_stages(self):
        for profile in c.Profile:
            root = self.path/profile
            root.mkdir()
            g = grant(root, profile)
            suite.reserve(g, clock=lambda: 20_000_100, platform=mock_platform)
            def collect(s, path, deadline):
                self.assertEqual(deadline, 64_500_000)
                capture(self.src, path, g.attempt, s)
            times = stage_clock()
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
                self.media_stage(profile, proof)
                started = g.path/"started"
                started.rename(root/"original")
                started.write_bytes(encode(dict(at=g.start+200, event="foreign")))
                self.assertRaises(ValueError, suite.handoff, g, outcome, "e"*64)
                (root/"original").replace(started)
                (g.path/"light"/"rx.0000").write_bytes(b"")
                self.assertRaises(ValueError, suite.handoff, g, outcome, "e"*64)

    def test_media(self):
        for profile in c.Profile:
            g = grant(self.path, profile)
            event = g.event(None, "handoff", "b"*64)
            proof = dict(version="mv.i2.handoff.2", binding=g.binding(), outcome="b"*64, review="e"*64,
                         service=next(s.as_dict() for s in c.SERVICES if s.profile == profile), event=event)
            self.media_stage(profile, proof)

    def media_stage(self, profile, proof):
        with self.subTest(profile=profile):
            path, a = self.stage("media", profile)
            result = verify_stage(path, a, "media", PIN, inventory(path))
            self.assertEqual(list(result.trace.faults)+result.trace.pending, [])
            self.assertEqual(len(result.trace.edges), 2 if profile == STEP else 0)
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
            self.assertEqual(trace.pending, [])
            no_review = {k: v for k, v in proof.items() if k != "review"}
            self.assertRaises(ValueError, media.verify_media, path, a, timeline, PIN, inventory(path),
                              no_review, digest(encode(no_review)), legs)
            for dest in (47802, 47800):
                key = (47805, dest)
                legs[key] = replace(legs[key], cutoff=T-1000)
                self.assertRaises(ValueError, media.reconcile, trace, legs)
                legs[key] = replace(legs[key], read=(0, 0), post_cut=legs[key].sent)
            self.assertIn(("no active reception", 0), media.reconcile(trace, legs).pending)
            self.assertEqual(trace.totals[1]["input_B"], 1200)
            self.assertEqual(len(list(trace.rates())), 146 if duration == 4 else 346)

    def test_actual_udp_replay(self):
        path, a = self.stage("light")
        def check():
            return verify_stage(path, a, "light", PIN, inventory(path))
        tx = path/"tx.0000"
        rows = tx.read_bytes().splitlines(keepends=True)
        row = decode(rows[0])
        row["tx"][0] = 2
        tx.write_bytes(encode(row)+b"".join(rows[1:]))
        self.assertRaises(ValueError, check)
        tx.write_bytes(b"".join(rows))
        capture_path = path/"capture"
        capture_doc = read(capture_path)
        capture_doc["sockets"][1][0]["at"] -= 5
        capture_path.write_bytes(encode(capture_doc))
        self.assertEqual(check().first_arm, T-1007)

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
        changed[1]["send"][0] += 1
        f.write_bytes(b"".join(rows[:turn]+list(map(encode, (changed, later, second)))+rows[turn+3:]))
        self.assertRaisesRegex(ValueError, "send decision", verify_stage, path, a, "light", PIN, inventory(path))
        f.write_bytes(b"".join(rows))
        self.assertEqual(inventory(path), baseline)
        f = path/"tx.0000"
        rows = f.read_bytes().splitlines(keepends=True)
        changed = decode(rows[0])
        changed["tx"][-1] = T+20_000
        f.write_bytes(encode(changed)+b"".join(rows[1:]))
        self.assertRaisesRegex(ValueError, "during endpoint TX", verify_stage, path, a, "light", PIN, inventory(path))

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
        times = stage_clock()
        suite.conduct(g, collect, lambda: True, clock=lambda: next(times))
        self.assertEqual(seen, list(STAGES))
        first = suite.settle(g, guard(g), clock=lambda: 36_000_000)
        grades = read(g.path/"outcome")["grades"]
        self.assertEqual([grades[s]["status"] for s in STAGES], ["failed", "failed", "passed", "passed"])
        retry = grant(self.path, number=2, previous=first, start=37_000_000)
        (g.path/"saturated"/"extra").touch()
        self.assertRaises(ValueError, suite.reserve, retry, clock=lambda: retry.start, platform=mock_platform)

    def test_conduct_one_byte_margin(self):
        """Measure both real publications against a reduced, test-only limit."""
        from unittest.mock import patch
        from i2.capture.storage import Caps
        from i2.entry import retention

        g = grant(self.path)
        suite.reserve(g, clock=lambda: g.start, platform=mock_platform)
        publish = suite.immutable
        writes = []

        def collect(stage, path, deadline):
            capture(self.src, path, g.attempt, stage)

        def observe(path, doc):
            if path.name not in ("peak.return", "checked"):
                return publish(path, doc)
            before = retention.check(g.path, suite=True)
            reduced = Caps(suite=before+1)
            self.assertEqual(retention.check(g.path, suite=True, caps=reduced), before)
            result = publish(path, doc)
            after = retention.check(g.path, suite=True)
            self.assertEqual(after-before, retention.charge(path))
            with self.assertRaisesRegex(ValueError, "retained attempt cap"):
                retention.check(g.path, suite=True, caps=reduced)
            writes.append(path.name)
            return result

        with patch.object(suite, "immutable", observe):
            suite.conduct(g, collect, lambda: True, clock=stage_clock().__next__)
        self.assertFalse(read(g.path/"checked")["failures"])
        self.assertEqual(writes, ["peak.return", "checked"])


class ConductBudget(TestCase):
    def native(self, module, name):
        """Read the producer's integer or shifted integer constant without eval."""
        import re
        from i1.pins import REPO
        source = (REPO/"skew-moq-spike/src/bin/i2_proxy"/(module+".rs")).read_text()
        value = re.search(rf"^(?:pub )?const {name}:\s*\w+\s*=\s*([\d_]+)(?:\s*<<\s*(\d+))?;", source, re.M)
        self.assertIsNotNone(value, (module, name))
        return int(value[1]) << int(value[2] or 0)

    def stage_bound(self, block):
        from math import ceil
        from i2.capture.storage import LIMITS
        from i2.link.protocol import PROBE_PORTS
        from i2.link.verify import SHARD

        budget = self.native("journal", "BUDGET")
        self.assertEqual(budget, LIMITS["proxy"])
        self.assertEqual(self.native("journal", "SHARD"), SHARD)
        # One Writer::udp shares its byte budget across settings and all shards.
        proxy = ceil(2*self.native("link", "LIMIT")/SHARD)
        endpoints = 2*ceil(self.native("udp", "MAX_OFFERS")/SHARD)
        native = budget - self.native("journal", "RESERVE")
        # One full block of rounding per file, plus both loss and capture.
        stage_bound = native + (1+proxy+endpoints+2)*block
        self.assertLessEqual(stage_bound, budget)

        # Maximal widths for wire.2 UDP capture, even for fixed or narrower numbers.
        u = (1 << 64)-1
        arm = dict(port=u, requested=u, readback=u, overflow=u, inode=u, drops=u, at=u)
        for stage in STAGES:
            doc = dict(header=c.Header.for_attempt(attempt(), "proxy."+stage).as_dict(),
                       pin=PIN, process="f"*16, start=u, through=u, stop=u,
                       rows=dict(proxy=u, tx=u, rx=u), sockets=[[arm, [u]*3] for _ in PROBE_PORTS],
                       lost=u, truncated=u, exit=u, eagain=True)
            self.assertLessEqual(len(encode(doc)), block)
        return stage_bound

    def test_all_retained_tries(self):
        """Even both complete tries of a profile together fit inside one U."""
        from math import ceil
        from i1.schema import LIMITS as controls
        from i2.capture.storage import Caps, MIB, Remaining, Storage
        from i2.entry import readiness, retention
        from i2.link.protocol import WALL

        rows = [row for row in readiness.ROWS if row.kind == "udp"]
        self.assertEqual([r.starts for r in rows], [2, 2, 2])
        self.assertEqual(sum(r.starts for r in rows), Remaining().suites)
        self.assertEqual(Caps().suite, 512*MIB)
        block = Storage(suite=True).block
        stage_bound = self.stage_bound(block)

        def failed(stage, path, deadline):
            raise OSError("\0"*1024)  # Every retained character needs six JSON bytes.

        # Exercise the largest clock widths and error returns, keeping try 1.
        u = (1 << 64)-1
        large = {"reserved", "checked", "outcome", "completion", "observed"}
        small = set(suite.CONTROLS)-large
        control_bound = (len(large)*ceil(controls["roles_B"]/block) + len(small))*block
        for row in rows:
            with self.subTest(profile=row.slot.profile), TemporaryDirectory() as root:
                self.assertLess(row.starts*(len(STAGES)*stage_bound+control_bound), Caps().suite)
                previous = None
                for n in range(1, row.starts+1):
                    g = grant(Path(root), row.slot.profile, n, previous, start=u-(row.starts+1-n)*WALL)

                    def clock():
                        return g.start

                    suite.reserve(g, clock=clock, platform=mock_platform)
                    suite.conduct(g, failed, lambda: True, clock=clock)
                    previous = suite.settle(g, guard(g), clock=clock)
                    self.assertEqual({p.name for p in g.path.iterdir()}, large | small | set(STAGES))
                    for name in small:
                        self.assertLessEqual(retention.charge(g.path/name), block)
                self.assertEqual(len(list(g.path.parent.iterdir())), row.starts)
