"""No production inputs. Exercise SIG-independent producer loss through W5."""
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
import os
import subprocess

from i1.common import decode, digest, encode
from i2 import integration as api
from i2.analysis.adapter import Projection
from i2.capture.burst import bounded
from i2.capture.integrate import Native, Capture, c
from i2.capture import storage
from i2.replay import Inputs
from i2.tests.replay.support import Events
from i2.validity import Boundary, EntryFacts, FINAL, scope


class Recorder(TestCase):
    def test_bounds(self):
        waves = bounded()
        self.assertEqual(set(waves), set(storage.CAP))
        self.assertEqual(waves["relay"]["queued_B"], 57878507)
        self.assertEqual(waves["relay"]["rows"], 458849)
        self.assertEqual(min(r["margin_slots"] for r in waves.values()), 469)
        self.assertEqual(waves["relay"]["producers"]["sub_task"], (69632, 38))
        with self.assertRaisesRegex(ValueError, "simultaneous"):
            bounded(slots=31790)
        self.assertEqual(waves["relay"]["producers"]["input_span"], (13080, 60))
        self.assertEqual(bounded(occupied_slots=469)["relay"]["margin_slots"], 0)
        with self.assertRaisesRegex(ValueError, "simultaneous"):
            bounded(occupied_slots=470)

    def run_capture(self, role, path):
        event = Events()
        attempt = replace(event.attempt, run="0000000000000001")
        sources = {k: Native((), dict(id=["mv.i2.native.1", attempt.run, k]), "b"*64)
                   for k in ("relay", "v0", "v1", "v2", "shared")}
        sources[role] = Native.load(path, attempt, role, digest((path/"seal").read_bytes()))
        cap = Capture(attempt, event.time, sources)
        inputs = Inputs(attempt, event.time, tuple(sources), (), {})
        with self.assertRaisesRegex(ValueError, "incomplete native"):
            cap.journals()
        replay, table, rx = api.derive(cap, inputs, None, Projection.capture(inputs).sha256,
            14, endpoints=None, meters=None, sections=None, certified_seconds=())
        self.assertEqual((table, rx), (None, {}))
        return replay

    def test_stall(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp)/"relay"
            subprocess.run(["cargo", "test", "--offline", "--locked", "--features", "i1",
                "-p", "moq-transport", "--lib", "i1::record::w4_stalled", "--", "--exact"],
                check=True, env=dict(os.environ, I2_QUEUE_EVIDENCE=str(path)))
            replay = self.run_capture("relay", path)
            loss, = replay.losses
            first = loss.gap.first_seq
            self.assertEqual((first, loss.gap.last_seq, loss.gap.earliest_us), (103663, 103664, 499))
            self.assertEqual(dict(loss.counts), dict(disconnect=1, i2_branches=1))
            self.assertEqual(loss.gap.cause, "queue")
            early, late = scope(1, through=50), scope(2, through=500)
            def verdicts(proofs):
                return replay.recommend(EntryFacts("yes"), {early: "valid", late: "valid"},
                                        role="w5", **proofs)
            self.assertTrue(all(r.verdict == "UNKNOWN" and r.next_action == "stop"
                                for r in verdicts({}).values()))
            end = Boundary(90, {k: c.Ref("independent", i+1) for i,k in enumerate(sorted(FINAL))})
            rows = verdicts(dict(boundaries={loss.evidence: end},
                                 certified={(k, r): 90 for k,r in end.proofs.items()}))
            self.assertEqual((rows[early].verdict, rows[late].verdict), ("UNKNOWN", "UNKNOWN"))
            self.assertEqual(rows[early].next_action, "stop")

    def test_local(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            identity = ["mv.i2.native.1", "0000000000000001", "v1"]
            s = dict(id=identity, chain=digest(encode(identity)), cap=1048576, shards=0,
                shard=65536, queue=32768, slot_B=1792, last=0, lost=2,
                first_loss=[1, 101, "v1", "reservation"], earliest_loss_us=100,
                status="failed", attempted={"attestation": 2}, persisted={}, high=0, through=200,
                error=None, bytes_high=0, queued_B=0, drained_B=0, encoded_B=0, reserved_B=1<<20)
            def run(**edits):
                seal = dict(s, **edits)
                (root/"seal").write_bytes(encode([seal, digest(encode(seal))]))
                return self.run_capture("v1", root)
            replay = run()
            self.assertEqual(replay.losses[0].gap.scope.viewer, 1)
            targets = {scope(v,"relay_to_viewer", dependents=(f"l1.{v}",), shared=False): "valid"
                       for v in range(3)}
            rows = replay.recommend(EntryFacts("yes"), targets, role="audit")
            self.assertEqual([x.verdict for x in rows.values()], ["UNKNOWN","UNKNOWN","UNKNOWN"])
            self.assertTrue(engineering_hold(replay, rows, "audit"))
            self.assertTrue(all(x.next_action == "stop" for x in rows.values()))
            for bad in [dict(lost=1), dict(first_loss=[2,101,"v1","reservation"]),
                        dict(first_loss=[1,101,"v1","queue"]), dict(status="closed"),
                        dict(drained_B=1), dict(earliest_loss_us=102)]:
                with self.assertRaises(ValueError):
                    run(**bad)
            raw = encode([dict(s, lost=1), digest(encode(dict(s, lost=1)))])
            (root/"seal").write_bytes(raw)
            with self.assertRaisesRegex(ValueError, "native loss"):
                storage.native(root, identity[1], "v1", digest(raw), lambda *args: None, audit_loss=True)

    def test_auxiliary(self):
        from i1.records import Recorder as Ring
        event = Events()
        attempt = replace(event.attempt, run="0000000000000005")
        sources = {k: Native((), dict(id=["mv.i2.native.1", attempt.run, k]), "b"*64)
                   for k in ("relay", "v0", "v1", "v2", "shared")}
        with TemporaryDirectory() as tmp:
            ring = Ring(Path(tmp)/"launcher", attempt.run, "launcher")
            with ring.cv:
                for i in range(32768):
                    self.assertTrue(ring.put(i, "safety", "all"))
                self.assertFalse(ring.put(32768, "safety", "all"))
            self.assertFalse(ring.put(32769, "shutdown", "all"))
            ring.close(32770, {}, status="failed", timeout=30)
            launcher = (ring.path/"seal").read_bytes()
        proxy = encode(["mv.i2.loss.1", attempt.run, "proxy", 8, [1,2], [0,1], 2, 2])
        def inspect(data):
            evidence = (("proxy", data, digest(data)), ("launcher", launcher, digest(launcher)))
            return Capture(attempt, event.time, sources, auxiliary_failures=evidence)
        cap = inspect(proxy)
        self.assertEqual([(r.gap.first_seq,r.gap.last_seq) for r in cap.losses], [(2,3),(32769,32770)])
        inputs = Inputs(attempt, event.time, tuple(sources), (), {})
        replay, table = api.analyze(cap, inputs, None, Projection.capture(inputs).sha256, 14)
        self.assertIsNone(table)
        targets = {scope(v): "valid" for v in range(3)}
        rows = replay.recommend(EntryFacts("yes"), targets, role="audit")
        self.assertTrue(all(r.verdict == "UNKNOWN" and r.next_action == "stop" for r in rows.values()))
        with self.assertRaisesRegex(ValueError, "auxiliary loss count"):
            inspect(encode(["mv.i2.loss.1", attempt.run, "proxy", 8, [1,2], [0,1], 2, 1]))

    def test_role_envelopes(self):
        waves = bounded()
        self.assertEqual(waves["proxy"]["queued_B"], (2*16384*5+32)*256)
        self.assertEqual(waves["launcher"]["rows"], 9*458)
        for name in ("shared", "relay", "v0", "v1", "v2"):
            n = 4 if name == "relay" else 1
            wave = waves[name]
            self.assertEqual(wave["producers"]["i2_branches"], (5462*n,429))
            self.assertEqual(wave["producers"]["i2_tail"], (5462*n,410))
            self.assertEqual(wave["producers"]["sub_task"], (17408*n,38))
            self.assertGreater(wave["margin_B"], 0)

    def test_terminal_pack(self):
        from i2.capture.burst import packed_size
        fields = dict(buffered=0,connection=0,cursor=36,error=False,peer=65535,read=None,
                      read_at=(1<<64)-1,reset_code=None,session=1,stream=0)
        def price(**changes):
            row = dict(fields, **changes)
            raw = len(encode([1,2,"input_span","relay",row]))
            return packed_size(1,"input_span",row,raw), raw
        self.assertEqual(price()[0], 52)
        for code in (0x10d,0x10e):
            self.assertEqual(price(error=True, reset_code=code)[0], 60)
        for change in (dict(cursor=1<<32), dict(read=1), dict(extra=1)):
            packed, raw = price(**change)
            self.assertEqual(packed, raw)


# The registered recorder-loss predicate: W5 integration family, recorder_loss
# witness (i2/replay/loss.py, i2/validity WITNESSES["integration"]).
RECORDER_LOSS = ("w5_integration", "integration", "recorder_loss")


class Census(TestCase):
    def test_wave_margins(self):
        waves = bounded()
        self.assertEqual(storage.worksheet()["bursts"], waves)
        self.assertEqual(storage.worksheet()["queue_B"], 62918144)
        with self.assertRaisesRegex(ValueError, "simultaneous"):
            bounded(slots=32298)
        self.assertEqual(bounded(slots=32299)["relay"]["margin_B"], 1301)
        self.assertEqual(waves["relay"]["margin_B"], 841749)
        self.assertEqual({k:(v["rows"], v["queued_B"]) for k,v in waves.items()}, dict(
            relay=(458849,57878507), shared=(104433,13637667), v0=(112781,11967038),
            v1=(84165,10874534), v2=(84165,10874534), launcher=(4122,7386624), proxy=(163872,41951232)))


def engineering_hold(replay, rows, role):
    """Q14 (iii) and spec §7.1: a recorder loss holds adoption as its own check.

    True if one unresolved engineering-acceptance check with a slot-wide scope
    is the recorder-loss predicate itself, carries the evidence of every loss,
    and every disposition cites it. An unrelated engineering hold (pressure,
    exercise, another integration witness) does not stand in for it. How a
    disposition spells its diagnostic gaps is not part of the requirement.
    """
    lost = {loss.evidence for loss in replay.losses}
    return any(x.check_class == c.CheckClass.ENGINEERING and x.status not in ("verified", "NA")
               and (x.hook_id, x.input_or_action, x.witness) == RECORDER_LOSS
               and x.scope.shared and lost <= set(x.evidence)
               and all(c.Ref(role, n) in row.checks for row in rows.values())
               for n, x in enumerate(replay.checks, 1))
