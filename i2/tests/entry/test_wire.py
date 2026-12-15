"""Examples from w8fix_golden, mv.i2.w8fix.wire.1. Separate attempts."""
import os
import shutil
import unittest

from i1.common import encode
from i2 import order, plan
from i2.entry import channels, decision, release, supervisor, timeline
from i2.tests.entry import support as s

B = 1_000_000_000


def examples(root):
    # i1_role/release.rs Participant, wiring/interlock.rs Binding and main.rs seal_native.
    run = s.RUN
    at = B+17_000_000
    g = dict.fromkeys(release.keys(s.LIFE, "v0"), 7)
    g.update(clock=at, recorder=102, resource=101)
    ctx = plan.Context(s.LIFE, run, B, root/run)
    ctx.directory.mkdir()
    lock = release.Interlock(ctx, "cd"*32, timeline.deadlines(s.LIFE, B), root, s.Clock(at))
    lock.ready("v0", g, [release.GRANT])
    lock.revoke("v0", "0/session", 7)
    lock.clock.t = B+18_850_000
    lock.close_generator("relay", "bind", 0)
    files = {n: (ctx.directory/n).read_bytes() for n in ("v0.ready", "v0.revoked", "relay.closed")}
    files.update({
        "v0.arm.0": encode(dict(at=at, run=run, role="v0", version="mv.i2.arm.1",
                                binding="0/session", generation=7)),
        "v0.end": encode(dict(at=B+21_450_000, run=run, role="v0", released=True,
                              **s.generated("v0", 30, B+20_000_000))),
        "v0.observed": encode(dict(at=B+19_100_000, release="eee6f6565aa2c5bd103a1c1ad4bd445d789aaaab203961d0b030f0b41b88820c")),
        "v0.extended": encode(dict(at=B+18_850_000, ledger="5a"*32, role="v0", run=run, to_B=6 << 20))})
    s.empty_journal(root, "v0", "00000000000000c1", 4 << 20, B+18_850_000)
    files["v0.seal"] = (root/"v0"/"seal").read_bytes()
    files["v0.completion"] = (root/"v0.completion").read_bytes()
    for name in ("pre", "post"):
        directory = root/name
        directory.mkdir()
        decision.create(directory)
        if name == "post":
            with decision.turn(directory, run) as (_, append):
                append("PUBLISHED", "launcher", 100)
        decision.inhibit(directory, run, "relay", s.Clock(100))
        files[name+".decision"] = (directory/decision.BASENAME).read_bytes()
    # controller/barrier.rs Barrier::signal, run 26, first tier 7.
    for bit, name in enumerate(("visible.bin", "partial.bin"), 1):
        files[name] = (26).to_bytes(8, "little")+bytes((3, 7, bit))
    return files


class Wire(unittest.TestCase):
    def setUp(self):
        self.root = s.root()
        self.addCleanup(shutil.rmtree, self.root)

    def test_barrier(self):
        files = examples(self.root)
        for slot in (*order.MEDIA_READINESS, order.comparison()[0].slot):
            ctx = plan.Context(slot, s.RUN, B, self.root/s.RUN)
            with channels.barrier(ctx) as ends:
                if slot != order.MEDIA_READINESS[1]:
                    self.assertFalse(ends)
                    continue
                for role, sock in ends.items():
                    cmd = supervisor.descriptor([], role, ctx, timeline.deadlines(slot, B), 400,
                                                "c"*64, "d"*64, -1, sock.fileno())
                    self.assertEqual(cmd[-1], str(sock.fileno()))
                for name in ("visible.bin", "partial.bin"):
                    ends["relay"].send(files[name])
                    self.assertEqual(ends["shared"].recv(12), files[name])
            self.assertTrue(all(x.fileno() == -1 for x in ends.values()))

    def test_loss_descriptor(self):
        root = self.root/s.RUN
        root.mkdir()
        pipe = channels.FailurePipe(root)
        self.addCleanup(pipe.close)
        stops = []
        raw = encode(["mv.i2.loss.1", s.RUN, "proxy", 1, [1, 2], [0, 1], 2, 2])
        os.write(pipe.w, raw)
        pipe.read(lambda *x: stops.append(x), s.Clock(1))
        self.assertEqual(stops, [(1, "proxy loss")])
        self.assertEqual((root/"guard.failure").read_bytes(), raw)
