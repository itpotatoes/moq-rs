"""Examples from w8fix_golden, mv.i2.w8fix.wire.1. Separate attempts."""
import os
import shutil
import unittest

from i1.common import decode, digest, encode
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
    # i2_glue::tests::w8_b02_failed_completion, durable failure, not success.
    seal = decode(files["v0.seal"])[0]
    seal.update(through=B+18000000, reserved_B=2 << 20, attempted={"bad": 1}, lost=1,
                first_loss=[1, None, "v0", "quota or schema"], earliest_loss_us=0, status="failed")
    files["failed.seal"] = encode([seal, digest(encode(seal))])
    files["failed.completion"] = encode(dict(decode(files["v0.completion"]), at=seal["through"],
        reserved_B=seal["reserved_B"], seal_sha256=digest(files["failed.seal"])))
    files["relay.end"] = encode(dict(at=B+37000001, generated=0, released=True, role="relay", run=run))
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
    # integrated/tests.rs w8_b08_actual_callback and fanout.rs Owner::cancel_setup.
    files["AnchorReader.row"] = encode([3, 19999999, "AnchorReader", "relay",
                                         dict(active=True, connection=0, peer=47801, session=1)])
    files["AnchorCoverage.row"] = encode([21, 20150001, "AnchorCoverage", "relay",
        dict(dispatch_seq=1, io_seq=1, join_us=20150000, picture=0, session=1, through_us=20150000,
             validated_ticks=0, viewer=0)])
    files["setup_join.row"] = encode([3, 17000000, "setup_join", "relay", dict(active=0, leases=0, panic=False)])
    files.update(generation_examples())
    files.update(proxy_examples())
    return files


def generation_examples():
    # integrated/tests.rs w8_d2_real_stamps and Link::i2_accept_stop
    t0, slot = 20_000_000, "d"*64
    rows = {}
    for seq, media, i, hz, event in ((1677, "picture", 419, 30, 420), (1680, "tick", 1259, 90, 0)):
        pts = i*1_000_000//hz
        key = dict(slot_id=slot, index=i, media=media, tier=None, viewer=None)
        schedule = dict(key=key, event=event, pts_us=pts, t0_us=t0, scheduled_us=t0+pts, deadline_us=t0+pts+150000)
        rows[media+".row"] = encode([seq, t0+pts, "Generation", "shared", dict(dispatch_seq=seq,
                                     generated_us=t0+pts, reason="generated", schedule=schedule)])
    rows["schedule.row"] = encode([1681, 34450000, "ScheduleClose", "shared", dict(version="mv.i2.schedule.1",
        dispatch_seq=1681, reason="returned", slot_id=slot, t0_us=t0, horizon_us=t0+14000000,
        indices=dict(picture=420, tick=1260))])
    rows["terminal.row"] = encode([2, 25000000, "i2_accept_stop", "relay", dict(actual=25000000,
        cause="closed", closed_observed=True, connection=0, peer=47801, session=1)])
    report = decode(rows["picture.row"])
    report[0], report[3], report[4]["dispatch_seq"] = 420, "v0", 420
    report[4]["schedule"]["key"].update(viewer=0, media="report")
    rows["report.row"] = encode(report)
    for reason in ("returned", "error"):
        close = decode(rows["schedule.row"])
        close[0], close[3] = 421, "v0"
        close[4].update(dispatch_seq=421, indices={"report": 420}, reason=reason)
        rows["viewer-"+reason+".row"] = encode(close)
    return rows


def proxy_examples():
    # X/release.rs, journal.rs w8_b06_double_loss and proxy drive.
    at, end, t0 = 2017500000, 2037010000, 2020000000
    who = dict(run="00000000000000b2", role="proxy")
    arm = dict(at=at, drops=0, inode=7, overflow=1, port=47805, readback=8 << 20, requested=4 << 20)
    base = dict(**who, arm=arm, process="0011223344556677")
    settings = dict(edges=[], limit=262144, ports=[47800, 47802, 47805], profile="Ample",
                    rate=78290712, stage="media", t0=t0)
    raw = []
    for t in range(at, end, 10000):
        if t == t0-10000:
            raw.append(dict(input=[t, t, 0, 1, 100, 0, 100, t, False]))
            raw.append(dict(debit=[t, 1, 100, 0, 31968000000, t, settings["rate"]]))
        if t == t0:
            raw.append(dict(send=[t, t, 0, 1, 100, t]))
        raw.append(dict(poll=[t, t, t+10000, t, 10000, t+10000, "timer"]))
    raw.append(dict(done=[end, end]))

    def facts(status, stop, counts, size, discarded):
        return encode(dict(version="mv.i2.proxy.facts.1", **base, start=at, stop=stop, through=stop,
                           attempted=counts, persisted=counts, finish=[7, 0, stop], rows=sum(counts),
                           status=status, bytes=size, discarded=discarded, eagain=True, shards=1,
                           granted_sends_after_t0=int(status == "done"), lost=0, truncated=0))

    return {"proxy.arm": encode(dict(version="mv.i2.proxy.arm.1", **base)),
            "proxy.facts": facts("done", end, [3, 1952], 168993, [0]*4),
            "withheld.facts": facts("withheld", at+10000, [2, 1], 342, [1, 100, 1, 100]),
            "proxy.end": encode(dict(**who, generated=1, released=True, at=end)),
            "proxy.closed": encode(dict(**who, generated=0, released=False, cause="withheld", at=at+10000)),
            "proxy.ready": encode(dict(**who, at=at, manifest="cd"*32, t0=t0, grants=[], version="mv.i2.release.1",
                generations=dict(armed=5, clock=at, qualified=6640110603313389549, recorder=34876066, resource=7))),
            "proxy.loss": encode(["mv.i2.loss.1", "0000000000000004", "proxy", 11, [0, 1], [0, 0], 1, 1]),
            "settings": encode(settings),
            "proxy.0000": b"".join(encode([i, row]) for i, row in enumerate(raw, 1))}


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
