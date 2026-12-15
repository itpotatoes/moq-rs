"""release.rs w8_b05_capture_facts, Memory port Ample FULL."""
from pathlib import Path
import shutil
import unittest

from i1.common import decode, digest, encode
from i2 import integration, order, plan, schema as c
from i2.entry import timeline
from i2.link import capture, media, suite
from i2.tests.entry import support as s
from i2.tests.entry.test_wire import proxy_examples


def examples(root):
    sample = proxy_examples()
    result = {k: sample[k] for k in ("proxy.arm", "settings", "withheld.facts", "proxy.closed")}
    ready = decode(sample["proxy.ready"])
    result["proxy.ready"] = encode(ready)
    who = dict(run=ready["run"], role="proxy")
    for name, reason in (("proxy.fault", "I2_LOSS_FD"), ("process.fault", "I2_PROXY_PROCESS")):
        result[name] = encode(dict(**who, version="mv.i2.proxy.fault.1", at=2017000000, reason=reason))
    facts = sample["base"]
    for status, counts, size, stop, discarded, sends, name in (
        ("done", [152, 1972], 180766, 2037010001, [0]*4, 51, "proxy.facts"),
        ("revoked", [5, 252], 22035, 2020020000, [3, 300, 0, 0], 0, "revoked.facts")
    ):
        result[name] = encode(dict(facts, status=status, attempted=counts, persisted=counts, rows=sum(counts),
                                   bytes=size, stop=stop, through=stop, discarded=discarded, finish=[7, 0, stop],
                                   granted_sends_after_t0=sends))
    result["proxy.end"] = encode(dict(**who, at=2037010001, generated=51, released=True))
    udp = c.Attempt(c.Slot(c.Fixture.UDP, None, c.Profile.AMPLE, None, None), 1, "12345678abcdef00", "d"*64)
    grant = suite.Grant(Path("/"), udp, "a"*64, "b"*64, None, 20000000)
    event = c.Suite(c.Profile.AMPLE, 1, None, "handoff", "a"*64, "1"*64)
    service = next(x for x in c.SERVICES if x.profile == c.Profile.AMPLE)
    result["handoff.json"] = encode(dict(version="mv.i2.handoff.2", binding=grant.binding(), outcome="1"*64,
                                         review="e"*64, event=event.as_dict(), service=service.as_dict()))
    raw = []
    t = facts["start"]

    def poll(to):
        nonlocal t
        raw.append(dict(poll=[t, t, to, t, to-t, to, "timer"]))
        t = to

    while t < ready["t0"]-10000:
        poll(t+10000)
    units, rate, cost = 4096*8000000, 78290712, 100*8000000
    arrivals = []
    for i in range(1, 51):
        before = max(0, i-41)*100
        raw.append(dict(input=[t, t, 0, i, 100, before, before+100, t, False]))
        if i <= 40:
            units -= cost
            raw.append(dict(debit=[t, i, 100, 0, units, t, rate]))
            arrivals.append(t+10000)
    for i in range(41, 51):
        delay = (cost-units+rate-1)//rate
        poll(t+delay)
        units += rate*delay-cost
        raw.append(dict(debit=[t, i, (51-i)*100, (50-i)*100, units, t, rate]))
        arrivals.append(t+10000)
    for packet, due in enumerate(arrivals, 1):
        if due != t:
            poll(due)
        raw.append(dict(send=[t, t, 0, packet, 100, t]))
        if packet == 41:
            raw.append(dict(input=[t, t, 1, 51, 100, 0, 0, t, False]))
            reverse = t+10000
    poll(reverse)
    raw.append(dict(send=[t, t, 1, 51, 100, t]))
    while t < 2037010001:
        poll(t+10000)
    raw.append(dict(done=[t, t]))
    result["proxy.0000"] = b"".join(encode([i, x]) for i, x in enumerate(raw, 1))
    return result


class Timers(unittest.TestCase):
    def test_capture(self):
        tmp = s.root()
        self.addCleanup(shutil.rmtree, tmp)
        files = examples(tmp)
        slot = next(x for x in order.MEDIA_READINESS if x.profile == c.Profile.AMPLE and x.arm == c.Arm.FULL)
        attempt = c.Attempt(slot, 1, "00000000000000b2", "cd"*32)
        path = tmp/attempt.run
        (path/"proxy").mkdir(parents=True)
        for name in ("proxy.arm", "proxy.facts", "proxy.end", "settings", "proxy.0000"):
            parent = path/"proxy" if name in ("settings", "proxy.0000") else path
            (parent/name).write_bytes(files[name])
        d = timeline.deadlines(slot, 2000000000)
        ctx = plan.Context(slot, attempt.run, d.B, path)
        pin, end = "a"*64, decode(files["proxy.end"])
        try:
            for _ in range(2):
                sha = capture.assemble(path, attempt, d, "0011223344556677", d.join, 0, end, pin)
                self.assertEqual(sha, digest((path/"proxy.inventory").read_bytes()))
        except (ValueError, OSError) as exc:
            self.fail("complete reaped proxy capture was refused: "+str(exc))
        handoff = files["handoff.json"]
        legs, zero = {}, (0, 0)
        for src, dst in media.peers(False):
            pair = (50, 5000) if (src, dst) in ((47800, 47805), (47805, 47802)) else (1, 100)
            legs[src, dst] = media.Leg(pair, zero, zero, pair, zero, zero, d.B, d.join, True,
                                        0, True, c.Ref("relay", 1))
        verified = integration.link(path/"proxy", attempt, "media", pin, decode((path/"proxy.inventory").read_bytes()),
            timeline=ctx.timeline, handoff=decode(handoff), approved_sha256=digest(handoff), legs=legs)
        self.assertEqual((verified.trace.counts, verified.trace.faults, verified.trace.pending), ([152, 1972], [], []))
