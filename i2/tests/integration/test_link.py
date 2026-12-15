"""All inputs are from the Rust virtual proxy and synthetic carrier counters."""
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

from i1.common import digest, encode
from i2 import integration as api, schema as c
from i2.capture.storage import Caps, Remaining
from i2.link.media import peers
from i2.link.protocol import STAGES
from i2.link.verify import inventory
from i2.tests.link import fixtures as f


class Bridge(TestCase):
    def test_caps(self):
        self.assertEqual((Caps(), Remaining().bound(Caps())), (Caps(320<<20, 1536<<20, 512<<20, 256<<20), 374064807936))
        self.assertRaises(ValueError, Caps, setup=335544321)
        for over in (dict(media=1610612737), dict(suite=536870913), dict(common=268435457)): self.assertRaises(ValueError, Caps, **over)

    def test_carrier(self):
        sockets, cuts = self.carriers()
        legs = api.carrier_legs(sockets, cuts, False)
        self.assertEqual(legs[47800, 47805].sent, (3, 3600))
        cuts[47800, 47805]["armed"] += 1
        with self.assertRaisesRegex(ValueError, "carrier cuts"):
            api.carrier_legs(sockets, cuts, False)

    @staticmethod
    def carriers():
        sockets, cuts = {}, {}
        for pair in peers(False):
            n = 3 if pair in ((47800, 47805), (47805, 47802)) else 1
            r = 3 if pair[::-1] in ((47800, 47805), (47805, 47802)) else 1
            start, end = f.T-2000, f.T+18_000_000
            sockets[pair] = dict(at=start), dict(at=end, truncated=0, sent=(1200*n, n), read=(1200*r, r),
                                                unread=(0, 0)), {}
            cuts[pair] = dict(armed=start, cutoff=end, pre_arm=(0, 0), post_cut=(0, 0), losses=(0, 0),
                              eagain=True, sealed=True, witness=c.Ref("meter", 2))
        return sockets, cuts

    def test_virtual_proxy(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            f.generate(root)
            a = f.attempt()
            for stage in STAGES:
                d = root/stage
                d.mkdir()
                f.capture(root, d, a, stage)
                result = api.link(d, a, stage, f.PIN, inventory(d))
                self.assertTrue(result.journal.seal.verify(result.journal.rows))
                self.assertEqual(result.journal.seal.header.role, "link."+stage)
                self.assertTrue(result.summary["checks"])
                self.assertFalse(result.trace.pending or result.trace.faults)
            d = root/"media"
            d.mkdir()
            a = f.attempt(media=True)
            f.capture(root, d, a, "media")
            g = f.grant(root)
            handoff = dict(version="mv.i2.handoff.2", binding=g.binding(), outcome="b"*64, review="e"*64,
                           service=next(s.as_dict() for s in c.SERVICES if s.profile == f.STEP),
                           event=g.event(None, "handoff", "b"*64))
            time = c.Timeline(a.slot.fixture, f.T-20_000_000, f.T, f.T+14_700_000, f.T+17_000_000)
            result = api.link(d, a, "media", f.PIN, inventory(d), timeline=time, handoff=handoff,
                              approved_sha256=digest(encode(handoff)), legs=api.carrier_legs(*self.carriers(), False))
            self.assertEqual(result.trace.totals[0]["service_B"], 3600)
            self.assertEqual(len(result.summary["rates"]), 346)
            self.assertTrue(result.journal.seal.verify(result.journal.rows))
            self.assertTrue(any(isinstance(e.record, c.Timer) and e.record.poll for e in result.journal.rows))
            self.assertTrue(all(e.producer == "W6" for e in result.journal.rows))
            from i2.replay import Trace
            from i2.replay.link import media_link
            def checks(journal):
                trace = Trace(a, time, ("link.media",), {"link.media": journal})
                media_link(trace)
                return [(x.witness, x.status) for x in trace.checks]
            self.assertEqual(checks(result.journal), [])
            sockets, cuts = self.carriers()
            sockets[47803, 47800][1].update(read=(0, 0), unread=(1200, 1))
            changed = api.link(d, a, "media", f.PIN, inventory(d), timeline=time, handoff=handoff,
                               approved_sha256=digest(encode(handoff)), legs=api.carrier_legs(sockets, cuts, False))
            self.assertEqual(checks(changed.journal), [("media_pending", "unknown")])
            self.assertNotEqual(result.journal.seal, changed.journal.seal)
