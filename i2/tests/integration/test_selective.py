"""Independent checks on a refused suffix and the forward meter verifier."""
from collections import Counter
from dataclasses import replace
from unittest import TestCase

from i1.common import digest, encode
from i2 import integration as api
from i2.analysis.adapter import Projection
from i2.capture.integrate import Capture, Native
from i2.capture.prefixes import Prefixes
from i2.replay import Inputs
from i2.tests.capture.test_capture import DOWN, meter
from i2.tests.integration.test_join import (FRAMES, PHASE, ROLES, ROWS,
                                         fixtures, load, pin_endpoints)


def truncate(source, cut):
    # Re-sequence nothing. The loss starts at the first discarded ordinal
    # and retains attempted counts for the entire discarded native suffix.
    rows, tail = source.rows[:cut], source.rows[cut:]
    first, at, _, _ = tail[0]
    seal = dict(source.seal, lost=len(tail), last=cut, status="failed",
                first_loss=[first,at,"v1","queue"], earliest_loss_us=min(r[1] for r in tail),
                persisted=dict(Counter(r[2] for r in rows)))
    return Native(rows,seal,digest(encode([seal,digest(encode(seal))])))


class Selective(TestCase):
    def test_prefixes(self):
        for opts in ({}, {"false_zero": True}, {"before": True}):
            m, jobs = meter(**opts)
            inv = m.inventory(DOWN, jobs)
            cursor = Prefixes(inv)
            for r in m.readings:
                def check(source):
                    try:
                        return r.verify(source)
                    except ValueError as error:
                        return str(error)
                self.assertEqual(check(inv),check(cursor))
            with self.assertRaisesRegex(ValueError, "prefix sequence"):
                cursor.advance(m.readings[0])

    def test_broken_inventory(self):
        from tempfile import TemporaryDirectory
        from pathlib import Path

        with TemporaryDirectory() as root:
            fixtures(Path(root), reentry=True)
            clean = load(Path(root),"LargestObject")
        source = clean.sources["v1"]
        # A real release has not survived. With no declared recorder loss,
        # the strict normalizer must reject this exact prefix.
        cut = max(j for j,(_,_,k,x) in enumerate(source.rows)
                  if k=="sub_task" and x["action"]=="free")
        sources = dict(clean.sources,v1=truncate(source,cut))
        with self.assertRaises((KeyError, ValueError)):
            Capture(clean.attempt,clean.time,dict(sources,v1=replace(source,rows=source.rows[:cut])))
        broken = Capture(clean.attempt,clean.time,sources)
        self.assertEqual(set(broken.unjoined), {"v1"})
        self.assertNotIn(("v1",2),broken.lifecycle)
        self.assertEqual(len(broken.lifecycle),7)
        schedule = api.schedule(clean.attempt, clean.time, ROWS, PHASE)
        truth = dict.fromkeys(range(3),(7,14,7,14,7,14)+(7,)*414)
        inputs = Inputs(clean.attempt,clean.time,ROLES+("schedule",),FRAMES,truth,"LargestObject")
        pins = pin_endpoints(clean,schedule)

        def run(cap):
            return api.derive(cap,inputs,schedule,Projection.capture(inputs).sha256,
                PHASE,endpoints=pins,meters=dict.fromkeys(cap.links),sections=dict(sockets={},host=[]),
                certified_seconds=())

        normal,_,original = run(clean)
        replay,table,remaining = run(broken)
        self.assertEqual(set(original)-set(remaining), {(2,"relay_to_viewer")})
        self.assertEqual(len(remaining),6)
        self.assertEqual(set(replay.trace.seals), set(normal.trace.seals)-{"v1"})
        self.assertEqual(len(table["score"]["objects"]),13860)
        checks = Counter(x.witness for x in replay.checks)
        self.assertEqual((checks["control_delay"],checks["recorder_loss"],checks["unjoined_inventory"]),
                         (24,1,1))
        self.assertTrue(broken.losses[0].gap.scope.shared)
        self.assertFalse(replay.wire.complete)  # shared gap withholds the whole control history
        self.assertEqual(len(replay.proofs),len(normal.proofs))
        failed = 0
        for before,after in zip(normal.proofs,replay.proofs,strict=True):
            self.assertEqual((before.key,before.horizon),(after.key,after.horizon))
            if after.key.viewer==1 and after.key.media!="report":
                failed += 1
                self.assertEqual(after.presence,"unknown")
            else:
                self.assertEqual((before.presence,before.receipt,before.validation),
                                 (after.presence,after.receipt,after.validation))
        self.assertEqual(failed,3*(420*8+1260))

    def test_failed_pair(self):
        from tempfile import TemporaryDirectory
        from pathlib import Path

        with TemporaryDirectory() as root:
            fixtures(Path(root))
            clean = load(Path(root),"Full")
        source = clean.sources["v1"]
        cut = next(i for i,row in enumerate(source.rows) if row[2]=="sub_readback")
        broken = Capture(clean.attempt,clean.time,dict(clean.sources,v1=truncate(source,cut)))
        self.assertTrue(broken.incomplete)
        schedule = api.schedule(clean.attempt,clean.time,ROWS,PHASE)
        truth = dict.fromkeys(range(3),(7,)*420)
        inputs = Inputs(clean.attempt,clean.time,ROLES+("schedule",),FRAMES,truth)
        pins = pin_endpoints(clean,schedule)
        def run(cap):
            return api.derive(cap,inputs,schedule,Projection.capture(inputs).sha256,
                    PHASE,endpoints=pins,meters=dict.fromkeys(cap.links),
                    sections=dict(sockets={},host=[]),certified_seconds=())
        replay,table,rx = run(broken)
        self.assertIsNone(table)
        self.assertEqual(len(rx),5,getattr(replay,"unjoined",None))
        self.assertNotIn("v1",replay.trace.seals)
        normal,_,_ = run(clean)
        self.assertEqual(len(normal.proofs),len(replay.proofs))
        for before,after in zip(normal.proofs,replay.proofs,strict=True):
            self.assertEqual((before.key,before.horizon),(after.key,after.horizon))
            if after.key.viewer==1:
                self.assertEqual(after.presence,"unknown")
            else:
                self.assertEqual(after.presence,before.presence,after.key)
                if before.receipt:
                    self.assertEqual(before.receipt.complete_us,after.receipt.complete_us)
                    self.assertIn(after.validation,replay.native_ref)
        self.assertEqual(sum(p.presence=="unknown" for p in replay.proofs),3*(420*9+1260))
