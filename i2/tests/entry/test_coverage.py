"""RECORD 9, including the real last stamps in w8_d2_real_stamps."""
import unittest

from i2 import order, plan, schema as c
from i2.entry import coverage, timeline
from i2.tests.entry import support as s


def rows(slot, role, d, seconds=None):
    n = plan.setup(slot).pictures if seconds is None else seconds*30
    expected = coverage.schedule(role, slot)
    generations, sizes = [], {}
    for media in expected:
        rate = 90 if media == "tick" else 30
        sizes[media] = n*rate//30
        for i in range(sizes[media]):
            at = d.t0+i*1000000//rate
            key = dict(index=i, media=media, slot_id=slot.stable_id,
                       viewer=int(role[1]) if role.startswith("v") else None, tier=None)
            generations.append((at, dict(generated_us=at, reason="generated",
                                         schedule=dict(key=key, t0_us=d.t0))))
    for j, (at, x) in enumerate(sorted(generations, key=lambda x: x[0]), 1):
        yield j, at, "Generation", dict(dispatch_seq=j, **x)
    j = len(generations)+1
    yield j, d.close, "ScheduleClose", dict(version="mv.i2.schedule.1", dispatch_seq=j, reason="returned",
        slot_id=slot.stable_id, indices=sizes, horizon_us=d.t0+d.duration, t0_us=d.t0)


class Coverage(unittest.TestCase):
    def test_full(self):
        for slot in (*order.MEDIA_READINESS, order.comparison()[0].slot):
            att = c.Attempt(slot, 1, s.RUN, "cd"*32)
            d = timeline.deadlines(slot, 1000)
            recs = []
            for role in set(plan.topology(slot))-{"proxy"}:
                end = dict(at=d.close, **s.generated(role, plan.setup(slot).pictures, d.t0))
                raw = list(rows(slot, role, d))
                args = att, role, d, "aa"*32, end
                recs.append(coverage.record(*args, raw, (), True))
                self.assertEqual(coverage.record(*args, raw, (), False)["kind"], "unknown")
                self.assertEqual(coverage.record(*args, raw[:-1], (), True)["kind"], "unknown")
                if end["generated"]:
                    with self.assertRaises(ValueError):
                        coverage.record(*args, raw[1:], (), True)
                    with self.assertRaises(ValueError):
                        coverage.record(*args, [raw[0], *raw], (), True)
            self.assertEqual(coverage.combine(att, d, recs).elapsed_us, d.duration)

    def test_interrupted(self):
        slot = order.comparison()[0].slot
        d = timeline.deadlines(slot, 1000)
        att = c.Attempt(slot, 1, s.RUN, "cd"*32)
        for seconds in (0, 5):
            cut = d.t0+seconds*1000000
            raw = list(rows(slot, "shared", d, seconds))[:-1]
            end = dict(at=d.close, generated=len(raw))
            if raw:
                end["through_us"] = raw[-1][1]
            pair = dict(connection=0, session=1, peer=47801)
            raw.append((len(raw)+1, cut, "i2_accept_stop", dict(**pair, actual=cut, cause="closed",
                                                               closed_observed=True)))
            args = att, "shared", d, "aa"*32, end
            self.assertEqual(coverage.record(*args, raw, (0,), True)["kind"], "unknown")
            raw.append((len(raw)+1, cut+1, "connection_end", dict(**pair, closed=True)))
            rec = coverage.record(*args, raw, (0,), True)
            self.assertEqual((rec["kind"], rec["covered_until_us"]), ("terminal", cut))
            raw.append((len(raw)+1, cut+1, "raw_accept", pair))
            self.assertEqual(coverage.record(*args, raw, (0,), True)["kind"], "unknown")
