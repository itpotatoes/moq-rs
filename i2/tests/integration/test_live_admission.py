"""A native writer interval and a dispatch row can have the same ordinal."""
from dataclasses import replace
from unittest import TestCase
from i2 import integration, schema as c
from i2.capture.integrate import Capture
from i2.tests.replay.scenarios import gate
from i2.tests.replay.support import T, HASH


class Admission(TestCase):
    def collision(self, lag, *, bad=None):
        trace, work, key = gate("control")
        event, = work.admissions[key]
        binding = event.record.work.binding
        ready = work.ingress[key].record.order
        at = ready.at_us + lag
        fields = event.record.as_dict()
        fields.pop("kind", None)
        fields.update(dispatch_seq=event.seq, ready=ready.as_dict(),
                      install={"role": "persistent", "seq": binding.request+1})
        fields["order"]["at_us"] = at
        cap = object.__new__(Capture)
        cap.attempt, cap.native_ref = trace.attempt, {}
        cap.headers = {"relay": c.Header.for_attempt(trace.attempt, "relay")}
        cap.rows = {"relay": [None]*event.seq}
        cap.bindings = {(1, binding.alias): binding}
        cap.dispatch = [("relay", 33474, at, "Admission", fields)]
        cap.decisions()
        integration.sample(cap, "relay", c.Ref("relay", event.seq), T, T, 2,
                           "writer", [("down1", "flight", "B", 1, True)], True)
        admission, lock, meter = cap.rows["relay"][-3:]
        if bad == "transition":
            work.joined[1, 0] = replace(work.joined[0, 0], at_us=at-1, record=replace(
                work.joined[0, 0].record, order=c.Order(at-1, 7, "relay")))
        elif bad:
            lock = replace(lock, record=replace(lock.record, **{bad: dict(
                inventory_sha256=HASH, scheduled_us=T, connection=2, valid=False)[bad]}))
        trace.by_type[c.Sample] = [lock, meter]
        work.admissions[key] = [admission]
        work._earliest()
        return lock.record, meter.record, [x for x in trace.checks if x.witness == "delayed_admission"]

    def test_dispatch_domain(self):
        lock, meter, checks = self.collision(0)
        self.assertFalse(checks)
        self.assertEqual(meter.evidence.role, "relay")
        self.assertEqual(lock.evidence.seq, meter.evidence.seq)
        self.assertNotEqual(lock.evidence, meter.evidence)

    def test_locked_admission(self):
        for lag in (9, 10, 63):
            with self.subTest(lag=lag):
                self.assertFalse(self.collision(lag)[2])
        for bad in ("inventory_sha256", "scheduled_us", "connection", "valid", "transition"):
            with self.subTest(bad=bad):
                self.assertTrue(self.collision(9, bad=bad)[2])
