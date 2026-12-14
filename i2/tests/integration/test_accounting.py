"""Verified W7 joins and quota handling with synthetic inputs only."""
from types import SimpleNamespace
from unittest import TestCase

from i1.common import decode, digest, encode
from i2 import integration as api, schema as c
from i2.capture import storage, telemetry
from i2.capture.integrate import Capture
from i2.tests.analysis.test_pairs import fixture, M
from i2.tests.capture.test_capture import H
from i2.validity import scope, EntryFacts


class Accounting(TestCase):
    def test_first(self):
        r = fixture()[1, "B", c.Arm.L1]
        viewers = {v: {"O": dict(groups=dict(middle=dict(pictures=dict(sync_rate=x))))}
                   for v, x in enumerate(r.levels)}
        report = dict(attempt=r.attempt, timeline=r.timeline, diagnostic=dict(subscription=None, checks=(), exercises={}),
                      score=dict(viewers=viewers), signature=r.signature, balance={})
        facts = EntryFacts("yes")
        run, _ = api.first_metric(report, M, [(r.attempt, facts)], facts, {}, ("valid",)*3)
        self.assertEqual((run.first_run, run.levels), (r.attempt.run, r.levels))
        self.assertEqual(len(run.dispositions), 3)
        from i2.validity import Audit
        audit = Audit()
        audit.check("shared", None, "clock")
        report["diagnostic"]["checks"] = tuple(audit.checks)
        withheld, _ = api.first_metric(report, M, [(r.attempt, facts)], facts, {}, ("valid",)*3)
        self.assertEqual([v.disposition.verdict for v in withheld.dispositions], ["UNKNOWN"]*3)
        with self.assertRaisesRegex(ValueError, "entry history"):
            api.first_metric(report, M, [(r.attempt, facts)], EntryFacts("unknown"), {}, ("valid",)*3)
        waiting = EntryFacts("no", withheld=True, zero_production=True, ordinary_cause=True, reaped=True)
        with self.assertRaisesRegex(ValueError, "unentered slot"):
            api.first_metric(report, M, [(r.attempt, waiting)], facts, {}, ("valid",)*3)

    def test_panel(self):
        runs = fixture()
        ledger = storage.Storage()
        ledger.quota(storage.Remaining(), 10**13, 5*storage.GIB, 0)
        ledger.append("input", "raw", b"input")
        raw = ledger.raw_inventory()
        chunks = []

        def write(row, offset, data):
            self.assertEqual(offset, 0)
            chunks.append(data)
            return len(data)

        result = api.panel(runs.values(), M, "minimum", {}, scope(), digest(encode(raw)),
                           "f"*64, ledger, "pairs", write)
        self.assertEqual(len(chunks), 1)
        prefix = encode(dict(raw=raw))
        self.assertTrue(chunks[0].startswith(prefix))
        output = chunks[0][len(prefix):]
        self.assertEqual((result.report, result.result_sha256), ("pair", digest(output)))
        table = decode(output)["table"]
        self.assertEqual((len(table["pairs"]), len(table["interactions"])), (174, 72))
        with self.assertRaisesRegex(ValueError, "immutable"):
            ledger.append("input", "raw", b"x")

    def test_cost(self):
        cap = Capture.__new__(Capture)
        cap.rows, cap.headers = {"relay": []}, {"relay": H}
        cap.meters, cap.native_ref = {}, {}
        values = {key: [0]*6 for key in telemetry.COUNTERS}
        values.update(sent=[2400, 2, 0, 0, 0, 0], port=47805, t0=200000, bin=3)
        cap.sources = dict(relay=SimpleNamespace(rows=[(1, 600000, "i2_socket_bin", values)]))
        host = [(c.Ref("relay", 2), 600001, [("host", "rss", "B", 3100, True)], True)]
        samples = api.native_costs(cap, sockets={("relay", 1): 47805}, host=host)
        self.assertEqual([(r.path, r.unit, r.value) for r in samples if r.name == "sent"],
                         [("down0", "B", 2400), ("down0", "datagrams", 2)])
        self.assertEqual(samples[-1].value, 3100)
        self.assertEqual({r.path for r in samples if r.name in ("read", "unread")}, {"reverse0"})
        trace = SimpleNamespace(time=SimpleNamespace(t0_us=200000), seals={"relay": True},
                by_ref={c.Ref("relay", e.seq): e for e in cap.rows["relay"]})
        ledger = SimpleNamespace(replay=SimpleNamespace(trace=trace))
        series = api.cost.native(ledger, api.cost.Accounting(readings=samples,
                 complete_series=frozenset({("down0", "sent", "B")})))
        row, = [x for x in series if x["name"] == "sent" and x["unit"] == "B"]
        self.assertEqual(row["bins"], [dict(bin=3, observed=2400)])
        self.assertEqual(api.cost.native_window(row, 500000, 600000)["value"], 2400)
        self.assertFalse(api.cost.native_window(row, 500001, 600000)["complete"])
        self.assertEqual(cap.rows["relay"][0].record.scheduled_us, 500000)
        for event in cap.rows["relay"]:
            group = [r for r in samples if r.source == c.Ref("relay", event.seq)]
            self.assertEqual(event.record.inventory_sha256, api.cost.sample_digest(group))
            self.assertTrue(all(r.at_us == event.at_us for r in group))
