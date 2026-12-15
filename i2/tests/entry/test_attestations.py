"""Small offline witnesses for retained inputs, final observations and carrier conservation."""
from collections import defaultdict
from pathlib import Path
import shutil
from types import SimpleNamespace as NS
import unittest
from unittest.mock import patch

from i1.common import digest, encode
from i2 import plan, schema as c
from i2.entry import records, retention, review, witnesses
from i2.tests.entry import support as s


class Attestations(unittest.TestCase):
    def setUp(self):
        parent = s.root()
        self.addCleanup(shutil.rmtree, parent)
        self.path = parent/s.RUN
        self.path.mkdir()
        self.att = c.Attempt(s.LIFE, 1, s.RUN, "cd"*32)
        self.header = c.Header.for_attempt(self.att, records.ROLE)

    def test_retention(self):
        paths = {"relay/seal": "seal", "shared/001.i1": "journal", "archive/doc": "private_archive",
                 "archive.json": "private_archive", "w8.entry.rows": "export", "launcher/seq": "launcher",
                 "guard.samples": "guard", "proxy.inventory": "proxy", "x": "other"}
        for name, category in paths.items():
            self.assertEqual(retention.category(Path(name)), category)
        file = self.path/"x"
        file.write_bytes(b"retained")
        charge = max(8, file.stat().st_blocks*512)
        caps = NS(setup=charge, suite=charge+4096, media=charge+8192)
        try:
            self.assertEqual(retention.check(self.path, caps=caps), charge)
            self.assertEqual(retention.check(self.path, caps=caps, suite=True, reserve=[("x", 4096)]), charge+4096)
            (self.path/"release.staged").touch()
            self.assertEqual(retention.check(self.path, caps=caps, reserve=[("x", 4097)]), charge+8192)
        except (OSError, ValueError) as exc:
            self.fail("allocation at the inclusive cap was refused: "+str(exc))
        with self.assertRaises(ValueError):
            retention.check(self.path, caps=caps, reserve=[("x", 8193)])
        with self.assertRaises(ValueError):
            retention.check(self.path, reserve=[("guard.samples", retention.LIMITS["guard"]+1)])

    def test_observations(self):
        rows = []
        def append(row):
            rows.append(c.Event(self.header, len(rows)+1, 100, "W8", row))
            return rows[-1]
        def attest(name, inputs):
            append(c.Entry("observe", name, 0, records.stamp(name, s.RUN, inputs),
                           tuple(c.Ref(records.ROLE, e.seq) for e in inputs)))
        sample = append(c.Sample("safety", 100, None, True, "cd"*32, None))
        attest("safety", [sample])
        for name, required in records.OBSERVATIONS.items():
            if name == "link":
                continue
            files = [role+".seal" for role in ("relay", "shared", "v0", "v1", "v2")] + list(required)
            attest(name, [append(c.Entry("observe", f, 0, "ab"*32, ())) for f in files])
        journal = records.seal(self.header, rows)
        try:
            records.persist(self.path, records.ROLE, journal)
            read = records.read(self.att, self.path, journal.seal_sha256)
            verified = review.observations(read, False)
        except (OSError, ValueError, KeyError, AttributeError) as exc:
            self.fail("complete independent seals and samples rejected: "+str(exc))
        self.assertEqual(set(verified), {"safety", *records.OBSERVATIONS} - {"link"})
        self.assertEqual(verified["safety"], {c.Ref(records.ROLE, 2)})
        with self.assertRaises(ValueError):
            review.observations(read, True)

    def test_sources(self):
        ctx = plan.Context(s.LIFE, s.RUN, 100000000, self.path)
        prepare = s.synthetic(series_root=self.path.parent)
        data = prepare(ctx, 1)
        archive = self.path/"archive"
        archive.mkdir()
        for name, blob in data.documents.items():
            (archive/name).write_bytes(blob)
        header = c.Header.for_attempt(data.attempt, records.ROLE)
        journal = records.seal(header, [])
        records.persist(self.path, records.ROLE, journal)
        args = self.path, s.LIFE, 1, s.RUN
        try:
            sources, endpoints = review.sources(*args, journal.seal_sha256, prepare)
        except (ValueError, OSError, KeyError) as exc:
            self.fail("bound archive rejected: "+str(exc))
        self.assertEqual(sources, review.Sources(data.attempt, self.path, journal.seal_sha256))
        self.assertIsNone(endpoints)
        with self.assertRaises(ValueError):
            review.sources(*args, "ff"*32, prepare)

    def test_host(self):
        samples, rows = [], []
        for n, at in enumerate((100, 200), 1):
            doc = dict(actual_us=at, available_B=100, free_B=110, output_B=3, processes={"relay": dict(rss_B=4)})
            sample = c.Sample("safety", at, None, True, digest(encode(doc)), None)
            samples.append(encode([sample.as_dict(), doc]))
            rows.append(c.Event(self.header, n, at, "W8", sample))
        (self.path/"guard.samples").write_bytes(b"".join(samples))
        cap = NS(sources={"relay": NS(seal=dict(through=100))}, rows={"relay": []}, native_ref={},
                 put=lambda *a, **kw: c.Ref("relay", 1))
        try:
            account = witnesses.host(cap, self.path, NS(rows=rows))
        except ValueError as exc:
            self.fail("valid safety sample was lost: "+str(exc))
        self.assertEqual(len(account.readings), 4)
        self.assertEqual(cap.native_ref, {c.Ref("relay", 1): c.Ref(records.ROLE, 1)})

    def test_barriers(self):
        key = c.OpportunityKey(s.LIFE.stable_id, 0, "tick", 0)
        def event(name, seq, at, role="relay"):
            return NS(header=NS(role=role), record=c.Barrier(key, name), seq=seq, at_us=at)
        rows = dict(relay=[event("visible", 1, 10), event("partial", 2, 11),
                           event("open_before_prefix", 3, 10), event("cancel_v1", 4, 11)],
                    shared=[event("release_chunk", 1, 11, "shared")])
        cap = NS(rows=rows, time=NS(drain_us=11))
        try:
            refs = witnesses.barriers(cap)
        except ValueError as exc:
            self.fail("ordered barrier evidence rejected: "+str(exc))
        self.assertEqual(len(refs), 5)
        rows["relay"][1].at_us = 9
        with self.assertRaises(ValueError):
            witnesses.barriers(cap)
        rows["relay"][1].at_us = 11
        rows["relay"][3].seq = 2
        with self.assertRaises(ValueError):
            witnesses.barriers(cap)

    def test_sockets(self):
        ctx = plan.Context(s.LIFE, s.RUN, 1000, self.path)
        ports = plan.topology(s.LIFE)
        sources, links = {}, {}
        for role, port in ports.items():
            counts = []
            for n, other in enumerate(("shared", "v0", "v1", "v2")):
                if role not in ("relay", other):
                    continue
                peer = ports[other if role == "relay" else "relay"]
                counts.append((n+1, 1, "socket_counts", dict(port=peer, phase="final")))
                links[role, n] = [(1, 0, "connection", dict(peer=peer, remote=f"127.0.0.1:{peer}"))]
            sources[role] = NS(rows=counts)
        def inventory(src, timeline, local, remote):
            return {(local, peer): ({}, dict(sent=(30, 3), read=(20, 2), unread=(10, 1)), None) for peer in remote}
        try:
            with patch.object(witnesses.integration, "socket_inventory", inventory):
                totals, peers, refs = witnesses.sockets(ctx, NS(links=links, sources=sources))
        except (KeyError, ValueError) as exc:
            self.fail("balanced direct sockets rejected: "+str(exc))
        self.assertEqual(len(totals), 8)
        self.assertEqual(totals.keys(), refs.keys())
        self.assertEqual(peers["v0", 1], ports["relay"])
        self.assertEqual(refs[ports["relay"], ports["v0"]], c.Ref("relay", 2))

    def test_meters(self):
        data = [("i2_monitor_start", dict(established=1)), ("receiver_inventory", dict(aliases=0, clock="CLOCK_MONOTONIC")),
                ("io_stopped", {}), ("connection_end", dict(closed=True, terminal=4)),
                ("socket_counts", dict(phase="final", port=47805))]
        rows = [(i, i, k, v) for i, (k, v) in enumerate(data, 1)]
        key = ("relay", 1)
        samples = []
        def put(role, seq, at, sample, producer):
            samples.append((seq, at, sample, producer))
            return c.Ref(role, len(samples))
        cap = NS(rows={}, links={key: rows}, lifecycle={key: True}, sources={"relay": NS(rows=rows)},
                 cert=defaultdict(set), put=put, issues=[])
        event = NS(record=c.Sample("resource", 6, 1, True, "ab"*32, None),
                   at_us=6, header=NS(role="link.media"), seq=1)
        link = NS(journal=NS(rows=[event]), trace=NS(pending=[]))
        try:
            result = witnesses.meters(cap, {key: 47805}, link, True)
        except (ValueError, KeyError) as exc:
            self.fail("complete closure witnesses refused: "+str(exc))
        self.assertEqual([row[0] for row in samples], [4, 5, 3, 3, 2])
        self.assertEqual(cap.cert["normal_close"], {c.Ref("relay", 1)})
        self.assertTrue(result[key]["proxied"])
        self.assertTrue("proxy_drain" in result[key]["witnesses"])
        self.assertEqual(cap.cert["proxy_drain"], {c.Ref("link.media", 1)})
        self.assertEqual(result[key]["witnesses"]["proxy_drain"], c.Ref("link.media", 1))
        self.assertEqual(cap.witness_times[c.Ref("link.media", 1)], 6)
        self.assertFalse(any(result[key]["balances"].values()))
        self.assertEqual(result[key]["infrastructure"], (3,))
        rows.append((6, 6, "io_start", {}))
        rows.append((7, 7, "sub_task", {"action":"birth"}))
        rows.append((8, 8, "lease", {"add":True}))
        cap.cert.clear()
        pending = witnesses.meters(cap, {key: 47805}, link, True)
        self.assertEqual(pending[key]["balances"]["live_permits"], 1)
        self.assertEqual(pending[key]["balances"]["live_leases"], 1)
        self.assertFalse(cap.cert["normal_close"])
