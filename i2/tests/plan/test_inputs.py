import fcntl
import os
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import MagicMock, call, patch

from i1.common import decode, digest, encode
from i1 import plan as inherited
from i2 import order, pins, plan, schema as c


def context(slot):
    run = "0123456789abcde0"
    return plan.Context(slot, run, 1000, Path("/offline")/run)


class Order(unittest.TestCase):
    def test_namespace(self):
        self.assertEqual(order.Z, int.from_bytes(b"MV/I2/20261214/task_222c30f8eb77/v1", "big")*10000)
        self.assertEqual(order.READY, order.Z+9000)
        data = order.registry()
        used = {inherited.ROOT, *inherited.SEEDS.values()}
        for key, group in data["groups"].items():
            value = order.Z + (9000 if key == "concurrent" else 100*int(key)+1)
            self.assertEqual(group["root_decimal"], str(value))
            self.assertEqual(group["seeds"], {str(s): str(1000*value+s) for s in (0,1,2,160,170,171,180)})
            values = {value, *map(int, group["seeds"].values())}
            self.assertTrue(used.isdisjoint(values))
            used.update(values)
        for collision in (order.READY, str(1000*order.root(1)+170)):
            with self.assertRaises(ValueError):
                order.registry([collision])
        with patch.object(order, "READY", inherited.ROOT):
            with self.assertRaises(ValueError):
                order.registry()

    def test_phases(self):
        self.assertEqual(order.phases(), (9, 11, 14, 6, 4, 1))
        cadence = order.cadence()
        for span, count, last in ((1, 417, 1), (6, 70, 3), (30, 14, 27)):
            rows = cadence[str(span)]
            self.assertEqual(rows["lengths"], [span]*(count-1)+[last])
            self.assertEqual(rows["refresh"], list(range(3, 420, span)))
            for p, cycle in zip(order.phases(), rows["rows"], strict=True):
                self.assertEqual(cycle, [(p+i) % 15 for i in range(3, 420, span)])

    def test_order(self):
        slots = order.comparison()
        self.assertEqual([a.ordinal for a in slots], list(range(1, 157)))
        self.assertEqual(len({a.slot.stable_id for a in slots}), 156)
        self.assertEqual(len({a.reference_id for a in slots}), 18)
        for b, letters in enumerate(("ABC", "BCA", "CAB", "ACB", "BAC", "CBA"), 1):
            chunk = slots[26*(b-1):26*b]
            self.assertEqual("".join(a.cell for a in chunk),
                             "".join(k*(8 if k == "A" else 9) for k in letters))
            for k in letters:
                group = [a for a in chunk if a.cell == k]
                self.assertEqual([a.position for a in group], list(range(1, len(group)+1)))
                self.assertEqual(sum(a.slot.arm == c.Arm.L1 for a in group), 1)
                self.assertEqual({a.reference_id for a in group},
                                 {a.slot.stable_id for a in group if a.slot.arm == c.Arm.L1})
        self.assertEqual([list(c.Arm).index(a.slot.arm) for a in slots[:17]],
                         [0,1,3,4,5,6,7,8,6,0,3,4,7,1,2,5,8])
        # Full snapshot catches order changes even if the aggregate balances still pass.
        self.assertEqual(digest(encode([a.as_dict() for a in slots])),
                         "ee5baaed3887f8b91b368f3b661de1919b451dc419f72b545e010a35c73ae4f4")

    def test_balance(self):
        doc = order.document()
        self.assertEqual(doc["ceilings"], dict(comparison_s=2184, attempts=468, engineering_s=62, media_s=2246))
        for key, pairs in doc["precedence"].items():
            self.assertEqual(len(pairs), 9 if key == "A" else 10)
            for name, counts in pairs.items():
                special = {"FILTER-L1/ALLBASE": [2,4], "FILTER-L6/FILTER-L30": [4,2]}
                self.assertEqual(counts, [3,3] if key == "A" else special.get(name, [3,3]))
        slots = list(order.comparison())
        slots[1], slots[2] = (replace(slots[2], position=2), replace(slots[1], position=3))
        with self.assertRaises(ValueError):
            order.precedence(slots)


class Inputs(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rows = inherited.read_table()
        cls.slot = c.Slot(c.Fixture.COMPARISON, c.Arm.SUB, c.Profile.STEP, c.Speed.V2, 3)
        cls.ctx = context(cls.slot)

    def test_walks(self):
        docs = [plan.paths(order.root(b), s) for b in order.BLOCKS for s in c.Speed]
        for x, y in zip(docs[::2], docs[1::2]):
            self.assertEqual(x["seeds"], y["seeds"])
            for key in ("160", "180"):
                self.assertEqual(x["stream_sha256"][key], y["stream_sha256"][key])
            self.assertNotEqual(x["masks"], y["masks"])
        for d in docs:
            for m in d["masks"]:
                self.assertEqual(len(m), 420)
                self.assertTrue(all(x.bit_count() == 3 for x in m))
                self.assertNotEqual(m[:192], m[228:])
        self.assertEqual(digest(encode(docs)),
                         "c5edd86a773d3715341f3727e7b5c4b6598afa5c81f704d8ab9853f9554085f6")
        slow = plan.workload(self.slot)[1]["masks"][0]
        self.assertEqual([bool(slow[i-3] & 64) for i in (145,146,147)], [True, False, True])
        self.assertTrue(slow[147] & 64)
        a, b = order.comparison()[0], order.comparison()[8]
        self.assertEqual(plan.workload(a.slot), plan.workload(b.slot))

    def test_inherited(self):
        for slot in order.MEDIA_READINESS:
            phase, truth = plan.workload(slot)
            n = plan.setup(slot).pictures
            if n == 420:
                self.assertEqual((phase, truth), (0, plan.paths(order.READY, c.Speed.V1)))
            else:
                self.assertEqual(phase, 10)
                self.assertEqual(truth["masks"][0], inherited.truth()[1][0][:n])
            if n < 420:
                ledger = plan.ledger(slot, self.rows, phase)
                records = [r for r in plan.scheduled(slot, ledger) if r.schedule.key.media != "picture"]
                self.assertEqual(len(records), 1380 if n == 120 else 3826)
                if n == 120:
                    self.assertEqual(sum(r.app_B for r in records), 14853760)
                    self.assertTrue(all(r.schedule.key.viewer == 0 for r in records))
                    self.assertEqual([r.schedule.key.tier for r in records if r.schedule.key.media == "visual"],
                                     list(range(1,11))*90)
        with self.assertRaises(ValueError):
            plan.workload(c.Slot(c.Fixture.UDP, None, c.Profile.AMPLE, None, None))

    def test_catalogue(self):
        t0 = self.ctx.timeline.t0_us
        doc = plan.ledger(self.slot, self.rows, 14, t0)
        self.assertEqual(doc["origin"], "shared")
        self.assertEqual([len(doc[k]) for k in ("catalogue", "clones", "pictures", "ticks", "reports")],
                         [13076, 39228, 1260, 3780, 1260])
        source = doc["catalogue"]
        self.assertEqual(sum(x["app_B"] for x in source), 91339164)
        self.assertEqual(sum(x["app_B"] for x in doc["reports"]), 40320)
        self.assertEqual([o["app_B"] for o in source[:1260]], [208]+[210]*8 + ([208]+[210]*8)*139)
        self.assertEqual([o["app_B"] for o in source[1260:1262]], [9336, 9336])
        for j in range(1260):
            self.assertEqual(source[j]["schedule_us"], t0+1000000*j//90)
            self.assertEqual(source[j]["event"], 0 if j%3 else 1+j//3)
        for v in range(3):
            self.assertEqual([x["source_id"] for x in doc["clones"] if x["viewer"] == v],
                             list(range(13076)))
        records = list(plan.scheduled(self.slot, doc))
        self.assertEqual(len({x.schedule.key for x in records}), 54824)
        self.assertEqual(records[-1].schedule.key, c.OpportunityKey(self.slot.stable_id, 2, "report", 419))
        self.assertEqual(records[1260].schedule.key.tier, 1)
        self.assertEqual(records[1260].app_B, 9336)
        self.assertEqual(records[1260].occupied, doc["pictures"][0]["occupied"])
        self.assertEqual(records[0].schedule.event, records[1260].schedule.event)
        self.assertEqual(c.Scheduled.loads(records[-1].dumps()), records[-1])

    def test_roles(self):
        for slot in (*order.MEDIA_READINESS, self.slot):
            ctx = context(slot)
            phase, truth = plan.workload(slot)
            for role in plan.topology(slot):
                own = truth["masks"][int(role[1])] if role.startswith("v") else None
                raw = plan.projection(ctx, role, self.rows, phase, own)
                cfg, reporter = plan.parse_role(raw, ctx, role, digest(raw))
                self.assertTrue(len(raw) <= 65536)
                self.assertFalse(set(cfg) & {"masks","report_masks","root","seeds","config_id"})
                self.assertEqual(cfg["t0_us"], 20001000)
                if role == "proxy":
                    self.assertEqual(cfg["service"], next(s.as_dict() for s in c.SERVICES if s.profile == slot.profile))
                    self.assertFalse(set(cfg) & {"rows","phase","policy"})
                else:
                    self.assertEqual(cfg["media_namespace"], f"i2/{ctx.run}/media")
                    self.assertEqual(cfg["report_namespace"], f"i2/{ctx.run}/reports")
                    self.assertEqual(cfg["transport"]["max_request_id"], 8192 if slot.speed else 100)
                if role == "relay":
                    self.assertEqual(cfg["peers"].get("127.0.0.1:47805" if slot.profile else "127.0.0.1:47802"), "v0")
                    self.assertEqual(cfg["report_ids"]["v0"], 18 if slot.arm == c.Arm.SUB else 66)
                    if slot.arm:
                        self.assertEqual(cfg["report_ids"]["v1"], 66)
                if role.startswith("v") or role == "shared":
                    self.assertEqual(cfg["peer"], 47805 if role == "v0" and slot.profile else 47800)
                if own is None:
                    self.assertIsNone(reporter)
                else:
                    self.assertEqual(reporter.masks, tuple(own))
                    new = own[:10]+[7]*len(own[10:])
                    other = plan.projection(ctx, role, self.rows, phase, new)
                    clean, report = plan.parse_role(other, ctx, role, digest(other))
                    self.assertEqual(cfg, clean)
                    self.assertEqual(report.masks[:10], reporter.masks[:10])

    def test_reject(self):
        raw = plan.projection(self.ctx, "relay", self.rows, 14)
        for bad in (encode(dict(decode(raw), extra=1)), raw+b" ", raw.replace(b"mv.i2.1", b"mv.i2.0"),
                    raw.replace(b'"phase":14', b'"phase":true'), raw+b" "*65536):
            with self.assertRaises(ValueError):
                plan.parse_role(bad, self.ctx, "relay", digest(bad))
        with self.assertRaises(ValueError):
            plan.parse_role(raw, self.ctx, "relay", "a"*64)
        with self.assertRaises(ValueError):
            plan.projection(self.ctx, "v0", self.rows, 14, [1]*420)

    def test_private(self):
        args = ("a"*64, "b"*64, ["offline"])
        p = plan.prepare(self.ctx, 1, *args)
        master = plan.verify(p, *args)
        self.assertEqual(digest(p.documents["master.json"]), p.attempt.manifest_sha256)
        self.assertEqual(master["slot_id"], self.slot.stable_id)
        self.assertEqual(master["preflight_sha256"], "a"*64)
        self.assertEqual(master["build_sha256"], "b"*64)
        self.assertEqual(master["root_decimal"], str(order.root(3)))
        self.assertEqual(master["hashes"], {k: digest(v) for k,v in p.documents.items() if k != "master.json"})
        with self.assertRaises(ValueError):
            plan.verify(replace(p, documents=dict(p.documents, extra=b"")), *args)
        with self.assertRaises(ValueError):
            p.role_fd("truth")
        for role in plan.topology(self.slot):
            fd = p.role_fd(role)
            self.assertFalse(os.get_inheritable(fd))
            self.assertEqual(fcntl.fcntl(fd, fcntl.F_GET_SEALS), 15)
            reader = os.fdopen(fd, "rb")
            observed = MagicMock(wraps=reader)
            observed.__enter__.return_value = observed
            observed.__exit__.side_effect = reader.__exit__
            with patch.object(os, "fdopen", return_value=observed) as opened:
                _, reporter, timing = plan.read_role(self.ctx, role, master["hashes"][role+".json"], fd)
            opened.assert_called_once_with(fd, "rb")
            self.assertEqual(observed.method_calls, [call.read(65537)])
            with self.assertRaises(OSError):
                os.fstat(fd)
            self.assertEqual(timing["count"], 1)
            if reporter:
                self.assertEqual(reporter.masks, tuple(decode(p.documents["truth.json"])["masks"][int(role[1])]))
        with TemporaryDirectory() as tmp:
            p.archive_after_exit(Path(tmp))
            with self.assertRaises(FileExistsError):
                p.archive_after_exit(Path(tmp))
            for name, raw in p.documents.items():
                self.assertEqual((Path(tmp)/self.ctx.run/name).read_bytes(), raw)


class Pins(unittest.TestCase):
    def test_fixed(self):
        for path, expected in pins.FIXED.items():
            if path.name in ("schema.json", "CONTRACT.md"):
                self.assertEqual(digest(path.read_bytes()), expected)
        self.assertEqual(len(pins.inputs()), 9)
        with patch.dict(pins.FIXED, {next(iter(pins.FIXED)): "a"*64}):
            with self.assertRaises(ValueError):
                pins.inputs()
        exposure = pins.exposure("builder", ())
        self.assertEqual((exposure.i1_live, exposure.i1_disclosure), ("no", "unknown"))

    def test_reviewed(self):
        with patch("i1.launch.inventory", return_value={"files": {}}):
            candidate = pins.inventory({}, ["test"], ["i1"])
            for name in ("i2/schema.py", "i2/order.py", "skew-moq-spike/Cargo.toml", "a6_prepare.py"):
                self.assertIn(name, candidate["files"])
            self.assertEqual(candidate["design"], pins.inputs())
            self.assertEqual(len(candidate["commit"]), 40)
            with self.assertRaises(ValueError):
                pins.verify({}, ["test"], ["i1"], "b"*64)
        with self.assertRaises(ValueError):
            pins.inventory({"role": Path("/offline")}, ["test"], ["i1"])

    def test_s3_digests(self):
        checked = {p.name: sha for p, sha in pins.FIXED.items()}
        self.assertEqual(checked["definitions.json"], "f4a95c7fb686c120e6da9d1be99a2417d6f5cac625be903c361e643e2171527e")
        self.assertEqual(checked["I2_S3_CONTROL_LIMIT_20261219.md"],
                         "11c52dde047cb2d89d3976b4c5f02ce471e2a355aa4c7ff332fc13a93dd79790")
        from i1.schema import limits
        for kind in ("lifecycle", "pressure", "smoke"):
            self.assertEqual(limits(kind)["control_tasks"], 256)

    def test_s3_projections(self):
        for slot in order.MEDIA_READINESS:
            ctx = context(slot)
            args = ("a"*64, "b"*64, ["offline"])
            p = plan.prepare(ctx, 1, *args)
            master = plan.verify(p, *args)
            self.assertEqual(master["limits"]["control_tasks"], 1024)
            self.assertEqual(master["limits"]["identities"], 16384)
            self.assertEqual(master["inputs"], pins.inputs())
            for role in plan.topology(slot):
                doc = decode(p.documents[role+".json"])
                self.assertEqual(doc["limits"]["control_tasks"], 1024)
                self.assertEqual(doc["limits"], master["limits"])
                for bad in (256, 1023, 1025, True, "1024"):
                    stale = dict(doc, limits=dict(doc["limits"], control_tasks=bad))
                    stale.pop("config_id")
                    raw = encode(dict(stale, config_id=digest(encode(stale))))
                    with self.assertRaisesRegex(ValueError, "version or fields"):
                        plan.parse_role(raw, ctx, role, digest(raw))

    def test_s3_drift(self):
        for path in pins.FIXED:
            if path.name in ("definitions.json", "I2_S3_CONTROL_LIMIT_20261219.md"):
                self.assertEqual(digest(path.read_bytes()), pins.FIXED[path])
                with patch.dict(pins.FIXED, {path: "0"*64}), self.assertRaises(ValueError):
                    pins.inputs()
