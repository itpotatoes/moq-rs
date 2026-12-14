import copy
import os
from tempfile import TemporaryDirectory
import sys
import unittest
from pathlib import Path

from i1.common import decode, digest, encode, g, layers, tick_event, tick_size
from i1.oracle import FIX, check_csv, compare, csv_rows
from i1.pins import REPO, verify
from i1.plan import build_table, create, opportunities, read_master, read_table, truth
from i1.schema import Context, parse_role, projection, read_role, table


class Plan(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rows = read_table()
        cls.phase, cls.masks, cls.outputs = truth()
        cls.ctx = Context("smoke", "step", "0000000000000001", 20000000,
                          Path("/offline/0000000000000001"))

    def test_pins_determinism_and_228_prefix(self):
        pin = verify()
        print("baseline", pin["base"], "pinned inputs", len(pin["inputs"]), flush=True)
        self.assertEqual((self.phase, self.masks, self.outputs), truth())
        self.assertEqual(self.phase, 10)
        self.assertEqual(self.outputs["masks_le16"], [
            "49a4e7f058cb3ea09bd575eb1325dbe69a6941575fb8cab2bbe9876fffd5a084",
            "e9f31b193580c734b4b41b3faeb6a5992b0d44ef352648cdcfa24cb18a64de9a",
            "320f131fffcff29c0f4426a4d325e32ea027768f02476373d21d4936b2552342"])

    def test_schedule(self):
        fields = 0
        for row in csv_rows("schedule"):
            i, phase = int(row["i"]), int(row["phase"])
            index, j = (phase+i)%15, 3*i
            size, points = self.rows[index][0]
            fields += compare(row, dict(source_frame=20*index, g_rel_us=g(i), anchor_j=j,
                event=tick_event(j), anchor_app_B=tick_size(j),
                tick_triplet_app_B=sum(map(tick_size, range(j, j+3))),
                tile0_points=points, tile0_payload_B=size, tile0_base_app_B=size//2+32,
                tile0_enh_app_B=size-size//2+32, latest_possible_report=i-3 if i >= 3 else None,
                post_warm=int(i >= 15)), {"i", "phase"})
        self.assertEqual(fields, 120)
        print("schedule.csv 10/10 120/120 fields", flush=True)

    def test_offer(self):
        for phase in range(15):
            cycle = [list(layers(i, self.rows[(i+phase)%15])) for i in range(15)]
            self.assertEqual(sum(map(len, cycle)), 422)
            self.assertEqual(sum(b+32 for pic in cycle for _, _, b, _ in pic), 3252673)
        self.assertEqual(next(layers(3, self.rows[13]))[:3], (3, "base", 1050))
        ledger = opportunities(self.ctx, self.rows, self.phase)
        self.assertEqual([len(ledger[k]) for k in ("pictures", "ticks", "reports", "source", "clones")],
                         [1260, 3780, 1260, 13076, 39228])
        sizes = [o["app_B"] for o in ledger["source"]]
        self.assertEqual((sizes[:1260].count(208),
                          sum(sizes[:1260]), sum(sizes[1260:]), sum(sizes)),
                         (140, 264320, 91074844, 91339164))
        self.assertEqual(sum(o["app_B"] for o in ledger["reports"]), 40320)
        self.assertEqual(len({(o["track"], o["group"], o["object"]) for o in ledger["source"]}), 13076)
        print("13076 objects 91339164 application B 40320 reverse B 39228 clones", flush=True)

    def test_roles_and_isolation(self):
        for role in ("shared", "relay", "proxy", "v0", "v1", "v2"):
            v = int(role[1]) if role.startswith("v") else 0
            doc = projection(self.ctx, role, self.rows, self.phase, self.masks[v])
            raw = encode(doc)
            media, report = parse_role(raw, self.ctx, role, digest(raw))
            self.assertFalse(set(media.config) & {"masks", "truth", "streams", "root", "report_masks"})
            changed = self.masks[v][:20]+self.masks[v][20:][::-1]
            other = projection(self.ctx, role, self.rows, self.phase, changed)
            if role.startswith("v"):
                self.assertEqual(tuple(self.masks[v]), report.masks)
                self.assertEqual(report.masks[:20], tuple(other["report_masks"][:20]))
            else:
                self.assertIsNone(report)
                self.assertEqual(doc, other)

    def test_one_descriptor_per_role(self):
        with TemporaryDirectory(dir=REPO/"target") as tmp:
            root = Path(tmp)
            prepared, pin = create(root, 7, 0, "offline", "one", 1, [], profile="step")
            ctx = prepared.context
            master = read_master(prepared, pin)
            for name in master["ports"]:
                fd = prepared.role_fd(name)
                self.assertFalse(os.get_inheritable(fd))
                with self.assertRaises(PermissionError):
                    os.write(fd, b"x")
                media, reporter, timing = read_role(ctx, name, master["hashes"][name+".json"], fd)
                with self.assertRaises(OSError):
                    os.fstat(fd)
                self.assertEqual(timing["count"], 1)
                self.assertLessEqual(timing["bytes"], 65536)
                self.assertNotIn("report_masks", media.config)
                if name.startswith("v"):
                    self.assertEqual(reporter.masks, tuple(self.masks[int(name[1])]))
                else:
                    self.assertIsNone(reporter)
                if name in ("relay", "shared"):
                    for path in ("release_path", "log_dir"):
                        for doc in prepared.documents:
                            with self.assertRaises(FileNotFoundError):
                                Path(media.config[path]).with_name(doc).read_bytes()
                    self.assertEqual(list(ctx.directory.iterdir()), [])
            archive = root/"offline"
            archive.mkdir()
            prepared.archive_after_exit(archive)
            for name, raw in prepared.documents.items():
                self.assertEqual((archive/ctx.run/name).read_bytes(), raw)
            with self.assertRaises(FileExistsError):
                prepared.archive_after_exit(archive)

    def test_input_rejection(self):
        doc = projection(self.ctx, "v0", self.rows, self.phase, self.masks[0])
        for key, bad in (("kind", "lifecycle"), ("schema", "mv.i1.1"), ("truth", []),
                         ("phase", 15), ("viewer", False), ("report_masks", [1]*420),
                         ("t0_us", -1), ("rows", self.rows[:-1]), ("run", "1"),
                         ("log_dir", "/outside"), ("ticks", 1.5), ("role", "relay")):
            raw = encode({**doc, key: bad})
            with self.assertRaises(ValueError):
                parse_role(raw, self.ctx, "v0", digest(raw))
        with self.assertRaises(ValueError):
            decode(b'{"i":1,"i":2}')
        with self.assertRaises(ValueError):
            parse_role(encode(doc), self.ctx, "v0", "")
        with self.assertRaises(ValueError):
            parse_role(b" "*65537, self.ctx, "v0", "")
        rows = copy.deepcopy(self.rows)
        rows[0][0] = [262145, 1]
        with self.assertRaises(ValueError):
            table(rows)
        rec = dict(frame="0", partition="whole", tile_id="0", variant="q10", q="10",
                   payload_bytes="3", points="2")
        with self.assertRaisesRegex(ValueError, "duplicate"):
            build_table([rec, rec], {})
        raw = (FIX/"schedule.csv").read_bytes().splitlines(keepends=True)
        for idx, line in ((0, raw[0].replace(b"i,phase", b"phase,i")), (2, b"1,2\n"),
                          (2, b"1,"+raw[2]), (2, raw[1]), (2, b""), (2, raw[2]*2)):
            with self.assertRaises(ValueError):
                check_csv("schedule", b"".join(raw[:idx]+[line]+raw[idx+1:]))

    def test_overrides(self):
        for kind, profile, count in (("pressure","step",120), ("lifecycle","direct",30)):
            ctx = Context(kind, profile, self.ctx.run, self.ctx.t0_us, self.ctx.directory)
            doc = projection(ctx, "v0", self.rows, self.phase, self.masks[0][:count])
            self.assertEqual(len(doc["report_masks"]), count)
            ledger = opportunities(ctx, self.rows, self.phase)
            self.assertEqual(len(ledger["reports"]), count*(1 if kind == "pressure" else 3))
            if kind == "pressure":
                self.assertNotIn("policy", projection(ctx, "relay"))
                self.assertEqual(sum(o["app_B"] for o in ledger["source"]), 14774400+75520)
            else:
                with self.assertRaises(ValueError):
                    projection(ctx, "proxy")


def sample(path):
    args = (path, 1, 0, "offline", "unit", 1, sys.argv)
    prepared, pin = create(*args, profile="step")
    master = read_master(prepared, pin)
    measurements = {}
    for role in master["ports"]:
        _, _, measurements[role] = read_role(
            prepared.context, role, master["hashes"][role+".json"], prepared.role_fd(role))
    with (path/"readback.json").open("xb") as f:
        f.write(encode(dict(master=pin, reads=measurements)))
    try:
        create(*args)
    except FileExistsError:
        print("Exclusive attempt and one read per role", pin)
        return
    raise AssertionError("attempt reuse")
