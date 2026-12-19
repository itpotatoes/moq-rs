"""W8-BUDGET-PY (RECORD 6): native media shares, setup budgets within S, the
private input archive, the release-barrier extension and the rows 9-12
storage check. Temporary roots, inert participants and the real W4 Storage;
nothing live, no fixed port."""
from hashlib import sha256
from math import ceil
from pathlib import Path
import shutil
import unittest
from unittest import mock

from i1.checker import Issues
from i1.common import decode, digest, encode
from i1.launch import immutable, load
from i1.records import replay
from i2 import order, plan
from i2.capture.storage import LIMITS, MIB, RESERVE, Caps, Remaining, Storage
from i2.entry import live, readiness, release, series as comparison, setup, supervisor, timeline
from i2.entry.release import Interlock
from i2.tests.entry import support as s

COMPARISON = order.comparison()[0].slot
B = 1_000_000_000
MANIFEST = "ab"*32


def ledger():
    """The real W4 Storage of one attempt after its pre-spend quota."""
    storage = Storage(comparison.CAPS)
    storage.quota(Remaining(), *s.host())
    return storage


shares = s.shares


def rows(directory):
    out = []
    try:
        replay(directory/"launcher", directory.name, "launcher", out.append)
    except (OSError, ValueError):
        pass
    return out



def setUpModule():
    from i2.tests.entry.support import synthetic_inventory
    synthetic_inventory()


class Shares(unittest.TestCase):
    """RECORD 6 decision 2 (media share) and decision 1 (setup share)."""
    def test_no_margin(self):
        self.assertFalse(hasattr(live, "MARGIN"), "the withdrawn reservation margin is still defined")

    def test_media_share(self):
        for slot in (s.LIFE, s.PRESSURE, s.FULL, COMPARISON):
            b = live.budget(slot)
            items = dict(launcher=LIMITS["launcher"], guard=LIMITS["guard"], seal=RESERVE,
                         proxy=LIMITS["proxy"] if "proxy" in plan.topology(slot) else 0,
                         private_archive=LIMITS["private_archive"])
            self.assertEqual({k: b["other"][k] for k in items}, items, "an other Q13 item of M changed")
            self.assertGreater(b["other"]["export"], 0)
            self.assertEqual(b["other"]["ledger"], b["setup_other"]["ledger"]+live.BLOCK_B*len(b["native"]),
                             "the extension's ledger row is not allowed for in M")
            avail = Caps().media-sum(b["other"].values())
            self.assertEqual(b["media_avail_B"], avail)
            n = sum(x["rows"] for x in b["native"].values())
            for role, x in b["native"].items():
                self.assertEqual(x["rows"], live.planned_rows(slot, role))
                self.assertEqual(x["media_B"], avail*x["rows"]//n//MIB*MIB, "media share of "+role)
            self.assertLessEqual(sum(x["media_B"] for x in b["native"].values())+sum(b["other"].values()),
                                 Caps().media)
        for role, x in live.budget(s.FULL)["native"].items():
            # RECORD 22 uses the 0% model. MiB rounding and framing still apply per role.
            per = (x["media_B"]-MIB-2*live.WIDTH*ceil(x["rows"]/live.SHARD))/x["rows"]
            self.assertEqual(round(per, 3), NET[role])

    def test_setup_share(self):
        b = live.budget(s.LIFE)
        so = b["setup_other"]
        self.assertEqual(so["private_archive"], live.archive_bound(s.LIFE), "S is not charged the bounded archive")
        self.assertEqual({k: so[k] for k in ("launcher", "guard", "proxy", "seal", "export")},
                         {k: b["other"][k] for k in ("launcher", "guard", "proxy", "seal", "export")})
        self.assertEqual(so["ledger"], live.ledger.LIMIT + live.BLOCK_B*(
            3*len(b["native"])+2*(len(plan.topology(s.LIFE))+4)))
        avail = Caps().setup-sum(so.values())
        self.assertEqual(b["setup_avail_B"], avail)
        n = sum(x["setup_rows"] for x in b["native"].values())
        for role, x in b["native"].items():
            self.assertEqual(x["setup_rows"], live.setup_rows(s.LIFE, role))
            self.assertEqual(x["budget_B"], avail*x["setup_rows"]//n//MIB*MIB, "setup share of "+role)
            self.assertGreaterEqual(x["budget_B"], MIB)
            self.assertGreater(x["media_B"], x["budget_B"])
        self.assertLessEqual(sum(x["budget_B"] for x in b["native"].values())+sum(so.values()), Caps().setup)
        self.assertEqual(b["setup_total_B"], sum(x["budget_B"] for x in b["native"].values())+sum(so.values()))

    def test_setup_rows(self):
        for slot in (s.LIFE, s.FULL):
            d = timeline.deadlines(slot, B)
            grid = ceil((d.t0-d.B)/10_000)+1
            for role in live.budget(slot)["native"]:
                self.assertEqual(live.setup_rows(slot, role), live.census_rows(slot, role, setup=True)
                                 + release.sessions(slot, role)*(5*grid+2), role)
                original = live._counts
                with mock.patch.object(live, "_counts", lambda slot: dict(original(slot), visual=0, ticks=0, reports=0)):
                    zero = live.census_rows(slot, role)
                # The setup census has no media object and its socket term ends at t0.
                self.assertEqual(live.census_rows(slot, role, setup=True),
                                 zero-release.sessions(slot, role)*ceil((d.reap-d.t0)/timeline.SAMPLE_US))

    def test_shaped_admission(self):
        """Pressure, all four readiness rows and all 156 comparison slots fit S."""
        slots = [*order.MEDIA_READINESS[2:], *(a.slot for a in order.comparison())]
        self.assertEqual(len(slots), 161)
        for slot in slots:
            b = live.admit(slot)
            self.assertLessEqual(b["setup_total_B"], 320*MIB)

    def test_admit_conditions(self):
        good = live.budget(s.LIFE)

        def refused(change):
            b = dict(good, native={r: dict(x) for r, x in good["native"].items()})
            change(b)
            with mock.patch.object(live, "budget", lambda slot: b):
                try:
                    live.admit(s.LIFE)
                except ValueError as exc:
                    return str(exc)
            return None
        self.assertIsNone(refused(lambda b: None))
        self.assertEqual(refused(lambda b: b["native"]["v2"].update(budget_B=MIB-1)),
                         "setup budget exceeds the setup attempt cap")
        self.assertEqual(refused(lambda b: b.update(setup_total_B=Caps().setup+1)),
                         "setup budget exceeds the setup attempt cap")
        self.assertEqual(refused(lambda b: b.update(setup_avail_B=0)), "setup budget exceeds the setup attempt cap")
        self.assertEqual(refused(lambda b: b.update(total_B=Caps().media+1)),
                         "native budget exceeds the media attempt cap")
        self.assertEqual(refused(lambda b: b["native"]["v0"].update(media_B=good["native"]["v0"]["budget_B"]-MIB)),
                         "media share below the setup budget")

    def test_archive_bound(self):
        for slot in (s.LIFE, s.PRESSURE, s.FULL):
            for launch in (B, 2**64-1-45_000_000):
                ctx = plan.Context(slot, s.RUN, launch, Path("/"+"x"*200)/s.RUN)
                docs = plan.prepare(ctx, 1, "a"*64, "b"*64, ["/usr/bin/true"]).documents
                self.assertEqual(len(docs), len(plan.topology(slot))+3)
                self.assertLessEqual(sum(map(len, docs.values()))+live.RECORD_B, live.archive_bound(slot))
                # The worst case the per-document caps allow at this t0: every role
                # projection at PROJECTION_B and the master at MASTER_B.
                worst = (len(docs["opportunities.json"])+len(docs["truth.json"])
                         + live.PROJECTION_B*len(plan.topology(slot))+live.MASTER_B+live.RECORD_B)
                self.assertLessEqual(worst, live.archive_bound(slot), "the archive bound misses a permitted document")
            self.assertLess(live.archive_bound(slot), LIMITS["private_archive"])

    def test_reserved_documents(self):
        b = live.admit(s.LIFE)
        docs = live.reserve(s.Ledger(), s.LIFE, s.RUN, b)
        for role, x in b["native"].items():
            self.assertEqual(docs[role], dict(role=role, run=s.RUN, budget_B=x["budget_B"], media_B=x["media_B"],
                                              bound_B=x["bound_B"], rows=x["rows"]))


class RealStorage(unittest.TestCase):
    """The real W4 Storage charges each setup budget within S before spawn and
    each extension within M after the release quota."""
    def test_lifecycle_fits(self):
        st = ledger()
        b = live.admit(s.LIFE)
        live.reserve(st, s.LIFE, s.RUN, b)
        self.assertEqual((st.stage, st.pending), ("setup", {r: x["budget_B"] for r, x in b["native"].items()}))
        self.assertLessEqual(st.charged+RESERVE, Caps().setup)
        st.quota(Remaining(), *s.host(), release=True)
        for role, x in b["native"].items():
            st.extend_native(role, x["media_B"])
        self.assertEqual(st.pending, {r: x["media_B"] for r, x in b["native"].items()})
        self.assertLessEqual(st.charged+RESERVE, Caps().media)
        self.assertFalse(st.failed)


class Archive(unittest.TestCase):
    """The private input archive: written after exit, charged, recorded (Q13)."""
    def setUp(self):
        self.tmp = s.root()
        self.addCleanup(shutil.rmtree, self.tmp)
        self.dir = self.tmp/s.RUN
        self.dir.mkdir()
        self.docs = {"truth.json": b"{}\n", "master.json": b"[1]\n", "relay.json": b"x"*5000}

    def test_retained(self):
        st = ledger()
        record = live.retain(self.dir, st, self.docs, 1 << 20)
        self.assertEqual(record["status"], "retained")
        self.assertEqual(record["files"], [[n, len(v), digest(v)] for n, v in sorted(self.docs.items())])
        for name, raw in self.docs.items():
            path = self.dir/"archive"/name
            self.assertEqual((path.read_bytes(), path.stat().st_mode & 0o777), (raw, 0o400))
        self.assertEqual(load(self.dir/"archive.json"), record)
        self.assertEqual(st.totals["private_archive"],
                         sum(map(len, self.docs.values()))+len(encode(record)), "the archive was not charged")
        issues = Issues()
        setup.archived(self.dir, issues)
        self.assertEqual(issues.rows, [])

    def test_unprepared(self):
        st = ledger()
        record = live.retain(self.dir, st, None, 1 << 20)
        self.assertEqual((record["status"], record["files"], (self.dir/"archive").exists()), ("unprepared", [], False))
        self.assertEqual(st.totals["private_archive"], len(encode(record)), "the record was not charged")
        issues = Issues()
        setup.archived(self.dir, issues)
        self.assertEqual([r[3] for r in issues.rows], ["private archive"])

    def test_bound_refuses(self):
        st = ledger()
        record = live.retain(self.dir, st, self.docs, sum(map(len, self.docs.values()))+live.RECORD_B-1)
        self.assertEqual((record["status"], record["files"], (self.dir/"archive").exists()), ("refused", [], False))
        self.assertEqual(load(self.dir/"archive.json")["status"], "refused")

    def test_charge_refused(self):
        st = ledger()
        st.caps = Caps(setup=RESERVE+4096)
        record = live.retain(self.dir, st, self.docs, 1 << 20)
        self.assertEqual(record["status"], "refused")
        self.assertEqual(load(self.dir/"archive.json")["status"], "refused", "a refused charge was recorded as retained")

    def test_record_charge_refused(self):
        scratch = ledger()
        for name in sorted(self.docs):
            scratch.append("private_archive", "archive/"+name, self.docs[name])
        st = ledger()
        st.caps = Caps(setup=RESERVE+scratch.charged+4096)
        record = live.retain(self.dir, st, self.docs, 1 << 20)
        self.assertEqual(len(record["files"]), len(self.docs), "the documents themselves were refused")
        self.assertEqual(load(self.dir/"archive.json")["status"], "refused",
                         "a refused record charge was recorded as retained")

    def test_archived_checks(self):
        st = ledger()
        live.retain(self.dir, st, self.docs, 1 << 20)
        path = self.dir/"archive"/"relay.json"
        path.chmod(0o600)
        path.write_bytes(b"y"*5000)
        issues = Issues()
        setup.archived(self.dir, issues)
        self.assertEqual([r[3] for r in issues.rows], ["private archive"], "a changed archive file passed")


class Retained(unittest.TestCase):
    """The attempt retains its private inputs after exit, for every outcome."""
    def setUp(self):
        self.series = s.root()
        self.addCleanup(shutil.rmtree, self.series)
        self.dir = self.series/"attempts"/s.RUN
        self.dir.parent.mkdir()

    def attempt(self, prepare=None, **kw):
        return live.attempt(self.dir, s.LIFE, 1, s.RUN, prepare=prepare or s.synthetic({}, self.series),
                            command=s.command, series_root=self.series, ports=(), **s.measured(self.series, **kw))

    def test_recompute_documents(self):
        prepare = s.synthetic({}, self.series)
        self.dir.mkdir()
        ctx = plan.Context(s.LIFE, s.RUN, B, self.dir)
        att, docs = live.recompute(self.dir, prepare, ctx, 1)
        p = prepare(ctx, 1)
        self.assertEqual((att == p.attempt, docs == dict(p.documents)), (True, True))

    def test_retained_after_exit(self):
        p = {}

        def recompute(directory, prepare, ctx, number, clock):
            p["x"] = prepare(ctx, number)
            return p["x"].attempt, dict(p["x"].documents)
        with mock.patch.object(supervisor, "run", lambda *a, **k: (0, None)), \
                mock.patch.object(live, "recompute", recompute):
            self.attempt()
        record = load(self.dir/"archive.json") if (self.dir/"archive.json").exists() else None
        self.assertEqual((record or {}).get("status"), "unprepared", "post-exit reconstruction became evidence")
        self.assertFalse((self.dir/"archive").exists())

    def test_unprepared_recorded(self):
        def fail(*a, **k):
            raise ValueError("preparation recomputation")
        with mock.patch.object(supervisor, "run", lambda *a, **k: (0, None)), \
                mock.patch.object(live, "recompute", fail):
            self.assertRaisesRegex(ValueError, "preparation recomputation", self.attempt)
        record = load(self.dir/"archive.json") if (self.dir/"archive.json").exists() else None
        self.assertEqual((record or {}).get("status"), "unprepared", "a failed preparation left no archive record")

    def test_oversized_preparation_refused_before_spawn(self):
        from types import MappingProxyType
        base = s.synthetic({}, self.series)

        def prepare(ctx, number):
            p = base(ctx, number)
            big = dict(p.documents, **{"opportunities.json": b"x"*live.archive_bound(ctx.slot)})
            return plan.Prepared(p.context, p.attempt, MappingProxyType(big))
        att, d, audit, end = self.attempt(prepare)
        names = [r[2] for r in rows(self.dir)]
        self.assertEqual(("spawn" in names, load(self.dir/"archive.json")["status"],
                          "private archive" in [r[3] for r in audit.blocking]), (False, "unprepared", True))


class Extension(unittest.TestCase):
    """Interlock.extend and the recheck before staging under a ticking fake
    clock; the test acts as the role when the launcher notes its `.extend`."""
    slot = s.LIFE

    def setUp(self):
        self.series = s.root()
        self.addCleanup(shutil.rmtree, self.series)
        self.dir = self.series/"attempts"/s.RUN
        self.dir.mkdir(parents=True)
        self.t = B
        self.d = timeline.deadlines(self.slot, B)
        release.decision.create(self.dir)
        self.lock = Interlock(plan.Context(self.slot, s.RUN, B, self.dir), MANIFEST, self.d, self.series, self.clock)
        self.storage = ledger()
        self.reserved = live.reserve(self.storage, self.slot, s.RUN, live.admit(self.slot))
        self.storage.quota(Remaining(), *s.host(), release=True)
        self.notes, self.mode = [], {}

    def clock(self):
        self.t += 10_000
        return self.t

    def note(self, kind, **fields):
        self.notes.append((kind, fields))
        mode = self.mode.get(fields.get("role"), "ok")
        if kind == "extend" and mode != "none":
            ack = dict(at=self.t, ledger=fields["ledger"] if mode != "mismatch" else "0"*64, role=fields["role"],
                       run=s.RUN, to_B=fields["to_B"])
            (self.dir/(fields["role"]+".extended")).write_bytes(encode(ack))

    def extend(self):
        self.t = self.d.publish_from
        return self.lock.extend(self.storage, self.reserved, self.note)

    def refused(self):
        try:
            self.extend()
        except ValueError as exc:
            return str(exc)
        return None

    def test_charged_written_acknowledged(self):
        before = self.storage.inventory.copy()
        acks = self.extend()
        due = sorted(self.reserved)
        self.assertEqual(sorted(acks), due)
        h = before.copy()
        for role in due:
            x = self.reserved[role]
            raw = (self.dir/(role+".extend")).read_bytes()
            h.update(encode(["extend", role, x["budget_B"], x["media_B"]]))
            self.assertEqual(decode(raw), dict(from_B=x["budget_B"], ledger=h.hexdigest(), role=role, run=s.RUN,
                                               to_B=x["media_B"]), "the .extend document of "+role)
            self.assertEqual(encode(decode(raw)), raw)
            self.assertEqual((self.dir/(role+".extend")).stat().st_mode & 0o777, 0o400)
            self.assertEqual(acks[role], digest((self.dir/(role+".extended")).read_bytes()))
        self.assertEqual(self.storage.pending, {r: x["media_B"] for r, x in self.reserved.items()},
                         "the extension was not charged through W4")
        self.assertEqual([k for k, _ in self.notes], ["extend"]*len(due)+["acknowledged"]*len(due)+["extended"])
        self.assertEqual(list(self.dir.glob(".*")), [], "a temporary file was left behind")
        self.assertTrue(self.lock.acknowledged(acks))

    def withheld(self):
        return [(f["cause"], f["missing"]) for k, f in self.notes if k == "extension_withheld"]

    def test_missing_acknowledgement(self):
        self.mode["v1"] = "none"
        self.assertEqual(self.refused(), "extension")
        self.assertEqual(self.withheld(), [("late acknowledgement", ["v1"])])
        self.assertLessEqual(self.t, self.d.publish_to-release.EXTEND_RESERVE_US+10_000,
                             "the wait ran past the acknowledgement deadline")

    def test_mismatched_acknowledgement(self):
        self.mode["v0"] = "mismatch"
        self.assertEqual(self.refused(), "extension")
        self.assertEqual([c for c, _ in self.withheld()], ["extension acknowledgement"])

    def test_acknowledgement_fields(self):
        sent = dict(from_B=1, ledger="c"*64, role="v0", run=s.RUN, to_B=2)
        good = dict(at=5, ledger="c"*64, role="v0", run=s.RUN, to_B=2)
        path = self.dir/"v0.extended"
        self.assertIsNone(release.acknowledgement(self.dir, sent))
        for name, doc in (("ledger", dict(good, ledger="d"*64)), ("role", dict(good, role="v1")),
                          ("run", dict(good, run="0"*16)), ("to_B", dict(good, to_B=3)), ("at", dict(good, at="5")),
                          ("keys", dict(good, extra=1))):
            with self.subTest(name):
                path.write_bytes(encode(doc))
                self.assertRaisesRegex(ValueError, "extension acknowledgement", release.acknowledgement, self.dir, sent)
        path.write_bytes(encode(good)[:-1]+b" \n")
        self.assertRaisesRegex(ValueError, "extension acknowledgement", release.acknowledgement, self.dir, sent)
        path.write_bytes(encode(good))
        self.assertEqual(release.acknowledgement(self.dir, sent), encode(good))

    def test_late_start(self):
        self.t = self.d.publish_to-release.EXTEND_RESERVE_US
        self.assertRaisesRegex(ValueError, "extension", self.lock.extend, self.storage, self.reserved, self.note)
        self.assertEqual(list(self.dir.glob("*.extend")), [], "an extension was charged after its deadline")
        self.assertEqual([c for c, _ in self.withheld()], ["late extension"])

    def test_refused_charge(self):
        st = ledger()
        reserved = live.reserve(st, self.slot, s.RUN, live.admit(self.slot))
        self.t = self.d.publish_from
        self.assertRaisesRegex(ValueError, "extension", self.lock.extend, st, reserved, self.note)
        self.assertEqual(list(self.dir.glob("*.extend")), [], "a .extend was written without the W4 charge")
        self.assertEqual([c for c, _ in self.withheld()], ["media reservation"])

    def test_no_extension_needed(self):
        flat = {r: dict(x, media_B=x["budget_B"]) for r, x in self.reserved.items()}
        self.t = self.d.publish_from
        self.assertEqual(self.lock.extend(self.storage, flat, self.note), {})
        self.assertEqual((list(self.dir.glob("*.extend")), self.notes), ([], []))

    def test_recheck(self):
        acks = self.extend()
        self.assertTrue(self.lock.acknowledged(acks))
        path = self.dir/"v2.extended"
        raw = path.read_bytes()
        path.write_bytes(raw[:-1]+b" ")
        self.assertFalse(self.lock.acknowledged(acks), "a changed acknowledgement passed the recheck")
        path.unlink()
        self.assertFalse(self.lock.acknowledged(acks), "a missing acknowledgement passed the recheck")
        path.write_bytes(raw)
        self.assertFalse(self.lock.acknowledged({r: v for r, v in acks.items() if r != "v2"}),
                         "an unexpected acknowledgement passed the recheck")

    def test_atomic(self):
        path = self.dir/"x.extend"
        release.atomic(path, b"abc\n")
        self.assertEqual((path.read_bytes(), path.stat().st_mode & 0o777, list(self.dir.glob(".*"))),
                         (b"abc\n", 0o400, []))
        self.assertRaises(FileExistsError, release.atomic, path, b"def\n")
        self.assertEqual(path.read_bytes(), b"abc\n")


class Commit(unittest.TestCase):
    """The extension runs inside the commit, after the release quota and before staging."""
    def setUp(self):
        self.series = s.root()
        self.addCleanup(shutil.rmtree, self.series)
        self.dir = self.series/"attempts"/s.RUN
        self.dir.mkdir(parents=True)
        self.clock = s.Clock(B)
        self.d = timeline.deadlines(s.LIFE, B)
        release.decision.create(self.dir)
        self.lock = Interlock(plan.Context(s.LIFE, s.RUN, B, self.dir), MANIFEST, self.d, self.series, self.clock)
        from i1.records import Recorder
        self.log = Recorder(self.dir/"launcher", s.RUN, "launcher")
        self.addCleanup(lambda: self.log.closing or self.log.close(self.clock(), {}))
        self.clock.t = self.d.ready
        for role in self.lock.roles:
            g = dict.fromkeys(release.keys(s.LIFE, role), 1)
            self.lock.ready(role, g, [release.GRANT]*release.sessions(s.LIFE, role))
        self.refs = self.lock.references()
        self.clock.t = self.d.publish_from
        self.order = []

    def precheck(self):
        self.order.append("quota")
        return dict(quota=1)

    def test_order(self):
        def extend():
            self.order.append(("extend", self.lock.staged.exists()))
            (self.dir/"v0.extended").write_bytes(b"ack\n")
            return {"v0": digest(b"ack\n")}
        self.lock.commit(self.refs, lambda role: True, self.log, self.precheck, extend=extend)
        self.assertEqual(self.order, ["quota", ("extend", False)])
        self.assertTrue(self.lock.release.exists())

    def test_recheck_before_staging(self):
        def extend():
            (self.dir/"v0.extended").write_bytes(b"ack\n")
            return {"v0": digest(b"other\n")}
        self.assertRaisesRegex(ValueError, "extension", self.lock.commit, self.refs, lambda role: True, self.log,
                               self.precheck, extend=extend)
        self.assertFalse(self.lock.staged.exists() or self.lock.release.exists(), "staged without its acknowledgement")

    def test_failed_extension_stages_nothing(self):
        def extend():
            raise ValueError("extension")
        self.assertRaisesRegex(ValueError, "extension", self.lock.commit, self.refs, lambda role: True, self.log,
                               self.precheck, extend=extend)
        self.assertFalse(self.lock.staged.exists() or self.lock.release.exists())
        self.lock.withhold()
        self.assertTrue((self.dir/"withheld").exists())


class Audit(unittest.TestCase):
    """setup.extensions from the attempt files."""
    def setUp(self):
        self.series = s.root()
        self.addCleanup(shutil.rmtree, self.series)
        self.dir = self.series/"attempts"/s.RUN
        self.dir.mkdir(parents=True)
        self.d = timeline.deadlines(s.LIFE, B)
        release.decision.create(self.dir)
        self.lock = Interlock(plan.Context(s.LIFE, s.RUN, B, self.dir), MANIFEST, self.d, self.series, s.Clock(B))
        self.docs = live.reserve(s.Ledger(), s.LIFE, s.RUN, live.admit(s.LIFE))
        for role, doc in self.docs.items():
            immutable(self.dir/(role+".reserved"), doc)
        immutable(self.lock.release, dict(at=self.d.publish_from+5))
        for role, doc in self.docs.items():
            ext = dict(from_B=doc["budget_B"], ledger="c"*64, role=role, run=s.RUN, to_B=doc["media_B"])
            (self.dir/(role+".extend")).write_bytes(encode(ext))
            ack = dict(at=self.d.publish_from, ledger="c"*64, role=role, run=s.RUN, to_B=doc["media_B"])
            (self.dir/(role+".extended")).write_bytes(encode(ack))

    def issues(self, entry=True):
        issues = Issues()
        setup.extensions(self.lock, entry, issues)
        return sorted((r[0], r[2], r[3]) for r in issues.rows)

    def test_published_with_acknowledgements(self):
        self.assertEqual(self.issues(), [])

    def test_missing_acknowledgement(self):
        (self.dir/"v1.extended").unlink()
        self.assertEqual(self.issues(), [("v1", "fault", "native extension")])
        self.assertIn(("v1", "gap", "extension withheld"), self.issues(entry=False))

    def test_acknowledged_after_release(self):
        ack = decode((self.dir/"v2.extended").read_bytes())
        (self.dir/"v2.extended").write_bytes(encode(dict(ack, at=self.d.publish_from+6)))
        self.assertEqual(self.issues(), [("v2", "fault", "native extension")])

    def test_other_ledger(self):
        ack = decode((self.dir/"v0.extended").read_bytes())
        (self.dir/"v0.extended").write_bytes(encode(dict(ack, ledger="d"*64)))
        self.assertEqual(self.issues(), [("v0", "fault", "native extension")])

    def test_other_size(self):
        ext = decode((self.dir/"shared.extend").read_bytes())
        (self.dir/"shared.extend").write_bytes(encode(dict(ext, from_B=ext["from_B"]+MIB)))
        self.assertEqual(self.issues(), [("shared", "fault", "native extension")])

    def test_unneeded_extension(self):
        (self.dir/"relay.reserved").chmod(0o600)
        doc = self.docs["relay"]
        (self.dir/"relay.reserved").write_bytes(encode(dict(doc, media_B=doc["budget_B"])))
        self.assertEqual(self.issues(), [("relay", "fault", "native extension")])
        (self.dir/"relay.extend").unlink()
        (self.dir/"relay.extended").unlink()
        self.assertEqual(self.issues(), [])


class Reconstructed(unittest.TestCase):
    """The audit's extension and recorded-cause checks through setup.reconstruct."""
    def setUp(self):
        from i1.records import Recorder
        self.series = s.root()
        self.addCleanup(shutil.rmtree, self.series)
        self.dir = self.series/"attempts"/s.RUN
        self.dir.mkdir(parents=True)
        self.clock = s.Clock(B)
        self.d = timeline.deadlines(s.LIFE, B)
        release.decision.create(self.dir)
        self.lock = Interlock(plan.Context(s.LIFE, s.RUN, B, self.dir), MANIFEST, self.d, self.series, self.clock)
        self.log = Recorder(self.dir/"launcher", s.RUN, "launcher")
        self.addCleanup(lambda: self.log.closing or self.log.close(self.clock(), {}))
        self.storage = ledger()
        self.reserved = live.reserve(self.storage, s.LIFE, s.RUN, live.admit(s.LIFE))
        for role, doc in self.reserved.items():
            immutable(self.dir/(role+".reserved"), doc)
        self.log.put(B-1000, "begin", "launcher", B=B, t0=self.d.t0, manifest=MANIFEST, slot=s.LIFE.stable_id,
                     number=1)
        for i, role in enumerate(self.lock.roles, 1):
            self.log.put(B+i, "spawn", "launcher", role=role, pid=1000+i, start=5000+i, argv="0"*64)
        self.clock.t = self.d.ready
        for role in self.lock.roles:
            g = dict.fromkeys(release.keys(s.LIFE, role), 1)
            self.lock.ready(role, g, [release.GRANT]*release.sessions(s.LIFE, role))

    def note(self, kind, **fields):
        self.log.put(self.clock(), kind, "launcher", **fields)
        if kind == "extend":
            ack = dict(at=self.clock(), ledger=fields["ledger"], role=fields["role"], run=s.RUN, to_B=fields["to_B"])
            (self.dir/(fields["role"]+".extended")).write_bytes(encode(ack))

    def faults(self):
        if not self.log.closing:
            self.log.close(self.clock(), {"children": 0})
        audit = setup.reconstruct(self.lock, self.series, 1)
        return sorted(r[0] for r in audit.issues.rows if r[3] == "native extension"), \
            [r[3] for r in audit.issues.rows if r[3] == "unacknowledged extension"]

    def test_published(self):
        refs = self.lock.references()
        self.clock.t = self.d.publish_from
        self.storage.quota(Remaining(), *s.host(), release=True)
        self.lock.commit(refs, lambda role: True, self.log, lambda: dict(quota=1),
                         extend=lambda: self.lock.extend(self.storage, self.reserved, self.note))
        self.assertEqual(self.faults(), ([], []))
        (self.dir/"v1.extended").unlink()
        self.assertEqual(self.faults(), (["v1"], []), "a release without an acknowledgement passed the audit")

    def test_missing_reservation(self):
        refs = self.lock.references()
        self.clock.t = self.d.publish_from
        self.storage.quota(Remaining(), *s.host(), release=True)
        self.lock.commit(refs, lambda role: True, self.log, lambda: dict(quota=1),
                         extend=lambda: self.lock.extend(self.storage, self.reserved, self.note))
        (self.dir/"v2.reserved").unlink()
        if not self.log.closing:
            self.log.close(self.clock(), {"children": 0})
        complete = setup.reconstruct(self.lock, self.series, 1, complete=True)
        partial = setup.reconstruct(self.lock, self.series, 1)
        self.assertEqual(([r[0] for r in complete.issues.rows if r[3] == "native extension"],
                          [r[0] for r in partial.issues.rows if r[3] == "native extension"]), (["v2"], []),
                         "a published attempt lost a media role's reservation unnoticed")

    def test_withheld_extension_recorded(self):
        self.clock.t = self.d.ready+10
        self.lock.withhold()
        self.log.put(self.d.ready+5, "stop", "launcher", error=supervisor.EXTENSION)
        self.assertEqual(self.faults(), ([], ["unacknowledged extension"]))


class RunnerBindings(unittest.TestCase):
    """Unusable participant bindings refuse before any record, spend or port."""
    def test_unusable_bindings_refuse(self):
        from types import SimpleNamespace
        from i2.entry import runner
        tmp, path, series = s.series()
        self.addCleanup(shutil.rmtree, tmp)
        b = s.Builder(path, series.stable_id)
        b.ladder.initialize()
        b.offline(1, 2)
        sha = b.grant("readiness_row", "row-3", 1)
        args = SimpleNamespace(action="readiness_row", target="row-3", attempt=1, authorization=sha, inputs=s.INPUTS,
                               root=str(path))

        def tree():
            return sorted((str(p.relative_to(path)), p.read_bytes() if p.is_file() else b"") for p in path.rglob("*"))
        before = tree()
        try:
            runner.dispatch(args, series, runner.Bindings(command=None, prepare=None, host=s.host, ports=()))
            error = None
        except Exception as exc:
            error = (type(exc).__name__, str(exc))
        self.assertEqual((error, tree() == before), (("Refused", "participant bindings"), True),
                         "unusable bindings reached the ladder")


class Usage(unittest.TestCase):
    """RECORD 6 decision 3: rows 9-12 record native bytes against the media share."""
    def test_native_usage(self):
        tmp = s.root()
        self.addCleanup(shutil.rmtree, tmp)
        for role, media in (("relay", 4*MIB), ("v0", 2*MIB)):
            immutable(tmp/(role+".reserved"), dict(role=role, run=s.RUN, budget_B=MIB, media_B=media, bound_B=1,
                                                   rows=1))
        with self.assertRaises((ValueError, OSError)):
            readiness.native_usage(tmp)
        usage = s.usage(native_B=MIB, media_B=2*MIB)
        readiness.check_storage(readiness.ROWS[8], dict(entry="yes", status="pending", storage=usage))
        self.assertFalse(usage["over"])
        self.assertTrue(s.usage(native_B=MIB+1, media_B=2*MIB)["over"])

    def test_ledger_requires_record(self):
        tmp, path, series = s.series()
        self.addCleanup(shutil.rmtree, tmp)
        b = s.Builder(path, series.stable_id)
        b.ladder.initialize()
        b.through(8)
        run = b.start(9)
        self.assertRaisesRegex(ValueError, "storage record", b.ladder.settle, 9, 1, s.entered(run), b.clock)
        self.assertEqual(b.ladder.settle(9, 1, s.entered(run, storage=s.usage()), b.clock)["next"], ("review", 9))

    def test_storage_usage(self):
        from i2.entry import runner
        tmp = s.root()
        self.addCleanup(shutil.rmtree, tmp)
        self.assertEqual(runner.storage_usage(readiness.ROWS[8], tmp, "yes"), (None, True),
                         "an entered row 9 without its record did not hold")
        self.assertEqual(runner.storage_usage(readiness.ROWS[8], tmp, "no"), (None, False))
        immutable(tmp/"v0.reserved", dict(role="v0", run=s.RUN, budget_B=MIB, media_B=2*MIB, bound_B=1, rows=1))
        self.assertEqual(runner.storage_usage(readiness.ROWS[8], tmp, "yes"), (None, True),
                         "a record of one role closed the row's check")
        for role in ("relay", "shared", "v1", "v2"):
            immutable(tmp/(role+".reserved"), dict(role=role, run=s.RUN, budget_B=MIB, media_B=2*MIB, bound_B=1,
                                                   rows=1))
        self.assertEqual(runner.storage_usage(readiness.ROWS[8], tmp, "yes"), (None, True))
        self.assertEqual(runner.storage_usage(readiness.ROWS[2], tmp, "yes"), (None, False))

    def test_record_shape(self):
        row = readiness.ROWS[8]
        good = dict(entry="yes", status="pending", storage=s.usage())
        readiness.check_storage(row, good)
        for name, record in (("missing", None), ("flag", dict(s.usage(), over=True)),
                             ("role flag", dict(s.usage(), roles=dict(s.usage()["roles"],
                                                                      relay=dict(media_B=2, native_B=2, over=False)))),
                             ("keys", dict(s.usage(), extra=1)), ("empty", dict(roles={}, over=False)),
                             ("subset", s.usage(roles=("relay", "shared", "v0", "v1")))):
            with self.subTest(name):
                self.assertRaisesRegex(ValueError, "storage record", readiness.check_storage, row,
                                       dict(good, storage=record))
        readiness.check_storage(row, dict(entry="no", storage=None))
        self.assertRaisesRegex(ValueError, "storage record", readiness.check_storage, readiness.ROWS[5],
                               dict(entry="yes", storage=s.usage()))


class Gate(unittest.TestCase):
    """The comparison refuses before its spend while the storage check is open."""
    def ladder(self, over=()):
        tmp, path, series = s.series()
        self.addCleanup(shutil.rmtree, tmp)
        b = s.Builder(path, series.stable_id)
        b.ladder.initialize()
        b.through(8)
        for row in readiness.STORAGE_ROWS:
            usage = s.usage(native_B=(1 << 29)+1 if row in over else 1 << 29)
            b.media(row, lambda run, u=usage: s.entered(run, storage=u))
        b.through(13, first=13)
        _, inputs = b.adopt()
        return path, series, b, inputs

    def test_closed_check(self):
        path, series, b, inputs = self.ladder()
        self.assertEqual(readiness.storage_open(b.ladder.ledger()), [])
        readiness.storage_check(path, series.stable_id)

    def test_over_half(self):
        path, series, b, inputs = self.ladder(over=(11,))
        self.assertEqual(readiness.storage_open(b.ladder.ledger()), ["row 11 native bytes above half of the media share"])
        self.assertRaisesRegex(ValueError, "storage check open", readiness.storage_check, path, series.stable_id)
        decision = b.grant("readiness_review", readiness.STORAGE, 1, inputs)
        b.ladder.storage_decision(decision, inputs, "77"*32, b.clock)
        self.assertEqual(readiness.storage_open(b.ladder.ledger()), [], "a later student decision did not close it")
        self.assertTrue((path/"authority"/"consumed"/decision).exists())
        rec = [r for r in b.ladder.records() if r["kind"] == readiness.STORAGE]
        self.assertEqual([(r["decision"], r["authorization"]) for r in rec], [("77"*32, decision)])

    def test_unchecked(self):
        led = readiness.Ledger()
        unchecked = [f"row {n} storage unchecked" for n in readiness.STORAGE_ROWS]
        self.assertEqual(readiness.storage_open(led), unchecked)
        led.results = {n: [dict(entry="no", storage=None)] for n in readiness.STORAGE_ROWS}
        self.assertEqual(readiness.storage_open(led), unchecked, "a withheld start closed the check")
        led.results[9] = [dict(entry="yes", storage=s.usage())]
        led.results[10].append(dict(entry="yes", storage=None))
        self.assertEqual(readiness.storage_open(led), unchecked[1:])

    def test_decision_needs_rows(self):
        tmp, path, series = s.series()
        self.addCleanup(shutil.rmtree, tmp)
        b = s.Builder(path, series.stable_id)
        b.ladder.initialize()
        b.through(10)
        sha = b.grant("readiness_review", readiness.STORAGE, 1)
        self.assertRaisesRegex(ValueError, "storage decision order", b.ladder.storage_decision, sha, s.INPUTS,
                               "77"*32, b.clock)
        self.assertFalse((path/"authority"/"consumed"/sha).exists(), "a refused decision spent its authorization")

    def test_series_refuses_before_spend(self):
        from i2 import cursor
        from i2.entry.authority import Authorization, record
        path, series, b, inputs = self.ladder(over=(9,))
        runner = comparison.Runner(series)
        state = runner.cursor.status()
        slot = order.comparison()[state.index].slot
        p = cursor.Permission(series.stable_id, state.head, slot.stable_id, state.number, "00000000000000f1", 1_000,
                              "bb"*32, False)
        sha = record(path, Authorization("comparison_step", series.stable_id, slot.stable_id, state.number, inputs,
                                         "bb"*32, "coordinator", 0, 2**63))
        called, error = [], None
        def capacity():
            called.append("admission")
            return s.host()
        try:
            runner.step(p, sha, inputs, lambda *a: called.append(a), capacity, None, admission=shares)
        except Exception as exc:
            error = str(exc)
        self.assertEqual(((path/"authority"/"consumed"/sha).exists(), len(called), str(error).startswith(
            "storage check open")), (False, 0, True), "an open storage check spent a comparison")


class Sequence(unittest.TestCase):
    """Real time with inert participants and the real W4 Storage: reservation,
    spawn, release barrier, extension, acknowledgement, staging, production, end."""
    def run_attempt(self, slot, behavior=None, admission=None, reserved=False, handoff=None):
        series = s.root()
        self.addCleanup(shutil.rmtree, series)
        directory = series/"attempts"/s.RUN
        directory.parent.mkdir()
        if reserved:
            directory.mkdir(mode=0o700)
        storage = ledger()
        rest = Remaining()
        kw = s.bound(series, 1, slot=slot, storage=storage, reserved=reserved,
                     **({} if admission is None else dict(admission=admission)))
        att, d, audit, end = live.attempt(directory, slot, 1, s.RUN, prepare=s.synthetic(behavior, series),
                                          command=s.command, series_root=series,
                                          precheck=comparison.release_check(storage, rest, s.host), ports=(),
                                          handoff=handoff, **kw)
        return directory, storage, d, audit, end

    def observe(self, directory, storage, d, audit, end, budgets):
        """Deterministic facts of one attempt, asserted in the test methods."""
        due = sorted(r for r, x in budgets.items() if x["media_B"] > x["budget_B"])
        found = rows(directory)
        steps = ("begin", "spawn", "ready", "extend", "extended", "publish", "observed")
        sequence = []
        for _, _, kind, _, _ in found:
            if kind in steps and (not sequence or sequence[-1] != kind):
                sequence.append(kind)
        first = {}
        for _, t, kind, _, f in found:
            first.setdefault(kind, t)
        acknowledged = (directory/"release.json").exists()
        if acknowledged:
            doc = load(directory/"release.json")
            for role in due:
                try:
                    ext, ack = (decode((directory/(role+n)).read_bytes()) for n in (".extend", ".extended"))
                except OSError:
                    acknowledged = False
                    continue
                acknowledged &= (ext["ledger"] == ack["ledger"] and ext["to_B"] == ack["to_B"] == budgets[role]["media_B"]
                                 and d.publish_from <= ack["at"] <= doc["at"] <= first.get("publish", 0) <= d.publish_to)
        ends = [load(directory/(r+".end")) if (directory/(r+".end")).exists() else {} for r in budgets]
        produced = all(e.get("generated") == s.generated(r, d.duration*30//1_000_000, d.t0)["generated"]
                       for e, r in zip(ends, budgets))
        return dict(reserved=not storage.pending and set(budgets) <= storage.files.keys(),
                    media_B=all(load(directory/(r+".reserved"))["media_B"] == x["media_B"] for r, x in budgets.items()),
                    sequence=sequence, extended=sorted(f["role"] for _, _, k, _, f in found if k == "extend"),
                    acknowledged=acknowledged, produced=produced,
                    audit=(audit.facts.entry, [(r[0], r[2], r[3]) for r in audit.blocking], (end or {}).get("clean")),
                    archive=(load(directory/"archive.json")["status"], storage.totals["private_archive"] > 0))

    @staticmethod
    def expected(budgets):
        return dict(reserved=True, media_B=True, sequence=["begin", "spawn", "ready", "extend", "extended", "publish",
                                                           "observed"],
                    extended=sorted(r for r, x in budgets.items() if x["media_B"] > x["budget_B"]),
                    acknowledged=True, produced=True, audit=("yes", [], True), archive=("retained", True))

    def test_lifecycle(self):
        budgets = live.admit(s.LIFE)["native"]
        from i2.entry import ledger as owner
        directory, storage, d, audit, end = self.run_attempt(s.LIFE)
        self.assertEqual(self.observe(directory, storage, d, audit, end, budgets), self.expected(budgets))
        ctx = plan.Context(s.LIFE, s.RUN, d.B, directory)
        sha = load(directory/"w4.settled")["head"]
        recovered = owner.recover(ctx, 1, sha)
        self.assertFalse(recovered.pending)
        self.assertEqual(storage.raw_inventory(), recovered.raw_inventory())
        for role in budgets:
            self.assertEqual(recovered.settlement[role], owner.native_inventory(directory, role))
        recovered.append("score", "first", b"verified storage only")
        self.assertEqual(recovered.raw, storage.raw_inventory())
        with self.assertRaises(ValueError):
            owner.recover(ctx, 1, "0"*64)

    def test_pressure(self):
        budgets = live.admit(s.PRESSURE)["native"]
        directory, *rest = self.run_attempt(s.PRESSURE, handoff=s.handoff(s.PRESSURE.profile))
        expected = self.expected(budgets)
        expected["audit"] = ("yes", [("proxy", "gap", "proxy capture")], True)
        self.assertEqual(self.observe(directory, *rest, budgets), expected)
        self.assertFalse((directory/"proxy.extend").exists() or (directory/"proxy.reserved").exists())

    def test_comparison(self):
        budgets = live.admit(COMPARISON)["native"]
        directory, *rest = self.run_attempt(COMPARISON, reserved=True,
                                            handoff=s.handoff(COMPARISON.profile))
        expected = self.expected(budgets)
        expected["audit"] = ("yes", [("proxy", "gap", "proxy capture")], True)
        self.assertEqual(self.observe(directory, *rest, budgets), expected)

    def test_missing_acknowledgement_withholds(self):
        directory, storage, d, audit, end = self.run_attempt(s.LIFE, {"v1": {"extension": "none"}})
        self.assertFalse(directory.joinpath("release.json").exists() or directory.joinpath("release.staged").exists(),
                         "released without the acknowledgement")
        self.assertTrue((directory/"withheld").exists())
        kinds = [(r[2], r[4]) for r in rows(directory)]
        withheld = [f for k, f in kinds if k == "extension_withheld"]
        self.assertEqual([(f["cause"], f["missing"]) for f in withheld], [("late acknowledgement", ["v1"])])
        self.assertIn("extension", [f.get("error") for k, f in kinds if k == "stop"])
        for role in plan.topology(s.LIFE):
            self.assertEqual(load(directory/(role+".closed"))["generated"], 0)
            self.assertFalse((directory/(role+".end")).exists(), "production without a release")
        f = audit.facts
        self.assertEqual((f.entry, f.zero_production, f.retry_evidence), ("no", True, False))
        self.assertIn("unacknowledged extension", [r[3] for r in audit.blocking])
        from i2.entry import runner
        self.assertEqual(runner.classify(readiness.ROWS[2], 1, audit, end), ("hold", []))

    def test_late_acknowledgement_withholds(self):
        directory, storage, d, audit, end = self.run_attempt(s.LIFE, {"v2": {"extension": "late",
                                                                            "ack_delay_us": 700_000}})
        self.assertFalse((directory/"release.json").exists())
        self.assertEqual(audit.facts.entry, "no")
        self.assertIn("unacknowledged extension", [r[3] for r in audit.blocking])

    def test_mismatched_acknowledgement_withholds(self):
        directory, storage, d, audit, end = self.run_attempt(s.LIFE, {"v0": {"extension": "mismatch"}})
        self.assertFalse((directory/"release.json").exists())
        withheld = [r[4] for r in rows(directory) if r[2] == "extension_withheld"]
        self.assertEqual([f["cause"] for f in withheld], ["extension acknowledgement"])


class RowStorage(unittest.TestCase):
    """The runner records rows 9-12 native bytes against the media share."""
    def test_row_nine_records_usage(self):
        import i2_run
        from i2.entry import authority, runner
        tmp, path, series = s.series()
        self.addCleanup(shutil.rmtree, tmp)
        b = s.Builder(path, series.stable_id)
        b.ladder.initialize()
        b.through(8)
        sha = b.grant("readiness_row", "row-9", 1)
        prepare = s.synthetic({"v0": {"setup_bytes": 16*MIB}}, path)
        bindings = runner.Bindings(command=s.command, prepare=prepare, host=s.host, ports=())
        argv = ["readiness_row", "--root", str(path), "--authorization", sha, "--inputs", s.INPUTS,
                "--target", "row-9", "--attempt", "1"]
        self.assertEqual(i2_run.main(argv, bindings=bindings), 0)
        result = [r for r in b.ladder.records() if r["kind"] == "result"][-1]
        self.assertEqual((result["row"], result["entry"], result["status"]), (9, "yes", "hold"))
        native = live.admit(s.FULL)["native"]
        self.assertEqual(result["storage"]["roles"], {
            r: dict(media_B=x["media_B"], native_B=4096, over=False) for r, x in native.items()})
        self.assertFalse(result["storage"]["over"])
        setup = result["storage"].get("setup", {})
        self.assertEqual(setup.get("roles"), {
            r: dict(budget_B=x["budget_B"], native_peak_B=16*MIB if r == "v0" else 0) for r, x in native.items()})
        attempt = path/"readiness"/"row-9"/result["run"]
        guard = load(attempt/"guard.end")
        self.assertEqual(setup["before_us"], timeline.deadlines(s.FULL, guard["B"]).publish_from)
        self.assertGreater(setup["samples"], 0)
        self.assertEqual(setup["samples"], guard["setup"]["samples"])
        self.assertTrue((attempt/"v0.extended").exists(), "row 9 ran without its native extension")
        self.assertTrue((path/"authority"/"consumed"/sha).exists())

    def test_unread_usage_holds(self):
        import i2_run
        from i2.entry import runner
        tmp, path, series = s.series()
        self.addCleanup(shutil.rmtree, tmp)
        b = s.Builder(path, series.stable_id)
        b.ladder.initialize()
        b.through(8)
        sha = b.grant("readiness_row", "row-9", 1)
        bindings = runner.Bindings(command=s.command, prepare=s.synthetic({}, path), host=s.host, ports=())
        argv = ["readiness_row", "--root", str(path), "--authorization", sha, "--inputs", s.INPUTS,
                "--target", "row-9", "--attempt", "1"]
        with mock.patch.object(readiness, "native_usage", side_effect=OSError("unreadable")):
            try:
                rc = i2_run.main(argv, bindings=bindings)
            except Exception as exc:
                rc = type(exc).__name__
        result = [(r["row"], r["entry"], r["status"]) for r in b.ladder.records() if r["kind"] == "result"]
        self.assertEqual((rc, result[-1:]), (0, [(9, "yes", "hold")]), "an unread storage record did not hold")



class Adoption(unittest.TestCase):
    """The storage check never stands in for the adoption (LD F4 with RECORD 6)."""
    def test_adoption_before_storage(self):
        from i2 import cursor
        from i2.entry.authority import Authorization, record
        tmp, path, series = s.series()
        self.addCleanup(shutil.rmtree, tmp)
        b = s.Builder(path, series.stable_id)
        b.ladder.initialize()
        b.through(12)
        runner = comparison.Runner(series)
        state = runner.cursor.status()
        slot = order.comparison()[state.index].slot
        p = cursor.Permission(series.stable_id, state.head, slot.stable_id, state.number, "00000000000000f2", 1_000,
                              "bb"*32, False)
        sha = record(path, Authorization("comparison_step", series.stable_id, slot.stable_id, state.number, s.INPUTS,
                                         "bb"*32, "coordinator", 0, 2**63))
        called, error = [], None
        try:
            runner.step(p, sha, s.INPUTS, lambda *a: called.append(a), s.host, None, admission=shares)
        except Exception as exc:
            error = str(exc)
        self.assertEqual((readiness.storage_open(b.ladder.ledger()), (path/"authority"/"consumed"/sha).exists(),
                          len(called), str(error).startswith("readiness not adopted")), ([], False, 0, True),
                         "a closed storage check let an unadopted ladder spend a comparison")



class GaugeRace(unittest.TestCase):
    """A file that vanishes between the guard's listing and its lstat (a role's
    temporary gauge or acknowledgement) counts 0; it never faults the sampler."""
    def test_vanished_file(self):
        tmp = s.root()
        self.addCleanup(shutil.rmtree, tmp)
        (tmp/"kept").write_bytes(b"x"*5000)
        gone = tmp/".v0.extended.tmp"
        gone.write_bytes(b"y"*100)
        expected = supervisor.allocated(tmp/"kept")
        real = supervisor.allocated

        def vanish(path):
            if path == gone:
                path.unlink()       # vanished after listing, immediately before lstat
            return real(path)
        with mock.patch.object(supervisor, "allocated", vanish):
            try:
                row = s.gauge(tmp).read()
            except FileNotFoundError:
                row = None
        self.assertEqual(None if row is None else (row["output_B"], gone.exists()), (expected, False),
                         "a vanished temporary file faulted the guard's sample")


class SetupObservation(unittest.TestCase):
    def test_one_metadata_read_per_file(self):
        """An isolated safety bin with a fixed cost for each file stat."""
        from i2.capture import safety
        tmp = s.root()
        self.addCleanup(shutil.rmtree, tmp)
        paths = {tmp/f"part-{i}" for i in range(40)}
        for path in paths:
            path.write_bytes(b"abc")
        expected = sum(map(supervisor.allocated, paths))
        clock = s.Clock(B)
        gauge = s.gauge(tmp, clock=clock)
        samples, stops = [], []

        def charged(method):
            def read(path):
                if path in paths:
                    clock.t += 900
                return method(path)
            return read

        def emit(sample, row):
            samples.append((sample.valid, row["output_B"], row["end_us"]-B))
            return True

        with (mock.patch.object(Path, "is_file", charged(Path.is_file)),
              mock.patch.object(Path, "is_symlink", charged(Path.is_symlink)),
              mock.patch.object(Path, "lstat", charged(Path.lstat))):
            ok = safety.sample_loop(B, lambda: B if samples else None, gauge.read, emit,
                                    lambda *reason: stops.append(reason), clock=clock)
        self.assertTrue(ok, (samples, stops))
        self.assertEqual(samples, [(True, expected, len(paths)*900)])
        self.assertEqual(stops, [])

    def test_scans(self):
        tmp = s.root()
        self.addCleanup(shutil.rmtree, tmp)
        clock = s.Clock(B)
        gauge = s.gauge(tmp, clock=clock, setup_until=B+2)
        (tmp/"relay"/"nested").mkdir(parents=True)
        (tmp/"relay"/"nested"/"shard").write_bytes(b"x")
        (tmp/"relay"/"seal").write_bytes(b"x"*4100)
        (tmp/"v0").mkdir()
        (tmp/"v0"/"link").symlink_to(tmp/"relay"/"seal")
        (tmp/"v0.reserved").write_bytes(b"x")
        row = gauge.read()
        self.assertEqual((row["output_B"], row["loss"]), (16384, False))
        self.assertEqual(gauge.setup_peak_B, dict(relay=12288, shared=0, v0=0, v1=0, v2=0))
        (tmp/"relay"/"seal").unlink()
        clock.t += 1
        gauge.read()
        self.assertEqual(gauge.setup_peak_B["relay"], 12288)
        # This scan ends exactly at publish_from, before staging but already
        # potentially concurrent with an extension. Only the total may grow.
        clock.t += 1
        with (tmp/"v0"/"post").open("wb") as f:
            f.truncate(Caps().setup+1)
        self.assertTrue(gauge.read()["storage_over"])
        self.assertEqual((gauge.setup_samples, gauge.setup_peak_B["v0"]), (2, 0))

    def test_provenance(self):
        reservations = dict(relay=dict(budget_B=3*MIB, media_B=8*MIB))
        end = dict(setup=dict(peak_B=dict(relay=12345), samples=7, before_us=B))
        obs = readiness.setup_usage(reservations, end)
        self.assertEqual(obs["roles"], dict(relay=dict(budget_B=3*MIB, native_peak_B=12345)))
        self.assertEqual((obs["source"], obs["period_us"], obs["samples"], obs["before_us"]),
                         ("guard.end/setup", 100_000, 7, B))
        self.assertIn("max(logical, allocated)", obs["limits"])
        self.assertIn("unplanned withheld teardown", obs["limits"])
        for missing in (None, {}, dict(setup=dict(peak_B=None))):
            self.assertIsNone(readiness.setup_usage(reservations, missing)["roles"]["relay"]["native_peak_B"])

    def test_media_only(self):
        tmp, path, series = s.series()
        self.addCleanup(shutil.rmtree, tmp)
        b = s.Builder(path, series.stable_id)
        b.ladder.initialize()
        b.through(8)
        for n in readiness.STORAGE_ROWS:
            observation = dict(roles=dict(v0=dict(budget_B=MIB, native_peak_B=2*MIB)))
            usage = dict(s.usage(native_B=MIB, media_B=2*MIB), setup=observation)
            b.media(n, lambda run: s.entered(run, storage=usage))
        ledger = b.ladder.ledger()
        self.assertEqual(readiness.storage_open(ledger), [])
        for n in readiness.STORAGE_ROWS:
            self.assertEqual(ledger.results[n][-1]["storage"]["setup"], observation)
        over = dict(s.usage(native_B=MIB+1, media_B=2*MIB), setup=None)
        ledger.results[11][-1]["storage"] = over
        self.assertEqual(readiness.storage_open(ledger), ["row 11 native bytes above half of the media share"])


if __name__ == "__main__":
    unittest.main()


NET = dict(relay=1784.257, shared=1775.931, v0=1774.830, v1=1769.316, v2=1769.316)


class ControlBudget(unittest.TestCase):
    def test_census(self):
        regular = [160845, 39424, 56228, 39428, 39428]
        full = [548877, 126940, 135288, 106672, 106672]
        for slot, planned, setup, shares in (
                (s.LIFE, [209401, 50885, 67085, 49441, 49441], regular, [117, 28, 41, 28, 28]),
                (s.PRESSURE, [64760, 70196], [43112, 56228], [78, 102]),
                (s.FULL, full, regular, [83, 20, 29, 20, 20]),
                (COMPARISON, full, regular, [83, 20, 29, 20, 20])):
            b = live.admit(slot)["native"]
            roles = [r for r in NET if r in b]
            self.assertEqual([b[r]["rows"] for r in roles], planned)
            self.assertEqual([b[r]["setup_rows"] for r in roles], setup)
            self.assertEqual([b[r]["budget_B"]//MIB for r in roles], shares)

    def test_free_price(self):
        for role, x in live.budget(s.FULL)["native"].items():
            # Only the modeled frees get a discount. queue::tests::control_frames
            # checks the canonical LF-inclusive charge at maximum field widths.
            frees = release.sessions(s.FULL, role)*(16384+1024)
            priced = x["bound_B"]-frees*(live.WIDTH-256)
            self.assertEqual(priced, dict(relay=877713664, shared=201793536, v0=216756736,
                                          v1=165473280, v2=165473280)[role])
            self.assertLess(priced, x["media_B"])
