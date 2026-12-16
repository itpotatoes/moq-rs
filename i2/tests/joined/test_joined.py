"""Cross-language control cases. Run with python -B -m i2.tests.joined."""
from functools import cache
import os
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from i1.common import decode, digest
from i1.launch import load
from i2 import integration, plan
from i2.entry import channels, readiness, review, runner
from . import driver, evidence as e, replay


@cache
def attempt(case, slot):
    # Attribution and archive-size regressions inspect the same completed attempts.
    folder = Path(os.environ["I2_W8_JOINED"])/case
    r = driver.run(folder, case, slot)
    print(folder, r.attempt.run, r.audit.facts.entry, flush=True)
    return r


@cache
def direct():
    r = attempt("a", driver.A)
    return r, r.export()


@unittest.skipUnless(os.environ.get("I2_W8_JOINED"), "use python -B -m i2.tests.joined")
class Joined(unittest.TestCase):
    def classify(self, r, expected):
        row = next(x for x in readiness.ROWS if x.slot == r.attempt.slot)
        self.assertEqual(runner.classify(row, 1, r.audit, r.end)[0], expected, r.audit.issues.rows)

    def entered(self, case, slot, elapsed):
        r, journal = direct() if case == "a" else (attempt(case, slot), None)
        self.assertEqual(r.audit.facts.entry, "yes")
        self.assertFalse(r.audit.hold, r.audit.issues.rows)
        if r.cursor is None:
            self.classify(r, "pending")
        rid = e.publication(r)
        native = e.settlement(r)
        span = e.span(r, rid, native)
        self.assertEqual(span.elapsed_us, elapsed)
        self.assertEqual(span.terminal, elapsed is not None and elapsed < r.d.duration)
        shaped = e.link(r) if r.document else None
        b = (r.path/"barrier.json").exists()
        self.assertEqual(b, slot == driver.B)
        owners = {x["role"]: x["barrier_inode"] for _, _, k, _, x in e.launcher(r)
                  if k == "spawn" and "barrier_inode" in x}
        if b:
            self.assertIn("barrier.json", review.inventory(r.path, r.attempt))
            self.assertEqual((set(owners), len(set(owners.values()))), ({"shared", "relay"}, 2))
            self.assertEqual(e.document(r, "barrier.json"), dict(version="mv.i2.barrier.1",
                             run=r.attempt.run, slot=slot.stable_id, owners=owners))
        else:
            self.assertFalse(owners)
            self.assertFalse(any(k == "Barrier" for src in native.values() for _, _, k, _ in src.rows))
        result = replay.check(r, native, journal or r.export(), span, shaped)
        return r, native, result

    def test_a(self):
        r, native, _ = self.entered("a", driver.A, 1_000_000)
        self.assertEqual(set(native), {"relay", "shared", "v0", "v1", "v2"})
        self.assertEqual([r.audit.ends[role]["generated"] for role in sorted(native)], [0, 120, 30, 30, 30])
        self.assertFalse(list(r.path.glob("*.closed")))
        self.assertFalse(list(r.path.glob("*.revoked")))

    def test_b(self):
        r, native, result = self.entered("b", driver.B, 1_000_000)
        self.assertTrue(result.exercises["partial_barrier"])
        relay = native["relay"].rows
        signals = [(at, x["signal"], x["opportunity"]) for _, at, k, x in relay if k == "Barrier"]
        self.assertEqual([x[1] for x in signals], ["visible", "partial", "open_before_prefix", "cancel_v1"])
        [partial] = [x for _, _, k, x in relay if k == "JoinedPartial"]
        self.assertLess(32, partial["read"])
        self.assertEqual(partial["read"]+1, partial["size"])
        packets = [bytes(x["packet"]) for _, _, k, x in native["shared"].rows if k == "JoinedPacket"]
        expected = [int(r.attempt.run, 16).to_bytes(8, "little")+(driver.GOLD/name).read_bytes()[8:]
                    for name in ("visible.bin", "partial.bin")]
        self.assertEqual(packets, expected)
        key = signals[-1][2]
        self.assertEqual((key["viewer"], key["index"]), (1, 4))
        self.assertEqual(signals[-2][2], key)
        charges = [(at, x) for _, at, k, x in relay if k == "Charge" and x["work"]["logical"] == key]
        self.assertEqual([x["action"] for _, x in charges], ["acquire", "release"])
        self.assertEqual(charges[0][1]["charge_id"], charges[1][1]["charge_id"])
        self.assertLessEqual(signals[-2][0], charges[1][0])
        self.assertLessEqual(charges[1][0], signals[-1][0])
        self.assertEqual([x["index"] for _, _, k, x in relay if k == "JoinedRead"][-1], 89)

    def test_pressure(self):
        self.entered("pressure", driver.PRESSURE, 4_000_000)

    def test_concurrent(self):
        self.entered("concurrent", driver.CONCURRENT, 14_000_000)

    def test_complete(self):
        r, native, _ = self.entered("complete", driver.COMPARISON, 14_000_000)
        for media, role in (("picture", "shared"), ("tick", "shared"), ("report", "v0")):
            _, _, _, _, example = load(driver.GOLD/(media+".row"))
            last = [x for _, _, k, x in native[role].rows if k == "Generation"
                    and x["schedule"]["key"]["media"] == media][-1]
            delta = r.d.t0-example["schedule"]["t0_us"]
            expected = example["schedule"]
            expected["key"]["slot_id"] = r.attempt.slot.stable_id
            for key in ("t0_us", "scheduled_us", "deadline_us"):
                expected[key] += delta
            example["generated_us"] += delta
            self.assertEqual(last, example)
        self.assertEqual(r.audit.ends["shared"]["through_us"]-r.d.t0, 13_988_888)
        self.assertEqual(r.audit.ends["v0"]["through_us"]-r.d.t0, 13_966_666)
        self.assertEqual(load(r.root.parent/"control.json")["result"]["disposition"]["verdict"], "CLEAN")

    def test_terminal(self):
        r, native, _ = self.entered("terminal", driver.COMPARISON, 5_000_000)
        self.assertEqual(r.audit.ends["shared"]["generated"], 600)
        for _, _, kind, row in native["relay"].rows:
            if kind == "i2_accept_stop":
                self.assertEqual(row.keys(), load(driver.GOLD/"terminal.row")[4].keys())
                self.assertEqual(row["actual"]-r.d.t0, 5_000_000)

    def test_before(self):
        r, _, _ = self.entered("before", driver.COMPARISON, 0)
        self.assertTrue(r.audit.facts.zero_production)
        self.assertEqual(r.audit.ends["proxy"]["generated"], 51)
        self.assertEqual(load(r.root.parent/"control.json")["index"], 1)

    def test_positive_elapsed(self):
        r, native, _ = self.entered("positive_elapsed", driver.COMPARISON, None)
        self.assertTrue(r.audit.facts.zero_production)
        self.assertEqual({x["actual"]-r.d.t0 for src in native.values() for _, _, k, x in src.rows
                          if k == "i2_accept_stop"}, {1})
        self.assertEqual(load(r.root.parent/"control.json")["index"], 0)

    def stopped(self, case, slot=driver.A, expected="hold"):
        r = attempt(case, slot)
        self.assertFalse((r.path/"release.json").exists())
        self.assertFalse(list(r.path.glob("*.observed")))
        self.assertFalse(any(
            (r.path/(role+".end")).exists() for role in plan.topology(slot)))
        self.assertFalse(any(x["state"] == "PUBLISHED" for x in e.decisions(r)))
        self.classify(r, expected)
        return r

    def test_safety(self):
        r = self.stopped("safety")
        [turn] = e.decisions(r)
        self.assertEqual((turn["state"], turn["source"]), ("INHIBITED", "guard"))
        self.assertTrue((r.path/"joined.stop").exists())
        self.assertLessEqual(e.document(r, "release.staged")["at"], turn["at"])
        self.assertEqual(e.document(r, "safety-stop.json"), r.end["stop"])
        self.assertTrue(r.audit.facts.possible_release)
        self.assertFalse(r.audit.facts.retry_evidence)

    def test_recorder(self):
        r = self.stopped("recorder")
        [turn] = e.decisions(r)
        self.assertEqual((turn["state"], turn["source"]), ("INHIBITED", "launcher"))
        seal, _ = load(r.path/"launcher"/"seal")
        self.assertEqual(seal["first_loss"][2:], ["launcher", "record"])
        self.assertGreater(seal["lost"], 0)
        self.assertEqual(seal["attempted"]["injection"], 1)
        self.assertFalse(r.audit.journal_intact)

    def withheld(self, case, expected):
        r = self.stopped(case, driver.PRESSURE, expected)
        self.assertTrue(r.audit.facts.withheld and r.audit.facts.zero_production)
        self.assertEqual(r.audit.facts.retry_evidence, expected == "retry")
        for role in r.audit.spawned:
            closed = e.document(r, role+".closed", "proxy.closed" if role == "proxy" else "relay.closed")
            self.assertFalse(closed["released"] or closed["generated"])
            self.assertEqual(r.audit.exits[role][1], 0)
        facts = e.document(r, "proxy.facts", "withheld.facts")
        self.assertEqual((facts["status"], facts["granted_sends_after_t0"]), ("withheld", 0))
        for src in e.settlement(r).values():
            self.assertEqual([x for _, _, k, x in src.rows if k == "setup_join"],
                             [load(driver.GOLD/"setup_join.row")[4]])
        return r

    def extension(self, case, why):
        r = self.withheld(case, "hold")
        self.assertEqual(r.audit.cause, "extension")
        ack = e.document(r, "v0.extended", "v0.extended")
        rows = e.launcher(r)
        [(at, x)] = [(t, x) for _, t, k, _, x in rows if k == "extension_withheld"]
        self.assertEqual(x, dict(cause=why, missing=["v0"]))
        self.assertFalse(any(k == "acknowledged" and row["role"] == "v0" for _, _, k, _, row in rows))
        if case == "late":
            self.assertLessEqual(ack["at"], r.d.t0-1_150_000)
            self.assertGreater(at, r.d.t0-1_150_000)
        else:
            self.assertGreater(ack["at"], at)

    def test_late(self):
        self.extension("late", "late acknowledgement")

    def test_future(self):
        self.extension("future", "acknowledgement time")

    def test_unstarted(self):
        r = self.withheld("unstarted", "hold")
        self.assertFalse((r.path/"v0").exists())
        self.assertEqual(e.document(r, "proxy.unstarted")["role"], "v0")
        self.assertEqual(e.document(r, "v0.cancelled")["reason"], "never_started")

    def test_revoke(self):
        r = self.withheld("revoke", "retry")
        self.assertFalse((r.path/"v0.ready").exists())
        rev = e.document(r, "v0.revoked", "v0.revoked")
        arm = e.document(r, "v0.arm.0", "v0.arm.0")
        self.assertFalse(rev["post"])
        for k in ("generation", "binding"):
            self.assertEqual(rev[k], arm[k])

    def test_missing(self):
        r = self.withheld("missing", "retry")
        self.assertEqual(load(r.path/"v0.closed")["cause"], "handshake")
        self.assertFalse((r.path/"relay.ready").exists())
        self.assertLess(r.audit.exits["relay"][0], r.d.ready)

    def test_panic(self):
        r = attempt("panic", driver.A)
        self.classify(r, "hold")
        self.assertEqual(r.audit.facts.entry, "yes")
        self.assertEqual(e.document(r, "v0.observed", "v0.observed")["release"], load(r.path/"release.json")["id"])
        self.assertNotEqual(r.audit.exits["v0"][1], 0)
        self.assertFalse((r.path/"v0.closed").exists() or (r.path/"v0.end").exists())
        rows = e.settlement(r)["v0"].rows
        self.assertEqual([x[2] for x in rows[-2:]], ["owner_join", "quiescent"])
        self.assertIn(("v0", None, "gap", "missing end"), r.audit.blocking)

    def test_proxy_loss(self):
        r = self.stopped("proxy_loss", driver.PRESSURE)
        self.assertTrue((r.path/"proxy.loss").is_dir())
        loss = channels.loss_payload((r.path/"guard.failure").read_bytes().rstrip(b"\0"), r.attempt.run)
        self.assertEqual(loss[0], load(driver.GOLD/"proxy.loss")[0])
        self.assertGreater(loss[-1], 0)
        self.assertEqual(r.end["stop"]["reason"], "proxy loss")
        self.assertIn(("proxy", None, "fault", "proxy loss"), r.audit.blocking)

    def order(self, r, example):
        rows = e.decisions(r)
        golden = [decode(line) for line in (driver.GOLD/example).read_bytes().splitlines(keepends=True)]
        self.assertEqual(rows, [dict(g, at=x["at"], run=r.attempt.run,
                                source="v0" if g["source"] == "relay" else "launcher")
                                for x, g in zip(rows, golden, strict=True)])
        self.classify(r, "hold")
        self.assertTrue((r.path/"v0.loss").is_file())

    def test_role_first(self):
        r = self.stopped("role_first")
        self.order(r, "pre.decision")
        seal, _ = load(r.path/"v0"/"seal")
        self.assertEqual(seal["status"], load(driver.GOLD/"failed.seal")[0]["status"])
        self.assertEqual(seal["first_loss"][2], "v0")
        self.assertEqual(e.document(r, "v0.completion", "failed.completion")["seal_sha256"],
                         digest((r.path/"v0"/"seal").read_bytes()))

    def test_launcher_first(self):
        r = attempt("launcher_first", driver.A)
        self.order(r, "post.decision")
        self.assertEqual(r.audit.facts.entry, "yes")
        self.assertEqual(load(r.path/"release.json"), load(r.path/"release.staged"))
        self.assertFalse(r.audit.facts.retry_evidence)

    def test_production_refusal(self):
        folder = Path(os.environ["I2_W8_JOINED"])
        path = folder/runner.FREEZE
        path.parent.mkdir()
        raw = (folder/"binaries.json").read_bytes()
        path.write_bytes(raw)
        with self.assertRaisesRegex(ValueError, "inventory schema"):
            runner.frozen(folder, digest(raw))


@unittest.skipUnless(os.environ.get("I2_W8_JOINED"), "use python -B -m i2.tests.joined")
class PythonDefects(unittest.TestCase):
    """Cross-check native loss and the W1 catalogue against retained evidence."""
    def test_A01_native_loss_attribution(self):
        r = attempt("role_first", driver.A)
        self.assertEqual([p.name for p in r.path.glob("*.loss")], ["v0.loss"])
        self.assertNotIn("proxy", r.audit.spawned)
        self.assertEqual(e.decisions(r)[0]["source"], "v0")
        faults = [x[0] for x in r.audit.blocking if x[2:] == ("fault", "journal loss")]
        self.assertEqual(faults, ["v0"])

    def test_B04_review_reads_real_W1_ledger(self):
        r, entry = direct()
        native = e.settlement(r)
        span = e.span(r, e.publication(r), native)
        inp, _ = replay.inputs(r, native, entry, span, None)
        folder = r.path/"archive"
        self.assertGreater((folder/"opportunities.json").stat().st_size, 65_536)
        # A W1 input can exceed the control-document limit and still fit
        # the private archive budget. Check it before the end-to-end replay.
        try:
            opportunities = review.load(folder/"opportunities.json")
        except ValueError:
            self.fail("bounded W1 ledger rejected within the archive budget")
        self.assertEqual(opportunities, decode((folder/"opportunities.json").read_bytes()))
        master = load(folder/"master.json")
        identity = SimpleNamespace(stable_id="aa"*32, preflight_sha256=master["preflight_sha256"],
                                   build_sha256=master["build_sha256"])
        evidence = review.Sources(r.attempt, r.path, entry.seal_sha256)

        class Memory:
            def __init__(self, attempt, timeline, sources):
                self.attempt, self.time, self.sources = attempt, timeline, sources
                self.losses, self.incomplete = (), None
                self.links = {(role, x["connection"]): True for role, src in sources.items()
                              for _, _, k, x in src.rows if k == "i2_arm"}

        class ReachedDerive(Exception):
            pass

        # This offline series has no deployment or physical Quinn witnesses.
        # Keep primary, native inventory, W1 reading and projection checks real.
        with (patch.object(readiness, "series_of", return_value=identity),
              patch.object(readiness.Ladder, "ledger", return_value=SimpleNamespace(inputs="ee"*32)),
              patch.object(review.freeze, "candidate", return_value={"commands": ["joined", "a"]}),
              patch.object(review.witnesses, "RetainedCapture", Memory),
              patch.object(review.witnesses, "sockets", return_value=({}, {}, {})),
              patch.object(review.witnesses, "meters", return_value=None),
              patch.object(review.witnesses, "endpoints", return_value=None),
              patch.object(review.witnesses, "host", return_value=None),
              patch.object(integration, "derive", side_effect=ReachedDerive) as derive,
              self.assertRaises(ReachedDerive)):
            review.verify(r.path, r.root, r.attempt, r.audit.facts, entry.seal_sha256, r.auth,
                          evidence, None, epoch=r.d.B)
        self.assertEqual(derive.call_args.args[1].frames, inp.frames)
