"""§7.2 rows 1-13: order, authorizations, retries, suite limits, reviews, carried pending."""
from dataclasses import asdict
import os
import shutil
import time
import unittest
from unittest.mock import patch

from i1.common import decode, digest, encode
from i2 import schema as c
from i2.entry import authority, readiness
from i2.link import suite as w6, verify
from i2.tests.entry import support as s
from i2.tests.entry.support import EVIDENCE, INPUTS, PROTOCOL, entered, withheld
from i2.validity import EntryFacts, scope



def setUpModule():
    from i2.tests.entry.support import synthetic_inventory
    synthetic_inventory()


class Base(unittest.TestCase):
    def setUp(self):
        tmp, self.root, self.series = s.series()
        self.addCleanup(shutil.rmtree, tmp)
        self.b = s.Builder(self.root, self.series.stable_id)
        self.ladder = self.b.ladder
        self.ladder.initialize()

    def next(self):
        return self.ladder.state()["next"]

    def result(self, row):
        return [r for r in self.ladder.records() if r["kind"] == "result" and r["row"] == row][-1]

    def spent(self, sha):
        return (self.root/"authority"/"consumed"/sha).exists()


class Ladder(Base):
    def test_rows(self):
        rows = readiness.check_rows()
        self.assertEqual([r.name for r in rows][2:6], ["lifecycle_A", "lifecycle_B", "udp_pressure", "pressure"])
        self.assertEqual(rows[4].slot.profile, c.Profile.PRESSURE)
        self.assertEqual([r.starts for r in rows], [0, 0, 1, 1, 2, 3, 2, 2, 3, 3, 3, 3, 0])

    def test_full_order(self):
        self.assertEqual(self.next(), ("review", 1))
        with self.assertRaisesRegex(ValueError, "out of order"):
            self.b.start(3)
        state = self.b.through(12)
        self.assertEqual(state["next"], ("review", 13))
        self.assertEqual((state["connections"], state["carried"], state["failures"]), (8, [], []))
        self.b.offline(13)
        self.assertEqual(self.next()[0], "submit")

    def test_media_review_moves_on(self):
        """LD F1: an entered start settles pending; W5's replay and the review,
        under their own authorization, pass it and permit the next row."""
        self.b.offline(1, 2)
        run = self.b.start(3)
        state = self.ladder.settle(3, 1, entered(run), self.b.clock)
        self.assertEqual(state["next"], ("review", 3))
        state = self.b.assess(3)
        self.assertEqual(state["next"], ("start", 4, 1), "a complete W5 review could not move A to B")
        review = [r for r in self.ladder.records() if r["kind"] == "review" and r["row"] == 3][-1]
        self.assertEqual((review["status"], review["verdict"], review["run"]), ("pass", "CLEAN", run))

    def test_media_review_fault_holds(self):
        self.b.offline(1, 2)
        t = c.Check("w5_identity", c.CheckClass.TREATMENT, "manifest_or_derivative", "identity", scope(), "fault",
                    (), "stop")
        try:
            self.b.media(3, checks={c.Ref("relay", 9): t})
        except ValueError:
            pass
        self.assertEqual(self.next(), ("hold", 3), "a W5 treatment fault did not hold the row")

    def test_review_names_the_start(self):
        """LD F1, F9: the review replays exactly the settled start, with its inputs."""
        self.b.offline(1, 2)
        run = self.b.start(3)
        self.ladder.settle(3, 1, entered(run), self.b.clock)
        other = c.Attempt(readiness.ROWS[2].slot, 1, "00000000000000ee", "cd"*32)
        grant = self.b.grant("readiness_review", "row-3")
        with self.assertRaisesRegex(ValueError, "replayed attempt"):
            self.ladder.assess(3, grant, INPUTS, s.Replayed(other), {scope(): "valid"}, self.b.clock)
        changed = self.b.grant("readiness_review", "row-3", inputs="66"*32)
        att = c.Attempt(readiness.ROWS[2].slot, 1, run, "cd"*32)
        with self.assertRaisesRegex(ValueError, "review inputs"):
            self.ladder.assess(3, changed, "66"*32, s.Replayed(att), {scope(): "valid"}, self.b.clock)
        self.assertFalse(self.spent(grant) or self.spent(changed), "a refused review spent its authorization")
        self.assertEqual(self.next(), ("review", 3))

    def test_unearned_records(self):
        """LD F2: no pass with pending items, no pass without an entered start,
        no non-digest evidence, no carry at settlement, no retry without the
        audited ordinary setup facts and no result naming another run."""
        with self.assertRaisesRegex(ValueError, "offline review status"):
            self.b.offline(1, pending=["pins"])
        self.b.offline(1, 2)
        run = self.b.start(3)

        def check(row, start, doc):
            begun = self.ladder.ledger().begin_of(row, start)
            readiness.validate(readiness.ROWS[row-1], dict(doc, kind="result", row=row, start=start,
                                                           at=begun["at"]+1), begun)
        bad = dict(
            entry_no=dict(entered(run), entry="no", facts=asdict(EntryFacts("no", True, True, True, True))),
            pass_=dict(entered(run), status="pass", pending=[]),
            evidence=dict(entered(run), evidence_sha256="x"*64),
            carried=dict(entered(run), carried=["M6"]),
            other_run=dict(entered(run), run="00000000000000ff"),
            pending_items=dict(entered(run), pending=["review"]))
        for name, doc in bad.items():
            with self.subTest(name), self.assertRaises(ValueError):
                check(3, 1, doc)
        self.assertEqual(self.next(), ("wait", (3, 1)))
        self.ladder.settle(3, 1, entered(run), self.b.clock)
        self.b.assess(3)
        self.b.media(4)
        self.b.suite(5)
        self.b.handoff(5)
        run = self.b.start(6)
        for name, doc in dict(bare=dict(withheld(run), facts=None),
                              unproved=dict(withheld(run), facts=asdict(EntryFacts("no", True, True, False, True))),
                              entered=dict(withheld(run), entry="yes")).items():
            with self.subTest(name), self.assertRaisesRegex(ValueError, "setup retry scope|entry facts"):
                check(6, 1, doc)
        self.ladder.settle(6, 1, withheld(run), self.b.clock)
        self.assertEqual(self.next(), ("start", 6, 2))

    def test_lifecycle_once(self):
        self.b.offline(1, 2)
        run = self.b.start(3)
        with self.assertRaisesRegex(ValueError, "setup retry scope"):
            self.ladder.settle(3, 1, withheld(run), self.b.clock)
        self.ladder.settle(3, 1, withheld(run, status="hold"), self.b.clock)
        self.assertEqual(self.next(), ("hold", 3))

    def test_lifecycle_wall(self):
        self.b.offline(1, 2)
        self.b.clock = iter((0, 0, 60_000_000, 60_000_000, 60_000_000, 60_000_000, 120_000_001, 120_000_001)).__next__
        self.b.media(3)
        self.b.media(4)
        self.assertEqual(self.next(), ("hold", 4))

    def test_lifecycle_interval(self):
        """RECORD 13 includes both durable spans, excluding the gap."""
        self.b.offline(1, 2)
        self.b.clock = iter((0, 0, 60_000_000, 90_000_000)).__next__
        self.b.media(3)
        self.assertEqual(self.next(), ("start", 4, 1))
        grant = self.b.grant("readiness_row", "row-4")
        run = "00000000000000b4"
        self.ladder.begin(4, 1, grant, INPUTS, run, clock=lambda: 180_000_000)
        self.assertTrue(self.spent(grant))
        self.assertEqual(self.ladder.state()["lifecycle_gap_us"], 120_000_000)
        self.assertEqual(self.ladder.state()["lifecycle_spans_us"], [60_000_000])
        state = self.ladder.settle(4, 1, entered(run), clock=lambda: 240_000_000)
        self.assertEqual(state["next"], ("review", 4))
        self.b.clock = lambda: 240_000_001
        self.assertEqual(self.b.assess(4)["next"], ("start", 5, 1))
        self.assertEqual(state["lifecycle_wall_us"], 240_000_000)
        self.assertEqual(state["lifecycle_spans_us"], [60_000_000, 60_000_000])
        self.assertEqual(state["lifecycle_gap_us"], 120_000_000)
        self.assertEqual(state["connections"], 8)
        self.assertEqual(self.ladder.state()["next"], ("start", 5, 1))

    def test_replay_rejects_illegal_history(self):
        """LD F19: a retained ledger is replayed against the action its prefix
        permitted; a repeated B or B before A refuses the whole replay."""
        self.b.through(4)
        rows = self.ladder.records()
        b = [i for i, r in enumerate(rows) if r.get("row") == 4]
        a = [i for i, r in enumerate(rows) if r.get("row") == 3]
        doubled = rows + [rows[i] for i in b]
        swapped = rows[:a[0]] + [rows[i] for i in b] + [rows[i] for i in a]
        again = [dict(r, run="00000000000000a9", authorization="a9"*32) for r in (rows[i] for i in a)
                 if r["kind"] == "begin"]
        for name, ledger in (("repeated B", doubled), ("B before A", swapped), ("second A", rows+again),
                             ("unknown kind", rows+[dict(kind="note")])):
            with self.subTest(name), self.assertRaises(ValueError):
                readiness.decide(ledger, False)

    def test_retry_keeps_inputs(self):
        """LD F9: a retry keeps the first start's inputs and takes a fresh run."""
        self.b.through(5)
        run = self.b.start(6)
        self.ladder.settle(6, 1, withheld(run), self.b.clock)
        changed = self.b.grant("readiness_row", "row-6", 2, "66"*32)
        with self.assertRaisesRegex(ValueError, "retry inputs"):
            self.ladder.begin(6, 2, changed, "66"*32, "00000000000000c6", self.b.clock)
        same = self.b.grant("readiness_row", "row-6", 2)
        with self.assertRaisesRegex(ValueError, "begin record"):
            self.ladder.begin(6, 2, same, INPUTS, run, self.b.clock)
        self.assertFalse(self.spent(changed) or self.spent(same))
        self.ladder.begin(6, 2, same, INPUTS, "00000000000000c6", self.b.clock)

    def test_pressure_carry(self):
        self.b.through(5)
        state = self.b.media(6, required=("M6",))
        self.assertEqual(state["next"], ("start", 7, 1))
        self.assertEqual(state["carried"], ["M6"])
        for row in (7, 8):
            self.b.suite(row)
            self.b.handoff(row)
        for row in (9, 10, 11, 12):
            self.b.media(row)
        self.assertEqual(self.next(), ("review", 13))
        with self.assertRaisesRegex(ValueError, "carried item"):
            self.b.offline(13)
        self.b.offline(13, status="pending", pending=["M6"])
        self.assertEqual(self.next(), ("wait", 13))

    def test_carry_only_pressure_items(self):
        """LD F2: a pending safety or treatment issue is never carried; only
        W5's pressure exercise or diagnostic item."""
        self.b.through(5)
        t = c.Check("w5_safety", c.CheckClass.SAFETY, "manifest_or_derivative", "identity", scope(), "fault",
                    (), "stop")
        state = self.b.media(6, checks={c.Ref("relay", 9): t}, required=("M6",))
        self.assertEqual((state["next"], state["carried"]), (("hold", 6), []))

    def test_concurrent_pending_finishes_collection(self):
        self.b.through(11)
        state = self.b.media(12, required=("v0_switch",))
        self.assertEqual(state["next"], ("review", 13))
        self.assertEqual(state["carried"], ["v0_switch"])

    def test_pending_stops(self):
        self.b.offline(1, 2)
        state = self.b.media(3, required=("v0_reverse",))
        self.assertEqual(state["next"], ("pending", 3))
        with self.assertRaisesRegex(ValueError, "out of order"):
            self.b.start(4)

    def test_setup_tries(self):
        self.b.through(8)
        self.b.media(9, withheld)
        self.b.media(9, withheld, start=2)
        self.assertEqual(self.next(), ("start", 9, 3))
        self.b.media(9, lambda run: withheld(run, status="exhausted"), start=3)
        self.assertEqual(self.next(), ("hold", 9))

    def test_veto(self):
        self.b.offline(1, 2)
        authority.veto(self.root, "halt readiness", "student")
        self.assertEqual(self.next(), ("halt", "veto"))
        with self.assertRaisesRegex(ValueError, "out of order"):
            self.b.start(3)

    def test_action_scope(self):
        review = self.b.grant("readiness_row", "row-1")
        with self.assertRaisesRegex(ValueError, "authorization scope"):
            self.ladder.review(1, review, INPUTS, EVIDENCE, "pass")
        self.assertEqual(self.next(), ("review", 1))
        self.b.offline(1, 2)
        sha = self.b.grant("udp_suite", "row-3")
        with self.assertRaisesRegex(ValueError, "authorization scope"):
            self.ladder.begin(3, 1, sha, INPUTS, "0000000000000077", self.b.clock)
        self.assertEqual(self.next(), ("start", 3, 1))

    def test_open_start(self):
        self.b.offline(1, 2)
        self.b.start(3)
        self.assertEqual(self.next(), ("wait", (3, 1)))
        with self.assertRaisesRegex(ValueError, "out of order"):
            self.b.start(4)

    def test_ladder_needs_series(self):
        """LD F21: a ladder exists only in its canonical W1 series root."""
        tmp = s.root()
        self.addCleanup(shutil.rmtree, tmp)
        with self.assertRaises((ValueError, OSError)):
            readiness.Ladder(tmp, self.series.stable_id).initialize()
        self.assertEqual(list(tmp.iterdir()), [], "a ladder was created without a series")
        with self.assertRaisesRegex(ValueError, "series identity"):
            readiness.Ladder(self.root, "aa"*32)
        copy = tmp/"copy"
        copy.mkdir()
        shutil.copy(self.root/"history", copy/"history")
        with self.assertRaisesRegex(ValueError, "series identity"):
            readiness.Ladder(copy, self.series.stable_id)

    def test_refusal_record(self):
        self.b.offline(1, 2)
        self.ladder.refused(3, 1, "native budget exceeds the media attempt cap", self.b.clock)
        state = self.ladder.state()
        self.assertEqual((state["next"], state["refusals"]),
                         (("start", 3, 1), [(3, 1, "native budget exceeds the media attempt cap")]))

    def test_adoption(self):
        """LD F4: comparison needs the complete ladder, its independent review
        and the recorded adoption of the frozen inventory."""
        self.b.through(12)
        with self.assertRaisesRegex(ValueError, "readiness not adopted"):
            readiness.adopted(self.root, self.series.stable_id)
        (self.root/"freeze").mkdir()
        (self.root/"freeze"/"inventory.json").write_bytes(b"{}\n")
        early = self.b.grant("readiness_review", readiness.ADOPTION, 1, digest(b"{}\n"))
        with self.assertRaisesRegex(ValueError, "adoption order"):
            self.ladder.adopt(early, digest(b"{}\n"), self.b.clock)
        self.assertFalse(self.spent(early), "adoption before submission spent its authorization")
        self.b.offline(13)
        stale = self.b.grant("readiness_review", readiness.ADOPTION, 1, "66"*32)
        with self.assertRaisesRegex(ValueError, "does not match the inputs"):
            self.ladder.adopt(stale, "66"*32, self.b.clock)
        with self.assertRaisesRegex(ValueError, "readiness not adopted"):
            readiness.adopted(self.root, self.series.stable_id)
        state, inputs = self.b.adopt()
        self.assertEqual(state["next"], ("adopted", inputs))
        self.assertEqual(readiness.adopted(self.root, self.series.stable_id), inputs)
        (self.root/"freeze"/"inventory.json").write_bytes(b"[]\n")
        with self.assertRaisesRegex(ValueError, "freeze inventory"):
            readiness.adopted(self.root, self.series.stable_id)

    def test_frozen_inventory(self):
        freeze = self.root/"freeze"
        freeze.mkdir()
        (freeze/"real.json").write_bytes(b"{}\n")
        os.symlink(freeze/"real.json", freeze/"inventory.json")
        with self.assertRaisesRegex(ValueError, "final freeze inventory absent"):
            readiness.frozen_inventory(self.root, digest(b"{}\n"))
        os.unlink(freeze/"inventory.json")
        (freeze/"inventory.json").write_bytes(b"{}\n")
        with self.assertRaisesRegex(ValueError, "does not match the inputs"):
            readiness.frozen_inventory(self.root, "0"*64)
        # test_history.test_empty_freeze exercises regeneration without the mock.


class Suites(Base):
    """Rows 5, 7 and 8 call W6 reserve, conduct, settle and handoff. W6's
    stage verifier is replaced by a fake; each capture writes a file only, in
    its own bounded child process."""
    def setUp(self):
        super().setUp()
        self.b.through(4)

    def captured(self, start=1, profile="I1-pressure"):
        path = self.root/"udp"/profile/str(start)
        return [st for st in readiness.STAGES if (path/st/"data").is_file()]

    def test_pass_and_handoff(self):
        state = self.b.suite(5)
        self.assertEqual(self.captured(), list(readiness.STAGES))
        r = self.result(5)
        self.assertEqual((r["status"], r["banded"], r["stages"], r["entry"], r["reserved"], r["safe"]),
                         ("pass", False, list(readiness.STAGES), "yes", True, True))
        self.assertEqual(state["next"], ("handoff", 5))
        outcome_doc, _ = w6.sealed(self.root/"udp"/"I1-pressure"/"1", r["signed"])
        guard = outcome_doc["guard"]
        self.assertEqual((guard["exit"], guard["reaped"], guard["no_veto"], guard["safe"]), (0, True, True, True))
        with self.assertRaisesRegex(ValueError, "qualified handoff"):
            self.ladder.handoff_document(c.Profile.PRESSURE)
        raw = self.b.handoff(5)
        self.assertEqual(self.ladder.handoff_document(c.Profile.PRESSURE), raw)
        doc = decode(raw)
        self.assertEqual((doc["version"], doc["service"]["profile"], doc["event"]["status"]),
                         ("mv.i2.handoff.2", "I1-pressure", "handoff"))
        from i2.entry.release import handoff_shape, qualified
        handoff_shape(raw, c.Profile.PRESSURE)
        self.assertGreater(qualified(raw), 0)
        self.assertEqual(self.next(), ("start", 6, 1))
        with self.assertRaisesRegex(ValueError, "passed suite"):
            self.b.handoff(5)
        # A changed stored handoff no longer names the journaled document.
        stored = self.ladder.path/"handoff-I1-pressure.json"
        stored.chmod(0o600)
        stored.write_bytes(raw.replace(b"handoff", b"hand0ff"))
        with self.assertRaisesRegex(ValueError, "handoff document"):
            self.ladder.handoff_document(c.Profile.PRESSURE)

    def test_pass_needs_handoff(self):
        """LD F8: a suite pass is signed, complete and safe, and the next row
        needs its journaled handoff."""
        state = self.b.suite(5)
        self.assertEqual(state["next"], ("handoff", 5))
        grant = self.b.grant("readiness_row", "row-6")
        with self.assertRaisesRegex(ValueError, "out of order"):
            self.ladder.begin(6, 1, grant, INPUTS, "00000000000000d6", self.b.clock)
        self.assertFalse(self.spent(grant))
        r = self.result(5)
        rows = self.ladder.records()
        for name, change in (("empty stages", dict(stages=[])), ("unsigned", dict(signed=None)),
                             ("unsafe", dict(safe=False))):
            forged = rows[:-1]+[dict(r, **change)]
            with self.subTest(name), self.assertRaisesRegex(ValueError, "suite status"):
                readiness.decide(forged, False)
        with patch.object(w6, "verify_stage", side_effect=s.stage_verifier(5)):
            unreviewed = self.b.grant("udp_suite", "row-5")
            with self.assertRaisesRegex(ValueError, "authorization scope"):
                self.ladder.handoff(5, unreviewed, INPUTS, protocol=PROTOCOL)

    def test_forged_failures_hold(self):
        """LD F7: only a signed, safe failure inside the wall earns the retry;
        an overrun record must say so."""
        self.b.suite(5, fault="saturated")
        rows = self.ladder.records()
        r = rows[-1]
        self.assertEqual(readiness.decide(rows, False)["next"], ("start", 5, 2))
        for name, change in (("unsigned", dict(signed=None)), ("unsafe", dict(safe=False)),
                             ("overrun", dict(overrun=True, elapsed_us=45_000_001))):
            with self.subTest(name):
                self.assertEqual(readiness.decide(rows[:-1]+[dict(r, **change)], False)["next"], ("hold", 5),
                                 "a failed suite without proof offered a retry")
        with self.assertRaisesRegex(ValueError, "suite record"):
            readiness.decide(rows[:-1]+[dict(r, elapsed_us=45_000_001)], False)

    def test_failed_first_then_retry(self):
        self.b.suite(5, fault="saturated")
        first = self.result(5)
        self.assertEqual((first["status"], first["safe"]), ("fail", True))
        self.assertEqual(self.next(), ("start", 5, 2))
        with self.assertRaisesRegex(ValueError, "passed suite"):
            self.b.handoff(5)
        state = self.b.suite(5, start=2)
        second = self.result(5)
        self.assertEqual(second["status"], "pass")
        self.assertEqual(self.captured(2), list(readiness.STAGES))
        reserved = verify.read(self.root/"udp"/"I1-pressure"/"2"/"reserved")
        self.assertEqual(reserved["binding"]["previous"], first["signed"])
        self.assertEqual(state["next"], ("handoff", 5))
        self.b.handoff(5)
        self.assertEqual(self.next(), ("start", 6, 1))

    def test_preflight_before_spend(self):
        """LD F7: the unbound platform check runs before the spend (Q8)."""
        grant = self.b.grant("udp_suite", "row-5")
        with self.assertRaisesRegex(ValueError, "unbound buffer"):
            self.ladder.suite(5, 1, grant, INPUTS, "00000000000000e5", protocol=PROTOCOL, capture=s.capture,
                              safe=lambda: True, ports=(), platform=lambda: [], clock=self.b.clock)
        self.assertFalse(self.spent(grant), "a failed unbound preflight spent the suite")
        self.assertEqual(self.next(), ("start", 5, 1))

    def test_unreserved_failure_holds(self):
        """An unexpected existing suite directory refuses before consumption."""
        (self.root/"udp"/"I1-pressure"/"9").mkdir(parents=True)
        before = set((self.root/"authority"/"consumed").iterdir())
        with self.assertRaisesRegex(ValueError, "suite directories"):
            self.b.suite(5)
        self.assertEqual(before, set((self.root/"authority"/"consumed").iterdir()))

    def test_unsafe_suite(self):
        """LD F7: an unsafe signed failure is a hold, not a retry."""
        state = self.b.suite(5, safe=lambda: False)
        r = self.result(5)
        self.assertEqual((r["status"], r["stages"], r["safe"]), ("fail", [], False))
        self.assertEqual(self.captured(), [])
        self.assertEqual(state["next"], ("hold", 5), "an unsafe failed suite offered a retry")

    def test_overrun_recorded(self):
        """LD F7, F22: a suite over its 45 s wall is recorded as a failed,
        reserved start with its stage prefix; nothing stays open, also when
        W6 itself had already signed a pass."""
        t, jumped = [10_000], []

        def jump_after(name):
            def clock():
                t[0] += 1000
                if (self.root/"udp"/"I1-pressure"/name).exists() and not jumped:
                    jumped.append(1)
                    t[0] += 45_000_001
                return t[0]
            return clock
        self.b.clock = jump_after("1/light/data")
        try:
            state = self.b.suite(5)
        except ValueError:
            state = self.ladder.state()
        r = self.result(5)
        self.assertEqual(r["stages"][:1], ["light"], "the started stage prefix was lost")
        self.assertEqual((r["status"], r["overrun"], r["reserved"]), ("fail", True, True))
        self.assertEqual((state["open"], state["next"]), (None, ("hold", 5)))

    def test_overrun_after_signed_pass(self):
        t, jumped = [10_000], []

        def clock():
            t[0] += 1000
            if (self.root/"udp"/"I1-pressure"/"1"/"observed").exists() and not jumped:
                jumped.append(1)
                t[0] += 45_000_001
            return t[0]
        self.b.clock = clock
        try:
            self.b.suite(5)
        except ValueError:
            pass
        state = self.ladder.state()
        self.assertEqual(state["open"], None, "an overrun left the start open")
        r = self.result(5)
        self.assertEqual((r["status"], r["overrun"], bool(r["signed"])), ("fail", True, True))
        self.assertEqual(state["next"], ("hold", 5))

    def test_stalled_stage_is_killed(self):
        """LD F22: a stage that never returns is killed with its process group
        at the work deadline and reaped; the suite settles as failed."""
        start = time.monotonic_ns()
        self.b.clock = lambda: 1_000_000 + (time.monotonic_ns()-start)//10     # 100x real time
        marker = self.root/"stalled"

        def reap_stall():
            """A surviving stalled stage (only under a mutant) must not outlive the test."""
            import signal
            try:
                pid = int(marker.read_text())
                if pid != os.getpid():
                    os.kill(pid, signal.SIGKILL)
            except (OSError, ValueError):
                pass
        self.addCleanup(reap_stall)

        def stall(stage, path, deadline):
            s.capture(stage, path, deadline)
            if stage == "peak":
                marker.write_text(str(os.getpid()))
                while True:
                    time.sleep(1)
        import threading
        done = []
        worker = threading.Thread(target=lambda: done.append(self.b.suite(5, capture=stall)), daemon=True)
        worker.start()
        worker.join(60)
        self.assertFalse(worker.is_alive(), "a stalled stage held the suite past its wall")
        state = done[0]
        r = self.result(5)
        self.assertEqual((state["open"], r["status"]), (None, "fail"))
        pid = int(marker.read_text())
        self.assertFalse(os.path.exists(f"/proc/{pid}"), "the stalled stage process survived")
        self.assertEqual(state["next"], ("hold", 5))

    def test_no_third_and_no_band(self):
        self.b.suite(5, fault="light")
        self.b.suite(5, start=2, fault="light")
        self.assertEqual(self.next(), ("hold", 5))
        with self.assertRaisesRegex(ValueError, "suite ceiling|out of order|retry history"):
            self.b.suite(5, start=3)
        for r in self.ladder.records():
            if r["kind"] == "result" and r["row"] == 5:
                self.assertIs(r["banded"], False)
        for bad in (dict(self.result(5), banded=True), dict(self.result(5), stages=["light", "latency"])):
            with self.subTest(bad), self.assertRaisesRegex(ValueError, "suite record"):
                readiness.decide(self.ladder.records()[:-1]+[bad], False)

    def test_unreaped_child(self):
        import subprocess
        marker = self.root/"orphan"

        def capture(stage, path, deadline):
            s.capture(stage, path, deadline)
            if stage == "peak":                      # left running past the stage
                marker.write_text(str(subprocess.Popen(["/bin/sleep", "30"]).pid))
        self.b.suite(5, capture=capture)
        r = self.result(5)
        outcome_doc, _ = w6.sealed(self.root/"udp"/"I1-pressure"/"1", r["signed"])
        self.assertEqual((outcome_doc["guard"]["reaped"], outcome_doc["safe"], r["status"]), (False, False, "fail"))
        self.assertFalse(os.path.exists(f"/proc/{int(marker.read_text())}"), "the adopted orphan was left running")
        self.assertEqual(self.next(), ("hold", 5))

    def test_veto_during_suite(self):
        def capture(stage, path, deadline):
            s.capture(stage, path, deadline)
            if stage == "peak":
                authority.veto(self.root, "stop the suite", "student")
        self.b.suite(5, capture=capture)
        r = self.result(5)
        outcome_doc, _ = w6.sealed(self.root/"udp"/"I1-pressure"/"1", r["signed"])
        self.assertEqual((outcome_doc["guard"]["no_veto"], r["status"]), (False, "fail"))
        self.assertEqual(self.next(), ("halt", "veto"))

    def test_pending_grants_no_retry(self):
        state = self.b.suite(5, pending=True)
        r = self.result(5)
        self.assertEqual((r["status"], r["pending"]), ("pending", list(readiness.STAGES)))
        self.assertEqual(state["next"], ("pending", 5))

    def test_retry_keeps_inputs(self):
        """LD F9: an identical retry: the first suite's inputs, a fresh run."""
        self.b.suite(5, fault="saturated")
        changed = self.b.grant("udp_suite", "row-5", 2, "66"*32)
        from i2.tests.link.fixtures import mock_platform
        with patch.object(w6, "verify_stage", side_effect=s.stage_verifier(5)):
            with self.assertRaisesRegex(ValueError, "retry inputs"):
                self.ladder.suite(5, 2, changed, "66"*32, "00000000000000f5", protocol=PROTOCOL, capture=s.capture,
                                  safe=lambda: True, ports=(), platform=mock_platform, clock=self.b.clock)
        self.assertFalse(self.spent(changed))
        self.assertFalse((self.root/"udp"/"I1-pressure"/"2").exists())



class Adoption(Base):
    def test_veto_after_adoption(self):
        """A veto recorded after the adoption halts comparison: `adopted` refuses (LD F4)."""
        self.b.through(13)
        self.b.adopt()
        authority.veto(self.root, "halt the series", "student")
        with self.assertRaisesRegex(ValueError, "readiness not adopted"):
            readiness.adopted(self.root, self.series.stable_id)

    def test_refusal_names_the_permitted_start(self):
        """A retained pre-spend refusal must name the start its prefix permitted."""
        self.b.offline(1, 2)
        self.ladder.refused(3, 1, "native budget", self.b.clock)
        rows = self.ladder.records()
        with self.assertRaisesRegex(ValueError, "refusal record"):
            readiness.decide(rows[:-1]+[dict(rows[-1], row=4)], False)

class Transitions(Base):
    def test_ledger_receipts(self):
        try:
            self.b.offline(1, 2)
            self.ladder.refused(3, 1, "capacity", self.b.clock)
            self.b.start(3)
            ledger = self.ladder.ledger()
        except (OSError, ValueError, KeyError) as exc:
            self.fail("valid prefix rejected: "+str(exc))
        self.assertEqual(ledger.inputs, INPUTS)
        self.assertEqual(ledger.open, (3, 1))
        self.assertEqual([r["kind"] for r in self.ladder.records()][-2:], ["refused", "begin"])

    def test_unreserved(self):
        self.b.through(4)
        with patch.object(w6, "reserve", side_effect=OSError("no reservation")):
            self.b.suite(5)
        row = self.result(5)
        self.assertEqual((row["reserved"], row["entry"], row["stages"]), (False, "no", []))

    def test_stage_process(self):
        self.b.through(4)
        marker = self.root/"stage.pid"
        def capture(stage, path, deadline):
            marker.write_text(str(os.getpid()))
            return s.capture(stage, path, deadline)
        self.b.suite(5, capture=capture)
        self.assertTrue(marker.is_file())
        self.assertFalse(int(marker.read_text()) == os.getpid(), "suite capture ran in the owner")
        self.assertEqual(self.result(5)["status"], "pass")


if __name__ == "__main__":
    unittest.main()


class ActiveSpans(Base):
    def test_a_over(self):
        self.b.offline(1, 2)
        self.b.clock = iter((0, 0, 120_000_001, 120_000_002)).__next__
        self.b.media(3)
        self.assertEqual(self.next(), ("hold", 3))

    def test_zero_gap(self):
        self.b.offline(1, 2)
        self.b.clock = iter((0, 0, 120_000_000, 120_000_000)).__next__
        self.b.media(3)
        self.assertEqual(self.next(), ("start", 4, 1))
        self.assertIsNone(self.ladder.state()["lifecycle_gap_us"])
        grant = self.b.grant("readiness_row", "row-4")
        with self.assertRaisesRegex(ValueError, "lifecycle order"):
            self.ladder.begin(4, 1, grant, INPUTS, s.RUN, clock=lambda: 119_999_999)
        self.assertFalse(self.spent(grant))
        self.ladder.begin(4, 1, grant, INPUTS, s.RUN, clock=lambda: 120_000_000)
        self.assertEqual(self.ladder.state()["lifecycle_gap_us"], 0)
