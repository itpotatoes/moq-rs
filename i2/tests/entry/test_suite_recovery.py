"""A23. Reopen the same on-disk ladder after losing the parent at Q8 boundaries."""
from pathlib import Path
from unittest.mock import patch

from i2.capture.storage import Caps
from i2.entry import readiness, runner
from i2.link import suite
from i2.tests.entry import support as s, test_readiness


def setUpModule():
    s.synthetic_inventory()


class LostParent(BaseException):
    """Skip the normal Exception-to-result path without starting a process."""


class Recovery(test_readiness.Base):
    def setUp(self):
        super().setUp()
        self.enterContext(patch.object(readiness, "bounded", side_effect=lambda fn, *_: fn))
        self.b.through(4)
        self.spec = readiness.ROWS[4]
        self.profile = self.root/"udp"/self.spec.slot.profile
        self.initial = runner.remaining(self.ladder, self.spec, 1)
        self.assertEqual(self.initial.suites, 6)

    def check(self, spent, action, *, settled=False):
        # Discard every in-memory counter, including the mkdir callback.
        ladder = readiness.Ladder(self.root, self.series.stable_id)
        report = ladder.state()
        rest = runner.remaining(ladder, readiness.ROWS[5], 1)
        dirs = sorted(int(p.name) for p in self.profile.glob("*") if p.is_dir())
        self.assertEqual(dirs, list(range(1, spent+1)))
        self.assertEqual((report["starts"][5], rest.suites), (dirs, 6-spent))
        self.assertEqual(self.initial.bound(Caps())-rest.bound(Caps()), spent*Caps().suite)
        self.assertEqual(report["next"], action)
        self.assertEqual(report["open"], None if settled else action[1])
        self.assertEqual(runner.remaining(ladder, self.spec, spent+1), rest)
        with self.assertRaisesRegex(ValueError, "start order"):
            runner.remaining(ladder, self.spec, spent+2)

    def test_begin_only(self):
        with patch.object(suite, "reserve", side_effect=LostParent), self.assertRaises(LostParent):
            self.b.suite(5)
        self.assertEqual(self.ladder.state()["starts"][5], [])
        self.assertEqual(runner.remaining(self.ladder, readiness.ROWS[5], 1).suites, 6)
        self.check(0, ("wait", (5, 1)))

    def test_preflight(self):
        with self.assertRaisesRegex(ValueError, "unbound buffer"):
            self.b.suite(5, platform=lambda: [])
        self.assertNotIn(5, self.ladder.state()["starts"])
        self.assertEqual(self.ladder.state()["next"], ("start", 5, 1))
        self.assertEqual(runner.remaining(self.ladder, self.spec, 1), self.initial)

    def test_failed_before_mkdir(self):
        with patch.object(suite, "reserve", side_effect=OSError("before mkdir")):
            self.b.suite(5)
        self.assertFalse(self.result(5)["reserved"])
        with self.assertRaisesRegex(ValueError, "start order"):
            runner.remaining(self.ladder, self.spec, 2)
        self.check(0, ("hold", 5), settled=True)

    def test_mkdir(self):
        mkdir = Path.mkdir

        def interrupt(path, *args, **kwargs):
            mkdir(path, *args, **kwargs)
            if path == self.profile/"1":
                raise LostParent

        with patch.object(Path, "mkdir", interrupt), self.assertRaises(LostParent):
            self.b.suite(5)
        self.assertEqual(list((self.profile/"1").iterdir()), [])
        self.assertEqual(self.ladder.state()["starts"][5], [1])
        self.assertEqual(runner.remaining(self.ladder, readiness.ROWS[5], 1).suites, 5)
        self.check(1, ("wait", (5, 1)))

    def test_after_sync(self):
        with patch.object(suite, "immutable", side_effect=LostParent), self.assertRaises(LostParent):
            self.b.suite(5)
        self.assertFalse((self.profile/"1"/"reserved").exists())
        self.check(1, ("wait", (5, 1)))

    def test_reserved(self):
        with patch.object(suite, "conduct", side_effect=LostParent), self.assertRaises(LostParent):
            self.b.suite(5)
        self.assertTrue((self.profile/"1"/"reserved").is_file())
        self.check(1, ("wait", (5, 1)))

    def test_stage(self):
        def interrupted(stage, path, deadline):
            raise LostParent

        with self.assertRaises(LostParent):
            self.b.suite(5, capture=interrupted)
        self.assertTrue((self.profile/"1"/"light.intent").is_file())
        self.check(1, ("wait", (5, 1)))

    def test_before_result(self):
        with patch.object(self.ladder, "settle", side_effect=LostParent), self.assertRaises(LostParent):
            self.b.suite(5)
        self.assertTrue((self.profile/"1"/"observed").is_file())
        self.check(1, ("wait", (5, 1)))

    def test_passed_result(self):
        self.b.suite(5)
        report = self.ladder.state()
        self.assertEqual((report["starts"][5], report["next"]), ([1], ("handoff", 5)))
        # The unused retry expires on pass. Four suites remain for rows 7 and 8.
        self.assertEqual(runner.remaining(self.ladder, readiness.ROWS[5], 1).suites, 4)

    def test_second_mkdir(self):
        self.b.suite(5, fault="light")
        self.check(1, ("start", 5, 2), settled=True)
        with patch.object(suite, "sync", side_effect=LostParent), self.assertRaises(LostParent):
            self.b.suite(5, start=2)
        self.check(2, ("wait", (5, 2)))

    def test_second_before_mkdir(self):
        self.b.suite(5, fault="light")
        with patch.object(suite, "reserve", side_effect=LostParent), self.assertRaises(LostParent):
            self.b.suite(5, start=2)
        self.assertEqual(self.ladder.state()["starts"][5], [1])
        self.check(1, ("wait", (5, 2)))

    def test_caught_between_mkdir_and_callback(self):
        mkdir = Path.mkdir

        def interrupt(path, *args, **kwargs):
            mkdir(path, *args, **kwargs)
            if path == self.profile/"1":
                raise OSError("after exclusive mkdir")

        with patch.object(Path, "mkdir", interrupt):
            state = self.b.suite(5)
        self.assertEqual(state["starts"][5], [1])
        self.assertTrue(self.result(5)["reserved"])
        self.check(1, ("hold", 5), settled=True)

    def test_two_results(self):
        self.b.suite(5, fault="light")
        self.b.suite(5, start=2, fault="light")
        self.assertEqual(self.ladder.state()["next"], ("hold", 5))
        self.check(2, ("hold", 5), settled=True)

    def test_directory_disagreement(self):
        with patch.object(suite, "sync", side_effect=OSError("sync")):
            self.b.suite(5)
        self.check(1, ("hold", 5), settled=True)
        (self.profile/"1").rename(self.profile/"lost")
        with self.assertRaisesRegex(ValueError, "suite directories"):
            self.ladder.state()
        with self.assertRaisesRegex(ValueError, "suite directories"):
            runner.remaining(self.ladder, self.spec, 2)

    def test_unsigned_intent_only(self):
        with patch.object(suite, "reserve", side_effect=OSError("before mkdir")):
            self.b.suite(5)
        rows = self.ladder.records()
        rows[-1].update(signed="d"*64, safe=True)
        with self.assertRaisesRegex(ValueError, "suite record"):
            readiness.decide(rows, False)

    def test_non_directory(self):
        with patch.object(suite, "sync", side_effect=OSError("sync")):
            self.b.suite(5)
        (self.profile/"1").rename(self.profile/"lost")
        (self.profile/"1").touch()
        with self.assertRaisesRegex(ValueError, "suite directories"):
            self.ladder.state()

    def test_alias(self):
        with patch.object(suite, "sync", side_effect=OSError("sync")):
            self.b.suite(5)
        (self.profile/"1").rename(self.profile/"lost")
        (self.profile/"1").symlink_to("lost", target_is_directory=True)
        with self.assertRaisesRegex(ValueError, "suite directories"):
            self.ladder.state()
