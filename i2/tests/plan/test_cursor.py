from dataclasses import replace
from pathlib import Path
import os
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import MagicMock, Mock, patch

from i1.common import digest, encode
from i2 import cursor as r, order, schema as c


def approval(cursor, state, n):
    return r.Permission(cursor.identity, state.head, state.next_slot.stable_id, state.number,
                        f"{n:016x}", n*50_000_000, f"{n:064x}", False)


def result(reservation, entry="yes", verdict="CLEAN", action="advance", treatment="verified",
           permitted=True, l1="NA", **changes):
    p, ctx = reservation.permission, reservation.context
    attempt = c.Attempt(ctx.slot, p.number, ctx.run, digest(encode(ctx.run)))
    scope = c.Scope(None, None, None, None, None, ("slot",), True, None)
    d = c.Disposition(scope, (), entry, treatment, l1, (), (), (), verdict, verdict, action, permitted)
    if changes.get("protocol_terminal"):
        d = replace(d, checks=(changes["protocol_terminal"],))
    setup = entry == "no"
    return replace(r.AttemptResult(p.stable_id, attempt, d, "e"*64, True, True, False,
                                   setup, setup, setup, p.launch_us+45000000, 0 if setup else 14000000,
                                   ()), **changes)


def retry(ticket, **changes):
    return result(ticket, "no", "SETUP_RETRY", "retry", **changes)


class CursorTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name).resolve()
        self.series = r.Series(str(self.path/"series"), "a"*64, "b"*64, "c"*64,
                               digest(encode(order.document())))
        self.cursor = r.Cursor(self.series)
        self.cursor.initialize()
        self.first = approval(self.cursor, self.cursor.status(), 1)

    def test_all_slots(self):
        runs = []
        def handler(ticket):
            self.assertTrue(ticket.context.directory.is_dir())
            self.assertEqual(list(ticket.context.directory.iterdir()), [])
            self.assertEqual(ticket.context.directory.name, ticket.context.run)
            self.assertEqual(ticket.series, self.series)
            runs.append(ticket.context.run)
            return retry(ticket) if ticket.permission.number < 3 else result(ticket)
        state = self.cursor.status()
        for a in order.comparison():
            for attempt in range(1,4):
                self.assertEqual((state.next_slot,state.number),(a.slot,attempt))
                state = r.Cursor(self.series).step(approval(self.cursor,state,len(runs)+1), handler)
        restored = r.Cursor(self.series).status(state.head)
        self.assertEqual(len(set(runs)),468)
        self.assertEqual(restored, state)
        self.assertEqual(restored.inventory(),dict(attempts=468,entered=156,attempted_s=6552,
                         scheduled_s=2184,entered_s=2184,actual_media_us=2184000000,
                         unknown_entries=0,deviations=[],unstarted=[],stopped=None,complete=True))
        self.assertIsNone(restored.next_slot)
        with self.assertRaises(ValueError):
            self.cursor.step(self.first, handler)

    def test_preconditions(self):
        with self.assertRaises(FileExistsError):
            self.cursor.initialize()
        callback = Mock()
        first, cursor = self.first, self.cursor
        with self.assertRaises((ValueError, TypeError)):
            cursor.step(first, None)
        self.assertEqual(len(cursor.status().attempted), 0)
        second = order.comparison()[1].slot.stable_id
        for p in (None,replace(first,number=2),replace(first,slot_id=second),
                  replace(first,series_id="f"*64),replace(first,previous="f"*64)):
            with self.assertRaises(ValueError):
                cursor.step(p,callback)
        self.assertEqual(cursor.status().inventory()["attempts"],0)
        state = cursor.step(first,retry)
        new = approval(cursor,state,2)
        self.assertEqual((state.next_slot,state.number),(order.comparison()[0].slot,2))
        for p in (first,replace(new,number=1),replace(new,previous=first.previous),
                  replace(new,review_sha256=first.review_sha256),replace(new,slot_id=second),
                  replace(new,launch_us=state.finished_us)):
            with self.assertRaises(ValueError):
                cursor.step(p,callback)
        with self.assertRaises(ValueError):
            cursor.step(replace(new,run=first.run),callback)
        callback.assert_not_called()

    def test_external_pins(self):
        with self.assertRaises(ValueError):
            replace(self.series,order_sha256="a"*64)
        with self.assertRaises(ValueError):
            r.Cursor(replace(self.series,build_sha256="a"*64)).status()
        other = r.Cursor(replace(self.series,root=str(self.path/"other")))
        other.initialize()
        with self.assertRaises(ValueError):
            other.step(self.first,result)
        with self.assertRaises(ValueError):
            self.cursor.status("f"*64)
        (self.cursor.runs/"orphan").mkdir()
        with self.assertRaises(ValueError):
            self.cursor.status()

    def test_serial(self):
        def locked(ticket):
            with self.assertRaises(BlockingIOError):
                r.Cursor(self.series).status()
            return result(ticket)
        state = self.cursor.step(self.first,locked)
        self.assertEqual(state.index,1)

    def test_exhaustion(self):
        state = self.cursor.status()
        for n in (1,2):
            state = self.cursor.step(approval(self.cursor,state,n),retry)
        state = self.cursor.step(approval(self.cursor,state,3), lambda t:
                                 result(t, "no", "SETUP_EXHAUSTED", "stop", permitted=False))
        self.assertEqual((state.number,state.stopped),(3,"setup_exhausted"))
        self.assertIsNone(r.Cursor(self.series).status().next_slot)
        self.assertEqual(len(state.inventory()["unstarted"]),155)
        self.assertEqual(state.inventory()["entered"],0)

    def settle_case(self, label, finish, number=1):
        runner = r.Cursor(replace(self.series, root=str(self.path/label)))
        runner.initialize()
        state = runner.status()
        for n in range(1, number):
            state = runner.step(approval(runner, state, n), retry)
        returned = []
        def callback(t):
            returned.append(finish(t))
            return returned[0]
        state = runner.step(approval(runner, state, number), callback)
        restored = r.Cursor(runner.series).status(state.head)
        self.assertEqual(restored, state)
        self.assertEqual(restored.results[-1], returned[0])
        if restored.stopped:
            self.assertIsNone(restored.next_slot)
            self.assertEqual((restored.index, restored.number), (0, number))
        return restored

    def test_release_bounds(self):
        for label, duration, zero, verdict, elapsed, stopped in (
                ("short", 1, False, "CLEAN", 45_000_000, "inconsistent_release"),
                ("empty_terminal", 0, False, "OUTCOME", 45_000_000, "inconsistent_release"),
                ("overrun_terminal", 15_000_000, False, "OUTCOME", 45_000_000, "inconsistent_release"),
                ("empty", 0, False, "CLEAN", 18_500_000, "inconsistent_release"),
                ("overrun", 15_000_000, False, "CLEAN", 45_000_000, "inconsistent_release"),
                ("early", 0, True, "OUTCOME", 18_499_999, "inconsistent_release"),
                ("early_terminal", 0, True, "OUTCOME", 18_499_999, "inconsistent_release"),
                ("unproved", 0, True, "OUTCOME", 18_500_000, "inconsistent_release"),
                ("terminal", 0, True, "OUTCOME", 18_500_000, None), ("clock", 0, True, "OUTCOME", -1, "result_clock"),
                ("media", 14_000_000, False, "CLEAN", 33_999_999, "inconsistent_release"), ("full", 14_000_000, False, "CLEAN", 34_000_000, None),
                ("conflict", 1, True, "OUTCOME", 45_000_000, "inconsistent_release"),
                ("received_terminal", 1, True, "OUTCOME", 45_000_000, "inconsistent_release"), ("received_zero_terminal", 0, True, "OUTCOME", 18_500_000, "inconsistent_release"),  # valid L1 receipt vs zero production, at any duration; "terminal" is the L1-NA contrast
                ("unexplained", 14_000_000, True, "OUTCOME", 45_000_000, "inconsistent_release"),  # Q10: no recorded terminal
                ("clean", 0, True, "CLEAN", 45_000_000, "inconsistent_release")):
            with self.subTest(label=label):
                state = self.settle_case(label, lambda t: result(t, verdict=verdict, actual_media_us=duration,
                    protocol_terminal=c.Ref("terminal", 1) if label.endswith("terminal") else None,
                    zero_production=zero, l1="valid" if label.startswith("received") else "NA", finished_us=t.permission.launch_us+elapsed))
                self.assertEqual(state.stopped, stopped)
                self.assertEqual(state.index, int(stopped is None))

    def test_progression_scope(self):
        narrow = c.Scope("relay_to_viewer", 0, 10, 20, "deadline", ("base",), False, None)
        for label, factory, changes in (
                ("scope", retry, dict(scope=narrow)), ("endpoint", result, dict(scope=narrow)),
                ("l1", retry, dict(l1="valid")), ("unknown", retry, dict(l1="unknown")),
                ("setup_worst", retry, dict(worst_attempt="CLEAN")),
                ("setup_verdict", retry, dict(verdict="CLEAN")),
                ("setup_clean", retry, dict(verdict="CLEAN", worst_attempt="CLEAN")),
                ("retry_action", retry, dict(next_action="advance")),
                ("entry_worst", result, dict(worst_attempt="SETUP_RETRY")),
                ("post_retry", result, dict(next_action="retry"))):
            def finish(t):
                out = factory(t)
                return replace(out, disposition=replace(out.disposition, **changes))
            with self.subTest(label=label):
                self.assertIsNotNone(self.settle_case(label, finish).stopped)
        for label in ("withheld", "ordinary_setup"):
            self.assertIsNotNone(self.settle_case(label, lambda t: result(t, **{label: True})).stopped)

    def test_third_priority(self):
        for label, expected, changes, facts in (
                ("fault", "fault", dict(verdict="FAULT"), {}),
                ("treatment", "fault", dict(treatment="fault"), {}),
                ("uncertain", "unverified", dict(worst_attempt="UNKNOWN"), {}),
                ("withholding", "unproved_setup", {}, dict(withheld=False)),
                ("permission", "unproved_setup", dict(permitted=True), {}),
                ("action", "unproved_setup", dict(next_action="retry"), {}),
                ("worst", "unproved_setup", dict(worst_attempt="SETUP_RETRY"), {}),
                ("retry", "unproved_setup", dict(verdict="SETUP_RETRY"), {}),
                ("both", "unproved_setup", dict(verdict="SETUP_RETRY", worst_attempt="SETUP_RETRY"), {}),
                ("vetoed", "veto_or_safety", {}, dict(veto=True))):
            def finish(t):
                out = result(t, "no", "SETUP_EXHAUSTED", "stop", permitted=False, **facts)
                return replace(out, disposition=replace(out.disposition, **changes))
            with self.subTest(label=label):
                self.assertEqual(self.settle_case(label, finish, 3).stopped, expected)
        self.assertEqual(self.settle_case("third_retry", retry, 3).stopped, "unproved_setup")
        self.assertEqual(self.settle_case("early_end", lambda t:
                         result(t, "no", "SETUP_EXHAUSTED", "stop", permitted=False)).stopped, "unproved_setup")

    def test_veto(self):
        callback = Mock()
        self.cursor.step(replace(self.first,veto=True),callback)
        callback.assert_not_called()
        state = r.Cursor(self.series).status()
        self.assertEqual(state.stopped,"veto")
        self.assertEqual(len(state.inventory()["unstarted"]),156)
        with self.assertRaises(ValueError):
            self.cursor.step(self.first,result)

    def test_crash(self):
        def interrupted(ticket):
            self.assertTrue(ticket.permission.dumps() in self.cursor.journal.read_bytes(), "missing reservation")
            raise RuntimeError("lost evidence")
        with self.assertRaises(RuntimeError):
            self.cursor.step(self.first,interrupted)
        state = r.Cursor(self.series).status()
        self.assertEqual(state.pending,self.first)
        self.assertIsNone(state.next_slot)
        self.assertIsNone(state.inventory()["actual_media_us"])
        self.assertEqual(state.inventory()["unknown_entries"],1)
        with self.assertRaises(ValueError):
            self.cursor.step(self.first,result)

    def test_retained(self):
        state = self.cursor.step(self.first, result)
        self.assertTrue(b"R " + state.results[0].dumps() in self.cursor.journal.read_bytes(), "missing result")
        self.assertEqual(self.cursor.status(state.head), state)
        self.assertTrue(state.head == state.results[0].stable_id, "result head")

    def test_journal_sync(self):
        events = []
        journal = self.cursor.journal.stat()
        fdopen, fsync = os.fdopen, os.fsync

        def observe(fd, mode):
            f = fdopen(fd, mode)
            wrapper = MagicMock(wraps=f)
            wrapper.__enter__.return_value = wrapper
            wrapper.__exit__.side_effect = f.__exit__
            def flushed():
                f.flush()
                if os.path.samestat(journal, os.fstat(fd)):
                    events.append("flush")
            wrapper.flush.side_effect = flushed
            return wrapper

        def record(fd):
            fsync(fd)
            if os.path.samestat(journal, os.fstat(fd)):
                events.append("fsync")

        def handler(ticket):
            events.append("callback")
            return result(ticket)

        with patch.object(os, "fdopen", observe), patch.object(os, "fsync", record):
            self.cursor.step(self.first, handler)
        self.assertEqual(events, ["flush", "fsync", "callback", "flush", "fsync"])

    def test_foreign_attempt(self):
        for name, value in (("slot", order.comparison()[1].slot), ("run", "f"*16), ("number", 2)):
            runner = r.Cursor(replace(self.series, root=str(self.path/name)))
            runner.initialize()
            p = approval(runner, runner.status(), 1)
            def wrong(t):
                out = result(t)
                return replace(out, attempt=replace(out.attempt, **{name: value}))
            with self.subTest(field=name), self.assertRaises(ValueError):
                runner.step(p, wrong)
            self.assertTrue(runner.status().pending == p)

    def test_wrong_result(self):
        def wrong(ticket):
            return replace(result(ticket),permission_id="a"*64)
        with self.assertRaises(ValueError):
            self.cursor.step(self.first,wrong)
        self.assertEqual(self.cursor.status().pending,self.first)

    def test_stops(self):
        for i,changes in enumerate((dict(entry="unknown"),dict(treatment="fault"),
                dict(treatment="unknown"),dict(permitted=False),dict(safe=False),
                dict(reaped=False),dict(veto=True),dict(verdict="FAULT"),
                dict(action="retry",verdict="SETUP_RETRY"))):
            cursor = r.Cursor(replace(self.series,root=str(self.path/f"stop{i}")))
            cursor.initialize()
            state = cursor.step(approval(cursor,cursor.status(),1),lambda t:result(t,**changes))
            self.assertIsNotNone(state.stopped)
            self.assertIsNone(cursor.status().next_slot)
            self.assertEqual(state.inventory()["entered"],int(i != 0))

    def test_setup_proof(self):
        for i,changes in enumerate((dict(withheld=False),dict(zero_production=False),
                dict(ordinary_setup=False),dict(safe=False),dict(veto=True),dict(reaped=False),
                dict(actual_media_us=1),dict(deviations=("repeat",)),dict(permitted=False))):
            cursor = r.Cursor(replace(self.series,root=str(self.path/f"setup{i}")))
            cursor.initialize()
            state = cursor.step(approval(cursor,cursor.status(),1),lambda t:retry(t,**changes))
            self.assertIsNotNone(state.stopped)
            self.assertIsNone(cursor.status().next_slot)

    def test_unknown_release(self):
        state = self.cursor.step(self.first, lambda t: result(t, verdict="UNKNOWN",
                                 zero_production=True, actual_media_us=0))
        self.assertEqual((state.index, state.stopped), (0, "inconsistent_release"))

    def test_consumed(self):
        def terminal(t):
            return result(t, verdict="OUTCOME", actual_media_us=0, zero_production=True,
                          protocol_terminal=c.Ref("terminal", 1))
        state = self.cursor.step(self.first,terminal)
        self.assertEqual(state.index,1)
        def isolated(t):
            return result(t, verdict="UNKNOWN", deviations=("gap",), actual_media_us=14000000)
        state = self.cursor.step(approval(self.cursor,state,2),isolated)
        self.assertEqual(state.index,2)
        self.assertEqual(state.inventory()["entered"],2)
        self.assertEqual(state.inventory()["deviations"],[("0000000000000002","gap")])
        self.assertEqual(state.inventory()["actual_media_us"], 14000000)
        self.assertEqual(len(state.inventory()["unstarted"]),154)
        with self.cursor.journal.open("ab") as f:
            f.write(b"P ")
        with self.assertRaises(ValueError):
            self.cursor.status()
