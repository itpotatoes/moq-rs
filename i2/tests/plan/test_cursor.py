from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock

from i1.common import digest, encode
from i2 import cursor as r, order, schema as c


def approval(cursor, state, n):
    return r.Permission(cursor.identity, state.head, state.next_slot.stable_id, state.number,
                        f"{n:016x}", n*50_000_000, f"{n:064x}", False)


def result(reservation, entry="yes", verdict="CLEAN", action="advance", treatment="verified",
           permitted=True, **changes):
    p, ctx = reservation.permission, reservation.context
    attempt = c.Attempt(ctx.slot, p.number, ctx.run, digest(encode(ctx.run)))
    scope = c.Scope(None, None, None, None, None, ("slot",), True, None)
    d = c.Disposition(scope, (), entry, treatment, "NA", (), (), (), verdict, verdict, action, permitted)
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
        for n in (1,2,3):
            state = self.cursor.step(approval(self.cursor,state,n),retry)
        self.assertEqual((state.number,state.stopped),(3,"setup_exhausted"))
        self.assertIsNone(r.Cursor(self.series).status().next_slot)
        self.assertEqual(len(state.inventory()["unstarted"]),155)
        self.assertEqual(state.inventory()["entered"],0)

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
            self.assertIn(ticket.permission.dumps(),self.cursor.journal.read_bytes())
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
        self.assertIn(b"R " + state.results[0].dumps(), self.cursor.journal.read_bytes())
        self.assertEqual(self.cursor.status(state.head), state)
        self.assertEqual(state.head, state.results[0].stable_id)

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

    def test_consumed(self):
        def terminal(t):
            return result(t, verdict="OUTCOME", actual_media_us=0, zero_production=True)
        state = self.cursor.step(self.first,terminal)
        self.assertEqual(state.index,1)
        def isolated(t):
            return result(t, verdict="UNKNOWN", deviations=("gap",), actual_media_us=None)
        state = self.cursor.step(approval(self.cursor,state,2),isolated)
        self.assertEqual(state.index,2)
        self.assertEqual(state.inventory()["entered"],2)
        self.assertEqual(state.inventory()["deviations"],[("0000000000000002","gap")])
        self.assertIsNone(state.inventory()["actual_media_us"])
        self.assertEqual(len(state.inventory()["unstarted"]),154)
        with self.cursor.journal.open("ab") as f:
            f.write(b"P ")
        with self.assertRaises(ValueError):
            self.cursor.status()
