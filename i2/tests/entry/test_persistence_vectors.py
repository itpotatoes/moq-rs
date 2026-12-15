"""W8 flush, admission and acknowledgement order under a fixed local clock."""
import fcntl
import os
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import patch

from i1.common import encode
from i2 import cursor, schema as c
from i2.capture.storage import Remaining, Storage
from i2.entry import channels, coverage, decision, ledger, records, release, retention, runner
from i2.tests.entry import support as s, test_release as tr, test_round


class Durability(tr.Base):
    extension_owner = test_round.Publication.extension_owner

    def test_decision_create(self):
        events = []
        folder = self.dir/"channel"
        folder.mkdir()
        with patch.object(os, "fsync", side_effect=lambda fd:events.append("file")), \
                patch.object(decision, "sync", side_effect=lambda d:events.append("directory")):
            decision.create(folder)
        self.assertEqual(events, ["file", "directory"])

    def test_contention(self):
        at = iter((10000, 35000, 35001))
        tries = []
        def busy(fd, mask):
            tries.append(mask)
            if len(tries) == 1:
                raise BlockingIOError()
        with patch.object(decision, "now", lambda:next(at)), patch.object(fcntl, "flock", busy):
            with self.assertRaises(BlockingIOError):
                with decision.turn(self.dir, s.RUN):
                    pass
        self.assertEqual(tries, [fcntl.LOCK_EX | fcntl.LOCK_NB])
        self.assertEqual((self.dir/decision.BASENAME).stat().st_mode & 0o777, 0)

    def test_decision_io_error(self):
        with patch.object(os, "write", side_effect=OSError("full")):
            with self.assertRaises(OSError):
                with decision.turn(self.dir, s.RUN) as (_, append):
                    append("PUBLISHED", "launcher", self.d.publish_from)
        self.assertEqual((self.dir/decision.BASENAME).stat().st_mode & 0o777, 0)

    def test_head(self):
        path = self.dir/"history"
        path.write_bytes(b"prefix")
        sizes = []
        with patch.object(os, "fsync", side_effect=lambda fd:sizes.append(os.fstat(fd).st_size)), patch.object(cursor, "_sync"):
            cursor.initialize_heads(path)
        self.assertEqual(sizes, [path.with_suffix(".heads").stat().st_size])
        self.assertGreater(sizes[0], 0)
        try:
            cursor.check_heads(path, [path.read_bytes()])
        except ValueError:
            self.fail("fresh history witness unreadable")

    def test_entry_sync(self):
        header = c.Header.for_attempt(c.Attempt(s.LIFE, 1, s.RUN, tr.MANIFEST), records.ROLE)
        journal = records.seal(header, [c.Event(header, 1, 1, "W8", c.Entry("observe", "guard", 0, "a"*64, ()))])
        events = []
        def cap(directory, **kw):
            events.append("reserve" if kw.get("reserve") else "check")
        with patch.object(retention, "check", cap), patch.object(records, "sync", side_effect=lambda d:events.append("dir")), \
                patch.object(os, "fsync", side_effect=lambda fd:events.append(os.fstat(fd).st_size)):
            records.persist(self.dir, records.ROLE, journal)
        self.assertEqual(events, ["reserve", len(journal.rows[0].journal_row()), len(journal.seal.dumps()), "dir", "check"])

    def test_history_batch(self):
        ctx = self.lock.ctx
        st = Storage()
        st.quota(Remaining(), *s.host())
        calls = []
        real = os.fsync
        def synced(fd):
            calls.append(os.fstat(fd).st_size)
            real(fd)
        with patch.object(os, "fsync", synced), patch.object(ledger, "sync", side_effect=lambda d:calls.append("dir")):
            try:
                history = ledger.History(ctx, 1, st)
            except (ValueError, OSError) as exc:
                self.fail("W4 opening chain rejected: "+str(exc))
            self.assertEqual(history.seq, len(st.operations)+1)
            self.assertEqual(calls, ["dir", ledger.LIMIT])
            self.assertTrue(st.sink == history.add, "storage ledger detached")
            calls.clear()
            st.record("intent", action={"op":"extend"})
            self.assertEqual(calls, [ledger.LIMIT])
            calls.clear()
            with history.extension():
                st.record("charge")
                st.record("complete")
                self.assertFalse(calls)
            self.assertEqual(calls, [ledger.LIMIT])
            self.assertEqual(history.seq, len(st.operations)+4)

    def test_partial_charge(self):
        owner, _ = self.extension_owner()
        owner.request(dict(op="quota"))
        st = owner.storage
        role = owner.due[0]
        before = owner.history.seq
        amount = owner.docs[role]["media_B"]
        extend = st.extend_native
        def interrupted(name, n):
            extend(name, n)
            raise OSError("interrupted")
        with patch.object(st, "extend_native", interrupted), self.assertRaises(OSError):
            owner.request(dict(op="extend", role=role, amount=amount))
        self.assertEqual(owner.history.seq, before+2)
        self.assertEqual(st.pending[role], amount)
        with self.assertRaises(ValueError):
            ledger.recover(owner.ctx, 1)

    def test_extension_window(self):
        owner, _ = self.extension_owner()
        st, docs = owner.storage, owner.docs
        owner.request(dict(op="quota"))
        self.clock.t = self.d.publish_from
        deadline = self.d.publish_to-release.EXTEND_RESERVE_US
        def note(kind, **kw):
            if kind == "extend":
                ack = {k: kw[k] for k in ("ledger", "role", "run", "to_B")}
                release.atomic(self.dir/(kw["role"]+".extended"), encode(dict(ack, at=self.clock())))
        try:
            acks = self.lock.extend(st, docs, note)
        except (OSError, ValueError):
            self.fail("timely extension rejected")
        self.assertTrue(acks)
        self.assertTrue(self.lock.acknowledged(acks))
        # The glob can precede the per-role read. A vanished file must refuse.
        path = self.dir/(next(iter(acks))+".extended")
        read = Path.read_bytes
        def vanish(p):
            if p == path:
                raise FileNotFoundError()
            return read(p)
        with patch.object(Path, "read_bytes", vanish):
            self.assertFalse(self.lock.acknowledged(acks))
        first = next(iter(acks))
        (self.dir/(first+".extend")).chmod(0o600)
        (self.dir/(first+".extend")).write_bytes(b"drift")
        self.assertFalse(self.lock.acknowledged(acks))
        self.clock.t = deadline
        with patch.object(st, "extend_native", side_effect=ValueError("closed")) as charge, self.assertRaises(ValueError):
            self.lock.extend(st, docs, note)
        self.assertEqual(charge.call_count, 0, "late request reached native accounting")

    def test_negative_time(self):
        row = ["mv.i2.loss.1", s.RUN, "proxy", -1, [1, 2], [0, 1], 2, 2]
        with self.assertRaises(ValueError):
            channels.loss_payload(encode(row), s.RUN)

    def test_pipe_open(self):
        with patch.object(os, "fsync", side_effect=OSError("sync")):
            with self.assertRaises(OSError):
                channels.FailurePipe(self.dir)
        self.assertTrue((self.dir/"guard.failure").is_file())

    def test_schedule(self):
        self.assertEqual(coverage.schedule("v0", s.LIFE), {"report":30})
        self.assertEqual(coverage.schedule("relay", s.LIFE), {})
        self.assertEqual(coverage.schedule("shared", s.LIFE), {"picture":30,"tick":90})
        self.assertTrue(coverage.schedule("relay", s.PRESSURE))

    def test_review_dispatch(self):
        from i2.entry import readiness
        import shutil
        tmp, _, series = s.series()
        self.addCleanup(shutil.rmtree, tmp)
        args = NS(action="readiness_review", target="row-3", authorization="a"*64, inputs=s.INPUTS)
        bound = runner.Bindings(None, None, replay=lambda *args:(args, {}))
        last = dict(start=1, run=s.RUN, evidence_sha256=s.EVIDENCE)
        state = NS(results={3:[last]})
        with patch.object(runner, "verified"), patch.object(readiness.Ladder, "ledger", return_value=state), \
                patch.object(readiness.Ladder, "assess") as assess:
            try:
                runner.dispatch(args, series, bound)
            except ValueError:
                self.fail("review dispatch refused")
        self.assertEqual(assess.call_count, 1)
        self.assertEqual(assess.call_args.args[3][-1], s.EVIDENCE)

    def test_allocation_drift(self):
        from i2.entry import readiness, series as comparison
        import shutil
        from i2.tests.entry import test_series as ts
        tmp, self.root, self.identity = s.series()
        self.addCleanup(shutil.rmtree, tmp)
        action = comparison.Runner(self.identity)
        fixture = NS(series=self.identity, root=self.root, inputs=s.INPUTS, n=0)
        permission, auth = ts.Series.permission(fixture, action)
        with patch.object(readiness, "adopted", return_value="f"*64), \
                patch.object(readiness, "storage_check", side_effect=ValueError("open")) as gate, \
                self.assertRaises(ValueError):
            ts.Series.step(fixture, action, permission, auth)
        self.assertEqual(gate.call_count, 0)

    def test_output_overrun(self):
        from i2.entry import live, supervisor
        from dataclasses import replace
        def prepare(ctx, number):
            item = s.synthetic(series_root=self.series)(ctx, number)
            return replace(item, documents={"oversize": b"x"*4096})
        def supervise(directory, deadlines, work, **kw):
            work()
        run = "00000000000000a2"
        with patch.object(supervisor, "run", supervise), patch.object(live, "archive_bound", return_value=4096), \
                patch.object(ledger.Client, "call", side_effect=ValueError("RPC")) as send, self.assertRaises(ValueError):
            storage = s.Ledger()
            storage.quota(Remaining(), *s.host())
            bound = dict(storage=storage, authorization=s.authorize(self.series, run=run))
            live.attempt(self.dir.parent/run, s.LIFE, 1, run, prepare=prepare, command=s.command,
                         series_root=self.series, precheck=s.quota, ports=(), material=lambda: None, **bound)
        self.assertEqual(send.call_count, 0, "oversized archive entered the storage RPC")

    def test_half(self):
        from i2.entry import readiness
        from i1.launch import immutable
        immutable(self.dir/"v0.reserved", dict(role="v0", budget_B=4096, media_B=16384))
        for size in (8192, 8193):
            with patch.object(ledger, "native_inventory", return_value=dict(held=size)):
                usage = readiness.native_usage(self.dir)
            self.assertEqual(usage["roles"]["v0"]["over"], size == 8193)
            self.assertEqual(usage["over"], size == 8193)

    def test_request_batch(self):
        owner, _ = self.extension_owner()
        owner.request(dict(op="quota"))
        role = owner.due[0]
        before = owner.history.seq
        writes = []
        write = owner.history._append
        def append(rows):
            writes.append([r["op"] for r in rows])
            write(rows)
        with patch.object(owner.history, "_append", append):
            owner.request(dict(op="extend", role=role, amount=owner.docs[role]["media_B"]))
        self.assertEqual(writes, [["intent"], ["charge", "complete"]])
        self.assertEqual(owner.history.seq, before+3)

    def test_precharge(self):
        st = Storage()
        st.quota(Remaining(), *s.host())
        self.assertEqual([row["op"] for row in st.operations], ["quota"])
        st.reserve_native("v0", 1 << 20)
        self.assertEqual([row["op"] for row in st.operations], ["quota", "charge"])
