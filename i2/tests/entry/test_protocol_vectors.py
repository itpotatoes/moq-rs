"""Offline W8 positive vectors for gates with mandatory rejection controls elsewhere."""
import fcntl
import os
from pathlib import Path
from types import SimpleNamespace as NS
import unittest
from unittest.mock import patch

from i1.checker import Issues
from i1.common import digest, encode
from i1.launch import immutable, load
from i2 import order, plan, schema as c
from i2.entry import channels, coverage, decision, ledger, live, records, release, review, setup, supervisor
from i2.tests.entry import support as s, test_coverage, test_release as tr, test_round


class Protocol(tr.Base):
    extension_owner = test_round.Publication.extension_owner
    entered = tr.Entered.entered

    def test_settled(self):
        """Charge, sync, acknowledge, settle and independently reconstruct each role."""
        try:
            owner, prepared = self.extension_owner()
            st = owner.storage
            quota = owner.request({"op": "quota"})
            for role, doc in sorted(owner.docs.items()):
                immutable(self.dir/(role+".reserved"), doc)
                amount = doc["media_B"]
                if amount > doc["budget_B"]:
                    owner.request(dict(op="extend", role=role, amount=amount))
                    receipt = dict(role=role, ledger=st.inventory.hexdigest())
                    for suffix in (".extend", ".extended"):
                        immutable(self.dir/(role+suffix), receipt)
                s.empty_journal(self.dir, role, s.RUN, amount, self.d.D)
            immutable(self.dir/"release.json", dict(quota=quota))
            audit = NS(never_started=(), issues=Issues(), exits={r: (self.d.join, 0) for r in owner.docs})
            ledger.settle(owner, audit)
            state = ledger.recover(owner.ctx, 1, owner.history.prev)
        except (OSError, ValueError, KeyError) as exc:
            self.fail("complete W4 charge history was not recoverable: "+str(exc))
        self.assertEqual(audit.issues.rows, [])
        self.assertFalse(st.pending or state.pending)
        self.assertEqual(set(state.settlement), set(self.lock.roles))
        self.assertEqual(st.raw_inventory(), state.raw_inventory())
        self.assertEqual(load(self.dir/"w4.settled")["head"], owner.history.prev)
        for role, row in state.settlement.items():
            stat = (self.dir/role/"seal").stat()
            self.assertEqual(row["held"], max(stat.st_size, 512*stat.st_blocks))
            self.assertEqual(row["reserved_B"], owner.docs[role]["media_B"])
        self.assertEqual((self.dir/"archive/master.json").read_bytes(), prepared.documents["master.json"])

    def test_cancel(self):
        try:
            owner, _ = self.extension_owner()
            (self.dir/"launcher").mkdir(exist_ok=True)
            self.log.close(self.clock(), {})
            audit = NS(never_started=set(owner.docs), journal_intact=True, issues=Issues())
            charged = owner.storage.charged
            ledger.settle(owner, audit)
            result = ledger.recover(owner.ctx, 1, owner.history.prev)
        except (OSError, ValueError, KeyError) as exc:
            self.fail("non-creation evidence did not settle: "+str(exc))
        self.assertFalse(result.pending)
        # Each cancellation adds a zero-payload block and one ledger block.
        self.assertEqual(result.charged, charged+2*result.block*len(owner.docs))
        for role in sorted(owner.docs):
            self.assertEqual(result.settlement[role]["cancelled"],
                             digest((self.dir/(role+".cancelled")).read_bytes()))

    def test_valid_entry(self):
        try:
            audit = self.entered()
        except ValueError as exc:
            self.fail("complete release was refused: "+str(exc))
        self.assertIs(audit.facts.reaped, True)
        self.assertEqual(audit.facts.entry, "yes")
        self.assertFalse(audit.hold, "sealed release with timely drain and complete child exits held")
        self.assertEqual(set(audit.ends), set(self.lock.roles))

    def test_publication(self):
        writes = []
        real = decision.flush
        def flushed(path):
            real(path)
            writes.append((path/"release.json").exists())
        with patch.object(decision, "flush", flushed):
            try:
                published = self.commit()
            except ValueError as exc:
                self.fail("valid ready set rejected: "+str(exc))
        self.assertEqual(writes, [True])
        self.assertTrue(self.lock.release.is_file())
        self.assertEqual(load(self.lock.release)["id"], published)
        self.assertEqual(load(self.dir/decision.BASENAME)["state"], "PUBLISHED")

    def test_decisions(self):
        events = []
        real_flock, real_sync, check = fcntl.flock, os.fsync, decision.check
        def flock(fd, mask):
            events.append("unlock" if mask == fcntl.LOCK_UN else "lock")
            real_flock(fd, mask)
        def synced(fd):
            events.append("sync")
            real_sync(fd)
        def checked(fd, path):
            events.append("check")
            check(fd, path)
        try:
            with patch.object(fcntl, "flock", flock), patch.object(os, "fsync", synced), \
                    patch.object(decision, "check", checked):
                with decision.turn(self.dir, s.RUN) as (_, append):
                    append("PUBLISHED", "launcher", self.d.publish_from)
                decision.inhibit(self.dir, s.RUN, "guard", lambda: self.d.publish_from)
            decision.inhibit(self.dir, s.RUN, "v0", lambda: self.d.publish_to)
            rows = decision.history((self.dir/decision.BASENAME).read_bytes(), s.RUN)
        except (OSError, ValueError) as exc:
            self.fail("legal publication and first inhibition did not persist: "+str(exc))
        self.assertEqual(events, ["check", "lock", "check", "unlock"]*2+["check", "sync"])
        self.assertEqual([(x["source"], x["state"], x["order"]) for x in rows],
                         [("launcher", "PUBLISHED", 1), ("guard", "INHIBITED", 2)])

    def test_interrupted_row(self):
        log = decision.LauncherLog(self.dir/"other", s.RUN, self.clock)
        self.addCleanup(log.close, self.clock(), {})
        with self.assertRaises(supervisor.Stop):
            log.interrupt(supervisor.Stop())
        events = []
        def record(*args, **fields):
            log.interrupt(supervisor.Stop())
            events.append("finished")
            return True
        with patch.object(decision.Recorder, "put", record), self.assertRaises(supervisor.Stop):
            log.put(self.clock(), "begin", "launcher")
        self.assertEqual(events, ["finished"])
        with self.assertRaises(supervisor.Stop):
            log.interrupt(supervisor.Stop())
        self.assertTrue(log.put(self.clock(), "begin", "launcher"))

    def test_pipe(self):
        x = ["mv.i2.loss.1", s.RUN, "proxy", 11, [1, 2], [0, 1], 2, 2]
        raw = encode(x)
        synced = []
        stops = []
        fsync = os.fsync
        def note(fd):
            synced.append(os.fstat(fd).st_size)
            fsync(fd)
        try:
            with patch.object(os, "fsync", note):
                pipe = channels.FailurePipe(self.dir)
                self.addCleanup(pipe.close)
                os.write(pipe.w, raw)
                pipe.read(lambda t, _: stops.append(t), lambda: 25)
                stored = (self.dir/"guard.failure").read_bytes()
                loss = channels.loss_payload(stored, s.RUN)
        except (OSError, ValueError) as exc:
            self.fail("proxy loss did not reach durable storage: "+str(exc))
        self.assertEqual(stops, [25])
        self.assertEqual(loss, x)
        self.assertEqual(stored, raw)
        self.assertEqual((len(synced), synced[0], synced[-1]), (3, 512, len(raw)))
        os.write(pipe.w, raw)
        with self.assertRaises(ValueError):
            pipe.read(lambda *_: None, lambda: 26)
        pipe.close()
        self.assertEqual((pipe.r, pipe.w), (-1, -1))

    def test_barrier(self):
        slot = order.MEDIA_READINESS[1]
        ctx = plan.Context(slot, s.RUN, tr.B, self.dir)
        try:
            with channels.barrier(ctx) as ends:
                self.assertEqual(set(ends), {"shared", "relay"})
                owned = load(self.dir/"barrier.json")
                self.assertEqual(owned["slot"], slot.stable_id)
                for name, sock in ends.items():
                    self.assertTrue(os.fstat(sock.fileno()).st_ino == owned["owners"][name], "wrong barrier owner")
                    argv = supervisor.descriptor([], name, ctx, self.d, 400, "a"*64, "b"*64, -1, sock.fileno())
                    self.assertEqual(argv[-1], str(sock.fileno()))
                    with self.assertRaises(ValueError):
                        supervisor.descriptor([], name, ctx, self.d, 400, "a"*64, "b"*64, -1, 400)
        except (OSError, ValueError) as exc:
            self.fail("valid B-only descriptor was refused: "+str(exc))

    def test_complete(self):
        att = c.Attempt(s.LIFE, 1, s.RUN, tr.MANIFEST)
        recs = []
        try:
            for role in self.lock.roles:
                end = dict(at=self.d.close, **s.generated(role, 30, self.d.t0))
                rows = list(test_coverage.rows(s.LIFE, role, self.d))
                rec = coverage.record(att, role, self.d, "aa"*32, end, rows, (), True)
                self.assertEqual((rec["kind"], rec["covered_until_us"]), ("complete", self.d.t0+1_000_000))
                self.assertEqual(len(rec["proof_refs"]), len(rows))
                recs.append(rec)
            result = coverage.combine(att, self.d, recs)
        except ValueError as exc:
            self.fail("complete scheduled coverage rejected: "+str(exc))
        self.assertEqual((result.elapsed_us, result.terminal), (1_000_000, False))

    def test_terminal(self):
        t = self.d.t0
        stream = dict(connection=0, session=1)
        rows = [(1, t, "rx_read", stream),
                (2, t, "i2_accept_stop", dict(stream, actual=t, cause="closed", closed_observed=True)),
                (3, t+1, "connection_end", dict(stream, closed=True))]
        att = c.Attempt(s.LIFE, 1, s.RUN, tr.MANIFEST)
        try:
            recs = [coverage.record(att, role, self.d, "a"*64, dict(at=t+1, generated=0), rows, (0,), True)
                    for role in self.lock.roles]
            span = coverage.combine(att, self.d, recs)
        except ValueError as exc:
            self.fail("proved terminal at t0 rejected: "+str(exc))
        self.assertEqual((span.elapsed_us, span.terminal), (0, True))
        self.assertEqual(recs[0]["proof_refs"], [(recs[0]["role"], 2), (recs[0]["role"], 3)])
        self.assertIsNone(coverage.terminal("relay", rows[:-1], (0,))[0])
        self.assertIsNone(coverage.terminal("relay", rows+[(4, t+2, "rx_read", stream)], (0,))[0])
        producer = next(row for row in recs if row["role"] == "shared")
        producer["kind"] = "complete"
        self.assertIsNone(coverage.combine(att, self.d, recs).elapsed_us)
        recs[0]["kind"] = "unknown"
        self.assertIsNone(coverage.combine(att, self.d, recs).elapsed_us)
