"""PLAN §5. Regressions derived from W8F probes, with a synthetic monotonic clock."""
import os
from unittest.mock import patch

from i1.common import encode
from i1.launch import immutable, load
from i2.capture.storage import Remaining, Storage
from i2.entry import live, release
from i2.tests.entry import support as s, test_release as tr


class Publication(tr.Base):
    def test_stop_during_final_read(self):
        original = self.lock.handoff_intact

        def stop():
            if self.lock.staged.exists():
                immutable(self.dir/"safety-stop.json", dict(at=self.clock(), reason="safety"))
            return original()

        with patch.object(self.lock, "handoff_intact", stop):
            self.refused(self.commit)
        self.assertTrue((self.dir/"safety-stop.json").exists())
        self.assertFalse(self.lock.release.exists(), "stop preceded link")

    def test_loss_during_quota(self):
        def fail():
            self.log.first_loss = [1, self.clock(), "launcher", "queue"]
            return {}

        refs = self.ready_all()
        self.clock.t = self.d.publish_from
        self.refused(lambda: self.lock.commit(refs, lambda _: True, self.log, fail))
        self.assertFalse(self.lock.release.exists(), "sticky loss preceded link")

    def test_ready_not_visible_during_sync(self):
        # V/release.rs Participant::ready. The ready writer syncs a private inode.
        role = "shared"
        final = self.dir/(role+".ready")
        fsync, visible = os.fsync, []

        def inspect(fd):
            if os.path.isfile("/proc/self/fd/%s" % fd):
                visible.append(final.exists())
            fsync(fd)

        with patch("os.fsync", inspect):
            self.lock.ready(role, dict.fromkeys(release.keys(self.slot, role), 1), [release.GRANT])
        self.assertTrue(final.is_file())
        self.assertEqual(visible, [False])

    def test_ready_strict(self):
        self.ready_all()
        path = self.dir/"shared.ready"
        doc = load(path)
        path.chmod(0o600)
        for bad in [dict(doc, alien=1), dict(doc, generations=dict(doc["generations"], writer=2**63)),
                    dict(doc, generations=dict(doc["generations"], namespace=2**62))]:
            with self.subTest(doc=list(bad)):
                path.write_bytes(encode(bad))
                with self.assertRaises(ValueError):
                    self.lock.references()

    def timing(self, stamped, observed, succeed=False):
        refs = self.ready_all()
        self.clock.t = self.d.publish_from
        cutoff = self.d.publish_to - release.EXTEND_RESERVE_US
        st = Storage()
        st.quota(Remaining(), *s.host())
        docs = live.reserve(st, self.slot, s.RUN, s.shares(self.slot))
        last = sorted(docs)[-1]
        notes = []

        def note(kind, **kw):
            notes.append((kind, kw))
            if kind == "extend":
                # V/release.rs Participant::extension, canonical ack after application.
                ack = {k: kw[k] for k in ("ledger", "role", "run", "to_B")}
                stamp = cutoff + stamped if ack["role"] == last else self.clock()
                release.atomic(self.dir/(ack["role"]+".extended"), encode(dict(ack, at=stamp)))

        read = release.acknowledgement

        def accept(path, sent):
            raw = read(path, sent)
            if sent["role"] == last:
                self.clock.t = cutoff + observed
            return raw

        with patch.object(release, "acknowledgement", accept):
            reason = self.refused(lambda: self.lock.commit(
                refs, lambda _: True, self.log, lambda: st.quota(Remaining(), *s.host(), release=True).as_dict(),
                extend=lambda: self.lock.extend(st, docs, note)))
        self.assertEqual((self.lock.staged.exists(), self.lock.release.exists()), (succeed, succeed))
        self.assertEqual(st.pending[last], docs[last]["media_B"])
        if not succeed:
            self.assertEqual(reason, "extension")
            self.assertEqual(notes[-1][1]["missing"], [last])
            self.lock.withhold()

    def extension_owner(self):
        from i2.entry import ledger, series
        ctx = self.lock.ctx
        st = Storage()
        st.quota(Remaining(), *s.host())
        docs = live.reserve(st, self.slot, s.RUN, live.admit(self.slot))
        owner = ledger.Owner(ctx, 1, st, series.release_check(st, st.remaining, s.host),
                             docs, live.archive_bound(self.slot))
        self.addCleanup(owner.server.close)
        self.addCleanup(owner.client.sock.close)
        prepared = s.synthetic({}, self.series)(ctx, 1)
        owner.request(dict(op="archive", manifest=prepared.attempt.manifest_sha256,
                           documents={k: v.hex() for k, v in prepared.documents.items()}))
        return owner, prepared

    def test_extension_sync_cost(self):
        """Five real W4 charges plus request writes in the fixed 350 ms."""
        from i1.common import digest
        from i2.entry import ledger
        owner, prepared = self.extension_owner()
        ctx, st, docs = owner.ctx, owner.storage, owner.docs
        self.lock = release.Interlock(ctx, prepared.attempt.manifest_sha256, self.d, self.series, self.clock)
        refs = self.ready_all()
        self.clock.t = self.d.publish_from
        fsync, synced, accepted = os.fsync, [], []

        def sync(fd):
            fsync(fd)
            # Model the serial Python path, not other processes' concurrent IO.
            self.clock.t += 13_000
            if os.path.samefile(fd, owner.history.path):
                lines = owner.history.path.read_bytes().rstrip(b"\0").splitlines(keepends=True)
                synced.append(digest(lines[-1]))

        def call(op, **fields):
            result = owner.request(dict(op=op, **fields))
            self.assertEqual(synced[-1], owner.history.prev)
            owner.client.sha = st.inventory.hexdigest()
            return result

        def note(kind, **fields):
            if kind == "extend":
                # i1_role/release.rs Participant::extension. The real synced
                # charge must already replay by the time this role can apply.
                role = fields["role"]
                recovered = ledger.recover(ctx, 1, synced[-1])
                self.assertEqual(recovered.pending[role], docs[role]["media_B"])
                ack = {k: fields[k] for k in ("ledger", "role", "run", "to_B")}
                with patch.object(os, "fsync", fsync):
                    release.atomic(self.dir/(role+".extended"), encode(dict(ack, at=self.clock())))
            if kind == "acknowledged":
                accepted.append((fields["role"], fields["accepted_us"]))

        with patch.object(owner.client, "call", call), patch.object(os, "fsync", sync):
            error = self.refused(lambda: self.lock.commit(
                refs, lambda _: True, self.log, owner.client.quota,
                extend=lambda: self.lock.extend(owner.client, docs, note)))
        self.assertIsNone(error, (self.clock()-self.d.publish_from, accepted))
        self.assertEqual([role for role, _ in accepted], sorted(docs))
        self.assertTrue(all(self.d.publish_from <= at <= self.d.publish_to-release.EXTEND_RESERVE_US
                            for _, at in accepted))
        self.assertTrue(self.lock.release.is_file())

    def test_partial_extension_stays_unresolved(self):
        from i2.entry import ledger
        owner, _ = self.extension_owner()
        ctx, st, docs = owner.ctx, owner.storage, owner.docs
        owner.request(dict(op="quota"))
        extend = st.extend_native
        role = sorted(docs)[0]
        amount = docs[role]["media_B"]
        seq = owner.history.seq

        def interrupted(name, n):
            with self.assertRaisesRegex(ValueError, "W4 partial"):
                ledger.recover(ctx, 1)
            extend(name, n)
            raise OSError("after charge")

        with patch.object(st, "extend_native", interrupted), self.assertRaisesRegex(OSError, "after charge"):
            owner.request(dict(op="extend", role=role, amount=amount))
        self.assertEqual(owner.history.seq, seq+2)  # intent and charge, no completion
        self.assertEqual(st.pending[role], amount)
        self.assertFalse((self.dir/(role+".extend")).exists())
        with self.assertRaisesRegex(ValueError, "W4 partial"):
            ledger.recover(ctx, 1, owner.history.prev)

    def test_last_read_late(self):
        self.timing(0, 1)

    def test_last_stamp_future(self):
        self.timing(0, -1)

    def test_last_stamp_late(self):
        self.timing(1, 1)

    def test_before_request(self):
        self.timing(-350001, -1)

    def test_inclusive(self):
        self.timing(0, 0, True)

    def test_early(self):
        self.timing(-1, -1, True)

    def test_guard_first(self):
        refs = self.ready_all()
        self.clock.t = self.d.publish_from
        release.decision.inhibit(self.dir, s.RUN, "guard", self.clock)
        with self.assertRaisesRegex(ValueError, "inhibited"):
            self.lock.commit(refs, lambda _: True, self.log, lambda: {})
        self.assertFalse(self.lock.release.exists())

    def test_link_first(self):
        self.commit()
        release.decision.inhibit(self.dir, s.RUN, "proxy", self.clock)
        release.decision.inhibit(self.dir, s.RUN, "guard", self.clock)
        with release.decision.turn(self.dir, s.RUN) as (rows, _):
            self.assertEqual([(x["state"], x["at"], x["source"]) for x in rows],
                             [("PUBLISHED", self.clock(), "launcher"), ("INHIBITED", self.clock(), "proxy")])
        self.assertTrue(self.lock.release.samefile(self.lock.staged))
        with self.assertRaises(ValueError):
            self.lock.withhold()

    def test_queue_failure_trips_channel(self):
        log = release.decision.LauncherLog(self.dir/"bounded", s.RUN, self.clock, cap=1)
        self.addCleanup(lambda: log.close(self.clock(), {}))
        self.assertTrue(log.put(self.clock(), "a", "launcher"))
        self.assertFalse(log.put(self.clock(), "b", "launcher"))
        with release.decision.turn(self.dir, s.RUN) as (rows, _):
            self.assertEqual(rows[0]["state"], "INHIBITED")
