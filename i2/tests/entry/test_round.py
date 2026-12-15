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
