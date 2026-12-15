"""Private W8 receipts, native hold attribution and persistent RPC outcomes."""
from io import BytesIO
from types import SimpleNamespace as NS
from unittest.mock import MagicMock, patch
from unittest import TestCase
import shutil

from i1.common import digest, encode
from i1.launch import immutable
from i2.entry import decision, history, ledger, readiness, records, review, setup
from i2.link import capture, suite
from i2.tests.entry import support as s, test_release as tr, test_round, test_records


class Receipt(TestCase):
    def setUp(self):
        tmp, self.root, series = s.series()
        self.addCleanup(shutil.rmtree, tmp)
        self.ladder = readiness.Ladder(self.root, series.stable_id)

    def test_receipts(self):
        folder = self.ladder.path/"row-3"/s.RUN
        folder.mkdir(parents=True)
        (folder/"log").write_bytes(b"retained")
        profile = readiness.ROWS[4].slot.profile
        path = self.root/"udp"/profile/"1"
        path.mkdir(parents=True)
        (self.ladder.path/f"handoff-{profile}.json").write_bytes(b"approved")
        grants, boots, rows = {"comparison":NS(action="comparison_step")}, {}, [dict(kind="refused", row=3)]
        def append(kind, n, action="readiness_review", **kw):
            sha = digest(encode([kind, n]))
            review_id = digest(encode(sha))
            grants[sha] = NS(target=f"row-{n}", action=action, attempt=1, review_sha256=review_id,
                             inputs_sha256=s.INPUTS)
            rows.append(dict(row=n, kind=kind, authorization=sha, review=review_id, inputs=s.INPUTS, **kw))
            return sha
        boots[append("begin", 3, "readiness_row", start=1, run=s.RUN)] = s.RUN
        rows.append(dict(kind="result", row=3, run=s.RUN, retained=dict(log=digest(b"retained"))))
        append("review", 3, start=1, run=s.RUN, manifest=tr.MANIFEST, report=s.INPUTS,
               disposition="d"*64, evidence_sha256=s.INPUTS, media_us=1000000)
        append("begin", 5, "udp_suite", start=1, run="1"*16)
        state = NS(open=(5, 1), results={5:[dict(start=1)]})
        with patch.object(history, "receipts", side_effect=lambda *_:(grants.copy(), boots)), \
                patch.object(review, "retained", return_value=dict(entry=s.INPUTS, actual_media_us=1000000)) as read, \
                patch.object(suite, "sealed") as sealed:
            try:
                history.ladder(self.ladder, rows, state)
                rows.append(dict(kind="result", row=5, start=1, reserved=True, signed="e"*64))
                append("handoff", 5, profile=profile, document=digest(b"approved"))
                state.open = None
                history.ladder(self.ladder, rows, state)
            except (AttributeError, KeyError, ValueError, TypeError, OSError) as exc:
                self.fail("reconciled receipt chain rejected "+str(exc))
            self.assertEqual(read.call_count, 2)
            sealed.assert_called_once_with(path, "e"*64)
            (folder/"log").write_bytes(b"replacement")
            with self.assertRaises(ValueError):
                history.ladder(self.ladder, rows, state)

    def test_comparison_receipts(self):
        path = self.root/"attempts"/s.RUN
        path.mkdir(parents=True)
        (path/"guard.end").touch()
        p = NS(review_sha256="e"*64, slot_id="slot", number=1, run=s.RUN)
        grant = NS(action="comparison_step", review_sha256=p.review_sha256, target=p.slot_id, attempt=1,
                   inputs_sha256=s.INPUTS)
        grants, boots = dict(start=grant, other=NS(action="readiness_row")), {}
        state = NS(attempted=[p], results=[])
        with patch.object(history, "receipts", return_value=(grants, boots)):
            with self.assertRaises(ValueError):
                history.comparison(self.root, s.INPUTS, state, s.INPUTS, None)
            boots["start"] = p.run
            try:
                history.comparison(self.root, s.INPUTS, state, s.INPUTS, None)
            except (ValueError, AttributeError) as exc:
                self.fail("comparison bootstrap rejected "+str(exc))

    def test_ledger_rpc(self):
        sock = MagicMock()
        client = ledger.Client(sock)
        ok = dict(inventory=s.INPUTS, result=123)
        sock.makefile.side_effect = [BytesIO(encode(ok)), BytesIO(encode(dict(error="refused", **ok)))]
        try:
            self.assertEqual(client.call("quota"), 123)
        except ValueError:
            self.fail("quota response rejected")
        self.assertEqual(client.hexdigest(), s.INPUTS)
        with self.assertRaises(ValueError):
            client.call("quota")
        for mode in ("idle", "end", "error", "quota"):
            sock = MagicMock()
            sock.__enter__.return_value = sock
            arg = encode(dict(op="quota"))
            sock.makefile.return_value = BytesIO(b"" if mode == "end" else arg*2)
            owner = NS(client=client, server=sock, docs={}, ctx=NS(launch_us=1000), bound=1000,
                       storage=MagicMock(), request=MagicMock(return_value=123))
            owner.storage.inventory.hexdigest.return_value = s.INPUTS
            if mode == "error":
                owner.request.side_effect = ValueError("refused")
            with patch.object(ledger.select, "select", return_value=([] if mode == "idle" else [sock], [], [])):
                ledger.Owner.serve(owner)
            self.assertEqual(sock.sendall.call_count, dict(idle=0, end=0, error=1, quota=2)[mode])
            self.assertEqual(owner.storage.record.call_count, int(mode == "error"))
            if mode == "quota":
                sock.sendall.assert_called_with(encode(ok))


class Revocation(tr.Base):
    guard, withheld, journal = tr.Audit.guard, tr.Audit.withheld, tr.Audit.journal
    extension_owner = test_round.Publication.extension_owner

    def test_unsealed(self):
        self.clock.t = self.d.ready+10
        self.lock.withhold()
        for role in self.lock.roles:
            if role != "v1":
                self.lock.close_generator(role, "withheld", 0)
        self.journal("readiness")
        self.log.close(self.d.ready+100, {"children": 0})
        self.guard()
        audit = setup.reconstruct(self.lock, self.series)
        self.assertTrue(("v1", None, "gap", "unsealed participant") in audit.issues.rows)
        self.assertFalse(audit.facts.retry_evidence)

    def test_origins(self):
        self.B = tr.B
        att, root, path = test_records.Synthetic.make(self)
        for name in ("archive.json", "w4.settled", "proxy.inventory"):
            immutable(path/name, dict(source=name))
        body = dict(run=s.RUN, manifest=att.manifest_sha256, version=records.RELEASE_VERSION)
        immutable(path/"release.json", dict(body, id=digest(encode(body))))
        for role in self.lock.roles:
            (path/role).mkdir()
            immutable(path/role/"seal", dict(role=role))
            immutable(path/(role+".end"), dict(run=s.RUN, role=role, released=True, generated=0))
        try:
            journal = records.write(att, path, root)
            reopened = records.read(att, path, journal.seal_sha256)
            verified = review.observations(reopened, False)
        except (ValueError, OSError, TypeError, KeyError, AttributeError, records.ExportGap):
            self.fail("complete primary inputs refused")
        self.assertEqual(set(verified), {"safety", *records.OBSERVATIONS} - {"link"})
        observed = {e.record.participant:e.at_us for e in journal.rows
                    if getattr(e.record, "action", None) == "observe"}
        self.assertEqual(observed.get("v0.end"), self.B+250000)
        self.assertNotIn("link", observed)

    def test_revoke_ready(self):
        self.withheld()
        immutable(self.dir/"v1.revoked", dict(binding="1/session", at=self.clock(), generation=1, post=False))
        self.journal("revoked")
        self.log.close(self.d.ready+100, {"children": 0})
        self.guard()
        audit = setup.reconstruct(self.lock, self.series)
        self.assertTrue(audit.facts.retry_evidence, "ready generation did not prove pre-release revocation")
        self.assertFalse(audit.hold)

    def test_recovery_head(self):
        owner, _ = self.extension_owner()
        try:
            ledger.recover(owner.ctx, 1, owner.history.prev)
        except (ValueError, IndexError, KeyError) as exc:
            self.fail("complete W4 prefix refused "+str(exc))
        with self.assertRaises(ValueError):
            ledger.recover(owner.ctx, 1, "f"*64)

    def test_recorder_trip(self):
        with patch.object(decision, "inhibit") as inhibit:
            log = object.__new__(decision.LauncherLog)
            log._directory, log._run, log._clock = self.dir, s.RUN, self.clock
            log._tripped = False
            log.first_loss = None
            inhibit.assert_not_called()
            log.first_loss = 1
            inhibit.assert_called_once_with(self.dir, s.RUN, "launcher", self.clock)
            log.error = "also failed"
            self.assertEqual(inhibit.call_count, 1)


class ProxyFence(tr.Base):
    slot = s.PRESSURE
    setUp = tr.Qualified.setUp
    journal, guard = tr.Audit.journal, tr.Audit.guard

    def test_withheld(self):
        self.clock.t = self.d.ready+10
        self.lock.withhold()
        for role in self.lock.roles:
            self.lock.close_generator(role, "withheld", 0)
        put = self.log.put
        def record(at, kind, who, **fields):
            if kind == "spawn" and fields["role"] == "proxy":
                fields["process"] = s.RUN
            return put(at, kind, who, **fields)
        with patch.object(self.log, "put", record):
            self.journal("readiness")
        self.log.close(self.d.ready+100, {"children": 0})
        self.guard()
        doc = dict(granted_sends_after_t0=0, finish=[8, 0, self.clock()], arm=dict(inode=8), stop=self.clock())
        with patch.object(capture, "facts", return_value=doc) as facts:
            audit = setup.reconstruct(self.lock, self.series)
            self.assertFalse(any(reason == "proxy capture" for *_, reason in audit.blocking))
            facts.assert_called_once_with(self.dir, s.RUN, s.RUN, "withheld")
            doc["finish"][2] -= 1
            audit = setup.reconstruct(self.lock, self.series)
            self.assertTrue(any(reason == "proxy capture" for *_, reason in audit.blocking))
            doc["finish"][2] += 1
            decision.inhibit(self.dir, s.RUN, "proxy", self.clock)
            audit = setup.reconstruct(self.lock, self.series)
            self.assertTrue(any(reason == "decision history" for *_, reason in audit.blocking))
            self.assertFalse(any(reason == "journal loss" for *_, reason in audit.blocking))
            (self.dir/"proxy.fault").touch()
            audit = setup.reconstruct(self.lock, self.series)
            self.assertTrue(any(role == "proxy" and reason == "journal loss"
                                for role, _, _, reason in audit.blocking))
