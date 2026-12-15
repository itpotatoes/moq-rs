"""Ownership boundaries for W1, W4, review histories and scoped comparisons."""
import contextlib
from dataclasses import replace
import fcntl
import io
from types import SimpleNamespace as NS
from unittest.mock import patch

from i1.checker import Issues
from i1.common import digest, encode
from i1.launch import immutable, load
from i2 import plan, schema as c
from i2.capture.storage import Storage
from i2.entry import (authority, decision, dependencies, history, ledger, live,
                      release, review, runner, setup, supervisor, witnesses)
from i2.tests.entry import support as s, test_release as tr, test_round
from i2.tests.replay.support import Events
from i2.validity import closure
import i2_run


class Boundaries(tr.Base):
    extension_owner = test_round.Publication.extension_owner

    def test_extension_history(self):
        owner, prepared = self.extension_owner()
        self.lock = release.Interlock(owner.ctx, prepared.attempt.manifest_sha256, self.d, self.series, self.clock)
        owner.request(dict(op="quota"))
        self.clock.t = self.d.publish_from
        for role, doc in owner.docs.items():
            immutable(self.dir/(role+".reserved"), doc)
        rows = []
        def note(kind, **fields):
            rows.append((len(rows)+1, self.clock(), kind, "launcher", fields))
            if kind == "extend":
                ack = {k:fields[k] for k in ("ledger", "role", "run", "to_B")}
                immutable(self.dir/(fields["role"]+".extended"), dict(ack, at=self.clock()))
        self.lock.extend(owner.storage, owner.docs, note)
        immutable(self.dir/"release.json", dict(at=self.clock()))
        def errors(current):
            issues = Issues()
            setup.extensions(self.lock, True, issues, True, current)
            return [why for _, _, _, why in issues.rows]
        self.assertFalse(errors(rows))
        self.assertTrue(errors(rows[1:]))
        requests = [row for row in rows if row[2] == "extend"]
        rest = [row for row in rows if row[2] != "extend"]
        self.assertIn("extension order", errors(requests[::-1]+rest))
        with patch.object(ledger, "validate", wraps=ledger.validate) as validate:
            issues = Issues()
            setup.archived(self.dir, issues, self.lock, 1)
            self.assertEqual(issues.rows, [])
            validate.assert_called_once()

    def test_advance(self):
        captured = []
        st = Storage()
        st.sink = captured.append
        try:
            st.record("intent", action={"op":"quota"})
        except TypeError:
            self.fail("bound sink refused")
        self.assertEqual(len(captured), 1)
        self.assertFalse(st.operations)
        owner, _ = self.extension_owner()
        self.assertEqual(owner.due, sorted(r for r, x in owner.docs.items() if x["media_B"] > x["budget_B"]))
        owner.request(dict(op="quota"))
        role = owner.due[0]
        self.assertIsNone(owner.request(dict(op="extend", role=role, amount=owner.docs[role]["media_B"])))
        self.assertEqual(owner.storage.inventory.hexdigest(), owner.history.before)

    def test_decision_timeout(self):
        def busy(fd, flags):
            if flags != fcntl.LOCK_UN:
                raise BlockingIOError()
        with patch.object(decision, "now", side_effect=[0, 25000, 25001]), patch.object(fcntl, "flock", busy):
            with self.assertRaises(BlockingIOError):
                with decision.turn(self.dir, s.RUN):
                    self.fail("busy turn entered")

    def test_publication(self):
        order = []
        file = self.dir/"evidence"
        def ready():
            order.append(file.exists())
        release.atomic(file, b"claim", ready)
        self.assertEqual(order, [False])
        self.assertTrue(file.is_file())
        try:
            self.commit()
        except (ValueError, KeyError):
            self.fail("eligible release refused")
        self.assertGreater((self.dir/decision.BASENAME).stat().st_size, 0)

    def test_ready_auxiliary(self):
        self.ready_all()
        doc = load(self.dir/"relay.ready")
        for field in ("clock", "resource", "recorder"):
            doc["generations"][field] += 1
        try:
            self.lock.check_ready("relay", doc)
        except ValueError:
            self.fail("independent clock and recorder generations rejected")

    def test_doc(self):
        path = self.dir/"candidate"
        self.assertIsNone(setup._doc(path))
        immutable(path, {"origin":"reviewed"})
        self.assertEqual(setup._doc(path), {"origin":"reviewed"})
        alias = self.dir/"alias"
        alias.symlink_to(path)
        self.assertIs(setup._doc(alias), False)
        immutable(self.dir/"empty", {})
        self.assertIs(setup._doc(self.dir/"empty"), False)
        att = c.Attempt(s.LIFE, 1, s.RUN, s.INPUTS)
        (self.dir/"relay.loss").touch()
        self.assertIn("relay.loss", review.inventory(self.dir, att))
        try:
            frames = review.frames(att, [{"kind":"tick"}, dict(kind="visual", index=0, tier=1,
                                                                  app_B=32, tile=0, points=7),
                                        dict(kind="visual", index=0, tier=2, app_B=33, tile=0, points=7)])
        except (KeyError, ValueError):
            self.fail("visual catalogue rejected")
        self.assertEqual(frames[0], review.Frame({1:32, 2:33}, {0:7}))

    def test_contrasts(self):
        f = Events(c.Arm.L1)
        for cell, (profile, speed) in dependencies.CELLS.items():
            slot = replace(f.attempt.slot, profile=profile, speed=speed)
            key = c.OpportunityKey(slot.stable_id, 0, "tick", 270)
            schedule = NS(rows=[NS(record=NS(schedule=NS(key=key)))])
            try:
                graph = dependencies.register(slot, f.time, schedule)
            except (KeyError, ValueError):
                self.fail("valid comparison cell refused")
            nodes = closure(graph.objects[key,"D"].dependents, graph.edges)
            for arms in dependencies.CONTRASTS:
                left, right = arms
                tail = f"{left.value}.{right.value}.middle.D.pictures.v0"
                used = slot.arm in arms and not (cell == "A" and c.Arm.BLIND in arms)
                self.assertEqual(f"pair.{slot.block}.{cell}."+tail in nodes, used)
                self.assertEqual(f"interaction.{slot.block}.B-A."+tail in nodes,
                                 used and cell in ("A","B") and c.Arm.BLIND not in arms)
                self.assertEqual(f"interaction.{slot.block}.C-B."+tail in nodes,
                                 used and cell in ("B","C") and arms in dependencies.CADENCE)
            doc = dependencies.document(NS(edges=graph.edges, boundaries={}, certified={}))
            self.assertTrue(doc["edges"] == graph.edges)

    def test_proxy_sockets(self):
        ctx = plan.Context(s.PRESSURE, s.RUN, tr.B, self.dir)
        ports = plan.topology(ctx.slot)
        links, sources = {}, {}
        for role in ("relay","v0"):
            peer = ports["proxy"]
            sources[role] = NS(rows=[(1,1,"socket_counts",dict(phase="final", port=peer))])
            links[role, 1] = [(1,1,"connection",dict(peer=peer, remote=f"127.0.0.1:{peer}"))]
        def inventory(src, time, local, remote):
            return {(local, peer):({}, dict(sent=(2,1),read=(0,0),unread=(0,0)), None) for peer in remote}
        with patch.object(witnesses.integration, "socket_inventory", inventory):
            try:
                totals, peers, _ = witnesses.sockets(ctx, NS(sources=sources, links=links))
            except (ValueError, KeyError, TypeError):
                self.fail("valid pressure proxy legs rejected")
        self.assertEqual(set(peers.values()), {ports["proxy"]})
        self.assertEqual(len(totals), 2)

    def test_comparison(self):
        p = NS(review_sha256="c"*64, slot_id=s.LIFE.stable_id, number=1, run=s.RUN)
        result = NS(disposition=NS(entry="yes", dumps=lambda:b"value"), safe=True,
                    attempt=NS(run=s.RUN), evidence_sha256=s.EVIDENCE, actual_media_us=500,
                    protocol_terminal=NS(as_dict=lambda:dict(seq=1)))
        state = NS(attempted=[p], results=[result])
        pending = NS(action="comparison_step", review_sha256=p.review_sha256, target=p.slot_id,
                     attempt=1, inputs_sha256=s.INPUTS)
        with patch.object(history, "receipts", return_value=({"sha":pending}, {})), \
                patch.object(review, "retained", return_value=dict(actual_media_us=500, terminal=dict(seq=1))) as read:
            try:
                history.comparison(self.series, s.INPUTS, state, s.INPUTS, None)
            except (KeyError, ValueError, AttributeError):
                self.fail("entered reviewed comparison refused")
            read.assert_called_once()

    def test_proxy_pipe(self):
        class Finished(Exception):
            pass
        root = self.series/"pressure"
        root.mkdir()
        def supervise(directory, d, work, **kw):
            self.assertIs(kw.get("failure"), pipe.return_value)
            raise Finished()
        slot = s.PRESSURE
        with patch.object(supervisor.channels, "FailurePipe") as pipe, patch.object(supervisor, "run", supervise):
            with self.assertRaises(Finished):
                live.attempt(root/s.RUN, slot, 1, s.RUN, prepare=None, command=s.command,
                             series_root=root, precheck=s.quota, material=lambda:None,
                             ports=(), handoff=s.handoff(slot.profile), **s.bound(root, slot=slot))
            pipe.return_value.close.assert_called_once()

    def test_dispatch_status(self):
        tmp, root, series = s.series()
        import shutil
        self.addCleanup(shutil.rmtree, tmp)
        builder = s.Builder(root, series.stable_id)
        auth = builder.grant("readiness_row", "row-3")
        args = ["readiness_row", "--root", str(root), "--inputs", s.INPUTS, "--authorization", auth,
                "--target", "row-3", "--attempt", "1"]
        with patch.object(runner, "frozen", return_value=runner.Bindings(None,None)), \
                patch.object(runner, "dispatch", side_effect=ValueError("interrupted")) as dispatch, \
                patch.object(authority, "verify"), contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(i2_run.main(args), i2_run.REFUSED)
            spent = root/"authority"/"consumed"/auth
            spent.parent.mkdir(exist_ok=True)
            spent.touch()
            self.assertEqual(i2_run.main(args), 1)
            self.assertEqual(dispatch.call_count, 2)
