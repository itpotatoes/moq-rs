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
                if not (self.dir/decision.BASENAME).stat().st_mode & 0o777:
                    self.fail("retried after the deadline")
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
        self.assertTrue("relay.loss" in review.inventory(self.dir, att))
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

    def test_lifecycle_order(self):
        from i2.entry import deployment, freeze, readiness
        class Candidate(Exception):
            pass
        args = NS(action="readiness_row", target="row-4", attempt=1, authorization="a"*64, inputs=s.INPUTS,
                  permission=None)
        identity = NS(root=str(self.series), stable_id="a"*64)
        state = NS(inputs=s.INPUTS, next=lambda:("start",4,1), begin_of=lambda *_:dict(at=1))
        wall = 1+readiness.LIFECYCLE_WALL_US-readiness.planned_lifecycle_us()
        with patch.object(authority,"verify",return_value=NS(review_sha256=s.EVIDENCE)), \
                patch.object(readiness,"Ladder") as ladder, patch.object(deployment,"now",side_effect=[wall,wall+1]), \
                patch.object(freeze,"candidate",side_effect=Candidate) as candidate:
            ladder.return_value.ledger.return_value = state
            ladder.return_value.records.return_value = []
            try:
                with self.assertRaises(Candidate):
                    deployment.bind(args, identity)
                with self.assertRaises(ValueError):
                    deployment.bind(args, identity)
            except (Candidate, KeyError, ValueError):
                self.fail("lifecycle cutoff did not separate adjacent start times")
            candidate.assert_called_once()

    def test_proxy_pipe(self):
        class Finished(Exception):
            pass
        root = self.series/"pressure"
        root.mkdir()
        passed = []
        def supervise(directory, d, work, **kw):
            passed.append(kw.get("failure"))
            raise Finished()
        slot = s.PRESSURE
        with patch.object(supervisor.channels, "FailurePipe") as pipe, patch.object(supervisor, "run", supervise):
            with self.assertRaises(Finished):
                live.attempt(root/s.RUN, slot, 1, s.RUN, prepare=None, command=s.command,
                             series_root=root, precheck=s.quota, material=lambda:None,
                             ports=(), handoff=s.handoff(slot.profile), **s.bound(root, slot=slot))
            self.assertTrue(passed == [pipe.return_value])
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

    def test_invalid_history(self):
        from i2.entry import freeze
        path = self.dir/"inventory"
        pin = immutable(path, dict(version=freeze.VERSION))
        with self.assertRaises(ValueError):
            freeze.revalidate(path, pin)
        st = Storage()
        ledger.History(self.lock.ctx, 1, st)
        st.record("intent", action=dict(op="other"))
        st.record("complete", action=dict(op="other"), result=None)
        with self.assertRaises(ValueError):
            ledger.recover(self.lock.ctx, 1)

    def test_release_recovery(self):
        owner, _ = self.extension_owner()
        owner.request(dict(op="quota"))
        for role, doc in sorted(owner.docs.items()):
            amount = doc["media_B"]
            if amount > doc["budget_B"]:
                owner.request(dict(op="extend", role=role, amount=amount))
        owner.storage.record("settled", roles={})
        immutable(self.dir/"release.json", dict(quota={"drift":True}))
        with self.assertRaises(ValueError):
            ledger.recover(owner.ctx, 1)

    def test_after_exit(self):
        entered = tr.Entered.entered
        audit = entered(self, status={"v0":3})
        self.assertTrue(("v0", None, "fault", "unexplained exit") in audit.blocking)
        self.assertFalse(audit.facts.zero_production)

    def test_zero_entry(self):
        with patch.object(tr, "generated", return_value=dict(generated=0)):
            audit = tr.Entered.entered(self)
        self.assertTrue(audit.facts.zero_production)
        self.assertFalse(audit.hold)
        self.assertEqual(audit.facts.entry, "yes")

    def test_failure_before_ready(self):
        self.clock.t = self.d.ready-1
        immutable(self.dir/"v2.arm.2", dict(version="mv.i2.arm.1", role="v2", binding="2/session",
                                             generation=7, at=self.clock(), run=s.RUN))
        self.lock.revoke("v2", "2/session", 7)
        self.clock.t = self.d.ready
        for role in self.lock.roles:
            if role != "v2":
                self.lock.ready(role, dict.fromkeys(tr.keys(self.slot,role),1), [tr.GRANT]*tr.sessions(self.slot, role))
        self.clock.t += 10
        self.lock.withhold()
        for role in self.lock.roles:
            self.lock.close_generator(role, "setup" if role == "v2" else "withheld", 0)
        tr.Audit.journal(self,"revoked")
        self.log.close(self.d.ready+100, {"children":0})
        tr.Audit.guard(self)
        audit = setup.reconstruct(self.lock, self.series)
        self.assertTrue(audit.facts.retry_evidence)
        self.assertNotIn("unproved setup cause", [why for *_, why in audit.blocking])

    def test_withheld_extension(self):
        immutable(self.dir/"relay.reserved", dict(budget_B=1, media_B=2))
        rows = [(1,self.clock(),"extend","launcher",dict(role="relay"))]
        issues = Issues()
        setup.extensions(self.lock, False, issues, False, rows)
        self.assertTrue(("relay", None, "gap", "extension withheld") in issues.rows)

    def test_recomputed_failure(self):
        root = self.series/"failed"
        root.mkdir()
        with patch.object(supervisor, "run", return_value=(1,{})), \
                patch.object(live, "recompute", side_effect=ValueError("missing")), patch.object(live, "retain") as save:
            with self.assertRaises(ValueError):
                live.attempt(root/s.RUN, self.slot, 1, s.RUN, prepare=None, command=s.command, series_root=root,
                             precheck=s.quota, material=lambda:None, ports=(), **s.bound(root))
            save.assert_called_once()
            self.assertIsNone(save.call_args.args[2])

    def test_zero_seal(self):
        from i2.entry import records
        from i2.tests.entry import test_records
        self.B = tr.B
        att, root, path = test_records.Synthetic.make(self)
        immutable(path/"v0.closed", dict(run=s.RUN, role="v0", at=self.B, released=False, generated=0))
        def read():
            return [row.record for row in records.events(att,path,root)[1]
                    if getattr(row.record, "action", None) == "zero_production"]
        try:
            self.assertEqual(len(read()), 1)
            immutable(path/"v0.end", dict(generated=1))
            self.assertEqual(len(read()), 0)
        except (OSError, KeyError, ValueError):
            self.fail("closed participant could not be reconciled")

    def test_unequal_inputs(self):
        from i2.entry import readiness
        state = readiness.Ledger()
        state.inputs = s.INPUTS
        row = dict(kind="review", inputs="a"*64, row=3, status="pass", start=1, carried=[])
        with patch.object(state, "next", return_value=("review",3)), patch.object(readiness,"check_review"):
            with self.assertRaises(ValueError):
                state.apply(row)

    def test_foreign_readback(self):
        from i2.entry import readiness
        from i2.tests.entry.test_replay_vectors import Reconstruction
        from i2.validity import EntryFacts
        self.path, self.root = self.dir, self.series
        self.ctx = plan.Context(s.PRESSURE, s.RUN, tr.B, self.path)
        from i2.entry import timeline
        self.d = timeline.deadlines(s.PRESSURE, tr.B)
        self.seal, self.auth = s.INPUTS, s.EVIDENCE
        self.facts = EntryFacts("yes", reaped=True, possible_release=True)
        expected = s.handoff(s.PRESSURE.profile)
        (self.path/"handoff.json").write_bytes(expected)
        with patch.object(readiness, "series_of", return_value=NS(stable_id=s.INPUTS)), \
                patch.object(readiness, "Ladder") as ladder:
            ladder.return_value.handoff_document.return_value = expected
            Reconstruction.test_primary(self)
            ladder.return_value.handoff_document.assert_called_once_with(s.PRESSURE.profile)


class Shaped(tr.Base):
    slot = s.PRESSURE
    setUp, ready_all = tr.Qualified.setUp, tr.Qualified.ready_all

    def test_unstarted_sender(self):
        from i2.link import capture
        self.clock.t = self.d.ready+10
        self.lock.withhold()
        for role in ("relay","proxy"):
            self.lock.close_generator(role,"withheld",0)
        self.log.put(tr.B-1,"begin","launcher",B=tr.B,t0=self.d.t0,manifest=tr.MANIFEST,
                     slot=self.slot.stable_id,number=1)
        for i, role in enumerate(("relay","proxy"),1):
            self.log.put(tr.B+i,"spawn","launcher", role=role, pid=100+i, start=200+i, process=s.RUN)
        self.log.put(self.d.ready,"never_started","launcher",role="v0")
        self.log.put(self.d.ready+5,"stop","launcher",error="readiness")
        for i, role in enumerate(("relay","proxy"),1):
            self.log.put(self.d.ready+20+i,"exit","launcher",role=role,pid=100+i,start=200+i,
                         status=0,cpu_us=1,rss_B=1)
        self.log.close(self.d.ready+100, {"children":0})
        tr.Audit.guard(self)
        immutable(self.dir/"proxy.unstarted",dict(version="mv.i2.unstarted.1", run=s.RUN,role="v0",at=self.clock()))
        doc = dict(granted_sends_after_t0=0,finish=[8,0,self.clock()],arm=dict(inode=8),stop=self.clock())
        with patch.object(capture,"facts",return_value=doc) as facts:
            audit = setup.reconstruct(self.lock,self.series)
            facts.assert_called_once()
            self.assertFalse(any(why == "proxy capture" for *_,why in audit.blocking))

    def test_entered_proxy(self):
        from i2.link import capture
        (self.dir/"handoff.json").write_bytes(self.raw)
        put = self.log.put
        def record(at, kind, who, **fields):
            if kind == "spawn" and fields["role"] == "proxy":
                fields["process"] = s.RUN
            return put(at,kind,who,**fields)
        with patch.object(self.log, "put", record), patch.object(capture,"assemble",return_value=s.EVIDENCE) as assembled:
            audit = tr.Entered.entered(self)
            assembled.assert_called_once()
            self.assertEqual(audit.proxy_sha,s.EVIDENCE)

    def test_review_endpoint(self):
        from i2.tests.entry.test_joined_review import Joined
        from i2.validity import scope
        item = Joined()
        item.path, item.att = self.dir, c.Attempt(self.slot,1,s.RUN,s.INPUTS)
        from i2.entry.coverage import Span
        from i2.validity import EntryFacts
        item.span, item.facts = Span((), 1, False), EntryFacts("yes", reaped=True)
        verified = NS(checks=(), additions=(), exercises={"action":True}, outcomes=(), span=item.span,
                      terminal=None, sources={}, registry={}, deviations=(), edges={}, boundaries={},
                      certified={}, endpoints={scope():"valid"})
        with patch.object(review, "reduce_attempt", wraps=review.reduce_attempt) as reduce, \
                patch.object(review, "verify", return_value=verified):
            try:
                review.assess(item.path, self.series, item.att, item.facts, s.INPUTS, s.EVIDENCE, None, None)
            except (ValueError, TypeError, KeyError, AttributeError):
                self.fail("sealed review endpoint unavailable")
            self.assertEqual(reduce.call_args.args[3], {scope():"valid"})
            self.assertEqual(reduce.call_args.kwargs["completed"], ("action",))

    def test_interval(self):
        from i2.validity import Audit, Boundary, FINAL, scope
        from i2.tests.entry.test_joined_review import Joined
        item = Joined()
        item.setUp()
        self.addCleanup(item.doCleanups)
        audit = Audit()
        timer = c.Ref("link.media", 1)
        audit.check("link", False, "housekeeping", timer, affected=scope(start=101, through=200, boundary=timer))
        named = {n:c.Ref("w8.final",i) for i,n in enumerate(sorted(FINAL),1)}
        _, verdict, _, _, _ = item.assess(tuple(audit.checks), {scope():"valid"},
            boundaries={timer: Boundary(100,named)}, certified={(n,r):100 for n,r in named.items()})
        self.assertEqual((verdict.verdict,verdict.next_action), ("CLEAN","advance"))

    def test_pinned_ceiling(self):
        from i2 import order
        from i2.capture.storage import LIMITS
        from i2.entry import timeline
        from i2.link import capture
        from i2.tests.entry.test_timers import examples
        from i1.common import decode
        files = examples(self.series)
        slot = next(x for x in order.MEDIA_READINESS if x.profile == c.Profile.AMPLE and x.arm == c.Arm.FULL)
        attempt = c.Attempt(slot, 1, "00000000000000b2", "cd"*32)
        path = self.series/attempt.run
        (path/"proxy").mkdir(parents=True)
        held = 0
        for name in ("proxy.arm","proxy.facts","proxy.end","settings","proxy.0000"):
            parent = path/"proxy" if name in ("settings","proxy.0000") else path
            source = parent/name
            source.write_bytes(files[name])
            held += max(len(files[name]), source.stat().st_blocks*512)
        d = timeline.deadlines(slot,2000000000)
        args = path,attempt,d,"0011223344556677",d.join,0,decode(files["proxy.end"]),"a"*64
        with patch.dict(LIMITS, proxy=held+8191), self.assertRaises(ValueError):
            capture.assemble(*args)
        self.assertFalse((path/"proxy"/"capture").exists())
        with patch.dict(LIMITS, proxy=held+8192):
            try:
                capture.assemble(*args)
            except ValueError:
                self.fail("proxy refused at exact allocation limit")

    def test_no_decision(self):
        from i2.replay import Frame, Inputs, replay
        f = Events("life")
        inputs = Inputs(f.attempt, f.time, ("fixture",), (Frame({1:64,2:64},{0:2}),)*30,
                        {v:(7,)*30 for v in range(3)})
        try:
            result = replay(inputs, {})
        except (AttributeError, ValueError, KeyError, TypeError):
            self.fail("missing choice did not yield an unresolved decision")
        self.assertTrue(any(row.witness == "decision_evidence" for row in result.checks))
        self.assertTrue(all(value == (None,None) for value in result.decisions.choices.values()))

    def test_early_exit(self):
        (self.dir/"handoff.json").write_bytes(self.raw)
        from i2.link import capture
        original = self.log.put
        def rewrite(at, kind, who, **fields):
            if kind == "spawn" and fields["role"] == "proxy":
                fields["process"] = s.RUN
                self.proxy = dict(pid=fields["pid"],start=fields["start"])
            if kind == "drain":
                original(at-1,"exit","launcher",role="proxy",status=0,cpu_us=1,rss_B=1,**self.proxy)
                fields["exited"] = ["proxy"]
            if kind == "exit" and fields["role"] == "proxy":
                return True
            return original(at,kind,who,**fields)
        with patch.object(self.log, "put", rewrite), patch.object(capture, "assemble", return_value=s.EVIDENCE):
            audit = tr.Entered.entered(self)
        self.assertFalse(any(why == "drain order" for *_,why in audit.blocking))

    def test_wait_deadline(self):
        retry = []
        def busy(fd, flags):
            retry.append(flags)
            if len(retry) == 1:
                raise BlockingIOError()
        with patch.object(decision,"now",side_effect=[0,25000]), patch.object(fcntl,"flock",busy):
            try:
                with self.assertRaises(BlockingIOError):
                    with decision.turn(self.dir,s.RUN):
                        pass
            except ValueError:
                self.fail("continued to read the decision file after lock timeout")
        self.assertEqual(len(retry),1)

    def test_handoff_replay(self):
        from i2.entry import readiness
        from i2.tests.entry.test_replay_vectors import Reconstruction
        from i2.validity import EntryFacts
        self.path, self.root = self.dir,self.series
        self.seal,self.auth = s.INPUTS,s.EVIDENCE
        self.facts = EntryFacts("yes",reaped=True,possible_release=True)
        (self.path/"handoff.json").write_bytes(self.raw)
        with patch.object(readiness,"series_of",return_value=NS(stable_id=s.INPUTS)), \
                patch.object(readiness,"Ladder") as ladder:
            ladder.return_value.handoff_document.return_value = self.raw
            try:
                Reconstruction.test_primary(self)
            except AssertionError:
                self.fail("matching archived handoff did not revalidate")
            ladder.return_value.handoff_document.assert_called_once()

    def test_explicit_history(self):
        import shutil
        from i2.entry import readiness
        tmp, root, series = s.series()
        self.addCleanup(shutil.rmtree,tmp)
        ladder = readiness.Ladder(root,series.stable_id)
        ladder.initialize()
        with patch.object(ladder,"records",return_value=[]) as read:
            try:
                ladder.ledger([])
                read.assert_not_called()
                ladder.ledger()
            except (KeyError,ValueError,TypeError):
                self.fail("empty explicit or on-disk history rejected")
            read.assert_called_once()

    def test_no_extension(self):
        immutable(self.dir/"relay.reserved", dict(budget_B=1, media_B=2))
        issues = Issues()
        setup.extensions(self.lock, False, issues, False, [])
        self.assertFalse(issues.rows)

    def test_double_inhibition(self):
        raw = b"".join(encode(dict(version=decision.VERSION, run=s.RUN, at=self.clock(),
                                   order=n, source="guard", state="INHIBITED")) for n in (1, 2))
        with self.assertRaises(ValueError):
            decision.history(raw, s.RUN)

    def test_inclusive_interval(self):
        from i2.validity import Audit, Boundary, FINAL, scope
        from i2.tests.entry.test_joined_review import Joined
        item = Joined()
        item.setUp()
        self.addCleanup(item.doCleanups)
        audit = Audit()
        timer = c.Ref("link.media", 1)
        audit.check("link", False, "housekeeping", timer, affected=scope(start=99, through=100, boundary=timer))
        named = {n:c.Ref("w8.final",i) for i,n in enumerate(sorted(FINAL),1)}
        _, verdict, _, _, _ = item.assess(tuple(audit.checks), {scope():"valid"},
            boundaries={timer: Boundary(100,named)}, certified={(n,r):100 for n,r in named.items()})
        self.assertEqual(verdict.next_action, "stop")

    def test_stop_once(self):
        log = decision.LauncherLog(self.dir/"other", s.RUN, self.clock)
        self.addCleanup(log.close, self.clock(), {})
        def signal(*args, **kw):
            log.interrupt(supervisor.Stop())
            return True
        with patch.object(decision.Recorder, "put", signal), self.assertRaises(supervisor.Stop):
            log.put(self.clock(), "begin", "launcher")
        self.assertIsNone(log._interrupt)


class Withheld(tr.Base):
    def test_withheld_clean_participants(self):
        tr.Audit.withheld(self, missing=("v2",))
        tr.Audit.journal(self, "readiness")
        self.log.close(self.d.ready+100, {"children":0})
        tr.Audit.guard(self)
        audit = setup.reconstruct(self.lock, self.series)
        self.assertTrue(audit.facts.retry_evidence)
        self.assertFalse(audit.issues.rows)

    def test_complete_decisions(self):
        from i2.tests.replay.test_paths import dispatch
        trace, decisions, _, _ = dispatch(c.Arm.FULL)
        self.assertFalse(any(check.witness == "decision_evidence" for check in trace.checks))
        for viewer in range(3):
            expected, logged = decisions.choices[viewer, 3]
            self.assertIsNotNone(expected)
            self.assertIsNotNone(logged)

    def test_adoption_receipt(self):
        from i2.entry import readiness
        ladder = NS(root=self.series, path=self.dir, series_id=s.INPUTS)
        rows = [dict(kind="adopt", authorization="a", review=s.EVIDENCE, inputs=s.INPUTS)]
        grant = NS(action="readiness_review", target=readiness.ADOPTION, attempt=1,
                   review_sha256=s.EVIDENCE, inputs_sha256=s.INPUTS)
        def receipts(*_):
            return {"a":grant, "b":NS(action="comparison_step")}, {"b":s.RUN}
        with patch.object(history, "receipts", receipts):
            try:
                history.ladder(ladder, rows, NS(open=None))
            except (ValueError, KeyError):
                self.fail("adoption receipt was not distinguished from comparison bootstrap")

    def test_extension_result(self):
        from i1.common import decode
        with patch.object(ledger, "validate", wraps=ledger.validate) as checked:
            owner, _ = test_round.Publication.extension_owner(self)
            checked.assert_called_once()
        owner.request(dict(op="quota"))
        first = owner.due[0]
        owner.request(dict(op="extend", role=first, amount=owner.docs[first]["media_B"]))
        rows = owner.history.path.read_bytes().rstrip(b"\0").splitlines()
        self.assertEqual(decode(rows[-1])["operation"]["result"], None)

    def test_derivative_seal(self):
        from i2.entry import records
        att = c.Attempt(s.LIFE, 1, s.RUN, "cd"*32)
        header = c.Header.for_attempt(att, records.ROLE)
        event = c.Event(header, 1, 100, "W8", c.Sample("safety", 100, None, True, "cd"*32, None))
        journal = records.seal(header, [event])
        records.persist(self.dir, records.ROLE, journal)
        with self.assertRaises(ValueError):
            records.read(att, self.dir, "f"*64)
        try:
            self.assertEqual(records.read(att, self.dir).seal_sha256, journal.seal_sha256)
        except ValueError:
            self.fail("valid self-contained derivative refused")

    def test_wrong_archive(self):
        test_round.Publication.extension_owner(self)
        issues = Issues()
        setup.archived(self.dir, issues, self.lock, 2)
        self.assertTrue(issues.rows)

    def test_disconnected_barrier(self):
        from i2 import order
        from i2.entry import channels
        import socket
        ctx = plan.Context(order.MEDIA_READINESS[1], s.RUN, tr.B, self.dir)
        with contextlib.ExitStack() as stack:
            sockets = tuple(stack.enter_context(socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)) for _ in range(2))
            with patch.object(socket, "socketpair", return_value=sockets), self.assertRaises(OSError):
                with channels.barrier(ctx):
                    self.fail("unconnected endpoints admitted to the B barrier")
        self.assertFalse((self.dir/"barrier.json").exists())

    def test_flush_order(self):
        from i2.entry import channels
        from pathlib import Path
        import os
        pipe = channels.FailurePipe(self.dir)
        self.addCleanup(pipe.close)
        raw = encode(["mv.i2.loss.1", s.RUN, "proxy", 11, [1, 2], [0, 1], 2, 2])
        os.write(pipe.w, raw)
        start = self.dir/"guard.failure"
        order = []
        real_open, sync = Path.open, os.fsync
        def open_file(path, *args, **kwargs):
            f = real_open(path, *args, **kwargs)
            if path == start:
                flush = f.flush
                def on_flush():
                    order.append("flush")
                    flush()
                f.flush = on_flush
            return f
        def fsync(fd):
            order.append("fsync")
            sync(fd)
        with patch.object(Path, "open", open_file), patch.object(os, "fsync", fsync):
            pipe.read(lambda *_:None, self.clock)
        self.assertEqual(order[:2], ["flush", "fsync"])

    def test_shared_hold(self):
        from i2.tests.replay.test_validity import Audit, reduce
        audit = Audit()
        audit.check("history", None, "missing_eligibility")
        self.assertEqual(reduce(audit).next_action, "stop")

    def test_frozen_paths(self):
        from i2.entry import freeze, readiness
        doc = dict(reviews=dict(a="b"), commands=["checked"])
        raw = encode(doc)
        pin = digest(raw)
        target = self.dir/readiness.FREEZE
        target.parent.mkdir(exist_ok=True)
        target.write_bytes(raw)
        with patch.object(freeze, "revalidate", return_value=doc) as check:
            self.assertEqual(readiness.frozen_inventory(self.dir, pin), raw)
            check.assert_called_once_with(target, pin)
            check.reset_mock()
            try:
                freeze.same_execution(self.dir, s.INPUTS, pin)
            except (AttributeError, TypeError, KeyError, ValueError):
                self.fail("matching final and candidate execution rejected")
            self.assertEqual([call.args for call in check.call_args_list],
                             [(self.dir/"candidate"/"inventory.json", s.INPUTS), (target, pin)])

    def test_cli_check(self):
        from i2.entry import freeze, readiness
        import shutil
        tmp, root, _ = s.series()
        self.addCleanup(shutil.rmtree, tmp)
        argv = ["readiness_row", "--root", str(root), "--inputs", s.INPUTS,
                "--authorization", "a"*64, "--target", "row-3", "--attempt", "1"]
        with patch.object(readiness.Ladder,"ledger",return_value=NS(inputs=s.INPUTS)), \
                patch.object(authority,"verify") as verify, patch.object(freeze,"candidate") as check, \
                patch.object(runner,"dispatch",side_effect=ValueError("no dispatch")) as dispatch, \
                contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(i2_run.main(argv, bindings=runner.Bindings(None,None)), i2_run.REFUSED)
            verify.assert_called_once()
            check.assert_called_once()
            dispatch.assert_called_once()

    def test_comparison_check(self):
        from i2.entry import series
        grant = NS(slot_id="a"*64, number=1)
        args = NS(action="comparison_step", target=grant.slot_id, attempt=1,
                  authorization="b"*64, inputs=s.INPUTS)
        bound = runner.Bindings(None,None,permission=grant,host=s.host)
        with patch.object(runner,"verified",side_effect=runner.Refused("unverified")), \
                patch.object(series,"Runner") as run, self.assertRaises(runner.Refused):
            runner.dispatch(args, NS(), bound)
        run.assert_not_called()

    def test_early_readiness(self):
        # A missing role with a confirmed pre-release revocation may also
        # account for the launcher's recorded readiness stop.
        self.clock.t = self.d.ready-1
        immutable(self.dir/"v2.arm.2", dict(version="mv.i2.arm.1", role="v2", binding="2/session",
                                             generation=7, at=self.clock(), run=s.RUN))
        self.lock.revoke("v2", "2/session", 7)
        self.clock.t = self.d.ready
        for role in self.lock.roles:
            if role != "v2":
                self.lock.ready(role, dict.fromkeys(tr.keys(self.slot, role), 1), [tr.GRANT]*tr.sessions(self.slot, role))
        self.clock.t += 10
        self.lock.withhold()
        for role in self.lock.roles:
            self.lock.close_generator(role, "setup" if role == "v2" else "withheld", 0)
        tr.Audit.journal(self, "readiness")
        self.log.close(self.d.ready+100, {"children":0})
        tr.Audit.guard(self)
        audit = setup.reconstruct(self.lock, self.series)
        self.assertTrue(audit.facts.retry_evidence)

    def test_unshaped_pipe(self):
        root = self.series/"unshaped"
        root.mkdir()
        with patch.object(supervisor.channels, "FailurePipe") as pipe, \
                patch.object(supervisor, "run", side_effect=supervisor.Stop()) as observe:
            with self.assertRaises(supervisor.Stop):
                live.attempt(root/s.RUN, self.slot, 1, s.RUN, prepare=None, command=s.command,
                             series_root=root, precheck=s.quota, material=lambda:None,
                             ports=(), **s.bound(root))
            self.assertTrue(observe.call_args.kwargs["failure"] is None, "unexpected loss pipe")
            pipe.assert_not_called()
