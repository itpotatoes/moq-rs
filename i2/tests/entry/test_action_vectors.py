"""Read-only admission and one-action transitions in private synthetic series."""
from pathlib import Path
import shutil
from subprocess import CompletedProcess
from types import SimpleNamespace as NS
from unittest import TestCase
from unittest.mock import patch

from i1.common import digest, encode
from i1.launch import immutable
from i2 import cursor, schema as c
from i2.entry import authority, deployment, freeze, history, live, readiness, runner, series
from i2.link import suite, verify
from i2.tests.entry import support as s, test_series as ts
from i2.tests.link import fixtures


class Actions(TestCase):
    def setUp(self):
        tmp, self.root, self.series = s.series()
        self.addCleanup(shutil.rmtree, tmp)
        self.builder = s.Builder(self.root, self.series.stable_id)
        self.ladder = self.builder.ladder
        self.clock = s.Clock(50000000)

    def test_udp_output(self):
        att = fixtures.attempt()
        path = self.root/"light"
        path.mkdir()
        pin = fixtures.PIN
        output = dict(header=c.Header.for_attempt(att, "proxy.light").as_dict(), pin=pin,
                      start=100, stop=200, through=200, rows=dict(proxy=2, rx=1, tx=1),
                      sockets=[], process=s.RUN, lost=0, truncated=0, eagain=True)
        def child(argv, **kw):
            immutable(path/"settings", dict(stage="light"))
            return CompletedProcess(argv, 0, encode(output), b"")
        checked = []
        def verify_shards(directory, attempt, stage, sha, hashes, raw, emit):
            checked.append((directory, attempt, stage, sha, hashes["capture"], raw, (path/"capture").exists()))
        real = deployment.retention.check
        with patch.object(deployment.subprocess, "run", child), patch.object(deployment, "now", return_value=90), \
                patch.object(verify, "_stage", verify_shards), patch.object(deployment.retention, "check", wraps=real) as cap:
            try:
                deployment.udp_stage(Path("/inert/i2_proxy"), "light", path, 300, att, pin)
            except (OSError, ValueError, KeyError) as exc:
                self.fail("complete UDP output refused: "+str(exc))
        raw = encode(dict(output, exit=0))
        self.assertEqual(checked, [(path, att, "light", pin, digest(raw), raw, False)])
        self.assertEqual(cap.call_count, 1)
        self.assertEqual(cap.call_args.kwargs["reserve"], (("capture", len(raw)),))
        self.assertTrue((path/"capture").is_file())
        self.assertEqual((path/"capture").read_bytes(), raw)

    def test_udp_start(self):
        spec = readiness.ROWS[4]
        auth = self.builder.grant("udp_suite", "row-5")
        grant = authority.load(self.root, auth)
        args = NS(attempt=1, authorization=auth, inputs=s.INPUTS)
        pin = fixtures.PIN
        att = c.Attempt(spec.slot, 1, s.RUN, s.INPUTS)
        g = suite.Grant(self.root/"udp", att, pin, auth, None, self.clock())
        g.path.mkdir(parents=True)
        path = g.path/"light"
        path.mkdir()
        immutable(g.path/"reserved", dict(binding=g.binding()))
        immutable(g.path/"light.intent", dict(event=g.event("light", "started")))
        state = NS(open=(5, 1), begin_of=lambda *_:dict(run=s.RUN, authorization=auth))
        binary = self.root/"i2_proxy"
        with patch.object(self.ladder, "ledger", return_value=state), \
                patch.object(deployment, "now", self.clock), patch.object(deployment, "executable", return_value=binary), \
                patch.object(deployment, "protocol_pin", return_value=pin), patch.object(deployment, "udp_stage") as start:
            capture = deployment.stage_callback({}, args, grant, self.ladder, spec, pin)
            try:
                capture("light", path, g.work_deadline)
            except (ValueError, OSError, KeyError) as exc:
                self.fail("permitted UDP stage was refused: "+str(exc))
            self.clock.t = grant.not_after_us+1
            with self.assertRaises(ValueError):
                capture("light", path, g.work_deadline)
        self.assertEqual(start.call_count, 1)
        self.assertEqual(start.call_args.args, (binary, "light", path, g.work_deadline, att, pin))

    def test_comparison(self):
        state = cursor.Cursor(self.series).status()
        target = state.next_slot.stable_id
        auth = self.builder.grant("comparison_step", target)
        grant = authority.load(self.root, auth)
        p = cursor.Permission(self.series.stable_id, state.head, target, 1, s.RUN,
                              self.clock()+live.MARGIN_US, grant.review_sha256, False)
        args = NS(action="comparison_step", target=target, attempt=1, authorization=auth,
                  inputs=s.INPUTS, permission=p.stable_id)
        folder = self.root/"permissions"
        folder.mkdir()
        (folder/(p.stable_id+".json")).write_bytes(p.dumps())
        with patch.object(deployment, "now", self.clock), patch.object(series.Runner, "step", return_value=state) as step:
            try:
                permission, slot = deployment.permission(args, self.series, grant, NS(runs=set()))
                bindings = runner.Bindings(None, None, permission=permission, host=s.host)
                result = runner.dispatch(args, self.series, bindings)
            except (OSError, ValueError, KeyError) as exc:
                self.fail("permitted comparison refused: "+str(exc))
            self.assertEqual((permission, slot), (p, state.next_slot))
            self.assertEqual(result["next"], ("await_permission", 0, 1))
            self.assertEqual(step.call_count, 1)
            self.assertTrue(step.call_args.args[:3] == (p, auth, s.INPUTS), "permission or inputs changed")
        self.assertEqual(cursor.Cursor(self.series).status().head, state.head)

    def test_series_transaction(self):
        action = series.Runner(self.series)
        self.n = 0
        permission, auth = ts.Series.permission(self, action)
        self.inputs = s.INPUTS
        with patch.object(readiness, "adopted", return_value=s.INPUTS), patch.object(readiness, "storage_check") as gate, \
                patch.object(readiness.Ladder, "ledger", return_value=NS(runs=set())), \
                patch.object(readiness.Ladder, "records", return_value=[]):
            try:
                state = ts.Series.step(self, action, permission, auth)
                history.comparison(self.root, self.series.stable_id, state, self.inputs, None)
            except (OSError, KeyError, ValueError) as exc:
                self.fail("authorized first comparison rejected: "+str(exc))
        self.assertEqual(gate.call_count, 2)
        self.assertEqual(state.index, 1)
        self.assertEqual(state.results[-1].actual_media_us, 14000000)
        self.assertEqual(state.results[-1].disposition.entry, "yes")
        self.assertTrue((self.root/"authority"/"consumed"/auth).exists())

    def test_bootstrap(self):
        self.enterContext(patch.object(freeze, "candidate", return_value={}))
        try:
            self.ladder.initialize()
            self.builder.offline(1, 2)
            run = self.builder.start(3)
            row = self.ladder.ledger().begin_of(3, 1)
            sha = row["authorization"]
            authority.bootstrap(self.root, 1, run, s.LIFE, sha, self.builder.clock)
            spent, boots = history.receipts(self.root, self.series.stable_id)
            state = self.ladder.ledger()
        except (ValueError, KeyError, OSError) as exc:
            self.fail("authorized bootstrap rejected: "+str(exc))
        self.assertEqual(boots, {sha:run})
        self.assertEqual(spent[sha].target, "row-3")
        self.assertEqual(state.open, (3, 1))

    def test_inventory(self):
        from i1 import pins
        binary = Path(s.command("relay")[0]).resolve()
        lock = pins.PLAN/"I2/readiness/SUB_START_LOCK.md"
        candidate = self.root/"candidate"
        candidate.mkdir()
        inventory = dict(version=freeze.VERSION, root=str(self.root), git=dict(commit="a"*40), commands=[],
                         features=["i1"], toolchain={}, preparations={},
                         executables={"role":dict(path=str(binary))},
                         reviews={"sub_lock":dict(path=str(lock), sha256=freeze._file(lock))})
        immutable(candidate/"inventory.json", inventory)
        pin = digest(encode(inventory))
        (self.root/"freeze").mkdir()
        immutable(self.root/"freeze"/"inventory.json", inventory)
        with patch.object(freeze, "verify") as verify_files:
            try:
                freeze.same_execution(self.root, pin, pin)
            except (ValueError, KeyError, OSError) as exc:
                self.fail("identical reviewed execution refused: "+str(exc))
        self.assertEqual(verify_files.call_count, 2)

    def test_storage(self):
        from i2.entry import ledger
        spec = readiness.ROWS[8]
        directory = self.root/s.RUN
        directory.mkdir()
        roles = readiness.media_roles(spec.slot)
        for role in roles:
            doc = live.reserved_doc(role, s.RUN, s.shares(spec.slot)["native"][role])
            immutable(directory/(role+".reserved"), doc)
        sample = {"held":4096}
        immutable(directory/"w4.settled", dict(attempt=dict(run=s.RUN, slot=spec.slot.stable_id),
                                              roles=dict.fromkeys(roles, sample)))
        with patch.object(ledger, "native_inventory", return_value=sample), patch.object(live, "admit", s.shares):
            usage, error = runner.storage_usage(spec, directory, "yes")
            self.assertFalse(error)
            self.assertEqual(usage["roles"]["v0"]["native_B"], 4096)
            with patch.object(ledger, "native_inventory", return_value={"held":8192}):
                self.assertTrue(runner.storage_usage(spec, directory, "yes")[1])

    def test_begin_refusal(self):
        args = NS(attempt=1, authorization="a"*64, inputs=s.INPUTS)
        with patch.object(self.ladder, "begin", side_effect=OSError("storage")), self.assertRaises((runner.Refused, OSError)) as raised:
            runner._begin(self.ladder, self.root, readiness.ROWS[2], args, s.RUN, self.clock)
        self.assertIsInstance(raised.exception, runner.Refused)
        self.assertFalse((self.root/"authority"/"consumed"/args.authorization).exists())

    def test_unread_usage(self):
        self.ladder.initialize()
        args = NS(target="row-9", action="readiness_row", attempt=1, authorization="a"*64, inputs=s.INPUTS)
        binding = runner.Bindings(s.command, s.synthetic(), ports=())
        audit = NS(facts=ts.ENTERED, ends={}, spawned={})
        attempt = NS(), NS(t0=100, duration=1000), audit, ts.GUARD
        with patch.object(runner, "verified"), patch.object(runner, "admitted", return_value=(None,)*4), \
                patch.object(runner, "_begin"), patch.object(readiness.Ladder, "handoff_document", return_value=b""), \
                patch.object(live, "attempt", return_value=attempt), patch.object(runner, "classify", return_value=("pending", [])), \
                patch.object(runner.records, "write", return_value=NS(seal_sha256=s.EVIDENCE)), \
                patch.object(readiness.Ladder, "settle") as settle:
            runner.media(args, self.series, binding)
        self.assertEqual(settle.call_args.args[2]["status"], "hold")

    def test_storage_decision(self):
        self.enterContext(patch.object(freeze, "candidate", return_value={}))
        self.ladder.initialize()
        self.builder.offline(1, 2)
        state = readiness.Ledger()
        state.inputs = s.INPUTS
        for row in readiness.STORAGE_ROWS:
            state.results[row] = [dict(entry="yes", storage=s.usage(3, 4), status="pending", at=1,
                                       run=s.RUN, start=1, evidence_sha256=s.EVIDENCE)]
        sha = self.builder.grant("readiness_review", readiness.STORAGE)
        with patch.object(self.ladder, "ledger", return_value=state), patch.object(self.ladder, "_append") as append, \
                patch.object(state, "state", return_value={}):
            try:
                self.ladder.storage_decision(sha, s.INPUTS, "c"*64, self.builder.clock)
            except (ValueError, KeyError, OSError) as exc:
                self.fail("eligible decision rejected: "+str(exc))
        self.assertTrue((self.root/"authority"/"consumed"/sha).exists())
        self.assertEqual(append.call_args.args[0]["review"], authority.load(self.root, sha).review_sha256)

    def test_handoff(self):
        self.ladder.initialize()
        profile = readiness.ROWS[4].slot.profile
        path = self.ladder.path/f"handoff-{profile}.json"
        state = NS(handoffs={5:dict(profile=str(profile), document=digest(b"approved"))})
        with patch.object(self.ladder, "ledger", return_value=state):
            path.write_bytes(b"approved")
            try:
                self.assertEqual(self.ladder.handoff_document(profile), b"approved")
            except ValueError:
                self.fail("reviewed handoff refused")
            path.write_bytes(b"substituted")
            with self.assertRaises(ValueError):
                self.ladder.handoff_document(profile)
