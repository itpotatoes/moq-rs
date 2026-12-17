"""Create and advance a new diagnostic series exclusively inside Scratch."""
import os
import subprocess
import sys
from unittest.mock import patch

from i1 import pins
from i1.common import now, require
from i1.launch import immutable
from i2 import cursor, offers, plan, schema as c
from i2.entry import (authority, channels, decision, deployment, freeze, readiness,
                      review, runner)
from i2.link import suite
from i2.tests.entry import support
from i2.tests.link import fixtures
from i2.validity import scope

from . import LABEL, virtual
from .workspace import FIRST, INDEX, LAUNCH_LEAD, W1, WINDOW, Scratch, canonical, slot, udp


def recipe(marker):
    repo = pins.REPO
    release = repo/"target/release"
    quinn = repo/"target/quinn-proto-0.11.13"
    require(canonical(quinn).is_dir() and canonical(release).is_dir(), "prepared checkout required")
    tools = {t: subprocess.check_output([t, "-Vv"], cwd=repo, text=True, timeout=30).strip()
             for t in freeze.TOOLCHAIN}
    return dict(commands=[sys.executable+" -B a6_prepare.py",
                          sys.executable+" -B -c 'from i1.quinn_delta import prepare; prepare()'",
                          sys.executable+" -B -m i2.capture.quinn apply",
                          sys.executable+" -B -m i2.capture.quinn check",
                          "cargo build --offline --locked --release -j 8 -p skew-moq-spike "
                          "--features i1 --bin i1_role --bin i2_proxy"],
                features=["i1"], executables={x: release/x for x in freeze.EXECUTABLES},
                preparations={"quinn": quinn}, toolchain=tools,
                git_head=freeze.git(repo, "rev-parse", "HEAD").decode().strip(),
                reviews=dict(sub_lock=pins.PLAN/"I2/readiness/SUB_START_LOCK.md", rehearsal=marker))


def preflight(case):
    require(canonical(W1).is_dir(), "read-only W1 path")
    index = offers.verify(W1, INDEX)
    rows = plan.original.read_table()
    for n in case.rows:
        if not udp(n):
            s = slot(n)
            offers.verify_slot(index, s, rows, *plan.workload(s))
    return index["files"]["order.json"]


class Session:
    """No resume or root argument. Every write requires a fresh scratch allocation."""
    def __init__(self, scratch):
        require(type(scratch) is Scratch, "scratch allocation")
        scratch.check()
        self.scratch = scratch
        self.root = root = scratch.root
        self.case = scratch.case
        order_sha = preflight(self.case)
        options = recipe(scratch.home/"REHEARSAL.json")
        inventory = scratch.home/"candidate"
        inventory.mkdir(mode=0o700)
        self.inputs = freeze.generate(pins.REPO, inventory/"inventory.json", **options)
        binding = dict(label=LABEL, root=str(root), preflight=str(W1), preflight_sha256=INDEX,
                       order_sha256=order_sha, candidate=self.inputs, checkout=str(pins.REPO))
        sha = immutable(scratch.home/"scratch-binding.json", binding)
        self.identity = cursor.Series(str(root), INDEX, self.inputs, sha, order_sha)
        scratch.initialize(self.identity)
        inventory.rename(root/"candidate")
        doc = freeze.candidate(root, self.inputs)
        require(doc["reviews"]["sub_lock"]["sha256"] == deployment.SUB_LOCK, "SUB lock")
        self.proxy = deployment.executable(doc, "i2_proxy")
        require(not self.proxy.samefile(deployment.executable(doc, "i1_role")), "participant alias")
        self.ladder = readiness.Ladder(root, self.identity.stable_id)
        self.ladder.initialize()
        (root/"reviews").mkdir(mode=0o700)
        self.grants = {}
        self.permission = None

    def check(self):
        self.scratch.check()
        require(self.root == self.scratch.root == self.ladder.root and
                self.identity.root == str(self.root) and not authority.vetoes(self.root), "scratch only")

    def issue(self, action, target, purpose):
        self.check()
        issued = now()
        doc = dict(label=LABEL, purpose=purpose, series=self.identity.stable_id, case=self.case.name,
                   action=action, target=target, attempt=1, issued_us=issued, inputs=self.inputs)
        review_sha = immutable(self.root/"reviews"/f"scratch-{action}-{target}.json", doc)
        grant = authority.Authorization(action, self.identity.stable_id, target, 1, self.inputs,
                                        review_sha, "rehearsal", issued, issued+WINDOW)
        return authority.record(self.root, grant)

    def _offline(self, number):
        grant = self.issue("readiness_review", f"row-{number}", "synthetic offline prerequisite")
        self.ladder.review(number, grant, self.inputs,
                           authority.load(self.root, grant).review_sha256, "pass")

    def _media(self, number):
        """The entered/usage/Replayed fixtures and B barrier of support.Builder.assess."""
        target = f"row-{number}"
        grant = self.issue("readiness_row", target, "synthetic media prerequisite")
        run = runner.fresh_run()
        self.ladder.begin(number, 1, grant, self.inputs, run)
        storage = support.usage() if number in readiness.STORAGE_ROWS else None
        self.ladder.settle(number, 1, support.entered(run, storage=storage))
        path = self.ladder.path/target/run
        path.mkdir(parents=True)
        attempt = c.Attempt(slot(number), 1, run, self.inputs)
        if number == 4:
            # Anonymous AF_UNIX pair only. No IP address, bind, process or transport.
            with channels.barrier(plan.Context(attempt.slot, run, 1, path)) as pair:
                log = decision.LauncherLog(path/"launcher", run)
                for role, sock in pair.items():
                    log.put(1, "spawn", "launcher", role=role, barrier_inode=os.fstat(sock.fileno()).st_ino)
                log.close(2, {})
        grant = self.issue("readiness_review", target, "synthetic W5 prerequisite")
        with patch.object(review, "verify", support.synthetic_review):
            self.ladder.assess(number, grant, self.inputs, support.Replayed(attempt), {scope(): "valid"})

    def _suite(self, number):
        """Exercise W6 directly with a virtual clock. Never enter the W8 fork/bind path."""
        target = f"row-{number}"
        grant = self.issue("udp_suite", target, "synthetic UDP prerequisite")
        run = runner.fresh_run()
        profile = slot(number).profile
        pin = deployment.protocol_pin(profile, self.proxy)
        self.ladder.begin(number, 1, grant, self.inputs, run)
        folder = self.root/"udp"
        folder.mkdir(mode=0o700, exist_ok=True)
        clock = support.Clock(now())
        g = suite.Grant(folder, c.Attempt(slot(number), 1, run, self.inputs), pin, grant, None, clock())

        def capture(stage, path, deadline):
            clock.t = virtual.capture(path, g, stage, clock()+100)
            require(clock() < deadline, "virtual wall")

        suite.reserve(g, clock=clock, platform=fixtures.mock_platform)
        suite.conduct(g, capture, lambda: True, clock=clock)
        signed = suite.settle(g, fixtures.guard(g), clock=clock)
        outcome, _ = suite.sealed(g.path, signed)
        require(outcome["status"] == "passed" and outcome["safe"], "virtual suite failed")
        self.ladder.settle(number, 1, dict(status="pass", elapsed_us=clock()-g.start, pending=[], carried=[],
                           evidence_sha256=signed, run=run, banded=False, signed=signed, safe=True,
                           overrun=False, failure=None), g=g)
        grant = self.issue("readiness_review", target, "synthetic UDP handoff")
        self.ladder.handoff(number, grant, self.inputs, protocol=pin)

    def prepare(self):
        self.check()
        for n in self.case.seeded:
            if not slot(n):
                self._offline(n)
            elif udp(n):
                self._suite(n)
            else:
                self._media(n)
        if self.case.number == 14:
            # A byte-identical second inventory. No edits to any reviewed file.
            path = self.root/readiness.FREEZE
            path.parent.mkdir(mode=0o700)
            with path.open("xb") as f:
                f.write((self.root/"candidate/inventory.json").read_bytes())
            grant = self.issue("readiness_review", readiness.ADOPTION, "synthetic adoption")
            self.ladder.adopt(grant, self.inputs)
            require(readiness.adopted(self.root, self.identity.stable_id) == self.inputs, "adoption")
            readiness.storage_check(self.root, self.identity.stable_id)
        else:
            require(self.ladder.ledger().next() == ("start", self.case.rows[0], 1), "wrong prerequisite")
        for action, target in self.case.actions():
            self.grants[action, target] = self.issue(action, target, "real-socket diagnostic only")
        if self.case.number == 14:
            state = cursor.Cursor(self.identity).status()
            sha = self.grants["comparison_step", FIRST.stable_id]
            grant = authority.load(self.root, sha)
            require(state.index == 0 and state.next_slot == FIRST, "first slot only")
            p = cursor.Permission(self.identity.stable_id, state.head, FIRST.stable_id, 1,
                                  runner.fresh_run(), now()+LAUNCH_LEAD, grant.review_sha256, False)
            (self.root/"permissions").mkdir(mode=0o700)
            with (self.root/"permissions"/(p.stable_id+".json")).open("xb") as f:
                f.write(p.dumps())
            self.permission = p
        self.check()
        return self

    def arguments(self, action, target):
        self.check()
        args = [action, "--root", str(self.root), "--authorization", self.grants[action, target],
                "--inputs", self.inputs, "--target", target, "--attempt", "1"]
        if self.permission:
            args.extend(["--permission", self.permission.stable_id])
        return args
