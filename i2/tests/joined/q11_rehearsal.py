"""Disposable RECORD 11 series. Only the socket-denied joined libtests run here.

The inert participants create real W8 journals and no native media receipts.
Keep the normalized W4 fixture confined to this test module.
"""
from contextlib import contextmanager
from dataclasses import replace
import os
from pathlib import Path
import sys
import tempfile
import traceback
from types import SimpleNamespace as NS
from unittest.mock import patch

from i1.common import decode, digest, encode, now, require
from i1.pins import PLAN, REPO
from i2 import cursor, integration, order, pins, plan, schema as c
from i2.capture.integrate import Native
from i2.entry import authority, deployment, freeze, ledger, q11, readiness, records, review, runner, witnesses
from i2.entry.q11_operator import Job, chain
from i2.entry.supervisor import controller_token
from i2.replay import Inputs
from i2.replay.evidence import path
from i2.tests.entry.q11_media import media
from .__main__ import TESTS, binaries
from .replay import normalize

COMMANDS = ["joined", "q11-synthetic"]


def setup(folder):
    # No input series, grants, executable names or application commands are accepted.
    tests = binaries()
    directory = Path(tempfile.mkdtemp(prefix="q11-tests-", dir=REPO/"target"))
    executables = {name: directory/name for name in tests}
    for name, target in executables.items():
        os.link(tests[name], target)
    root = folder/"series"
    build = digest(encode({k: freeze._file(v) for k, v in executables.items()}))
    identity = cursor.Series(str(root), digest(encode(pins.inputs())), build,
                             digest(encode(["synthetic", str(root)])), digest(encode(order.document())))
    cursor.Cursor(identity).initialize()
    ladder = readiness.Ladder(root, identity.stable_id)
    ladder.initialize()
    (root/"candidate").mkdir()
    inputs = freeze.generate(REPO, root/"candidate/inventory.json", commands=COMMANDS, features=["i1"],
        executables=executables, preparations={"quinn": REPO/"target/quinn-proto-0.11.13"},
        reviews={"sub_lock": PLAN/"I2/readiness/SUB_START_LOCK.md"},
        toolchain={"cargo": "offline-fixture", "rustc": "offline-fixture"},
        git_head=freeze.git(REPO, "rev-parse", "HEAD").decode().strip())

    def grant(action, n):
        start = now()
        token = digest(encode(["synthetic", identity.stable_id, action, n]))
        return authority.record(root, authority.Authorization(action, identity.stable_id, f"row-{n}", 1,
            inputs, token, "offline_fixture", start, start+300_000_000))

    for n in (1, 2):
        ladder.review(n, grant("readiness_review", n), inputs, digest(encode(["synthetic", n])), "pass")
    job = Job(root, inputs, grant("readiness_row", 3), grant("readiness_review", 3), grant("readiness_row", 4))
    return job, identity, ladder, executables["i1_role"]


def augment(folder, ladder, identity, case):
    """Join the actual A generations to the deterministic normalized fixture."""
    run = ladder.ledger().begin_of(3, 1)["run"]
    directory = ladder.path/"row-3"/run
    ctx = plan.Context(q11.A, run, review.load(directory/"guard.end")["B"], directory)
    att = plan.prepare(ctx, 1, identity.preflight_sha256, identity.build_sha256, COMMANDS).attempt
    generations = []
    for role in sorted(q11.ROLES):
        src = Native.load(directory/role, att, role, ledger.native_inventory(directory, role)["seal"])
        evidence = NS(attempt=att, d=NS(join=ctx.timeline.drain_us+2_000_000))
        generations.extend(normalize(evidence, role, src).rows)
    require(len(generations) == 270, "joined A generations")
    phase, truth = plan.workload(q11.A)
    catalogue = review.load(directory/"archive/opportunities.json")["catalogue"]
    scheduled = integration.schedule(att, ctx.timeline, plan.original.read_table(), phase)
    inp = Inputs(att, ctx.timeline, (), review.frames(att, catalogue), dict(enumerate(truth["masks"])))
    journals, cert = media(inp, scheduled, generations, missing=case == "missing")
    folder.mkdir()
    hashes = {}
    for role, journal in journals.items():
        if case == "gap" and role == "v2":
            (folder/"v2.rows").write_bytes(b"".join(e.journal_row() for e in journal.rows))
        else:
            records.persist(folder, role, journal)
        hashes[role] = journal.seal_sha256
    (folder/"pins").write_bytes(encode([hashes, {k: [r.as_dict() for r in refs] for k, refs in cert.items()}]))
    for base in (directory, folder):
        for p in base.rglob("*"):
            if p.is_file() and p.suffix != ".pem":
                with p.open("rb") as f:
                    os.posix_fadvise(f.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)


@contextmanager
def normalized(folder):
    class Capture:
        def __init__(self, attempt, timeline, sources):
            self.attempt, self.time, self.sources = attempt, timeline, sources
            self.losses, self.incomplete, self.issues = [], None, []
            self.links = {(role, x["connection"]): 1 for role, src in sources.items()
                          for _, _, k, x in src.rows if k == "i2_arm"}
            self.meters = {k: (NS(disposal=1, rows=[], readings=[]), {}, dict(missing=[]), dict(status="settled"))
                           for k in self.links}
            self.native_ref = {}

        def receiver_fence(self, *_):
            return NS(children_ok=True, clock_verified=True)

        def journals(self):
            hashes, cert = decode((folder/"pins").read_bytes())
            self.cert.update({k: {c.Ref(**a) for a in refs} for k, refs in cert.items()})
            journals = {r: records.read(self.attempt, folder, hashes[r], role=r) for r in sorted(hashes)}
            self.native_ref = {c.Ref(r, e.seq): c.Ref(r, e.seq) for r, j in journals.items() for e in j.rows}
            return journals

    def derive(cap, inp, scheduled, pin, phase, *, endpoints, extra, **kw):
        result, table = integration.analyze(cap, inp, scheduled, pin, phase, extra=extra)
        return result, table, {k: NS(errors=[]) for k in endpoints[1]}

    def endpoints(cap, scheduled):
        return {}, {path(e.record.schedule.key): 1 for e in scheduled.rows if e.record.schedule.key.media != "picture"}

    with (patch.object(witnesses, "RetainedCapture", Capture),
          patch.object(witnesses, "sockets", lambda ctx, cap: ({}, cap.links, {})),
          patch.object(witnesses, "meters", lambda cap, *args: cap.meters),
          patch.object(witnesses, "endpoints", endpoints),
          patch.object(witnesses, "host", return_value=None),
          patch.object(integration, "derive", derive)):
        yield


def run(folder, case):
    job, identity, ladder, binary = setup(folder)
    normalized_dir = folder/"normalized"
    stats = dict(case=case, cpus=len(os.sched_getaffinity(0)), load_before=os.getloadavg(), phases=[])
    expired = False

    def action(job, name, row, sha):
        stats["phases"].append([name, row, now(), os.getloadavg()])
        args = NS(root=str(job.root), inputs=job.inputs, target=f"row-{row}", action=name,
                  authorization=sha, attempt=1, permission=None)
        bound = deployment.bind(args, identity)
        if name == "readiness_review":
            with normalized(normalized_dir):
                runner.review(args, identity, bound)
            return 0
        # Fork the same inert participant protocol as driver.run. Never run
        # deployment's production command, TLS helper or fixed-port probes.
        generation = int(sha[:14], 16)+1
        prefix = [str(binary), "--ignored", "--exact", TESTS["i1_role"], "--",
                  "a" if row == 3 else "b", str(generation)]
        inert = replace(bound, command=lambda role: prefix, ports=(), material=lambda: os.memfd_create("joined-empty"))
        controller = controller_token()
        pid = os.fork()
        if not pid:
            os.environ["I2_CONTROLLER"] = controller
            try:
                runner.media(args, identity, inert)
            except BaseException:
                traceback.print_exc()
                os._exit(1)
            os._exit(0)
        rc = os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1])
        if rc == 0 and row == 3 and ladder.ledger().next() == ("review", 3):
            start = now()
            augment(normalized_dir, ladder, identity, case)
            stats["fixture_us"] = now()-start
        return rc

    def checker(root, directory, journal):
        nonlocal expired
        if case == "checker":
            (directory/"w8.review.gap").touch(exist_ok=False)
        with normalized(normalized_dir):
            packet = q11.check(root, directory, journal)
        if case == "veto":
            authority.veto(root, "synthetic after A checker", "offline_fixture")
        if case == "timeout":
            expired = True
        return packet

    verify = authority.verify

    def window(root, sha, **scope):
        if expired and sha == job.b_start:
            # Exercise the real grant check one microsecond past this fixture's window.
            scope["clock"] = lambda: authority.load(root, sha).not_after_us+1
        return verify(root, sha, **scope)

    with patch.object(authority, "verify", window):
        result = chain(job, action, checker)
    state = ladder.ledger()
    stats.update(load_after=os.getloadavg(), connections=state.counts()["connections"],
                 next=state.next(bool(authority.vetoes(job.root))), veto=bool(authority.vetoes(job.root)),
                 b_spent=(job.root/"authority/consumed"/job.b_start).exists())
    result["synthetic"] = stats
    (folder/"result.json").open("xb").write(encode(result))
    print(encode(result).decode(), end="")
    return int(result["status"] != "B_SETTLED")


if __name__ == "__main__":
    raise SystemExit(run(Path(sys.argv[1]), sys.argv[2]))
