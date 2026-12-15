"""Ladder runner: one authorized readiness action per call, from i2_run.py.

`dispatch` runs exactly one readiness row start or one UDP suite against an
existing series root and ladder, after i2_run.py verified the recorded,
action-specific authorization. It never records an authorization, initializes
a series root or ladder, or retries. Production bindings come only from the
reviewed final freeze inventory whose digest is the authorization's inputs;
that inventory is not part of this build, so a real root refuses before any
authorization is spent. Tests pass inert bindings as a function argument.
"""
from dataclasses import dataclass
import os
from pathlib import Path

from i1.common import RUN, digest, encode, now, require
from i1 import guard as inherited
from i2 import plan
from . import live, readiness, records

FREEZE = Path("freeze")/"inventory.json"


@dataclass(frozen=True)
class Bindings:
    command: object               # role -> argv prefix of the frozen executable
    prepare: object               # (ctx, number) -> plan.Prepared from the frozen inputs
    precheck: object              # () -> W4 quota readback at release
    material: object = None       # relay TLS material; None = A6 ephemeral TLS
    capture: object = None        # W6 stage capture; None refuses a UDP suite
    protocol: str | None = None   # reviewed W6 protocol digest
    ports: tuple = inherited.PORTS
    gauge: object = None


def frozen(root, inputs_sha256):
    """Production bindings from the final freeze inventory only (out of scope here)."""
    path = Path(root)/FREEZE
    require(path.is_file() and not path.is_symlink(), "final freeze inventory absent")
    require(digest(path.read_bytes()) == inputs_sha256, "freeze inventory does not match the inputs")
    raise ValueError("binding executables from the final freeze inventory is pending (freeze out of scope)")


def fresh_run():
    run = os.urandom(8).hex()
    require(RUN.fullmatch(run), "run identity")
    return run


def row_of(target):
    require(type(target) is str and target.startswith("row-"), "readiness target")
    row = int(target[4:])
    require(1 <= row <= len(readiness.ROWS) and target == f"row-{row}", "readiness target")
    return readiness.ROWS[row-1]


def classify(spec, number, audit, end):
    """Ledger status for one media start. Only W5's replay and the review can
    pass a row; an intact entered start is pending that evidence."""
    f = audit.facts
    if f.entry == "no":
        if f.retry_evidence and spec.starts == 3:
            return ("retry" if number < 3 else "exhausted"), []
        return "hold", []
    if f.entry == "yes" and end and end["clean"] and f.reaped and not f.veto and not f.possible_release:
        return "pending", ["w5_replay", "review"]
    return "hold", []


def media(args, series, bindings, clock=now):
    spec = row_of(args.target)
    require(spec.kind == "media" and args.action == "readiness_row", "media row")
    root = Path(series.root)
    ladder = readiness.Ladder(root, series.stable_id)
    handoff = (ladder.handoff_document(spec.slot.profile) if "proxy" in plan.topology(spec.slot) else None)
    run = fresh_run()
    ladder.begin(spec.number, args.attempt, args.authorization, args.inputs, run)
    parent = ladder.path/f"row-{spec.number}"
    parent.mkdir(mode=0o700, exist_ok=True)
    began = clock()
    try:
        att, d, audit, end = live.attempt(parent/run, spec.slot, args.attempt, run, prepare=bindings.prepare,
                                          command=bindings.command, series_root=root, precheck=bindings.precheck,
                                          material=bindings.material, ports=bindings.ports, clock=clock,
                                          gauge=bindings.gauge, handoff=handoff)
        journal = records.write(att, parent/run, root, authorization=args.authorization)
    except Exception as exc:
        # The authorization is spent; an unexplained failure holds the ladder.
        error = f"{type(exc).__name__}: {exc}"[:256]
        return ladder.settle(spec.number, args.attempt, dict(
            status="hold", entry="unknown", elapsed_us=clock()-began, pending=[], carried=[],
            evidence_sha256=digest(encode(dict(run=run, error=error))), run=run, failure=error))
    status, pending = classify(spec, args.attempt, audit, end)
    return ladder.settle(spec.number, args.attempt, dict(
        status=status, entry=audit.facts.entry, elapsed_us=clock()-began, pending=pending, carried=[],
        evidence_sha256=journal.seal_sha256, run=run))


def udp(args, series, bindings, clock=now):
    spec = row_of(args.target)
    require(spec.kind == "udp" and args.action == "udp_suite", "suite row")
    require(callable(bindings.capture) and bindings.protocol, "UDP capture not bound")
    root = Path(series.root)
    ladder = readiness.Ladder(root, series.stable_id)
    from .authority import vetoes
    return ladder.suite(spec.number, args.attempt, args.authorization, args.inputs, fresh_run(),
                        protocol=bindings.protocol, capture=bindings.capture,
                        safe=lambda: not vetoes(root), clock=clock)


def dispatch(args, series, bindings):
    """Exactly one action. Everything that can refuse does so before begin()."""
    require(type(bindings) is Bindings, "bindings")
    if args.action == "readiness_row":
        return media(args, series, bindings)
    if args.action == "udp_suite":
        return udp(args, series, bindings)
    raise ValueError("not a ladder action: "+args.action)
