"""One authorized readiness or comparison action per call from i2_run.py.

`dispatch` runs exactly one readiness row start, one UDP suite or one review
against an existing series root and ladder, after i2_run.py verified the
recorded, action-specific authorization. It never records an authorization,
initializes a series root or ladder, or retries. Readiness uses the reviewed candidate. Comparison requires an adopted
matching freeze and one explicit W1 permission.

Everything that can refuse a start does so before its authorization is spent:
the W4 storage ledger of the start and its remaining-series quota, the native
budget admission and the W4 native reservations (PY F14). Such a refusal is
recorded in the ladder as a pre-spend refusal and raises `Refused`.
"""
from dataclasses import asdict, dataclass
import os
from pathlib import Path

from i1.common import RUN, digest, encode, now, require
from i1 import guard as inherited
from i2 import plan
from i2.capture.storage import Storage
from . import live, progression, readiness, records, series as comparison

FREEZE = readiness.FREEZE


class Refused(ValueError):
    """A start refused before its authorization was spent."""


@dataclass(frozen=True)
class Bindings:
    command: object               # role -> argv prefix of the frozen executable
    prepare: object               # (ctx, number) -> plan.Prepared from the frozen inputs
    storage: object = Storage     # (caps, *, suite, common_used) -> the start's W4 ledger
    host: object = None           # () -> (free, available, rss); None = this host
    material: object = None       # relay TLS material; None = A6 ephemeral TLS
    capture: object = None        # W6 stage capture; None refuses a UDP suite
    protocol: str | None = None   # reviewed W6 protocol digest
    ports: tuple = inherited.PORTS
    gauge: object = None
    replay: object = None         # (directory, slot, number, run, seal) -> (W5 replay, endpoints)
    barrier_sha256: str | None = None   # reviewed B-capable i1_role executable
    platform: object = None       # W6 unbound platform preflight
    permission: object = None     # separately recorded comparison Permission


def frozen(root, inputs_sha256, *, args=None, series=None):
    """A digest alone supports inventory checking only, never an action."""
    from .deployment import bind
    if args is None:
        readiness.frozen_inventory(root, inputs_sha256)
        raise Refused("action-specific permission required")
    require(series.root == str(root) == args.root and args.inputs == inputs_sha256, "action binding")
    return bind(args, series)


def fresh_run():
    run = os.urandom(8).hex()
    require(RUN.fullmatch(run), "run identity")
    return run


def row_of(target):
    require(type(target) is str and target.startswith("row-"), "readiness target")
    row = int(target[4:]) if target[4:].isdigit() else 0
    require(1 <= row <= len(readiness.ROWS) and target == f"row-{row}", "readiness target")
    return readiness.ROWS[row-1]


def verified(args, series):
    """Re-verify the action's authorization read-only before anything can be
    recorded, also for a direct `dispatch` caller: an unverified authorization
    refuses with no ledger record."""
    from .authority import verify
    try:
        root = Path(series.root)
        grant = verify(root, args.authorization, action=args.action, target=args.target,
                       attempt=args.attempt, series_id=series.stable_id, inputs_sha256=args.inputs)
        if args.action != "comparison_step":
            from .freeze import candidate
            ladder = readiness.Ladder(root, series.stable_id)
            require(ladder.ledger().inputs == args.inputs, "retry inputs")
            require(all(r.get("review") != grant.review_sha256 for r in ladder.records()), "review reused")
            candidate(root, args.inputs)
    except (ValueError, OSError, KeyError, TypeError) as exc:
        raise Refused(f"{type(exc).__name__}: {exc}"[:256]) from exc


def guard_ok(end):
    """The guard's own end record proves a safe, reaped, clean stop (LD F6)."""
    return (type(end) is dict and end.get("clean") is True and end.get("sampler") is True
            and end.get("stop") is None and end.get("reaped") == [] and end.get("reason") == "exit"
            and end.get("fault") is None)


def classify(spec, number, audit, end):
    """Ledger status for one media start. Only W5's replay and the review can
    pass a row; an intact entered start is pending that evidence. Any blocking
    audit finding (PY F8) or an unsafe guard end (LD F6) holds, also when the
    start was withheld."""
    f = audit.facts
    if audit.hold or not guard_ok(end):
        return "hold", []
    if f.entry == "no":
        if f.retry_evidence and spec.starts == 3:
            return ("retry" if number < 3 else "exhausted"), []
        return "hold", []
    if f.entry == "yes" and f.reaped and not f.veto and not f.possible_release:
        return "pending", list(readiness.REVIEW_ITEMS)
    return "hold", []


def remaining(ladder, spec, start):
    """Q13 remaining series including this start (LD F10): the unstarted
    lifecycle rows, the unused suite tries of rows not yet passed, the unused
    setup tries of pressure and the four concurrent rows not yet decided, and
    every comparison slot with its three starts."""
    from i2 import order
    from i2.capture.storage import Remaining
    led = ladder.ledger()
    starts = led.counts()["starts"]
    require(start == len(starts.get(spec.number, ()))+1, "start order")
    lifecycle = sum(1 for n in (3, 4) if not led.begins.get(n))
    suites, buckets = 0, [len(order.comparison()), 0, 0]
    for row in readiness.ROWS:
        used = len(starts.get(row.number, ()))
        results = led.results.get(row.number, [])
        last = results[-1]["status"] if results else None
        if row.kind == "udp" and last in (None, "fail"):
            suites += row.starts-used
        elif row.kind == "media" and row.starts == 3 and last in (None, "retry") and row.starts > used:
            buckets[used] += 1
    return Remaining(tuple(buckets), lifecycle, suites)


def _host(bindings, root):
    return bindings.host if bindings.host is not None else (lambda: comparison.host(root))


def admitted(ladder, spec, start, bindings, root, run, clock, *, suite=False):
    """Every pre-spend check of a start; a refusal is recorded and raises Refused."""
    host = _host(bindings, root)
    try:
        rest = remaining(ladder, spec, start)
        storage = bindings.storage(comparison.CAPS, suite=suite, common_used=comparison.common_used(root))
        storage.quota(rest, *host())
        reservations = None
        if not suite:
            reservations = live.reserve(storage, spec.slot, run, live.admit(spec.slot))
    except (ValueError, OSError) as exc:
        reason = f"{type(exc).__name__}: {exc}"[:256]
        try:
            ladder.refused(spec.number, start, reason, clock)
        except ValueError:
            pass            # not the permitted start: nothing to record, nothing spent
        raise Refused("pre-spend refusal: "+reason) from exc
    return storage, rest, host, reservations


def storage_usage(spec, directory, entry):
    """(record, unread) for RECORD 6 decision 3: rows 9-12 record each media
    role's actual native bytes against its media share. An entered start whose
    record cannot be read holds."""
    if spec.number not in readiness.STORAGE_ROWS:
        return None, False
    try:
        from i1.launch import load
        from .ledger import native_inventory
        usage = readiness.native_usage(directory)
        if entry == "yes":
            settled = load(directory/"w4.settled")
            require(settled["attempt"]["run"] == directory.name
                    and settled["attempt"]["slot"] == spec.slot.stable_id, "settled attempt")
            for role in usage["roles"]:
                require(native_inventory(directory, role) == settled["roles"][role]
                        and load(directory/(role+".reserved")) == live.reserved_doc(
                            role, directory.name, live.admit(spec.slot)["native"][role]), "settled share")
        require(sorted(usage["roles"]) == readiness.media_roles(spec.slot), "native usage")
        return usage, False
    except (OSError, ValueError, KeyError, TypeError):
        return None, entry == "yes"


def _begin(ladder, root, spec, args, run, clock):
    try:
        ladder.begin(spec.number, args.attempt, args.authorization, args.inputs, run, clock)
    except Exception as exc:
        if not (root/"authority"/"consumed"/args.authorization).exists():
            raise Refused(f"{type(exc).__name__}: {exc}"[:256]) from exc
        raise


def media(args, series, bindings, clock=now):
    spec = row_of(args.target)
    require(spec.kind == "media" and args.action == "readiness_row", "media row")
    verified(args, series)
    # Unusable participant bindings never reach a reservation, a spend or a port.
    if not (callable(bindings.command) and callable(bindings.prepare)):
        raise Refused("participant bindings")
    root = Path(series.root)
    ladder = readiness.Ladder(root, series.stable_id)
    if spec.number in (3, 4):
        from .freeze import _file, candidate
        try:
            binary = candidate(root, args.inputs)["executables"]["i1_role"]
            require(bindings.barrier_sha256 == binary["sha256"] and all(
                    Path(bindings.command(role)[0]).resolve() == Path(binary["path"]) and
                    _file(Path(bindings.command(role)[0]).resolve()) == bindings.barrier_sha256
                    for role in ("relay", "shared")), "unverified B capability")
        except (OSError, ValueError, IndexError, TypeError) as exc:
            raise Refused("lifecycle B capability") from exc
    handoff = (ladder.handoff_document(spec.slot.profile) if "proxy" in plan.topology(spec.slot) else None)
    run = fresh_run()
    storage, rest, host, reservations = admitted(ladder, spec, args.attempt, bindings, root, run, clock)
    _begin(ladder, root, spec, args, run, clock)
    parent = ladder.path/f"row-{spec.number}"
    parent.mkdir(mode=0o700, exist_ok=True)
    began = clock()
    try:
        att, d, audit, end = live.attempt(parent/run, spec.slot, args.attempt, run, prepare=bindings.prepare,
                                          command=bindings.command, series_root=root,
                                          precheck=comparison.release_check(storage, rest, host),
                                          material=bindings.material, ports=bindings.ports, clock=clock,
                                          gauge=bindings.gauge, handoff=handoff, storage=storage,
                                          authorization=args.authorization, reservations=reservations)
    except Exception as exc:
        # The authorization is spent; an unexplained failure holds the ladder.
        error = f"{type(exc).__name__}: {exc}"[:256]
        return ladder.settle(spec.number, args.attempt, dict(
            status="hold", entry="unknown", elapsed_us=clock()-began, pending=[], carried=[],
            evidence_sha256=digest(encode(dict(run=run, error=error))), run=run, failure=error,
            facts=None, media_us=None, export=None), clock)
    status, pending = classify(spec, args.attempt, audit, end)
    elapsed = progression.media_us(audit.facts.entry, audit.ends, d.t0, d.duration, list(audit.spawned))
    usage, unread = storage_usage(spec, parent/run, audit.facts.entry)
    if unread:
        status, pending = "hold", []
    if usage is not None:
        usage["setup"] = readiness.setup_usage(reservations, end)
    try:
        journal = records.write(att, parent/run, root, authorization=args.authorization, facts=audit.facts)
        evidence, export = journal.seal_sha256, None
    except records.ExportGap as gap:
        # LD F16: the independently proved entry stays recorded beside the
        # export gap; a start without its derivative evidence holds.
        require(gap.entry == audit.facts.entry, "export gap entry")
        status, pending = "hold", []
        export = gap.cause[:256] or "export"
        evidence = digest(encode(dict(run=run, export=export)))
    return ladder.settle(spec.number, args.attempt, dict(
        status=status, entry=audit.facts.entry, elapsed_us=clock()-began, pending=pending, carried=[],
        evidence_sha256=evidence, run=run, failure=None, facts=asdict(audit.facts), media_us=elapsed,
        export=export, storage=usage), clock)


def udp(args, series, bindings, clock=now):
    spec = row_of(args.target)
    require(spec.kind == "udp" and args.action == "udp_suite", "suite row")
    verified(args, series)
    require(callable(bindings.capture) and bindings.protocol, "UDP capture not bound")
    root = Path(series.root)
    ladder = readiness.Ladder(root, series.stable_id)
    run = fresh_run()
    storage, rest, host, _ = admitted(ladder, spec, args.attempt, bindings, root, run, clock, suite=True)
    path = root/"udp"/spec.slot.profile/str(args.attempt)
    from .authority import vetoes

    def safe():
        """No veto, the suite try inside its Q13 cap and fresh host capacity (LD F10)."""
        if vetoes(root):
            return False
        if path.exists() and comparison.size(path) > comparison.CAPS.suite:
            return False
        try:
            storage.quota(rest, *host())
        except (ValueError, OSError):
            return False
        return True
    extra = {} if bindings.platform is None else dict(platform=bindings.platform)
    before = (root/"authority"/"consumed"/args.authorization).exists()
    try:
        return ladder.suite(spec.number, args.attempt, args.authorization, args.inputs, run,
                            protocol=bindings.protocol, capture=bindings.capture, safe=safe,
                            ports=tuple(p for p in bindings.ports if p in readiness.UDP_PORTS), clock=clock,
                            **extra)
    except Exception as exc:
        if not before and not (root/"authority"/"consumed"/args.authorization).exists():
            raise Refused(f"{type(exc).__name__}: {exc}"[:256]) from exc
        raise


def review(args, series, bindings, clock=now):
    """One review action: a media row's W5 replay and independent review, or a
    passed suite's journaled handoff. Offline rows are recorded with their
    reviewed evidence through `Ladder.review`, not dispatched here."""
    spec = row_of(args.target)
    require(args.action == "readiness_review", "review action")
    verified(args, series)
    root = Path(series.root)
    ladder = readiness.Ladder(root, series.stable_id)
    led = ladder.ledger()
    try:
        if spec.kind == "media":
            require(callable(bindings.replay), "W5 replay not bound")
            last = led.results[spec.number][-1]
            directory = ladder.path/f"row-{spec.number}"/last["run"]
            replayed, endpoints = bindings.replay(directory, spec.slot, last["start"], last["run"],
                                                  last["evidence_sha256"])
            return ladder.assess(spec.number, args.authorization, args.inputs, replayed, endpoints, clock)
        require(spec.kind == "udp" and bindings.protocol, "review row")
        ladder.handoff(spec.number, args.authorization, args.inputs, protocol=bindings.protocol, clock=clock)
        return ladder.state()
    except Exception as exc:
        if not (root/"authority"/"consumed"/args.authorization).exists():
            raise Refused(f"{type(exc).__name__}: {exc}"[:256]) from exc
        raise


def dispatch(args, series, bindings):
    """Exactly one action. Everything that can refuse does so before begin()."""
    require(type(bindings) is Bindings, "bindings")
    if args.action == "readiness_row":
        return media(args, series, bindings)
    if args.action == "udp_suite":
        return udp(args, series, bindings)
    if args.action == "readiness_review":
        return review(args, series, bindings)
    if args.action == "comparison_step":
        verified(args, series)
        p = bindings.permission
        require(p and p.slot_id == args.target and p.number == args.attempt, "comparison scope")
        state = comparison.Runner(series).step(p, args.authorization, args.inputs,
            comparison.media(bindings, bindings.host), bindings.host, bindings.replay)
        return dict(next=(state.stopped or ("complete" if state.next_slot is None else "await_permission"),
                          state.index, state.number))
    raise Refused("unknown action")
