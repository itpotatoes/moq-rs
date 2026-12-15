"""Read-only admission to a single reviewed production action."""
from pathlib import Path
import os
import subprocess

from i1 import pins
from i1.common import decode, digest, encode, now, require
from i1.launch import immutable, load
from i2 import cursor, plan, schema as c
from i2.link import protocol, suite
from . import authority, freeze, history, live, readiness, records, retention, series

SUB_LOCK = "c1a717c823dfea11a19a3fae9d555e6a65d2ee0215d1cfe977eac25c8566c2ba"


def executable(doc, name):
    item = doc["executables"][name]
    path = Path(item["path"])
    require(path.name == name and path.is_relative_to(pins.REPO/"target")
            and path.resolve() == path and os.access(path, os.X_OK)
            and freeze._file(path) == item["sha256"], "executable drift")
    return path


def protocol_pin(profile, binary):
    return digest(encode(protocol.protocol(profile, binary, pins.REPO/"i2/entry/records.py",
                                           pins.REPO/"i2_run.py")))


def checked_handoff(ladder, ledger, profile, pin, review=None):
    """Recompute even on later use. An old signed completion alone is insufficient."""
    row, = [r.number for r in readiness.ROWS if r.kind == "udp" and r.slot.profile == profile]
    last = ledger.results[row][-1]
    n = last["start"]
    begin = ledger.begin_of(row, n)
    path = ladder.root/"udp"/profile/str(n)
    grant = suite.Grant(ladder.root/"udp", c.Attempt(readiness.ROWS[row-1].slot, n, begin["run"],
        begin["inputs"]), pin, begin["authorization"], ledger.results[row][0]["signed"] if n == 2 else None,
        load(path/"reserved")["binding"]["start"])
    expected = review or ledger.handoffs[row]["review"]
    data = suite.handoff(grant, last["signed"], expected)
    if review is None:
        require(encode(data) == ladder.handoff_document(profile), "qualified handoff changed")


def udp_stage(binary, stage, path, deadline, attempt, pin):
    """mv.i2.w8fix.wire.2, X/udp.rs. Only the parent knows the actual exit."""
    require(stage in protocol.STAGES and path.name == stage and path.resolve() == path
            and path.is_dir() and not any(path.iterdir()), "stage path")
    remaining = deadline-now()
    require(remaining > 0, "UDP work deadline")
    result = subprocess.run([str(binary), "--i2-udp", stage, str(deadline)], cwd=path,
                            stdin=subprocess.DEVNULL, capture_output=True, check=False,
                            timeout=remaining/1_000_000)
    require(result.returncode == 0, "stage exit "+str(result.returncode)+" "+
            result.stderr[:160].decode(errors="replace"))
    raw = result.stdout
    data = decode(raw)
    require(type(data) is dict and set(data) == {"header", "pin", "start", "through", "stop", "rows",
            "sockets", "process", "lost", "truncated", "eagain"} and encode(data) == raw
            and encode(data["header"]) == c.Header.for_attempt(attempt, "proxy."+stage).dumps()
            and data["pin"] == pin, "UDP capture binding")
    from i2.link.verify import verify_output
    doc = dict(data, exit=result.returncode)
    verify_output(path, attempt, stage, pin, doc)
    retention.check(path.parent, suite=True, reserve=(("capture", len(encode(doc))),))
    require(now() < deadline, "UDP work deadline")
    immutable(path/"capture", doc)


def stage_callback(doc, args, grant, ladder, spec, pin):
    def capture(stage, path, deadline):
        binary = executable(doc, "i2_proxy")
        root = ladder.root
        state = ladder.ledger()
        begin = state.begin_of(spec.number, args.attempt)
        attempt = c.Attempt(spec.slot, args.attempt, begin["run"], args.inputs)
        reservation = load(path.parent/"reserved")["binding"]
        prev = state.results[spec.number][0]["signed"] if args.attempt == 2 else None
        actual = suite.Grant(root/"udp", attempt, pin, args.authorization, prev, reservation["start"])
        require(state.open == (spec.number, args.attempt) and begin["authorization"] == args.authorization
                and authority.load(root, args.authorization) == grant
                and actual.path/stage == path and actual.work_deadline == deadline
                and encode(reservation) == encode(actual.binding())
                and load(path.parent/(stage+".intent"))["event"] == actual.event(stage, "started")
                and protocol_pin(spec.slot.profile, binary) == pin and not authority.vetoes(root)
                and grant.issued_us <= now() <= grant.not_after_us, "UDP spawn permission")
        udp_stage(binary, stage, path, deadline, attempt, pin)
    return capture


def permission(args, identity, grant, ledger):
    root = Path(identity.root)
    require(args.permission and authority.HEX.fullmatch(args.permission), "comparison permission digest")
    path = root/"permissions"/(args.permission+".json")
    require(path.resolve() == path and path.is_file(), "comparison permission path")
    raw = path.read_bytes()
    p = cursor.Permission.loads(raw)
    require(p.dumps() == raw and p.stable_id == args.permission and p.review_sha256 == grant.review_sha256
            and p.slot_id == args.target and p.number == args.attempt and p.run not in ledger.runs
            and not p.veto and p.launch_us >= now()+live.MARGIN_US, "comparison permission")
    state = cursor.Cursor(identity).status(p.previous)
    slot = state.next_slot
    state.reserve(p, identity.stable_id)  # validate on this transient snapshot only
    history.comparison(root, identity.stable_id, state, args.inputs, p)
    return p, slot


def bind(args, identity):
    from . import runner, review
    root = Path(identity.root)
    grant = authority.verify(root, args.authorization, action=args.action, target=args.target,
                             attempt=args.attempt, series_id=identity.stable_id, inputs_sha256=args.inputs)
    ladder = readiness.Ladder(root, identity.stable_id)
    ledger = ladder.ledger()
    require(all(row.get("review") != grant.review_sha256 for row in ladder.records()), "review reused")
    p = spec = None
    comparison = args.action == "comparison_step"
    if comparison:
        require(readiness.adopted(root, identity.stable_id) == args.inputs, "unapproved comparison freeze")
        readiness.storage_check(root, identity.stable_id)
        doc = freeze.revalidate(root/readiness.FREEZE, args.inputs)
        p, slot = permission(args, identity, grant, ledger)
    else:
        require(args.permission is None and ledger.inputs == args.inputs, "candidate binding")
        spec = runner.row_of(args.target)
        require(spec.kind in ("media", "udp"), "offline review")
        n = spec.number
        slot = spec.slot
        if args.action == "readiness_review":
            expected = ("review" if spec.kind == "media" else "handoff", n)
            require(ledger.next() == expected and ledger.results[n][-1]["start"] == args.attempt,
                    "review order")
        else:
            require(args.action == ("udp_suite" if spec.kind == "udp" else "readiness_row")
                    and ledger.next() == ("start", n, args.attempt), "row order")
            if n == 4:
                begin = ledger.begin_of(3, 1)["at"]
                require(begin <= now() <= begin+readiness.LIFECYCLE_WALL_US-readiness.planned_lifecycle_us(),
                        "lifecycle wall")
        doc = freeze.candidate(root, args.inputs)
    require(doc["root"] == str(pins.REPO) and doc["features"] == ["i1"]
            and doc["reviews"]["sub_lock"]["sha256"] == SUB_LOCK
            and "quinn" in doc["preparations"], "production inventory")
    role = executable(doc, "i1_role")
    proxy = executable(doc, "i2_proxy")
    require(not role.samefile(proxy), "participant alias")
    pin = protocol_pin(slot.profile, proxy) if slot.profile else None
    capture = None
    if spec and spec.kind == "udp":
        if args.action == "readiness_review":
            checked_handoff(ladder, ledger, slot.profile, pin, grant.review_sha256)
        else:
            capture = stage_callback(doc, args, grant, ladder, spec, pin)
    elif pin:
        checked_handoff(ladder, ledger, slot.profile, pin)

    def command(name):
        require(name in plan.topology(slot), "unplanned role")
        return [str(executable(doc, "i2_proxy" if name == "proxy" else "i1_role"))]

    def prepare(ctx, number):
        require(ctx.slot == slot and number == args.attempt, "preparation scope")
        return plan.prepare(ctx, number, identity.preflight_sha256, identity.build_sha256, doc["commands"])

    def replay(directory, actual, number, run, seal):
        require(actual == slot and number == args.attempt, "review slot")
        return review.sources(directory, actual, number, run, seal, prepare)

    if spec and args.action == "readiness_review" and spec.kind == "media":
        last = ledger.results[spec.number][-1]
        replay(ladder.path/args.target/last["run"], slot, args.attempt, last["run"], last["evidence_sha256"])

    if comparison:
        def replay_comparison(reservation, attempt, audit, journal):
            return replay(reservation.context.directory, attempt.slot, attempt.number, attempt.run,
                          journal.seal_sha256)
    runner.verified(args, identity)
    return runner.Bindings(command, prepare, capture=capture, protocol=pin, platform=protocol.preflight,
                           replay=replay_comparison if comparison else replay,
                           host=lambda: series.host(root), barrier_sha256=doc["executables"]["i1_role"]["sha256"],
                           permission=p)
