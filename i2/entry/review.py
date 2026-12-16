"""Join durable W4/W8 evidence, rerun W5 and persist its sole reducer input."""
from collections import defaultdict
from hashlib import file_digest
from dataclasses import asdict, dataclass, field, replace
import os
from pathlib import Path

from i1.common import decode, digest, encode, g, integer, now, require
from i1.launch import immutable, load as control, sync
from i2 import integration, plan, schema as c
from i2.analysis.adapter import Projection
from i2.capture.integrate import Native
from i2.replay import Frame, Inputs
from i2.validity import FAMILIES, Predicate, reduce_attempt, scope
from . import coverage, dependencies, freeze, ledger, progression, records, release, retention, setup, timeline, witnesses

ROLE = progression.REVIEW
FILE = ROLE+".json"
W8 = {f"w8_{name}": Predicate(ROLE, cls, name, name, scope(), "stop") for name, cls in (
    ("fault", c.CheckClass.SAFETY), ("gap", c.CheckClass.TREATMENT),
    ("service", c.CheckClass.TREATMENT), ("shutdown", c.CheckClass.SAFETY),
    ("terminal", c.CheckClass.TREATMENT))}


@dataclass(frozen=True)
class Sources:
    """An address and external seal only. Replay rebuilds the entire projection."""
    attempt: c.Attempt
    directory: Path
    seal: str


def load(path):
    if path.name == "opportunities.json":
        from i2.link.verify import read
        from i2.capture.storage import LIMITS
        require(path.stat().st_size <= LIMITS["private_archive"], "private input limit")
        return read(path)
    return control(path)


def sources(directory, slot, number, run, seal, prepare):
    folder = directory/"archive"
    require(directory.name == run and directory.resolve() == directory, "attempt path")
    master = load(folder/"master.json")
    ctx = plan.Context(slot, run, master["timeline"]["launch_us"], directory)
    prepared = prepare(ctx, number)
    require(prepared.context == ctx and prepared.attempt.number == number
            and {f.name for f in folder.iterdir()} == prepared.documents.keys()
            and all((folder/name).read_bytes() == data for name, data in prepared.documents.items()),
            "unbound archive")
    records.read(prepared.attempt, directory, seal)
    return Sources(prepared.attempt, directory, seal), None


@dataclass(frozen=True)
class Verified:
    checks: tuple
    additions: tuple
    exercises: dict
    outcomes: tuple
    span: coverage.Span
    terminal: c.Ref | None
    sources: dict
    registry: dict
    deviations: tuple = ()
    edges: dict = field(default_factory=dict)
    boundaries: dict = field(default_factory=dict)
    certified: dict = field(default_factory=dict)
    endpoints: dict | None = None
    suppressed: frozenset = frozenset()
    observations: dict = field(default_factory=dict)
    trace: object = None


def frames(attempt, catalogue):
    catalogue_rows = [({}, {}) for _ in range(plan.setup(attempt.slot).pictures)]
    for row in catalogue:
        if row["kind"] == "visual":
            sizes, points = catalogue_rows[row["index"]]
            sizes[row["tier"]] = row["app_B"]
            points[row["tile"]] = row["points"]
    return tuple(Frame(*row) for row in catalogue_rows)


def projection(inputs, catalogue, truth):
    """Rebuild gross sizes and point counts from the verified private W1 archive."""
    expected = replace(inputs, frames=frames(inputs.attempt, catalogue),
                       truth={v: tuple(m) for v, m in enumerate(truth["masks"])})
    pin = Projection.capture(expected).sha256
    require(Projection.capture(inputs).sha256 == pin, "W1 projection")
    return pin


def primary(path, root, attempt, facts, entry_sha, authorization, epoch):
    journal = records.read(attempt, path, entry_sha)
    require(load(path/records.FACTS) == asdict(facts), "retained facts")
    h, events = records.events(attempt, path, root, authorization=authorization)
    require(records.seal(h, events) == journal, "entry replay")
    folder = path/"archive"
    master = load(folder/"master.json")
    B = master["timeline"]["launch_us"]
    require(epoch in (None, B), "review epoch")
    ctx = plan.Context(attempt.slot, attempt.run, B, path)
    d = timeline.deadlines(attempt.slot, B)
    prepared = plan.prepare(ctx, attempt.number, master["preflight_sha256"], master["build_sha256"], master["argv"])
    require(prepared.attempt == attempt and all((folder/name).read_bytes() == data
            for name, data in prepared.documents.items()), "prepared master drift")
    handoff = None
    if "proxy" in plan.topology(attempt.slot):
        from .readiness import Ladder, series_of
        handoff = Ladder(root, series_of(root).stable_id).handoff_document(attempt.slot.profile)
        require((path/"handoff.json").read_bytes() == handoff, "reviewed handoff")
    lock = release.Interlock(ctx, attempt.manifest_sha256, d, root, handoff=handoff)
    audit = setup.reconstruct(lock, root, attempt.number, complete=True)
    require(audit.facts == facts and audit.journal_intact, "reaudited facts")
    settled = load(path/"w4.settled")
    owner = ledger.recover(ctx, attempt.number, settled["head"])
    require(settled["attempt"] == ledger.binding(ctx, attempt.number) and not owner.pending and
            not owner.failed and owner.raw_inventory() and settled["inventory"] == owner.inventory.hexdigest()
            and owner.settlement == settled["roles"], "settled inventory")
    return ctx, d, audit, journal, settled, handoff


def observations(journal, shaped):
    roles = ("relay", "v0") if journal.seal.header.fixture == c.Fixture.PRESSURE else (
        "relay", "shared", "v0", "v1", "v2")
    names = {"safety", *records.OBSERVATIONS}
    if not shaped:
        names.remove("link")
    verified = defaultdict(set)
    sampled, covered = [], []
    for e in journal.rows:
        x = e.record
        if isinstance(x, c.Sample):
            require(x.series == "safety" and x.valid, "invalid guard observation")
            sampled.append(e.seq)
        if isinstance(x, c.Entry) and x.action == "observe" and x.participant in names:
            refs = [journal.rows[r.seq-1] for r in x.evidence if r.role == records.ROLE and 0 < r.seq < e.seq]
            require(refs and len(refs) == len(x.evidence) and all(
                    r.at_us <= e.at_us and r.header == e.header and r.producer == "W8" for r in refs)
                    and records.stamp(x.participant, e.header.run, refs) == x.permission_sha256,
                    "attestation references")
            if x.participant == "safety":
                require(all(isinstance(r.record, c.Sample) for r in refs), "foreign safety witness")
                covered.extend(r.seq for r in refs)
            else:
                expected = [r+".seal" for r in roles] + list(records.OBSERVATIONS[x.participant])
                require(not verified[x.participant] and len(refs) == len(expected)
                        and all(isinstance(r.record, c.Entry) and r.record.action == "observe"
                                and r.record.participant == name and r.record.permission_sha256
                                and not r.record.evidence for r, name in zip(refs, expected)),
                        "foreign attestation")
            verified[x.participant].add(c.Ref(records.ROLE, e.seq))
    require(set(verified) == names and sampled and covered == sampled, "missing independent observations")
    return verified


def check(name, status, refs):
    rule = W8["w8_"+name]
    return c.Check("w8_"+name, rule.check_class, name, name, scope(), status, tuple(refs), rule.next_action)


def service_references(trace):
    """Use only actual service observations. Shadow selection cannot be an outcome."""
    for ref, event in trace.by_ref.items():
        value = event.record
        if (isinstance(value, c.ReportFailure)
                or isinstance(value, c.ReportCommit) and value.index+3 < trace.spec.pictures
                and value.order.at_us > trace.time.t0_us+g(value.index+3)
                or isinstance(value, c.Control) and value.action == "error" and value.stage == "decode"
                or isinstance(value, c.Intent) and value.version.basis == "actual"
                and value.reason in ("missing", "stale", "first_base")
                or isinstance(value, c.Join) and value.state == "missed_J"
                or isinstance(value, c.DCut) and value.method != "unknown"
                and (value.outstanding_B or value.abandoned_B or value.distinct_unsent_retry_B)
                or isinstance(value, c.RangeDelta) and value.action in ("abandon", "reset")
                or isinstance(value, c.Poll) and value.result in ("cancelled", "reset")
                or isinstance(value, c.Datagram) and value.action == "drop"):
            yield ref


def transport_outcome(log, grid):
    """Use verified credit waits and QUIC packet/byte losses, including recovered losses."""
    return not grid["missing"] and (
        any(tag == 5 and mask & 3 for _, _, tag, _, _, _, mask, _ in log.rows)
        or any(r.delta[11] or r.delta[12] for r in log.readings))


def verify(path, root, attempt, facts, entry_sha, authorization, evidence, endpoints, *, epoch=None):
    """Derive an entered review exclusively from sealed raw inputs, once."""
    require(type(evidence) is Sources and evidence == Sources(attempt, path, entry_sha)
            and endpoints is None, "retained W4 witnesses required")
    ctx, d, audit, journal, settled, handoff = primary(path, root, attempt, facts, entry_sha, authorization, epoch)
    from .readiness import Ladder, series_of
    identity = series_of(root)
    doc = freeze.candidate(root, Ladder(root, identity.stable_id).ledger().inputs)
    master = load(path/"archive"/"master.json")
    require(master["preflight_sha256"] == identity.preflight_sha256 and
            master["build_sha256"] == identity.build_sha256 and master["argv"] == doc["commands"],
            "unreviewed inputs")
    ports = plan.topology(ctx.slot)
    roles = set(ports)-{"proxy"}
    require(roles == set(settled["roles"]), "settled roster")
    native = {}
    for role in sorted(roles):
        record = ledger.native_inventory(path, role)
        native[role] = Native.load(path/role, attempt, role, record["seal"])
        require(record == settled["roles"][role] and record["at"] <= audit.exits[role][0], "native replay")
    cap = witnesses.RetainedCapture(attempt, ctx.timeline, native)
    require(not cap.losses and not cap.incomplete, "unsealed native input")
    totals, peers, socket_refs = witnesses.sockets(ctx, cap)
    link = witnesses.shaped(ctx, cap, handoff, audit, totals, socket_refs) if handoff else None
    expected = {*roles, "schedule", records.ROLE} | ({"link.media"} if link else set())
    cert = cap.cert = observations(journal, bool(handoff))
    release_id = load(path/"release.json")["id"]
    rows = [coverage.record(attempt, role, d, release_id, audit.ends[role], cap.sources[role].rows,
                            [n for name, n in cap.links if name == role], not audit.hold) for role in sorted(roles)]
    candidate_span = coverage.combine(attempt, d, rows)
    # Replay the complete planned ledger. Allow only the already reconciled
    # post-terminal suffix, then require each path's actual meter and IO join.
    cut = {x["role"]: x["covered_until_us"] for x in rows if x["kind"] == "terminal"}
    phase, truth = plan.workload(ctx.slot)
    catalogue = load(path/"archive"/"opportunities.json")["catalogue"]
    inputs = Inputs(attempt, ctx.timeline, tuple(sorted(expected)), frames(attempt, catalogue),
                    {v: tuple(m) for v, m in enumerate(truth["masks"])},
                    "LargestObject" if ctx.slot.arm == c.Arm.SUB else None,
                    certified=cert, terminal_us=cut if candidate_span.terminal else {})
    pin = projection(inputs, catalogue, truth)
    scheduled = integration.schedule(attempt, ctx.timeline, plan.original.read_table(), phase)
    graph = dependencies.register(ctx.slot, ctx.timeline, scheduled)
    normal = not audit.hold and not cut and candidate_span.elapsed_us == d.duration
    meters = witnesses.meters(cap, peers, link, normal)
    receivers_expected = witnesses.endpoints(cap, scheduled)
    replay, _, receivers = integration.derive(cap, inputs, scheduled, pin, phase,
        endpoints=receivers_expected, meters=meters, sections=dict(sockets=peers, host=()),
        accounts=witnesses.host(cap, path, journal), certified_seconds=(2, 3) if ctx.slot.fixture ==
        c.Fixture.PRESSURE else (), link_evidence=link, extra={records.ROLE: journal})
    targets, suppressed = graph.evaluate(replay)
    trace = replay.trace
    require(set(trace.seals) == expected and trace.seals[records.ROLE] == journal.seal
            and trace.attempt == attempt and trace.time == ctx.timeline, "unsealed W5 inputs")
    require(all(ref in trace.by_ref and ref.role in trace.seals for x in replay.checks for ref in x.evidence),
            "unresolved W5 reference")
    ready = (not audit.hold and not cap.issues and bool(receivers)
             and receivers.keys() == receivers_expected[1].keys() and cap.meters.keys() == peers.keys())
    for (role, n), (log, _, grid, result) in cap.meters.items():
        fence = cap.receiver_fence(role, n)
        ready &= (fence.children_ok and fence.clock_verified and log.disposal is not None and not grid["missing"]
                  and (result is None or result["status"] == "settled"))
    if not ready:
        rows = [dict(row, kind="unknown", covered_until_us=None) for row in rows]
    span = coverage.combine(attempt, d, rows)
    checks, terminal = list(replay.checks), None
    proof = lambda name: sorted(cert[name], key=lambda r: r.seq)
    deviations = []
    for role, at, level, reason in audit.issues.rows:
        if level in ("fault", "gap"):
            checks.append(check(level, "fault" if level == "fault" else "unknown", proof("safety")))
            deviations.append((role, at, level, reason))
    if not ready:
        checks.append(check("shutdown", "unknown", proof("terminal")))
    if span.elapsed_us is None:
        checks.append(check("gap", "unknown", proof("generation")))
    # Ordinary service failures are proved observations, not treatment defects.
    service = any(x[2] == "service" for x in audit.issues.rows)
    service_refs = list(service_references(trace))
    for log, _, grid, _ in cap.meters.values():
        if transport_outcome(log, grid):
            service_refs.extend(proof("transport"))
            break
    if service or service_refs:
        checks.append(check("service", "verified", service_refs[:1] or proof("terminal")))
    if span.terminal:
        checks.append(check("terminal", "verified", proof("terminal")+proof("transport")))
        terminal = c.Ref(ROLE, len(checks))
    outcomes = ("slot",) if service or service_refs or terminal else ()
    boundaries, certified = dependencies.final(trace, checks, ready and span.elapsed_us is not None
                                               and facts.reaped and not facts.veto)
    origins = {name: [r.as_dict() for r in sorted(refs, key=lambda r: (r.role, r.seq))]
               for name, refs in cert.items()}
    require(all(r in trace.by_ref and r.role in trace.seals for refs in cert.values() for r in refs),
            "unresolved attestation")
    return Verified(tuple(checks), (*replay.proofs, *replay.adds), replay.exercises, outcomes, span, terminal,
                    {k: digest(s.dumps()) for k, s in trace.seals.items()}, trace.external, tuple(deviations),
                    graph.edges, boundaries, certified, targets, frozenset(suppressed), origins, trace)


def validate_proofs(v):
    """A persisted W5 proof must resolve to the sealed W3/W4 events it cites."""
    if not v.additions:
        return
    trace = getattr(v, "trace", None)
    require(trace is not None, "unsealed proof inputs")

    def resolve(address, kind):
        event = trace.resolve(address, kind)
        require(event and address.role in trace.seals and address.role in v.sources, "unresolved proof")
        return event.record

    for item in v.additions:
        if isinstance(item, c.Proof):
            receipts = (item.receipt,)
            validation, positive = item.validation, item.receipt
            if item.coverage:
                coverage_row = resolve(item.coverage, c.Coverage)
                require(coverage_row.horizon == item.horizon and coverage_row.contiguous,
                        "coverage reference")
        else:
            require(isinstance(item, c.AddResult), "unregistered derivative")
            receipts = item.first_any, item.first_useful, item.other_supplier
            validation, positive = item.useful_validation, item.first_useful
        if validation:
            row = resolve(validation, c.Validation)
            require(row.valid and row.receipt == positive, "validation reference")
        for receipt in receipts:
            if receipt:
                row = resolve(receipt.complete, c.ReceiveComplete)
                require(row.complete_us == receipt.complete_us and row.raw.stream == receipt.stream
                        and row.raw.session == receipt.work.binding.session and row.location == receipt.work.location,
                        "receipt reference")


def record_gap(path, attempt, entry_sha, error):
    """One immutable reason for a failed join, never itself an authorization."""
    gap = path/(ROLE+".gap")
    if not (gap.exists() or (path/FILE).exists()) and path.is_dir() and path.resolve() == path:
        doc = dict(attempt=attempt.as_dict(), entry=entry_sha, reason=f"{type(error).__name__}: {error}"[:512])
        retention.check(path, reserve=((gap.name, len(encode(doc))),))
        immutable(gap, doc)


def assess(path, root, attempt, facts, entry_sha, authorization, evidence, endpoints, *, epoch=None):
    require(path.is_dir() and path.resolve() == path, "retained W4 witnesses required")
    require(not (path/(ROLE+".gap")).exists(), "prior review gap")
    before = inventory(path, attempt)
    try:
        v = verify(path, root, attempt, facts, entry_sha, authorization, evidence, endpoints, epoch=epoch)
        validate_proofs(v)
    except records.BAD as exc:
        if type(evidence) is Sources and evidence == Sources(attempt, path, entry_sha):
            record_gap(path, attempt, entry_sha, exc)
        raise
    require(not (v.registry.keys() & (FAMILIES.keys() | W8.keys())), "W8 registry collision")
    checks = {c.Ref(ROLE, i): x for i, x in enumerate(v.checks, 1)}
    if getattr(v, "endpoints", None) is not None:
        endpoints = v.endpoints
    recommendations = reduce_attempt(attempt, facts, checks, endpoints, outcomes=v.outcomes,
        edges=v.edges, boundaries=v.boundaries, certified=v.certified, suppressed=getattr(v, "suppressed", ()),
        required=tuple(v.exercises), completed=tuple(k for k, done in v.exercises.items() if done),
        registry=FAMILIES | v.registry | W8)
    if v.terminal:
        require(v.terminal in checks and v.terminal.role == ROLE and v.span.elapsed_us is not None,
                "unresolved terminal")
        row = checks[v.terminal]
        require(v.span.terminal and row.status == "verified" and row.hook_id == "w8_terminal"
                and W8[row.hook_id].matches(row, ROLE), "terminal check")
        recommendations = {k: replace(x, checks=(*x.checks, v.terminal)) for k, x in recommendations.items()}
    d = progression.overall(attempt, recommendations, facts)
    header = c.Header.for_attempt(attempt, ROLE)
    at = now()
    events = [c.Event(header, i, at, "W5", x) for i, x in enumerate((*v.checks, *v.additions), 1)]
    journal = records.seal(header, events)
    records.persist(path, ROLE, journal)
    require(records.read(attempt, path, journal.seal_sha256, role=ROLE) == journal, "review replay")
    scoped = [dict(scope=k.as_dict(), endpoint=endpoints[k], disposition=x.as_dict(), digest=digest(x.dumps()))
              for k, x in sorted(recommendations.items(), key=lambda p: p[0].dumps())]
    pins = inventory(path, attempt)
    require({k: sha for k, sha in pins.items() if k != ROLE+".rows"} == before, "review inputs changed")
    deps = dependencies.document(v)
    report = dict(version="mv.i2.review.1", attempt=attempt.as_dict(), entry=entry_sha, sources=v.sources,
                  retained=pins, dependencies=deps, dependency_sha256=digest(encode(deps)),
                  seal=journal.seal_sha256, exercises=v.exercises, outcomes=v.outcomes, coverage=v.span.records,
                  actual_media_us=v.span.elapsed_us, deviations=v.deviations, scoped=scoped, aggregate=d.as_dict(),
                  aggregate_sha256=digest(d.dumps()), terminal=v.terminal.as_dict() if v.terminal else None)
    raw = encode(report)
    retention.check(path, reserve=((FILE, len(raw)),))
    with (path/FILE).open("xb") as f:
        f.write(raw)
        f.flush()
        os.fsync(f.fileno())
    sync(path)
    retention.check(path)
    sha = digest(raw)
    return recommendations, d, v.span, v.terminal, sha


def retained(path, expected, attempt, decision):
    """An externally pinned review also pins every persisted check and proof."""
    raw = (path/FILE).read_bytes()
    require(digest(raw) == expected, "review substitution")
    doc = decode(raw)
    require(doc["version"] == "mv.i2.review.1" and doc["attempt"] == attempt.as_dict()
            and digest(encode(doc["aggregate"])) == doc["aggregate_sha256"] == decision
            and digest((path/(ROLE+".seal")).read_bytes()) == doc["seal"], "review binding")
    require(digest(encode(doc["dependencies"])) == doc["dependency_sha256"] and
            inventory(path, attempt) == doc["retained"], "reviewed file changed")
    return doc


def inventory(path, attempt):
    """Pin review dependencies, excluding transient TLS material and later reviews."""
    pins = {}
    names = {ROLE+".rows", records.ROWS, records.SEAL, records.FACTS, "guard.end", "guard.samples",
             "decision.lock", "handoff.json", "w4.settled", "w4.ledger", "archive.json", "release.json", "barrier.json",
             "release.staged", "drain", "withheld", "proxy.inventory", "safety-stop.json", "guard.failure", "release.lock"}
    names.update(p.name for p in path.iterdir() if p.is_file() and p.name.endswith(
        (".ready", ".observed", ".end", ".revoked", ".closed", ".completion", ".facts", ".reserved",
         ".extend", ".extended", ".quiet", ".arm", ".fault", ".loss", ".gauge")))
    for folder in ("archive", "launcher", "proxy", *set(plan.topology(attempt.slot))-{"proxy"}):
        for p in (path/folder).glob("*"):
            require(p.is_file() and not p.is_symlink(), "review source")
            names.add(str(p.relative_to(path)))
    for name in sorted(names):
        source = path/name
        if source.is_file():
            require(source.resolve() == source, "linked evidence")
            with source.open("rb") as f:
                pins[name] = file_digest(f, "sha256").hexdigest()
    if attempt.slot.fixture is c.Fixture.LIFE_B:
        rows, owners = [], {}
        records.launcher_rows(path/"launcher", attempt.run, "launcher", rows.append)
        for _, _, kind, scope, fields in rows:
            if "barrier_inode" in fields:
                role = fields["role"]
                require((kind, scope) == ("spawn", "launcher") and role not in owners, "barrier spawn")
                owners[role] = integer(fields["barrier_inode"], 1)
        require(set(owners) == {"shared", "relay"} and owners["shared"] != owners["relay"], "barrier owners")
        expected = dict(version="mv.i2.barrier.1", run=attempt.run, slot=attempt.slot.stable_id, owners=owners)
        require(pins.get("barrier.json") == digest(encode(expected)), "barrier endpoint binding")
    return pins
