"""Join durable W4/W8 evidence, rerun W5 and persist its sole reducer input."""
from collections import defaultdict
from hashlib import file_digest
from dataclasses import asdict, dataclass, replace

from i1.common import decode, digest, encode, now, require
import os
from i1.launch import load, sync
from i2 import integration, plan, schema as c
from i2.analysis.adapter import Projection
from i2.capture.integrate import Capture, Native
from i2.replay import Frame, Inputs
from i2.validity import FAMILIES, Predicate, reduce_attempt, scope
from . import coverage, ledger, progression, records, release, retention, setup, timeline

ROLE = progression.REVIEW
FILE = ROLE+".json"
W8 = {f"w8_{name}": Predicate(ROLE, cls, name, name, scope(), "stop") for name, cls in (
    ("fault", c.CheckClass.SAFETY), ("gap", c.CheckClass.TREATMENT),
    ("service", c.CheckClass.TREATMENT), ("shutdown", c.CheckClass.SAFETY),
    ("terminal", c.CheckClass.TREATMENT))}


@dataclass(frozen=True)
class Sources:
    """Inputs to integration.derive supplied by the offline capture adapter.
    No summary, decision or boolean authorization substitutes for these inputs."""
    capture: Capture
    inputs: Inputs
    endpoints: tuple
    meters: dict
    sections: dict
    certified_seconds: tuple = ()
    cuts: dict | None = None
    proxy_sockets: dict | None = None

    @property
    def attempt(self):
        return self.inputs.attempt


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


def projection(inputs, catalogue, truth):
    """Rebuild gross sizes and point counts from the verified private W1 archive."""
    catalogue_rows = [({}, {}) for _ in range(plan.setup(inputs.attempt.slot).pictures)]
    for row in catalogue:
        if row["kind"] == "visual":
            sizes, points = catalogue_rows[row["index"]]
            sizes[row["tier"]] = row["app_B"]
            points[row["tile"]] = row["points"]
    frames = tuple(Frame(*row) for row in catalogue_rows)
    expected = replace(inputs, frames=frames, truth={v: tuple(m) for v, m in enumerate(truth["masks"])})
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


def shaped(ctx, attempt, handoff, evidence, audit):
    """W6 requires native counter cuts on both sides, not only a parsable proxy stage."""
    from i2.link.media import peers
    path = ctx.directory
    pressure = attempt.slot.fixture == c.Fixture.PRESSURE
    pairs = peers(pressure)
    sockets = {}
    for role, local in plan.topology(ctx.slot).items():
        if role == "proxy":
            continue
        remote = {dst for src, dst in pairs if src == local}
        sockets.update(integration.socket_inventory(evidence.capture.sources[role], ctx.timeline, local, remote))
    require(evidence.proxy_sockets and set(evidence.proxy_sockets) == {key for key in pairs if key[0] == 47805},
            "proxy directions")
    sockets.update(evidence.proxy_sockets)
    legs = integration.carrier_legs(sockets, evidence.cuts, pressure)
    approved = decode(handoff)
    files = load(path/"proxy.inventory")
    require(digest(encode(files)) == audit.proxy_sha, "proxy capture drift")
    return integration.link(path/"proxy", attempt, "media", approved["binding"]["protocol"], files,
                            timeline=ctx.timeline, handoff=approved, approved_sha256=digest(handoff), legs=legs)


def observations(journal, shaped):
    names = {"safety", *records.OBSERVATIONS}
    if not shaped:
        names.remove("link")
    verified = defaultdict(set)
    for e in journal.rows:
        x = e.record
        if isinstance(x, c.Entry) and x.action == "observe" and x.participant in names:
            refs = [journal.rows[r.seq-1] for r in x.evidence if r.role == records.ROLE and 0 < r.seq < e.seq]
            require(refs and len(refs) == len(x.evidence)
                    and records.stamp(x.participant, e.header.run, refs) == x.permission_sha256,
                    "attestation references")
            verified[x.participant].add(c.Ref(records.ROLE, e.seq))
    require(set(verified) == names, "missing independent observations")
    return verified


def check(name, status, refs):
    rule = W8["w8_"+name]
    return c.Check("w8_"+name, rule.check_class, name, name, scope(), status, tuple(refs), rule.next_action)


def service_references(trace):
    """Use only actual service observations. Shadow selection cannot be an outcome."""
    for ref, event in trace.by_ref.items():
        value = event.record
        if (isinstance(value, c.ReportFailure)
                or isinstance(value, c.Intent) and value.version.basis == "actual"
                and value.reason in ("missing", "stale", "first_base")
                or isinstance(value, c.Poll) and value.result in ("cancelled", "reset")
                or isinstance(value, c.Datagram) and value.action == "drop"):
            yield ref


def verify(path, root, attempt, facts, entry_sha, authorization, evidence, endpoints, *, epoch=None):
    """Derive an entered review exclusively from sealed raw inputs, once."""
    require(type(evidence) is Sources and evidence.attempt == attempt, "W4 witnesses required")
    ctx, d, audit, journal, settled, handoff = primary(path, root, attempt, facts, entry_sha, authorization, epoch)
    cap, inputs = evidence.capture, evidence.inputs
    roles = set(plan.topology(ctx.slot))-{"proxy"}
    require(type(cap) is Capture and cap.time == inputs.timeline == ctx.timeline and cap.attempt == attempt
            and roles == set(cap.sources) == set(settled["roles"]) and not cap.losses and not cap.incomplete,
            "capture binding")
    native = {}
    for role in sorted(roles):
        record = ledger.native_inventory(path, role)
        native[role] = Native.load(path/role, attempt, role, record["seal"])
        require(record == settled["roles"][role] and record["at"] <= audit.exits[role][0]
                and native[role] == cap.sources[role], "native replay")
    # Do not trust a caller's mutable normalized rows, issues, or path inventory.
    cap = Capture(attempt, ctx.timeline, native)
    link = shaped(ctx, attempt, handoff, replace(evidence, capture=cap), audit) if handoff else None
    expected = {*roles, "schedule", records.ROLE} | ({"link.media"} if link else set())
    require(set(inputs.roles) == expected and not inputs.diagnostic_roles and
            set(evidence.meters) == set(cap.links) == set(cap.lifecycle)
            and all(evidence.meters.values()), "role or path coverage")
    cert = observations(journal, bool(handoff))
    # The W4 and W6 validators below must settle the paths behind these digests.
    certified = dict(inputs.certified)
    certified.update(cert)
    release_id = load(path/"release.json")["id"]
    rows = [coverage.record(attempt, role, d, release_id, audit.ends[role], cap.sources[role].rows,
                            [n for name, n in cap.links if name == role], not audit.hold) for role in sorted(roles)]
    candidate_span = coverage.combine(attempt, d, rows)
    # Replay the complete planned ledger. Allow only the already reconciled
    # post-terminal suffix, then require each path's actual meter and IO join.
    cut = {x["role"]: x["covered_until_us"] for x in rows if x["kind"] == "terminal"}
    inputs = replace(inputs, certified=certified, terminal_us=cut if candidate_span.terminal else {})
    phase, truth = plan.workload(ctx.slot)
    pin = projection(inputs, load(path/"archive"/"opportunities.json")["catalogue"], truth)
    if ctx.slot.arm == c.Arm.SUB:
        require(inputs.branch == "LargestObject", "reviewed SUB lock")
    scheduled = integration.schedule(attempt, ctx.timeline, plan.original.read_table(), phase)
    replay, _, receivers = integration.derive(cap, inputs, scheduled, pin, phase,
        endpoints=evidence.endpoints, meters=evidence.meters, sections=evidence.sections,
        certified_seconds=evidence.certified_seconds, link_evidence=link, extra={records.ROLE: journal})
    trace = replay.trace
    require(set(trace.seals) == expected and trace.seals[records.ROLE] == journal.seal
            and trace.attempt == attempt and trace.time == ctx.timeline, "unsealed W5 inputs")
    require(all(ref in trace.by_ref and ref.role in trace.seals for x in replay.checks for ref in x.evidence),
            "unresolved W5 reference")
    ready = not audit.hold and not cap.issues and bool(receivers)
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
        # The validated tag-5 transport stream marks connection and stream
        # credit denials. An unverified grid cannot explain a service gap.
        if not grid["missing"] and any(tag == 5 and mask & 3 for _, _, tag, _, _, _, mask, _ in log.rows):
            service_refs.extend(proof("transport"))
            break
    if service or service_refs:
        checks.append(check("service", "verified", service_refs[:1] or proof("terminal")))
    if span.terminal:
        checks.append(check("terminal", "verified", proof("terminal")+proof("transport")))
        terminal = c.Ref(ROLE, len(checks))
    outcomes = ("slot",) if service or service_refs or terminal else ()
    return Verified(tuple(checks), (*replay.proofs, *replay.adds), replay.exercises, outcomes, span, terminal,
                    {k: digest(s.dumps()) for k, s in trace.seals.items()}, trace.external, tuple(deviations))


def assess(path, root, attempt, facts, entry_sha, authorization, evidence, endpoints, *, epoch=None):
    v = verify(path, root, attempt, facts, entry_sha, authorization, evidence, endpoints, epoch=epoch)
    require(not (v.registry.keys() & (FAMILIES.keys() | W8.keys())), "W8 registry collision")
    checks = {c.Ref(ROLE, i): x for i, x in enumerate(v.checks, 1)}
    recommendations = reduce_attempt(attempt, facts, checks, endpoints, outcomes=v.outcomes,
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
    pins = {}
    files = sorted(p.name for p in path.iterdir() if p.is_file() and p.name.endswith(
        (".ready", ".observed", ".end", ".revoked", ".closed", ".completion", ".facts")))
    for name in (ROLE+".rows", records.ROWS, records.SEAL, records.FACTS, "guard.end", "guard.samples",
                 "decision.lock", "handoff.json", *(role+"/seal" for role in plan.topology(attempt.slot)),
                 *files,
                 "w4.settled", "w4.ledger", "archive.json", "release.json", "proxy.inventory"):
        if (path/name).is_file():
            with (path/name).open("rb") as f:
                pins[name] = file_digest(f, "sha256").hexdigest()
    report = dict(version="mv.i2.review.1", attempt=attempt.as_dict(), entry=entry_sha, sources=v.sources,
                  retained=pins,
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
    for name, sha in doc["retained"].items():
        source = path/name
        require(source.resolve() == source and source.is_file(), "missing review evidence")
        with source.open("rb") as f:
            require(file_digest(f, "sha256").hexdigest() == sha, "reviewed file changed")
    return doc
