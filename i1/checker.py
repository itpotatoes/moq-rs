"""§6 adjudication. Never take an entry, retry or absence from a sender label."""
from collections import defaultdict
from dataclasses import dataclass, field

from i1.common import g, require, integer
from i1.accounting import Credit
from i1.records import replay
from i1.schema import LIMITS


@dataclass
class Issues:
    rows: list = field(default_factory=list)

    def add(self, scope, at, severity, reason):
        self.rows.append((scope, at, severity, reason))

    def decide(self, entry, attempt, focus, setup, lifecycle=False):
        types = {x[2] for x in self.rows}
        verdict = ("FAULT" if "fault" in types else "UNKNOWN" if "gap" in types or entry is None else
                   ("SETUP_EXHAUSTED" if lifecycle or attempt == 3 else "SETUP_RETRY") if not entry and setup else
                   "UNKNOWN" if not entry else "OUTCOME" if "service" in types else "CLEAN")
        gate = ("wait" if verdict == "SETUP_RETRY" else "hold" if verdict not in ("CLEAN", "OUTCOME") else
                "pending" if "required" in types else "pass")
        return dict(entry=entry, verdict=verdict, relaunch=int(gate == "wait"), focus_L1=focus, gate=gate,
                    issues=self.rows, treatment="fault" if "fault" in types else
                    "unknown" if verdict == "UNKNOWN" else "verified",
                    missing=[x[3] for x in self.rows if x[2] in ("required", "optional")])


def adjudicate(root, run, attempt, t0, focus, drain, lifecycle=False):
    """One focused obligation from the independent ledger and the supporting role journals.

    focus = (bound session, object ordinal, digest, due). All times absolute.
    """
    integer(attempt, 1, 3)
    session, ordinal, expected, due = focus
    issues = Issues()
    entry = None
    setup = False
    proof = {}
    commits = {}
    credit = None
    first = None
    copies = 0
    received = validated = 0
    bad = early = False
    covered = set()
    seen = set()
    reports = []
    decisions = []
    generation = None
    stop = False
    roles = ["launcher", "relay", "v0"]
    for role in roles:
        if role != "launcher" and entry is False and not (root/role).exists():
            continue
        rows = []
        intact = False
        try:
            proof[role] = replay(root/role, run, role, rows.append)
            intact = True
            for unit, outstanding in proof[role]["balances"].items():
                if integer(outstanding):
                    issues.add(role, proof[role]["through"], "fault", "outstanding "+unit)
        except (OSError, KeyError, ValueError, TypeError, IndexError, RecursionError):
            issues.add(role, None, "gap", "continuity")
        for seq, at, kind, scope, data in rows:
            def mark(severity, name=kind):
                issues.add(scope, at, severity, name)
            try:
                require(scope == role and at >= t0-20000000, "source")
                seen.add((role, kind))
                if kind == "ready":
                    require(role == "launcher", kind)
                    generation = integer(data["generation"])
                    if at > t0-2000000:
                        setup = True
                        generation = None
                elif kind == "revoke":
                    if data["generation"] == generation:
                        generation = None
                        setup = True
                elif kind == "interlock":
                    require(role == "launcher" and entry is None and type(data["published"]) is bool, kind)
                    if data["published"]:
                        if generation != data["generation"] or not t0-1500000 <= at <= t0-1000000:
                            mark("fault", "release generation or time")
                    elif not data["closed"] or data["generated"]:
                        mark("gap", "no-production proof")
                    if intact:
                        entry = data["published"]
                elif kind == "setup":
                    require(role == "launcher", kind)
                    setup |= data["bind_errno"] != 0 or data["publish_ok"] != 3 or not data["enqueued"]
                elif kind == "installed":
                    if data["mapping"] != "moqt-v2" or data["expiry"] is not None or data["grant"] != 16384:
                        mark("fault")
                elif kind == "read":
                    require(role == "v0", kind)
                    if (data["session"], data["ordinal"]) != (session, ordinal):
                        mark("fault", "route")
                        continue
                    received += 1
                    if at < due or entry is False:
                        early = True
                        mark("fault", "early")
                    if at <= drain:
                        covered.add((data["id"], at))
                elif kind == "validation":
                    require(role == "v0", kind)
                    validated += 1
                    if at <= drain and (data["id"], data["read"]) not in covered or data["read"] > at:
                        mark("fault" if intact else "gap", "validation order")
                        continue
                    if data["digest"] != expected:
                        mark("fault", "content")
                        bad |= at <= drain
                    else:
                        copies += 1
                        if copies > 1:
                            mark("fault", "duplicate")
                        if at <= drain and first is None:
                            first = at
                elif kind == "receiver":
                    require(role == "v0" and role not in commits, kind)
                    commits[role] = data
                elif kind == "path":
                    if data["peer"] != 47802 or data["opened"] and not data["selected"]:
                        mark("fault", "route or suppression")
                elif kind == "terminal":
                    if data["transport"] in ("reset", "disconnect", "eof"):
                        mark("service")
                    elif data["crash"]:
                        mark("fault")
                    elif data["exit"] != 0:
                        mark("gap")
                elif kind == "tick":
                    if at-data["due"] > 150000:
                        mark("service")
                elif kind == "report":
                    index, read = data["index"], data["read"]
                    if index != len(reports) or read > at or read < t0+g(index) or reports and at < reports[-1]:
                        mark("fault", "report order")
                    if at > t0+g(index+3):
                        mark("service", "missed first availability")
                    reports.append(at)
                elif kind == "freeze":
                    decisions.append((at, data))
                elif kind == "credit":
                    credit = Credit(integer(data["grant"]))
                elif kind == "open":
                    if not credit or data["index"] is None:
                        mark("gap", "credit history")
                    else:
                        credit.event(at, data["op"], data["index"], data["max"], data["member"], data["poll"])
                        if data["op"] == "refused":
                            mark("service", "credit wait")
                elif kind == "capacity":
                    if data["before"] is None:
                        mark("gap")
                    elif data["limit"] != LIMITS["references"] or data["before"]+data["size"] <= data["limit"]:
                        mark("fault", "false full")
                elif kind == "proxy":
                    if data["rate"] != data["planned"] or data["drop"] != (data["queued"]+data["size"] > 85000):
                        mark("fault")
                    if data["drop"]:
                        mark("service")
                elif kind == "host":
                    if data["rss"] > LIMITS["rss_B"] or data["output"] > LIMITS["output_B"] or data["late_join"] > 0:
                        mark("fault")
                    stop |= data["stop"]
                    if data["stop"] and not data["cause"]:
                        mark("gap", "stop cause")
                elif kind == "schedule":
                    if not data["generated"] and not data["terminal"]:
                        mark("fault", "skipped")
                elif kind == "socket":
                    if data["drops"] or data["sent"] != data["read"]+data["post"]:
                        mark("fault")
                    if data["cut"] is None:
                        mark("gap")
                elif kind == "timer":
                    if not data["idle"] and data["slip"] > 20000:
                        mark("fault")
                elif kind == "telemetry":
                    if data["cwnd"] is None:
                        mark("required", "cwnd")
                    if data["hist"] is None:
                        mark("optional", "histogram")
                elif kind == "handoff":
                    integer(data["bytes"])
                else:
                    mark("gap", "schema")
            except (KeyError, TypeError, ValueError, IndexError):
                mark("fault" if kind in ("credit", "open") and credit else "gap", "malformed "+kind)
    if entry is None:
        issues.add("launcher", None, "gap", "release")
    if entry is True and setup:
        issues.add("launcher", None, "fault", "unready")
    if entry is not False:
        for role, kind in (("relay", "freeze"), ("relay", "installed"), ("relay", "telemetry")):
            if (role, kind) not in seen:
                issues.add(role, None, "gap" if kind != "telemetry" else "required", kind)
    for at, row in decisions:
        try:
            i = integer(row["index"], 0, 419)
            cutoff = t0+g(i)
            eligible = [j for j, commit in enumerate(reports) if j+3 <= i and commit <= cutoff]
            winner = eligible[-1] if eligible and i-eligible[-1] <= 6 else None
            late = at > cutoff+150000
            if at <= cutoff or row["cutoff"] != cutoff or row["winner"] != winner or row["closed"] != late:
                issues.add("relay", at, "fault", "snapshot")
            if late or eligible and i-eligible[-1] > 6:
                issues.add("relay", at, "service", "late or stale")
        except (KeyError, TypeError, ValueError):
            issues.add("relay", at, "gap", "snapshot")
    if credit:
        try:
            credit.finish()
        except ValueError:
            issues.add("relay", None, "fault", "credit balance")
    rx = commits.get("v0", {})
    seal = proof.get("v0", {})
    through = seal.get("through", -1)
    terminal = rx.get("terminal")
    absent = (rx.get("session") == session and rx.get("clock") is True and
              rx.get("reads") == received == validated == rx.get("validations")
              and rx.get("readers") == rx.get("pending") == 0 and
              (through >= drain or type(terminal) is int and terminal <= through and rx.get("irreversible") is True))
    if entry is False and not early and not received:
        focus_label = "na"
    elif first is not None and seal and first <= through:
        focus_label = "valid"
    elif absent:
        focus_label = "invalid" if bad else "absent"
        if not bad:
            issues.add("v0", drain, "service", "missing")
    else:
        focus_label = "unknown"
        issues.add("v0", drain, "gap", "absence")
    if entry is not False and not absent:
        issues.add("v0", drain, "gap", "receiver coverage")
    if stop and entry is False:
        setup = False
    return issues.decide(entry, attempt, focus_label, setup, lifecycle)


def pairing(plan, inventory):
    first = {}
    deviations = []
    for key, attempt, verdict in inventory:
        if key in first:
            deviations.append((key, attempt))
        elif verdict != "SETUP_RETRY":
            first[key] = verdict
    complete, missing = [], {}
    for pair in plan:
        reasons = {key: first.get(key, "missing") for key in pair if first.get(key) not in ("CLEAN", "OUTCOME")}
        if reasons:
            missing[pair] = reasons
        else:
            complete.append(pair)
    return dict(planned=len(plan), complete=complete, missing=missing, deviations=deviations,
                summary=not missing and not deviations)


def progress(slot, gate, bits):
    if slot in ("qual1", "qual2"):
        if gate == "pass":
            return "pressure", "review"
        return ("qual2", "review") if slot == "qual1" else ("stop", "hold")
    if gate == "wait":
        return "retry", "open"
    if gate == "hold":
        return "stop", "hold"
    require(gate in ("pass", "pending"), "local")
    exercised = bool(bits) and all(bits.values())
    if slot in ("direct", "prerequisites") and not exercised:
        return "stop", "pending"
    return {"prerequisites": "direct", "direct": "qualify", "pressure": "step", "step": "finish"}[slot], (
        "review" if gate == "pass" and exercised else "pending")


def attempt(prepared, pin):
    """Inventory a native attempt, including aborts without any role journal."""
    from i1.common import decode
    from i1.launch import Interlock, publication, load
    from i1.native import Native
    from i1.plan import read_master
    from i1.schema import ports
    ctx = prepared.context
    issues = Issues()
    entry = publication(Interlock(ctx, pin), issues)
    retryable = False
    state = None
    number = 1
    inventory = dict(run=ctx.run, kind=ctx.kind, profile=ctx.profile)
    try:
        master = read_master(prepared, pin)
        number = master["attempt"]
        inventory.update(slot=master["slot"], series=master["series"], attempt=number)
        state = Native(ctx, decode(prepared.documents["opportunities.json"]))
    except (OSError, KeyError, TypeError, IndexError, ValueError):
        issues.add("launcher", None, "gap", "private inventory")
    try:
        summary = load(ctx.directory/"attempt.json")
        if summary["run"] != ctx.run or summary["attempt"] != number or summary["unjoined"]:
            issues.add("launcher", None, "fault", "attempt or join")
        if entry is False:
            retryable = summary["failure"] in ("bind", "readiness", "handshake", "setup")
            if not retryable:
                issues.add("launcher", None, "gap", "unproved setup")
    except (OSError, KeyError, TypeError, ValueError):
        issues.add("launcher", None, "gap", "attempt summary")
    if state is not None:
        for role in ports(ctx.kind, ctx.profile):
            if role == "proxy":
                continue
            path = ctx.directory/role
            if entry is not False or path.exists():
                state.load(path, role)
        if entry is False:
            if any(any(stage in v for stage in ("offered", "opened", "read", "validated")) for v in state.marks.values()):
                issues.add("media", None, "fault", "media before release")
        else:
            from i1.reductions import link_inventory
            inventory["link"] = link_inventory(ctx, issues)
            try:
                state.reconcile()
            except (KeyError, TypeError, ValueError, IndexError):
                issues.add("media", None, "gap", "incomplete reconciliation")
            required = {(role, conn) for conn in range(4) if ctx.kind != "pressure" or conn == 1
                        for role in ("relay", state.role(conn))}
            for tag in required:
                if tag not in state.identities:
                    issues.add(tag, None, "gap", "connection")
                if tag not in state.snap_times:
                    issues.add(tag, None, "required", "sampler")
            for credit in state.credit.values():
                if credit.stalls:
                    issues.add("transport", None, "service", "credit stall")
            counts = defaultdict(int)
            for row in state.materialize():
                key = row["key"]
                for horizon in ("O", "D"):
                    counts[(key[0], horizon, row[horizon])] += 1
                if row["D"] == "unknown":
                    issues.add(key, state.end, "gap", "receiver coverage")
                elif row["D"] == "absent" and row.get("selected") is not False:
                    issues.add(key, state.end, "service", "absent")
            inventory.update(opportunities=len(state.objects), paths=state.paths(),
                             counts=[(*key, value) for key, value in counts.items()])
        for scope, at, reason in state.terminal:
            issues.add(scope, at, "service", reason)
        for scope, at, reason in state.diagnostics:
            issues.add(scope, at, "required", reason)
        for gap in state.gaps:
            issues.add(gap[0], None, "gap", gap[-1])
        for scope, _, reason in state.faults:
            issues.add(scope, None, "fault", reason)
    inventory.update(issues.decide(entry, number, "na", retryable, ctx.kind == "lifecycle"))
    return inventory, state
