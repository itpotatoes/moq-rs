"""Translate only focused I1 fixture observations, never verdicts or native media."""
from collections import defaultdict
from dataclasses import replace
from i1.records import replay as read_rows
from i2 import schema as c
from i2.replay import Replay
from i2.replay.choice import g
from i2.validity import EntryFacts, scope
from i2.tests.replay.support import Events, T


def focused(root, run, number, expected_digest):
    f = Events()
    f.attempt = replace(f.attempt, number=number)
    by_kind = defaultdict(list)
    balances = {}
    intact = {}
    for role in ("launcher", "relay", "v0"):
        if not (root/role).is_dir():
            continue
        def ingest(row):
            seq, at, kind, _, values = row
            by_kind[kind].append((at, values, c.Ref(role, seq)))
        try:
            seal = read_rows(root/role, run, role, ingest)
            balances.update(seal["balances"])
            intact[role] = True
        except (OSError, ValueError):
            intact[role] = False
    def fields(kind):
        return by_kind[kind][0][1] if by_kind[kind] else {}
    interlock = fields("interlock")
    host = fields("host")
    setup = fields("setup")
    issued = interlock.get("published")
    entry = "unknown" if issued is None else "yes" if issued else "no"
    ordinary = (setup["bind_errno"] or setup["publish_ok"] != 3 or not setup["enqueued"]
                or by_kind["ready"][0][0] > 18_000_000 or bool(by_kind["revoke"]))
    facts = EntryFacts(entry, bool(interlock.get("closed")), interlock.get("generated") == 0
                       and not by_kind["read"], bool(ordinary), intact["launcher"] and not host["late_join"],
                       issued is None)
    target = scope(0, "relay_to_viewer", dependents=("l1",), shared=False)
    t = f.trace()
    outcomes = set()
    def check(family, ok, witness, kind, **kwargs):
        evidence = by_kind[kind] or by_kind["interlock"] or by_kind["ready"]
        t.check(family, ok, witness, evidence[0][2], **kwargs)
    check("safety", host["rss"] <= 2**32 and not host["late_join"] if host["cause"] else None,
          "watchdog", "host")
    check("leak", not balances.get("tasks"), "task", "schedule")
    check("setup", all(r["mapping"] == "moqt-v2" and r["expiry"] is None and r["grant"] == 16384
                       for _, r, _ in by_kind["installed"]), "endpoint_readback", "installed")
    check("shared", not issued or not by_kind["revoke"], "control", "revoke")
    l1 = "NA"
    if "relay" in intact:
        check("shared", issued is not False, "schedule", "read")
        check("identity", fields("path")["peer"] == 47802, "raw_route", "path")
        check("permission", not fields("path")["opened"], "suppression_leak", "path")
        check("shared", fields("schedule")["generated"], "generation", "schedule")
        check("shared", not fields("terminal").get("crash"), "terminal", "terminal")
        socket = fields("socket")
        check("shared", not socket["drops"] if socket["cut"] is not None else None, "socket", "socket")
        if by_kind["capacity"]:
            row = fields("capacity")
            check("charge", row["before"]+row["size"] > row["limit"] if row["before"] is not None
                  else None, "physical_charges", "capacity")
        if by_kind["credit"]:
            blocked = next(v for _, v, _ in by_kind["open"] if v["op"] == "refused")
            check("setup", blocked["index"] == blocked["max"] if blocked["index"] is not None
                  else None, "live_setup", "credit")
            outcomes.add("slot")
        if by_kind["proxy"]:
            check("link", fields("proxy")["rate"] == fields("proxy")["planned"], "applied_edge", "proxy")
        reports = by_kind["report"]
        check("history", all(v["index"] == i for i, (_, v, _) in enumerate(reports)), "wire_gap", "report")
        check("decision", True if by_kind["freeze"] else None, "decision_evidence", "schedule")
        for at, row, address in by_kind["freeze"]:
            i = row["index"]
            candidates = [r["index"] for dt, r, _ in reports if dt <= T+g(i) and r["index"] <= i-3]
            expected = max(candidates) if candidates and max(candidates) >= i-6 else None
            t.check("decision", row["winner"] == expected and row["cutoff"] == T+g(i),
                    "trigger_and_selection", address)
            if at > T+g(i)+150000:
                outcomes.add("slot")
        if reports or by_kind["terminal"] or by_kind["tick"] or by_kind["proxy"]:
            outcomes.add("slot")
        telemetry = fields("telemetry")
        check("diagnostic", telemetry["hist"] is not None or None, "missing_shadow", "telemetry")
        check("exercise", telemetry["cwnd"] is not None, "telemetry", "telemetry", pending=True)
        reads = by_kind["read"]
        validations = by_kind["validation"]
        if not intact.get("v0") or len(reads) != len(validations):
            check("coverage", None, "unsealed", "read", affected=target)
            l1 = "unknown"
        elif not reads:
            l1 = "absent"
        else:
            good = all(v["digest"] == expected_digest for _, v, _ in validations)
            check("identity", good, "content_or_binding", "validation")
            check("duplicate", len(reads) == 1, "duplicate_media", "read")
            l1 = "valid" if good else "invalid"
    # Reduced fixture namespace. There is deliberately no expanded native media ledger.
    out = Replay(t, {}, None, None, None, (), (), (), {}, [], None, {})
    return out, facts, {target: l1}, outcomes
