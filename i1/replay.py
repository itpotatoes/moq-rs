"""Offline decision and gate checks. No imports from the generator or controller."""
from collections import Counter
from i1.common import D, TIMELY, g


def ages(t0, count, j, generation, read, commit, i=None, freeze=None, activation=None,
         covered=True):
    origin = t0+g(j)
    due = j+3 if j+3 < count else None
    miss = None
    if due is not None:
        if commit is not None and commit <= t0+g(due):
            miss = 0
        else:
            miss = 1 if covered else "unknown"
    return dict(slip=None if generation is None else generation-origin,
                read_delay=None if read is None else read-origin,
                lag=None if commit is None else commit-read,
                availability=None if commit is None else commit-origin,
                first_due=due, miss=miss, frames=None if i is None else i-j,
                freeze_age=None if freeze is None else freeze-origin,
                activation_age=None if activation is None else activation-origin)


def history(events, run, viewer, t0, length):
    first, faults = {}, []
    last = t0
    for e in events:
        if e["at"] < last:
            faults.append("event_order")
        last = e["at"]
        r = e.get("report")
        if r is None:
            continue
        j = r["j"]
        if (not 0 <= j < length or (r["run"], r["viewer"]) != (run, viewer)
                or r["sample_us"] != t0+g(j) or not 0 <= r["mask"] <= 65535
                or r["mask"].bit_count() != 3
                or not r["sample_us"] <= r["generation_us"] <= r["read_us"] <= e["at"]):
            faults.append("invalid_report")
        elif j in first:
            faults.append("duplicate_report")
            old = first[j]["report"]
            if (r["mask"], r["generation_us"]) != (old["mask"], old["generation_us"]):
                faults.append("conflict")
        else:
            first[j] = e
    return first, faults


def report_rows(t0, count, reports, snapshots, activations, uncovered=()):
    """Reduce per-sample evidence after independent snapshot audit.

    reports maps every index to (generated, sent, read, first_commit) stamps.
    Use None for a proven missing stamp. Uncovered first-use deadlines are
    explicit. A late committed report can still be used by a later refresh.
    """
    uses = {j: [] for j in range(count)}
    for snap in snapshots:
        j = snap["winner"]
        if j is None:
            continue
        i = snap["index"]
        generation, _, read, commit = reports[j]
        age = ages(t0, count, j, generation, read, commit, i, snap["freeze"],
                   activations.get(i), covered=j not in uncovered)
        uses[j].append(dict(i=i, frames=age["frames"], freeze_age=age["freeze_age"],
                            activation_age=age["activation_age"]))
    for j in range(count):
        generation, sent, read, commit = reports[j]
        age = ages(t0, count, j, generation, read, commit, covered=j not in uncovered)
        yield dict(j=j, generation=generation, sent=sent, read=read, commit=commit,
                   slip=age["slip"], read_delay=age["read_delay"], lag=age["lag"],
                   availability=age["availability"], first_due=age["first_due"],
                   miss=age["miss"], uses=uses[j], non_use=int(not uses[j]))


def reconstruct(t0, viewer, i, occupied, first):
    cutoff = t0+g(i)
    indices = sorted(j for j, e in first.items() if j+3 <= i and e["at"] <= cutoff)
    candidate = indices[-1] if indices else None
    j = candidate if candidate is not None and candidate >= i-6 else None
    tiles = sorted((t for t in range(16) if occupied >> t & 1), key=lambda t: (t-i)%16)
    if j is None:
        reason = "startup" if i < 3 else "stale" if indices else "missing"
        wanted = [(t, layer) for t in (tiles if viewer else tiles[:4]) for layer in (1, 2)]
    else:
        reason = "fresh" if i-j == 3 else "held"
        raw = {t for t in range(16) if first[j]["report"]["mask"] >> t & 1}
        wanted = []
        for t in tiles:
            if t in raw:
                wanted.extend([(t,1), (t,2)])
            elif viewer and min(min(abs(t-x), 16-abs(t-x)) for x in raw) <= 1:
                wanted.append((t,1))
    if not tiles:
        reason = "no_occupancy"
    elif not wanted:
        wanted, reason = [(tiles[0],1)], "first_base"
    return dict(viewer=viewer, index=i, cutoff=cutoff, occupied=occupied, eligible=indices,
                candidate=candidate, winner=j, reason=reason, layers=[2*t+l for t,l in wanted],
                frames=None if j is None else i-j)


def snapshot_flags(expected, first, logged):
    faults = []
    j, layers = logged["winner"], logged["layers"]
    if j is not None:
        if j not in first:
            faults.append("absent_report")
        elif j+3 > expected["index"]:
            faults.append("report_too_new")
        elif first[j]["at"] > expected["cutoff"]:
            faults.append("report_after_cutoff")
        elif j < expected["candidate"]:
            faults.append("newer_eligible")
    if any(k % 2 == 0 and k-1 not in layers for k in layers):
        faults.append("dependency")
    for name, value in expected.items():
        if name in logged and value != logged[name]:
            faults.append(name)
    return faults


def expected_snapshot(t0, run, viewer, i, occupied, first, sequences, freeze, seq, high_water):
    version = reconstruct(t0, viewer, i, occupied, first)
    j = version["candidate"]
    if j is not None:
        version["candidate"] = dict(record=first[j]["report"], commit_us=first[j]["at"],
                                    seq=sequences[j], first_index=j+3, first_us=t0+g(j+3))
    winner = version["winner"]
    version.update(run=run, freeze=freeze, seq=seq, high_water=high_water,
                   freeze_age=None if winner is None else freeze-t0-g(winner))
    return version


def compare_snapshots(expected, records, count, covered):
    flags = [] if covered else ["unknown_coverage"]
    if ([r.get("index") for r in records] != list(range(count)) or len(expected) != count):
        flags.append("snapshot_inventory")
        if covered:
            flags.append("skipped_freeze")
    for version, rec in zip(expected, records):
        if not version.keys() <= rec.keys():
            flags.append("missing_snapshot_fields")
        for field, value in version.items():
            if field not in rec or rec[field] != value or type(rec[field]) is not type(value):
                flags.append("candidate_evidence" if field == "candidate" else field)
        layers = rec.get("layers") or []
        if any(k % 2 == 0 and k-1 not in layers for k in layers):
            flags.append("dependency")
    return flags


def decision_versions(script, records):
    """Replay a decision-only history. A fixture declares its last required
    index before execution. Episode coverage comes from an independent seal.
    """
    events, rows = script["events"], script["rows"]
    t0, run, v = script["t0"], script["run"], script["viewer"]
    first, flags = history(events, run, v, t0, len(rows))
    scope = script.get("scope", {})
    covered = scope.get("covered") is True and scope.get("kind") in ("episode", "fixture")
    count = len(rows)
    if scope.get("kind") == "fixture":
        count = scope.get("count", 0)
        if not 1 <= count <= len(rows) or any(e["at"] > t0+g(count) for e in events):
            flags.append("fixture_scope")
    elif len(rows) not in (30, 420):
        flags.append("schedule_length")
    if "event_order" in flags:
        return [], flags
    expected, sequences = [], {}
    seq = high = 0
    # Each commit, freeze and unsuccessful due check acquires the viewer
    # clock. Duplicate records advance the clock but cannot refresh history.
    for event in events:
        at = event["at"]
        if "report" in event:
            seq += 1
            j = event["report"]["j"]
            if first.get(j) is event and j not in sequences:
                sequences[j] = high = seq
            continue
        while len(expected) < len(rows):
            seq += 1
            i = len(expected)
            if at <= t0+g(i):
                break
            if at > t0+g(len(rows))+3_000_000:
                flags.append("freeze_after_d")
            expected.append(expected_snapshot(t0, run, v, i, rows[i], first, sequences, at, seq, high))
    flags.extend(compare_snapshots(expected, records, count, covered))
    return expected, flags


def audit_snapshots(script, records):
    return decision_versions(script, records)[1]


def clone_flags(selected, freeze, anchor, complete, valid, logged, drain, cancelled=None):
    """Times relative to the scheduled origin. Inspect attempts even without L1."""
    faults = []
    opened, first = logged.get("open"), logged.get("first_byte")
    opens, size = logged.get("opens", int(opened is not None)), logged.get("bytes", 0)
    activity = [t for t in (logged.get("admit"), opened, first, logged.get("receive")) if t is not None]
    if not selected and (opens or size or activity):
        faults.append("unintended_forward")
    if opens != int(opened is not None) or (first is not None and (opened is None or first < opened)):
        faults.append("open_order")
    if size and first is None:
        faults.append("write_evidence")
    if freeze <= 0 or (activity and (freeze > TIMELY or anchor is None or anchor > TIMELY)):
        faults.append("join")
    for t in activity:
        if complete is None or t < complete:
            faults.append("before_complete_ingress")
        elif valid is None or t < valid:
            faults.append("before_validation")
        if t < freeze or (anchor is not None and t < anchor):
            faults.append("before_activation")
    for t in (logged.get("admit"), opened, first):
        if t is not None and (t > drain or (cancelled is not None and t > cancelled)):
            faults.append("terminal_dispatch")
    if logged.get("disposition") != ("admit" if selected else "suppress"):
        faults.append("disposition")
    return faults


def reconcile(planned, rows, actions):
    """Bidirectional audit. Inputs use canonical (viewer,picture,tier) keys."""
    expected, observed = set(planned), Counter(r["key"] for r in rows)
    actual = {r["key"]:r for r in rows}
    unexpected = sum(n for k,n in observed.items() if k not in expected)
    unexplained = sum(n-1 for n in observed.values())
    for key, kind in actions:
        if key not in expected:
            unexpected += 1
        elif key not in actual or not actual[key]["selected"] or actual[key]["admit"] is None:
            unexplained += 1
        elif kind in ("write", "receive") and actual[key]["open"] is None:
            unexplained += 1
    return dict(unexpected=unexpected, unexplained=unexplained, missing=len(expected-observed.keys()))


def audit_gates(script, observed):
    """Replay a normalized virtual journal from inputs and actual poll results.

    Tuple order (time, sequence) resolves ties. Rebuild the inclusive join and
    the pre-anchor charge intervals independently of reported activation.
    """
    errors = []
    t0, drain = script["t0"], script["drain"]
    rows = {(r["v"], tuple(r["key"])):r for r in observed["final"]}
    events = list(enumerate(script["events"]))
    planned = {(v, tuple(k)):size for v,k,size in script["catalogue"]}
    if rows.keys() != planned.keys() or len(rows) != len(observed["final"]):
        errors.append("clone_inventory")
    expected_charges = [Counter() for _ in range(3)]
    expected_polls = [dict() for _ in range(3)]
    for (v, key), size in planned.items():
        if (v,key) not in rows:
            continue
        row = rows[v,key]
        c, join = row["state"], row["join"]
        origin = t0+g(key[0])
        timeline = [(idx,e) for idx,e in events if e["v"] == v and
                    (tuple(e["key"]) == key or e["op"] == "timer" or
                     (e["op"] in ("anchor","freeze") and e["key"][0] == key[0]))]
        def when(*ops):
            return next(((e["at"],idx) for idx,e in timeline if e["op"] in ops), None)
        f, a, valid = when("freeze"), when("anchor"), when("visual","validate","attach")
        cancel, reset = when("cancel"), when("reset")
        deadline = origin+TIMELY
        selected = None if f is None else key[1] in script["events"][f[1]]["layers"]
        activation = max(f,a) if f and a and max(f,a)[0] <= deadline else None
        ready = max(activation,valid) if activation and valid and selected else None
        admission = ready if ready and ready[0] <= drain and (not cancel or ready < cancel) else None
        if f and f[0] <= origin:
            errors.append("freeze")
        if selected and valid and max(f,valid)[0] <= deadline and (not activation or max(f,valid)<activation) and (
                not cancel or max(f,valid)<cancel):
            for add in (True,False):
                expected_charges[v][key, add, size] += 1
        for field, stamp in (("freeze",f),("anchor",a),("activation",activation)):
            if join[field] != (stamp[0] if stamp else None):
                errors.append(field)
        if c["selected"] != selected or c["valid"] != (valid[0] if valid else None):
            errors.append("inputs")
        if any(c[name] != (admission[0] if admission else None) for name in ("earliest","admit")):
            errors.append("admission")
        opened = first = None
        total = 0
        for idx, e in timeline:
            if e["op"] not in ("open","write","frame","application"):
                continue
            point = (e["at"],idx)
            allowed = bool(admission and point >= admission and e["at"] <= drain and
                           (not cancel or point < cancel) and ((e["op"] == "open") == (opened is None))
                           and total < size)
            if observed["steps"][idx]["polled"] != allowed:
                errors.append("poll_authority")
            if allowed:
                kind = {"open":"Open","write":"Prefix","frame":"Framing","application":"Application"}
                end = e.get("end", e["at"])
                expected_polls[v][idx] = (key, kind[e["op"]], e["at"], end, e.get("n",0), end>drain)
            if allowed and e.get("n"):
                if e["op"] == "open":
                    opened = e.get("end",e["at"])
                else:
                    first = first or e.get("end",e["at"])
                    if e["op"] == "application":
                        total += e["n"]
        if (c["open"], c["first"], c["application"]) != (opened, first, total):
            errors.append("poll_result")
        if f and f[0] > deadline:
            result = "missed_decision"
        elif cancel and cancel[0] <= drain and total < size:
            result = ("cancelled" if not admission else "cancel_open" if opened is None
                      else "cancel_write" if first is None else "cancel_partial")
        elif reset and not valid:
            result = "ingress_incomplete"
        elif selected is False:
            result = "suppress"
        elif activation is None:
            result = "anchor_late" if a and a[0] <= drain else "anchor_missing"
        else:
            result = "drain_stop" if total < size else "admit"
        if row["result"] != result or c["job_releases"] != int(bool(admission)):
            errors.append("terminal")
    for v, log in enumerate(observed["logs"]):
        polls = [(tuple(p["key"]), p["kind"], p["start"], p["end"], p["accepted"], p["crossing"])
                 for p in log["polls"]]
        if polls != [p for _, p in sorted(expected_polls[v].items())]:
            errors.append("raw_poll_inventory")
        if any(a["seq"] >= b["seq"] for a,b in zip(log["polls"],log["polls"][1:])):
            errors.append("poll_sequence")
        charges = Counter()
        active = {}
        for item in log["charges"]:
            key = tuple(item["key"])
            charges[key,item["add"],item["size"]] += 1
            if item["add"] == (key in active):
                errors.append("reference_lifetime")
            if item["add"]:
                active[key] = item["size"]
            else:
                active.pop(key, None)
            if (item["refs"],item["bytes"]) != (len(active),sum(active.values())):
                errors.append("reference_accounting")
        if active or charges != expected_charges[v] or log["jobs"] or log["waiting"] != [0,0]:
            errors.append("balance")
    return errors
