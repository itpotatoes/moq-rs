"""Offline decision and gate checks. Only the provenance audit uses private masks."""
from collections import Counter

from i1.gate_replay import Source, ViewerReplay, reconcile, same, tier, without
from i1.common import D, TIMELY, g
from i1.report_audit import projection_matches, report_faults


def integers(values):
    return all(type(x) is int for x in values)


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
        fields = ("j", "run", "viewer", "mask", "sample_us", "generation_us", "read_us")
        if not isinstance(r, dict) or any(type(r.get(k)) is not int for k in fields):
            faults.append("invalid_report")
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
        if name in logged and not same(logged[name], value):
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


def compare_snapshots(expected, records, count, covered, unknown_selection=()):
    flags = [] if covered else ["unknown_coverage"]
    if ([r.get("index") for r in records] != list(range(count)) or len(expected) != count):
        flags.append("snapshot_inventory")
        if covered:
            flags.append("skipped_freeze")
    gap = min(unknown_selection, default=count)
    for version, rec in zip(expected, records):
        if not version.keys() <= rec.keys():
            flags.append("missing_snapshot_fields")
        i = version["index"]
        if i in unknown_selection:
            version = without(version, "candidate", "winner", "reason", "layers", "freeze_age", "frames")
        if i > gap:
            version = without(version, "seq", "high_water")
            if i-3 > gap and version.get("candidate") and isinstance(rec.get("candidate"), dict):
                version["candidate"] = without(version["candidate"], "seq")
                rec = dict(rec, candidate=without(rec["candidate"], "seq"))
        for field, value in version.items():
            if field not in rec or not same(rec[field], value):
                flags.append("candidate_evidence" if field == "candidate" else field)
        layers = rec.get("layers") or []
        if isinstance(layers, list) and any(type(k) is int and k % 2 == 0 and k-1 not in layers
                                           for k in layers):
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
    if (not integers((t0, run, v)) or not integers(rows)
            or not integers(e["at"] for e in events)):
        flags.append("invalid_integer")
    if scope.get("kind") == "episode":
        flags.extend(report_faults((e["report"] for e in events if "report" in e), run, v))
    count = len(rows)
    if scope.get("kind") == "fixture":
        count = scope.get("count", 0)
        if type(count) is not int or not 1 <= count <= len(rows) or any(e["at"] > t0+g(count) for e in events):
            flags.append("fixture_scope")
    elif len(rows) != (30 if scope.get("schedule") == "lifecycle" else 420):
        flags.append("schedule_length")
    expected, sequences, committed = [], {}, {}
    seq = high = 0
    # Each commit, freeze and unsuccessful due check acquires the viewer
    # clock. Duplicate records advance the clock but cannot refresh history.
    for event in events:
        at = event["at"]
        if "report" in event:
            seq += 1
            record = event["report"]
            j = record.get("j") if isinstance(record, dict) else None
            if type(j) is int and first.get(j) is event and j not in sequences:
                sequences[j] = high = seq
                committed[j] = event
            continue
        while len(expected) < len(rows):
            seq += 1
            i = len(expected)
            if at <= t0+g(i):
                break
            if at > t0+g(len(rows))+3_000_000:
                flags.append("freeze_after_d")
            expected.append(expected_snapshot(t0, run, v, i, rows[i], committed, sequences, at, seq, high))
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


def fixture_occupancy(ledger, planned, decisions, journal, errors):
    """Sparse clones witness occupied tiles, never absence of other tiles.

    An explicit ledger row or typed picture binds the replay. A small fixture
    without either declares its occupancy on the decision input. All viewers
    sharing that picture must agree, regardless of which clones they exercise.
    """
    masks = dict(ledger.get("occupied", {}))
    if not integers(masks) or not integers(masks.values()):
        errors.append("invalid_integer")
    pictures = {(v, k[0]) for v, k, _ in planned}
    if journal is not None:
        for p in journal.pictures:
            if masks.setdefault(p.index, p.occupied) != p.occupied:
                errors.append("occupancy")
    for decision, _ in decisions:
        for i, bits in enumerate(decision["rows"]):
            if (decision["viewer"], i) in pictures and masks.setdefault(i, bits) != bits:
                errors.append("occupancy")
    for _, (i, layer), _ in planned:
        if not 1 <= layer <= 32 or not masks.get(i, 0) & (1 << ((layer-1)//2)):
            errors.append("occupancy")
    return masks


def audit_flags(errors):
    """Coverage is one status alongside the individual proven faults."""
    if "unknown_coverage" not in errors:
        return errors
    return [e for e in errors if e != "unknown_coverage"] + ["unknown_coverage"]


def viewer_channels(channels, errors, *, reports=False):
    """An absent viewer must not reassign the remaining evidence to its neighbor."""
    channels = channels or []
    if len(channels) == 3:
        return channels
    errors.append("unknown_coverage")
    slots = [None]*3
    for index, channel in enumerate(channels):
        item = (channel[0] if channel else None) if reports else channel
        v = item.get("viewer" if reports else "v", index) if isinstance(item, dict) else index
        if type(v) is not int or v not in range(3) or slots[v] is not None:
            errors.append("report_inventory" if reports else "log_identity")
        else:
            slots[v] = channel
    return slots


def audit_gates(script, observed, *, journal=None):
    """Bound replay of injected gate events. Only explicitly isolated §3.4
    gate fixtures can supply pre-frozen layers without decision evidence.
    """
    errors, versions = [], {}
    t0, run, drain = script["t0"], script["run"], script["drain"]
    scope = script.get("scope", {})
    if scope.get("covered") is not True:
        errors.append("unknown_coverage")
    catalogue = [(v,tuple(k),size) for v,k,size in script["catalogue"]]
    if scope.get("kind") not in ("fixture", "gate_fixture"):
        errors.append("scope")
    if "binding" in script:
        ledger, decisions = script["binding"]
        if not same((run, t0), (ledger["run"], ledger["t0"])):
            errors.append("run_identity")
        planned = [(v,tuple(k),size) for v,k,size in ledger["clones"]]
        if Counter(planned) != Counter(catalogue):
            errors.append("clone_inventory")
        occupied = fixture_occupancy(ledger, planned, decisions, journal, errors)
        for decision, records in decisions:
            rows = [occupied.get(i, bits) for i, bits in enumerate(decision["rows"])]
            expected, flags = decision_versions(dict(decision, rows=rows), records)
            errors.extend(flags)
            if (decision["run"], decision["t0"]) != (run, t0):
                errors.append("run_identity")
            for snap in expected:
                key = snap["run"], snap["viewer"], snap["index"]
                if key in versions:
                    errors.append("duplicate_version")
                versions[key] = snap
    else:
        if scope.get("kind") != "gate_fixture":
            errors.extend(["missing_binding", "unknown_coverage"])
        planned, versions = catalogue, None
    if (not integers((t0, run, drain)) or
            any(not integers((v, *key, size)) for v, key, size in planned+catalogue)):
        errors.append("invalid_integer")
    if drain != t0+D or len({(v,k) for v,k,_ in planned}) != len(planned):
        errors.append("scope")
    viewers = [ViewerReplay(run, v, t0, drain, {k:n for w,k,n in planned if v == w})
               for v in range(3)]
    stores = {k:Source(n, t0+g(k[0])) for _,k,n in planned}
    if any(stores[k].size != n for _,k,n in planned):
        errors.append("source_size")
    if observed.get("errors"):
        errors.append("adapter_rejection")
    if not same(observed.get("stores"), len(stores)):
        errors.append("copies")
    steps = observed.get("steps") or []
    if len(steps) != len(script["events"]):
        errors.append("unknown_coverage")
    for idx, e in enumerate(script["events"]):
        if not integers((e["v"], e["at"], *e["key"], *e.get("layers", ()),
                         e.get("end", 0), e.get("n", 0))):
            errors.append("invalid_integer")
        expected = viewers[e["v"]].step(e, stores, versions)
        if idx >= len(steps) or expected is None:
            continue
        if steps[idx].get("polled") != expected["polled"]:
            errors.append("poll_authority")
        if not same(steps[idx], expected):
            errors.append("step_evidence")
    logs = viewer_channels(observed.get("logs"), errors)
    rows = observed.get("final") or []
    if any(type(r.get("v")) is not int or r["v"] not in range(3) for r in rows):
        errors.append("clone_inventory")
    for v, checker in enumerate(viewers):
        errors.extend(checker.verify([r for r in rows if r.get("v") == v], logs[v], journal))
    return audit_flags(errors)


def visual_inventory(ledger, table, phase, t0):
    """Rebuild the smoke offer from public size rows and the pinned ledger.

    The controller's offer and occupancy arrays never define the universe.
    """
    occupied, offers = [], []
    for i in range(420):
        row = table[(phase+i) % 15]
        tiles = sorted((t for t in range(16) if row[t][0]), key=lambda t:(t-i) % 16)
        occupied.append(sum(1 << t for t in tiles))
        offers.append([(1+2*t+m, 32+(row[t][0]+m)//2) for t in tiles for m in (0, 1)])
    pictures = [(r["viewer"], r["index"], r["occupied"], r["schedule_us"])
                for r in ledger["pictures"]]
    expected = [(v,i,mask,t0+g(i)) for i,mask in enumerate(occupied) for v in range(3)]
    sources = [(r["index"], r["tier"], r["app_B"], r["dependency"])
               for r in ledger["source"] if r["kind"] == "visual"]
    sizes = [(i,t,n,None if t%2 else f"b{(t-1)//2:x}")
             for i, layers in enumerate(offers) for t,n in layers]
    clones = [(r["source_id"], r["viewer"]) for r in ledger["clones"]]
    if (ledger["kind"] != "smoke" or not same(pictures, expected) or not same(sources, sizes) or len(sizes) != 11816
            or len(ledger["source"]) != 13076
            or not same(clones, [(i,v) for i in range(13076) for v in range(3)])):
        raise ValueError("opportunity inventory")
    planned = [{} for _ in range(3)]
    for idx, v in clones:
        obj = ledger["source"][idx]
        if obj["kind"] == "visual":
            planned[v][obj["index"], obj["tier"]] = obj["app_B"]
    return occupied, offers, planned


def journal_opportunities(journal, ledger, planned):
    """Check the whole episode, including nonanchor ticks and sealed extras."""
    pictures = {(r["viewer"], r["index"]):r["occupied"] for r in ledger["pictures"]}
    ticks = {(r["viewer"], r["index"]) for r in ledger["ticks"]}
    members = {(v, i, layer) for v, keys in enumerate(planned) for i, layer in keys}
    members.update((v, j, 0) for v, j in ticks)
    actual = {(k.viewer, k.index, 0 if k.token == "a" else tier(k.token)) for k in journal.members}
    return (len(journal.pictures) == len(pictures) and
            {(p.viewer, p.index):p.occupied for p in journal.pictures} == pictures and
            len(ledger["ticks"]) == len(ticks) == len(journal.ticks) == 3780 and
            {(m.viewer, m.index) for m in journal.ticks} == ticks and actual == members)


def audit_catalogue(ledger, table, phase, script, observed, *, journal=None):
    """Combined §3.4 audit of the three-viewer Catalogue adapter.

    Its external virtual clock fixes validated commits, reads, callbacks and
    timer inputs. Derive each lock sequence from those inputs and the ledger,
    including the unsuccessful next due check after a wake. Never consume
    logged layers, membership or admissions as inputs to a later check.
    """
    run = int(ledger["run"], 16)
    t0 = ledger["pictures"][0]["schedule_us"]
    occupied, offers, planned = visual_inventory(ledger, table, phase, t0)
    flags = []
    if journal is not None and not journal_opportunities(journal, ledger, planned):
        flags.append("journal_opportunities")
    if journal is not None and not projection_matches(journal, run):
        flags.append("journal_truth")
    scope = script.get("scope", {})
    covered = scope.get("kind") == "episode" and scope.get("covered") is True
    if not same((script["run"], script["t0"]), (run, t0)):
        flags.append("run_identity")
    if (not same(script["rows"], occupied) or observed.get("sources") != len(planned[0]) or
            not same([[tuple(pair) for pair in pic] for pic in script["offers"]], offers)):
        flags.append("source_inventory")
    logs = viewer_channels(observed.get("viewers"), flags)
    reports = viewer_channels(script.get("reports"), flags, reports=True)
    for v in range(3):
        log = logs[v] if isinstance(logs[v], dict) else {}
        records = reports[v] if isinstance(reports[v], list) else []
        flags.extend(report_faults(records, run, v))
        # A missing record cannot shift the independent clock of every
        # subsequent slot. The adapter commits j at its scheduled origin + 2.
        events = []
        for r in records:
            j = r.get("j") if isinstance(r, dict) else None
            if type(j) is int and 0 <= j < 420:
                events.append(dict(report=r, at=t0+g(j)+2))
        first, errors = history(events, run, v, t0, 420)
        flags.extend(errors)
        if len(records) != 420 or [e["report"]["j"] for e in events] != list(range(420)) or errors:
            flags.append("report_inventory")
        if len(first) != 420:
            flags.append("unknown_coverage")
        checker = ViewerReplay(run, v, t0, t0+D, planned[v])
        sequences, versions = {}, []
        for i, picture in enumerate(offers):
            origin = t0+g(i)
            sequences[i] = checker.advance(origin+2)
            freeze_seq = checker.advance(origin+5)
            version = expected_snapshot(t0, run, v, i, occupied[i], first, sequences,
                                        origin+5, freeze_seq, sequences[i])
            if len(first) != 420:
                # All 420 commit slots are fixed in this adapter. Only the
                # mask at j=i-3 determines this selection. Never substitute
                # a held report, private truth or the logged selection.
                version["eligible"] = list(range(i-2))
                if i >= 3 and i-3 not in first:
                    checker.unknown_selection.add(i)
                    version["layers"] = []
            versions.append(version)
            checker.join(i, "freeze", origin+5, version["layers"])
            if i < 419:
                checker.advance(origin+5)
            for tier, _ in picture:
                checker.advance(origin+10)
                checker.ingress((i,tier), origin+9, origin+10)
            checker.advance(origin+20)
            checker.join(i, "anchor", origin+20)
            for tier in version["layers"]:
                key = (i, tier)
                length = planned[v][key]
                for op, n in (("open", 1), ("write", 1), ("frame", 4), ("application", length)):
                    checker.advance(origin+21)
                    checker.poll(key, op, origin+21, origin+21, n)
        checker.advance(t0+D+1)
        flags.extend(compare_snapshots(versions, log.get("snapshots") or [], 420,
                                       covered and "snapshots" in log, checker.unknown_selection))
        flags.extend(checker.verify(log.get("inventory") or [], log, journal))
    return audit_flags(flags)
