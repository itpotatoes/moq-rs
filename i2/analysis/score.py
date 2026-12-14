"""Single scheduled scorer. Only the I1 reducer evaluates P, F, A and signed sync."""
from collections import Counter
from dataclasses import replace
from i1 import score as ref
from i1.common import TIMELY, g
from i1.score import UNKNOWN, earliest, fraction, quorum
from .adapter import HORIZONS

LABEL = "intent including dated shadows"
WINDOWS = {"all": (0, 420), "warm": (0, 15), "post_warm": (15, 420),
           "first": (0, 90), "middle": (90, 270), "last": (270, 420),
           "startup": (0, 3), "early": (3, 15), "after_start": (15, 30)}
STAGES = ("selection", "wire_reachability", "ingress", "join", "admission", "transport", "late_receipt")


def both(*values):
    return 0 if 0 in values else UNKNOWN if UNKNOWN in values else 1


def inverse(value):
    return UNKNOWN if value == UNKNOWN else 1-value


def member_stages(ledger, pic, member, horizon, skip_selection, dynamic):
    """Reconstruct W5 stages using the same continuous prefixes as the score."""
    k = ledger.keys[member]
    p = ledger.proofs.get((k, horizon))
    limit = ledger.limits(pic.index)[horizon]
    age = limit-g(pic.index)
    data = ledger.journal.members[member]
    received = earliest(data, age).test()
    flags = set(p.flags if p else ())
    work = ledger.replay.work
    intervals = work.effective.get((k, horizon))
    ingress = ledger.ages.get(replace(k, viewer=None))
    states = {}
    if dynamic:
        states["wire_reachability"] = UNKNOWN if intervals is None else bool(intervals)
    elif not skip_selection:
        states["selection"] = UNKNOWN if pic.selected is None else member.token in pic.selected
    states["ingress"] = earliest(ingress, age).test() if ingress else UNKNOWN
    joins = getattr(work, "joined", {})
    pair = pic.viewer, pic.index
    states["join"] = bool(joins[pair]) if pair in joins else UNKNOWN
    admitted = any(e.at_us <= ledger.journal.t0+limit for e in work.admissions.get(k, ()))
    states["admission"] = admitted or (False if getattr(ledger.replay.wire, "complete", False) else UNKNOWN)
    states["transport"] = earliest(data, ledger.limits(pic.index)["D"]-g(pic.index)).test()
    states["late_receipt"] = received
    if received == 1:
        return flags, None, None
    # A W5 first obstruction proves the preceding stages passed. A flag
    # alone proves a failed stage, never the success of its predecessors.
    proved = p.first_obstruction if p and p.presence == "missing" else None
    for name, state in states.items():
        if state == 0:
            flags.add(name)
    for name, state in states.items():
        if name in flags:
            return flags, name if received == 0 else UNKNOWN, name
        if state == UNKNOWN and proved not in states:
            return flags, UNKNOWN, name
    return flags, UNKNOWN, "late_receipt"


def first_miss(ledger, pic, required, horizon, shadow, dynamic):
    flags, causes, possible = set(), set(), set()
    skip_selection = False
    if shadow or dynamic:
        skip_selection = True
    for member in required:
        independent, cause, earliest_stage = member_stages(ledger, pic, member, horizon, skip_selection, dynamic)
        flags.update(independent)
        if cause:
            causes.add(cause)
            possible.add(earliest_stage)
    if skip_selection:
        flags.discard("selection")
    first = next((s for s in STAGES if s in possible), None)
    for stage in STAGES:
        if stage in causes:
            return sorted(flags), UNKNOWN if UNKNOWN in causes and stage != first else stage
    return sorted(flags), UNKNOWN


def sub_coverage(ledger, pic, horizon, required, covered, success):
    w = ledger.replay.work
    witnesses, old, outside, reach = {}, [], [], []
    for m in required:
        k = ledger.keys[m]
        intervals = w.effective.get((k, horizon))
        witnesses[m.token] = intervals
        reach.append(UNKNOWN if intervals is None else int(bool(intervals)))
        p = ledger.proofs.get((k, horizon))
        if p is None or p.presence == "unknown":
            older = UNKNOWN
        elif p.presence == "missing":
            older = 0
        else:
            binding = p.receipt.work.binding
            installed = ledger.replay.wire.installs.get(binding)
            # A lower request number or a wire-only enhancement proves no rescue.
            older = (int(installed.record.target < pic.index) if installed and intervals and
                     any(x.binding == binding for x in intervals) else UNKNOWN)
        old.append(older)
        if pic.selected is not None and m.token not in pic.selected:
            outside.append(older)
    older = inverse(both(*(inverse(x) for x in old)))
    outside_old = inverse(both(*(inverse(x) for x in outside))) if pic.selected is not None else UNKNOWN
    effective = both(*reach)
    rescued = both(inverse(covered), success)
    return dict(witnesses=witnesses, effective=effective, older=older, rescue=rescued,
                older_rescue=both(rescued, outside_old), effective_miss=both(effective, inverse(success)))


def score_picture(ledger, pic, horizon):
    v, i = pic.viewer, pic.index
    cutoff = ledger.limits(i)[horizon]
    row = ref.picture(ledger.journal, pic, cutoff)
    raw = row["raw"]
    intent = ledger.intents[v, i]
    shadow = intent.shadow_only if intent else UNKNOWN
    covered = raw["selection_covered"]
    actual = inverse(shadow)
    required = [pic.member(b) for b in pic.required]
    detail = [member for b in pic.required for member in (pic.member(b), pic.member("e"+b[1]))]
    ages = [earliest(ledger.journal.members[m], cutoff-g(i)) for m in detail]
    dynamic = ledger.replay.wire.sub and v == 0
    parts = dict(actual=actual, shadow=shadow, intent_covered=covered,
                 selection_covered=both(actual, covered), shadow_covered=both(shadow, covered),
                 detail_on=quorum(ages).test(upper=TIMELY))
    for name in ("full_received", "full_on"):
        parts["actual_"+name] = both(actual, raw[name])
        parts["shadow_"+name] = both(shadow, raw[name])
    if dynamic:
        sub = sub_coverage(ledger, pic, horizon, required, covered, raw["received"])
        row["witnesses"] = sub.pop("witnesses")
        parts.update(sub)
    for name in ("on", "sync"):
        parts["covered_failed_"+name] = both(parts["selection_covered"], inverse(raw[name]))
        if dynamic:
            parts["effective_failed_"+name] = both(parts["effective"], inverse(raw[name]))
            parts["rescued_"+name] = both(parts["rescue"], raw[name])
    raw.update(parts)
    row.update({name: value if row["N"] else None for name, value in parts.items()})
    flags, cause = first_miss(ledger, pic, required, horizon, shadow == 1, dynamic)
    if pic.selected is not None:
        misses = Counter()
        for name in pic.selected:
            member = pic.member(name)
            if earliest(ledger.journal.members[member], cutoff-g(i)).test() == 0:
                _, reason, _ = member_stages(ledger, pic, member, horizon, shadow == 1, dynamic)
                misses[reason or UNKNOWN] += 1
        row["selected_misses"] = dict(misses)
    row.update(flags=flags, obstruction=cause if required and raw["received"] == 0 else
               UNKNOWN if raw["received"] == UNKNOWN else None, shadow_only=shadow,
               executed=intent.executed if intent else UNKNOWN, required=pic.required,
               intended=pic.selected, version=intent.version if intent else None,
               pts_us=g(i), event=i+1, occupied=pic.occupied, truth=pic.truth)
    if raw["on"] == 1:
        anchor = earliest(ledger.journal.members[pic.member("a")], cutoff-g(i))
        timely = anchor.test(upper=TIMELY)
        row["sync_obstruction"] = (
            None if raw["sync"] == 1 else UNKNOWN if raw["sync"] == UNKNOWN else
            "absent_anchor" if anchor.test() == 0 else
            "late_anchor" if timely == 0 and anchor.test() == 1 else
            "gap_below" if timely == 1 and raw["gap_below"] == 1 else
            "gap_above" if timely == 1 and raw["gap_above"] == 1 else UNKNOWN)
    return row


def picture_group(rows, dynamic):
    result = ref.aggregate(rows, "picture")
    primary = [r for r in rows if r["N"]]
    result["intent_label"] = LABEL
    for key in ("actual", "shadow", "intent_covered", "shadow_covered", "detail_on",
                "actual_full_on", "shadow_full_on", "actual_full_received", "shadow_full_received",
                "covered_failed_on", "covered_failed_sync", *((
                    "effective", "older", "rescue", "older_rescue", "effective_miss",
                    "effective_failed_on", "effective_failed_sync", "rescued_on", "rescued_sync")
                    if dynamic else ())):
        counts = Counter(r[key] for r in primary)
        result[key+"_known_success"] = counts[1]
        result[key+"_known_failure"] = counts[0]
        result[key+"_unknown"] = counts[UNKNOWN]
        value = result[key] = UNKNOWN if counts[UNKNOWN] else counts[1]
        result[key+"_rate"] = fraction(value, len(primary))
    result["shadow_coverage"] = fraction(result["shadow_covered"], result["shadow"])
    for field in ("obstruction", "sync_obstruction"):
        result[field] = dict(Counter(r[field] for r in primary if r.get(field)))
    if dynamic:
        names = ("intent_covered", "effective", "received", "on", "sync", "rescue", "older", "older_rescue")
        counts = Counter(tuple(r[k] for k in names) for r in primary)
        result["cross"] = [dict(zip(names, key), n=n) for key, n in counts.items()]
    return result


def buckets(ages):
    """Bins of first receipt. Keep a gap that straddles a cut unresolved."""
    deadline, observation, drain = (ages[h] for h in HORIZONS)
    if deadline == 1:
        return "by_deadline"
    if deadline == 0 and observation == 1:
        return "late_to_O"
    if observation == 0 and drain == 1:
        return "O_to_D"
    return "absent_D" if drain == 0 else UNKNOWN


def viewer(ledger, v):
    journal = ledger.journal
    pictures = [pic for pic in journal.pictures if pic.viewer == v]
    ticks = [m for m in journal.ticks if m.viewer == v]
    result = {}
    for h in HORIZONS:
        pics = [score_picture(ledger, p, h) for p in pictures]
        tr = [ref.tick(journal, m, m.pts+TIMELY if h == "deadline" else ledger.limits(0)[h])
              for m in ticks]
        groups = {}
        for name, (lo, hi) in WINDOWS.items():
            window = tr[3*lo:3*hi]
            groups[name] = dict(pictures=picture_group(pics[lo:hi], ledger.replay.wire.sub and v == 0),
                                ticks=ref.aggregate(window, "tick"),
                                anchors=ref.aggregate(window[::3], "tick"))
        result[h] = dict(pictures=pics, ticks=tr, groups=groups)
    for kind, count in (("pictures", len(pictures)), ("ticks", len(ticks))):
        for i in range(count):
            rows = {h: result[h][kind][i] for h in HORIZONS}
            for name in (("received", "full_received", "matched") if kind == "pictures" else ("received",)):
                values = {h: (r["raw"] if kind == "pictures" else r)[name] for h, r in rows.items()}
                rows["D"][name+"_arrival"] = buckets(values)
    return result


def members(ledger):
    """Retain receipt audit, including post-D validations of in-scope reads."""
    for m, k in ledger.keys.items():
        data = ledger.ages[k]
        ages = {h: earliest(data, TIMELY if h == "deadline" else ledger.limits(0)[h]-m.pts)
                for h in HORIZONS}
        yield dict(key=k, pts_us=m.pts, event=m.event, duplicates=data.duplicates,
                   effective={h: ledger.replay.work.effective.get((k, h)) for h in HORIZONS}
                   if k.viewer == 0 and k.media == "visual" and ledger.replay.wire.sub else None,
                   receipts=ledger.replay.work.rx.positive.get(k, ()),
                   audit_post_D=[r for r in data.receipts if r[0]+m.pts > ledger.limits(0)["D"]],
                   age={h: value.exact for h, value in ages.items()},
                   arrival=buckets({h: value.test() for h, value in ages.items()}),
                   presence={h: value.test() for h, value in ages.items()})
