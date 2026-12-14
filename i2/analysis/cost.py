"""Schedule attribution and actual-clock accounting stay separate.

Counts in each cell are distinct physical object attempts touching that cell.
Partial and handed_off are disjoint final states at each cut. Accepted counts
all positive Application progress, including the partial objects. A bin counts
an attempt once even if several fragments hit the bin. Never sum bin counts
to obtain unique objects. WT and MoQT bytes have their own columns.
"""
from collections import Counter, defaultdict
from dataclasses import dataclass, replace
from fractions import Fraction

from i1.common import TIMELY, digest, encode, g, integer, require
from i1.score import UNKNOWN, NAN, earliest, tail
from i2 import schema as c
from i2.replay.evidence import ref
from .adapter import HORIZONS, due
from .score import WINDOWS

STAGES = ("intended", "admitted", "opened", "accepted", "handed_off", "validated")
BIN_US = 100_000
PATHS = ("upload", "down0", "down1", "down2", "reverse0", "reverse1", "reverse2")
LIMITS = {"visual_B": 5, "opens": 5, "bases": 5, "enhancements": 5,
          "p95_B": 10, "changed_tiles": 10}


@dataclass(frozen=True)
class Reading:
    """W4 independent native observation. Deltas for counters, levels for gauges."""
    source: c.Ref
    at_us: int
    path: str
    name: str
    unit: str
    value: int
    gauge: bool = False
    series: str = "transport"
    bin_start_us: int | None = None


@dataclass(frozen=True)
class Accounting:
    # W4/W5 attest the full poll/abandon stream per path through settlement.
    # Sampling loss remains explicit even if all other evidence is available.
    complete_paths: frozenset[str] = frozenset()
    readings: tuple[Reading, ...] = ()
    complete_series: frozenset[tuple[str, str, str]] = frozenset()
    teardown_controls: frozenset[c.Ref] = frozenset()
    # Independently attested [start,end) windows, including local evidence
    # that remains usable despite a gap elsewhere in the series.
    complete_intervals: frozenset[tuple[str, str, str, int, int]] = frozenset()
    accepted_controls: tuple[tuple[c.Ref, int | tuple[tuple[c.Ref, int, int], ...]], ...] = ()


def path(k):
    if k.viewer is None:
        return "upload"
    return ("reverse" if k.media == "report" else "down")+str(k.viewer)


def picture(k):
    return k.index//3 if k.media == "tick" else k.index


def category(k):
    if k.media != "visual":
        return k.media
    return "base" if k.tier % 2 else "enhancement"


def header(offset, size):
    return min(size, max(0, 32-offset))


def epoch(delta):
    return "setup" if delta < 0 else "media" if delta < g(420) else "drain"


class Table:
    def __init__(self):
        self.counts = defaultdict(Counter)
        self.seen = set()

    def add(self, bucket, hop, kind, stage, ident, size, offset=0, app=True):
        for name in (hop, "replicas") if hop.startswith("down") else (hop,):
            key = bucket, name, kind, stage
            r = self.counts[key]
            if (key, ident) not in self.seen:
                self.seen.add((key, ident))
                r["objects"] += 1
            r["B"] += size
            if app:
                h = header(offset, size)
                r["header_B"] += h
                r["payload_B"] += size-h

    def rows(self):
        return [dict(bucket=b, path=p, kind=k, stage=s, **v)
                for (b, p, k, s), v in sorted(self.counts.items())]


def clocks(t0, end):
    return [dict(bin=n, start_us=t0+n*BIN_US, epoch=epoch(n*BIN_US))
            for n in range(-200, (end-t0)//BIN_US+1)]


def progress(ledger, key, size, abandon):
    """Physical contributions at their event clocks. Preserve partial offsets."""
    w = ledger.replay.work
    for e in w.admissions.get(key, ()):
        yield e.at_us, "admitted", e.record.work, size, 0
    for e in w.polls.get(key, ()):
        p = e.record
        ident = p.work
        if p.stage == "Open" and p.result == "acquired":
            yield e.at_us, "opened", ident, size, 0
        if p.result in ("cancelled", "reset", "error"):
            yield e.at_us, p.result, ident, 0, 0
        if not p.accepted_B:
            continue
        if p.stage == "Application":
            yield e.at_us, "accepted", ident, p.accepted_B, p.cursor_B
            if p.cursor_B+p.accepted_B == size:
                yield e.at_us, "handed_off", ident, size, 0
        elif p.stage in ("Prefix", "Framing"):
            yield e.at_us, "WT" if p.stage == "Prefix" else "MoQT", ident, p.accepted_B, 0
        if p.racing_B:
            yield e.at_us, "racing", ident, p.racing_B, 0
    for e in abandon:
        r = e.record
        yield e.at_us, "abandoned", r.work, r.end_B-r.start_B, r.start_B
    for rr, _ in w.rx.positive.get(key, ()):
        yield rr.complete_us, "validated", rr.work, size, 0


def states(events, size, limit):
    """Physical statuses as of inclusive X, with actual validation through settlement."""
    accepted = Counter()
    for stamp, stage, ident, amount, offset in events:
        if stamp > limit:
            continue
        yield stamp, stage, ident, amount, offset
        if stage == "accepted":
            accepted[ident] += amount
    for ident, amount in accepted.items():
        if 0 < amount < size:
            yield None, "partial", ident, amount, 0


def burst(series, lo, hi):
    """One entry per scheduled i. None means evidence loss, [] an observed zero."""
    sizes, tiles, bases, enhancements, opens = [], [], 0, 0, 0
    for i in range(lo, hi):
        items = series[i]
        if items is None:
            return dict.fromkeys(LIMITS, UNKNOWN)
        sizes.append(sum(b for _, b in items))
        unique = {x for x, _ in items}
        tiles.append({(x-1)//2 for x in unique})
        bases += sum(x % 2 for x in unique)
        enhancements += sum(1-x % 2 for x in unique)
        opens += len(items)
    return dict(visual_B=sum(sizes), opens=opens, bases=bases, enhancements=enhancements,
                p95_B=tail(sizes)[4], changed_tiles=sum(len(a ^ b) for a, b in zip(tiles, tiles[1:])))


def differences(left, right):
    """L1 minus BLIND. Threshold is a strict fraction of the L1 level."""
    rows = {}
    for key, percent in LIMITS.items():
        base, other = left[key], right[key]
        if UNKNOWN in (base, other):
            rows[key] = dict(L1=base, BLIND=other, signed=UNKNOWN, absolute=UNKNOWN,
                             relative=UNKNOWN, flagged=UNKNOWN)
            continue
        diff = base-other
        rows[key] = dict(L1=base, BLIND=other, signed=diff, absolute=abs(diff),
                         relative=Fraction(diff, base) if base else NAN,
                         flagged=abs(diff)*100 > percent*base)
    flags = [r["flagged"] for r in rows.values()]
    return dict(measures=rows, flagged=True if True in flags else UNKNOWN if UNKNOWN in flags else False)


def sample_digest(readings):
    """Canonical W4 handoff for one Sample. Include deltas, units and gauge semantics."""
    return digest(encode(sorted([r.path, r.name, r.unit, r.value, r.gauge] for r in readings)))


def native_window(series, lo, hi):
    values, partial = [], False
    for r in series["readings"]:
        start = r.bin_start_us
        if start is None:
            if lo <= r.at_us < hi:
                values.append(r.value)
        elif lo <= start and start+BIN_US <= hi:
            values.append(r.value)
        elif start < hi and start+BIN_US > lo:
            partial = True
    observed = (max(values) if series["gauge"] else sum(values)) if values else UNKNOWN
    covered = series["complete"] or any(a <= lo and hi <= b for a, b in series["intervals"])
    complete = covered and not partial and bool(values) and not any(
        lo <= at < hi for at in series["rejected_us"])
    return dict(observed=observed, complete=complete, value=observed if complete else UNKNOWN)


def native(ledger, accounts):
    t = ledger.replay.trace
    t0 = t.time.t0_us
    series, samples, rejected = defaultdict(list), defaultdict(list), defaultdict(list)
    seen = set()
    for r in accounts.readings:
        require(r.path in (*PATHS, "host", "relay", "proxy", "relay_to_source") and
                r.source in t.by_ref and r.source.role in t.seals and r.name and r.unit,
                "unbound native reading")
        key = r.path, r.name, r.unit
        integer(r.at_us)
        integer(r.value)
        require((key, r.source) not in seen, "duplicate native reading")
        seen.add((key, r.source))
        samples[r.source].append(r)
    for source, readings in samples.items():
        event = t.by_ref[source]
        sample = event.record
        attested = (event.producer == "W4" and isinstance(sample, c.Sample) and sample.valid
                    and sample.inventory_sha256 == sample_digest(readings))
        for r in readings:
            key = r.path, r.name, r.unit
            conn = (int(r.path[-1])+1 if r.path.startswith(("down", "reverse")) else
                    0 if r.path in ("upload", "relay_to_source") else None)
            if (attested and sample.connection == conn and event.at_us == r.at_us
                    and sample.series == r.series and type(r.gauge) is bool):
                start = sample.scheduled_us if sample.series == "socket" and conn is not None else None
                require(start is None or (start-t0) % BIN_US == 0, "socket grid")
                series[key].append(replace(r, bin_start_us=start))
            else:
                rejected[key].extend((r.at_us, event.at_us))
                if isinstance(sample, c.Sample):
                    rejected[key].append(sample.scheduled_us)
    intervals = defaultdict(list)
    for hop, name, unit, lo, hi in sorted(accounts.complete_intervals):
        require(0 <= lo < hi, "native interval")
        intervals[hop, name, unit].append((lo, hi))
    rows = []
    for key in sorted(series.keys() | accounts.complete_series | rejected.keys() | intervals.keys()):
        entries = sorted(series[key], key=lambda r: (r.at_us, r.source.role, r.source.seq))
        require(len({r.gauge for r in entries}) <= 1, "mixed deltas and gauges")
        bins = defaultdict(list)
        for r in entries:
            at = r.at_us if r.bin_start_us is None else r.bin_start_us
            bins[(at-t0)//BIN_US].append(r.value)
        gauge = entries[0].gauge if entries else None
        reduce = max if gauge else sum
        complete = key in accounts.complete_series and bool(entries) and not rejected[key]
        rows.append(dict(path=key[0], name=key[1], unit=key[2], gauge=gauge, complete=complete,
                         intervals=intervals[key], rejected_us=sorted(set(rejected[key])),
                         value=reduce(r.value for r in entries) if complete else UNKNOWN,
                         bins=[dict(bin=n, observed=reduce(values)) for n, values in bins.items()],
                         readings=entries))
    return rows


def costs(ledger, accounts=Accounting()):
    t, w = ledger.replay.trace, ledger.replay.work
    t0, drain = t.time.t0_us, t.time.drain_us
    require(accounts.complete_paths <= set(PATHS), "unknown path")
    scheduled, actual = Table(), Table()
    abandon = defaultdict(list)
    for e in t[c.RangeDelta]:
        if e.record.action == "abandon":
            abandon[e.record.work.logical].append(e)
    series = {(s, h): [[] for _ in range(420)] for s in STAGES for h in HORIZONS}
    missing = Counter()
    startup = defaultdict(Counter)
    startup_seen = set()
    for k, size in ledger.replay.planned.items():
        # PhysicalKey includes the logical opportunity. Deduplicate only
        # within it so retained memory does not multiply by panel count.
        scheduled.seen.clear()
        actual.seen.clear()
        i, hop, kind = picture(k), path(k), category(k)
        visual = k.media == "visual" and k.viewer is not None
        intent = ledger.intents[k.viewer, i] if visual else None
        wanted = k.tier in intent.layers if intent else UNKNOWN if visual else True
        complete = hop in accounts.complete_paths
        events = sorted(progress(ledger, k, size, abandon[k]), key=lambda x: x[0])
        deadline = t0+due(k)+TIMELY
        windows = [name for name, (lo, hi) in WINDOWS.items() if lo <= i < hi]
        is_sub = visual and k.viewer == 0 and ledger.replay.wire.sub
        if visual and intent and intent.decision:
            decision_bin = (intent.decision.at_us-t0)//BIN_US
            if wanted or not is_sub:
                actual.add(decision_bin, hop, kind, "intended" if wanted else "suppressed", k, size)
        partials = defaultdict(list)
        for at, stage, ident, amount, offset in events:
            app = stage not in ("WT", "MoQT", "racing")
            actual.add((at-t0)//BIN_US, hop, kind, stage, ident, amount, offset, app)
            if at > drain:
                actual.add((at-t0)//BIN_US, hop, kind, "post_D_"+stage, ident, amount, offset, app)
            if stage == "accepted":
                partials[ident].append((at, amount, offset))
            if stage == "accepted" and at > deadline:
                actual.add((at-t0)//BIN_US, hop, kind, "delayed", ident, amount, offset)
        for ident, fragments in partials.items():
            if sum(n for _, n, _ in fragments) < size:
                for at, n, offset in fragments:
                    actual.add((at-t0)//BIN_US, hop, kind, "partial", ident, n, offset)
        for h, limit in (("deadline", deadline), ("O", t.time.observation_us), ("D", drain)):
            observed = earliest(ledger.ages[k], limit-t0-due(k)).test()
            batch = list(states(events, size, limit))
            batch.append((None, "planned", k, size, 0))
            if wanted == UNKNOWN:
                for name in windows:
                    missing[hop, h, name, "intent"] += 1
            elif wanted:
                batch.append((None, "intended", k, size, 0))
                if intent and intent.shadow_only:
                    batch.append((None, "shadow", k, size, 0))
            elif not is_sub and not intent.shadow_only:
                batch.append((None, "suppressed", k, size, 0))
            if observed == UNKNOWN:
                for name in windows:
                    missing[hop, h, name, "receipt"] += 1
            if not complete:
                for name in windows:
                    missing[hop, h, name, "physical"] += 1
            by_stage = Counter()
            for at, stage, ident, amount, offset in batch:
                app = stage not in ("WT", "MoQT", "racing")
                tags = [stage]
                if stage == "accepted":
                    if at > deadline:
                        tags.append("delayed")
                    if observed == 0 and h == "D":
                        tags.append("accepted_without_D_receipt")
                    if visual and wanted is False:
                        tags.append("outside_intent")
                    if visual and not ledger.inputs.truth[k.viewer][i] >> ((k.tier-1)//2) & 1:
                        tags.append("outside_truth")
                for tag in tags:
                    for name in windows:
                        scheduled.add((name, h), hop, kind, tag, ident, amount, offset, app)
                    if i < 30 and h == "D":
                        startup[hop, i][kind+"_"+tag+"_B"] += amount
                        if (ident, tag) not in startup_seen:
                            startup[hop, i][kind+"_"+tag+"_objects"] += 1
                            startup_seen.add((ident, tag))
                if stage in STAGES:
                    by_stage[stage, ident] += amount
            if visual and k.viewer == 0:
                for stage in STAGES:
                    seq = series[stage, h]
                    known = (wanted != UNKNOWN if stage == "intended" else
                             observed != UNKNOWN if stage == "validated" else complete)
                    if not known:
                        seq[i] = None
                    elif seq[i] is not None:
                        seq[i].extend((k.tier, amount) for (s, _), amount in by_stage.items() if s == stage)
    for e in t[c.Generation]:
        r = e.record
        k = r.schedule.key
        if r.generated_us is not None and k in ledger.replay.planned:
            actual.add((e.at_us-t0)//BIN_US, path(k), category(k), "generated", k,
                       ledger.replay.planned[k])
    controls = []
    accepted = dict(accounts.accepted_controls)
    for e in t[c.Control]:
        r = e.record
        if r.stage == "encoded" or r.stage in ("encode_failed", "enqueue_failed") and ref(e) in accepted:
            conn = r.reference.session.connection
            direction = ("reverse" if r.reference.sender == "viewer_to_relay" else "down")+str(conn-1) if conn else (
                "relay_to_source" if r.reference.sender == "relay_to_source" else "upload")
            actual.add((e.at_us-t0)//BIN_US, direction, "control", r.action, ref(e), r.wire_B, app=False)
            parts = accepted.get(ref(e))
            if parts is not None:
                # Older component ledgers supplied only the final count.
                if type(parts) is int:
                    parts = ((ref(e), e.at_us, parts),)
                size = integer(sum(x[2] for x in parts), 0, r.wire_B)
                for source, at, amount in parts:
                    require(source.role == ref(e).role and at <= e.at_us, "control progress time")
                    actual.add((at-t0)//BIN_US, direction, "control", "accepted_"+r.action,
                               ref(e), integer(amount), app=False)
                if size < r.wire_B:
                    actual.add((e.at_us-t0)//BIN_US, direction, "control", "unsent_"+r.action,
                               ref(e), r.wire_B-size, app=False)
            i = r.target
            setup = (r.action in ("setup", "namespace") or i is None and r.action == "publish" or
                     i == 0 and r.action in ("add", "publish", "ok", "error"))
            phase = ("teardown" if ref(e) in accounts.teardown_controls else "setup" if setup else
                     "unassigned" if i is None else "media")
            item = dict(path=direction, kind="control", stage=r.action, target=i, phase=phase,
                        source=ref(e), objects=1, B=r.wire_B, accepted_B=None)
            deadline = t0+g(i)+TIMELY if i is not None else None
            for h, limit in (("deadline", deadline), ("O", t.time.observation_us), ("D", drain)):
                if limit is None:
                    continue
                if parts is not None:
                    item["accepted_B"] = sum(b for _, at, b in parts if at <= limit)
                if e.at_us > limit and not item["accepted_B"]:
                    continue
                item["B"] = r.wire_B if e.at_us <= limit else 0
                item["objects"] = int(e.at_us <= limit)
                if phase != "media":
                    controls.append(dict(item, bucket=(phase, h)))
                    continue
                for name, (lo, hi) in WINDOWS.items():
                    if lo <= i < hi:
                        controls.append(dict(item, bucket=(name, h)))
                if i < 30 and h == "D":
                    startup[direction, i]["control_"+r.action+"_objects"] += 1
                    startup[direction, i]["control_"+r.action+"_B"] += r.wire_B
    for e in t[c.Datagram]:
        r = e.record
        if r.stage == "media":
            actual.add((e.at_us-t0)//BIN_US, "proxy_"+r.direction, "UDP", r.action,
                       ref(e), r.bytes_B, app=False)
    end = max([drain, *(s.through_us for s in t.seals.values())])
    # A malformed outlier must not allocate an unbounded grid. Keep its
    # sparse observations and clock, even after the registered hard reap.
    end = min(end, t0+25_000_000)
    panels = {name: {stage+"."+h: burst(seq, *WINDOWS[name]) for (stage, h), seq in series.items()}
              for name in ("post_warm", "middle")}
    return dict(observation="sparse observed totals, zeros require complete evidence",
                scheduled=scheduled.rows()+controls, actual=actual.rows(), grid=clocks(t0, end),
                complete_paths=sorted(accounts.complete_paths), unknown=[
                    dict(path=p, horizon=h, window=name, evidence=kind, n=n)
                    for (p, h, name, kind), n in sorted(missing.items())],
                balance=panels, native=native(ledger, accounts),
                startup=[dict(path=p, i=i, **startup[p, i]) for p in PATHS for i in range(30)],
                cuts=[e.record for e in t[c.DCut]], peaks=[
                    dict(role=r, resource=k, peak_B=n) for (r, k), n in sorted(w.peaks.items())])
