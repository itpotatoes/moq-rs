"""Observed physical work by actual incarnation, alongside the logical tables."""
from collections import Counter, defaultdict
from i1.common import TIMELY
from i1.score import UNKNOWN
from i2 import schema as c
from i2.replay.evidence import ref
from .adapter import due
from .cost import path


def open_at_d(events, polls, end, fence, size):
    """Pending permission waits and in-flight calls have different lifetimes."""
    opened = [e for e in polls if e.record.stage == "Open" and e.record.start.at_us <= end]
    crossing = any(e.at_us > end for e in opened)
    if not opened or crossing:
        return False, crossing
    waiting = opened[-1]
    if waiting.record.result != "pending" or fence is not None and fence[0] <= end:
        return False, False
    # A pending open has accepted no bytes. Reconcile all abandoned ranges.
    ranges = []
    acquired = {(e.header.role, r.resource, r.charge_id, r.bytes_B) for e in events
                if isinstance((r := e.record), c.Charge) and r.action == "acquire"
                and e.at_us <= waiting.record.start.at_us}
    for e in events:
        if not waiting.at_us <= e.at_us <= end:
            continue
        r = e.record
        if isinstance(r, c.Charge) and r.action == "release" and r.resource in ("job", "writer"):
            if (e.header.role, r.resource, r.charge_id, r.bytes_B) in acquired:
                return False, False
        if isinstance(r, c.Poll) and r.result in ("reset", "cancelled", "error"):
            return False, False
        if isinstance(r, c.RangeDelta) and r.action == "abandon":
            ranges.append((r.start_B, r.end_B))
    cursor = 0
    for start, stop in sorted(ranges):
        if start <= cursor:
            cursor = max(cursor, stop)
    return size is None or cursor < size, False


def physical(ledger, complete_paths):
    """Count attempts and recorded bytes, including orphaned work.

    A request without a known authorization remains unresolved. W5 checks
    cover suppression, admission order, repeated work and unexpected data.
    Never infer a receipt or an ACK from a positive poll.
    """
    r = ledger.replay
    t, wire = r.trace, r.wire
    by_attempt = defaultdict(list)
    for cls in (c.Admission, c.Charge, c.Poll, c.RangeDelta):
        for e in t[cls]:
            by_attempt[e.record.work].append(e)
    for pairs in r.work.rx.positive.values():
        for rr, _ in pairs:
            by_attempt[rr.work]
    fences = {}
    for e in t[c.Fence]:
        b, order = e.record.binding, e.record.order
        at = (order.at_us, order.seq)
        fences[b] = min(at, fences.get(b, at))
    rows = []
    totals = defaultdict(Counter)
    for attempt, events in by_attempt.items():
        k, b = attempt.logical, attempt.binding
        hop = path(k)
        origin = t.time.t0_us+due(k)
        deadline = origin+TIMELY
        sub = wire.sub and k.viewer == 0 and k.media == "visual"
        interval = wire.intervals.get(b) if sub else None
        polls = sorted((e for e in events if isinstance(e.record, c.Poll)),
                       key=lambda e: e.record.start.seq)
        opens = [e for e in polls if e.record.result == "acquired"]
        app = [e for e in polls if e.record.stage == "Application"]
        charged = [ref(e) for e in events if isinstance(e.record, c.Charge)]
        admissions = [ref(e) for e in events if isinstance(e.record, c.Admission)]
        receipts = [rr for rr, _ in r.work.rx.positive.get(k, ()) if rr.work == attempt]
        orphan = k not in r.planned or b not in wire.bindings
        missing_permission = sub and not wire.complete
        unauthorized = []
        for e in polls:
            if sub and not missing_permission and (not interval or not interval.permits(
                    k.index, origin, t.time.drain_us, e.record.start)):
                unauthorized.append(ref(e))
        end = t.time.drain_us
        fence = fences.get(b)
        if interval and interval.end:
            fence = min(fence or interval.end, interval.end)
        outstanding, crossing = open_at_d(events, polls, end, fence, r.planned.get(k))
        accepted = sum(e.record.accepted_B for e in app)
        observed = dict(admissions=len(admissions), opens=len(opens), late_opens=sum(e.at_us > deadline for e in opens),
                        outstanding_open_D=int(outstanding), crossing_open_D=int(crossing),
                        resets=sum(e.record.stage == "Reset" for e in polls),
                        accepted_B=accepted, partial_B=accepted if 0 < accepted < r.planned.get(k, 0) else 0,
                        orphan_B=accepted if orphan else 0,
                        racing_B=sum(e.record.racing_B for e in polls),
                        crossing_B=sum(e.record.accepted_B for e in polls if e.record.crosses_D),
                        tail_B=sum(e.record.accepted_B for e in polls if e.at_us > end),
                        after_fence_B=sum(e.record.accepted_B for e in polls if interval and interval.end
                                          and e.at_us > interval.end[0]),
                        unauthorized_polls=len(unauthorized),
                        unauthorized_B=sum(e.record.accepted_B for e in polls if ref(e) in unauthorized),
                        unknown_permission_polls=len(polls) if missing_permission else 0)
        totals[hop].update(observed)
        rows.append(dict(work=attempt, orphan=orphan, interval=interval, charges=charged,
                         admissions=admissions, polls=[ref(e) for e in polls], receipts=receipts,
                         unauthorized=UNKNOWN if missing_permission else unauthorized, observed=observed))
    duplicates = sum(max(len(receipts)-1, 0) for receipts in r.work.rx.positive.values())
    return dict(attempts=rows, observed_by_path=dict(totals), complete_paths=sorted(complete_paths),
                duplicate_receipts=duplicates,
                findings=[check for check in r.checks if check.hook_id in
                          ("w5_permission", "w5_identity", "w5_duplicate", "w5_charge", "w5_admission")])
