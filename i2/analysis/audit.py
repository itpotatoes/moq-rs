"""Observed physical work by actual incarnation, alongside the logical tables."""
from collections import Counter, defaultdict
from i1.common import TIMELY
from i1.score import UNKNOWN
from i2 import schema as c
from i2.replay.evidence import ref
from .adapter import due
from .cost import path


def physical(ledger, complete_paths):
    """Count attempts and recorded bytes, including orphaned work.

    A request without a known authorization remains unresolved. W5 checks
    cover suppression, admission order, repeated work and unexpected data.
    Never infer a receipt or an ACK from a positive poll.
    """
    r = ledger.replay
    t, wire = r.trace, r.wire
    by_attempt = defaultdict(list)
    for cls in (c.Admission, c.Charge, c.Poll):
        for e in t[cls]:
            by_attempt[e.record.work].append(e)
    for pairs in r.work.rx.positive.values():
        for rr, _ in pairs:
            by_attempt[rr.work]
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
        missing_permission = sub and not interval and not wire.complete
        unauthorized = []
        for e in polls:
            if sub and not missing_permission and (not interval or not interval.permits(
                    k.index, origin, t.time.drain_us, e.record.start)):
                unauthorized.append(ref(e))
        end = t.time.drain_us
        pending = [e for e in polls if e.record.stage == "Open" and e.record.start.at_us <= end]
        outstanding = bool(pending and (pending[-1].at_us > end or pending[-1].record.result == "pending"))
        accepted = sum(e.record.accepted_B for e in app)
        observed = dict(admissions=len(admissions), opens=len(opens), late_opens=sum(e.at_us > deadline for e in opens),
                        outstanding_open_D=int(outstanding), resets=sum(e.record.stage == "Reset" for e in polls),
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
