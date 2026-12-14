"""Independent terminal evidence reducer for one binding (§4.4 grammar)."""
import re

from i1.common import D, integer, require

OPEN = {"raw", "partial", "stream", "read_at_D", "forward"}


def expand(events):
    # A racing Done is audit-only. The fixture assumes the endpoint stayed
    # alive through D, even when it omits the fence between Done and close.
    result = []
    for event in events:
        if event == "close" and "unsubscribe" in result and "D" not in result:
            result.append("D")
        result.append(event)
    return result


def terminal(route, events, count=420, *, timestamps=None, drain=D, audit=None):
    """Reduce the fixture grammar or an explicitly timestamped binding.

    Tokens alone prove only a side of the fence and sequence, except read_at_D.
    Keep the read point independently of validation and writer settlement.
    """
    require(timestamps is None or len(timestamps) == len(events), "timestamp inventory")
    require(route in ("visual", "report"), "route")
    opened, outstanding, pending, valid, suppressed = set(), set(), set(), set(), set()
    faults = []
    reads, settlements, incomplete = {}, {}, set()
    last = 0
    done = None
    closed = joined = retired = cancelled = fence = outcome = False

    def unfinished():
        return bool(outstanding or pending or done is None or len(opened) != done)

    for seq, token in enumerate(events):
        match = re.fullmatch(r"([a-zA-Z_]+)(?:\((\d+)(?:\.\.(\d+))?\))?", token)
        require(match, "terminal token")
        op, start, end = match.groups()
        k = None if start is None else int(start)
        require((op in OPEN | {"suppress","done","fin","reset","validate","report"}) ==
                (k is not None) and (op == "report") == (end is not None), "arguments")
        stamp = None if timestamps is None else integer(timestamps[seq], last)
        if stamp is not None:
            last = stamp
            if op in ("D", "read_at_D"):
                require(stamp == drain, "D marker")
            if stamp > drain and not fence:
                # Snapshot before the first post-D transition, even when no
                # explicit token separates the read from FIN or Done.
                outcome |= unfinished()
                fence = True
            elif stamp <= drain and fence and op != "D":
                faults.append("read_order" if op in ("read_at_D", "forward", "report")
                              else "fence_order")
        elif op in ("D", "read_at_D"):
            stamp = drain
        in_scope = not fence if timestamps is None else stamp <= drain
        point = (stamp, seq, in_scope)
        if op in OPEN:
            if closed or retired or k in opened or k in suppressed:
                faults.append("premature_retirement" if retired else "stream_identity")
            if (op == "stream") != (route == "report"):
                faults.append("route")
            if route == "report" and (opened or k != 0):
                faults.append("report_stream_count")
            opened.add(k)
            outstanding.add(k)
            if op in ("forward", "read_at_D"):
                reads[k] = point
                if op == "forward":
                    valid.add(k)
                else:
                    if fence and timestamps is None:
                        faults.append("read_order")
                    pending.add(k)
            elif op in ("partial", "raw"):
                incomplete.add(k)
        elif op == "suppress":
            if k in opened:
                faults.append("unintended_forward")
            suppressed.add(k)
        elif op == "report":
            if (route != "report" or closed or outstanding != {0} or k != len(valid)
                    or not k <= int(end) < count):
                faults.append("sequence")
            else:
                for j in range(k, int(end)+1):
                    reads[j] = point
                    valid.add(j)
        elif op == "validate":
            if k not in pending or joined:
                faults.append("attestation")
            else:
                pending.remove(k)
                valid.add(k)
        elif op in ("fin","reset"):
            if k not in outstanding:
                faults.append("stream_identity")
            if op == "fin" and (k in incomplete or route == "report" and len(valid) != count):
                faults.append("incomplete_fin")
            settlements[k] = (op, point)
            outstanding.discard(k)
            outcome |= op == "reset"
        elif op == "done":
            if done is not None:
                faults.append("duplicate_done")
            else:
                done = k
        elif op == "D":
            if fence:
                faults.append("duplicate_fence")
            fence = True
            outcome |= unfinished()
        elif op == "unsubscribe":
            cancelled = outcome = True
        elif op == "last_viewer_cancel":
            outcome = True  # downstream only
        elif op == "close":
            if closed or outstanding:
                faults.append("producer_close")
            if not fence and (cancelled or done is None):
                faults.append("premature_retirement")
            closed = True
        elif op == "mode_done":
            if not closed:
                faults.append("mode_before_close")
        elif op == "join":
            if not closed:
                faults.append("join_before_close")
            if pending or joined:
                faults.append("unsettled")
            joined = True
        elif op == "retire":
            if not joined or not closed or retired or (cancelled and not fence):
                faults.append("premature_retirement")
            retired = True
        elif op == "lookup_failed":
            faults.append("lookup_failed")
        elif op != "task_ok":
            raise ValueError("terminal operation")
    if timestamps is not None and not fence:
        outcome |= unfinished()
    if done is not None and done != len(opened):
        faults.append("stream_count")
    if not retired or not joined or not closed:
        faults.append("incomplete_retirement")
    credited = sum(reads[k][2] for k in valid)
    if route == "report" and (opened != {0} or credited != count):
        outcome = True
    if audit is not None:
        audit.update(reads=reads, settlements=settlements, validated=valid)
    outcome |= credited != len(valid)
    return ("FAULT" if faults else "OUTCOME" if outcome else "CLEAN"), faults, credited
