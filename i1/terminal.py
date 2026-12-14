"""Independent terminal evidence reducer for one binding (§4.4 grammar)."""
import re

from i1.common import require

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


def terminal(route, events, count=420):
    require(route in ("visual", "report"), "route")
    opened, outstanding, pending, valid, suppressed = set(), set(), set(), set(), set()
    faults = []
    done = None
    closed = joined = retired = cancelled = fence = outcome = False
    for token in events:
        match = re.fullmatch(r"([a-zA-Z_]+)(?:\((\d+)(?:\.\.(\d+))?\))?", token)
        require(match, "terminal token")
        op, start, end = match.groups()
        k = None if start is None else int(start)
        require((op in OPEN | {"suppress","done","fin","reset","validate","report"}) ==
                (k is not None) and (op == "report") == (end is not None), "arguments")
        if op in OPEN:
            if closed or retired or k in opened or k in suppressed:
                faults.append("premature_retirement" if retired else "stream_identity")
            if (op == "stream") != (route == "report"):
                faults.append("route")
            opened.add(k)
            outstanding.add(k)
            if op == "forward":
                valid.add(k)
            elif op == "read_at_D":
                pending.add(k)
        elif op == "suppress":
            if k in opened:
                faults.append("unintended_forward")
            suppressed.add(k)
        elif op == "report":
            if (route != "report" or closed or outstanding != {0} or k != len(valid)
                    or not k <= int(end) < count):
                faults.append("sequence")
            else:
                valid.update(range(k, int(end)+1))
        elif op == "validate":
            if k not in pending or joined:
                faults.append("attestation")
            else:
                pending.remove(k)
                valid.add(k)
        elif op in ("fin","reset"):
            if k not in outstanding:
                faults.append("stream_identity")
            outstanding.discard(k)
            outcome |= op == "reset"
        elif op == "done":
            if done is not None:
                faults.append("duplicate_done")
            else:
                done = k
        elif op == "D":
            fence = True
            outcome |= bool(outstanding or pending or done is None or len(opened) != done)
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
    if done is not None and done != len(opened):
        faults.append("stream_count")
    if not retired or not joined or not closed:
        faults.append("incomplete_retirement")
    if route == "report" and len(valid) != count:
        outcome = True
    return ("FAULT" if faults else "OUTCOME" if outcome else "CLEAN"), faults, len(valid)
