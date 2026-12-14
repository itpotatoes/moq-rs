"""Independent integer reductions on events, with half-open offsets and times."""
from collections import Counter, defaultdict
from itertools import groupby

from i1.common import integer, require, g, u
from i1.schema import LIMITS as L


def tails(values, expected=None):
    data = sorted(values)
    n = len(data)
    expected = n if expected is None else integer(expected, n)

    def q(p):
        return data[(n*p+99)//100-1] if n else None
    return dict(n=n, missing=expected-n, p50=q(50), p99=q(99), maximum=q(100))


def boundary(inputs, drops, outputs, post, reads, unread, losses, sealed):
    for x in inputs, drops, outputs, post, reads, unread, losses:
        integer(x)
    residual = outputs-post-reads-unread-losses
    fault = losses or inputs != outputs+drops or post > outputs or sealed and residual
    return dict(active_residual_B=residual, result="fault" if fault else "pass" if sealed else "unknown")


def segments(length, size):
    integer(length, 1)
    if not size:
        return (length,)
    full, last = divmod(length, integer(size, 1))
    return (size,)*full+((last,) if last else ())


def carrier(offers, reads, before, after, armed, cutoff, unread):
    """Fenced datagrams on one leg. Ordering keys are (time, tie sequence)."""
    require(armed <= cutoff and before[0] == after[0] and after[1] >= before[1], "identity/wrap")
    counts = Counter()
    sent = set()
    available = defaultdict(list)
    for stamp, identity, length, size, result in offers:
        require(result in ("sent", "pending", "failed"), "socket offer")
        counts[result+"_batches"] += 1
        if result != "sent":
            counts[result+"_B"] += length
            continue
        require(identity not in sent, "duplicate send")
        sent.add(identity)
        bucket = "pre" if stamp < armed else "post" if stamp >= cutoff else "active"
        counts[bucket+"_B"] += length
        for part in segments(length, size):
            counts[bucket] += 1
            available[bucket, part].append(stamp)
    for stamp, length, size, earlier, truncated in reads:
        require(not truncated and armed <= stamp < cutoff, "read")
        for part in segments(length, size):
            candidates = available["pre" if earlier else "active", part]
            require(candidates and candidates.pop(0) <= stamp, "unbacked read")
        bucket = "delayed" if earlier else "reads"
        counts[bucket+"_B"] += length
        counts[bucket] += len(segments(length, size))
    for part in unread:
        require(available["active", part], "unread inventory")
        available["active", part].pop()
    require(before[1] == after[1], "kernel loss")
    require(counts["active_B"] == counts["reads_B"]+sum(unread)
            and counts["active"] == counts["reads"]+len(unread), "carrier residual")
    return counts


UNIT = 8000000


def deadline(t, rate, credit, head, edges=(), props=()):
    """credit in bit-microseconds. Edge tuples are (time, new rate)."""
    choices = [(t+10000, 3, "idle" if not head and not props else "housekeeping")]
    if edges:
        choices.append((edges[0][0], 0, "edge"))
    choices.extend((p, 2, "prop") for p in props)
    eligible = None
    if head:
        cursor = t
        for edge, new in edges:
            require(edge >= cursor, "edge order")
            if credit+(edge-cursor)*rate >= head*UNIT:
                break
            credit += (edge-cursor)*rate
            rate, cursor = new, edge
        eligible = cursor+(max(0, head*UNIT-credit)+rate-1)//rate
        choices.append((eligible, 1, "service"))
    wake, _, kind = min(choices)
    return eligible, wake, kind


def proxy(rate, credit, head, edge, prop, request, returned, service):
    edges = [] if edge is None else [(edge, 66000000)]
    eligible, wake, kind = deadline(0, rate, credit*UNIT, head, edges, [] if prop is None else [prop])
    lag = None if service is None else service-eligible
    slip = returned-request
    fault = wake != request or slip < 0 or (head is None) != (service is None)
    fault |= kind != "idle" and slip > 5000 or lag is not None and (not 0 <= lag <= 5000 or service > 20000)
    result = "fault" if fault else "diagnostic" if kind == "idle" and slip > 20000 else "pass"
    return dict(eligible=eligible, wake=wake, kind=kind, lag=lag, result=result)


def proxy_replay(events, edges, initial=66000000):
    """Replay a downlink on absolute offsets from bind. Reject missing or delayed work."""
    from collections import deque
    queue, prop, reverse = deque(), deque(), deque()
    rows = Counter()
    arrivals = set()
    timers, lags, excess, idle = [], [], [], []
    last_event = 0
    credit, rate, t, seq, queued = 4096*UNIT, initial, 0, -1, 0
    previous = last_send = first_after_edge = poll = None
    edges = list(edges)
    due = None
    for at, order, kind, data in events:
        require(at >= last_event and order > seq, "proxy order")
        last_event = at
        require(poll is None or kind in ("timer","interrupt","early"), "operation during poll")
        edge_due = bool(edges and edges[0][0] <= at)
        require((kind == "edge") == edge_due or edge_due and kind in ("timer", "interrupt", "early"), "unexpected edge")
        while edge_due and kind == "edge":
            when, rate_after = edges[0]
            require(kind == "edge" and data == rate_after and at-when <= 5000, "edge")
            credit = min(4096*UNIT, credit+(when-t)*rate)
            t, rate = when, rate_after
            edges.pop(0)
            if queue:
                first_after_edge = when
            break
        if edge_due and kind != "edge":
            require(poll is not None, "late edge without wake")
            wake, cause = poll
            if kind == "timer":
                require(at >= wake, "timer")
                timers.append(at-wake)
            poll = None
            seq = order
            continue
        credit = min(4096*UNIT, credit+(at-t)*rate)
        t, seq = at, order
        if kind == "edge":
            require(data == rate and at == t, "rate")
        elif kind == "reverse_input":
            packet, length = data
            integer(length,1,4096)
            require(("up",packet) not in arrivals,"duplicate proxy packet")
            arrivals.add(("up",packet))
            reverse.append((packet,at+10000))
        elif kind == "reverse_send":
            require(reverse and reverse[0][0] == data and reverse[0][1] <= at <= reverse[0][1]+20000,"propagation")
            reverse.popleft()
        elif kind == "input":
            packet, length, drop = data
            require(packet not in arrivals, "duplicate proxy packet")
            arrivals.add(packet)
            integer(length, 1, 4096)
            require(drop == (queued+length > 85000), "drop")
            rows["inputs"] += length
            rows["input_n"] += 1
            if drop:
                rows["drops"] += length
                rows["drop_n"] += 1
            else:
                queue.append((packet, length, at))
                queued += length
        elif kind == "service":
            require(queue,"empty service")
            packet, length, receipt = queue.popleft()
            require(packet == data and credit >= length*UNIT and due is not None, "FIFO/credit")
            require(at >= due and at-max(previous or 0, receipt) <= 20000, "service gap")
            require(first_after_edge is None or at-first_after_edge <= 5000, "edge service")
            first_after_edge = None
            lags.append(at-due)
            credit -= length*UNIT
            previous = at
            prop.append((packet, length, receipt, at+10000))
            require(len(prop) <= 16384 and sum(v[1] for v in prop) <= 16*1024**2, "propagation cap")
            queued -= length
            rows["service"] += length
            due = None
        elif kind == "send":
            require(prop,"empty send")
            packet, length, receipt, target = prop.popleft()
            require(data == packet and at >= target and at-max(last_send or 0, receipt+10000) <= 20000, "propagation")
            last_send = at
            excess.append(at-target)
            rows["out"] += length
            rows["out_n"] += 1
        elif kind == "poll":
            _, wake, cause = deadline(at, rate, credit, queue[0][1] if queue else None, edges, ([prop[0][3]] if prop else [])+([reverse[0][1]] if reverse else []))
            require(poll is None and wake == data and wake > at, "poll deadline")
            poll = wake, cause
        elif kind in ("timer", "interrupt", "early"):
            require(poll is not None, "poll pair")
            wake, cause = poll
            if kind == "timer":
                require(at >= wake, "early timer")
                (idle if cause=="idle" else timers).append(at-wake)
            poll = None
        else:
            raise ValueError("proxy event")
        if queue and due is None:
            due = deadline(t, rate, credit, queue[0][1], edges)[0]
    require(not edges and not queue and not reverse and not prop and poll is None and rows["inputs"] == rows["drops"]+rows["out"], "unresolved")
    for series in timers, lags, excess:
        require(not series or tails(series)["p99"] <= 5000 and max(series) <= 20000, "active bound")
    return rows, [tails(x) for x in (timers, lags, excess, idle)]


def ranges(text):
    if text == "-":
        return set()
    out = set()
    for segment in text.split("|"):
        ends = [int(s) for s in segment.split("-")]
        require(len(ends) <= 2 and 0 <= ends[0] <= ends[-1] < 262144, "range")
        out.update(range(ends[0], ends[-1]+1))
    return out


def pending(offered, accepted, transmitted, retry, ack, reset):
    require(0 <= transmitted <= accepted <= offered and all(0 <= x < transmitted for x in retry | ack), "offset")
    w, q, r = (0, 0, 0) if reset else (offered-accepted, accepted-transmitted, len(retry-ack))
    return dict(writer=w, unsent=q, retry=r, pending=w+q+r)


def window(valid, positive, cc, conn, stream, queue, service):
    require((valid | positive | cc | conn | stream | queue) <= set(range(100)), "grid")
    hits = positive & valid
    run = max((len(list(xs)) for yes, xs in groupby(i in hits for i in range(100)) if yes), default=0)
    blocks = len(valid & (cc | conn | stream))
    return dict(n=len(valid), run=run, blocks=blocks, pressure=int(run >= 10 and bool(queue or blocks)),
                proxy=int(len(hits) == 100 and service >= 1615000),
                transport=int(len(hits) == 100 and blocks >= 50))


def grid(second, samples, denials, queued, services):
    start = second*1000000
    bins = defaultdict(list)
    for scheduled, actual, value, complete in samples:
        if start <= scheduled < start+1000000:
            require(scheduled % 10000 == 0, "alignment")
            bins[(scheduled-start)//10000].append((value, complete and scheduled <= actual < scheduled+10000))
    valid = {i for i, values in bins.items() if len(values) == 1 and values[0][1]}
    positive = {i for i in valid if bins[i][0][0] > 0}

    def index(at):
        return (at-start)//10000
    blocks = {index(at) for at, causes in denials if set(causes) & {"cc", "conn", "stream"} and 0 <= index(at) < 100}
    queue = {index(at) for at, size in queued if size > 0 and 0 <= index(at) < 100}
    service = sum(size for at, size in services if 0 <= index(at) < 100)
    return dict(**window(valid, positive, blocks, set(), set(), queue, service),
                positive=len(positive), service_B=service, skipped=sorted(set(range(100))-valid))


def union_us(intervals):
    total = right = 0
    for a, b in sorted(intervals):
        require(0 <= a <= b, "wait")
        total += max(0, b-max(a, right))
        right = max(right, b)
    return total


def exposure(kind, second, polls, terminal, receipts, covered, stats):
    """Per single bound stream. Poll tuple is (j,start,end,cursor,offered,accepted,pending)."""
    require(kind in ("tick", "report"), "writer")
    from i1.common import tick_size
    size = tick_size if kind == "tick" else lambda _: 32
    schedule, n = (u, 360) if kind == "tick" else (g, 120)
    a = second*1000000
    b = a+1000000
    cohort = {j for j in range(n) if a <= schedule(j) < b}
    work, seen, blocked = set(), set(), set()
    first, retries, writes, waits, full = [], [], [], [], []
    pending_at = None
    cursor = total = previous = 0
    last = -1

    def clip(j, at, end):
        if max(at, a) < min(end, b):
            work.add(j)
            blocked.add(j)
            waits.append((max(at, a), min(end, b)))
            full.append((at, end))

    for poll in polls:
        j, start, end, offset, offered, accepted, waiting = poll[:7]
        live = poll[7] if len(poll)>7 else bool(waiting or accepted)
        require(last <= j < n and start >= max(previous, schedule(j)) and start <= end <= terminal
                and offered > 0 and 0 <= accepted <= offered and not (waiting and accepted), "poll")
        if j != last:
            require(pending_at is None and j == last+1 and (last < 0 or cursor == size(last)), "writer order")
            cursor = 0
        require(offset == cursor and offset+offered <= size(j), "cursor")
        if pending_at is not None and not waiting:
            clip(j, pending_at, end)
            pending_at = None
        if live and waiting and pending_at is None:
            pending_at = end
        if live and a <= start < b:
            (retries if j in seen else first).append(j)
            work.add(j)
        if accepted and a <= end < b:
            total += accepted
            writes.append(j)
            work.add(j)
        seen.add(j)
        last, previous, cursor = j, end, cursor+accepted
    if pending_at is not None:
        clip(last, pending_at, terminal)

    def labels(which, horizon):
        return {j: "valid" if j in receipts and receipts[j] <= horizon else
                ("not_observed_by_cutoff" if covered=="live" else "absent") if covered else "unknown" for j in sorted(which)}

    witness = bool(work) if covered or work else None
    result = dict(scheduled=sorted(cohort), work=sorted(work), carry=sorted(work-cohort),
                  first=first, retries=retries, writes=writes, accepted_B=total,
                  blocked=sorted(blocked), waits=waits, full_waits=full, wait_us=union_us(waits),
                  exposed=witness, claim=bool(witness and stats["pressure"] and (stats["proxy"] or stats["transport"])))
    for label, group in (("cohort", cohort), ("active", work)):
        result[label] = {h: labels(group, limit) for h, limit in (("O", 4700000), ("D", 7000000))}
    return result


def pressure_seconds(samples, denials, queue, serviced, tick_stream, report_stream):
    """Combine witnesses only within a single second on the measured pair of endpoints."""
    require(tick_stream["connection"] == report_stream["connection"] == 1, "pressure connection")
    results = {}
    for sec in (0, 1, 2, 3):
        stats = grid(sec, samples, denials, queue, serviced)
        def writer(data, kind):
            def reduce(polls):
                return exposure(kind, sec, polls, data["end"], data["receipts"], data["covered"], stats)
            prefix=[]
            def checked():
                for poll in data["polls"]:
                    yield poll
                    prefix.append(poll)
            try:
                row=reduce(checked())
            except (ValueError,TypeError,KeyError,IndexError) as exc:
                if "diagnostics" not in data:
                    raise
                # No later poll can precede the validated prefix's end or
                # the next object's scheduled instant.
                through=0
                if prefix:
                    from i1.common import tick_size
                    j,_,end,offset,_,accepted=prefix[-1][:6]
                    done=offset+accepted==(tick_size(j) if kind=="tick" else 32)
                    through=max(end,(u if kind=="tick" else g)(j+int(done)))
                if through>=(sec+1)*1000000:
                    row=reduce(prefix)
                else:
                    row=reduce([])
                    row.update(sequence_error=str(exc),exposed=None)
                    data["diagnostics"].append((data["scope"],sec,str(exc)))
            row["reason"] = data.get("reason")
            row["continuous"] = (sec not in data.get("unproved",()) and "sequence_error" not in row and
                                 data.get("writer_through",-1) >= min(data["end"],(sec+1)*1000000))
            if not row["continuous"] and "diagnostics" in data:
                row.update(exposed=None,reason="writer interval unproved")
                data["diagnostics"].append((data["scope"],sec,row["reason"]))
            row["claim"] &= row["continuous"]
            return row
        tick = writer(tick_stream, "tick")
        report = writer(report_stream, "report")
        results[sec] = dict(stats=stats, tick=tick, report=report,
                            exercise=sec >= 2 and tick["claim"] and report["claim"])
        results[sec]["label"]=("observed saturation and exposure" if results[sec]["exercise"]
                               else "offered load, saturation or exposure unverified")
    return results, any(row["exercise"] for row in results.values())


def fallback(viewer, pictures, rows, snapshots, score, telemetry):
    """Keep startup in full. Unknown inputs remain null in the per-picture rows."""
    grouped = defaultdict(list)
    for row in rows:
        conn, alias, group, _ = row["key"]
        if conn == viewer+1 and 0 < alias < 66:
            grouped[group].append(row)
    values = []
    live = None
    stale = 0
    for p in pictures:
        if p["viewer"] != viewer:
            continue
        i = p["index"]
        snap = snapshots.get((viewer, i), {})
        if live is None and snap.get("winner") is not None:
            live = i
        if i >= 30:
            stale += int(snap.get("reason") == "stale")
            continue
        objects = grouped[i]
        selected = [m for m in objects if m.get("selected") is True]
        ingress = [m["ingress"] for m in objects if m.get("ingress") is not None]
        metrics = score.get(i, {})
        values.append(dict(index=i, phase=p["row"], occupied=p["occupied"], reason=snap.get("reason"),
                           selection=snap.get("layers"), decision=snap.get("freeze"),
                           bytes=sum(m["size"] for m in selected) if "layers" in snap else None,
                           opens=sum("opened" in m for m in objects),
                           ingress=(min(ingress), max(ingress)) if ingress else None,
                           join=next((m["join"] for m in objects if m.get("join") is not None), None),
                           required=metrics.get("P"), full=metrics.get("F"), tick=metrics.get("A"),
                           telemetry=telemetry.get(i)))
    require([p["index"] for p in values] == list(range(30)), "startup inventory")
    subtotals = []
    for a, b in ((0, 3), (3, 15), (15, 30)):
        group = values[a:b]
        subtotals.append(dict(start=a, end=b, n=b-a, opens=sum(p["opens"] for p in group),
                              bytes=None if any(p["bytes"] is None for p in group) else sum(p["bytes"] for p in group)))
    return dict(startup=values, subtotals=subtotals, first_live=live, later_stale=stale)


def link_inventory(ctx, issues):
    """Read shaped-path events in tie order. The reverse FIFO has propagation only."""
    from collections import deque
    from i1.records import iterate
    path = ctx.directory/"proxy"
    if ctx.profile != "step":
        return {}
    reverse = deque()
    up = Counter()
    sockets = {}
    complete = False
    slip = []
    queue_samples, serviced, sizes, drops = [], [], {}, []
    backlog = 0
    def events():
        nonlocal complete, backlog
        source = iterate(path, ctx.run, "proxy")
        previous = ctx.t0_us-20000000
        while True:
            try:
                seq, at, kind, scope, data = next(source)
            except StopIteration as stopped:
                seal = stopped.value
                complete = seal["through"] >= ctx.t0_us+(7000000 if ctx.kind == "pressure" else 17000000)
                if any(seal["balances"].values()):
                    issues.add("proxy", at if "at" in locals() else None, "fault", "proxy leak")
                return
            if scope != "proxy" or at < previous:
                issues.add("proxy", at, "fault", "proxy time")
            previous = at
            if kind == "socket":
                if "direction" in data:
                    direction=data["direction"]
                    require(direction in ("up","down") and direction not in sockets,"socket direction")
                    sockets[direction]=data
                if data["drops"] or data["truncated"]:
                    issues.add("proxy", at, "fault", "socket")
                continue
            action, item = data["action"], data["data"]
            if (action in ("input", "send")) != (kind == "datagram"):
                issues.add("proxy", at, "fault", "proxy quota class")
            if data["direction"] == "down":
                if action=="input" and item[2]:
                    drops.append((at-ctx.t0_us,item[1]))
                if action == "input" and not item[2]:
                    sizes[item[0]] = item[1]
                    backlog += item[1]
                    queue_samples.append((at-ctx.t0_us,backlog))
                elif action == "service":
                    size = sizes.pop(item,0)
                    backlog -= size
                    serviced.append((at-ctx.t0_us,size))
                yield at, seq, action, item
            elif data["direction"] == "up" and action == "input":
                yield at, seq, "reverse_input", item
                packet, n = item
                reverse.append((packet, at, integer(n, 1, 4096)))
                up["in"] += n
                up["input_n"] += 1
                if len(reverse) > 16384 or up["in"]-up["out"] > 16*1024**2:
                    issues.add("proxy", at, "fault", "reverse capacity")
            elif data["direction"] == "up" and action == "send":
                yield at, seq, "reverse_send", item
                packet, t, n = reverse.popleft()
                up["out"] += n
                up["out_n"] += 1
                slip.append(at-t-10000)
                if item != packet or not 0 <= slip[-1] <= 20000:
                    issues.add("proxy", at, "fault", "reverse propagation")
            else:
                issues.add("proxy", at, "gap", "proxy schema")
    pressure = ctx.kind == "pressure"
    stream = events()
    edges = [] if pressure else [(ctx.t0_us+3000000, 13600000), (ctx.t0_us+9000000, 66000000)]
    try:
        down, series = proxy_replay(stream, edges, 13600000 if pressure else 66000000)
        if not complete:
            issues.add("proxy", None, "gap", "proxy coverage")
        if reverse or up["in"] != up["out"] or slip and tails(slip)["p99"] > 5000:
            issues.add("proxy", None, "fault", "reverse balance")
        if down["drops"]:
            issues.add("proxy", None, "service", "tail drop")
        if not series[0]["n"]:
            issues.add("proxy", None, "required", "timer exercise")
        return dict(down=dict(down), up=dict(up), sockets=sockets, edges=len(edges), active=series[:3], idle=series[3], reverse=tails(slip), queue=queue_samples, serviced=serviced, drops=drops)
    except (OSError, TypeError, KeyError, IndexError, ValueError) as exc:
        # A reducer failure must not prevent the independent chain/footer check.
        try:
            for _ in stream:
                pass
        except (OSError, TypeError, KeyError, IndexError, ValueError):
            pass
        if not complete:
            issues.add("proxy",None,"gap","proxy continuity")
        severity = "fault" if complete and str(exc)=="unresolved" or complete and str(exc) in {"empty send","empty service"} or str(exc) in {"integer outside 1..4096","operation during poll","proxy order", "edge", "unexpected edge", "duplicate proxy packet",
                    "drop", "FIFO/credit", "service gap", "edge service", "propagation", "propagation cap",
                    "poll deadline", "early timer", "active bound"} else "gap"
        issues.add("proxy", None, severity, str(exc))
        return {}
