"""Transport grid, N05 writer inputs and carrier accounting. No gate authority."""
from collections import Counter, defaultdict
from dataclasses import dataclass

from i1.common import integer, require
from i2 import schema as c

GRID_US = 10_000


@dataclass(frozen=True)
class Batch:
    scheduled: int
    actual: int
    pending: int  # from Inventory.verify_pending
    rows: tuple
    cumulative: tuple
    delta: tuple
    lost: int = 0
    fence: bool = False
    valid: bool = True


def grid(t0, start, end, batches):
    """Both endpoint grids use the same absolute epoch, including setup.

    Stage branch bins until the closing batch validates. A bad batch covers
    the interval since the prior actual read, including both boundary bins.
    """
    integer(end, integer(start))
    first = -((t0-start)//GRID_US)
    last = (end-t0)//GRID_US
    slots, invalid, blocked, slips = defaultdict(list), set(), set(), {}
    prior = None
    through = start
    for b in batches:
        k, rem = divmod(b.scheduled-t0, GRID_US)
        actual = (b.actual-t0)//GRID_US
        require(b.actual >= through, "grid reversal")
        if not b.fence:
            slots[k].append(b)
            slips[k] = b.actual-b.scheduled
        staged = set()
        counts = [0]*7
        # A bad endpoint also invalidates the interval that starts there.
        if prior is not None and not previous_ok:
            invalid.update(range((through-t0)//GRID_US, actual+1))
        ok = (not b.lost and b.valid and len(b.delta) == len(b.cumulative) == 16 and
              (b.fence or (not rem and k == actual)))
        for at, poll, tag, sid, lo, hi, mask, ix in b.rows:
            ok &= at <= b.actual and (prior is None or through <= at)
            if tag == 5:
                ok &= 0 < mask < 32
                for bit in range(5):
                    counts[bit] += (mask >> bit) & 1
                counts[5] += int(mask.bit_count() > 1)
                counts[6] += 1
                if mask & 11:  # peer MAX_DATA, peer MAX_STREAM_DATA, congestion
                    staged.add((at-t0)//GRID_US)
        ok &= tuple(counts) == b.delta[:7]
        ok &= all(integer(y) == integer(x)+integer(d) for x, d, y in
                  zip(prior or (0,)*16, b.delta, b.cumulative))
        if ok:
            blocked.update(staged)
        else:
            invalid.update(range((through-t0)//GRID_US, actual+1))
            if not b.fence:
                invalid.add(k)
        prior, through, previous_ok = b.cumulative, b.actual, ok
    # An uncovered right edge cannot certify denial absence for its last bin.
    if through < end:
        invalid.update(range((through-t0)//GRID_US, last+1))
    expected = set(range(first, last+1))
    invalid.update(k for k in expected if len(slots[k]) != 1)
    valid = expected-invalid
    positive = {k for k in valid if integer(slots[k][0].pending) > 0}
    return dict(valid=valid, blocked=blocked & valid, positive=positive,
                missing=expected-valid, slips=slips,
                duplicate={k for k, values in slots.items() if len(values) > 1})


def exposures(poll_ref, poll, live, stopped, continuous):
    """stopped is the verified next progress, cancellation, terminal or seal."""
    w, at = poll.work, poll.start.at_us
    if poll.stage != "Application" or not poll.offered_B:
        return ()
    base = w.binding.session, w.binding.data_direction, w.logical.media
    out = [c.WriterExposure(*base, at, poll.end_us, live, False,
                            poll_ref, poll.accepted_B, continuous)]
    if poll.result == "pending" and stopped is not None:
        integer(stopped, poll.end_us)
        out.append(c.WriterExposure(*base, poll.end_us, stopped, live, True,
                                    poll_ref, 0, continuous))
    return tuple(out)


def exposed(rows, session, media, a, b):
    direction = "relay_to_viewer" if media == "tick" else "viewer_to_relay"
    for r in rows:
        if ((r.session, r.direction, r.media) != (session, direction, media) or
                not r.live or not r.application_poll):
            continue
        if r.blocked:
            if r.continuous and max(a, r.start_us) < min(b, r.end_us):
                return True
        elif a <= r.start_us < b or (r.accepted_B > 0 and a <= r.end_us < b):
            return True
    return False


def pressure(t0, session, relay, viewer, writers, service, queued):
    """Return separate evidence per second. W5 controls progression."""
    require(session.connection == 1, "pressure path")
    writers, service, queued = tuple(writers), tuple(service), tuple(queued)
    result = {}
    for sec in (2, 3):
        window = set(range(sec*100, sec*100+100))
        valid = window & relay["valid"] & viewer["valid"]
        positive = valid & relay["positive"]
        blocked = valid & relay["blocked"]
        streak = longest = 0
        for k in sorted(window):
            streak = streak+1 if k in positive else 0
            longest = max(longest, streak)
        a, b = t0+sec*1_000_000, t0+(sec+1)*1_000_000
        served = sum(integer(n) for at, n in service if a <= at < b)
        result[sec] = dict(covered=len(valid), positive=len(positive), blocked=len(blocked),
                           longest=longest, service_B=served,
                           pressure=longest >= 10 and bool(blocked or any(a <= at < b for at in queued)),
                           proxy=len(positive) == 100 and served >= 1615000,
                           transport=len(positive) == 100 and len(blocked) >= 50,
                           tick=exposed(writers, session, "tick", a, b),
                           report=exposed(writers, session, "report", a, b))
    return result


COUNTERS = ("sent", "read", "unread", "post", "failed", "deferred")


def socket_bins(rows, final, arm, *, timeline=None, peer=None, subtotal=None, end=None):
    """All peer bins for one socket, plus this peer's D and final rows.
    timeline and peer are independently pinned by the attempt manifest.
    """
    require(timeline and peer and subtotal and end, "missing socket cut")
    rows = tuple(rows)
    basis = integer(timeline[0]), integer(timeline[1], timeline[0]+1)
    seq = integer(end["sequence"], 1)
    require(final["inode"] == arm["inode"] and final["drops"] == arm["drops"] == 0
            and final["stopped"] is True and not any(final[x] for x in
            ("overflow", "errors", "truncated")) and arm["buffers"] == [8388608]*2, "socket fence")
    require(end["stopped"] is True and end["drops"] == 0 and end["bins"] == len(rows)
            and final["sequence"] == seq and end["peers"] == len({r["peer"] for r in rows})
            and subtotal["peer"] == peer == f'127.0.0.1:{final["port"]}'
            and final["port"] == subtotal["port"], "socket end")
    totals, cut, seen = Counter(), Counter(), set()
    for x in (end, subtotal, *rows):
        require((x["t0"], x["D"]) == basis and x["sequence"] == seq and
                x["inode"] == final["inode"] and x["at"] == final["at"], "socket timeline")
    for x in rows:
        label = x["peer"], x["bin"], x["through_D"]
        require(label not in seen and x["peer"] == f'127.0.0.1:{integer(x["port"], 1, 65535)}'
                and type(x["bin"]) is int, "socket bin identity")
        seen.add(label)
        start = x["t0"]+x["bin"]*100000
        require(type(label[2]) is bool and
                (start <= x["D"] if label[2] else start+99999 > x["D"]), "socket D bin")
        for key in COUNTERS:
            size, count, batches, segmented, short, tail = map(integer, x[key])
            multi = batches-(count-segmented)
            require((not count) == (not size) == (not batches) and count <= size and
                    (key == "failed" or size <= 65507*count) and
                    0 <= short <= multi <= segmented//2 and segmented <= count and
                    bool(multi) == bool(segmented) and (short == 0) == (tail == 0) and
                    short <= tail and size >= 2*tail+count-short, "socket segments")
            if batches == 1 and segmented:
                full = segmented-short
                require((size-tail) % full == 0 and (size-tail)//full > tail, "socket segments")
            if x["peer"] == peer:
                for j, n in enumerate(x[key]):
                    totals[key, j] += n
                    if label[2]:
                        cut[key, j] += n
    for key in COUNTERS:
        require([totals[key, i] for i in range(6)] == final[key], "socket balance")
        require([cut[key, i] for i in range(6)] == subtotal[key], "socket D balance")
    return cut


def carrier(sent, read, unread, pre_arm=(0, 0), post_cut=(0, 0), lost=(0, 0)):
    """Leg conservation in (bytes, datagrams) after a counted EAGAIN drain."""
    for column in zip(sent, read, unread, pre_arm, post_cut, lost, strict=True):
        a, b, c_, pre, post, loss = map(integer, column)
        require(a == b+c_+pre+post+loss and loss == 0, "active socket residual")
    require(len(sent) == 2, "carrier units")


def protocol(rows, udp, sent, read, server):
    """Return signed differences. A residual has no inferred packet identity."""
    initial = [(r[5], r[6]) for r in rows if r[2] == 11]
    require(len(initial) == int(server) and all(n >= 1200 and k == 1 for n, k in initial),
            "first handshake datagram")
    rx = tuple(a+b for a, b in zip(udp[2:], initial[0] if server else (0, 0), strict=True))
    return dict(initial=initial, tx_produced_minus_sent=tuple(x-y for x, y in zip(udp[:2], sent, strict=True)),
                read_minus_dispatched=tuple(x-y for x, y in zip(read, rx, strict=True)))
