"""Reconstruct the W4 and W6 inputs to one replay from sealed attempt bytes."""
from collections import defaultdict
from dataclasses import replace

from i1.common import decode, digest, encode, integer, require
from i1.launch import load
from i2 import integration, plan, schema as c
from i2.capture import receiver
from i2.capture.integrate import Capture
from i2.link import media
from i2.link.verify import verify_stage
from i2.replay.evidence import path, ref
from . import coverage, records


class RetainedCapture(Capture):
    """Issue a disposal certification only after MeterLog replay and settlement."""
    def meter(self, role, n, **kwargs):
        # An independently observed closed admission fence can precede
        # disposal and D. Never use the generation stamp as a meter bound.
        terminal, _ = coverage.terminal(role, self.links[role, n], (n,))
        refs = kwargs["witnesses"]
        if terminal is not None:
            kwargs["witnesses"] = dict(refs, irreversible_us=terminal)
        log, inv, grid, result = super().meter(role, n, **kwargs)
        if result is not None:
            event = self.rows[role][-1]
            disposal = event.record.transport_disposal
            require(self.native_ref[disposal] == log.disposal.ref, "disposal provenance")
            if result["status"] == "settled":
                self.cert["transport_disposal"].add(disposal)
            # The independently observed final socket fence can follow disposal.
            # Date the derivative settlement at the last prerequisite, without
            # moving the transport stop, D inventory, or any underlying row.
            at = max(event.at_us, *(self.witness_times[r] for r in refs.values()))
            require(at <= self.sources[role].seal["through"], "settlement outside seal")
            self.rows[role][-1] = replace(event, at_us=at)
        return log, inv, grid, result


def endpoints(cap, scheduled):
    """Use every W1 non-picture key and the complete native incarnation set."""
    members, groups, permissions = defaultdict(list), defaultdict(list), {}
    for b in cap.bindings.values():
        members[b.session.connection, b.data_direction, b.track].append(b)
    for e in scheduled.rows:
        key = e.record.schedule.key
        if key.media != "picture":
            n, way = path(key)
            group = tuple(members[n, way, receiver.track(key)])
            permissions[key] = group, ref(e)
            groups[n, way].append((key, group, ref(e)))
    pins = {}
    for (n, way), opportunities in groups.items():
        role = "relay" if way != "relay_to_viewer" else f"v{n-1}"
        pins[n, way] = cap.endpoint(role, n, opportunities).digest()
    return permissions, pins


def sockets(ctx, cap):
    ports = plan.topology(ctx.slot)
    pressure = ctx.slot.fixture == c.Fixture.PRESSURE
    if "proxy" in ports:
        pairs = media.peers(pressure)
    else:
        pairs = {p for dest in ports.values() if dest != ports["relay"]
                 for p in ((ports["relay"], dest), (dest, ports["relay"]))}
    totals, peers, witnesses = {}, {}, {}
    for role, src in cap.sources.items():
        local = ports[role]
        remote = {dst for start, dst in pairs if start == local}
        totals.update(integration.socket_inventory(src, ctx.timeline, local, remote))
        for (name, n), rows in cap.links.items():
            if role != name:
                continue
            other = "relay" if role != "relay" else ("shared" if n == 0 else f"v{n-1}")
            peer = ports["proxy"] if "proxy" in ports and n == 1 else ports[other]
            conn, = [x for _, _, k, x in rows if k == "connection"]
            require(peer == conn["peer"] and conn["remote"] == f"127.0.0.1:{peer}", "native carrier binding")
            peers[role, n] = peer
            seq, = [seq for seq, _, k, x in src.rows if k == "socket_counts" and
                    x["phase"] == "final" and x["port"] == peer]
            witnesses[local, peer] = c.Ref(role, seq)
        require({p for (name, _), p in peers.items() if name == role} == remote, "connection peers")
    require(totals.keys() == witnesses.keys() == {p for p in pairs if p[0] != 47805}, "socket inventory")
    for key in totals:
        if 47805 in key:
            continue
        _, sender, _ = totals[key]
        _, recipient, _ = totals[key[::-1]]
        require(all(sender["sent"][j] == recipient["read"][j]+recipient["unread"][j] for j in (0, 1)),
                "direct carrier residual")
    return totals, peers, witnesses


def shaped(ctx, cap, handoff, audit, totals, witnesses):
    """Do not infer a pre-arm/post-cut split from an unexplained residual."""
    folder = ctx.directory/"proxy"
    approved = decode(handoff)
    pin = approved["binding"]["protocol"]
    files = load(ctx.directory/"proxy.inventory")
    require(digest(encode(files)) == audit.proxy_sha, "proxy capture drift")
    stage = verify_stage(folder, cap.attempt, "media", pin, files)
    trace = stage.trace
    (arm, final), = load(folder/"capture")["sockets"]
    for side, peer in enumerate((47800, 47802)):
        inbound, outbound = trace.totals[side], trace.totals[1-side]
        totals[47805, peer] = (arm, dict(at=final[2], truncated=0, unread=(0, 0),
            read=(inbound["input_B"], inbound["input"]), sent=(outbound["send_B"], outbound["send"])), None)
    cuts = {}
    for pair in totals:
        armed, recipient, _ = totals[pair[::-1]]
        start, stop = armed["at"], recipient["at"]
        witness = witnesses.get(pair[::-1]) or witnesses[pair]
        before = after = (0, 0)
        if pair[0] == 47805:
            for end, side, _, n, _, begin in trace.sent:
                if pair[1] != (47802, 47800)[side]:
                    continue
                require(not (begin < start <= end or begin < stop <= end), "ambiguous carrier crossing")
                if end < start:
                    before = before[0]+1, before[1]+n
                elif begin >= stop:
                    after = after[0]+1, after[1]+n
        cuts[pair] = dict(armed=start, cutoff=stop, pre_arm=before, post_cut=after,
                          losses=(0, 0), eagain=True, sealed=True, witness=witness)
    legs = integration.carrier_legs(totals, cuts, ctx.slot.fixture == c.Fixture.PRESSURE)
    return integration.link(folder, cap.attempt, "media", pin, files, timeline=ctx.timeline,
                            handoff=approved, approved_sha256=digest(handoff), legs=legs)


def barriers(cap):
    """W2 controller/barrier.rs and dispatch/relay.rs own distinct signals.
    W5 also checks the first cyclic tier, first v1 open, prefix and siblings.
    """
    signals = {}
    for role, rows in cap.rows.items():
        for event in rows:
            if isinstance(event.record, c.Barrier):
                name = event.record.signal
                require(name not in signals and role == ("shared" if name == "release_chunk" else "relay")
                        and event.at_us <= cap.time.drain_us, "barrier role or sequence")
                signals[name] = event
    if {"visible", "partial", "release_chunk"} <= signals.keys():
        require(signals["visible"].seq < signals["partial"].seq
                and signals["visible"].at_us <= signals["partial"].at_us <= signals["release_chunk"].at_us,
                "barrier order")
        partial_read(cap, signals["visible"], signals["partial"])
    if {"open_before_prefix", "cancel_v1"} <= signals.keys():
        require(signals["open_before_prefix"].seq < signals["cancel_v1"].seq, "cancel order")
        certify_v1(cap, signals["open_before_prefix"], signals["cancel_v1"])
    return {ref(e) for e in signals.values()}


def certify_v1(cap, opened, cancelled):
    """W2 closes v1 and releases its visual jobs between these two signals
    under the dispatch owner. Compare native ordinals even on equal clocks.
    """
    key = opened.record.opportunity
    if (cap.attempt.slot.fixture != c.Fixture.LIFE_B or key != cancelled.record.opportunity
            or key.viewer != 1 or key.media != "visual" or key.index < 4):
        return
    rows = cap.rows["relay"]

    def seq(event):
        return cap.native_ref[ref(event)].seq

    polls = [e for e in rows if isinstance(e.record, c.Poll)]
    acquired = [e for e in polls if e.record.stage == "Open" and e.record.result == "acquired"
                and e.record.work.logical.viewer == 1 and e.record.work.logical.media == "visual"
                and e.record.work.logical.index >= 4]
    if not acquired:
        return
    first = min(acquired, key=seq)
    target = first.record.work
    admissions = [e for e in rows if isinstance(e.record, c.Admission)]
    proof = [e for e in admissions if e.record.work == target]
    if not (target.logical == key and len(proof) == 1
            and seq(proof[0]) < seq(first) < seq(opened) < seq(cancelled)
            and proof[0].at_us <= first.record.start.at_us <= first.at_us <= opened.at_us <= cancelled.at_us
            and not any(e.record.work == target and e.record.stage == "Prefix" for e in polls)):
        return
    for event in rows:
        r = event.record
        if (isinstance(r, c.Join) and r.viewer == 1 and r.state == "cancelled"
                and seq(event) > seq(cancelled) and event.at_us >= cancelled.at_us):
            cap.cert["join_cancel"].add(ref(event))
    attempted = {e.record.work for e in polls}
    charges = defaultdict(list)
    for e in rows:
        if isinstance(e.record, c.Charge) and e.record.resource == "visual":
            charges[e.record.work].append(e)
    for event in admissions:
        work = event.record.work
        if (work.binding.session != target.binding.session or work.logical.media != "visual"
                or work in attempted or len(charges[work]) != 2):
            continue
        take, drop = sorted(charges[work], key=seq)
        if (take.record.action == "acquire" and drop.record.action == "release"
                and take.record.charge_id == drop.record.charge_id and take.record.bytes_B == drop.record.bytes_B
                and seq(event) < seq(take) < seq(opened) < seq(drop) < seq(cancelled)
                and event.at_us <= take.at_us <= opened.at_us <= drop.at_us <= cancelled.at_us):
            cap.cert["cancel_before_open"].add(ref(event))


def partial_read(cap, visible, partial):
    """Bind the W2 callbacks to the first payload byte of the same W4 upload.

    subscriber.rs calls each barrier before recording visible or payload.
    The raw span can already be buffered when the header is parsed. Compare
    native ordinals within relay, and use read return time across roles.
    """
    key = partial.record.opportunity
    require(visible.record.opportunity == key, "barrier visibility identity")
    job, = [j for j in cap.jobs["shared", 0] if j.work.logical == key]
    stream, = [sid for (_, sid, _, _), work in cap.physical.items() if work == job.work]
    rows = defaultdict(list)
    for seq, at, kind, x in cap.links["relay", 0]:
        if x.get("stream") == stream:
            rows[kind].append((seq, at, x))
    (hseq, hat, header), = rows["header"]
    (vseq, vat, shown), = rows["visible"]
    require(rows["payload"], "missing barrier payload")
    pseq, pat, payload = rows["payload"][0]
    require(header["object"] == shown["object"] == payload["object"] == 0
            and header["length"] == job.size, "barrier object")
    first = cap.native_ref[ref(visible)].seq
    signal = cap.native_ref[ref(partial)].seq
    start = integer(header["body_start"], 1)
    (seq, at, read), = [(i, t, r) for i, t, r in rows["i2_raw"]
                         if r["action"] == "read" and r["cursor"] <= start < r["cursor"]+r["length"]]
    # An acquisition may end inside the application header. Every such
    # fragment has its own payload callback before the next acquisition.
    later = iter(row for row in rows["i2_raw"] if row[0] > seq)
    fragments = iter(rows["payload"][1:])
    while read["cursor"]+read["length"] <= start+32:
        end = read["cursor"]+read["length"]
        require(at >= payload["read"] == read["actual"] and at <= pat
                and payload["bytes"] == end-start and payload["object"] == header["object"]
                and payload["remaining"] == job.size-(end-start)
                and max(seq, vseq) < pseq < signal and vat <= pat <= partial.at_us,
                "barrier header fragment")
        raw, part = next(later, None), next(fragments, None)
        require(raw and part, "missing barrier crossing")
        seq, at, read = raw
        require(pseq < seq and pat <= read["actual"] and read["action"] == "read"
                and read["cursor"] == end and read["length"] > 0, "barrier read continuity")
        pseq, pat, payload = part
        require(payload["object"] == header["object"], "barrier fragment object")
    require(hseq < first < vseq < signal < pseq
            and hat <= visible.at_us <= vat <= partial.at_us <= pat, "barrier callback order")
    require(seq < signal and read["actual"] == payload["read"] <= at <= partial.at_us, "barrier read order")
    # The visual's 32-byte application header alone does not prove payload.
    count = read["cursor"]+read["length"]-start
    require(32 < count < job.size and payload["bytes"] == count, "barrier partial bytes")


def meters(cap, peers, link, normal):
    """Check every path, including the relay's media-free upstream return."""
    result = {}
    cap.witness_times = {}
    require(cap.links.keys() == peers.keys() == cap.lifecycle.keys(), "meter roster")
    for (role, n), rows in cap.links.items():
        by = defaultdict(list)
        for seq, at, kind, data in rows:
            by[kind].append((seq, at, data))
        by["socket_counts"] = [(seq, at, x) for seq, at, k, x in cap.sources[role].rows
                                if k == "socket_counts" and x["phase"] == "final" and x["port"] == peers[role, n]]
        (_, _, opened), = by["i2_monitor_start"]
        (_, _, closed), = by["connection_end"]
        (_, _, inventory), = by["receiver_inventory"]
        require(closed["closed"] is True and inventory["clock"] == "CLOCK_MONOTONIC", "terminal clock")
        bindings = {}
        for name, keys in (("terminal_fence", ("connection_end",)), ("socket_fence", ("socket_counts",)),
                           ("producer_close", ("producer_close", "retire", "io_stopped")),
                           ("child_joins", ("io_join", "join", "io_stopped")),
                           ("releases", ("receiver_inventory", "lease", "sub_task"))):
            items = sorted((seq, at, k, x) for k in keys for seq, at, x in by[k])
            require(items and by[keys[-1] if name in ("child_joins", "producer_close") else keys[0]],
                    "missing "+name)
            seq, at, _, _ = max(items, key=lambda item: (item[1], item[0]))
            sample = c.Sample("resource", at, n, True, digest(encode([name, items])), c.Ref(role, seq))
            address = cap.put(role, seq, at, sample, producer="W4")
            cap.cert[name].add(address)
            cap.witness_times[address] = at
            bindings[name] = address
        proxied = link is not None and n == 1
        if proxied:
            event = link.journal.rows[-1]
            require(isinstance(event.record, c.Sample) and event.record.series == "resource"
                    and event.record.valid and not link.trace.pending, "proxy closure")
            address = ref(event)
            bindings["proxy_drain"] = address
            cap.cert["proxy_drain"].add(address)
            cap.witness_times[address] = event.at_us
        balances = dict(live_tasks=len(by["io_start"])-len(by["io_join"]),
            live_bindings=inventory["aliases"], live_writers=len(by["open"])-len(by["fin"])-len(by["reset"]),
            live_permits=sum(1 if x["action"] == "birth" else -1 for _, _, x in by["sub_task"]),
            live_leases=sum(1 if x["add"] else -1 for _, _, x in by["lease"]))
        normal &= not any(balances.values()) and not by["reset"] and not by["rx_aborted"]
        result[role,n] = dict(established=opened["established"], terminal=closed["terminal"],
            infrastructure=(3,) if role == "relay" else (0, 2, 4), witnesses=bindings,
            balances=balances, proxied=proxied)
    if normal and not cap.issues:
        cap.cert["normal_close"].update(cap.cert["terminal_fence"])
    cap.cert["barrier"] = barriers(cap)
    return result


def host(cap, directory, journal):
    """The W8 safety series has its own seal and clock. Keep its native address."""
    from i2.analysis import cost
    samples = records.read_samples(directory)
    events = [e for e in journal.rows if isinstance(e.record, c.Sample)]
    pairs = list(zip(events, samples, strict=True))
    guard = load(directory/"guard.end")
    require(records.complete(guard, samples, guard["B"]), "host safety coverage")
    result = []
    for event, (sample, row) in pairs:
        require(event.record == sample and event.at_us == row["actual_us"] and sample.valid, "host sample")
        values = [("host", key, "B", row[key], True) for key in ("available_B", "free_B", "output_B")]
        values.append(("host", "rss", "B", sum(p["rss_B"] for p in row["processes"].values()), True))
        owner = row["processes"]["owner"]
        values.extend(("host", "owner_"+key, unit, owner[key], True)
                      for key, unit in (("rss_B", "B"), ("peak_B", "B"), ("cpu_us", "us")))
        if "controller" in row["processes"]:
            controller = row["processes"]["controller"]
            values.extend(("host", "controller_"+key, unit, controller[key], True)
                          for key, unit in (("rss_B", "B"), ("peak_B", "B"), ("cpu_us", "us"), ("threads", "count")))
        # The guard continues after role shutdown. Only original guard
        # evidence covers that suffix. Never extend a native seal to fit it.
        if event.at_us <= cap.sources["relay"].seal["through"]:
            addr = c.Ref("relay", len(cap.rows["relay"])+1)
            readings = tuple(cost.Reading(addr, event.at_us, *v, series="host") for v in values)
            row = c.Sample("host", sample.scheduled_us, None, True, cost.sample_digest(readings), ref(event))
            require(addr == cap.put("relay", event.seq, event.at_us, row, producer="W4"), "host address")
            cap.native_ref[addr] = ref(event)
            result.extend(readings)
    return cost.Accounting(readings=tuple(result))
