"""Reopen both producers' immutable files and join them by run, digest and time."""
from i1.common import decode, digest, encode, require
from i1.launch import load
from i1.records import replay
from i2 import integration, plan, schema as c
from i2.capture.integrate import Native
from i2.entry import coverage, decision, ledger, records, release as interlock
from i2.link import media
from .driver import GOLD, PRESSURE


def golden(doc, name):
    """Compare actual wire envelope. Values belong to independent attempts."""
    sample = load(GOLD/name)
    require(doc.keys() == sample.keys() and doc.get("version") == sample.get("version"), name)
    for key in sample:
        require(type(doc[key]) is type(sample[key]), name+" "+key)
    return doc


def document(r, name, example=None):
    path = r.path/name
    doc = load(path)
    require(path.read_bytes() == encode(doc) and doc.get("run", r.attempt.run) == r.attempt.run, name)
    return golden(doc, example) if example else doc


def decisions(r):
    return decision.history((r.path/decision.BASENAME).read_bytes(), r.attempt.run)


def launcher(r):
    rows = []
    seal = replay(r.path/"launcher", r.attempt.run, "launcher", rows.append)
    require(seal["lost"] == 0 and seal["last"] == len(rows), "launcher continuity")
    return rows


def publication(r):
    d, path = r.d, r.path
    release = document(r, "release.json")
    require(path.joinpath("release.staged").samefile(path/"release.json") and
            release["id"] == digest(encode({k: v for k, v in release.items() if k != "id"}))
            and release["manifest"] == r.attempt.manifest_sha256 and release["t0"] == d.t0, "release pin")
    rows = launcher(r)
    [(at, pub)] = [(at, row) for _, at, k, _, row in rows if k == "publish"]
    [turn] = decisions(r)
    require(pub["release"] == release["id"] and turn["at"] == at and turn["state"] == "PUBLISHED"
            and d.publish_from <= release["at"] <= at <= d.publish_to, "publication order")
    roles = set(plan.topology(r.attempt.slot))
    require(roles == set(release["ready"]) == set(r.audit.exits) == set(r.audit.ends), "release roster")
    native = roles - {"proxy"}
    require([k for _, _, k, _, _ in rows if k in ("ready", "extended", "publish", "observed", "drain")]
            == ["ready", "extended", "publish", "observed", "drain"], "transition order")
    for k in ("extend", "acknowledged"):
        require(sorted(x["role"] for _, _, kind, _, x in rows if kind == k) == sorted(native), k)
    for role in roles:
        proxy = role == "proxy"
        ready = document(r, role+".ready", "proxy.ready" if proxy else "v0.ready")
        require(release["ready"][role] == digest(encode(ready)) and ready["role"] == role
                and ready["manifest"] == release["manifest"] and ready["t0"] == d.t0
                and d.B <= ready["at"] <= d.ready, "ready pin")
        gens = ready["generations"]
        require(set(gens) == set(interlock.keys(r.attempt.slot, role))
                and gens["armed" if proxy else "writer"] == r.generation, "generation")
        seen = document(r, role+".observed", "v0.observed")
        require(seen["release"] == release["id"] and at <= seen["at"] <= d.observe, "observation")
        end = r.audit.ends[role]
        sample = "proxy.end" if proxy else ("v0.end" if end["generated"] else "relay.end")
        require(document(r, role+".end", sample) == end and end["released"] and end["role"] == role
                and d.t0 <= end["at"] <= r.audit.exits[role][0] and not r.audit.exits[role][1], "role end")
        if proxy:
            continue
        for file in path.glob(role+".arm.*"):
            arm = document(r, file.name, "v0.arm.0")
            require(arm["generation"] == gens[arm["binding"]] == r.generation, "session arm")
        req = document(r, role+".extend")
        ack = document(r, role+".extended", "v0.extended")
        [(sent, request)] = [(t, v) for _, t, k, _, v in rows if k == "extend" and v["role"] == role]
        [(logged, accept)] = [(t, v) for _, t, k, _, v in rows if k == "acknowledged" and v["role"] == role]
        lower = request["request_lower_us"]
        require(all(request[k] == v for k, v in req.items()) and req["from_B"] < req["to_B"]
                and ack == dict(at=ack["at"], **{k: v for k, v in req.items() if k != "from_B"})
                and digest(encode(req)) == request["request_sha256"] == accept["request_sha256"]
                and digest(encode(ack)) == accept["ack_sha256"] and lower == accept["request_lower_us"]
                and d.publish_from <= lower <= sent <= logged <= at and lower <= ack["at"] <= accept["accepted_us"]
                <= min(logged, d.t0-1_150_000), "extension chain")
    require(records.complete(r.end, records.read_samples(path), d.B) and r.end["clean"], "guard coverage")
    return release["id"]


def settlement(r):
    path = r.path
    settled = document(r, "w4.settled")
    owner = ledger.recover(r.ctx, 1, settled["head"])
    require(settled["attempt"] == ledger.binding(r.ctx, 1) and not owner.failed and owner.raw_inventory()
            and not owner.pending and not r.owner.pending and settled["roles"] == owner.settlement
            and owner.inventory.hexdigest() == r.owner.inventory.hexdigest() == settled["inventory"], "single W4")
    native = {}
    for role, record in owner.settlement.items():
        if "cancelled" in record:
            require(role in r.audit.never_started and record["cancelled"] == digest(
                (path/(role+".cancelled")).read_bytes()), "reservation cancellation")
            continue
        seal, _ = load(path/role/"seal")
        require(seal.keys() == load(GOLD/"v0.seal")[0].keys(), "native format")
        complete = document(r, role+".completion", "v0.completion")
        require(record == ledger.native_inventory(path, role)
                and record["seal"] == complete["seal_sha256"] == digest((path/role/"seal").read_bytes())
                and record["at"] == complete["at"] <= r.audit.exits[role][0]
                and complete["encoded_B"] == seal["encoded_B"] >= seal["drained_B"] == seal["queued_B"]
                and complete["reserved_B"] == seal["reserved_B"] and seal["lost"] == 0
                and seal["status"] == "closed", "completion")
        native[role] = Native.load(path/role, r.attempt, role, record["seal"])
    require(set(native) == set(r.audit.spawned)-{"proxy"}, "settled native roster")
    owner.append("score", "joined", b"first score")  # recovered owner only, no disk write
    return native


def span(r, release, native):
    result = []
    for role, source in sorted(native.items()):
        rows = source.rows
        connections = ([1] if r.attempt.slot == PRESSURE else list(range(4)) if role == "relay"
                       else [0] if role == "shared" else [int(role[1])+1])
        for kind in ("i2_arm", "i2_accept_stop", "connection_end"):
            require(sorted(x["connection"] for _, _, k, x in rows if k == kind) == connections, kind)
        for n in connections:
            stream = [(i, at, k, x) for i, at, k, x in rows if x.get("connection") == n]
            (i, arm, _, a), (j, stop, _, b), (z, closed, _, c) = stream
            require(i < j < z and a["session"] == b["session"] == c["session"] and c["closed"]
                    and arm <= r.d.ready and a["drain"] == r.d.D and r.d.t0 <= b["actual"] <= stop <= closed
                    and (b["actual"] == r.d.D if b["cause"] == "drain" else b["closed_observed"]), "fence")
        require([x for _, _, k, x in rows if k == "owner_join"] == [
            dict(active=0, cancelled=False, failed=False, leases=0, panic=False, timeout=False)]
            and rows[-1][2] == "quiescent" and (r.path/(role+".quiet")).exists(), "disposal")
        row = coverage.record(r.attempt, role, r.d, release, r.audit.ends[role], rows, connections, True)
        result.append(row)
        if row["kind"] == "complete":
            without = tuple(x for x in rows if x[2] != "ScheduleClose")
            require(coverage.record(r.attempt, role, r.d, release, r.audit.ends[role], without,
                                    connections, True)["kind"] == "unknown", "last stamp shortcut")
        elif row["kind"] == "terminal":
            without = tuple(x for x in rows if x[2] != "connection_end")
            require(coverage.record(r.attempt, role, r.d, release, r.audit.ends[role], without,
                                    connections, True)["kind"] == "unknown", "unproved terminal")
    return coverage.combine(r.attempt, r.d, result)


def link(r):
    arm = document(r, "proxy.arm", "proxy.arm")
    facts = document(r, "proxy.facts", "proxy.facts")
    require(arm["process"] == facts["process"] and arm["arm"] == facts["arm"]
            and facts["finish"][:2] == [arm["arm"]["inode"], 0] and facts["status"] == "done"
            and facts["granted_sends_after_t0"] == r.audit.ends["proxy"]["generated"] == 51
            and facts["lost"] == 0 and facts["eagain"] and not any(facts["discarded"]), "proxy cut")
    handoff = document(r, "handoff.json", "handoff.json")
    inventory = document(r, "proxy.inventory")
    require(digest(encode(inventory)) == r.audit.proxy_sha and r.document == encode(handoff), "W6 inventory")
    stage = r.path/"proxy"
    settings = golden(load(stage/"settings"), "settings")
    require(settings["t0"] == r.d.t0 and settings["ports"] == load(GOLD/"settings")["ports"]
            and settings["stage"] == "media", "proxy settings")
    actual = load(stage/"capture")
    require(actual["header"] == c.Header.for_attempt(r.attempt, "proxy.media").as_dict()
            and actual["process"] == facts["process"] and actual["rows"]["proxy"] == facts["rows"]
            and actual["exit"] == r.audit.exits["proxy"][1] == 0, "proxy assembly")
    def formats(shard):
        result = set()
        with shard.open("rb") as stream:
            for i, raw in enumerate(stream, 1):
                seq, op = decode(raw)
                [(kind, fields)] = op.items()
                require(i == seq and raw == encode([seq, op]), "numbered proxy operations")
                result.add((kind, tuple(map(type, fields))))
        return result

    require(facts["shards"] == 1 and formats(stage/"proxy.0000") == formats(GOLD/"proxy.0000"),
            "proxy operation format")
    # Independent scripted counters, in the format of i2.integration.carrier_legs.
    legs, zero = {}, (0, 0)
    for src, dst in media.peers(r.attempt.slot == PRESSURE):
        pair = (50, 5000) if (src, dst) in ((47800, 47805), (47805, 47802)) else (1, 100)
        legs[src, dst] = media.Leg(pair, zero, zero, pair, zero, zero, r.d.B, r.d.join, True,
                                    0, True, c.Ref("relay", 1))
    verified = integration.link(r.path/"proxy", r.attempt, "media", handoff["binding"]["protocol"],
                                inventory, timeline=r.ctx.timeline, handoff=handoff,
                                approved_sha256=digest(r.document), legs=legs)
    trace = verified.trace
    require(trace.counts == facts["attempted"] == facts["persisted"] and trace.counts[0] == 152
            and sum(trace.counts) == facts["rows"] and not trace.faults and not trace.pending, "W6 replay")
    return verified
