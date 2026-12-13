"""Read-only replay unless called by launch.py on a new run directory."""
from collections import defaultdict
from pathlib import Path
import json
import sys

from fixture import (EXPIRE, FRAMES, HEADER, HORIZON_US, PORT, digest, make_plan, require)


def key(row):
    return tuple(row[k] for k in ("track", "group", "subgroup", "object"))


def unique(rows, identify, name):
    index = {}
    for row in rows:
        k = identify(row)
        require(k not in index, f"duplicate {name} {k}")
        index[k] = row
    return index


def load(folder):
    plan = json.loads((folder/"plan.json").read_text())
    manifest = json.loads((folder/"manifest.json").read_text())
    require(manifest["plan_sha256"] == digest(folder/"plan.json"), "plan changed")
    require(plan == make_plan(*(plan[k] for k in ("run", "t0_us", "n", "allocation", "cc",
                                                  "controls", "fault", "path", "qlog"))),
            "ledger differs from fixture")
    processes = json.loads((folder/"processes.json").read_text())
    start, stop = processes["start_us"], processes["stop_us"]
    require(start == manifest["started_us"] <= processes["ready_us"] < plan["t0_us"] < stop
            and stop-start <= 60_000_000, "process clock or run bound")
    roles = {"relay", *plan["ledger"]}
    require(processes["exits"] == dict.fromkeys(roles, 0), "child exit")
    logs = {}
    for role in roles:
        with (folder/f"{role}.jsonl").open() as source:
            rows = [json.loads(line) for line in source]
        seal = rows.pop()
        require(seal == dict(sealed=len(rows), capacity=16384, overflow=False, drained=True)
                and len(rows) <= 16384, f"unsealed or overflow {role}")
        for row in rows:
            require(all(type(value) is int for name, value in row.items()
                        if name.endswith("_us") and value is not None), "non-integer clock")
            require(row["run"] == plan["run"] and row["role"] == role
                    and row["t0_us"] == plan["t0_us"] and start <= row["at_us"] <= stop,
                    f"foreign run/clock {role}")
        logs[role] = rows
    return plan, logs, stop-start


def sessions(plan, logs):
    """Validate the complete final connection set before partitioning any object rows."""
    sides = defaultdict(lambda: defaultdict(list))
    connections = {}
    for role, rows in logs.items():
        peers = set(plan["ledger"]) if role == "relay" else {role}
        by_peer = unique((r for r in rows if r["kind"] == "connection"),
                         lambda r: r["viewer"], role)
        require(by_peer.keys() == peers, f"connection set {role}")
        require(len({c["session"] for c in by_peer.values()}) == len(peers), "session collision")
        for viewer, c in by_peer.items():
            server = role == "relay"
            peer = viewer if server else "relay"
            require(c["session"] > 0 and c["connection"] and c["peer"] == f"127.0.0.1:{PORT[peer]}",
                    f"ambiguous peer {role} {viewer}")
            require(c["scope"] == ("listener-wide" if server else "client") and
                    c["cc"] == (plan["cc"] if server else "bbr"), f"controller {role} {viewer}")
            connections[role, viewer] = c
        for row in rows:
            v = row["viewer"]
            c = by_peer[v]
            require(row["connection"] == c["connection"] and row["session"] == c["session"]
                    and row["hop"] == ("up" if v == "shared" else "down")
                    and row["at_us"] >= c["at_us"], f"wrong final session {role} {v}")
            sides[role, v][row["kind"]].append(row)
        if role == "relay":
            for peer in peers:
                terminal = sides[role, peer]["terminal"]
                require(len(terminal) == 1 and terminal[0]["clean"] is True and
                        terminal[0]["at_us"] >= plan["t0_us"] + HORIZON_US, f"relay drain {peer}")
        else:
            side = sides[role, role]
            require(len(side["ready"]) == len(side["drained"]) == 1
                    and side["ready"][0]["at_us"] < plan["t0_us"]
                    and side["drained"][0]["at_us"] >= plan["t0_us"]+HORIZON_US, "readiness/drain")
    ids = set()
    for v in plan["ledger"]:
        cid = connections[v, v]["connection"]
        require(cid == connections["relay", v]["connection"] and cid not in ids, "CID mismatch")
        ids.add(cid)
    return sides, connections


def check_forward(row, item, policy, controls, releases):
    tick = item["track"] == "tick"
    wire = 0 if tick else 1
    require(row["bytes"] == HEADER.size + item["size"] and row["wire"] == wire,
            "size/wire priority")
    require(row["mapping"] == ("moqt-v2" if controls else "legacy-v1") and
            row["installed"] == row["priority"] == (255-wire if controls else wire), "installed priority mismatch")
    require(row["entered_us"] <= row["opening_us"] <= row["opened_us"] <=
            row["priority_us"] <= row["at_us"] and row["pre_priority_wait_possible"] is True,
            "priority application time")
    require(row["tick_exempt"] is tick, "tick exemption")
    if tick or not controls:
        require(row["timeout_us"] is None and row["gate"] is None and row["visual_charge"] == 0
                and key(row) not in releases,
                "unexpected timeout or admission")
        return
    cap = policy["limit_bytes"]
    gate = row["gate"]
    require(row["timeout_us"] == 1000 * policy["timeout_ms"] and gate is not None,
            "missing effective timeout or gate")
    require(gate["limit"] == cap and gate["order"] == "fifo" and
            row["bytes"] == row["visual_charge"] == gate["charged"] <= gate["outstanding"] <= cap, "permit snapshot")
    release = releases[key(row)]
    require(release["outcome"] == "acked" and release["at_us"] >= row["at_us"] and
            all(release[k] == row[k] for k in row if k not in
                ("kind", "at_us", "bytes", "visual_charge", "priority")),
            "wrong visual release")


def pairs(plan, viewer, observed):
    """Keep all planned base opportunities. Missing skew remains null."""
    rows = []
    for i in range(FRAMES):
        pc = observed.get(("pc.base", i))
        tick = observed.get(("tick", 3*i))
        if pc and tick:
            require(pc["event"] == tick["event"] == i+1 and
                    pc["pts_us"] == tick["pts_us"] == i*1_000_000//30, "invalid pair")
            skew = pc["receipt_us"] - tick["receipt_us"]
        else:
            skew = None
        rows.append(dict(run=plan["run"], viewer=viewer, picture=i, tick=3*i, event=i+1,
                         layer="L1", pc_age_us=pc and pc["age_us"], tick_age_us=tick and tick["age_us"],
                         l1_pc_minus_tick_us=skew))
    valid = [r["l1_pc_minus_tick_us"] for r in rows if r["l1_pc_minus_tick_us"] is not None]
    return rows, dict(planned=FRAMES, paired=len(valid), pc_late=sum(x > 77000 for x in valid),
                      tick_late=sum(x < -118000 for x in valid))


def audit(plan, logs, controls):
    sides, conns = sessions(plan, logs)
    generated = unique(sides["shared", "shared"]["generated"], lambda r: (r["track"], r["seq"]), "gen")
    require(generated.keys() == {(r["track"], r["seq"]) for r in plan["objects"]}, "generation gap")
    summary, joined, paired = {}, [], []
    upstream_inc = {}
    for v in ["shared", *(x for x in plan["ledger"] if x != "shared")]:
        up = v == "shared"
        src, dst = (v, "relay") if up else ("relay", v)
        tx, rx = sides[src, v], sides[dst, v]
        require(tx.keys() <= {"connection", "binding", "forward", "release", "wait_expired"} |
                ({"ready", "generated", "drained"} if up else {"terminal"}), f"unexpected tx {v}")
        require(rx.keys() <= {"connection", "request", "receipt"} |
                ({"terminal"} if up else {"ready", "validated", "drained"}), f"unexpected rx {v}")
        policy = plan["policies"][v]
        names = set(policy["tracks"])
        bindings = unique(tx["binding"], lambda r:r["track"], "binding")
        requests = unique(rx["request"], lambda r:r["track"], "request")
        for index in (bindings, requests):
            require(index.keys() == names and len({r["request"] for r in index.values()}) == len(names)
                    and len({r["incarnation"] for r in index.values()}) == len(names)
                    and all(r["incarnation"] > 0 and r["at_us"] < plan["t0_us"]
                            for r in index.values()), f"binding set {v}")
        for name in names:
            require(requests[name]["request"] == bindings[name]["request"], "request mismatch")
            if up:
                upstream_inc[name] = requests[name]["incarnation"]
            else:
                require(upstream_inc[name] == bindings[name]["incarnation"], "relay track replaced")
        planned = unique((plan["objects"][i] for i in plan["ledger"][v]), key, "opportunity")
        expired = {("pc.base", EXPIRE, 0, 0)} if plan["fault"] and v == "v0" else set()
        forward = unique(tx["forward"], key, "forward")
        receipt = unique(rx["receipt"], key, "receipt")
        validated = unique(rx["validated"], key, "validation")
        releases = unique(tx["release"], key, "release")
        misses = unique(tx["wait_expired"], key, "expiry")
        delivered = planned.keys() - expired
        require(misses.keys() == expired and forward.keys() == receipt.keys() == delivered,
                f"gap or unexpected object {v}, sent {len(forward)}, received {len(receipt)}, "
                f"expected {len(delivered)}")
        require(releases.keys() == {k for k in delivered if controls and k[0] != "tick"},
                f"visual gate release coverage {v}")
        require(up or validated.keys() == delivered, f"validation gap {v}")
        tick_times = {tuple(r[k] for k in ("entered_us", "opening_us", "opened_us", "priority_us"))
                      for r in forward.values() if r["track"] == "tick"}
        require(len(tick_times) == 1, "persistent tick opening changed")
        streams, observed, peaks = defaultdict(set), {}, []
        for k, item in planned.items():
            name = item["track"]
            send = forward.get(k) or misses[k]
            bind, req = bindings[name], requests[name]
            require(send["request"] == bind["request"] and send["incarnation"] == bind["incarnation"],
                    f"foreign track {v} {k}")
            gen = generated[name, item["seq"]]["gen_us"]
            # entered_us belongs to the first object of a persistent stream.
            require(item["ref_us"] <= gen <= send["at_us"] and
                    (item["object"] > 0 or gen <= send["entered_us"]), "clock or generation")
            record = dict(item, run=plan["run"], hop=send["hop"], viewer=v, connection=send["connection"],
                          sender_session=send["session"], receiver_session=conns[dst,v]["session"],
                          request=bind["request"], sender_incarnation=bind["incarnation"],
                          receiver_incarnation=req["incarnation"], stream=send.get("stream"), gen_us=gen,
                          layer="L1", receipt_us=None, age_us=None, generation_age_us=None, priority_us=None)
            joined.append(record)
            if k in expired:
                require("stream" not in send and send["timeout_us"] == policy["timeout_ms"]*1000
                        and send["at_us"] >= gen+send["timeout_us"], "fault did not expire")
                record["outcome"] = "wait_expired"
                continue
            check_forward(send, item, policy, controls, releases)
            recv = receipt[k]
            require(send["stream"] % 4 == (2 if up else 3), "unexpected stream direction")
            streams[name].add(send["stream"])
            if send["gate"] is not None:
                peaks.append(send["gate"]["outstanding"])
            require(send["alias"] == recv["alias"] == req["request"]
                    and recv["incarnation"] == req["incarnation"] and recv["wire"] == send["wire"]
                    and recv["boundary"] == "receive_complete" and recv["received"] == send["bytes"],
                    f"receipt binding {v} {k}")
            at = recv["receipt_us"]
            require(max(gen, send["priority_us"]) <= at <= recv["at_us"], "impossible L1 time")
            require(at <= plan["t0_us"]+HORIZON_US, "after observation horizon")
            if not up:
                data = validated[k]
                h = HEADER.unpack(bytes(data["header"]))
                require(data["valid"] and h == (1, int(name == "tick"), item["tier"], item["seq"],
                        item["pts_us"], item["event"], gen, item["size"]), f"header or filler {v} {k}")
            record.update(receipt_us=at, age_us=at-item["ref_us"], generation_age_us=at-gen,
                          priority_us=send["priority_us"], outcome="complete")
            observed[name, item["seq"]] = record
        require(len(streams["tick"]) == 1 and
                len(set.union(*streams.values())) == 1 + sum(k[0] != "tick" for k in delivered),
                "stream reuse or tick fragmentation")
        if expired:
            expiry = next(iter(misses.values()))["at_us"]
            for track in ("tick", "pc.base"):
                require(any(r["track"] == track and r["gen_us"] > expiry
                            for r in observed.values()), f"{track} failed to survive expiry")
        if not up:
            pair_rows, timing = pairs(plan, v, observed)
            paired.extend(pair_rows)
        else:
            timing = None
        tracks = {}
        for name in sorted(names):
            sample = next(r for r in forward.values() if r["track"] == name)
            tracks[name] = dict(request=sample["request"], incarnation=sample["incarnation"],
                planned=sum(k[0] == name for k in planned), complete=sum(k[0] == name for k in delivered),
                streams=len(streams[name]), priority=sample["priority"], timeout_us=sample["timeout_us"],
                gate_limit=sample["gate"] and sample["gate"]["limit"], exempt=sample["tick_exempt"])
        first = forward["tick",0,0,0]
        summary[v] = dict(connection=first["connection"], sender_session=first["session"],
            receiver_session=conns[dst,v]["session"], sender_cc=conns[src,v]["cc"],
            receiver_cc=conns[dst,v]["cc"], tracks=tracks, timing=timing, expired=len(expired),
            offered_bytes=sum(i["size"]+HEADER.size for i in planned.values()),
            tick_open_us=first["opened_us"]-first["opening_us"],
            tick_installed_us=first["priority_us"], tick_visual_charge=sum(r["visual_charge"]
                for r in forward.values() if r["track"] == "tick"), peak_visual=max(peaks, default=0),
            acked=len(releases))
    return summary, joined, paired


def verdict(folder, write=True):
    plan, logs, elapsed = load(folder)
    summary, objects, anchors = audit(plan, logs, plan["controls"])
    if plan["qlog"]:
        require({f.name for f in (folder/"qlog").glob("*_server.qlog") if f.stat().st_size} ==
                {s["connection"]+"_server.qlog" for s in summary.values()}, "qlog connection set")
    failure = None
    if not plan["controls"]:
        try:
            audit(plan, logs, True)
        except ValueError as exc:
            failure = str(exc)
        require(failure, "negative control accepted")
    result = dict(run=plan["run"], expected_arm_valid=True, all_on=not failure, rejection=failure,
                  layer="L1", relay_scope="listener-wide", wall_us=elapsed,
                  sealed_rows={r:len(rows) for r,rows in logs.items()}, unexpected_gaps=0, links=summary)
    if write:
        for name, rows in [("joined", objects), ("pairs", anchors)]:
            with (folder/f"{name}.jsonl").open("x") as out:
                for row in rows:
                    print(json.dumps(row, sort_keys=True), file=out)
        with (folder/"verdict.json").open("x") as out:
            json.dump(result, out, indent=2, sort_keys=True)
            out.write("\n")
    print(f"{plan['run']} matched arm, {elapsed/1e6:.3f}s, sealed {result['sealed_rows']}")
    for v, link in summary.items():
        print(v, link["connection"], link["sender_cc"], "acked", link["acked"],
              "expiry", link["expired"], "tick streams", link["tracks"]["tick"]["streams"],
              "pairs", link["timing"])
    print("ALL-ON REJECTED " + failure if failure else "ALL-ON PASS")
    return 2 if failure else 0


if __name__ == "__main__":
    sys.exit(verdict(Path(sys.argv[1]), write=False))
