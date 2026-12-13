"""Read-only replay unless called by launch.py on a new run directory."""
from collections import defaultdict
from pathlib import Path
import json
import struct
import subprocess
import sys

from fixture import (EXPIRE, FRAMES, HEADER, HORIZON_US, PUBLISHER_HORIZON_US, digest, make_plan, require)
from launch import check_launch
from link import verify, SECONDS, config


def key(row):
    identity = tuple(row[k] for k in ("track", "group", "subgroup", "object"))
    require(all(type(n) is int and n >= 0 for n in identity[1:]), "invalid object identity")
    return identity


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
    expected = make_plan(*(plan[k] for k in ("run", "t0_us", "n", "allocation", "cc",
                                             "controls", "fault", "path", "qlog", "ports", "arm")))
    require(type(plan["controls"]) is type(plan["qlog"]) is bool and
            type(plan["n"]) is type(plan["t0_us"]) is int and
            json.dumps(plan, sort_keys=True) == json.dumps(expected, sort_keys=True),
            "ledger differs from fixture")
    processes = json.loads((folder/"processes.json").read_text())
    check_launch(folder, plan, manifest, processes)
    require(processes.get("launcher_error") is None, "launcher error")
    start, stop = processes["start_us"], processes["stop_us"]
    require(all(type(v) is int for v in (start, stop, manifest["started_us"], processes["ready_us"]))
            and start == manifest["started_us"] <= processes["ready_us"] < plan["t0_us"] < stop
            and stop-start <= 60_000_000, "process clock or run bound")
    roles = {"relay", *plan["ledger"]}
    require(processes["exits"] == dict.fromkeys(roles | {"link"}, 0)
            and all(type(code) is int for code in processes["exits"].values()), "child exit")
    logs = {}
    for role in roles:
        with (folder/f"{role}.jsonl").open() as source:
            rows = [json.loads(line) for line in source]
        seal = rows.pop()
        completed = sum(r["kind"] == "task" and r["outcome"] == "completed" for r in rows)
        credits = seal.pop("credits")
        require(set(credits)==(set(plan["ledger"]) if role=="relay" else {role}), "credit set")
        for viewer, readback in credits.items():
            require(readback[:4]==[16384]*4 and readback[4]*10 < 9*16384 and readback[5]==0,
                    f"stream credit flag {role} {viewer}")
        require(seal == dict(sealed=len(rows), capacity=262144, overflow=False, drained=True,
                             completed=completed, failed=0, aborted=0) and seal["drained"] is True
                and 0 < completed <= len(rows) <= 262144, f"unsealed or overflow {role}")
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
            peer = viewer if server or role == "v0" else "relay"
            require(c["session"] > 0 and c["connection"] and c["peer"] == f"127.0.0.1:{plan['ports'][peer]}",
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
        for peer in peers:
            side = sides[role, peer]
            horizon = PUBLISHER_HORIZON_US if peer == "shared" else HORIZON_US
            if role == "relay":
                end = side["terminal"]
                require(len(end) == 1 and end[0]["clean"] is True, f"relay drain {peer}")
            else:
                end = side["drained"]
                require(len(side["ready"]) == len(end) == 1
                        and side["ready"][0]["at_us"] < plan["t0_us"], "readiness/drain")
            require(end[0]["at_us"] >= plan["t0_us"] + horizon and
                    all(r["at_us"] <= end[0]["at_us"] for group in side.values() for r in group),
                    f"premature drain {role} {peer}")
    ids = set()
    for v in plan["ledger"]:
        cid = connections[v, v]["connection"]
        require(cid == connections["relay", v]["connection"] and cid not in ids, "CID mismatch")
        ids.add(cid)
    return sides, connections


def task_index(side, expected):
    tasks = unique(side["task"], lambda r: (r["work"], r["id"]), "task")
    require(tasks.keys() == expected and all(t["outcome"] == "completed" for t in tasks.values()),
            "missing, failed or aborted task")
    return tasks


def check_forward(row, item, policy, controls, releases, v2):
    tick = item["track"] == "tick"
    wire = 0 if tick else 1
    require(row["bytes"] == HEADER.size + item["size"] and row["wire"] == wire,
            "size/wire priority")
    require(row["mapping"] == ("moqt-v2" if v2 else "legacy-v1") and
            row["first_priority"] == row["installed"] == row["priority"] == (255-wire if v2 else wire),
            "installed priority mismatch")
    if controls and not tick:
        require(row["timeout_us"] == 1000 * policy["timeout_ms"] and row["gate"] is not None,
                "missing effective timeout or gate")
        require(row["entered_us"] <= row["admitted_us"] <= row["opening_us"]
                and row["deadline_us"] == row["origin_us"] + row["timeout_us"], "admission or deadline")
        require(row["opened_us"] < row["deadline_us"], "late open")
        require(row["written_us"] < row["deadline_us"], "late write")
    require(row["entered_us"] <= row["opening_us"] <= row["opened_us"] <=
            row["priority_us"] <= row["prefix_us"] <= row["written_us"] <= row["at_us"]
            and row["pre_priority_wait_possible"] is True, "priority application time")
    require(max(row["origin_us"], row["priority_us"]) <= row["write_started_us"] <= row["written_us"]
            and (item["object"] != 0 or row["write_started_us"] <= row["prefix_us"]),
            "object write time")
    require(row["tick_exempt"] is tick, "tick exemption")
    if tick or not controls:
        require(row["timeout_us"] is row["deadline_us"] is row["admitted_us"] is row["admit_seq"] is None
                and row["gate"] is None and row["visual_charge"] == 0
                and key(row) not in releases,
                "unexpected timeout or admission")
        return
    cap = policy["limit_bytes"]
    gate = row["gate"]
    require(all(type(gate[k]) is int for k in ("limit", "charged", "outstanding")) and
            gate["limit"] == cap and gate["order"] == "fifo" and
            row["bytes"] == row["visual_charge"] == gate["charged"] <= gate["outstanding"] <= cap, "permit snapshot")
    release = releases[key(row)]
    require(release["outcome"] == "acked" and release["stop_code"] is None
            and release["at_us"] >= row["at_us"] and
            all(release[k] == row[k] for k in row if k not in
                ("kind", "at_us", "bytes", "visual_charge", "priority", "first_priority",
                 "prefix_us", "write_started_us", "written_us")),
            "wrong visual release")


def check_budget(forward, releases, cap):
    """One session, all visual tracks. Never infer unlock time from a log append."""
    events = []
    for k, release in releases.items():
        f = forward[k]
        for seq, at, balance, entering in (
                (f["admit_seq"], f["admitted_us"], f["gate"]["outstanding"], True),
                (release["release_seq"], release["released_us"], release["remaining"], False)):
            require(all(type(x) is int for x in (seq, at, balance)), "invalid limiter transition")
            events.append((seq, at, balance, entering, k))

    # Independent minimum from known-live intervals. FIN follows the forward
    # record. Equal-us ends are ambiguous, resolved by the lock sequence below.
    live_until = []
    for f in sorted((forward[k] for k in releases), key=lambda r: (r["admitted_us"], r["admit_seq"])):
        live_until = [(end, n) for end, n in live_until if end > f["admitted_us"]]
        live_until.append((f["at_us"], f["bytes"]))
        require(sum(n for _, n in live_until) <= f["gate"]["outstanding"] <= cap,
                "overlapping visual charges")

    held = {}
    previous = balance = peak = 0
    for expected, (seq, at, snapshot, entering, k) in enumerate(sorted(events), 1):
        require(seq == expected and previous <= at, "limiter sequence or clock")
        previous = at
        if entering:
            held[k] = forward[k]["bytes"]
            balance += held[k]
        else:
            require(k in held and forward[k]["at_us"] <= at <= releases[k]["at_us"],
                    "unlock outside forward and release logs")
            balance -= held.pop(k)
        require(0 <= balance == snapshot <= cap, "limiter balance mismatch")
        peak = max(peak, balance)
    require(not held and balance == 0, "undrained visual permits")
    return peak


def pairs(plan, viewer, observed):
    """Keep all planned subscribed pictures. Missing skew remains null."""
    rows = []
    per_pic=defaultdict(list)
    for idx in plan["ledger"][viewer]:
        item=plan["objects"][idx]
        if item["track"]!="tick":
            per_pic[item["seq"]].append(item)
    for i in range(FRAMES):
        expected=per_pic[i]
        candidates = [observed.get((r["track"],i)) for r in expected]
        pc = max(candidates,key=lambda r:r["receipt_us"]) if candidates and all(candidates) else None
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
    closes = unique(sides["shared", "shared"]["producer_close"], lambda r: r["track"], "producer close")
    require(closes.keys() == set(plan["policies"]["shared"]["tracks"]), "producer closure coverage")
    last_gen = plan["t0_us"]
    for item in plan["objects"]:
        event = generated[item["track"], item["seq"]]
        require(last_gen <= event["gen_us"] <= event["at_us"], "publisher generation order")
        last_gen = event["at_us"]
    require(all(r["at_us"] >= max(last_gen, plan["t0_us"] + SECONDS*1_000_000 + 450_000) for r in closes.values()),
            "premature producer close")
    summary, joined, paired = {}, [], []
    upstream_inc, ingress, shared_done = {}, {}, {}
    for v in ["shared", *(x for x in plan["ledger"] if x != "shared")]:
        up = v == "shared"
        src, dst = (v, "relay") if up else ("relay", v)
        tx, rx = sides[src, v], sides[dst, v]
        require(not tx.get("late_open") and not tx.get("open_timeout") and not tx.get("late_write"), f"late open or write {v}")
        require(not tx.get("partial_reset"), f"partial visual reset {v}")
        require(tx.keys() <= {"connection", "task", "binding", "forward", "release", "wait_expired"} |
                ({"ready", "generated", "producer_close", "drained"} if up else {"terminal"}), f"unexpected tx {v}")
        require(rx.keys() <= {"connection", "task", "request", "receipt"} |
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
        expired = {key(r) for r in tx["wait_expired"]}
        require(not expired or (controls and not up and all(k[0]!="tick" for k in expired)), "invalid expiry")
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
        writers = task_index(tx, {("forward", name) for name in names})
        readers = task_index(rx, {("receive", r["stream"]) for r in receipt.values()} |
                             ({("validate", name) for name in names} if not up else set()))
        for name in names:
            task = writers["forward", name]
            require(type(task["delivery_timeouts"]) is type(task["delivery_timeout_resets"]) is int
                    and task["delivery_timeouts"] == sum(k[0] == name for k in expired)
                    and task["delivery_timeout_resets"] == 0, "local timeout counters")
            if up:
                require(closes[name]["at_us"] <= task["at_us"], "forward completed before producer close")
                shared_done[name] = task["at_us"]
            else:
                require(shared_done[name] <= task["at_us"] <= readers["validate", name]["at_us"],
                        "task completed before upstream track end")
        tick_times = {tuple(r[k] for k in ("entered_us", "opening_us", "opened_us", "priority_us", "prefix_us"))
                      for r in forward.values() if r["track"] == "tick"}
        require(len(tick_times) == 1, "persistent tick opening changed")
        streams, observed = defaultdict(set), {}
        previous_tick, previous_write, previous_validation = 0, 0, 0
        for k, item in planned.items():
            name = item["track"]
            send = forward.get(k) or misses[k]
            bind, req = bindings[name], requests[name]
            require(send["request"] == bind["request"] and send["incarnation"] == bind["incarnation"],
                    f"foreign track {v} {k}")
            creation = generated[name, item["seq"]]
            gen = creation["gen_us"]
            require(item["ref_us"] <= gen <= send["origin_us"] <= send["at_us"]
                    and (item["object"] > 0 or send["origin_us"] <= send["entered_us"]),
                    "clock or generation")
            if up:
                require(send["origin_us"] <= creation["at_us"], "publisher origin after generation log")
            else:
                require(send["origin_us"] == ingress[k]["origin_us"], "wrong relay timeout origin")
            forward_end = writers["forward", name]["at_us"]
            require(send["at_us"] <= forward_end, "forward after task completion")
            record = dict(item, run=plan["run"], hop=send["hop"], viewer=v, connection=send["connection"],
                          sender_session=send["session"], receiver_session=conns[dst,v]["session"],
                          request=bind["request"], sender_incarnation=bind["incarnation"],
                          receiver_incarnation=req["incarnation"], stream=send.get("stream"), gen_us=gen,
                          origin_us=send["origin_us"], deadline_us=send["deadline_us"],
                          written_us=send.get("written_us"), layer="L1", receipt_us=None,
                          age_us=None, generation_age_us=None, priority_us=None)
            joined.append(record)
            if k in expired:
                require("stream" not in send and send["timeout_us"] == policy["timeout_ms"]*1000
                        and send["deadline_us"] == send["origin_us"] + send["timeout_us"]
                        and send["at_us"] >= max(send["deadline_us"], send["entered_us"])
                        and send["visual_charge"] == 0 and "admit_seq" not in send
                        and all(send[f] is None for f in ("gate", "admitted_us", "opening_us", "opened_us"))
                        and not {"priority_us", "write_started_us", "written_us", "prefix_us"} & send.keys(),
                        "fault did not expire before admission")
                record["outcome"] = "wait_expired"
                continue
            check_forward(send, item, policy, controls, releases, controls if up else plan["relay_mapping"]=="moqt-v2")
            recv = receipt[k]
            require(type(send["stream"]) is int and 0 <= send["stream"] < 2**62
                    and send["stream"] % 4 == (2 if up else 3)
                    and type(recv["stream"]) is int and recv["stream"] == send["stream"]
                    and type(recv["decoded_object"]) is int and recv["decoded_object"] == item["object"],
                    "stream or decoded object mismatch")
            if k in releases:
                require(releases[k]["at_us"] <= forward_end, "release after forward completion")
            streams[name].add(send["stream"])
            require(send["alias"] == recv["alias"] == req["request"]
                    and recv["incarnation"] == req["incarnation"] and recv["wire"] == send["wire"]
                    and recv["boundary"] == "receive_complete" and recv["received"] == send["bytes"],
                    f"receipt binding {v} {k}")
            at = recv["receipt_us"]
            if up:
                ingress[k] = recv
            else:
                require(ingress[k]["at_us"] <= min(at, send["written_us"]),
                        "viewer or handoff before ingress completion")
            # The receive task observes stream FIN after the forward record.
            # Individual data streams can end well before their track closes.
            receive_end = readers["receive", recv["stream"]]["at_us"]
            require(max(send["write_started_us"], send["prefix_us"]) <= recv["origin_us"] <= at
                    <= recv["at_us"] <= receive_end and send["at_us"] <= receive_end, "impossible L1 time")
            if name == "tick":
                require(previous_tick <= recv["origin_us"] and previous_write <= send["write_started_us"],
                        "persistent tick order")
                previous_tick, previous_write = recv["at_us"], send["at_us"]
            require(at <= plan["t0_us"]+HORIZON_US, "after observation horizon")
            if not up:
                data = validated[k]
                require(recv["at_us"] <= data["at_us"] <= readers["validate", name]["at_us"],
                        "validation before receipt or after drain")
                if name == "tick":
                    require(previous_validation <= data["at_us"], "tick validation order")
                    previous_validation = data["at_us"]
                header = data["header"]
                require(type(header) is list and len(header) == HEADER.size
                        and all(type(b) is int and 0 <= b <= 255 for b in header), "invalid header bytes")
                h = HEADER.unpack(bytes(header))
                require(data["valid"] is True and h == (1, int(name == "tick"), item["tier"], item["seq"],
                        item["pts_us"], item["event"], gen, item["size"]), f"header or filler {v} {k}")
            record.update(receipt_us=at, age_us=at-item["ref_us"], generation_age_us=at-gen,
                          priority_us=send["priority_us"], outcome="complete")
            observed[name, item["seq"]] = record
        peak = check_budget(forward, releases, policy["limit_bytes"])
        require(len(streams["tick"]) == 1 and
                len(set.union(*streams.values())) == 1 + sum(k[0] != "tick" for k in delivered),
                "stream reuse or tick fragmentation")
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
                for r in forward.values() if r["track"] == "tick"), peak_visual=peak,
            acked=len(releases))
    require(plan["fault"] in (None, "expiry"), "negative injection missing")
    return summary, joined, paired


def preserve_failure(folder, reason):
    """Inventory all planned rows, even when a child failed. Never certify partial data."""
    plan = json.loads((folder / "plan.json").read_text())
    with (folder / "failed_ledger.jsonl").open("x") as out:
        for viewer, indices in plan["ledger"].items():
            dst = "relay" if viewer == "shared" else viewer
            events = defaultdict(list)
            journal = folder / f"{dst}.jsonl"
            if journal.exists():
                with journal.open() as source:
                    for line in source:
                        try:
                            row = json.loads(line)
                            if row.get("viewer") == viewer and row.get("kind") in (
                                    "receipt", "validated", "discarded"):
                                events[key(row)].append(row.get("boundary", row["kind"]))
                        except (KeyError, TypeError, AttributeError, ValueError):
                            continue
            for i in indices:
                item = plan["objects"][i]
                print(json.dumps(dict(item, run=plan["run"], viewer=viewer, verified=False,
                                      observed=events[key(item)])), file=out)
    with (folder / "verdict.json").open("x") as out:
        json.dump(dict(run=plan["run"], expected_arm_valid=False, all_on=False, rejection=reason), out)


def verdict(folder, write=True):
    try:
        return checked_verdict(folder, write)
    except (OSError, KeyError, ValueError, TypeError, IndexError, struct.error, subprocess.SubprocessError) as exc:
        if write:
            preserve_failure(folder, str(exc))
        print(f"AUDIT FLAG {exc}")
        return 1


def checked_verdict(folder, write):
    plan, logs, elapsed = load(folder)
    cfg = config(plan["t0_us"],plan["ports"]["relay"],plan["ports"]["v0"],plan["slow_bind_port"])
    stats,_ = verify(folder,cfg)
    summary, objects, anchors = audit(plan, logs, plan["controls"])
    result = dict(run=plan["run"], expected_arm_valid=True, arm=plan["arm"], link=stats,
                  manifest_sha256=digest(folder/"manifest.json"), processes_sha256=digest(folder/"processes.json"),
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
        print(v, link["sender_cc"], "acked", link["acked"], "expiry", link["expired"], "pairs", link["timing"])
    return 0


if __name__ == "__main__":
    sys.exit(verdict(Path(sys.argv[1]), write=False))
