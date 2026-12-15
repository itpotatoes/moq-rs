"""Consume X/release.rs socket and writer facts after reap (mv.i2.w8fix.wire.1)."""
from i1.common import RUN, digest, encode, integer, require
from i1.launch import immutable, load
from i2 import schema as c
from i2.capture.storage import LIMITS
from .verify import inventory, verify_stage, SHARD

FIELDS = set("version role run process arm start through stop finish rows bytes shards attempted persisted "
             "lost truncated eagain granted_sends_after_t0 discarded status".split())


def facts(root, run, process, status):
    require(RUN.fullmatch(process), "proxy generation")
    x = load(root/"proxy.facts")
    require(set(x) == FIELDS and x["version"] == "mv.i2.proxy.facts.1" and x["run"] == run
            and x["role"] == "proxy" and x["process"] == process and x["status"] == status
            and load(root/"proxy.arm") == dict(version="mv.i2.proxy.arm.1", run=run, role="proxy",
                                               process=process, arm=x["arm"]), "proxy binding")
    require(x["attempted"] == x["persisted"] and len(x["attempted"]) == 2
            and sum(integer(n) for n in x["attempted"]) == integer(x["rows"])
            and integer(x["shards"]) == (x["rows"]+SHARD-1)//SHARD
            and integer(x["lost"]) == integer(x["truncated"]) == 0 and x["eagain"] is True
            and len(x["discarded"]) == 4 and all(integer(n) >= 0 for n in x["discarded"])
            and integer(x["arm"]["at"]) <= integer(x["start"]) <= integer(x["through"]) <= integer(x["stop"]),
            "proxy counts")
    return x


def assemble(root, attempt, d, process, exit_at, code, end, pin):
    """Never manufacture a capture for a failed or partial stage."""
    x = facts(root, attempt.run, process, "done")
    require(integer(code) == 0 and d.B <= x["start"] < d.t0 and d.D <= x["through"] <= x["stop"]
            <= exit_at <= d.join and x["discarded"] == [0]*4 and integer(x["granted_sends_after_t0"])
            == integer(end["generated"]), "proxy exit")
    path = root/"proxy"
    raw = set(inventory(path))-{"capture"}
    require(raw == {"settings", *(f"proxy.{n:04d}" for n in range(x["shards"]))}
            and sum((path/n).stat().st_size for n in raw) == integer(x["bytes"])
            and load(path/"settings")["t0"] == d.t0, "proxy byte inventory")
    capture = dict(header=c.Header.for_attempt(attempt, "proxy.media").as_dict(), pin=pin, exit=code,
                   rows=dict(proxy=x["rows"], tx=0, rx=0), sockets=[[x["arm"], x["finish"]]],
                   **{k: x[k] for k in ("start", "through", "stop", "eagain", "process", "lost", "truncated")})
    held = sum(max(p.stat().st_size, p.stat().st_blocks*512) for p in (*path.iterdir(), *root.glob("proxy.*"))
               if p.is_file())
    if not (path/"capture").exists():
        require(held+8192 <= LIMITS["proxy"], "proxy capture quota")
        immutable(path/"capture", capture)
    require(encode(capture) == (path/"capture").read_bytes(), "changed capture")
    hashes = inventory(path)
    sha = digest(encode(hashes))
    if not (root/"proxy.inventory").exists():
        immutable(root/"proxy.inventory", hashes)
    require(load(root/"proxy.inventory") == hashes, "proxy inventory")
    stage = verify_stage(path, attempt, "media", pin, hashes)
    trace = stage.trace
    require(trace.counts == x["persisted"] and not trace.faults and not trace.pending
            and sum(item[-1] >= d.t0 for item in trace.sent) == x["granted_sends_after_t0"],
            "proxy replay")
    return sha
