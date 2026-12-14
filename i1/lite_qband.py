"""The single v3.3 amendment. Keep the v3.2 series, direct run and failed suites immutable."""
import os
from pathlib import Path
import time

from i1.common import digest, encode, now, require
from i1.launch import load
from i1.pins import PLAN, REPO

ROOT = Path("/home/yjlee/Skew_offsync/runs/i1_lite_explore_20261214")
SCOPE = PLAN/"I1/I1_SCOPE_v3_3.md"
SCOPE_SHA = "5286bdac7dce6e447a772861186207184af1a52e0257047e19afccc707d8885e"
DIRECT = "18f11ffb5ff29ddd"
BASE = "06b2e23f96bbf70f0bcb21469cda833af20d47e122438b7aba1f16396d736555"
HISTORY = "c999ab1660afc034e73f9ac99aa1887a5fd9dbf945775eef5854895d7d2e5a18"
WRAPPERS = {"i1_lite.py", "i1/lite.py", "i1/lite_entry.py", "i1/lite_qband.py"}
EDITS = WRAPPERS | {"i1/lite_reduce.py", "i1/test_qband.py", "i1/hooks.json", "HOOKS.md"}
NOTE = "EXPLORATORY I1-LITE only. The A6 delay band was adopted after two failed suites."
LIMITATION = "added one-way delay held within 10 ± 2 ms"
LIMITED = "pass with limitation"
STAGES = ("latency", "saturation", "burst", "high_peak")


def check_build(root, build):
    """Allow only the reviewed Python and hook delta from the pinned direct build."""
    old = load(root/DIRECT/"build.json")
    require(digest(encode(old)) == BASE, "direct build")
    def fixed(doc):
        return dict(doc, commit=None, files={k:v for k,v in doc["files"].items() if k not in EDITS})
    require(fixed(build) == fixed(old), "v3.3 changed inputs")


def check_history(records):
    prior = {k:v for k,v in records.items() if k.startswith(
        ("direct-try-", DIRECT+"/", "qualification-1/", "qualification-2/"))}
    require(digest(encode(prior)) == HISTORY, "v3.3 requires the original direct run and two failures")


def eligibility(root, expected):
    require(root == ROOT == root.resolve() and expected[str(SCOPE)] == SCOPE_SHA, "v3.3 scope")
    wrappers = {str(REPO/p) for p in WRAPPERS} | {str(SCOPE)}
    def fixed(pin):
        return {k:v for k,v in pin.items() if k not in wrappers}
    for n in (1, 2):
        result = load(root/f"qualification-{n}"/"outcome.json")
        require(result["passed"] is False and fixed(result["pin"]) == fixed(expected),
                "v3.3 requires two failed suites with identical A6 pins")
    require({p.name for p in root.glob("qualification-*")} <=
            {"qualification-1", "qualification-2", "qualification-3"}, "suite register")


def latency(verified):
    down, up = (verified[side]["endpoint_delay_us"] for side in ("down", "up"))
    require(len(down) == len(up) == 30, "60 latency probes")
    delays = down + up
    late = [x for x in delays if x > 11_000]
    if min(delays) < 9_000 or max(delays) > 12_000 or len(late) > 2:
        verdict = "fail"
    else:
        verdict = LIMITED if late else "pass"
    return dict(verdict=verdict, probes=len(delays), above_11000_us=late, max_us=max(delays))


def decision(results):
    verdict = "fail"
    if set(results) == set(STAGES) and all(results[k]["verdict"] == "pass" for k in STAGES[1:]):
        verdict = results["latency"]["verdict"]
    require(verdict in ("pass", LIMITED, "fail"), "unknown verdict")
    return dict(verdict=verdict, passed=verdict != "fail", note=NOTE,
                limitation=LIMITATION if verdict == LIMITED else None)


def snapshot():
    # As in A6, use only process names and CPU ticks. Match PID and start time.
    result = {}
    for path in Path("/proc").glob("[0-9]*/stat"):
        try:
            pid = int(path.parent.name)
            if pid == os.getpid():
                continue
            raw = path.read_bytes()
            end = raw.rindex(b")")
            fields = raw[end+2:].split()
            name = raw[raw.index(b"(")+1:end].decode(errors="replace")
            result[pid, int(fields[19])] = (name, int(fields[11])+int(fields[12]))
        except (OSError, ValueError, IndexError):
            continue  # Process exited or is not visible.
    return result


def host():
    start = now()
    before = snapshot()
    time.sleep(.45)
    after = snapshot()
    stop = now()
    busy = []
    for key, (comm, cpu) in after.items():
        if key in before and (ticks := cpu-before[key][1]) > 0:
            busy.append(dict(pid=key[0], comm=comm, ticks=ticks))
    return dict(start_us=start, stop_us=stop, hz=os.sysconf("SC_CLK_TCK"),
                load_milli=[round(x*1000) for x in os.getloadavg()],
                busy=sorted(busy, key=lambda x:-x["ticks"]))
