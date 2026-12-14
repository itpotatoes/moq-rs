"""Shared wire arithmetic and strict JSON. No private planner state."""
import json
import re
from hashlib import sha256
from time import CLOCK_MONOTONIC, clock_gettime_ns

SCHEMA = "mv.i1.2"
CLOCK = "CLOCK_MONOTONIC"
CLASSES = ("slow", "fast", "fast")
TIMELY = 150_000
O = 14_700_000
D = 17_000_000
RUN = re.compile("[0-9a-f]{16}")


def now():
    return clock_gettime_ns(CLOCK_MONOTONIC) // 1000


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def integer(n, low=0, high=2**64-1):
    require(type(n) is int and low <= n <= high, f"integer outside {low}..{high}")
    return n


def digest(data):
    return sha256(data).hexdigest()


def encode(obj):
    return (json.dumps(obj, ensure_ascii=False, sort_keys=True,
                       separators=(",", ":"), allow_nan=False) + "\n").encode()


def unique(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, f"duplicate key {key}")
        result[key] = value
    return result


def reject(value):
    raise ValueError(f"not an integer: {value}")


def decode(data):
    return json.loads(data.decode("utf-8"), object_pairs_hook=unique,
                      parse_float=reject, parse_constant=reject)


def u(j):
    return 1_000_000 * j // 90


def g(i):
    return u(3*i)


def tick_size(j):
    return 32 + 2 * (8000*(j+1)//90 - 8000*j//90)


def tick_event(j):
    return 0 if j % 3 else j//3 + 1


def layers(i, row):
    for k in range(16):
        t = (i+k) % 16
        size, points = row[t]
        if size:
            yield t, "base", size//2, points
            yield t, "enh", size-size//2, points


def occupancy(row):
    return sum(1 << t for t, (size, _) in enumerate(row) if size)
