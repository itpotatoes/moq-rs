"""I2 §4 and §7.1 absolute offsets. Fixed before spawn and never adjusted."""
from dataclasses import dataclass

from i1.common import integer, require
from i1.schema import limits
from i2 import plan, schema as c

LEAD_US = 20_000_000                      # t0 = B + 20 s
READY_US = 18_000_000                     # every live generation read back by B+18 s
PUBLISH_US = (18_500_000, 19_000_000)     # one durable publication, inclusive
OBSERVE_US = 19_750_000                   # each participant observes by t0-250 ms
SAMPLE_US = 100_000                       # safety grid from B
# Seconds after t0, in µs: close target, O, D, join, child watchdog, graceful stop, hard reap.
FIELDS = ("close", "O", "D", "join", "watchdog", "stop", "reap")
TABLE = {
    "lifecycle": (1_450_000, 1_700_000, 4_000_000, 6_000_000, 8_000_000, 10_000_000, 12_000_000),
    "pressure": (4_450_000, 4_700_000, 7_000_000, 9_000_000, 11_000_000, 13_000_000, 15_000_000),
    "concurrent": (14_450_000, 14_700_000, 17_000_000, 19_000_000, 21_000_000, 23_000_000, 25_000_000),
}
FAMILY = {c.Fixture.LIFE_A: "lifecycle", c.Fixture.LIFE_B: "lifecycle", c.Fixture.PRESSURE: "pressure",
          c.Fixture.CONCURRENT: "concurrent", c.Fixture.COMPARISON: "concurrent"}
DURATION_US = {"lifecycle": 1_000_000, "pressure": 4_000_000, "concurrent": 14_000_000}
INHERITED = {30: "lifecycle", 120: "pressure", 420: "smoke"}


@dataclass(frozen=True)
class Deadlines:
    B: int
    t0: int
    ready: int
    publish_from: int
    publish_to: int
    observe: int
    close: int
    O: int
    D: int
    join: int
    watchdog: int
    stop: int
    reap: int
    duration: int

    def absolute(self):
        return {f: getattr(self, f) for f in ("B", "t0", "ready", "publish_from", "publish_to",
                                               "observe", *FIELDS)}


def deadlines(slot, B):
    """B is fixed before any spawn. Cross-check the inherited limits, never adapt them."""
    family = FAMILY.get(slot.fixture)
    require(family is not None, "no media timeline")
    rel = TABLE[family]
    integer(B, 1, 2**64-1-LEAD_US-rel[-1])
    inherited = limits(INHERITED[plan.setup(slot).pictures])
    require(tuple(inherited[f+"_us"] for f in FIELDS) == rel, "offset table")
    require((inherited["lead_us"], inherited["ready_us"], inherited["release_from_us"],
             inherited["release_to_us"], inherited["observe_us"]) ==
            (LEAD_US, READY_US, *PUBLISH_US, OBSERVE_US), "release offsets")
    require(inherited["duration_us"] == DURATION_US[family], "media duration")
    t0 = B + LEAD_US
    return Deadlines(B, t0, B+READY_US, B+PUBLISH_US[0], B+PUBLISH_US[1], B+OBSERVE_US,
                     *(t0+x for x in rel), DURATION_US[family])
