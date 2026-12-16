"""Print the prospective sequence and a single monotonic countdown. Never execute a step."""
import argparse
from pathlib import Path

from i1.common import now, require
from . import authority, readiness
from .q11 import remaining

SEQUENCE = """Prospective steps only. Each grant and command is separate.
1. Confirm rows 1 and 2 passed, host exclusive, no veto, all reviewers present.
2. Obtain student A decision. Record A grant. Operator starts readiness_row row-3 try 1 once.
3. Read durable begin.at. Reconcile settlement. Record a separate A review grant.
4. Operator requests readiness_review row-3 try 1. Run q11 and independently inspect raw references.
5. Only after an actual pass, ask the student for a fresh B decision. Silence or delay means stop.
6. Only after explicit yes, record a unique B grant. Recheck clocks, host, capacity, ports and veto.
7. Operator starts readiness_row row-4 try 1 once. Reconcile B settlement and obtain separate B review.
On any failure or veto stop and preserve the whole series. See i2/entry/Q11.md."""


def countdown(root, pre, post, margin, clock=now):
    series = readiness.series_of(root)
    state = readiness.Ladder(root, series.stable_id).ledger()
    require(not authority.vetoes(root), "series veto")
    begin = state.begin_of(3, 1)["at"]
    current = clock()
    end = begin+readiness.LIFECYCLE_WALL_US
    latest = end-readiness.planned_lifecycle_us()
    print(f"next={state.next()} A_begin_us={begin} now_us={current} elapsed_us={current-begin}")
    print(f"B_begin_by_us={latest} B_result_by_us={end} begin_left_us={latest-current} result_left_us={end-current}")
    require(state.next() in (("wait", (3, 1)), ("review", 3), ("start", 4, 1)), "outside A handoff")
    spare = remaining(begin, current, pre, post, margin)
    print(f"pre_us={pre} post_us={post} margin_us={margin} unallocated_us={spare}")
    print("Time estimate only. This grants no start.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path)
    for name in ("pre", "post", "margin"):
        parser.add_argument("--"+name+"-us", default=0, type=int)
    args = parser.parse_args()
    print(SEQUENCE)
    if args.root:
        try:
            countdown(args.root, args.pre_us, args.post_us, args.margin_us)
        except Exception as exc:
            print(f"HOLD {type(exc).__name__} {exc}")
            return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
