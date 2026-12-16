"""Print the prospective sequence and a diagnostic clock snapshot. Never execute a step."""
import argparse
from pathlib import Path

from i1.common import now, require
from . import authority, readiness
from .q11 import elapsed

SEQUENCE = """RECORD 11 and RECORD 13. Print only. B is conditional on an actual A pass.
1. Require reviewed RSS repair and candidate, rows 1 and 2 passed, host exclusive, student watching with live go-ahead.
2. Record three advance grants with individual review digests and windows for A start, A review and B start.
3. Recheck veto before every spend. Start readiness_row row-3 try 1 once. Read durable begin.at.
4. Require readiness_review row-3 try 1 pass, then pinned q11 PASS and fresh next ('start', 4, 1).
5. Only with a valid B grant and no veto, start readiness_row row-4 try 1 once.
6. Verify A and B durable begin-to-result spans total at most 120 s. Exclude the gap. Obtain B review separately.
7. Any HOLD, veto or missed window stops. Preserve evidence. Never retry, shorten review or extend time.
See i2/entry/Q11.md for the conditional operator command."""


def snapshot(root, clock=now):
    series = readiness.series_of(root)
    state = readiness.Ladder(root, series.stable_id).ledger()
    require(not authority.vetoes(root), "series veto")
    begin = state.begin_of(3, 1)["at"]
    current = clock()
    require(state.next() in (("wait", (3, 1)), ("review", 3), ("start", 4, 1)), "outside A handoff")
    print(f"next={state.next()} A_begin_us={begin} now_us={current} elapsed_us={elapsed(begin, current)}")
    print("Elapsed time is diagnostic only. Check individual grant windows. This grants no start.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path)
    args = parser.parse_args()
    print(SEQUENCE)
    if args.root:
        try:
            snapshot(args.root)
        except Exception as exc:
            print(f"HOLD {type(exc).__name__} {exc}")
            return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
