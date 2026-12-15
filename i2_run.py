"""I2 entry point. Refuses fail-closed by default, also when run by hand.

Every action needs a separately recorded, action-specific authorization whose
digest is given here, the canonical series root and the reviewed freeze
inventory digest it binds. After those read-only gates it dispatches exactly one
readiness action on the reviewed candidate or a comparison step on the
adopted freeze. A comparison also requires the digest of an existing W1
Permission under permissions/<digest>.json. This entry never records an
authorization and never creates a series root or ladder.
"""
import argparse
from pathlib import Path
import sys

REFUSED = 2


def parse(argv):
    from i2.entry import authority
    p = argparse.ArgumentParser(prog="i2_run.py", description=__doc__)
    p.add_argument("action", choices=authority.ACTIONS)
    p.add_argument("--root", required=True)
    p.add_argument("--authorization", required=True)
    p.add_argument("--inputs", required=True)
    p.add_argument("--target", required=True)
    p.add_argument("--attempt", required=True, type=int)
    p.add_argument("--permission", help="SHA-256 of the one W1 comparison permission")
    return p.parse_args(argv)


def gates(args):
    """Every check reads only; nothing is created, consumed or reserved here."""
    from i1.common import require
    from i2 import cursor
    from i2.entry import authority
    root = Path(args.root)
    require(root.is_absolute() and root.resolve() == root and root.is_dir(), "canonical series root")
    with (root/"history").open("rb") as f:
        series = cursor.Series.loads(f.readline())
    require(series.root == str(root), "series identity")
    require((args.action == "comparison_step") == bool(args.permission), "comparison permission required")
    authority.verify(root, args.authorization, action=args.action, target=args.target,
                     attempt=args.attempt, series_id=series.stable_id, inputs_sha256=args.inputs)
    return series


def main(argv=None, *, bindings=None):
    """`bindings` is for tests only (inert participants in a temporary root)."""
    argv = sys.argv[1:] if argv is None else argv
    if not argv:
        print("i2_run.py: refused: no separately recorded action-specific authorization", file=sys.stderr)
        return REFUSED
    try:
        args = parse(argv)
        series = gates(args)
        from i2.entry import runner
        if bindings is not None:
            from i1.common import require
            require(args.action != "comparison_step", "no injected comparison binding")
            from i2.entry import freeze, readiness
            state = readiness.Ladder(Path(series.root), series.stable_id).ledger()
            require(state.inputs == args.inputs, "retry inputs")
            freeze.candidate(Path(series.root), args.inputs)
            bound = bindings
        else:
            bound = runner.frozen(args.root, args.inputs, args=args, series=series)
    except SystemExit:
        print("i2_run.py: refused: incomplete authorization arguments", file=sys.stderr)
        return REFUSED
    except Exception as exc:
        print(f"i2_run.py: refused: {type(exc).__name__}: {exc}", file=sys.stderr)
        return REFUSED
    try:
        state = runner.dispatch(args, series, bound)
    except (runner.Refused, OSError, ValueError, KeyError, TypeError) as exc:
        if (Path(args.root)/"authority"/"consumed"/args.authorization).exists():
            print(f"i2_run.py: spent action interrupted: {exc}", file=sys.stderr)
            return 1
        # Refused before its authorization was spent; the ladder records the refusal.
        print(f"i2_run.py: refused: {exc}", file=sys.stderr)
        return REFUSED
    print(f"i2_run.py: dispatched {args.action} {args.target} try {args.attempt}: next {state['next']}",
          file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
