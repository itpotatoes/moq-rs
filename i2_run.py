"""I2 entry point. Refuses fail-closed by default, also when run by hand.

Every action needs a separately recorded, action-specific authorization whose
digest is given here, the canonical series root and the reviewed freeze
inventory digest it binds. This build verifies those gates and still refuses
live dispatch: the final freeze inventory and the W2 role release grant are
separate integration steps (W8 report, open questions).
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
    return authority.verify(root, args.authorization, action=args.action, target=args.target,
                            attempt=args.attempt, series_id=series.stable_id, inputs_sha256=args.inputs)


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    if not argv:
        print("i2_run.py: refused: no separately recorded action-specific authorization", file=sys.stderr)
        return REFUSED
    try:
        args = parse(argv)
        gates(args)
    except SystemExit:
        print("i2_run.py: refused: incomplete authorization arguments", file=sys.stderr)
        return REFUSED
    except Exception as exc:
        print(f"i2_run.py: refused: {type(exc).__name__}: {exc}", file=sys.stderr)
        return REFUSED
    print("i2_run.py: refused: live dispatch is not bound in this build "
          "(final freeze inventory and role release grant pending)", file=sys.stderr)
    return REFUSED


if __name__ == "__main__":
    sys.exit(main())
