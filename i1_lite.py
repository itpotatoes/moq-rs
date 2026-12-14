"""I1-LITE v3.2. One explicit command per attempt, classification or offline replay."""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from i1.lite import SLOTS, classify, launch, qualify, exclusive


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path, help="private series directory")
    cmd = parser.add_subparsers(dest="action", required=True)
    cmd.add_parser("launch").add_argument("slot", choices=SLOTS)
    cmd.add_parser("qualify")
    review = cmd.add_parser("classify")
    review.add_argument("run")
    review.add_argument("label", choices=("setup failure", "ran", "crashed"))
    review.add_argument("reason")
    reduce = cmd.add_parser("reduce")
    reduce.add_argument("run")
    reduce.add_argument("output", type=Path, help="fresh output directory")
    args = parser.parse_args()
    root = args.root.resolve()
    if args.action == "reduce":
        from i1.lite_reduce import export
        return export(root, args.run, args.output)
    root.mkdir(mode=0o700, exist_ok=True)
    with exclusive(root/"series.lock"):
        if args.action == "qualify":
            return qualify(root)
        if args.action == "classify":
            return classify(root, args.run, args.label, args.reason)
        return launch(root, args.slot)


if __name__ == "__main__":
    sys.exit(main())
