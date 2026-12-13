"""Create a separate clean-build pin before any launch. Never trust paths in a run."""
from hashlib import file_digest
import json
from pathlib import Path
import subprocess

from fixture import OUT, WORK, digest, require

BIN = WORK / "target/release"
HARNESS = OUT / "harness/main"
TRACKED = WORK / "skew-moq-spike/ratecap_main"
ORIGINAL = Path("/home/yjlee/바탕화면/Skew/analysis_workspace/20261212_mv_bed/a5_diag")
DESIGNS = {
    "DESIGN.md": "c431e6c97470950e8bd2ab6b46411526b48355a5ea689bed9f663cd3e88b4773",
    "DESIGN_ADDENDUM.md": "093d58560488a0c425317a483028f6899bf555f21bac7cff7534f43d98e06d1f",
}


def git(*args):
    return subprocess.check_output(["git", *args], cwd=WORK, text=True).strip()


def clean_head():
    require(not git("status", "--porcelain"), "dirty source tree")
    return git("rev-parse", "HEAD")


def hashes():
    sources = sorted(TRACKED.glob("*.py"))
    tracked = git("ls-files", "--", "skew-moq-spike/ratecap_main/*.py").splitlines()
    require([p.name for p in sources] == sorted(Path(name).name for name in tracked),
            "harness inventory")
    result = {}
    for source in sources:
        path = HARNESS/source.name
        result[str(path)] = digest(path)
        require(result[str(path)] == digest(TRACKED/path.name), "harness differs from source")
    for name, expected in DESIGNS.items():
        require(digest(ORIGINAL/name) == expected, "design freeze mismatch")
        result[str(ORIGINAL/name)] = expected
    for path in (BIN/"moq-relay-ietf", BIN/"a5_client", BIN/"a5_ratecap"):
        with path.open("rb") as source:
            result[str(path)] = file_digest(source, "sha256").hexdigest()
    q = OUT/"qualification_pinned"/"verdict.json"
    verdict = json.loads(q.read_text())
    require(verdict["passed"] and verdict["pin"]["binary"] == result[str(BIN/"a5_ratecap")]
            and verdict["pin"]["source"] == result[str(HARNESS/"link.py")]
            and verdict["pin"]["generator"] == result[str(HARNESS/"qualify.py")], "qualification mismatch")
    result[str(q)] = digest(q)
    return result


def pin_path(head):
    return OUT / "pins" / (head + ".json")


def pinned_build():
    head = clean_head()
    pin = json.loads(pin_path(head).read_text())
    require(pin == dict(head=head, worktree_changes="", sha256=hashes()),
            "build or harness differs from pin")
    return pin


if __name__ == "__main__":
    revision = clean_head()
    subprocess.run(["cargo", "build", "--release", "--offline", "--locked", "--jobs", "6", "--bin", "a5_client", "--bin", "moq-relay-ietf", "--bin", "a5_ratecap"], cwd=WORK, check=True)
    receipt = dict(head=revision, worktree_changes="", sha256=hashes())
    require(clean_head() == revision, "source changed during build")
    target = pin_path(revision)
    target.parent.mkdir(exist_ok=True)
    with target.open("x") as output:
        json.dump(receipt, output, indent=2, sort_keys=True)
        output.write("\n")
    print("Pinned", target, digest(target))
