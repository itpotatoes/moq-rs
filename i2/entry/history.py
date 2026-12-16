"""Reconcile grant records and their durable consumption with a series history."""
from collections import Counter

from i1.common import digest, encode, integer, require
from i1.launch import load
from . import authority


def receipts(root, series_id):
    folder = authority.folder(root)
    spent = {}
    for path in (folder/"consumed").glob("*"):
        sha = path.name
        grant = authority.load(root, sha)
        row = load(path)
        at = integer(row["at"], grant.issued_us, grant.not_after_us)
        require(grant.series_id == series_id and not path.is_symlink() and path.read_bytes() == encode(dict(
            version=authority.VERSION, authorization=sha, action=grant.action, target=grant.target,
            attempt=grant.attempt, at=at)), "spend drift")
        spent[sha] = grant
    boots = {}
    for path in (folder/"bootstrap").glob("*"):
        row = load(path)
        require(path.name in spent and spent[path.name].action in authority.BOOT and not path.is_symlink()
                and path.read_bytes() == encode(dict(version=authority.VERSION, authorization=path.name,
                   run=row["run"], at=integer(row["at"]))), "bootstrap drift")
        boots[path.name] = row["run"]
    return spent, boots


def ladder(ladder, rows, state):
    from .readiness import ROWS, ADOPTION, STORAGE
    root = ladder.root
    spent, boots = receipts(root, ladder.series_id)
    counts, runs, reviews = Counter(), {}, set()
    suites, attempts = set(), set()
    for row in rows:
        kind, n = row["kind"], row.get("row")
        spec = ROWS[n-1] if n else None
        if kind == "result":
            if spec.kind == "udp" and row["reserved"]:
                path = root/"udp"/spec.slot.profile/str(row["start"])
                suites.add(path)
                if row["signed"]:
                    from i2.link.suite import sealed
                    sealed(path, row["signed"])
            elif spec.kind == "media" and row.get("retained"):
                path = ladder.path/f"row-{n}"/row["run"]
                require(any(run == row["run"] == boots.get(sha) for sha, run in runs.items()),
                        "missing bootstrap")
                for name, sha in row["retained"].items():
                    require((path/name).is_file() and digest((path/name).read_bytes()) == sha, "retained evidence")
            continue
        if kind == "refused":
            continue
        sha = row["authorization"]
        grant = spent.pop(sha, None)
        target = f"row-{n}" if n else ADOPTION if kind == "adopt" else STORAGE
        counts[(kind, target)] += 1
        action, number = "readiness_review", counts[(kind, target)]
        if kind == "begin":
            action = "udp_suite" if spec.kind == "udp" else "readiness_row"
            number = row["start"]
            runs[sha] = row["run"]
            if spec.kind == "media":
                attempts.add(ladder.path/target/row["run"])
        elif kind == "handoff":
            number = state.results[n][-1]["start"]
            path = ladder.path/f"handoff-{row['profile']}.json"
            require(path.is_file() and digest(path.read_bytes()) == row["document"], "handoff document")
        elif kind == "review" and row["start"]:
            from i2 import schema as c
            from . import review
            number = row["start"]
            att = c.Attempt(spec.slot, number, row["run"], row["manifest"])
            path = ladder.path/f"row-{n}"/row["run"]
            report = review.retained(path, row["report"], att, row["disposition"])
            require(report["entry"] == row["evidence_sha256"] and report["actual_media_us"] == row["media_us"],
                    "reviewed start drift")
        require(grant and grant.target == target and grant.action == action and grant.attempt == number
                and grant.review_sha256 == row["review"] and grant.inputs_sha256 == row["inputs"]
                and row["review"] not in reviews, "review or receipt drift")
        reviews.add(row["review"])
    require(all(g.action == "comparison_step" for g in spent.values()), "unreconciled readiness spend")
    require(all(runs.get(k) == run for k, run in boots.items() if k not in spent), "bootstrap run")
    if state.open:
        n, start = state.open
        if ROWS[n-1].kind == "udp":
            path = root/"udp"/ROWS[n-1].slot.profile/str(start)
            if path.is_dir():
                suites.add(path)
                # A lost parent can leave only the directory, even before sync.
                state.open_suite = state.open
    require({p for p in (root/"udp").glob("*/*") if p.name.isdigit()} == suites, "suite directories")
    require(all(p.is_dir() and p.resolve() == p for p in suites), "suite directories")
    require(set(ladder.path.glob("row-*/*")) <= attempts, "unexpected media attempt")


def comparison(root, series_id, state, inputs, current):
    spent, boots = receipts(root, series_id)
    by_review = {p.review_sha256: p for p in state.attempted if p != current}
    for sha, a in spent.items():
        if a.action != "comparison_step":
            continue
        p = by_review.pop(a.review_sha256, None)
        require(p and a.target == p.slot_id and a.attempt == p.number and a.inputs_sha256 == inputs
                and boots.get(sha, p.run) == p.run, "comparison receipt drift")
        if (root/"attempts"/p.run/"guard.end").is_file():
            require(boots.get(sha) == p.run, "comparison bootstrap")
    require(not by_review, "missing comparison spend")
    from . import review
    for result in state.results:
        if result.disposition.entry == "yes" and result.safe:
            path = root/"attempts"/result.attempt.run
            doc = review.retained(path, result.evidence_sha256, result.attempt, digest(result.disposition.dumps()))
            require(doc["actual_media_us"] == result.actual_media_us and doc["terminal"] ==
                    (result.protocol_terminal.as_dict() if result.protocol_terminal else None), "comparison drift")
