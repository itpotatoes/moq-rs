"""Build the shared register deterministically. Never execute a fragment at merge time."""
import argparse
import ast
from hashlib import sha256
import json
from pathlib import Path
import re

from i1.common import decode, require
from i2.schema import CheckClass

ROOT = Path(__file__).resolve().parents[1]
VERSION = "mv.i2.hooks.1"
MARK = "<!-- I2 generated hook inventory -->"
DEPENDENCY = {"check_class", "witness", "input_or_action", "direction", "viewer",
              "interval", "dependents", "next_action"}


# W1 base registry, excluding refreshable line numbers. A retirement needs
# explicit review and a corresponding pin change. The two historical pairs
# sharing I1 edits remain grandfathered in this exact inventory only.
HISTORICAL = "cc09a4c64b935305a8cfd6f62709649f51aae12911963c6d0e8876eda6ecc592"


OWNED = "6c2ea6e3c6bec7775fa0a8891121e8fada347490b74e53f1e49244d99129e796"


def fingerprint(rows, deferred):
    frozen = [{k: v for k, v in row.items() if k != "line"} for row in rows]
    return sha256(json.dumps([frozen, deferred], sort_keys=True).encode()).hexdigest()


def test_method(root, assertion):
    names = assertion.split(".")
    require(len(names) >= 4 and all(s.isidentifier() for s in names)
            and names[-1].startswith("test_"), "test name")
    path = root.joinpath(*names[:-2]).with_suffix(".py")
    require(path.resolve().is_relative_to(root) and path.is_file(), "test module")
    tree = ast.parse(path.read_text())
    require(any(isinstance(node, ast.ClassDef) and node.name == names[-2] and
                any(isinstance(defn, ast.FunctionDef) and defn.name == names[-1] for defn in node.body)
                for node in tree.body), "missing test method")


def locate(root, h, *, owned=False, edits=None):
    path = (root / h["path"]).resolve()
    require(path.is_relative_to(root) and path.suffix in (".py", ".rs")
            and path.relative_to(root).as_posix() == h["path"], "hook path")
    source = path.read_text()
    require(h["before"] and h["before"] != h["after"], "ineffective mutation")
    hits = list(re.finditer(re.escape(h["before"]), source))
    n = h["occurrence"]
    require(type(n) is int and type(h["matches"]) is int and
            len(hits) == h["matches"] and 0 <= n < len(hits), "stale edit "+h["id"])
    if owned:
        site = hits[n]
        mutant = source[:site.start()]+h["after"]+source[site.end():]
        if edits is not None:
            edit = path, sha256(mutant.encode()).hexdigest()
            require(edit not in edits, "duplicate edit")
            edits.add(edit)
        if path.suffix == ".py":
            try:
                compile(mutant, str(path), "exec")
                require(ast.dump(ast.parse(source)) != ast.dump(ast.parse(mutant)), "comment-only edit")
            except SyntaxError as exc:
                raise ValueError("mutation syntax "+h["id"]) from exc
            if h["control_keys"] == "quinn":
                # W4 mutates the reversible Python delta, then compiles the
                # resulting Quinn sources and runs the detached Rust probe.
                probe = root/"i2/tests/capture/probe.rs"
                require(h["path"] == "i2/capture/quinn.py" and
                        h["assertion"] == probe.relative_to(root).as_posix()
                        and "fn main()" in probe.read_text(), "Quinn probe")
            else:
                test_method(root, h["assertion"])
        else:
            line = source[source.rfind("\n", 0, site.start())+1:site.start()]
            require("//" not in line and not h["before"].lstrip().startswith("//"), "Rust comment")
            require(re.fullmatch(r"[\w:]+", h["assertion"]), "Rust test name")
    return source.count("\n", 0, hits[n].start())+1


def merge(root=ROOT, check=False):
    index, manual = root/"i1/hooks.json", root/"HOOKS.md"
    data = decode(index.read_bytes())
    prior = {h["id"]: h for h in data["kept"] if "owner" in h}
    old = [h for h in data["kept"] if "owner" not in h]
    deferred = data.get("deferred", [])
    ids = {h["id"] for h in deferred}
    require(len(ids) == len(deferred) and len(old) + len(prior) == len(data["kept"]),
            "duplicate previous ID")
    historical = fingerprint(old, deferred)
    if root == ROOT:
        require(historical == HISTORICAL, "historical registry drift")
    if "inventory_sha256" in data:
        require(data["inventory_sha256"] == fingerprint(data["kept"], deferred), "prior inventory drift")
    pins = root/"i2/tests/replay/kills.json"
    expected = decode(pins.read_bytes()) if pins.is_file() else {}
    edits, additions = set(), []
    for row in old:
        require(row["id"] not in ids, "duplicate historical ID")
        ids.add(row["id"])
        row["line"] = locate(root, row)
    for path in sorted((root/"i2/hooks").glob("*.json")):
        fragment = decode(path.read_bytes())
        owner = fragment["owner"]
        require(fragment["version"] == VERSION and re.fullmatch("W[1-8]|W1B|INT2A|INT_FIX1|INT_FIX2|INT_FIX3|INT_FIX4", owner)
                and path.stem == owner.lower(), "fragment version or owner")
        for item in fragment["kept"]:
            key = item["id"]
            require(re.fullmatch(r"[A-Za-z0-9_.-]+", key) and key not in ids, "duplicate ID "+key)
            dep = item["dependency"]
            require(DEPENDENCY <= dep.keys() and all(dep[k] or dep[k] == 0 for k in DEPENDENCY)
                    and isinstance(dep["dependents"], list) and dep["dependents"]
                    and CheckClass(dep["check_class"]), "unclassified hook")
            require(item["assertion"] and item["control_keys"] and item["reason"], "missing test")
            line = locate(root, item, owned=True, edits=edits)
            row = dict(item, owner=owner, line=line)
            if key in expected:
                row["failure_sites"] = expected[key]
            if key in prior:
                require(fingerprint([row], []) == fingerprint([prior[key]], []),
                        "reassigned ID "+key)
            ids.add(key)
            additions.append(row)
    require(prior.keys() <= ids and additions, "missing retained ID or fragments")
    if root == ROOT:
        # Pin owned predicates separately from the mutable output file.
        baseline = sorted((h for h in additions if h["id"] in expected), key=lambda h: h["id"])
        require(len(baseline) == len(expected) and fingerprint(baseline, []) == OWNED,
                "reviewed edits or failure sites changed")
    data["i2_version"] = VERSION
    data["kept"] = old + sorted(additions, key=lambda row: row["id"])
    data["inventory_sha256"] = fingerprint(data["kept"], deferred)
    # Results stay prospective. Any source or test change invalidates the
    # previous generated register, including edits outside the exact site.
    inputs = {root/h["path"] for h in additions}
    inputs.update((root/"i2/tests").rglob("*.py"))
    inputs.update((root/"i2/tests").rglob("*.rs"))
    for path in (root/"i1/hooks.py", root/"i2/hook_merge.py", root/"moq-transport/src/i1/queue.json"):
        if path.is_file():
            inputs.add(path)
    data["i2_source_sha256"] = {str(p.relative_to(root)): sha256(p.read_bytes()).hexdigest()
                                for p in sorted(inputs)}
    lines = [MARK, "", "## I2 readiness hooks", "",
             f"Retained {len(old)} historical I1 sites. The {len(additions)} I2 edits below require "
             "fresh controls at integration. No historical kill establishes a current pass.", "",
             "Run `python -B -m i2.hook_merge --check` after preparing the pinned dependency. "
             "Run named Python IDs with `python -I -B i1/hooks.py NEW_DIRECTORY ID ...`. "
             "The JSON register carries the complete dependency table.", "",
             "| ID | Owner | Site | Class | Assertion |", "|---|---|---|---|---|"]
    for h in data["kept"][len(old):]:
        lines.append(f'| `{h["id"]}` | {h["owner"]} | {h["path"]}:{h["line"]} | '
                     f'{h["dependency"]["check_class"]} | `{h["assertion"]}` |')
    outputs = {index: json.dumps(data, indent=2, ensure_ascii=False)+"\n",
               manual: manual.read_text().partition(MARK)[0].rstrip()+"\n\n"+"\n".join(lines)+"\n"}
    for file, content in outputs.items():
        if file.read_text() != content:
            require(not check, "stale register "+file.name)
            file.write_text(content)
    return len(old), len(additions)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    print(merge(check=parser.parse_args().check))
