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


OWNED = "a366ef6018f935611cde228c4afe8e57348aeae0502548244d836addbdd36466"


# Only the complete pre-W8 inventory may make this one-way transition.
BASE_INVENTORY = "d2c6eac39c29c3dfd3ee31551805b5d85a7560cb047fbdbe29a15c7b02d6ba62"
MIGRATED_HISTORICAL = "630c25e848e061eac920397c60ba1a7e8a79bbc265ccb14115cc250052d1ebe9"

# Old and new row fingerprints include occurrence, test and exact failure
# sites. The class is the measurement at cb7e7a7, kept for provenance.
MIGRATIONS = {
    "int2a_caps": (
        "e724485597642536e2aba78c6fe9c075987640d23ff27684d6485dc56a170348",
        "710a47c9e5d9b215b99b4b09f3d920d24caade7722c042020d4875c0375fdf0b", "BUILD_FAIL"),
    "locked_revocation": (
        "ab9d037fc634f655f36379e31a5ad95703e06fac99b3a45a47d9c19ece1a9aa9",
        "f302848cb8b0668f193b9659776523763f809c89792a1fab065afbcb8382cf78", "KILLED_NEWPIN"),
    "overflow_evidence": (
        "7b58cb9247e48c69346059aa70d707ab95990aec1b7245100ac03f11227bf28d",
        "0395b9d221f9be2553d8d6669346ced86989a7ced69eeb05d32bdd4cac351070", "FAILED_ELSEWHERE"),
    "w1b_cursor_clean_zero": (
        "a66314167a9736e2c8a75e0f8230af08de7fad928b87a9c54240258a9d725d89",
        None, "SURVIVED"),
    "w1b_cursor_durable": (
        "8eb2034314a85fc8e506a01703b5105d8a6de64b076d37fd2cd76d6c6f8630ed",
        "2d0eff578d8ac2efc70ab7f452e10ec41fb41f8e596fd693e996d66e5c1edfdf", "KILLED_PINNED"),
    "w1b_cursor_flush": (
        "f025609c1f2eb9e7af1c86d496207c152b388273dcb3880156c73d82a496fa10",
        "847d27d457425654420aac246807c14bb2ff24627fb9a1da9a56f20966c71e65", "KILLED_PINNED"),
    "w1b_cursor_produced": (
        "5dece7178a7fafb136b24e6af49e521fc632b41f96107697fdbf3ee2c770f261",
        "3378e199dac96294b2b7f7edc218242ed8eaed15fbd22f06b0c344f882f16171", "SURVIVED"),
    "w1b_cursor_settled": (
        "2ca2a40fd3ec984e67a71a659368c459a922d74e6645383ab3c08b623278ed71",
        "77fad4403d668b3c27e03cda4419664054f77717a1d316d6ccfbaecb8a3fbc19", "KILLED_PINNED"),
    "w2_late_decision": (
        "aafe4116079302643d22c12a54a72017da38fc56c32795fbcafdcb2704921078",
        "c9f7e4ed281c0407ecf1a0bec8d7d1ac7ca342236220fcec912265e12faa19a9", "SURVIVED"),
    "w4_loss_stop": (
        "ed61fceec82996c78fd76cc5149dbef9024264f46d5a7889582fbd206b7d45d2",
        "f2d6342edf40350cd253b14805036811d43835da7cc1dc2063a4a5a6bff140ac", "KILLED_NEWPIN"),
    "w5_closing": (
        "7c35359d9ade8c89383f13447e38fec5e5d3f5dd25f6a49bbd1c78dd9b07ce92",
        None, "SURVIVED"),
    "w5_outcome": (
        "46aecc446d8d821804cae1502cb89618dbb056d82463182a3f535fd8628a7984",
        "134bed7dfbb69ef6edb0bedf7c73f846d98a816271afd5e7efbd1e03e7d152ff", "KILLED_PINNED"),
    "w5_service": (
        "6d0ec24b838a76c534035db3bb704d0c28a403e80ccd1302652e7d2f51c85387",
        "ca413ad5b5b82fee5ce0b0ec8d26b8fd8eb9795b0cb25ef6e3b038133b73c0e7", "KILLED_PINNED"),
    "w6_watchdog_send": (
        "3d0058bd6af555722ccc35a6915be1a568ec8a8b3f8c549f51e1c83056566fba",
        "9b1899e306ab759517f485d001698c6e66f6a7897a18933a96e2a016e2bbf716", "KILLED_NEWPIN"),
    "w7_control_bytes": (
        "a8ca8e17066ec3486016dff2055f6f2cba3aae2a79faee8df22006c86ad3d9dd",
        None, "SURVIVED"),
    "w7_control_count": (
        "51c272983d8b72a20bb51fe5e5be2fecb365b55703d1b1af45b74a03e31fff0a",
        None, "SURVIVED"),
}

RETIREMENTS = {
    "w1b_cursor_clean_zero": "The independent CLEAN duration condition already excludes zero elapsed. Positive time with zero production stops regardless of verdict.",
    "w5_closing": "The checked binding equates closing_batch_valid and the separately required event validity.",
    "w7_control_bytes": "The final wire charge replaces this initial value before use.",
    "w7_control_count": "The final object count replaces this initial value before use.",
}

# Only historical rows have no fragment from which to read their new form.
HISTORICAL_UPDATES = {
    "overflow_evidence": dict(before='self.lose(at,role,"queue");',
                              failure_at="moq-transport/src/i1/record.rs:400:17"),
    "locked_revocation": dict(matches=2, occurrence=1,
                              failure_at="moq-transport/src/session/wiring/interlock.rs:77:9",
                              failure_reason="assertion failed: link.live()"),
}


def fingerprint(rows, deferred):
    frozen = [{k: v for k, v in row.items() if k != "line"} for row in rows]
    return sha256(json.dumps([frozen, deferred], sort_keys=True).encode()).hexdigest()


def migrate(data, old, prior):
    """Validate both generations, retaining the original rows outside kept."""
    first = "i2_migration_history" not in data
    if first:
        require(data.get("inventory_sha256") == BASE_INVENTORY, "unreviewed migration base")
    historical = HISTORICAL if first else MIGRATED_HISTORICAL
    require(fingerprint(old, data.get("deferred", [])) == historical, "historical registry drift")
    current = {row["id"]: row for row in old} | prior
    history = data.setdefault("i2_migration_history", {})
    if not first:
        require(history.keys() == MIGRATIONS.keys(), "migration history drift")
    for key, (before, after, measured) in MIGRATIONS.items():
        if first:
            require(key in current, "missing migration input "+key)
            history[key] = dict(original=current[key].copy(), measured_at_cb7e7a7=measured)
            if key in HISTORICAL_UPDATES:
                current[key].update(HISTORICAL_UPDATES[key])
        record = history[key]
        require(record["original"]["id"] == key and record["measured_at_cb7e7a7"] == measured
                and fingerprint([record["original"]], []) == before, "migration history drift "+key)
        if after is None:
            require(key in RETIREMENTS and (first or key not in current), "retired ID "+key)
        elif not first or key in HISTORICAL_UPDATES:
            require(key in current and fingerprint([current[key]], []) == after, "migration drift "+key)
    require(fingerprint(old, data.get("deferred", [])) == MIGRATED_HISTORICAL,
            "historical migration drift")
    return first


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
    if "inventory_sha256" in data:
        require(data["inventory_sha256"] == fingerprint(data["kept"], deferred), "prior inventory drift")
    migrating = root == ROOT and migrate(data, old, prior)
    if root == ROOT:
        require(ids.isdisjoint(RETIREMENTS), "retired ID deferred")
        ids.update(RETIREMENTS)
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
                if migrating and key in MIGRATIONS:
                    require(fingerprint([row], []) == MIGRATIONS[key][1], "reassigned ID "+key)
                else:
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
    # Rust named assertions live in integration tests and inline libtests.
    for crate in ("moq-transport", "moq-native-ietf", "skew-moq-spike"):
        for tree in ("src", "tests"):
            inputs.update((root/crate/tree).rglob("*.rs"))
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
    if "i2_migration_history" in data:
        lines.extend(["", "### Retired equivalent edits", "",
                      "Original rows and cb7e7a7 measurements remain in `i2_migration_history`.", ""])
        lines.extend(f"- `{key}` — {why}" for key, why in RETIREMENTS.items())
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
