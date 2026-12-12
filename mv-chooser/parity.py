"""Deterministic verification only. Run with the pinned interpreter -I -B -S."""
import ast
import builtins
import hashlib
import itertools
import json
from fractions import Fraction
from pathlib import Path
from struct import pack, unpack
import subprocess
import sys
from types import SimpleNamespace

MODELS = Path("/home/yjlee/바탕화면/Skew/analysis_workspace/20261212_upload_blind_screen/confirm_5g_v2")
ARMS = ("PR", "B2", "GS", "GI")
TIMES = (34000, 50000, 100000, 200000, 250000)
UP = (0, 1000, 2000, 10000)
FAST = (0, 1000, 5000)
FULL = (1000, 2000, 1500, 2500)
PARTIAL = (1000, 100, 700, 2500)
N = (30, 60, 45, 50)
M = (100, 110)
LIVE = (None, (0,)*8, (1000,)*8, (9000, 500)*4)
OPEN8 = (16000,)*8
CUTS = (125, 150, 220, 125, 220, 150, 125, 220)
U32 = 1 << 32
HASHES = {}


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def extract(path, names, scope):
    assert path.suffix == ".py" and path.resolve() == path
    data = path.read_bytes()
    nodes = [node for node in ast.parse(data, filename=str(path)).body
             if isinstance(node, (ast.FunctionDef, ast.ClassDef)) and node.name in names]
    assert len(nodes) == len(names) and {n.name for n in nodes} == set(names)
    assert all(not node.decorator_list for node in nodes)
    HASHES[str(path.relative_to(MODELS))] = dict(
        sha256=hashlib.sha256(data).hexdigest(), symbols=list(names))
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(path), "exec"), scope)


def need(ok, *witness):
    if not ok:
        raise AssertionError(witness)


class Poison:
    def __getattribute__(self, name):
        raise AssertionError("access to denied field")

    def __getitem__(self, index):
        raise AssertionError("access to denied count")

    def __bool__(self):
        raise AssertionError("access to denied count")


def load_models():
    # No import/open/eval in the helper builtins, no other module nodes.
    allowed = {name:getattr(builtins, name) for name in (
        "__build_class__", "min", "max", "sum", "all", "tuple", "list", "map",
        "range", "zip", "int", "object", "len", "sorted", "AssertionError")}
    a = dict(__builtins__=allowed, __name__="ia", Fr=Fraction)
    b = dict(__builtins__=allowed, __name__="ib", F=Fraction, unpack=unpack,
             need=need, U32=U32)
    ia, ib = MODELS/"impl_a", MODELS/"impl_b"/"hv"
    extract(ia/"hv/parent/inherited/ancestor/fr/parent/dl_plant.py", ("admitted", "two_hops"), a)
    extract(ia/"ub_arms.py", ("choose",), a)
    extract(ia/"hv/hv_plant.py", ("feasible_count", "upload_choice"), a)

    extract(ib/"choices.py", ("Ingress", "choose"), b)
    extract(ib/"hv_engine.py", ("Forecast", "Ranked", "publisher_view", "doubled", "oracle"), b)
    return SimpleNamespace(**a), SimpleNamespace(**b)


def corpus():
    axes = itertools.product(TIMES, UP, FAST, (FULL, PARTIAL), LIVE, (False, True))
    for state, (t, p0, fast, y, rates, reverse) in enumerate(axes):
        parts = []
        for oid in range(4):
            i, layer = divmod(oid, 2)
            r = 33333*i
            parts.append(dict(id=oid, i=i, layer=layer+1, q=0, w=FULL[oid], n=N[oid],
                              M_i=M[i], r=r, deadline=r+250000, expiry=r+250000,
                              y=y[oid], ready=True))
        yield dict(state=state, t=t, p0=p0, fast=fast, opening8=OPEN8, cuts=CUTS,
                   rates8=None if rates is None else [8*p for p in rates],
                   parts=parts[::-1] if reverse else parts)


def answer(case, arm, counts, pick):
    ids = [v["id"] for v in case["parts"]]
    ordered = sorted(ids)
    rest = ids.copy()
    winners = []
    while (winner := pick(rest)) is not None:
        winners.append(winner)
        rest.remove(winner)
    singles = [[i, pick([i])] for i in ordered]
    pairs = [[i, j, pick([v for v in ids if v in (i, j)])]
             for i, j in itertools.combinations(ordered, 2)]
    return dict(state=case["state"], arm=arm, chosen=pick(ids),
                matched=[[i, counts.get(i)] for i in ordered],
                order=winners, singletons=singles, pairs=pairs)


def ia_answer(c, arm, a):
    t, up = c["t"], (c["p0"], c["fast"])
    p = sorted(c["parts"], key=lambda x:x["id"])
    def column(name):
        return [x[name] for x in p]
    j = SimpleNamespace(frame=column("i"), layer=column("layer"), part=column("q"),
                        point=column("n"), total=M, wire=column("w"),
                        ref=column("r"), exp=column("deadline"))
    rem = column("y")
    counts = {}
    if c["rates8"] is not None and arm in ("GS", "GI"):
        rates = c["opening8"] if arm == "GS" else c["rates8"]
        snap = ("matched", tuple(zip(rates, c["cuts"], strict=True)))
        counts = {o: a.feasible_count(snap, t, j.ref[o], rem[o], j.wire[o], up[0], 1)
                  for o in range(4)}

    def pick(ids):
        state = SimpleNamespace(opts=ids, mand=[], rem=rem)
        if counts:
            return a.upload_choice(state, j, counts)
        order = "D2" if arm == "B2" else "I"
        winner = a.choose(state, j, t, up, 1, "S", order, None)
        if arm in ("PR", "B2"):
            assert winner == a.choose(state, j, t, up, 1, "S", order, Poison())
        return winner
    return answer(c, arm, counts, pick)


def ib_answer(c, arm, b):
    # Reindex to the implementation's layer-major internal layout, then map
    # every answer back to canonical frame-major ID, including the scalar oracle.
    parts = sorted(c["parts"], key=lambda v:(v["layer"], v["i"], v["q"]))
    canon = [v["id"] for v in parts]
    idx = {o:k for k, o in enumerate(canon)}
    rows = [(j, x["i"], x["layer"], x["q"], x["w"], x["n"], x["M_i"], x["r"],
             x["deadline"], x["y"]) for j, x in enumerate(parts)]
    layout = SimpleNamespace(nm=0, rows=[(*v[1:4], -1, *v[4:9]) for v in rows])
    left = [v[-1] for v in rows]
    t, p, fast = c["t"], Fraction(c["p0"]), Fraction(c["fast"])
    initial = [p]+[Fraction(x, 8) for x in c["opening8"]]
    ingress = {"PR":("S",), "B2":("B2",), "GS":("G", "GS"), "GI":("G", "GI")}[arm]
    gate = b.Ingress(250000)
    counts = {}
    packet = None
    forecast = None
    if c["rates8"] is not None:
        snap = (0, tuple(c["rates8"]), tuple(c["cuts"]))
        packet = pack("<II8I8B16x", 0, 0, *snap[1], *snap[2])
        forecast = b.publisher_view(arm, snap, initial, poison=arm != "GI")
        if forecast is not None:
            counts = {v[0]:forecast.count(t, v, p) for v in rows}
            if arm == "GS":
                clean = b.publisher_view(arm, snap, initial)
                assert counts == {v[0]:clean.count(t, v, p) for v in rows}

    def pick(ids):
        keys = [idx[v] for v in ids]
        subset = [rows[j] for j in keys]
        if forecast is not None:
            winner = b.Ranked().pick(subset, counts)
        elif arm == "B2":
            winner = b.doubled(t, subset, p, fast, gate)
        else:
            winner = b.choose(t, False, (), subset, gate, (p, fast), {})
        other = b.oracle(t, 0, keys, layout, left, None, "R", ingress, None,
                         p, fast, packet, initial)
        if winner != other:
            raise ValueError((c["state"], arm, ids, winner, other))
        return None if winner is None else canon[winner]
    return answer(c, arm, {canon[k]:n for k,n in counts.items()}, pick)


def line(record):
    return json.dumps(record, separators=(",", ":"), allow_nan=False)+"\n"


def compare(folder):
    series = {name:[json.loads(x) for x in (folder/(name+".jsonl")).read_text().splitlines()]
              for name in ("IA", "IB", "crate")}
    keys = list(itertools.product(range(960), ARMS))
    for data in series.values():
        assert [(row["state"], row["arm"]) for row in data] == keys
    statistics = {}
    for a, b in (("IA", "IB"), ("IA", "crate"), ("IB", "crate")):
        rows = list(zip(series[a], series[b], strict=True))
        statistics[a+"="+b] = dict(
            choices=sum(x["chosen"]==y["chosen"] for x,y in rows),
            count_vectors=sum(x["matched"]==y["matched"] for x,y in rows),
            matched_N=sum(i==j for x,y in rows for i,j in zip(x["matched"],y["matched"],strict=True)
                          if i[1] is not None),
            orders=sum(x["order"]==y["order"] for x,y in rows),
            singletons=sum(i==j for x,y in rows for i,j in zip(x["singletons"],y["singletons"],strict=True)),
            eligible_singletons=sum(i==j and i[1] is not None for x,y in rows
                                    for i,j in zip(x["singletons"],y["singletons"],strict=True)),
            pairs=sum(i==j for x,y in rows for i,j in zip(x["pairs"],y["pairs"],strict=True)),
            full=sum(x==y for x,y in rows))
        for x,y in rows:
            if x!=y:
                with (folder/"first_counterexample.json").open("x") as f:
                    f.write(line({a:x,b:y}))
                raise ValueError((a,b,x,y))
    data = series["crate"]
    assert all({**x,"state":y["state"]}==y for x,y in zip(data,data[4:]) if x["state"]%2==0)
    stats = dict(comparisons=statistics,
                 GI_different={arm:sum(x["chosen"]!=y["chosen"] for x,y in
                                       zip(data[j::4],data[3::4],strict=True))
                               for j,arm in enumerate(ARMS[:3])})
    print(line(stats), end="")
    return stats


def three_lanes(folder, binary, a, b):
    # Separate projection. Keep the anonymous scalar independent. In the models
    # disable inactive lanes for BOTH live and GS, even when fast is nonzero.
    cases = []
    for base in corpus():
        if base["t"]==50000 and base["p0"]==10000:
            c = json.loads(line(base))
            c["opening8"] = [0, 4000, 16000]
            c["cuts"] = c["cuts"][:3]
            if c["rates8"] is not None:
                c["rates8"] = c["rates8"][:3]
            cases.append(c)
    result = subprocess.run([binary,"corpus"], input="".join(map(line,cases)),
                            capture_output=True, text=True, check=True)
    rows = [json.loads(raw) for raw in result.stdout.splitlines()]
    assert len(rows)==4*len(cases)
    for c in cases:
        c["opening8"].extend([0]*5)
        c["cuts"].extend([250]*5)
        if c["rates8"] is not None:
            c["rates8"].extend([0]*5)
    for (c,arm), actual in zip(itertools.product(cases,ARMS), rows, strict=True):
        ia, ib = ia_answer(c,arm,a), ib_answer(c,arm,b)
        if not ia==ib==actual:
            with (folder/"first_counterexample.json").open("x") as f:
                f.write(line(dict(case=c, arm=arm, IA=ia, IB=ib, crate=actual)))
            raise ValueError((c["state"], arm))
    return dict(states=len(cases), equal=len(rows))


def generate(folder, binary):
    folder.mkdir()
    a, b = load_models()
    corpus_file = folder/"corpus.jsonl"
    with corpus_file.open("x") as f:
        for c in corpus():
            f.write(line(c))
    with corpus_file.open("rb") as inp, (folder/"crate.jsonl").open("xb") as out:
        subprocess.run([binary, "corpus"], stdin=inp, stdout=out, check=True)
    with (folder/"IA.jsonl").open("x") as fa, (folder/"IB.jsonl").open("x") as fb:
        for raw in corpus_file.read_text().splitlines():
            c = json.loads(raw)
            assert all(v["layer"] in (1,2) and 0<v["y"]<=v["w"] for v in c["parts"])
            assert all(type(x) is int and 0<=x<U32 for x in c["opening8"]+(c["rates8"] or []))
            assert len(c["cuts"])==8 and all(125<=v<=250 for v in c["cuts"])
            for arm in ARMS:
                try:
                    fa.write(line(ia_answer(c, arm, a)))
                    fb.write(line(ib_answer(c, arm, b)))
                except Exception as error:
                    with (folder/"first_counterexample.json").open("x") as f:
                        f.write(line(dict(case=c, arm=arm, error=str(error))))
                    raise
    files = {name:sha(folder/name) for name in ("corpus.jsonl","IA.jsonl","IB.jsonl","crate.jsonl")}
    with (folder/"sha256.json").open("x") as f:
        f.write(line(dict(files=files, code=HASHES, script=sha(Path(__file__)), binary=sha(binary))))
    stats = compare(folder)
    stats["three_lanes"] = three_lanes(folder,binary,a,b)
    print("Separate projection",stats["three_lanes"])
    with (folder/"comparison.json").open("x") as f:
        f.write(line(stats))


if __name__ == "__main__":
    assert sys.flags.isolated and sys.flags.no_site and sys.dont_write_bytecode and __debug__
    if sys.argv[1]=="compare":
        compare(Path(sys.argv[2]))
    else:
        generate(Path(sys.argv[1]), Path(sys.argv[2]))
