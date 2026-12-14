"""Independent, scheduled application arithmetic only. No production or replay imports."""
from collections import Counter
from fractions import Fraction
from itertools import product

from i1.common import decode, digest, encode, g, occupancy, require, tick_size
from i1.plan import read_table
from i2 import order, pins, plan, schema as c

WINDOWS = {"episode": (0, 420), "warm": (0, 15), "post_warm": (15, 420),
           "initial": (0, 90), "middle": (90, 270), "final": (270, 420),
           "startup": (0, 3), "early": (3, 15), "late_start": (15, 30)}
PERSONAL = (c.Arm.SUB, c.Arm.L1, c.Arm.L6, c.Arm.L30, c.Arm.RELAY, c.Arm.FRESH)
BUDGET = 8192


def _tiles(mask):
    return [t for t in range(16) if mask & (1 << t)]


def _halo(raw):
    return raw | ((raw << 1) & 65535) | (raw >> 15) | (raw >> 1) | ((raw & 1) << 15)


def _pair(n):
    return list(Fraction(n).as_integer_ratio())


def _size(row, tier):
    payload = row[(tier-1)//2][0]
    return 32 + (payload + int(tier % 2 == 0))//2


def select(row, i, method, raw=None):
    """Return cyclic tiers, exception and unspent allowance. Masks are pre-intersection."""
    occupied = occupancy(row)
    cyclic = sorted(_tiles(occupied), key=lambda t: (t-i) % 16)
    residual, exception = None, False
    if method in ("FULL", "W", "U"):
        chosen = cyclic[:4] if method == "U" else cyclic
        bases = detail = set(chosen)
    elif method == "ALLBASE":
        bases, detail, residual = set(cyclic), set(), BUDGET
        for t in sorted(cyclic):
            size = _size(row, 2*t+2)
            if size <= residual:
                detail.add(t)
                residual -= size
    elif method == "BLIND":
        bases = detail = set(sorted(cyclic, key=lambda t: (-row[t][1], t))[:3])
    else:
        require(method in ("P", "H") and raw is not None, "offer membership")
        detail = set(_tiles(raw & occupied))
        bases = set(_tiles(_halo(raw) & occupied)) if method == "H" else detail
        if not bases and cyclic:
            bases, exception = {cyclic[0]}, True
    tiers = [2*t+k for t in cyclic for k, group in ((1, bases), (2, detail)) if t in group]
    return tiers, exception, residual


def _cost(row, tiers):
    base = sum(_size(row, tier) for tier in tiers if tier % 2)
    enh = sum(_size(row, tier) for tier in tiers if not tier % 2)
    return base, enh, len(tiers)


def distribution(series):
    values = sorted(series)
    n = len(values)
    return dict(n=n, minimum=values[0], peak=values[-1],
                **{f"p{p}": values[(p*n+99)//100-1] for p in (50, 95, 99)})


def marginal():
    """Enumerate the stationary law directly, retaining repeated positions and masks."""
    masks = []
    for state, x, y in product("CIS", range(16), range(16)):
        candidates = (x, y, y+1, y-1) if state == "S" else (x, x-1, x+1)
        unique = list(dict.fromkeys(t % 16 for t in candidates))
        masks.append(sum(1 << t for t in unique[:3]))
    require(len(masks) == 768 and all(m.bit_count() == 3 for m in masks), "marginal triples")
    for t in range(16):
        require(sum((m >> t) & 1 for m in masks) == 144, "personal marginal")
        require(sum((_halo(m) >> t) & 1 for m in masks) == 262, "halo marginal")
    return masks


def sizing(rows):
    """Rates are exact [numerator, denominator] in bit/s or visual streams/s."""
    masks = marginal()
    samples, means, residuals = {}, {}, []
    for method in ("FULL", "ALLBASE", "BLIND", "P", "H"):
        samples[method], means[method] = [], []
        for row in rows:
            costs = []
            for mask in masks if method in ("P", "H") else (None,):
                tiers, exception, residual = select(row, 0, method, mask)
                require(not exception, "first base in sizing")
                costs.append(_cost(row, tiers))
                if residual is not None:
                    residuals.append(residual)
            samples[method].extend(costs)
            means[method].append(tuple(Fraction(sum(col), len(costs)) for col in zip(*costs)))

    counts = [n - occupancy(row).bit_count() for row, (_, _, n) in
              zip(rows, samples["ALLBASE"], strict=True)]
    require((min(counts), max(counts), sum(counts)) == (1, 6, 54), "ALLBASE admissions")
    starts = order.phases()
    def fallback(phase, i):
        row = rows[(phase+i) % 15]
        return _cost(row, select(row, i, "U")[0])

    samples["startup"] = [fallback(p, i) for p in starts for i in range(3)]
    samples["U"] = [fallback(p, i) for p in range(15) for i in range(16)]
    bursts = {key: dict(visual_B=distribution(b+e for b, e, _ in costs),
                        opens=distribution(n for _, _, n in costs)) for key, costs in samples.items()}
    tick = sum(tick_size(j) for j in range(45))
    totals = {m: tuple(map(sum, zip(*values))) for m, values in means.items()}
    b, e, n = totals["FULL"]
    f = 16*(b+e+tick)
    require((b, e, n, tick, f) == (1626286, 1626387, 422, 9440, 52193808), "catalogue")
    require((5*f/8, 3*f/2) == (c.LOW_BPS, c.HIGH_BPS), "rate")
    require(totals["BLIND"] == (653311, 653331, 90) and
            totals["ALLBASE"] == (b, 110926, 265), "conventional offers")
    start_B = [sum(sum(fallback(p, i)[:2]) for i in range(3)) for p in starts]
    continuous = [sum(sum(fallback(p, i)[:2]) for i in range(420)) for p in starts]
    rates = {}
    for method, (base, enh, opens) in totals.items():
        steady = 16*(base+enh+tick)
        episode = 28*(base+enh+tick)
        adjustments = []
        for p, startup in zip(starts, start_B, strict=True):
            expected = sum(sum(means[method][(p+i) % 15][:2]) for i in range(3))
            if method == "H":
                startup = sum(sum(means["FULL"][(p+i) % 15][:2]) for i in range(3))
            adjustments.append(startup-expected if method in ("P", "H", "BLIND") else 0)
        rates[method] = dict(base_tick_bps=_pair(16*(base+tick)), detail_bps=_pair(16*enh),
                             total_bps=_pair(steady), streams_s=_pair(2*opens),
                             low_ratio=_pair(steady/c.LOW_BPS), high_ratio=_pair(steady/c.HIGH_BPS),
                             episode_bps=_pair((episode + Fraction(sum(adjustments), 6))*8/14))
    v0 = {arm: rates["P" if arm in PERSONAL else arm.value] for arm in c.Arm}
    replicated = {arm: {k: _pair(Fraction(*r[k]) + 2*Fraction(*rates["H"][k]))
                        for k in ("base_tick_bps", "detail_bps", "total_bps", "streams_s", "episode_bps")}
                  for arm, r in v0.items()}
    bound = max(bursts[m]["visual_B"]["peak"] for m in ("P", "U"))
    bound_n = max(bursts[m]["opens"]["peak"] for m in ("P", "U"))
    return dict(v0=v0, fast_each=rates["H"], replicated=replicated, bursts=bursts,
                startup_B=start_B, continuous_U_bps=[_pair(Fraction((n+28*tick)*8, 14)) for n in continuous],
                admitted=counts, residual_B=residuals, visual_bound_B=bound, opens_bound=bound_n,
                gross_bound_bps=240*(bound+630), tick_B=28*tick, report_B_each=420*32,
                upload_B=int(28*(b+e+tick)), visuals=int(28*n), catalogue_bps=int(f))

def _offer(row, i, truth, method, j, masks):
    raw = masks[j] if j is not None else None
    tiers, exception, residual = select(row, i, method, raw)
    base, enh, streams = _cost(row, tiers)
    selected = sum(1 << ((tier-1)//2) for tier in tiers if tier % 2)
    occupied = occupancy(row)
    required = truth & occupied
    tick = sum(tick_size(j) for j in range(3*i, 3*i+3))
    return dict(i=i, pts_us=g(i), method=method, j=j, raw=raw, occupied=occupied,
                tiers=tiers, bases=selected, required=required, covered=bool(required and not required & ~selected),
                base_count=selected.bit_count(), enh_count=streams-selected.bit_count(), opens=streams,
                base_B=base, detail_B=enh, tick_B=tick, report_B=32, base_tick_B=base+tick,
                visual_B=base+enh, total_B=base+enh+tick, residual_B=residual, exception=exception)


def _windows(pictures):
    out = {}
    for label, (lo, hi) in WINDOWS.items():
        panel = pictures[lo:hi]
        count = hi-lo
        totals = {k: sum(x[k] for x in panel) for k in
                  ("base_B", "detail_B", "tick_B", "report_B", "base_tick_B", "visual_B",
                   "total_B", "opens", "base_count", "enh_count", "exception", "covered")}
        rate = Fraction(240*totals["total_B"], count)
        residuals = [x["residual_B"] for x in panel if x["residual_B"] is not None]
        out[label] = dict(totals, start=lo, stop=hi, ticks=3*count, reports=count,
                          occupied=sum(x["occupied"].bit_count() for x in panel),
                          required_nonempty=sum(bool(x["required"]) for x in panel),
                          turnover=sum((a["bases"] ^ b["bases"]).bit_count()
                                       for a, b in zip(panel, panel[1:])),
                          residual_B=sum(residuals) if residuals else None,
                          allowances=len(residuals), streams_s=_pair(Fraction(30*totals["opens"], count)),
                          gross_bps=_pair(rate), low_ratio=_pair(rate/c.LOW_BPS),
                          high_ratio=_pair(rate/c.HIGH_BPS),
                          bursts={k: distribution(x[k] for x in panel)
                                  for k in ("visual_B", "total_B", "opens")})
    return out


def _names(offers):
    """Ideal SUB with immediate controls, compared with occupied-only additions (§2.3)."""
    old, previous, last = set(), set(), None
    changes = []
    for picture in offers:
        raw, selected = picture["raw"], set(picture["tiers"])
        keep = {t for t in old if raw is not None and raw & (1 << ((t-1)//2))}
        # Q4: a first-base exception is intent only. It cannot open a name outside M.
        wanted = selected if raw is None else {t for t in selected if raw & (1 << ((t-1)//2))}
        names = keep | wanted
        def cyclic(group):
            return sorted(group, key=lambda t: (t-1-2*picture["i"]) % 32)

        changes.append(dict(remove=cyclic(old-names), add=cyclic(names-old),
                            occupied_add=cyclic(wanted-previous), vacant=cyclic(names-selected),
                            unreachable=cyclic(selected-names), same_mask=raw is not None and last == raw))
        old, previous, last = names, wanted, raw
    return changes


def offers(rows, phase, masks, arm, viewer):
    """One viewer's private rows. Maximum means a pointwise byte envelope, not a history."""
    rule = next(r for r in c.RULES if r.viewer == viewer and r.arm == arm)
    require(len(masks) == 420, "truth length")
    ideal, missing, maximum = [], [], []
    for i, truth in enumerate(masks):
        row = rows[(phase+i) % 15]
        if i < 3 or rule.cutoff == c.Use.IGNORE:
            method = rule.startup if i < 3 else rule.selection
            choices = [_offer(row, i, truth, method, None, masks)]
        else:
            refresh = i - (i-3) % rule.hold_pictures
            winner = refresh if rule.cutoff == c.Use.F else refresh-3
            choices = [_offer(row, i, truth, rule.selection, j, masks)
                       for j in range(winner, max(-1, refresh-7), -1)]
            choices.append(_offer(row, i, truth, rule.fallback, None, masks))
        ideal.append(choices[0])
        missing.append(choices[-1])
        peak = max(choices, key=lambda x: x["visual_B"])
        maximum.append(dict(peak, byte_winner_opens=peak["opens"], component_bounds={
            k: max(x[k] for x in choices) for k in
            ("opens", "base_count", "enh_count", "base_B", "base_tick_B", "detail_B", "total_B")}))
    result = {kind: dict(pictures=pictures, windows=_windows(pictures))
              for kind, pictures in (("ideal", ideal), ("no_report", missing), ("maximum", maximum))}
    if not rule.persistent:
        for key in ("ideal", "no_report"):
            result[key]["names"] = _names(result[key]["pictures"])
    for label, (lo, hi) in WINDOWS.items():
        window = result["maximum"]["windows"][label]
        window["component_bounds"] = {
            key: sum(x["component_bounds"][key] for x in maximum[lo:hi])
            for key in maximum[0]["component_bounds"]}
        # The byte witness retains its actual tiers. Capacity uses independent opens.
        window["byte_winner_opens"] = window["opens"]
        window["opens"] = window["component_bounds"]["opens"]
        window["streams_s"] = _pair(Fraction(30*window["opens"], hi-lo))
        window["bursts"]["opens"] = distribution(x["component_bounds"]["opens"] for x in maximum[lo:hi])
    return result


def coverage(rows, series):
    """§3.3. One B and one C cohort per block. No duplicated A observations."""
    counts = {speed: Counter() for speed in c.Speed}
    for (block, speed), masks in series.items():
        phase = order.phases()[block-1]
        for i in range(90, 270):
            row = rows[(phase+i) % 15]
            truth = masks[i] & occupancy(row)
            require(truth, "empty truth in ceiling")
            result = {}
            for arm in c.Arm:
                span = {c.Arm.L6: 6, c.Arm.L30: 30}.get(arm, 1)
                j = i if arm == c.Arm.FRESH else i-3-(i-3) % span
                method = "P" if arm in PERSONAL else arm.value
                result[arm] = select(row, i, method, masks[j])[0]
            require(result[c.Arm.SUB] == result[c.Arm.RELAY] == result[c.Arm.L1], "dated intent")
            result["age1"] = select(row, i, "P", masks[i-1])[0]
            for key, tiers in result.items():
                counts[speed][key] += all(2*t+1 in tiers for t in _tiles(truth))
    require(set(series) == set(product(order.BLOCKS, c.Speed)), "cohort registry")
    for speed in c.Speed:
        for key in (c.Arm.FULL, c.Arm.ALLBASE, c.Arm.FRESH):
            require(counts[speed][key] == 1080, "coverage denominator")
    return counts


def _replicated(viewers):
    """Egress visual demand and ticks. Keep reverse and single upload separate."""
    totals = {scenario: {window: {
        key: sum(v[scenario]["windows"][window][key] for v in viewers)
        for key in ("base_tick_B", "detail_B", "opens", "total_B")}
        for window in WINDOWS} for scenario in ("ideal", "no_report")}
    totals["maximum"] = {}
    opens = [sum(p["component_bounds"]["opens"] for p in row)
             for row in zip(*(v["maximum"]["pictures"] for v in viewers), strict=True)]
    for label, (lo, hi) in WINDOWS.items():
        windows = [v["maximum"]["windows"][label] for v in viewers]
        bounds = {key: sum(w["component_bounds"][key] for w in windows)
                  for key in windows[0]["component_bounds"]}
        totals["maximum"][label] = dict(bounds, byte_winner_opens=sum(w["byte_winner_opens"] for w in windows),
                                        bursts={"opens": distribution(opens[lo:hi])})
    return totals


def materialize(directory):
    """Write a private, exclusive preflight tree. Seal the complete index last.

    Common inputs exist once per phase and truth once per block and speed. The
    entry for each slot points to those exact files. Byte maxima need not coexist
    across refreshes. Full catalogue reserves cover fast W and one SUB wire copy
    only, subject to the independent re-entry proof.
    """
    fixed = pins.inputs()
    rows = read_table()
    directory.mkdir(mode=0o700)
    hashes = {}

    def save(name, obj):
        raw = encode(obj)
        with (directory/name).open("xb") as out:
            out.write(raw)
        (directory/name).chmod(0o400)
        hashes[name] = digest(raw)
        return name

    save("order.json", order.document())
    save("table.json", rows)
    save("sizing.json", sizing(rows))
    slots = (*order.MEDIA_READINESS, *(a.slot for a in order.comparison()))
    entries, series, ledgers = {}, {}, {}
    common, same_speed = {}, {}
    for slot in slots:
        phase, truth = plan.workload(slot)
        tag = f"p{phase}-{plan.setup(slot).pictures}"
        catalogue = tag+".json"
        if catalogue not in hashes:
            save(catalogue, plan.ledger(slot, rows, phase))
        truth_name = f"{tag}-{slot.speed}-truth.json"
        if truth_name not in hashes:
            save(truth_name, truth)
        require(hashes[truth_name] == digest(encode(truth)), "same-speed truth drift")
        if slot.block:
            require(common.setdefault(slot.block, catalogue) == catalogue, "common upload or phase")
            key = (slot.block, slot.speed)
            require(same_speed.setdefault(key, truth_name) == truth_name, "common reports")
            series[key] = truth["masks"][0]
        entry = dict(slot=slot.as_dict(), phase=phase, opportunities=catalogue, truth=truth_name)
        if slot.speed is not None:
            names, viewers = [], []
            for v, masks in enumerate(truth["masks"]):
                arm = slot.arm if v == 0 or slot.arm == c.Arm.FRESH else c.Arm.L1
                name = f"{tag}-{slot.speed}-v{v}-{arm}.json"
                if name not in ledgers:
                    doc = offers(rows, phase, masks, arm, v)
                    save(name, doc)
                    ledgers[name] = {k: dict(windows=value["windows"]) for k, value in doc.items()}
                    ledgers[name]["maximum"]["pictures"] = [
                        {"component_bounds": x["component_bounds"]} for x in doc["maximum"]["pictures"]]
                names.append(name)
                viewers.append(ledgers[name])
            entry.update(viewers=names, replicated=_replicated(viewers))
            if slot.arm == c.Arm.SUB:
                entry["wire_reserve"] = "one_full_catalogue_subject_to_reentry_proof"
        entries[slot.stable_id] = entry
    require(len(entries) == 163 and len(series) == 12, "preflight inventory")
    save("ceilings.json", coverage(rows, series))
    index = dict(version=c.VERSION, inputs=fixed, slots=entries, files=dict(hashes))
    save("index.json", index)
    return hashes["index.json"]


def verify(directory, expected):
    require(not (directory/"index.json").is_symlink(), "preflight index")
    raw = (directory/"index.json").read_bytes()
    require(digest(raw) == expected, "external preflight digest")
    index = decode(raw)
    require(index["version"] == c.VERSION and index["inputs"] == pins.inputs(), "preflight pins")
    require(set(p.name for p in directory.iterdir()) == {"index.json", *index["files"]}, "file set")
    for name, checksum in index["files"].items():
        path = directory/name
        require(not path.is_symlink() and digest(path.read_bytes()) == checksum, "preflight file")
    require(index["files"]["order.json"] == digest(encode(order.document())), "order drift")
    return index


def verify_slot(index, slot, rows, phase, truth):
    """Match a regenerated plan to the already verified preflight, before applying B."""
    entry = index["slots"][slot.stable_id]
    require(entry["slot"] == slot.as_dict() and entry["phase"] == phase, "slot drift")
    files = index["files"]
    require(files["table.json"] == digest(encode(rows)), "table drift")
    require(files[entry["truth"]] == digest(encode(truth)), "truth drift")
    expected = files[entry["opportunities"]]
    require(expected == digest(encode(plan.ledger(slot, rows, phase))), "schedule drift")
