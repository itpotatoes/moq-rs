"""Mechanism panels from W5 replay. No shadow supplies a transport result."""
from collections import Counter, defaultdict

from i1.common import TIMELY, g
from i1.score import UNKNOWN, tail
from i2 import schema as c
from i2.replay.evidence import horizon_times
from i2.replay.sub import TIERS, binding_digest
from i2.replay.timing import delta, reverse_delay
from .adapter import HORIZONS
from .cost import native_window
from .score import WINDOWS


def comparison(rows):
    status = Counter(r["status"] for r in rows)
    return dict(planned=len(rows), status=dict(status),
                unchanged_masks=sum(r.get("mask_changed") is False for r in rows),
                changed_layers=sum(r.get("layers_changed") is True for r in rows),
                changed_index=sum(r.get("index_changed") is True for r in rows),
                changed_coverage=sum(a != b for row in rows if "coverage" in row
                                     for a, b in [row["coverage"]]))


def lags(rows):
    answer = []
    for lag in range(4):
        series = [r["lags"][lag] for r in rows if r["lags"][lag]["applicable"]]
        answer.append(dict(lag=lag, applicable=len(series),
                           unknown_eligibility=sum(r["eligible"] in (None, UNKNOWN) for r in series),
                           eligible=sum(r["eligible"] is True for r in series),
                           reasons=dict(Counter(r["reason"] for r in series)),
                           tied_before=sum(1 for r in series if r["tie"] and r.get("ordering", r["reason"]) == "before"),
                           tied_after=sum(1 for r in series if r["tie"] and r.get("ordering", r["reason"]) == "after"),
                           slack_us=tail([r["slack_us"] for r in series])))
    return answer


def publish_observation(replay, v, j):
    """Only a verified on-wire object can provide an observed timing tuple."""
    w, t = replay.wire, replay.trace
    key = c.OpportunityKey(t.attempt.slot.stable_id, v, "report", j)
    reads = replay.work.rx.positive.get(key, ())
    if len(reads) != 1:
        return None
    rr, _ = reads[0]
    work = rr.work
    b = work.binding
    session = b.session
    if (session.run != t.attempt.run or w.sessions.get(v+1) != session or b not in w.bindings
            or work.logical != key or work.location != c.Location(0, j)
            or b.track != f"view.v{v}" or b.initiator != b.data_direction
            or b.data_direction != "viewer_to_relay"):
        return None
    setup = w.setup[v+1]
    readbacks = [e for e in t[c.SessionReadback] if e.record.session.connection == v+1]
    if (b not in setup or len(readbacks) != 2 or {e.record.side for e in readbacks} != {"client","relay"}
            or any(e.header.role not in t.seals or e.record.session != session
                   or e.record.publish_oks != 1 or e.record.live_bindings_sha256 != binding_digest(setup)
                   for e in readbacks)):
        return None
    complete = t.resolve(rr.complete, c.ReceiveComplete)
    read = t.resolve(complete.record.last_read, c.RawIO) if complete else None
    raw = c.RawStream(session, b.data_direction, rr.stream)
    if (not read or read.record.binding != b or read.record.raw != raw
            or complete.record.raw != raw or complete.record.location != work.location):
        return None
    return rr


def timing(ledger, v):
    replay = ledger.replay
    d, w, t = replay.decisions, replay.work, replay.trace
    joins = {(e.record.viewer, e.record.picture): e for e in t[c.Join] if e.record.state != "pending"}
    by_index = {r["picture"]: r for r in d.timings if r["viewer"] == v}
    reports = [dict(r) for r in replay.delays if r["viewer"] == v]
    delays = {(r["domain"], r["j"]): r for r in reports}
    pictures = []
    for i in range(t.spec.pictures):
        k = v, i
        row = by_index[i]
        due = t.time.t0_us+g(i)
        info = d.shadows[k]
        choice, intent = d.choices[k]
        actual = intent is not None and not intent.shadow_only
        freeze = intent.decision.at_us if actual else None
        trigger = t.by_ref.get(intent.trigger) if intent else None
        winner = choice.winner if actual else None
        winning = delays[winner.order.domain, winner.index] if winner else None
        self_delay = None
        if v == 0 and t.spec.arm == c.Arm.FRESH and winner and winner.index == i:
            self_delay = reverse_delay(winning["send_us"], winning["read_us"], row["anchor_us"])
        anchor = d.anchors.get(k)
        join = joins.get(k)
        lags_for_i = []
        for lag in row["lags"]:
            item = dict(lag)
            j = i-item["lag"]
            if item["applicable"]:
                report = delays["relay", j]
                before = item["before_anchor"]
                item["ordering"] = UNKNOWN if before is None else "before" if before else "after"
                item.update(j=j, commit=report["commit"], send_us=report["send_us"],
                            read_us=report["read_us"], validation_us=report["validation_us"])
                if (not d.known_history or not anchor and not row["no_anchor"]
                        or not report["commit"] and report["dated"] in ("unknown", "tail")
                        and not report["failures"] and not row["no_anchor"]):
                    item.update(reason=UNKNOWN, eligible=UNKNOWN, dated=UNKNOWN)
                elif not report["commit"] and report["failures"]:
                    item["reason"] = report["failures"][0]
                if i < 3:
                    item.update(eligible=False, reason="startup")
                elif anchor and anchor.record.order.at_us > due+TIMELY:
                    item.update(eligible=False, reason="late_anchor")
                elif row["no_anchor"]:
                    item.update(eligible=False, reason="no_anchor")
            lags_for_i.append(item)
        pictures.append(dict(row, lags=lags_for_i, due_us=due, choice=choice if intent else None,
            actual=actual if intent else UNKNOWN, executed=intent.executed if intent else UNKNOWN,
            shadow_only=intent.shadow_only if intent else UNKNOWN,
            trigger_us=trigger.at_us if trigger else None, freeze_us=freeze,
            anchor_order=anchor.record.order if anchor else None,
            freeze_age_us=delta(freeze, winning["due_us"]) if winning else None,
            scheduled_age_at_freeze_us=delta(freeze, winning["due_us"]) if winning else None,
            age_drift_us=delta(freeze, due), hold=i-choice.refresh if intent else None,
            join_us=join.at_us if join else None, join=join.record.state if join else UNKNOWN,
            first_open_us=w.first_open.get(k), reverse_self_verified=self_delay,
            endpoint_actual=("viewer" if t.spec.arm == c.Arm.SUB else "relay")
            if "endpoint" in info and actual else None, **info))
    for r in reports:
        r["dated_first"] = r["j"]+3 if r["dated_us"] is not None else None
        r["sample_slip_us"] = delta(r["sample_us"], r["due_us"])
        r["winning_indices"] = [x[0] for x in r["uses"]]
        r["executed_indices"] = [x[0] for x in r["uses"] if x[1]]
        r["unused"] = not r["executed_indices"] if all(
            p["actual"] != UNKNOWN for p in pictures) else False if r["executed_indices"] else UNKNOWN
        r["freeze_age_us"] = [delta(pictures[use[0]]["freeze_us"], r["due_us"]) for use in r["uses"]]
        r["expected_report_id"] = next(b.report_id for b in t.spec.bindings if b.connection == v+1)
        observed = r["report_receipt"] = publish_observation(replay, v, r["j"])
        r["report_id"] = observed.work.binding.request if observed else UNKNOWN
    groups = {}
    for name, (lo, hi) in WINDOWS.items():
        rows = pictures[lo:hi]
        group = dict(lags=lags(rows), freshness=comparison([r["freshness"] for r in rows]),
                     decisions=dict(Counter(r["choice"].reason if r["choice"] else UNKNOWN for r in rows)),
                     missed_execution=sum(r["actual"] is True and not r["executed"] for r in rows))
        if "endpoint" in rows[0]:
            group["endpoint"] = comparison([r["endpoint"] for r in rows])
        for domain in ("viewer", "relay"):
            timeline = [r for r in reports if r["domain"] == domain and lo <= r["j"] < hi]
            group[domain] = dict(dated=dict(Counter(r["dated"] for r in timeline)),
                applicable=sum(r["dated_us"] is not None for r in timeline),
                unused=sum(r["unused"] is True for r in timeline),
                unused_unknown=sum(r["unused"] == UNKNOWN for r in timeline),
                delays={key: dict(tail=tail([r[key] for r in timeline]),
                                  unavailable=sum(r[key] is None for r in timeline))
                        for key in ("slip_us", "queue_us", "send_read_us", "send_commit_us", "offset_us")})
        groups[name] = group
    return dict(groups=groups, pictures=pictures, reports=reports,
                tail_reports=[r for r in reports if r["dated_us"] is None])


def add_availability(replay, result, own):
    """Censoring describes controls. Only receiver continuity excludes races."""
    t, rx = replay.trace, replay.work.rx
    b, i, h = result.binding, result.target, result.horizon
    x = TIERS[b.track]
    key = c.OpportunityKey(t.attempt.slot.stable_id, 0, "visual", i, x)
    until = horizon_times(t.time, key)[h]
    # On the pinned W5 base lookup's fourth item is path-wide receiver
    # continuity (including all later groups and validation through X).
    complete = any(rx.lookup(key, cut, until)[3] for cut in HORIZONS)
    observed = [rr for rr in own[b] if rr.complete_us <= until]
    any_state = "present" if observed else "missing" if complete else UNKNOWN
    useful, uncertain = None, False
    for rr in observed:
        j = rr.work.logical.index
        if j < i:
            continue
        _, intent = replay.decisions.choices.get((0, j), (None, None))
        if not intent or intent.version.basis != "actual":
            uncertain = True
        elif x in intent.layers:
            useful = rr
            break
    useful_state = "present" if useful else "missing" if complete and not uncertain else UNKNOWN
    first_known = bool(complete and useful and not uncertain and useful == result.first_useful)
    any_known = bool(complete and observed and observed[0] == result.first_any)
    return dict(first_any=any_state, first_any_identified=any_known,
                first_useful=useful_state, first_useful_identified=first_known)


def subscription(replay):
    """Preserve per-incarnation identity, competing suppliers and right censoring."""
    if not replay.wire.sub:
        return None
    transitions = list(replay.transition_rows())
    results = defaultdict(list)
    counts = Counter()
    own = defaultdict(list)
    for pairs in replay.work.rx.positive.values():
        for receipt, _ in pairs:
            own[receipt.work.binding].append(receipt)
    for rows in own.values():
        rows.sort(key=lambda rr: rr.complete_us)
    availability = {}
    for r in replay.adds:
        results[r.horizon].append(r)
        availability[r.binding, r.horizon] = add_availability(replay, r, own)
    for r in transitions:
        x = TIERS[r["binding"].track]
        counts[x, r["action"]] += 1
        r["tier"], r["tile"] = x, (x-1)//2
        r["interval"] = replay.wire.intervals.get(r["binding"])
        if r["action"] == "add":
            for h, panel in r["horizons"].items():
                panel.update(availability[r["binding"], h])
                if not panel["first_useful_identified"]:
                    panel.update(decision_useful_us=None, scheduled_useful_us=None, validation_us=None)
            ok = any(e.record.action == "ok" and e.record.stage == "response"
                     for e in replay.wire.controls[r["binding"]])
            r["ok_lag_us"] = r["response_lag_us"] if ok else None
    horizons = {}
    for h in HORIZONS:
        rows = results[h]
        useful = [r for r in transitions if r["action"] == "add"]
        status = Counter((r.censor, availability[r.binding, h]["first_any"],
                          availability[r.binding, h]["first_useful"]) for r in rows)
        horizons[h] = dict(adds=len(rows), current=dict(Counter(r.reason for r in rows)),
            censor=dict(Counter(r.censor for r in rows)),
            availability=[dict(censor=censor, first_any=any_state, first_useful=useful_state, n=n)
                          for (censor, any_state, useful_state), n in sorted(status.items())],
            no_receipt=sum(n for (_, state, _), n in status.items() if state == "missing"),
            unknown_receipt=sum(n for (_, state, _), n in status.items() if state == UNKNOWN),
            unknown_useful=sum(n for (_, _, state), n in status.items() if state == UNKNOWN),
            other_supplier=sum(r.other_supplier is not None for r in rows),
            lags={key: tail([r["horizons"].get(h, {}).get(key) for r in useful])
                  for key in ("decision_useful_us", "scheduled_useful_us")})
    lags_by_action = {}
    for action, labels in (("add", ("change_lag_us", "ok_lag_us")), ("remove", ("change_lag_us",))):
        rows = [r for r in transitions if r["action"] == action]
        lags_by_action[action] = {k: dict(tail=tail([r[k] for r in rows]),
                                         censored=sum(r[k] is None for r in rows)) for k in labels}
    changes = replay.changes
    return dict(branch=replay.wire.branch, transitions=transitions, adds=replay.adds,
                horizons=horizons, lags=lags_by_action,
                counts=[dict(tier=x, tile=(x-1)//2, adds=counts[x, "add"], removes=counts[x, "remove"])
                        for x in range(1, 33)], changes=changes, ideal_immediate=replay.ideal,
                unknown_changes=replay.trace.spec.pictures-len(changes),
                churn={name: sum(len(row[name]) for row in changes)
                       for name in ("retained", "reused", "retries", "occupancy_only")})


def startup(ledger, v, scores, history, costs):
    """Individual scheduled rows retain warm attempts even though primary N excludes them."""
    t0 = ledger.inputs.timeline.t0_us
    report = {r["j"]: r for r in history["reports"] if r["domain"] == "relay"}
    rows = []
    for i in range(30):
        lo, hi = t0+g(i), t0+g(i+1)
        stats = {}
        for s in costs["native"]:
            stats[s["path"]+"."+s["name"]+"."+s["unit"]] = native_window(s, lo, hi)
        rows.append(dict(i=i, source_phase=(ledger.phase+i)%15, mechanism=history["pictures"][i],
                         costs=[r for r in costs["startup"] if r["i"] == i and
                                r["path"] in ("upload", f"down{v}", f"reverse{v}")],
                         telemetry=stats, report=report[i],
                         arrivals={h: dict(picture=scores[h]["pictures"][i],
                                           ticks=scores[h]["ticks"][3*i:3*i+3]) for h in HORIZONS}))
    groups = {}
    for name in ("startup", "early", "after_start"):
        lo, hi = WINDOWS[name]
        panel = rows[lo:hi]
        groups[name] = dict(planned=hi-lo, arrivals=scores["D"]["groups"][name],
                            mechanism=history["groups"][name],
                            telemetry={s["path"]+"."+s["name"]+"."+s["unit"]:
                                       native_window(s, t0+g(lo), t0+g(hi)) for s in costs["native"]},
                            costs=[r for r in costs["scheduled"] if r["bucket"] == (name, "D")],
                            offered=sum(r["mechanism"]["choice"].visual_B for r in panel)
                            if all(r["mechanism"]["choice"] for r in panel) else UNKNOWN)
    return dict(rows=rows, groups=groups, later_fallback=[
        r["picture"] for r in history["pictures"][30:]
        if r["choice"] and r["choice"].reason in ("missing", "stale")],
        residual=[r for r in costs["native"] if r["gauge"]])
