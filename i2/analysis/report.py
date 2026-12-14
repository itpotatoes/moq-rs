"""Private, deterministic derivative tables. W8 owns retention, quotas and pins."""
from dataclasses import fields, is_dataclass
from fractions import Fraction
from i1.common import digest, encode, require
from i2 import schema as c
from i2.replay import Inputs
from .adapter import BoundReplay, normalize
from .audit import physical
from .cost import Accounting, costs
from .mechanism import startup, subscription, timing
from .pairs import Signature
from .score import LABEL, members, viewer


def analyze(inputs: Inputs, replay: BoundReplay, *, phase: int, accounts=Accounting()):
    ledger = normalize(inputs, replay, phase)
    cost = costs(ledger, accounts)
    cost['physical'] = physical(ledger, accounts.complete_paths)
    scores, history, early = {}, {}, {}
    for v in range(3):
        scores[v] = viewer(ledger, v)
        history[v] = timing(ledger, v)
        early[v] = startup(ledger, v, scores[v], history[v], cost)
    t = replay.trace
    return dict(attempt=inputs.attempt, timeline=inputs.timeline, projection=replay.projection,
                signature=Signature.from_ledger(ledger),
                scope="provisional L1, requires first entry and scoped dispositions",
                score=dict(intent_label=LABEL, primary="post_warm", highlight="middle",
                           viewers=scores, objects=list(members(ledger)), faults=ledger.journal.faults),
                cost=cost, balance=cost["balance"],
                diagnostic=dict(timing=history, startup=early, subscription=subscription(replay),
                                exercises=replay.exercises, checks=replay.checks,
                                telemetry=[e for cls in (c.Sample, c.Timer, c.WriterExposure,
                                                         c.Settlement) for e in t[cls]]))


def plain(value):
    if isinstance(value, Fraction):
        return [value.numerator, value.denominator]
    if isinstance(value, c.Model):
        return value.as_dict()
    if is_dataclass(value):
        return {f.name: plain(getattr(value, f.name)) for f in fields(value)}
    if isinstance(value, dict):
        return {str(k): plain(v) for k, v in value.items()}
    if isinstance(value, (tuple, list)):
        return [plain(x) for x in value]
    return value


def artifact(kind, table, scope, inputs_sha256, scorer_sha256, *, prior=None, review_sha256=None):
    """Return bytes and the W7 Result. Inputs digest binds the independent raw inventory."""
    if prior:
        require((prior.inputs_sha256, prior.scope, prior.report) == (inputs_sha256, scope, kind),
                "rescoring changed evidence or scope")
    raw = encode(dict(version="mv.i2.analysis.1", report=kind, table=plain(table)))
    return raw, c.Result(kind, scope, inputs_sha256, digest(raw), scorer_sha256,
                         prior.result_sha256 if prior else None, review_sha256)


def metric_run(report, measure, first_run, dispositions):
    """Bind one scheduled panel to its three metric-specific W5 dispositions.

    Names are pictures.on_rate, ticks.received_rate, pictures.P.p95, etc.
    Work names are down.accepted.B or reverse.validated.objects. For a
    missing stage, zero requires its own complete path and evidence family.
    """
    from .pairs import Run
    from i1.score import UNKNOWN

    require(measure.horizon in ("deadline", "O", "D"), "scheduled metric horizon")
    parts = measure.name.split(".")
    values = []
    for v in range(3):
        if parts[0] in ("pictures", "ticks", "anchors"):
            panel = report["score"]["viewers"][v][measure.horizon]["groups"][measure.window][parts[0]]
            if len(parts) == 3:
                require(measure.unit == "us", "tail units")
                vector = panel[parts[1]+"_n_min_p01_p50_p95_p99_max"]
                rank = ("n","min","p01","p50","p95","p99","max").index(parts[2])
                require(rank > 0, "tail statistic")
                value = UNKNOWN if vector == UNKNOWN else vector[rank]
            else:
                key = parts[1]
                share = key.endswith("_rate") or key in ("pair_coverage", "shadow_coverage")
                require(len(parts) == 2 and measure.unit == ("share" if share else "count"), "metric units")
                value = panel.get(key, UNKNOWN)
        else:
            control = len(parts) == 4 and parts[1] == "control"
            path, stage, field = (parts[0], parts[2], parts[3]) if control else parts
            require(path in ("down", "reverse") and field in ("objects", "B")
                    and measure.unit == ("count" if field == "objects" else "B"), "cost units")
            require(stage in ("setup", "namespace", "publish", "requests_blocked",
                              "add", "remove", "ok", "error", "done", "cancel", "retire") if control
                    else stage in ("planned", "intended", "suppressed", "admitted", "opened", "partial",
                              "accepted", "handed_off", "abandoned", "validated", "WT", "MoQT"),
                    "cost stage")
            hop = path+str(v)
            cost = report["cost"]
            family = {"planned": None, "intended": "intent", "suppressed": "intent",
                      "validated": "receipt"}.get(stage, "physical")
            uncertain = (control and hop not in cost["complete_paths"]) or any(
                r["path"] == hop and r["horizon"] == measure.horizon
                and r["window"] == measure.window and r["evidence"] == family for r in cost["unknown"])
            value = UNKNOWN if uncertain else sum(row[field] for row in cost["scheduled"]
                    if row["bucket"] == (measure.window, measure.horizon) and
                    row["path"] == hop and row["stage"] == stage
                    and (row.get("kind") == "control") == control)
        values.append(value)
    sub = report["diagnostic"]["subscription"]
    return Run(report["attempt"], first_run, report["signature"], measure, tuple(values),
               tuple(dispositions), report["balance"], sub["branch"] if sub else None, report["timeline"])
