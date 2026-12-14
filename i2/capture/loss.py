"""Normalize the lost native suffix, without treating its prefix as a full journal."""
from collections import Counter
from dataclasses import dataclass

from i1.common import require, decode, digest, encode, integer
from i2 import schema as c
from i2.validity import scope


@dataclass(frozen=True)
class Loss:
    role: str
    seal_sha256: str
    gap: c.LossRange
    counts: tuple
    evidence: c.Ref


def losses(attempt, sources):
    result = []
    for role, source in sorted(sources.items()):
        s = source.seal
        require(s["id"] == ["mv.i2.native.1", attempt.run, role], "source identity")
        if not s.get("lost"):
            continue
        first, _, _, why = s["first_loss"]
        counts = Counter(s["attempted"])-Counter(s["persisted"])
        require(sum(counts.values()) == s["lost"] and first == len(source.rows)+1, "loss inventory")
        proof = c.Ref("loss."+role, first)
        start = s["earliest_loss_us"]
        # Only pure viewer-side receipt/validation losses are local. A
        # validation can concern a read before the time of the lost row.
        if role in ("v0", "v1", "v2") and counts.keys() <= {"receipt", "attestation", "sub_validation"}:
            affected = scope(int(role[1]), "relay_to_viewer", dependents=("l1",), shared=False)
        else:
            affected = scope(start=start, boundary=proof)
        cause = "quota_or_schema" if why == "quota or schema" else why
        gap = c.LossRange(first, first+s["lost"]-1, start, s["through"], affected, cause)
        result.append(Loss(role, source.pin, gap, tuple(sorted(counts.items())), proof))
    return tuple(result)


def auxiliary_loss(attempt, role, raw, pin):
    """Only negative evidence. Neither envelope establishes a clean close."""
    require(role in ("launcher", "proxy") and digest(raw) == pin, "auxiliary loss seal")
    data = decode(raw)
    require(raw == encode(data), "auxiliary encoding")
    if role == "proxy" and len(data) == 8:
        version, run, actor, through, attempts, saved, first, lost = data
        require((version, run, actor) == ("mv.i2.loss.1", attempt.run, role)
                and len(attempts) == len(saved) == 2, "proxy loss identity")
        kinds = ("datagram", "other")
        attempts = dict(zip(kinds, attempts))
        saved = dict(zip(kinds, saved))
        cause = "proxy_journal"
    else:
        seal, checksum = data
        require(digest(encode(seal)) == checksum and seal["id"] == ["mv.i1.records.1", attempt.run, role]
                and seal["error"] is None, "auxiliary identity")
        first, _, _, _ = seal["first_loss"]
        through, lost = seal["through"], seal["lost"]
        attempts, saved = seal["attempted"], seal["persisted"]
        require(integer(seal["last"])+1 == first, "auxiliary first loss")
        cause = "auxiliary_journal"
    attempted = Counter({k: integer(v) for k,v in attempts.items()})
    persisted = Counter({k: integer(v) for k,v in saved.items()})
    require(attempted >= persisted and integer(first, 1) == sum(persisted.values())+1
            and integer(lost, 1) == sum(attempted.values())-first+1, "auxiliary loss count")
    # No independent lower time bound across these producers.
    proof = c.Ref("loss."+role, first)
    gap = c.LossRange(first, first+lost-1, 0, integer(through), scope(), cause)
    return Loss(role, pin, gap, tuple(sorted((attempted-persisted).items())), proof)
