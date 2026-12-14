"""Attempt reduction for verified recorder failures. No invented missing rows."""
from i1.common import require
from i2 import schema as c
from i2.validity import Audit, reduce_attempt


class LossReplay:
    def __init__(self, attempt, losses):
        require(losses, "empty loss review")
        self.attempt, self.losses = attempt, losses
        self.trace = Audit()
        for loss in losses:
            s = loss.gap.scope
            family, witness = ("journal", "loss_or_trailer") if s.shared else ("coverage", "unsealed")
            self.trace.check(family, None, witness, loss.evidence, affected=s)
        # Hold adoption independently of causal scope, even if every
        # endpoint has separate proof of a closed final boundary.
        self.trace.check("integration", False, "recorder_loss", *(x.evidence for x in losses), pending=True)

    @property
    def checks(self):
        return tuple(self.trace.checks)

    def recommend(self, facts, endpoints, *, role, first_seq=1, checks=None, **options):
        combined = dict(checks or {})
        for i, record in enumerate(self.checks, first_seq):
            ref = c.Ref(role, i)
            require(ref not in combined, "check collision")
            combined[ref] = record
        return reduce_attempt(self.attempt, facts, combined, endpoints, **options)
