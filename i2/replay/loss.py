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

    def receiver_proofs(self, inputs, scheduled, projections, sessions, bindings, extra):
        """Replay intact sources independently of an unjoinable production graph.

        The gap and the engineering hold remain in the decision ledger.
        Physical presence never implies authorization, selection or an absence
        on a stream without both a valid binding and verified coverage.
        """
        from .evidence import Trace, ledger, Receiver, horizon_times, observation_scope
        from .link import media_link

        journals = dict(projections, schedule=scheduled)
        for role, journal in (extra or {}).items():
            require(role in inputs.roles and role not in journals, "extra journal")
            journals[role] = journal
        require(set(journals) <= set(inputs.roles), "independent inventory")
        trace = Trace(inputs.attempt,inputs.timeline,tuple(journals),journals)
        self.planned = ledger(trace,inputs.frames)
        if "link.media" in journals:
            media_link(trace)
        rx = Receiver(trace,self.planned,bindings,sessions)
        trace.checks.extend(self.trace.checks)
        self.trace = trace
        proofs = []
        for key in self.planned:
            for h,until in horizon_times(inputs.timeline,key).items():
                state,receipt,validation,coverage = rx.lookup(key,h,until)
                scope = observation_scope(key,h,until)
                if state=="unknown":
                    trace.check("coverage",None,"unknown_endpoint",affected=scope)
                proofs.append(c.Proof(key,h,state,receipt,validation,coverage,scope,None,False,(),None))
        self.proofs = tuple(proofs)
