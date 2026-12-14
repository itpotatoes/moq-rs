"""Receiver projections when a native gap prevents the joint dispatch join.

Only intact source pairs can support a receiver projection. A projection has
its own dense addresses. It never seals a lost role, establishes authorization
or claims completeness for a dispatch, sender, or terminal inventory.
"""
from dataclasses import replace

from i1.common import require
from i2 import schema as c
from .integrate import Capture, endpoint, seal


class SurvivingIO(Capture):
    def __init__(self, failed):
        self.attempt, self.time, self.spec = failed.attempt, failed.time, failed.spec
        self.connections = failed.connections
        lost = {x.role for x in failed.losses}
        self.sources = {r:s for r,s in failed.sources.items() if r not in lost}
        require(failed.incomplete and "relay" in self.sources and len(self.sources)>1,
                "no independent pair")
        self.headers = {r:failed.headers[r] for r in self.sources}
        require(all(s.seal.get("lost")==0 for s in self.sources.values()),"lost receiver")
        self._normalize(self.attempt, self.sources)

    def pair(self):
        self.connections = tuple(n for n in self.connections if endpoint(n) in self.sources)
        for key in tuple(self.links):
            if key[1] not in self.connections:
                del self.links[key]
        self.pair_links()

    def readers(self):
        self.original = self.dispatch
        self.dispatch = [row for row in self.original if row[3] in ("Ingress","IngressReset")
                         and (row[0],row[4]["session"]) in self.addresses]
        super().readers()

    def decisions(self):
        def validation(row):
            x = row[4]
            if row[3] == "Validation":
                return c.Ref(**x["receipt"]["complete"]) in self.receipts
            return row[3]=="ReportValidation" and c.Ref(**x["receipt"]) in self.receipts
        self.dispatch = [row for row in self.original if validation(row)]
        super().decisions()
        self.dispatch = self.original

    def audit(self):
        self.lifecycle = {}
        self._inventory({}, self.links)
        require(not self.issues, "incomplete pair")
        # Keep only raw reads and their exact completions and validations.
        # Preserve native references while remapping derivative addresses.
        old = self.native_ref
        self.native_ref = {}
        mapping = {}
        for role, rows in self.rows.items():
            kept = [e for e in rows if e and isinstance(e.record,(c.RawIO,c.ReceiveComplete,c.Validation))]
            self.rows[role] = []
            mapping.update({c.Ref(role,e.seq): c.Ref(role,i) for i,e in enumerate(kept,1)})
            for e in kept:
                src, record = c.Ref(role,e.seq), e.record
                if isinstance(record,c.ReceiveComplete):
                    record = replace(record,last_read=mapping[record.last_read])
                if isinstance(record,c.Validation):
                    rr = record.receipt
                    record = replace(record,receipt=replace(rr,complete=mapping[rr.complete]))
                require(self.put(role,old[src].seq,e.at_us,record,producer=e.producer)==mapping[src],
                        "receiver address")
        self.complete = {k:mapping[v] for k,v in self.complete.items()}

    def projections(self):
        return {r:seal(self.headers[r], events, self.sources[r].seal["through"],
                       self.sources[r].seal["status"]) for r,events in self.rows.items()}
