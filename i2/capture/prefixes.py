"""Advance the same lock prefixes as Inventory.snapshot for a long monitor grid."""
from collections import Counter, defaultdict, deque

from i1.common import require
from . import transport as tx


class Prefixes:
    """One forward pass per verified inventory. Released jobs cannot be pending.
    A retry on a persistent stream can revive any previously accepted range.
    """
    def __init__(self, inv):
        self.inv = inv
        self.credit = []
        tx.credit(inv.rows, inv.server, inv.opens, True, inv.infrastructure, prefix=True, history=self.credit)
        self.writes = deque(sorted(inv.polls.values(), key=lambda p: p.start.seq))
        self.offers = deque(sorted(inv.jobs, key=lambda j: j.offer_order))
        self.live = defaultdict(dict)
        self.streams = defaultdict(list)
        self.buffers = defaultdict(tx.Buffer)
        self.count = self.order = 0

    def advance(self, reading):
        require(reading.previous_order == self.order and self.count <= reading.count, "prefix sequence")
        self.order, self.at = reading.order, reading.actual
        self.polls = []
        while self.writes and self.writes[0].start.seq < self.order:
            self.polls.append(self.writes.popleft())
        while self.offers and self.offers[0].offer_order < self.order:
            j = self.offers.popleft()
            self.live[j.work.logical.media][j.work] = j
            if j.work in self.inv.starts:
                self.streams[self.inv.starts[j.work][0]].append(j)
        for when, _, tag, sid, a, b, value, _ in self.inv.rows[self.count:reading.count]:
            require(when <= self.at, "future prefix")
            if tag in (4, 6, 7, 8, 9, 10):
                self.buffers[sid].apply(tag, a, b, value)
                if tag == 8:
                    for j in self.streams[sid]:
                        self.live[j.work.logical.media][j.work] = j
        self.count = reading.count

    def pending(self, media):
        totals, spans = Counter(), []
        jobs = self.live[media]
        for work, j in list(jobs.items()):
            if j.offered_us > self.at:
                continue
            accepted = sum(p.accepted_B for _, _, p in j.polls if p.stage == "Application"
                           and p.end_us <= self.at and p.start.seq < self.order)
            writer = j.size-accepted
            if j.abandon_us is not None and j.abandon_us <= self.at and j.abandon_order < self.order:
                writer = 0
            u = r = 0
            if accepted and self.at <= self.inv.through:
                sid, lo = self.inv.starts[work]
                u, r = self.buffers[sid].pending(lo, lo+accepted)
                if u+r:
                    spans.append((sid, lo, lo+accepted, u, r))
            if not writer+u+r:
                del jobs[work]
            else:
                totals.update(writer=writer, unsent=u, retry=r, jobs=1)
        return totals, spans
