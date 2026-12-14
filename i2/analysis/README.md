# Offline I2 tables

Only sealed comparison and concurrent media have a W7 score. Use W5's typed
pressure diagnostic separately. No API here creates entries, runs roles, picks
a SUB start, closes evidence, or authorizes a live step.

```python
from i2.analysis.adapter import replay_bound
from i2.analysis.report import analyze, artifact, metric_run
from i2.analysis.pairs import Measure, inventory, reduce_metrics

replay = replay_bound(inputs, journals, projection_sha256=manifest_projection_sha256)
tables = analyze(inputs, replay, phase=phase, accounts=accounts)
m = Measure("pictures.sync_rate", "share", "middle", "O")
proofs = reduce_metrics(inputs.attempt, inputs.timeline, m, facts, checks, states, edges=edges)
row = metric_run(tables, m, first_entries_by_slot[inputs.attempt.slot], proofs)
# Collect one row per sealed slot for this m, retaining every deviation.
panel = inventory(rows, m, "minimum", missing=missing_by_slot)
raw, record = artifact("pair", panel, scope, raw_inventory_sha256, scorer_sha256)
```

W1 must pin `Projection.capture(inputs).sha256` in the immutable attempt
manifest before replay. W8 supplies that independently verified field. It
covers the ordered frames (all sizes and point counts) and the three private
mask histories, including unsampled rows. The W7 wrapper snapshots the input
before W5 reads it and keeps a frozen projection with the full Attempt.
Normalization rejects a bare Replay or a different projection. This adapter
is for the W5 base without its own projection field. The adapter rebuilds all scheduled keys
and relies on W5's binding, receiver, interval and decision verification.
W5's attested positives remain visible through unrelated gaps. Without a
C2 prefix, an earlier hidden receipt may precede an observed one. Only an
identified predicate gets a value. Unknown quantities are `"unknown"`.
Undefined times are null. Empty statistics and rates on a known zero
denominator use `"NaN"`. I1 share pairs retain their original counts.
Artifact fractions for derived quantities are exact [numerator, denominator].

The top-level score contains independent deadline, O and D inventories,
including the combined F label and actual/shadow contributions. The D rows
also classify first appearance. The same time base applies to all members.
Only raw observations and mechanism diagnostics include warm rows as
ordinary opportunities. Compare primary success rates from the post-warm
and middle groups. A SUB rescue requires successful true-base completion
outside intent. Older contribution requires matching the actual receipt
binding to its W5 interval and an earlier install target. A new request
with the same track cannot supply this witness.

## Timing and subscription

The freeze clock is the scheduled g(j) for both pictures and report uses.
Lag ordering and signed slack remain diagnostic at startup and after J.
An eligibility flag concerns the pre-A comparison on a usable anchor,
independently of eventual execution. The expected PUBLISH ID comes from
the contract. An observed report ID requires the paired setup inventory,
W5 positive receipt and matching raw object, stream, location and binding.
Without this evidence the ID is unknown even for a local FIFO commit.

For each SUB add, read the control censor together with first-any and
first-useful availability. The raw W5 AddResult is retained for audit.
The transition panel identifies whether the earliest useful time is
established. An earlier unclassified intent can prevent that identification.
A missing receipt needs W5 path-wide receiver continuity through the cut.
A pending open at D excludes cancelled waits and separately counted
crossing calls. A gap in permission history remains visible.

## Costs and diagnostics

`Accounting()` assumes no complete physical path. Declare a path complete
only with independent admission, polling and abandonment inventories through
settlement. Paths are upload, down0…2 and reverse0…2. W4 supplies native
counter deltas and gauge readings via `Reading` with the original Ref,
occurrence time and unit, including successful endpoint UDP datagrams,
UDP payload B, loss, retransmission, queue, cwnd and flight. Keep proxy legs
separate. Each native series is identified by (path, name, unit). Attest the
entire series before including it in complete_series. W7 retains observed
samples through gaps. It sums deltas and takes peaks of gauges. Preserve
original sampled and coverage records alongside these projections.

W4 supplies all readings from one Sample together. The offline join requires
the Sample inventory to match `sample_digest(readings)`, the SHA-256 of
the canonical, sorted [path, name, unit, value, gauge] rows for that Ref.
Match the sealed W4 producer, actual event clock, series and connection.
Rejected readings cannot enter sums or bins. Startup rows and subtotals
retain observed, complete and value separately. Supply `complete_intervals`
as (path, name, unit, start_us, end_us) with exclusive end where only local
coverage is proved. Include teardown control Refs in `teardown_controls`.
Setup/prebind and teardown each get a separate bucket. Other sent controls
use their target picture at each inclusive cut, even across window edges.
Actual bins always retain send time.

Scheduled buckets use (window, horizon). Physical bins use floor((time−t0) /
100000), including negative setup bins and drain from bin 140. The grid gives
empty bins. Sparse counts are observations only until their evidence family
is complete. Scheduled object counts deduplicate physical attempts within
each cell. Objects with several fragments can touch several bins. Sum bytes
across disjoint bins only. Planned and intent are opportunity levels. WT
prefix, MoQT framing and controls remain separate. Validation uses L1 read
time with subsequent attestation. Partial and handoff split accepted work at
the cut. Accepted without D receipt, outside-truth, outside-intent, delayed,
racing and post-D work are overlapping diagnostic subsets. Inspect physical
work and W5 permission findings together. Temporal overlap alone does not
identify a packet, an ACK, a treatment violation or a causal effect.

Balance uses scheduled v0 visual amounts at each stage. Opens are represented
stream counts at that stage. The opened panel measures actual acquisitions.
One tile enters turnover even if both layers are present. Differences use
L1 minus BLIND and the L1 reference. At a zero reference the relative value
is NaN and the flag tests absolute inequality. A flag never changes a pair.

## Pairing and retention

Supply the picked Attempt from W5 first_entries on W8's complete attempt
history, or its checked run ID. Keep the original reference even for a lost
first entry. A typed Attempt must match the slot.
Use the three W5 metric reductions in viewer order. Bind them to Attempt
and Measure at reduction. The registered object-to-metric dependency graph
must link relevant proof IDs to the matching `metric_scope` dependent.
Include explicit empty edges for reviewed independent object scopes. A
missing object registration is an input error. Use absent for a proven
zero, valid for a separately established nonzero level.
Supply independent endpoint states, entry facts and the complete check map.
The scoped verdict, entry, treatment, L1, interval, direction and dependents
must agree. Each bare or unrelated disposition withholds that component.
The attempt-wide worst flag stays separate. A certified audit with a clean
metric verdict leaves that metric available.
Retain deviations. Supply a missing slot map keyed by stable slot ID with
(status, reason) tuples, including failed attempts without an entry. A slot
without a supplied record or reason defaults to unstarted. Keep A, B and C
separate. The scheduled signature excludes attempt-specific identities
and clocks. Check W1 provenance and seeds separately.

Use one Measure per window, horizon and unit. Examples include
`pictures.pair_coverage`, `pictures.match_rate`, `pictures.detail_on_rate`,
`ticks.timely_rate`, `anchors.received_rate`, `pictures.P.p95`,
`down.accepted.B`, `reverse.validated.objects` and `reverse.control.add.B`. Units are share, us, B and
count. For an externally identified diagnostic construct a Run directly
with three unrounded values, a Timeline and the same bound verdicts. Select v0, v1, v2, slow, fast, all, minimum
for success, maximum for costs or aggregate for bytes. Use the W5 scoped
treatment status even if two observed levels coincide. No pooling or
inference about playout, perception or controller runtime follows.

W8 retains the returned bytes, W7 Result and the exact independent inventory
under private versioned paths. Charge all artifacts to the attempt. A reviewed
correction passes the prior Result and review hash to artifact with the same
input digest, scope and report kind. Keep the old bytes and evidence.
