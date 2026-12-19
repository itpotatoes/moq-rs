# MV/I2 readiness contract v1

This is the interface for I2_SPEC_v3 §§1–7 and readiness DECISIONS Q1–Q13.
The design SHA-256 is `33954a95d2500e51e0ef4b0e95891a9daa7471319d22b7437cbe97f374060560`.
For I2 under the dated S3 amendment to line 133, each endpoint permits up to 1,024 live control/track tasks per session through join. Original I1 retains 256.
The contract supplies no run permission, SUB branch choice, slot order or readiness verdict.

## Start here

Import `i2.schema` with the repository root on the module path. The runtime uses the
standard library and unchanged `i1.common` primitives. [definitions.json](definitions.json)
is the canonical machine-readable `Definitions` instance. It contains the 27 viewer
rules, speed and service tables and every fixture binding expectation.
[schema.json](schema.json) is the closed Draft 2020-12 structural contract.
Its root accepts full events, headers, seals, definitions and the standalone identity
and schedule documents listed by `json_schema()`. Reference individual types at
`#/$defs/TypeName`. Consumers must also check cross-field invariants in the Python
constructors and independently verify the sealed manifest and evidence. A valid
shape alone cannot establish a treatment, receipt, absence or permission.

```python
from i2 import schema as c

slot = c.Slot(c.Fixture.COMPARISON, c.Arm.SUB, c.Profile.STEP, c.Speed.V2, 3)
setup = c.expectations(slot.fixture, slot.arm)
assert [b.report_id for b in setup.bindings if b.report_id is not None] == [18, 66, 66]
key = c.OpportunityKey(slot.stable_id, 0, "visual", 147, 13)
schedule = c.Schedule(key, 20_000_000, 4_900_000, 24_900_000, 148, 25_050_000)
attempt = c.Attempt(slot, 1, "1234567890abcde0", "a"*64)  # synthetic only
header = c.Header.for_attempt(attempt, "planner")
event = c.Event(header, 1, 200, "W1", c.Scheduled(schedule, 100, 64))
assert c.Event.loads(event.dumps()) == c.Event.expand(header, event.compact())
```

These vectors use invented clocks, IDs, occupancy and lengths. No attempt is created.
The corresponding deterministic slot ID is
`1e7a5dfa9d1256f4b78f90243ae11be9efdd73d70ce5d1ba79e942f1d983423f`.
The logical opportunity ID is
`04110612a99fc25d69f211aa695ad989a71e5a9041cedaa3e648bb0f9e4e27ee`.

## Identity and time

* `Slot` keys the approved fixture, arm, profile, speed and block. A/B/C are
  Ample V1, Step V1 and Step V2. BLIND has no A cell. Comparison block numbers are
  1–6. Concurrent uses V1 with the separately reserved readiness root and phase 0.
  Direct lifecycle A and B use the I1 prefix and phase. Pressure keeps I1 inputs.
  UDP has a profile only. Inherited regression identity uses its original manifest digest.
  Null fields in a slot mean inapplicable. Keep roots and derived seeds as decimal
  strings in private manifests. Give policy code only its authorized projection.
* `Attempt` adds the attempt number, fresh run (16 lowercase hex digits for the wire
  u64), and SHA-256 of the immutable attempt manifest bytes. The manifest binds
  the slot, definition/schema digests, role inputs and pins. Keep its own hash
  external. Count unexpected attempts as deviations. Identity confers no retry.
  I2 media and report namespaces are `i2/<run>/media` and `i2/<run>/reports`.
* `OpportunityKey` identifies a scheduled member by slot ID, viewer, media,
  zero-based index and optional visual tier. Null viewer denotes the one upload.
  Retain all viewer pictures, ticks, reports and potential clones independently of
  service. Joining across arms requires the explicit block, cell, viewer and
  scheduled indices. Never join unrelated attempts on opportunity alone.
* `PhysicalKey` adds the paired session, request initiator, data direction,
  request, alias, nonzero incarnation, track, location, subgroup and positive
  attempt sequence. Allocate a fresh sequence for each new physical attempt on
  a logical member, including repeats in one incarnation. Keep it across polls.
  An acquired raw stream ID is additional evidence. Before binding, use
  `RawStream` with direction and paired session and retain pre-alias failures.
  Bind client and relay session tags by independent connection evidence.
  Emit unresolved raw facts and losses if a pairing cannot be proven.
* Track names are `tick`, `pc.t{tile}.base`, `pc.t{tile}.enh`, `view.v{viewer}`.
  Base and enhancement have tiers 1+2t and 2+2t. Use null tier for nonvisual
  opportunities (wire tick tier 0). Visual location is (i,0), tick/report (0,j),
  with subgroup 0. Keep the I1 32-byte media and report encodings, filler 19,
  cyclic base-before-enhancement ordering and first generation stamps.
* All absolute timestamps use integer CLOCK_MONOTONIC microseconds on one host.
  `_us` also names integer durations and relative PTS. `_B` counts bytes and
  `_bps` counts decimal bits/s. Preserve signed differences in reductions.
  `u(j)=t0+floor(1000000*j/90)`, `g(i)=u(3i)`. Relative PTS subtracts t0.
  Picture and report i and anchor 3i carry ledger event i+1. Other ticks carry 0.
  Each deadline and J include the final microsecond at scheduled time +150000.
  `Timeline` uses B+20 s for t0 and duration+0.7/+3 s for O/D. Durations are
  1 s lifecycle, 4 s pressure, 14 s concurrent/comparison. O and D are inclusive.
  Preserve all later validation and settlement evidence.

## Fixture binding lookup before reading evidence

`BINDINGS` has one entry per fixture/arm combination. Within each entry,
`Binding.initiator` denotes request direction. The exclusive request limit applies
both ways. Read back local and peer uni and bidi grants of 16384 independently at
each endpoint. Verify setup OKs and live bindings independently. Connection 0 is
source, 1–3 are v0–v2. The relay initiates zero requests toward viewers.
Responses and removals allocate no new ID.

| Fixture | Sessions / readbacks | Setup / media OK / PUBLISH_OK / namespace OK | Exclusive limit | Report use |
|---|---|---|---|---|
| i1-regression.v1 | delegated | original manifest | original, including negative 66 | original suite only |
| lifecycle-A.v1, lifecycle-B.v1 | 4 / 8 | 136 / 132 / 3 / 1 | 100 | 66 each, relay G, last 3 of 30 excluded |
| pressure.v1 | 1 / 2 | 34 / 33 / 1 / 0 | 100 | v0 66, hypothetical only, 117 dated |
| concurrent.v1 FULL, persistent comparison.v1 | 4 / 8 | 136 / 132 / 3 / 1 | 8192 | 66 each |
| concurrent.v1 or comparison.v1 SUB | 4 / 8 | 112 / 108 / 3 / 1 | 8192 | v0 18 local G, fast 66 relay G |
| udp-suite.v1 | 0 / 0 | 0 / 0 / 0 / 0 | none | no MoQT or release |

Source requests namespace 0 and relay requests odd media IDs 1…65, tick first.
Pressure has only the local producer. Viewer tick is 0. Persistent visual IDs
2…64 follow tier order. SUB v0 IDs 2…16 follow cyclic U at i=0. Dynamic adds
use even IDs 20…6722 with fresh aliases and incarnations. Do not derive the
actual alias from a tier or ID. Resolve report timing (v+1,p,0,j) with verified
PUBLISH p, source anchor (0,1,0,3i), and the full binding. EXCLUSIVE limits,
allocation order and QUIC credit are separate checks.

`RULES` is in arm roster order with viewers 0, 1, 2 per arm. Use the §2.1
definitions of P, H, U and W. FULL, ALLBASE and BLIND ignore v0 reports.
Hold lengths 6 and 30 freeze the raw mask or fallback mode from r=3+nL.
Rebuild membership on current occupancy. Fast viewers use independent H with W
startup/fallback. RELAY and FRESH trigger at each viewer's own anchor across
all three viewers. The j+3 diagnostic covers 417, 117 or 27 samples. The last
three cannot win dated use. For FRESH they may win from max(3,j) strictly
before A. SUB and L1 v0 carry both local and relay histories on their own run.
The `shadow` binding field marks the other endpoint for this comparison.

`SERVICES` describes media. Both final profiles start at 78,290,712 bit/s
and Step changes to 32,621,130 at +3 s and back at +9 s. Apply the new rate
before equal-time service, carrying credit. Only v0 is proxied. Reverse service
is immediate and both directions add 10000 µs propagation. The inherited
I1-pressure media row uses its constant low rate. W6 supplies separate §4.2
probe schedules, including the inherited 66,000,000/13,600,000 qualification.
Never apply media edges to a probe stage by default.

## Preflight capacity

At each picture the maximum ledger keeps the greatest visual-byte offer
with its own tiers, method, report index and actual opens. The field
byte_winner_opens explicitly names that count. For sizing, read
component_bounds.opens at picture level. Maxima of individual components
can have different witnesses. Window opens, streams_s and bursts.opens use
the pointwise opens bound. Replicated maxima sum each viewer's independent
component bound, including base_tick_B, detail_B and total_B separately.
The replicated burst distribution sums simultaneous picture bounds before
ranking. Preserve byte_winner_opens for both viewer and replicated windows.
These bounds supply no evidence of a realized history or wire capacity.

## Envelope and integrity

Canonical bytes use `i1.common.encode` with UTF-8, sorted object keys, compact
separators and one LF. All fields are required on the wire, including defaults.
Use JSON arrays for Python tuples, enum values for strings, and explicit null
where permitted. Reject duplicate or unknown fields, unknown kinds, floats,
nonfinite numbers, Boolean integers and unsupported versions. Keep NaN output
conventions in the scored artifact. The envelope contains its digest.
SHA-256 is lowercase hex. `stable_id` hashes the canonical three-element array
`["mv.i2.1", PythonTypeName, as_dict()]`. No process hash or journal position
enters a slot or logical opportunity ID.

| Field | Meaning |
|---|---|
| header | Immutable run, role, versioned fixture, slot_id, manifest_sha256, version mv.i2.1, record_version mv.i2.records.2, clock CLOCK_MONOTONIC |
| seq | Positive attempted sequence per (run, role), starts at 1 and continues across shards |
| at_us | Actual event clock, independent of journal append order. Use poll end, raw completion, validation, decision commit or the embedded linearization time as applicable |
| producer | W package emitting the normalized fact, independent of process role |
| record | Closed tagged object. The case-sensitive kind equals the class name in the table below |

Compare the header to `Header.for_attempt` for the approved manifest and expected
role before consumption. Give different journals unique role tags within a run,
including stage and offline derivative journals. `Ref(role,seq)` resolves within
that run. Cross-run artifacts use hashes and explicit input inventories.
Reserve a sequence even on loss. `Event.compact()` stores
`[seq,at_us,producer,record]` with the common header supplied once.
Record revision 2 replaces revision 1 for this preflight. Reject old headers.
Slot, fixture and opportunity identities remain unchanged. In compact AddResult
only, replace a non-null first_useful identical to first_any with the string
`@first_any`. This local reference never crosses a row or a supplier.
`Event.expand` restores the exact event and checks canonical encoding. The schema describes normalized
objects. W4 may use lossless compact native representations and referenced
inventories to meet the inherited record, burst and storage limits. Preserve
the original raw bytes, clock stamps, ordering and physical evidence. Charge
all exports. A normalized sample fitting in a record proves no capacity bound.

Use `Event.journal_row()` for the inherited 2,048 B slot. It rejects overflow.
Keep W5 derivative rows in a separate sealed offline export using the shared
header and compact framing above. Charge the actual entire file, index, seals
and growth to Storage(category="export") and Quota, including oversized rows
with distinct receipts. Never truncate or silently drop an oversized record.
W4 must reserve a proved bound for native capture before release. A native
overflow or invalid observation retains raw bytes, role, sequence, time and
digest in the reserved failure path. Emit a schema_error count, scoped loss,
failed seal and linked Check for the affected predicate. Preserve proved
faults and unresolved dependencies for W5, without synthesizing valid events.

Hash the canonical header then each surviving compact row in journal order
as one byte stream. `Seal` carries that digest, independent attempted/persisted
totals by kind, through time, status and sorted, nonoverlapping inclusive
`LossRange` entries. Preserve original shard chains and protect each seal
with an independent digest in the retained inventory. `Seal.verify` checks
surviving sequence, counts, clock bound and digest. It returns false for a
failed seal and raises on inconsistent framing. Missing seals, lost records
and broken references stay unresolved in dependent scopes. An intact journal
alone cannot prove receipt absence.

## Producers and consumers

The registry is `PRODUCERS`. Each factual observation has one producer.
For shared sites the handler records the action and the observer records its
own evidence. Preserve references between them. Avoid counting two observations
of one action twice.

| Producer | Record kinds | Principal consumers |
|---|---|---|
| W1 | Scheduled, Exposure | W2–W7 as authorized projections, W8 for pins |
| W2 | Generation, ReportSample, ReportCommit, ReportFailure, Anchor, DecisionTrigger, Intent, CatalogueCommit, GateInput, Join, Barrier | W3 via authorized decision/control ports, W4 capture, W5 replay, W7 analysis |
| W2, W3 | Admission, Charge | W4, W5, W7 |
| W3 | SessionReadback, Control, Publication, Availability, Install, Fence, GroupOffer, Poll | W2 gates, W4, W5, W7 |
| W3, W4 | RawIO, ReceiveComplete | W5, W7 |
| W2, W3, W4 | Validation | W5, W7 |
| W4 | SourceRow, Coverage, RangeDelta, DCut, Settlement, WriterExposure | W5, W6 accounting, W7, W8 |
| W4, W6, W8 | Sample | W5, W7, W8 |
| W4, W6, W7, W8 | Storage | W4, W8 |
| W4, W8 | Quota | W5, W8 |
| W5 | DecisionTrigger and Intent for replay shadows, AddResult, Proof, Disposition | W7, W8 |
| W5, W6, W7 | Check | W5, W7, W8 |
| W6 | Suite, Datagram, Timer | W4, W5, W7, W8 |
| W7 | Result | W5 audit, W8 inventory |
| W8 | Exposure, Entry | W5, W7, W8 |

### Local order and decisions

* `Order(at_us,seq,domain)` is captured under the actual serialization. Use
  strictly increasing positive sequences and nondecreasing timestamps within
  an order. The viewer domain is local to a viewer's FIFO, snapshot and
  controls. The relay domain covers that viewer's report commits, A,
  decision, activation and gate actions. For SUB v0 include publication,
  installation, range, validation, admission, fence and poll starts in one
  relay order. Keep `track_seq` as the ordered per-serving-track projection
  across publications, installs and fences. The transport domain is per
  session and direction for meter deltas. Never compare unrelated sequences.
  Journal sequence cannot break a policy tie.
* `ReportCommit` with null receipt denotes successful local validated FIFO
  commitment. Its validation Ref resolves to the same viewer/index/mask
  ReportSample with valid=true and fifo=committed. A relay commit references
  the raw receipt and its Validation. Record the first
  valid commit once. Duplicates reference it without refreshing age.
  `History` uses 14 little-indexed 32-bit words, bit j%32 of word j//32.
  Clear padding and out-of-fixture bits. Hash the canonical array of first
  valid CommitRef dictionaries in index order at the captured high water.
  Retain raw candidates and exclusions independently, including nonwinners.
* `DecisionTrigger` fixes site, order, refresh, cutoff and immutable history.
  Seal G just after inclusive g(r), with j≤r−3. R uses G at A. F uses the
  greatest j≤i strictly before A in the same relay order. At A=g, serialize
  subsequent relay commits past g without delaying the tick. Preserve age-six
  checks at refresh only. Log `Intent` separately from trigger, `Join`,
  admission, raw acquisition, first positive prefix and application writes.
  W5 independently derives policy from the raw inputs.
* `IntentVersion` binds run, viewer, picture, positive version sequence and
  basis. The actual decision commit and execution flag are distinct. Use
  basis `no_anchor` and `shadow_only=true` only with proof of no A by J for
  A1. Keep the dated S, N and deadlines, no execution or selection credit,
  skip choice attribution, and label combined F “intent including dated
  shadows”. Separate the four diagnostic shadow bases. Missing evidence
  stays unknown. The B-only barrier carries only identity and signal.
* SUB v0 `layers` is occupied intent S. `desired_names` is T from prior
  pending/live names, retention and the raw mask. Record S minus T as
  `unreachable`, including synthetic first-base exceptions. Keep C_i public
  at the relay, free of S, T and viewer-local private history.

### SUB, capture and proof

* `Control.reference` is required even before a track exists. Join stages by
  ControlRef(session, initiator, request, sender, message_seq). Use a fresh
  message_seq per attempted message in sender order per paired session and
  direction. Echo that reference on peer decode by ordered wire evidence.
  A response has its own sender and sequence and keeps the initiating request.
  Preserve Order under actual local serialization, including distinct ties.
  Pair to W4 native bytes by wire Ref and verify at W5 against both sessions,
  the stage sequence, native kind, message, size and digest. Unproved pairing
  remains unresolved. Setup has no request. Namespace uses source_to_relay
  request 0. A blocked allocation retains the candidate ID and no binding.
  Keep REQUESTS_BLOCKED with its own sequence for that limit. Leave unrelated
  target, subscription fields and binding null. Require a matching Incarnation
  once known. Preserve allocate, blocked, enqueue, enqueue_failed, dequeue,
  encoded, encode_failed and peer decode separately. Encoded means successful
  completion of the local write. Dequeue alone cannot establish it.
  Installation is ordered insertion with a frozen lower bound. Fence is the
  first withdrawal of permission. Decode and OK are separate. `Publication`
  distinguishes ingress registration, empty subgroup, first serving-track
  visibility, completion and validation. Only visibility contributes a new
  location to the monotone maximum. Preserve it through vacancies, partial
  payloads and late older groups. Freeze `Availability` with the install.
  Every non-null visual high water has group 0…419 and object zero. Object
  one remains legal for the exclusive lower bound. W5 verifies the history.
  Proof.first_obstruction uses §6.1 stage names from the schema. No-anchor
  proofs exclude selection. Retain unknown when evidence cannot locate a miss.
* AbsoluteStart uses (i,0). LargestObject uses (0,0) only before first
  visibility, then (group,object+1). Neither branch is locked by W1.
  Reachability uses the range and [install,fence) intersected with
  [g,min(X,D)] in actual order. Use start-of-µs g, inclusive end-of-µs X,
  exclusive fence and cancellation first for simultaneous unsequenced inputs.
  Check the earliest authorized admission and each poll again. Pending open
  cancellation has no raw ID. Acquired ID counts even before prefix.
  Preserve crossing results, racing bytes and each charge through release.
  Controls (a) and (b) fail on second admission or dispatch even with one
  receipt. Require full uniqueness and resource proof for partial work.
* `ReceiveComplete` refers to the last raw read. `ReceiptRef` resolves a
  physical attempt and stream after binding. Validate through settlement.
  `AddResult` uses the earliest own-incarnation ReceiveComplete for k≥i
  subsequently validated and in S_k. Keep first-any, other supplier,
  validation and O/D censoring distinct. Missing time never means zero lag.
  Prove absence independently through contiguous coverage, clock, inventories
  and validation. Earlier irreversible terminal requires settled reads and
  proof of no future ingress. No sender action supplies a negative receipt.
* `RangeDelta` offsets are half-open byte spans in application coordinates.
  Reconstruct inclusive D under actual poll order or use a synchronized cut.
  Account for accepted, outstanding and abandoned bytes separately by class
  and direction. Union unsent/retry offsets excluding ACKed and reset bytes.
  Keep crossing polls and post-D results. Unknown cut quantities may be null.
  `Settlement` independently records disposal, terminal, drains, joins and
  live ownership. A nonempty D cut can settle. A late sample cannot close it.
* W6 reserves an entire suite try before spawning, preserving every unstarted
  or failed stage. Evaluate active timers per profile, direction, stage and
  kind, with idle, structurally inapplicable and missing evidence distinct.
  W6 assigns one strictly increasing proxy_seq across both directions per
  run, profile and stage under proxy serialization. Include Datagram operations
  (endpoint tx/rx use null), edges, service, propagation and Timer events.
  PollTiming.decision_seq reserves a position in that same order as poll ID.
  Timer.proxy_seq locates its return or immediate recheck. Use one row per
  call including interrupts and errors. Order equal stamps by these sequences.
  Replay the absolute requested_us at decision_us independently. Record
  pre_poll_us and the actual timeout_us passed. When due, recheck immediately
  with null timeout. Keep input_ready, interrupted and error distinct from
  expired even after the deadline. Only expired contributes Timer.slip_us.
  For observed events actual_us equals Event.at_us. Retain violations in the
  raw failure path above. W5/W6 must still verify ordering and Q9 exercise.
  W8 records action-specific permission, veto, intent, spawns, withholding,
  zero production, possible release and terminals. A veto grants no retry.
* Register each `Check` against one of the four §7.1 classes before entry.
  For W1 and W1B use `Check.from_hook(hook, status, evidence)` with the pinned
  fragment row. Both hook_id and input_or_action equal the stable hook ID.
  Keep prose in reason. Map all to null, v0…v2 to integers, through_D to D.
  The ID joins back to the preflight, series or attempt interval. Leave the
  whole interval shared until independent replay supplies narrower proof.
  Null scope dimensions mean no narrowing in that dimension. Include shared
  dependencies until independent sealed proof establishes a final boundary.
  Keep scoped dispositions, the worst flag, exercise gaps and permission
  separate. Preserve simultaneous faults and missing evidence. W5 supplies
  recommendations only. W7 uses scheduled denominators, raw receipt times,
  signed P−A, and separate shadow and effective coverage.
* W5 supplies one overall progression Disposition with scope
  `Scope(None, None, None, None, None, ("slot",), True, None)` to the cursor.
  Preserve all narrower dispositions separately. Report an isolated endpoint
  gap with verified treatment as permitted UNKNOWN/advance. Use NA for no-entry
  L1 and only proved ordinary failures for SETUP_RETRY/retry on tries 1–2
  or SETUP_EXHAUSTED/stop with permission false on try 3. For the overall
  decision keep verdict and worst_attempt consistent. W8 proves publication,
  participant zero production, elapsed media duration from t0 and actual reap.
  The local bounds alone cannot prove any of those facts.
* Append `Storage` rows with artifact tags, growth, prior and current digests.
  Count launcher, guard, proxy, failed stages, journals, seals, private archive,
  inputs, scores and export growth. Bound common files separately. Check
  `Quota` including reserve and remaining full series before release.
  A reviewed scoring-only correction links the previous result and review
  to identical raw inputs. Retain prior results. No behavioral repairs
  mid-series.

## I1 mapping

`I1_REUSED` and `I1_EXTENDED` are the exact native-kind lists.
`SourceRow` is an immutable reference to a retained `mv.i1.records.1` row
with role, attempted sequence, full original shard and row hashes.
Check the original version, shard, row, kind and trailer before use.
No I1 result is admitted as I2 evidence. Keep focused adjudication fixtures,
diagnostic-only instrumentation and the original negative tests under their
original manifest. In particular I1 `fence` alone does not prove withdrawal.

| Handling | I1 evidence | W1A normalized use |
|---|---|---|
| Reuse original fields | picture_generation, tick_generation, priority, control_priority, control_offer, control_progress, input_span, control_eof | SourceRow and schedule/binding joins |
| Reuse original fields | io_start/end/stopped/join, child_terminal, task_start/end, owner_join, observer_join, skipped_samples, quinn_branch, connection_end, production_end, quiescent, usage, exit, watchdog, stop | SourceRow with independent coverage and final checks |
| Extend | setup, bootstrap, ready, armed, limits, connection, allocate, refused, bind, control, revoke, interlock_failure, setup_withheld, begin, spawn, publish, sample | SessionReadback, Control, Entry, Exposure, Sample |
| Extend | report_sample, report, report_suffix, validated, snapshot, gate_input/failed, join_state, clone_state, charge, balance, disconnect | ReportSample/Commit/Failure, Anchor, trigger, versioned intent, GateInput, Join, Charge |
| Extend | declared, generator, offer, open, open_cancel, writer_cancel, gate_poll, poll, poll_totals, handoff, fin, reset, stopped, partial_reset, abandon | physical attempts, Admission, Poll, Charge, RangeDelta and WriterExposure |
| Extend | raw_accept, prefix_read, lookup, header, visible, payload, receipt, attestation, rx_terminal/end/aborted, receiver_inventory | RawIO, ReceiveComplete, Validation, Coverage. Separate serving visibility |
| Extend | producer_close, drained, join, retire, fence, lease, pending_range, writer_interval, stats, socket_arm/counts/fence, settlement_end | explicit fences, order, DCut and Settlement |
| Extend | wake, datagram | staged Suite, Datagram and Timer |
| New | no sufficient I1 witness | scheduled identity, history domains, C_i, Barrier, publication maximum, Availability, Install, GroupOffer, AddResult, gaps, exposure, scopes, checks, Proof, Disposition, Storage, Quota and Result |

## Verification

Run `python -B -m unittest discover -s i2/tests/contract` from the root using
the pinned CPython 3.14 interpreter. The external Draft 2020-12 check runs when
`jsonschema` is already available. All constructor, canonical, artifact and
integrity checks are dependency-free. For a reviewed interface change regenerate
`definitions.json` from `Definitions().dumps()` and `schema.json` from
`json.dumps(json_schema(), indent=2, ensure_ascii=False) + "\n"`. Keep fixture,
contract and record versions explicit. Route contract changes through W1 and
the hook fragment through W5 before integration.
