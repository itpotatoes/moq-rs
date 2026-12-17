# W4 capture interface

This package has no entry point for a role, suite or launch. Callers must supply the
verified W1 attempt and the scoped facts from W2, W3, W6 and W8. W5 independently
checks physical bindings, publication, timing, eligibility, absence and settlement.
A well-formed row alone confers no decision or readiness authority.

## Dependency preparations

From a clean archive use the pinned CPython 3.14 interpreter. Keep one target and
one generated dependency per builder. The original preparation is unchanged.

```sh
python -B a6_prepare.py
python -B -c 'from i1.quinn_delta import prepare; prepare()'
python -B -m i2.capture.quinn apply
python -B -m i2.capture.quinn check
```

The last two commands apply and verify the I2 delta on exactly the six original
digests. Capture the resulting hashes in the build inventory. Run
`python -B -m i2.capture.quinn restore` before the original I1 pin checks.
The I2 path fails closed under the I1 preparation. The installed I2 observer
activates only on the explicit endpoint call in an I2 process.

## Native producers

* W2 starts `I2Journal::<I1Hash>::start_i2(root, run, role, budget, on_loss)`
  with the role reservation and a nonblocking sticky stop callback. It installs
  `network::endpoint_i2(plan, tls_fd, cert, sink)` and calls
  `Link::enable_i2_meter()` before establishment. Record `watermark()`
  (peak encoded bytes, peak slots, cumulative admitted bytes, sticky loss).
  Include failed starts. After dropping endpoints and joining the runtime,
  independently call `network::after_runtime(expected_sessions, sink)` and
  `network::settle(socket, snapshot, role, sink, deadline, dir)` even on prior
  failure. Check every result and drop every sink before sealing. An I2 seal
  error retains the prefix for audit. Also check its status and watermark.
* W3 binds the verified viewer PUBLISH after OK with
  `Link::bind_i2_report(request, alias, incarnation)`. The existing
  `enqueue_report(report)` uses that actual alias. W3 must remove constant-66
  checks in its own handlers, assert the manifest ID, and retain the alias,
  incarnation and attempt through cancellation. At actual establishment call
  `Link::start_i2_monitor(established_us)` once. Own its oneshot sender and
  task separately from the session JoinSet. After actual endpoint close send
  terminal_us and await both layers of the join result before runtime teardown.
  Preserve grid holes including a missed last regular slot. The additional
  inventory fence cannot substitute for a regular observation.
* Before dispatching each accepted uni stream call
  `Link::i2_raw(id, "accept", stamp, 0, 0, "ok")`. Reader::acquire records
  each actual return. On cancellation without an EOF, reset or error return,
  call `i2_raw(id, "abort", stamp, cursor, 0, reason)` exactly once.
  On the actual admission stop call `Link::i2_accept_stop(at, cause)` before
  waiting for children. Causes are drain, closed, error and cancelled. A closed
  admission requires an independently dated irreversible connection event.
  Call `Link::i2_ingress_end()` after all raw children settle. Preserve
  independent raw_accept, input_span, rx_terminal, uni io_start/end and
  receiver_inventory. Supply cancellation, terminal and validation timestamps.
  Preserve the W3 native poll number, normalized Poll and Ref together.
* Shards use mv.i2.native.1 with 1,792-byte maximum lines and a separate
  1,024-byte average budget over the role cap. Original I1 framing and
  checksum algorithms are retained. Compact fields are lowercase hex of
  row-major little-endian u64 words. Branch width is eight, pending range
  width five, cumulative and delta each sixteen. Each branch has time, poll,
  tag, raw ID or direction, low, high, value and a packed order word.
  Low 16 bits are the zero-based batch ordinal. Upper bits are the process
  order shared with the journal's `lock_order` field. A sample has the exact
  branch prefix consumed by its Quinn lock and the writer prefix at the
  writer_interval row. Later branches can have the same return time.

| Tag | Meaning |
|---|---|
| 0–5 | I1 closed/open/refused, limit update, send-state release, denial mask |
| 6–9 | Stream append, transmit, retry enqueue, ACK, all in raw offsets. Tags 7–9 carry FIN in value |
| 10 | Reset with offset and code |
| 11 | Full length saved before decoding and emitted on acceptance after decryption. Use socket return for time |
| 12 | Process-local observer ID. Join to the disposal tail by role and run |
| 13 | Unsupported 0-RTT replay. Hold the evidence |

## Offline consumption

1. Use `storage.native(path, run, role, seal_sha256, emit)` to verify native
   shards and the independently retained seal. Its callback receives
   `(seq, at, kind, fields)`. Discard proofs on failed completion. Preserve the
   prefix and all errors. `native.source_rows` is for original I1 fixtures only.
2. Feed `native.MeterLog(session, role, D, infrastructure=ids, cancellations=ends)`
   all verified offer, poll, reset, stopped, monitor and sample rows via
   `put(seq, stamp, kind, fields)` plus process-wide disposal rows. Resolve
   the registered WT/MoQT stream IDs and wait-end timestamps independently.
   Build `transport.Job(work, offered_us, size, polls, abandon_us, offer_order,
   abandon_order)` from W3. Orders come from the actual journal lock fields.
   Poll triples are native ID, normalized Ref, Poll with start.seq set to
   lock_order. Use Open.acquired with the ID from actual acquisition and
   accepted_B=0 even though the inherited poll row has a success indicator.
   Check `inventory(direction, jobs, terminal=None)` and call `grid(inv, t0,
   established, terminal)` separately per endpoint using independent bounds.
   Resolve early irreversible termination as (Ref, actual_us). For settlement
   include terminal_fence and irreversible_us in witnesses. Check status,
   terminal, gate_complete, explained_backlog and nullable pending_D_B.
   Unknown required facts hold the gate even with actual transport disposal.
3. Build `receiver.native_fence(role, rows, seal, disposal)` from verified
   rows. Keep the native Ref for each RawIO via `Receiver.raw_refs`.
   W3 supplies `Endpoint(session, direction, through, parts, opportunities)`
   with ordered, half-open Part records covering each stream. Record the WT
   prefix, each header and body and any explained partial suffix. Include its
   Frame for each body. Opportunities are (key, tuple of permitted incarnations,
   Ref) with an explicit witness for an empty tuple. W5 pins Endpoint.digest()
   independently, resolves every Ref and checks the actual parser, schedule
   and binding histories. Supply the endpoint and pin as the last two arguments
   to Receiver. Query deadline, O and D separately. A valid hit with incomplete
   coverage does not establish earliest time.
4. W6 passes all peer bins of a socket to `telemetry.socket_bins(rows, final,
   arm, timeline=(t0,D), peer=ip_port, subtotal=i2_socket_D, end=i2_socket_end)`
   once per peer. Include journal stamps as at. Use the independent manifest
   for timeline and peer. Prove peer quiescence or ordered acknowledgment and
   disjoint active, pre-arm, post-cut and unread inventory for each leg.
   Use signed protocol residuals only for diagnostics.
5. W8 starts `safety.Sampler(B, read, emit, stop)` before B on the independent
   guard. Supply processes, independent roster by name with PID and generation,
   tasks, task_peak, queue_peak_B, output_B, free_B, available_B, load_milli and
   loss. Call `reap(end, timeout, spawned=generations, reaped=usage)` after
   cleanup including independently obtained exit CPU and peak RSS.
6. W8 owns exclusive on-disk admission. `Caps(setup, media, suite, common)`
   defaults are 320, 2140, 512 and 256 MiB respectively (Q13 amended by
   RECORDs 8 and 22). The separate `failed_stage` category stays at 128 MiB. The full
   series needs 477,299,212,288 bytes plus 13 GiB and the 9 MiB seal reserve,
   or 491,267,293,184 bytes in total. For each attempt construct Storage
   with the carried common charge and actual allocation unit. Rebuild Remaining
   from the locked attempt ledger. Invoke quota before any write and again with
   release=True immediately before any possible media publication. Include
   setup in the media cap. Never downgrade an uncertain release. Reserve each
   native role with reserve_native before creation and extend_native before
   Journal.extend_i2 when needed. Complete each reservation with finish_native
   against the retained directory digest. Serialize every other append with
   write(row, offset, bytes), persist the reservation before the bytes, require
   exact lengths and preserve failed reservations. A missing callback is an
   in-memory accounting check only. Include ledger growth, filesystem metadata
   and partial failures. Reconcile all paths and common history on recovery.
   The first score binds the entire raw set. Only correction may add another
   score. The combined burst remains unproved until W2/W3 supply the final
   per-role producer census and encoded lines for storage.burst.

   In readiness rows 9–12, `storage.setup.roles` pairs each pre-spawn
   `budget_B` with `native_peak_B` from `guard.end`. The 100 ms guard sums
   each role's native files at the greater of logical and allocated size.
   Only scans completed before the earliest extension (B + 18.5 s) count.
   A null peak means no observation. Sampling can miss short peaks, the
   final gap to extension and unplanned teardown after a withheld release.
   These file sizes differ from writer-accounted encoded bytes. Only the
   final `storage.roles` values enter the RECORD 6 media-share check.

## Controls

Run `python -B -m unittest discover -s i2/tests/capture`. With the original I1
preparation active, use `python -B -m i2.tests.capture.mutate py` for in-memory
overlays. Use `rust` and `quinn` instead of `py` for separate private git
archives of HEAD, with an absolute CARGO_TARGET_DIR under the owning worktree.
The runner requires the named failure and both clean and restored controls.
W5 must refresh and repeat the fragment after integration.
