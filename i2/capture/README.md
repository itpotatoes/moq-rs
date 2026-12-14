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

* W2 starts `I2Journal::<I1Hash>::start(root, run, role)`, installs
  `network::endpoint_i2(plan, tls_fd, cert, sink)` and calls
  `Link::enable_i2_meter()` before establishment. Record `watermark()`
  (peak encoded bytes, peak slots, cumulative admitted bytes, sticky loss).
  Include failed starts. After dropping endpoints and joining the runtime,
  independently call `network::after_runtime(expected_sessions, sink)` and
  `network::settle(socket, snapshot, role, sink, deadline, dir)` even on prior
  failure. Check every result and drop every sink before sealing.
* W3 binds the verified viewer PUBLISH after OK with
  `Link::bind_i2_report(request, alias, incarnation)`. The existing
  `enqueue_report(report)` uses that actual alias. W3 must remove constant-66
  checks in its own handlers, assert the manifest ID, and retain the alias,
  incarnation and attempt through cancellation. Keep exactly one
  `Link::monitor()` future per endpoint from establishment through terminal.
* Before dispatching each accepted uni stream call
  `Link::i2_raw(id, "accept", stamp, 0, 0, "ok")`. Reader::acquire records
  each actual return. On cancellation without an EOF, reset or error return,
  call `i2_raw(id, "abort", stamp, cursor, 0, reason)` exactly once.
  Call `Link::i2_ingress_end()` after all raw children settle. Preserve
  independent raw_accept, input_span, rx_terminal, uni io_start/end and
  receiver_inventory. Supply cancellation, terminal and validation timestamps.
  Preserve the W3 native poll number, normalized Poll and Ref together.
* Shards use mv.i2.native.1 with 1,792-byte maximum lines and a separate
  1,024-byte average budget over the role cap. Original I1 framing and
  checksum algorithms are retained. Compact fields are lowercase hex of
  row-major little-endian u64 words. Branch width is eight, pending range
  width five, cumulative and delta each sixteen. Each branch has time, poll,
  tag, raw ID or direction, low, high, value and zero-based batch ordinal.

| Tag | Meaning |
|---|---|
| 0–5 | I1 closed/open/refused, limit update, send-state release, denial mask |
| 6–9 | Stream append, transmit, retry enqueue, ACK, all in raw offsets |
| 10 | Reset with offset and code |
| 11 | First accepted server datagram length before decryption, outside normal RX |
| 12 | Process-local observer ID. Join to the disposal tail by role and run |
| 13 | Unsupported 0-RTT replay. Hold the evidence |

## Offline consumption

1. Use `storage.native(path, run, role, seal_sha256, emit)` to verify native
   shards and the independently retained seal. Its callback receives
   `(seq, at, kind, fields)`. Discard proofs on failed completion. Preserve the
   prefix and all errors. `native.source_rows` is for original I1 fixtures only.
2. Feed one `native.MeterLog(session, role, D)` with that endpoint's records
   via `put` plus all process disposal records. Give `inventory(direction, jobs)`
   immutable `transport.Job` rows, including never-opened offers. Every poll carries
   its native ID, normalized Ref and Poll. Exclude WT and MoQT bytes from job size.
   Keep the order of the actual meter lock. Use the lock prefix for tied sample
   checks. Use the full trajectory for inclusive D, post-D and final ownership.
   The Job cursor is absolute on the raw stream. RangeDelta offsets are relative
   to the application object. A raw append can precede its poll return.
3. Use `receiver.native_fence` on independent terminal inventories and
   `receiver.raw` on reader facts. W3 supplies verified frame starts and sizes,
   including partial objects. Preserve unknowns on missing framing, unresolved
   aliases, clock errors, dropped validation or unreliable closure. Use
   `Receiver.horizon(schedule, timeline, name)` for deadline, O and D.
4. `telemetry.grid` consumes actual 10 ms samples with closing counter batches.
   `exposures` requires a verified poll and actual wait end. W6 supplies
   service and queue events and active leg counts with disjoint pre/post cuts.
   UDP differences are signed diagnostics. No packet identity follows from
   subtracting protocol counters.
5. W8 starts `safety.Sampler(B, read, emit, stop)` on the independent guard
   before B. Supply live PIDs, resource peaks and charged bytes, including the
   supervisor. Use `reap(end, timeout)` after the last child. Require a true
   return from each emit. Serialize storage admissions before each append,
   preserve the failure reserve, and check `Storage.quota` for every remaining
   attempt and common file before release. Capacity failure stops the series.

## Controls

Run `python -B -m unittest discover -s i2/tests/capture`. With the original I1
preparation active, use `python -B -m i2.tests.capture.mutate py` for in-memory
overlays. Use `rust` and `quinn` instead of `py` for separate private git
archives of HEAD, with an absolute CARGO_TARGET_DIR under the owning worktree.
The runner requires the named failure and both clean and restored controls.
W5 must refresh and repeat the fragment after integration.
