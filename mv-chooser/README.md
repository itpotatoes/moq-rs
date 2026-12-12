# mv_chooser

Cut B stage 1 supplies a single-owner ingress scheduler, exact detached upload rules,
a metadata-only layout 111 adapter, and verification tooling. There is no transport
in this repository. Synthetic service is **EMULATION ONLY**.

## Publisher integration

1. Bind the plan and profile by SHA-256 of `json_bytes` (compact serde JSON plus LF).
   Every `Profile` field is a required registration input with no default: tick,
   base and optional byte/object/stream caps, the control reserve, optional
   lifetime E (`expiry_us`), mandatory lifetime (`mandatory_expiry_us`), opening
   rates in eighths, initial rates with provenance, the driver population
   (`drivers`, a subset of PR, B2, GS, GI; N2 and SN are shadow-only) and the plan
   digest (`plan_sha256`). `declared` must name the compiled rule version, the
   inequality, the 25,000 µs forecast term, the 250,000 µs S horizon, the
   125–250 ms cutoff range, and the opportunity, settlement and rate-sample rules
   (`engine::RULES`, `INEQUALITY`, `OPPORTUNITY`, `SETTLEMENT`, `RATE_SAMPLES`);
   any other value is rejected. A registered plan (`mv-plan-1`) must also pass
   `content::Ladder::verify` (or `verify-plan`) against the regenerated ledger
   before release; synthetic unit plans use schema `synthetic` only. At the stage
   2a boundary call `engine::validate_stage2a` (one optional slot, registered driver).
   `Part.m` is frame mass, serialized as `M_i`. `Item.split_m` is the partition.
2. Create a fresh `State::new` for each connection generation and membership. Set
   `ready=false` for any part that requires a later `Ready` event. The release time
   is the first allowed slot. Use one monotonic epoch for all inputs.
3. Feed every due event to `apply_batch` together. Call `step` while `active()`.
   A returned recommendation in a successful step is already committed. Expose
   only that admission. Use `state.next_wake()` after the loop and also wake on
   external events. In manual mode `probe` is side-effect free and `commit` validates
   the exact driver key. Use `step` on an idle probe to park. Never commit twice.
   A batch starts probes only if the installed decision state differs from the
   last parked one; `next_wake()` includes every instant at which a counted
   prediction flips with time alone. The complete list of these time boundaries
   is in the module documentation of `src/engine.rs`.
4. Route `Open`, `Start`, strictly increasing cumulative `Prefix` and exactly one
   `Finish` back to the same owner using the full token (generation, membership,
   object, serial). `Finish(_, Success)` requires `Open`, `Start` and a prefix
   equal to w. Only the writer's own `Finish` settles a permit. `Cancel(id)`
   withdraws uncommitted work only; for committed work send `CancelPermit(token)`,
   which keeps the charge until the writer (or its drop guard) reports a terminal.
   `Shutdown` retires uncommitted keys and asks every outstanding writer to stop;
   the state closes, and `drain()` succeeds, only after each has confirmed.
   Invalid batches return an error without applying partial changes.
5. For a self-contained verification log, `audit::Journal` wraps that sequence.
   Use `Header.script=None`, call `batch` and submit only the returned admissions.
   `complete(None)` requires a clean drain and returns JSONL. The journal buffers
   rows in memory outside scheduler state. Bound the capture duration or stream
   equivalent rows when wiring a longer run. No logged winner is trusted on replay.

The scalar rates are unsigned rational bytes per 100 ms. Reports carry uint32
eighths with cutoffs in ms, fully arrived and validated by the caller. The broker
checks membership, completeness, causal times and ordering. `Field` access checks
record rejected requests. Raw report columns are absent from `View`.

## Commands

Set `CARGO_TARGET_DIR=/home/yjlee/build/mv_chooser_target` and export it.
Use `nice -n 10 cargo build --offline -j 2 --release` and
`nice -n 10 cargo test --offline -j 2`. The content tests read the three pinned
local metadata inputs at the registered root. The standalone binary accepts

- `plan ROOT BLOCK FIRST END E_US MANDATORY_US OUT` for a half-open visual range with all 360 ticks.
- `verify-plan ROOT PLAN MANDATORY_US SHA256` to regenerate the ledger and require byte equality.
- `simulate PLAN 'fixtures/EMULATION ONLY.json' OUT` for one virtual ingress serializer.
- `replay LOG` for exact reconstruction from the JSONL alone.
- `corpus` for newline-delimited detached cases on stdin and answers on stdout.

Use the pinned interpreter with `-I -B -S` for `parity.py NEW_DIR BINARY`,
`parity.py compare DIR` or `check_emulation.py LOG`. The independent recount
assumes the supplied scenario's valid reports and ready-on-release objects.
The simulator's virtual return is local completion in a model. No real code path
should use that return to replenish transport credit. A script may inject only
failures, cancellation requests, readiness and observations; the serializer is
the only source of open, start, prefix and success, and every completion is
reconciled against its debits per token.
