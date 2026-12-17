# REHEARSAL — not evidence

RECORD 18 decision 2 covers these off-series engineering diagnostics. Never
use the resulting grants, readiness records, comparison output or synthetic
prefix as evidence for a series, or to tune any experiment parameter. Report
entered engineering media separately. A failed row ends the invocation.

## Use

The command below prints a plan only. It has no subprocess, bind, build,
directory creation or grant side effect. The checkout selects the production
Python modules and the release binaries. Use the supplied CPython 3.14 venv.

```bash
C=/home/yjlee/build/moq-rs-i2-rehearse
P=/home/yjlee/바탕화면/Skew/.venv/bin/python
D="$C/i2/rehearse/driver.py"
B=/home/yjlee/Skew_offsync/runs/i2_rehearsal
export PYTHONPYCACHEPREFIX="$B/cache-$$-$RANDOM"
"$P" -B -I -X pycache_prefix="$PYTHONPYCACHEPREFIX" "$D" --checkout "$C" --base "$B" --case lifecycle_A --plan
```

For an approved real run, select the clean prepared candidate as `C`, keep
`D` pointing to this tool, and replace `--plan` with `--live` for **one**
case. The driver does not seek approval. The operator obtains it separately.
Use the normal I2 preparation and release recipe in seed.recipe, including
the I2 Quinn observation delta and i1 feature. The tool records that recipe,
actual Git/tree, interpreter, sources, binaries, tool versions and prepared
Quinn hashes. It does not build or independently establish build provenance.
The scratch binding uses the inventory hash as its build identity.

| Case | Earlier synthetic rows | Real actions, try 1 only |
| --- | --- | --- |
| lifecycle_A | 1–2 | A, A review, Q11 |
| lifecycle_B | 1–2 | Q11 operator chain with A, A review, checker, conditional B, then B review |
| udp_pressure | 1–4 | UDP suite 5, handoff review |
| pressure | 1–5 | Media 6, W5 review |
| udp_ample | 1–6 | UDP suite 7, handoff review |
| udp_step | 1–7 | UDP suite 8, handoff review |
| ample_full | 1–8 | Media 9, W5 review |
| ample_sub | 1–9 | Media 10, W5 review |
| step_full | 1–10 | Media 11, W5 review |
| step_sub | 1–11 | Media 12, W5 review |
| comparison | 1–13 and adoption | First sealed slot only, FULL Ample V1 block 1, inline W5 assessment |

## What gets seeded

The session verifies the external W1 packet by its original path and pinned
index, including every member digest and the selected media opportunities.
No copy, symlink or write to W1 is needed. The scratch review binds the path.
All scratch authorizations have issuer `rehearsal`, distinct marked review
documents and a 3,600 s monotonic window. The comparison Permission uses the
untouched first cursor head and an epoch 60 s beyond the production minimum
lead at issuance. Locked spend still requires the full production minimum.

* Offline rows use Ladder.review. Earlier media use the entered, usage,
  Replayed and synthetic_review fixtures from i2.tests.entry.support, the
  recorded launcher barrier for B and the real reducer and sealed reviews.
  The fixture substitution ends before any real binding. Synthetic usage
  allows the storage check on the comparison prefix.
* Earlier UDP rows use virtual-clock capture generated in this scratch root.
  The anonymous B barrier and the synthetic socket identifiers in those
  captures have no loopback traffic. The W6 offer groups, eligibility and
  minimum wake are from i2.link. The fixture envelope follows
  i2.tests.link.fixtures. Every stage passes real verification, reservation,
  settlement and handoff. Real media admission replays its matching
  prerequisite. A synthetic handoff establishes no host performance.
* The scratch adoption uses the same candidate bytes under freeze, with
  Ladder.adopt and a separate grant. No media is sent for seeded rows.
  Only the case actions use the unmodified i2_run.py and release executables.
  Every start and review has its own isolated process. The B case uses
  q11_operator.chain with that dispatch function and q11.check. A hold
  cannot be converted to a review or B start. UDP has W6 handoff only.
  There is no second step or retry even when the ladder would permit one.

## Boundaries and output

The base's parent must exist. Each invocation exclusively creates a private
`rehearsal-CASE-TAG` below the base, with a new `series` child. TAG defaults
to random hex. An explicit `--tag` is a single identifier of 1–64 ASCII
letters, digits, underscores or hyphens. No resume, caller-selected series
path, linked ancestor, nested series or `i2_series_*` component is accepted.
An in-memory allocation, marker, series identity and directory inode bind
subsequent grants to this session. Run on a trusted private local filesystem.

All bases share a nonblocking directory flock on the runs directory. Nine
IPv4 UDP loopback ports (47800–47805 and 47810–47812) are probed before
dispatch and after settlement, including failures. Set a STOP or VETO file
in the base to refuse new work. The controller also watches the base during
each action. A stop or interrupt during a child requests the harness's
sticky veto and waits for reap. The veto is cooperative and cannot undo an
earlier release. Keep the driver running until it reports the outcome.

Admission reserves each synthetic or real media row at M, each UDP row at U,
one common C and a further C for external diagnostics using series.CAPS and
Remaining.bound. There are no retry reservations. The driver checks for
400,000,000,000 B free beyond that bound before allocation, before the port
check and before each dispatch. Production still checks its full remaining
quota independently. Do not run competing writers.

Read `summary.md` and `summary.json` alongside the series child. Both are
created exclusively. The marked container leaves canonical harness files
unchanged. The summaries include dispatch output tails, ledger states,
guard and participant outcomes, deadline margins, all nonpassing W5 Check
rows and the Q11 packet if reached. Large stderr has a 64 KiB tail plus its
relative original path. The extreme diagnostic overflow case refers to the
complete raw Check journal and fails closed. A missing review or missing
duration stays null. `entered_nominal_us` and `actual_media_us` exclude the
synthetic prefix, while the ladder snapshot includes it. Resource fields
separate sampled aggregate RSS, per-process peaks and wait-accounted child
high water. Disk uses the harness's max(logical, allocated) convention.

Exit 0 indicates completed diagnostic actions. Exit 1 indicates a blocked,
pending or interrupted case or failed diagnostic collection. Exit 2 indicates
a CLI, allocation or reporting error. Preserve all partial files.

## Offline tests

Use a fresh TMPDIR under the designated scratch area. Run from the tool's
checkout. The tests use an inert Git fixture, synthetic journals, the fixed
W1 packet and the two read-only diagnostic copies. They never dispatch,
fork a participant, or bind an IP port.

```bash
cd "$C"
export TMPDIR=/home/yjlee/Skew_offsync/runs/i2_ready/tmp_rehearse_tool
export PYTHONPYCACHEPREFIX="$TMPDIR/cache-$$-$RANDOM"
"$P" -B -I -X pycache_prefix="$PYTHONPYCACHEPREFIX" -c 'import sys,unittest; sys.path.insert(0,"."); unittest.main(module=None)' -v i2.rehearse.test_offline
```
