# I1 hook register v3.3

Phase C recorded 130 Rust and 160 Python single edits. Step 7 preparation adds two native recorder edits, bringing that generation to 292. Each failed its named test in its recorded batch. Six families of decisions or proofs remain deferred. One edit keeps P06 as a historical compatibility test.

The original 292 edits and the first 108 LITE edits form the 400-site baseline. R1 adds 111 IDs. Of the resulting 511 sites, 223 were exercised offline for R1, including four earlier entries moved to the LITE suites. The remaining 288 retain historical results only. Source locations follow the current tree.

## v3.3 egress timing correction

The earliest valid endpoint receipt is `service_us + link.DELAY`. The proxy records `sent_us` after `send_to` returns, so the receiver can sample its clock first. A6 still checks sends, gaps and counters. Replay requires the exact retained sequence in each direction.

The register now has 756 sites. The `lite_tsfix/py` batch covers eight new mutations and four repeated checks. Both controls passed six tests. The remaining 744 results are historical. Select earlier batches at their original commits. Run the following from the prepared worktree with the pinned PYTHON, I1_LITE_RECORDED and a fresh absolute NEW_PRIVATE_DIRECTORY.

```bash
mapfile -t ids < <("$PYTHON" -I -B -c 'import json;print(*(x["id"] for x in json.load(open("i1/hooks.json"))["kept"] if x["control_batch"]=="lite_tsfix/py"),sep="\n")')
"$PYTHON" -I -B i1/hooks.py "$NEW_PRIVATE_DIRECTORY" "${ids[@]}"
```

## v3.3 qualification for the exploratory series

The A6 delay band was adopted after two failed suites. Only `i1_lite_explore_20261214` with its original direct run and both failed outcomes can spend the third suite. Keep `series.json` and those records unchanged. A fresh review covers the current build and register before each entry. The direct build comparison permits only the listed LITE wrapper, test and hook files and the commit to change. The third protocol binds the reviewed identity, amendment digest, host sample and current wrapper pins. A fourth suite is closed.

Under the unchanged 45 s guard, the four A6 stages each get a separate result. Only a latency delay exception triggers reconstruction of checks from the original files. All 60 observations and both directions are required. One or two delays in (11, 12] ms with all other checks passing give `pass with limitation`. Carry “added one-way delay held within 10 ± 2 ms” and the adoption disclosure into every shaped report. A failed or incomplete suite blocks both entries. No I2 criteria change.

The 748 registered sites include 82 new edits. The v3.3 batch covers those and 12 existing sites in `i1_wiring_20261215/lite_qband/py/`, with 25 assertions in each clean and restored control. The other 654 sites retain historical evidence. Use the original commit for historical batch selection. Set the pinned PYTHON, I1_LITE_RECORDED and a fresh absolute NEW_PRIVATE_DIRECTORY as below.

```bash
mapfile -t ids < <("$PYTHON" -I -B -c 'import json;print(*(x["id"] for x in json.load(open("i1/hooks.json"))["kept"] if x["control_batch"]=="lite_qband/py"),sep="\n")')
"$PYTHON" -I -B i1/hooks.py "$NEW_PRIVATE_DIRECTORY" "${ids[@]}"
```

## R3 supervisor deadlines

Only UDP qualification has a 45 s wall. Each supervised launch gets 10 s for pre-start checks, the schema lead of 20 s, the slot's full `reap_us` and 4 s for teardown. The last 500 ms belong to the subreaper. At the latest allowed launch start, the guard can first intervene for wall timeout 3.5 s after launcher reap. The walls are 59 s for direct and step, 49 s for pressure and 46 s for the closed functional slot.

Review `guard-<start>.setup` alongside the start and end records. The launcher must exclusively record an on-time start before reserving an attempt. A late return records `setup failure` and exits 1. If preparation stalls, the supervisor can claim that same file, reap the worker and block further work with an unclean end. A setup record grants no authorization or retry.

R3 adds 30 IDs and repeats four existing checks. Of 666 sites, 34 have fresh private overlay failures under `i1_wiring_20261215/lite_fix3/py/`, with seven tests in each clean and restored control. The other 632 retain historical results. The tests use fake monotonic time, stub inputs and inert processes. For the R3 batch, set PYTHON, I1_LITE_RECORDED and a fresh absolute NEW_PRIVATE_DIRECTORY as below.

```bash
mapfile -t ids < <("$PYTHON" -I -B -c 'import json;print(*(x["id"] for x in json.load(open("i1/hooks.json"))["kept"] if x["control_batch"]=="lite_fix3/py"),sep="\n")')
"$PYTHON" -I -B i1/hooks.py "$NEW_PRIVATE_DIRECTORY" "${ids[@]}"
```

## R2 evidence and entry conditions

R2 adds 125 IDs and exercises six existing IDs again. Of 636 registered sites, 131 have new private overlay checks. The other 505 retain historical results. Current source positions and historical failure locations serve different purposes. Under `i1_wiring_20261215/lite_fix2/`, `rust1` contains 15 transport and nine role edits and `py2` contains 107 Python edits. Every group has a clean and a restored control. The register and `hooks_check.py` in that evidence directory identify the assertion and failure text. Only those batches count for R2.

The tick test holds picture processing outside the shared lock. The stream test uses a real loopback reset and an injected Pending Application write. Only the reserved 0x10d reset with post-D sender and receiver evidence can explain a peer drain. The suite verifier uses synthetic endpoint and link journals. The lifetime tests use inert descendants and a loopback UDP bind. The 45 s limit includes a 500 ms cleanup reserve. A missing or unclean supervisor end record blocks further entries. Review the independent series history, including all supervisor records, before every entry. No test authorizes an entry.

For the original R2 batch at `b261ac4`, set PYTHON, I1_LITE_RECORDED and a fresh absolute NEW_PRIVATE_DIRECTORY as below, then run

```bash
mapfile -t ids < <("$PYTHON" -I -B -c 'import json;print(*(x["id"] for x in json.load(open("i1/hooks.json"))["kept"] if x["control_batch"].startswith("lite_fix2/")),sep="\n")')
"$PYTHON" -I -B i1/hooks.py "$NEW_PRIVATE_DIRECTORY" "${ids[@]}"
```

## R1 evidence and entry conditions

Under `i1_wiring_20261215/lite_fix/`, batch `rs5` supplies 20 transport failures, `rs7` supplies 62 role failures, and `py3` supplies 141 Python failures. Each group has clean and restored controls. Its log for each ID must show the specified test, assertion location and failure text from the JSON. Rust must also compile the changed crate. Earlier development batches do not add to the counts. Removing labels alone cannot satisfy the handler checks. The pressure setup uses 120 masks and closes before generation. In-memory forwarding, attestation and report consumption are exercised separately.

The independent reviewer must check the complete retained series and the provenance of both binaries before authorizing an entry. The launcher reads canonical JSON at `target/i1-lite-review.json` outside the series. Its fields are `root` (absolute canonical measured root), `action` (direct, qualify, pressure or step), `identity` (SHA-256 of `encode(lite.pin())`) and `register` (the result of `lite_entry.register(root, identity)`). The reviewer must verify the existing register against their retained history, including missing reservations, before approving a new digest. The launcher never issues approval. This check assumes a trusted local reviewer. Functional stays closed.

For a measured attempt, put fresh export directories under `ROOT/exports/RUN/` to keep all exports in the same locked budget. The historical functional replay accepts a fresh separate destination. A setup-only retry requires positive withholding and intact child journals. Both shaped slots require the four verified stage artifacts and the reviewed identity.

## Reproduction

Use the pinned A6 preparation followed by the reversible I1 delta. Q entries refer to generated source compiled by Cargo. Its tracked definition is in `i1/quinn_delta.py`. Build the driver, then invoke the harness under CPython 3.14 with a new output directory. Optional trailing hook IDs select a subset.

```bash
cargo build --offline --locked -p moq-transport --features i1 --example i1_driver
"$PYTHON" -I -B i1/hooks.py "$NEW_PRIVATE_DIRECTORY"
```

The harness uses a read-only worktree, private bind mounts and a temporary target. Each run checks the original match count, zero-based occurrence and line. It changes one site and restores the previous overlay before the next edit. A compiler failure, timeout, Python exception or unrelated test failure earns no credit. The affected Rust crate must recompile and fail the specified test. Python must fail the specified assertion.

[The machine register](i1/hooks.json) gives the full edit text, occurrence, source line, reason, assertion and failure location for each ID. The table abbreviates long edits. Each batch name locates both controls and the individual `<ID>.log` under `phase_C/` in the handoff evidence. An evidence omission proves sensitivity to missing evidence only. Action and readback edits have separate entries.

## Deferred decisions

| Family | Boundary | Reason |
|---|---|---|
| C1 | i1/launch_audit.py:11 | Automatic setup reconstruction and retry authorization. Manual review and negative vetoes remain mandatory. |
| C2 | i1/evidence.py:680 | Continuous IO and receiver absence proof. Observed presence and gaps are retained. Only fixtures use sealed negatives. |
| M6 | i1/checker.py:277 | Automatic progression including N06 and N23. P06 remains a compatibility test. Manual review carries diagnostics. |
| M8 | i1/records.py:29 | Exhaustive burst and throughput qualification. Loss, limits, reserved seal, D partition and final settlement remain required. |
| §6 dispositions | i1/checker.py:31 | The 51 automated cases remain fixture regressions. They have no live launch authority. |
| §6 pairing | i1/checker.py:250 | Checker-only pairing and comparison. Retain the opportunity ledger and per-attempt evidence. |

## Kept checks

T denotes moq-transport/src, N denotes moq-native-ietf/src and Q denotes target/quinn-proto-0.11.13/src/connection. Each batch passed its clean and restored controls. The assertion column names the test that failed.

| ID | Source | Single edit | Failing assertion | Batch |
|---|---|---|---|---|
| namespace_dispatch | T/session/publisher.rs:252 | `let _dispatch=ids.dispatch()?;` → `let _dispatch=();` | live_namespace_and_encode_failure | rustC0 |
| publish_dispatch | T/session/publisher.rs:362 | `let _dispatch=ids.dispatch()?;` → `let _dispatch=();` | live_dual_role_and_ranges | rustC1 |
| subscribe_dispatch | T/session/subscriber.rs:438 | `let dispatch=ids.dispatch()?;` → `let dispatch=();` | live_dual_role_and_ranges | rustC2 |
| encode_notification | T/session/mod.rs:934 | `l.encoded(&msg,encoded.is_ok());` → `let _=l;` | live_dual_role_and_ranges | rustC3 |
| successful_open | T/session/wiring/output.rs:225 | `self.opened(alias,u64::from(s.id()),id_gr…` → delete | live_dual_role_and_ranges | rustC0 |
| live_range | Q/streams/state.rs:179 | `stream.pending.i1_range(lo, hi)` → `(0,0)` | live_dual_role_and_ranges | rustC1 |
| raw_accept | T/session/wiring.rs:464 | `self.event(json!({"kind":"raw_accept","st…` → delete | live_dual_role_and_ranges | rustC2 |
| raw_prefix | T/session/wiring.rs:428 | `self.event(json!({"kind":"prefix_read","stream":id}));` → delete | lite_full_prefix | rs5 |
| direct_read | T/session/reader.rs:245 | `if self.trace.is_some() && self.buffer.is…` → `if false` | review_short_clean_report_stream | rustC0 |
| limit_evidence | T/session/request_id.rs:84 | `"peer_limit":send.peer_max` → `"peer":send.peer_max` | review_short_clean_report_stream | rustC1 |
| duplicate_before_allocation | T/session/subscriber.rs:440 | `if ids.link().is_some() && self.subscribe…` → `if false && self.subscriber_names` | live_dual_role_and_ranges | rustC2 |
| origin | T/session/wiring.rs:265 | `!Arc::ptr_eq(track,&r.track)` → `false` | actual_origin_and_held_validation | rustC3 |
| reader_join | T/session/subscriber.rs:909 | `if !r.validated &#124;&#124;` → `if false &&` | actual_origin_and_held_validation | rustC0 |
| suffix | T/session/wiring.rs:360 | `if count!=n &&` → `if false &&` | review_short_clean_report_stream | rustC1 |
| child_result | T/i1/fanout.rs:417 | `if failed{return Err("child failure");}` → delete | owner_failure_abort_and_join_budget | rustC2 |
| declared_size | T/session/wiring.rs:131 | `if self.catalogue.get().and_then(&#124;t&…` → `if false` | declared_size_before_allocation | rustC3 |
| gate_cursor | T/i1/gate.rs:439 | `self.crossing=Some((key,cursor));` → delete | review_d_crossing_and_drop | rustC0 |
| drop_release | T/session/wiring/output.rs:33 | `g.cancel(key,now)?;` → delete | review_d_crossing_and_drop | rustC1 |
| sample_clock | Q/stats.rs:226 | `SAMPLE_CLOCK.with(&#124;c&#124; c.get().m…` → `None` | live_dual_role_and_ranges | rustC2 |
| queue_accounting | T/session/wiring/meter.rs:108 | `p[0]+=writer;` → delete | live_dual_role_and_ranges | rustC3 |
| observer_correlation | T/session/wiring/output.rs:73 | `raw::ConnectionStats::i1_poll(poll,` → `raw::ConnectionStats::i1_poll(0,` | live_dual_role_and_ranges | rustC0 |
| failure_seal | T/i1/record.rs:183 | `if bytes.len()<=RESERVE` → `if false` | reserved_seal_on_consumer_failure | rustC1 |
| pack_snapshot | T/i1/record.rs:61 | `self.slots.back().map_or(0,&#124;s&#124;(WIDTH-s.len).min(raw.le…` → `0usize` | stalled_snapshot_and_sticky_queue_loss | rs5 |
| overflow_evidence | T/i1/record.rs:63 | `self.loss=Some(json!([self.n,at,role,"queue"]));` → delete | stalled_snapshot_and_sticky_queue_loss | rs5 |
| drain_commit | T/session/wiring.rs:363 | `self.drained(66)?;` → delete | live_dual_role_and_ranges | rustC2 |
| terminal_evidence | T/session/wiring.rs:443 | `guard.2=true;` → `guard.2=false;` | live_dual_role_and_ranges | rustC3 |
| fence_count | T/session/wiring.rs:256 | `let count=all.get(&alias).map_or(0,&#124;…` → `let count=0;` | live_dual_role_and_ranges | rustC0 |
| handoff | T/session/wiring/output.rs:253 | `"kind":"handoff"` → `"kind":"missing_handoff"` | live_dual_role_and_ranges | rustC1 |
| priority | T/session/wiring/output.rs:237 | `"kind":"priority"` → `"kind":"missing_priority"` | live_dual_role_and_ranges | rustC2 |
| stop | T/session/wiring/output.rs:173 | `"kind":"stopped"` → `"kind":"missing_stop"` | live_dual_role_and_ranges | rustC3 |
| locked_revocation | T/session/wiring/interlock.rs:21 | `lock.lock()?;` → delete | locked_revocation | rustC0 |
| generator | T/session/wiring/meter.rs:132 | `"kind":"generator"` → `"kind":"no_generator"` | live_dual_role_and_ranges | rustC1 |
| gate_input | T/i1/fanout.rs:95 | `if valid{"gate_input"}` → `if valid{"omitted"}` | namespace_leases_partial_latches_and_sparse_resume | rustC2 |
| disconnect | T/i1/fanout.rs:141 | `"kind":"disconnect"` → `"kind":"omitted"` | namespace_leases_partial_latches_and_sparse_resume | rustC3 |
| receiver_inventory | T/session/wiring.rs:291 | `"kind":"receiver_inventory"` → `"kind":"omitted"` | namespace_leases_partial_latches_and_sparse_resume | rustC0 |
| attested | T/i1/fanout.rs:327 | `link.attested();` → delete | namespace_leases_partial_latches_and_sparse_resume | rustC1 |
| suffix_ledger | T/session/wiring.rs:350 | `"kind":"report_suffix"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC2 |
| peer_stop | N/i1_socket.rs:161 | `let stopped=s.peer_cut.contains(&t.destin…` → `let stopped=false;` | peer_cut_and_unread | rustC3 |
| send_error | N/i1_socket.rs:168 | `result } fn poll_recv` → `Ok(()) } fn poll_recv` | peer_cut_and_unread | rustC0 |
| unread | N/i1_socket.rs:123 | `s.receive(&meta,true)` → `s.receive(&meta,false)` | peer_cut_and_unread | rustC1 |
| fin_serialization | T/session/wiring/output.rs:153 | `let _meter=self.link.meter.lock().unwrap();` → delete | live_dual_role_and_ranges | rustC2 |
| gate_poll | T/session/wiring/output.rs:115 | `"kind":"gate_poll"` → `"kind":"omitted"` | visual_gate_to_native_output | rustC3 |
| writer_summary | T/session/wiring/output.rs:58 | `"kind":"poll_totals"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC0 |
| writer_interval | T/session/wiring/meter.rs:231 | `"kind":"writer_interval"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC1 |
| control_offer | T/session/writer.rs:50 | `"kind":"control_offer"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC2 |
| control_progress | T/session/writer.rs:59 | `"kind":"control_progress"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC3 |
| ingress_reservation | T/session/wiring.rs:135 | `"kind":"declared"` → `"kind":"omitted"` | visual_gate_to_native_output | rustC0 |
| lease_return | T/i1/fanout.rs:386 | `namespace_link.revoke("namespace closed");` → delete | namespace_leases_partial_latches_and_sparse_resume | rustC1 |
| clone | T/i1/fanout.rs:233 | `"kind":"clone_state"` → `"kind":"omitted"` | visual_gate_to_native_output | rustC2 |
| charge | T/i1/fanout.rs:236 | `"kind":"charge"` → `"kind":"omitted"` | visual_gate_to_native_output | rustC3 |
| gate_attach | T/i1/fanout.rs:130 | `link.attach_gate(c.owner.clone()).map_err…` → delete | visual_gate_to_native_output | rustC0 |
| attestation | T/i1/fanout.rs:323 | `"kind":"attestation"` → `"kind":"omitted"` | visual_gate_to_native_output | rustC1 |
| media_bound | T/session/wiring/meter.rs:63 | `if self.media_bytes+n>96*1024*1024` → `if false` | aggregate_logical_budget | rustC2 |
| opt_in | T/session/request_id.rs:109 | `if !self.observing(){return Ok(None);}` → delete | competing_producers_and_budget | rustC3 |
| accept_failure | T/session/wiring.rs:459 | `self.revoke("accept failed");` → delete | live_dual_role_and_ranges | rustC0 |
| io_abort | T/session/wiring.rs:483 | `if !self.2{self.0.event` → `if false{self.0.event` | live_dual_role_and_ranges | rustC1 |
| wake_registration | T/session/wiring/output.rs:112 | `gate.wait_writer(key,&w);` → delete | disconnect_wakes_pending_writer | rustC2 |
| wake_release | T/i1/gate.rs:269 | `w.wake();` → delete | disconnect_wakes_pending_writer | rustC3 |
| pressure_commit | T/session/wiring.rs:339 | `}else if n==120{` → `}else if false{` | pressure_commit_without_selector | rustC0 |
| fin | T/session/wiring/output.rs:157 | `"kind":"fin"` → `"kind":"missing_fin"` | live_dual_role_and_ranges | rustC1 |
| raw_magic | T/session/wiring.rs:426 | `if bytes.as_ref()!=[b]` → `if false` | round_two_prefix_and_cancel | rustC2 |
| incoming_route | T/session/mod.rs:971 | `l.check(&msg,true).inspect_err(&#124;_&#1…` → delete | incoming_route_and_completion | rustC3 |
| egress_route | T/session/request_id.rs:128 | `l.check(&msg,false).inspect_err(&#124;_&#…` → delete | endpoint_guards | rustC0 |
| fence_guard | T/session/wiring.rs:247 | `self.finished.lock().unwrap().contains(&a…` → `false` | endpoint_guards | rustC1 |
| peer_identity | T/session/wiring.rs:182 | `native.remote_address()!=self.peer` → `false` | round_two_peer | rustC2 |
| namespace_setup | T/session/mod.rs:846 | `wiring::setup("encoded","server",our_max_…` → `let _=our_max_request_id;` | live_namespace_and_encode_failure | rustC3 |
| terminal_reset | T/session/wiring/output.rs:44 | `s.reset(raw::VarInt::from_u32(code)).is_ok()` → `true` | interrupted_native_stream | lite_fix2/rust1 |
| control_priority_client | T/session/mod.rs:655 | `control_send.set_priority(CONTROL_STREAM_…` → `let _=&control_send;` | live_namespace_and_encode_failure | rustC1 |
| data_priority_set | T/session/wiring/output.rs:235 | `stream.set_priority(installed).map_err(&#…` → delete | live_dual_role_and_ranges | rustC2 |
| handoff_readback | T/session/wiring/output.rs:144 | `out.stream.as_ref().unwrap().priority().m…` → `installed` | interrupted_native_stream | rustC3 |
| io_error | T/session/wiring.rs:488 | `if let Err(e)=res{error.get_or_insert(e);}` → `let _=res;` | endpoint_guards | rustC0 |
| queue_cancel | T/session/wiring/output.rs:45 | `meter.abandon(key,Some(s.id().into()),res…` → delete | interrupted_native_stream | rustC1 |
| completion_guard | T/session/subscriber.rs:912 | `if link.completion.lock().unwrap().keys()…` → `if false` | incoming_route_and_completion | rustC2 |
| control_priority_server | T/session/mod.rs:776 | `control_send.set_priority(CONTROL_STREAM_…` → `let _=&control_send;` | live_namespace_and_encode_failure | rustC3 |
| wt_path | T/session/wiring.rs:170 | `path=="/"` → `true` | endpoint_guards | rustC0 |
| wt_query | T/session/wiring.rs:170 | `query.is_none()` → `true` | endpoint_guards | rustC1 |
| wt_protocol | T/session/wiring.rs:170 | `protocol==Some("moqt-16")` → `true` | endpoint_guards | rustC2 |
| controller | T/session/wiring.rs:170 | `cc==if self.relay {"cubic"} else {"bbr"}` → `true` | endpoint_guards | rustC3 |
| raw_cap | T/session/wiring.rs:397 | `count<16384` → `true` | endpoint_guards | rustC0 |
| raw_duplicate | T/session/wiring.rs:397 | `self.active.lock().unwrap().insert(id)` → `true` | endpoint_guards | rustC1 |
| connection_event | T/session/wiring.rs:178 | `"kind":"connection"` → `"kind":"omitted"` | live_namespace_and_encode_failure | rustC2 |
| limits_event | T/session/request_id.rs:84 | `"kind":"limits"` → `"kind":"omitted"` | live_namespace_and_encode_failure | rustC3 |
| control_priority_event | T/session/wiring.rs:114 | `"kind":"control_priority"` → `"kind":"omitted"` | live_namespace_and_encode_failure | rustC0 |
| lookup_event | T/session/wiring.rs:268 | `"kind":"lookup"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC1 |
| report_event | T/session/wiring.rs:344 | `"kind":"report"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC2 |
| io_stopped_event | T/session/wiring.rs:552 | `"kind":"io_stopped"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC3 |
| poll_event | T/session/wiring/output.rs:97 | `"kind":"poll"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC0 |
| cancel_handle | T/session/subscribe.rs:294 | `r.life.cancelled=true;` → delete | handle_drop_fence_and_done_audit | rustC1 |
| producer_close | T/session/subscriber.rs:891 | `r.life.close(fence)?;` → delete | handle_drop_fence_and_done_audit | rustC2 |
| done_count | T/session/wiring.rs:62 | `if count<self.ids.len() as u64` → `if false` | invalid_report_route_wire_delta_and_alias | rustC3 |
| cancel_clone | T/i1/fanout.rs:140 | `g.disconnect(at)?;` → delete | round_two_prefix_and_cancel | rustC0 |
| cancel_unclaimed | T/i1/fanout.rs:144 | `l.cancel_queued(None);` → delete | round_two_prefix_and_cancel | rustC1 |
| abandon_event | T/session/wiring/meter.rs:167 | `"kind":"abandon"` → `"kind":"omitted"` | round_two_prefix_and_cancel | rustC2 |
| dispatch_clone | T/i1/fanout.rs:152 | `clone.tracks.visual(key,bytes)?;` → delete | visual_gate_to_native_output | rustC3 |
| lease_acquire | T/i1/fanout.rs:394 | `self.leases.push(h);` → `drop(h);` | namespace_leases_partial_latches_and_sparse_resume | rustC0 |
| reset_retire | T/session/wiring/meter.rs:85 | `j.reset=true;` → delete | offer_partial_handoff_queued_ack_fin_and_reset | rustC1 |
| pending_reset | Q/streams/state.rs:178 | `if stream.is_reset() {return (0,0);}` → delete | grants_release_and_reset | rustC2 |
| closed_range | Q/streams/state.rs:177 | `self.send.get(&StreamId::from(id)) else {…` → `self.send.get(&StreamId::from(id)) else {…` | grants_release_and_reset | rustC3 |
| grant | Q/streams/state.rs:759 | `self.i1.record(3, dir as u64, self.next[d…` → delete | grants_release_and_reset | rustC0 |
| stream_release | Q/streams/state.rs:990 | `self.i1.record(4, id.into(), self.next[id…` → delete | grants_release_and_reset | rustC1 |
| mask_conn | Q/stats.rs:281 | `conn as u64 &#124;` → `0 &#124;` | zero_limits_independent_and_joint | rustC2 |
| mask_stream | Q/stats.rs:281 | `(stream as u64)<<1` → `0` | zero_limits_independent_and_joint | rustC3 |
| mask_local | Q/stats.rs:281 | `(local as u64)<<2` → `0` | zero_limits_independent_and_joint | rustC0 |
| mask_dead | Q/stats.rs:280 | `if !live {return 0;}` → delete | zero_limits_independent_and_joint | rustC1 |
| mask_congestion | Q/stats.rs:213 | `(mask >> i) & 1` → `if i==3 {0}else{(mask >> i) & 1}` | real_send_buffer_and_branch_counters | rustC2 |
| mask_pacing | Q/stats.rs:213 | `(mask >> i) & 1` → `if i==4 {0}else{(mask >> i) & 1}` | real_send_buffer_and_branch_counters | rustC3 |
| truncation | N/i1_socket.rs:179 | `s.truncated+=1;` → delete | socket_boundaries | rustC0 |
| drops | N/i1_socket.rs:51 | `self.drops=drops;` → delete | socket_boundaries | rustC1 |
| drop_wrap | N/i1_socket.rs:50 | `&#124;&#124; drops<self.drops` → delete | socket_boundaries | rustC2 |
| owner_join | T/i1/fanout.rs:415 | `"kind":"owner_join"` → `"kind":"missing"` | namespace_leases_partial_latches_and_sparse_resume | rustC3 |
| fin_action | T/session/wiring/output.rs:149 | `let finished=stream.finish().is_ok();` → `let finished=true;` | interrupted_native_stream | rustC0 |
| lag_guard | T/i1.rs:132 | `i.saturating_sub(2)` → `i.saturating_sub(1)` | lag_is_offline_only | rustC1 |
| commit_cutoff | T/i1.rs:133 | `c.commit_us <= cutoff` → `c.commit_us < cutoff` | lag_is_offline_only | rustC2 |
| candidate | T/i1.rs:134 | `eligible.last()` → `eligible.first()` | lag_is_offline_only | rustC3 |
| observer_join | T/session/wiring/output.rs:189 | `"kind":"observer_join"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC0 |
| observer_drain | T/session/wiring.rs:550 | `if let Err(e)=l.join_observers().await{er…` → delete | live_dual_role_and_ranges | rustC1 |
| positive_range | T/session/wiring/meter.rs:223 | `"kind":"pending_range"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC2 |
| owner_abort | T/i1/fanout.rs:418 | `&#124;&#124;cancelled&#124;&#124;` → `&#124;&#124;` | cancelled_owner_cannot_clear | rustC3 |
| read_control | T/session/wiring.rs:113 | `let installed=raw::ConnectionStats::i1_ta…` → `let installed=None;` | live_namespace_and_encode_failure | rustC0 |
| check_grants | T/session/wiring/meter.rs:237 | `grants[..4]!=[16384;4]` → `false` | installed_grant_in_each_direction | rustC1 |
| check_overflow | T/session/wiring/meter.rs:237 | `&#124;&#124; lost>0` → delete | installed_grant_in_each_direction | rustC2 |
| report_sample | T/session/wiring/meter.rs:123 | `"kind":"report_sample"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC3 |
| live_writer | T/session/wiring/output.rs:99 | `"live":live` → `"live":false` | live_dual_role_and_ranges | rustC0 |
| flow_denial | Q/streams/mod.rs:269 | `self.state.i1.deny(cause, self.id.into());` → delete | grants_release_and_reset | rustC1 |
| flow_connection | Q/streams/mod.rs:266 | `self.state.max_data <= self.state.data_sent` → `false` | grants_release_and_reset | rustC2 |
| flow_stream | Q/streams/mod.rs:267 | `stream.max_data <= stream.pending.offset()` → `false` | grants_release_and_reset | rustC3 |
| flow_local | Q/streams/mod.rs:268 | `self.state.send_window <= self.state.unac…` → `false` | grants_release_and_reset | rustC0 |
| priority_actual | Q/streams/mod.rs:369 | `i1_installed(stream.priority)` → `i1_installed(0)` | live_namespace_and_encode_failure | rustC1 |
| priority_install | Q/streams/mod.rs:368 | `stream.priority = priority;` → delete | live_namespace_and_encode_failure | rustC2 |
| payload_meter | T/session/wiring/meter.rs:80 | `job.accepted+=n;` → delete | live_dual_role_and_ranges | rustC3 |
| typed_raw | T/session/wiring.rs:379 | `=>"integrity"` → `=>"unresolved"` | round_two_prefix_and_cancel | rustC0 |
| next_stream | Q/streams/mod.rs:50 | `self.state.i1.record(tag, dir as u64, nex…` → delete | grants_release_and_reset | rustC1 |
| read_credit | i1/checker.py:124 | `data["read"] <= drain and first` → `at <= drain and first` | i1.test_fix.Review.test_P01 | pythonC0 |
| raw_bijection | i1/evidence.py:575 | `elif sender!=sid:` → `elif False:` | i1.test_fix.Review.test_P02 | pythonC1 |
| sender_join | i1/evidence.py:573 | `if sender is None:` → `if False:` | i1.test_fix.Review.test_P02 | pythonC0 |
| accepted_prefix | i1/evidence.py:606 | `m.get("accepted",0)<n.objects[key]["app_B"]` → `False` | i1.test_fix.Review.test_P02 | pythonC1 |
| fin_result | i1/evidence.py:473 | `x["ok"] is True,"failed FIN"` → `True,"failed FIN"` | i1.test_fix.Review.test_P02 | pythonC0 |
| encode_failure | i1/evidence.py:294 | `require(x["encodable"] is True and stage in` → `require(True or stage in` | i1.test_fix.Review.test_P02 | pythonC1 |
| peer_limit | i1/evidence.py:287 | `x.get("peer_limit")==100` → `True` | i1.test_fix.Review.test_P02 | pythonC0 |
| opener_fence | i1/evidence.py:347 | `require(k not in self.fences and x["count"]` → `require(True or x["count"]` | i1.test_fix.Review.test_P02 | pythonC1 |
| class_priority | i1/evidence.py:385 | `x["wire"]==int(1<alias<66)` → `True` | i1.test_fix.Review.test_P02 | pythonC0 |
| io_balance | i1/evidence.py:330 | `not any(t==tag for t,_ in n.live_tasks)` → `True` | i1.test_fix.Review.test_P02 | pythonC1 |
| lease_balance | i1/evidence.py:553 | `for role in sorted({role for role,_ in self.tasks&#124;self…` → `for role in ():` | i1.test_lite_fix.Replay.test_socket | py3 |
| retire_before_lookup | i1/evidence.py:382 | `and not self.stages.get((tag,key[1]))` → delete | i1.test_fix.Review.test_P02 | pythonC1 |
| open_stage | i1/native.py:419 | `(tag,poll) in self.evidence.open_polls and` → delete | i1.test_fix.Review.test_P02 | pythonC0 |
| report_order | i1/native.py:355 | `require(record["sample_us"]` → `require(True or record["sample_us"]` | i1.test_fix.Review.test_P02 | pythonC1 |
| generation | i1/evidence.py:764 | `if must and key not in self.generated:` → `if False:` | i1.test_fix.Review.test_P03 | pythonC0 |
| sampling | i1/evidence.py:769 | `if not set(range(n.ctx.t0_us,n.end,10000))` → `if False and not set(range(n.ctx.t0_us,n.…` | i1.test_fix.Review.test_P03 | pythonC1 |
| socket_inventory | i1/evidence.py:686 | `if tag not in self.socket:` → `if False:` | i1.test_fix.Review.test_P03 | pythonC0 |
| launcher_chain | i1/launch_audit.py:107 | `launcher_chain=seal.get("chain")` → `launcher_chain=summary.get("launcher_chai…` | i1.test_fix.Review.test_P04b | pythonC1 |
| safety | i1/launch_audit.py:36 | `for field in ("rss_B", "output_B"):` → `for field in ("output_B",):` | i1.test_fix.Review.test_P04c | pythonC0 |
| sync_order | i1/launch.py:432 | `commits[0][4].get("synced",doc["at"])` → `doc["at"]` | i1.test_fix.Review.test_P05 | pythonC1 |
| prerequisites | i1/checker.py:287 | `REQUIRED[slot] <= bits.keys()` → `True` | i1.test_fix.Review.test_P06 | pythonC0 |
| suffix_size | i1/reductions.py:298 | `and offset+offered <= size(j)` → delete | i1.test_fix.Review.test_P07 | pythonC1 |
| writer_coverage | i1/reductions.py:369 | `row["claim"] &= row["continuous"]` → `pass` | i1.test_fix.Review.test_P07 | pythonC0 |
| delayed_origin | i1/reductions.py:58 | `candidates and candidates.pop(0) <= stamp` → `True` | i1.test_fix.Review.test_P08 | pythonC1 |
| pending_cross | i1/accounting.py:139 | `self.crossing.append((seq, start, end, of…` → `pass` | i1.test_fix.Review.test_P09 | pythonC0 |
| serial_poll | i1/reductions.py:121 | `poll is None or kind in ("timer","interru…` → `True` | i1.test_fix.Review.test_P10 | pythonC1 |
| reverse_id | i1/reductions.py:149 | `("up",packet) not in arrivals` → `True` | i1.test_fix.Review.test_reverse_identity_and_timer_independently | pythonC0 |
| reverse_head | i1/reductions.py:193 | `+([reverse[0][1]] if reverse else [])` → delete | i1.test_fix.Review.test_reverse_identity_and_timer_independently | pythonC1 |
| sealed_residual | i1/reductions.py:515 | `complete and str(exc)=="unresolved"` → `False` | i1.test_fix.Review.test_P12 | pythonC0 |
| settled_through | i1/records.py:272 | `integer(s["through"]) >= settled` → `True` | i1.test_fix.Review.test_P13 | pythonC1 |
| released_wait | i1/accounting.py:37 | `and key not in charged and expected` → `and expected` | i1.test_fix.Review.test_P14 | pythonC0 |
| latch | i1/native_gate.py:99 | `n.faults.append(("relay",ident,"join latc…` → `pass` | i1.test_fix.Review.test_P15_P16 | pythonC1 |
| commit_sequence | i1/native_gate.py:14 | `if seq in timeline[v]:` → `if False:` | i1.test_fix.Review.test_P15_P16 | pythonC0 |
| job_releases | i1/native_gate.py:158 | `state.get("job_releases")==int(first is n…` → `True` | i1.test_fix.Review.test_P15_P16 | pythonC1 |
| suppression | i1/native_gate.py:115 | `n.faults.append(("relay",key,"suppression…` → `pass` | i1.test_fix.Review.test_P15_P16 | pythonC0 |
| shard_salvage | i1/records.py:263 | `broken = True` → `raise` | i1.test_fix.Review.test_broken_middle_shard_retains_later_fault | pythonC1 |
| auxiliary | i1/records.py:48 | `integer(extra[k])>=v` → `integer(extra[k])>=0` | i1.test_fix.Review.test_enforced_mix_and_reserve | pythonC0 |
| pre_entry_proxy | i1/checker.py:402 | `if row[2]=="socket" and` → `if False and` | i1.test_c.ReviewC.test_N01 | pythonC1 |
| forced_exit | i1/launch_audit.py:61 | `data["status"]<0 or data.get("forced")` → `False` | i1.test_c.ReviewC.test_N01 | pythonC0 |
| setup_cause | i1/launch_audit.py:124 | `if end["cause"] != failure:` → `if False:` | i1.test_c.ReviewC.test_N01 | pythonC1 |
| uni_boundary | i1/evidence.py:742 | `or self.io_cut.get(tag,0)<self.n.end` → delete | i1.test_c.ReviewC.test_N02 | pythonC0 |
| orphan_rx | i1/evidence.py:742 | `tag in self.bad_rx or` → delete | i1.test_c.ReviewC.test_N02 | pythonC1 |
| live_label | i1/native.py:505 | `out[label] = "not_observed_by_cutoff"` → `out[label] = "absent"` | i1.test_c.ReviewC.test_N02 | pythonC0 |
| sender_time | i1/evidence.py:602 | `if m["read"]<start:` → `if False:` | i1.test_c.ReviewC.test_N03 | pythonC1 |
| priority_order | i1/evidence.py:386 | `raw not in self.end and raw not in self.l…` → `True` | i1.test_c.ReviewC.test_N03 | pythonC0 |
| poll_wait | i1/evidence.py:393 | `x.get("wait")==wait` → `True` | i1.test_c.ReviewC.test_N03 | pythonC1 |
| malformed_selection | i1/native_gate.py:82 | `malformed=True` → `continue` | i1.test_c.ReviewC.test_N04 | pythonC0 |
| dead_writer | i1/reductions.py:304 | `if live and a <= start < b:` → `if a <= start < b:` | i1.test_c.ReviewC.test_N05 | pythonC1 |
| pre_arm | i1/reductions.py:59 | `"delayed" if earlier` → `"ignored" if earlier` | i1.test_c.ReviewC.test_N07 | pythonC0 |
| edge_return | i1/reductions.py:119 | `at >= last_event and` → delete | i1.test_c.ReviewC.test_N08 | pythonC1 |
| reverse_size | i1/reductions.py:148 | `integer(length,1,4096)` → `integer(length,1)` | i1.test_c.ReviewC.test_N09 | pythonC0 |
| reverse_late | i1/reductions.py:153 | `<= reverse[0][1]+20000` → delete | i1.test_c.ReviewC.test_N10 | pythonC1 |
| empty_fifo | i1/reductions.py:515 | `complete and str(exc) in {"empty send","e…` → `False` | i1.test_c.ReviewC.test_N11 | pythonC0 |
| terminal_cut | i1/records.py:258 | `"rx_terminal","rx_end",` → delete | i1.test_c.ReviewC.test_N12 | pythonC1 |
| commit_independence | i1/native.py:356 | `obj==len(self.report_reads[c-1])` → `obj==len(self.history[c-1])` | i1.test_c.ReviewC.test_N13 | pythonC2 |
| infra_open | i1/native.py:424 | `if nxt>=limit:` → `if False:` | i1.test_c.ReviewC.test_N13 | pythonC2 |
| peer_tuple | i1/native.py:197 | `x["remote"]==f"127.0.0.1:{expected_port}"` → `True` | i1.test_c.ReviewC.test_N13 | pythonC2 |
| wait_duration | i1/evidence.py:439 | `duration<=integer(data["wait_us"])<=durat…` → `True` | i1.test_c.ReviewC.test_N13 | pythonC2 |
| control_span | i1/evidence.py:653 | `n.gaps.append((tag,"control receive spans…` → `pass` | i1.test_c.ReviewC.test_N13 | pythonC2 |
| stop_status | i1/evidence.py:485 | `require(status in ("ack","pending_D","uno…` → `require(True or status in ("ack","pending…` | i1.test_c.ReviewC.test_N13 | pythonC2 |
| enqueue_order | i1/evidence.py:297 | `require(msg[1] in self.alloc[tag]` → `require(True` | i1.test_c.ReviewC.test_N13 | pythonC2 |
| control_order | i1/evidence.py:301 | `pos<len(prior) and prior[pos]==msg` → `True` | i1.test_c.ReviewC.test_N13 | pythonC2 |
| pending_plausibility | i1/settlement.py:149 | `x["pending"]==rows` → `True` | i1.test_c.ReviewC.test_N18 | pythonC0 |
| unverified_load | i1/reductions.py:376 | `else "offered load, saturation or exposur…` → `else "verified"` | i1.test_c.ReviewC.test_N18 | pythonC1 |
| error_class | i1/evidence.py:186 | `n.faults.append((role,seq,"integrity erro…` → `pass` | i1.test_c.ReviewC.test_N19 | pythonC0 |
| child_abort | i1/evidence.py:182 | `n.gaps.append((role,"aborted child"))` → `pass` | i1.test_c.ReviewC.test_N19 | pythonC1 |
| idle_slip | i1/reductions.py:505 | `idle=series[3]` → `idle=series[2]` | i1.test_c.ReviewC.test_N20 | pythonC0 |
| down_oversize | i1/reductions.py:515 | `"integer outside 1..4096","operation duri…` → `"operation during poll"` | i1.test_c.ReviewC.test_N20 | pythonC1 |
| cancel_tie | i1/native_gate.py:191 | `require(s<cancel_seq,` → `require(True,` | i1.test_c.ReviewC.test_N22 | pythonC0 |
| D_reason | i1/native_gate.py:230 | `require(cut.get("result")==result` → `require(True` | i1.test_c.ReviewC.test_N22 | pythonC1 |
| release_hold | i1/manual.py:46 | `and gate["released"] is True` → delete | i1.test_scope.Manual.test_gate | pythonC0 |
| preflight_refs | i1/manual.py:46 | `references(gate,PREFLIGHT)` → `True` | i1.test_scope.Manual.test_gate | pythonC1 |
| manual_veto | i1/manual.py:67 | `and item["veto"] is False` → delete | i1.test_scope.Manual.test_gate | pythonC0 |
| safety_veto | i1/manual.py:67 | `and item["safety_stop"] is False` → delete | i1.test_scope.Manual.test_gate | pythonC1 |
| fault_veto | i1/manual.py:67 | `not item["faults"]` → `True` | i1.test_scope.Manual.test_gate | pythonC0 |
| gap_veto | i1/manual.py:68 | `and not item["gaps"]` → delete | i1.test_scope.Manual.test_gate | pythonC1 |
| entry_unknown | i1/manual.py:68 | `item["entry"]!="unknown"` → `True` | i1.test_scope.Manual.test_gate | pythonC0 |
| lifecycle_once | i1/manual.py:76 | `limit==3 and tries[slot]<limit` → `True` | i1.test_scope.Manual.test_gate | pythonC1 |
| slot_refs | i1/manual.py:84 | `references(item["checks"],CHECKS[slot])` → `True` | i1.test_scope.Manual.test_gate | pythonC0 |
| slot_pin | i1/manual.py:131 | `inputs==gate["inputs"][slot]` → `True` | i1.test_scope.Manual.test_gate | pythonC1 |
| retry_proof | i1/manual.py:77 | `and item["retry_proof"] is True` → delete | i1.test_scope.Manual.test_retries | pythonC0 |
| fresh_run | i1/manual.py:59 | `and run not in used` → delete | i1.test_scope.Manual.test_retries | pythonC1 |
| input_lock | i1/manual.py:61 | `item["inputs"]==pins.setdefault(slot,item…` → `True` | i1.test_scope.Manual.test_retries | pythonC0 |
| max_attempts | i1/manual.py:76 | `tries[slot]<limit` → `True` | i1.test_scope.Manual.test_retries | pythonC1 |
| attempt_order | i1/manual.py:57 | `item["attempt"]==tries[slot]<=limit` → `True` | i1.test_scope.Manual.test_retries | pythonC0 |
| qual_limit | i1/manual.py:72 | `tries[slot]==1 and` → delete | i1.test_scope.Manual.test_qualification | pythonC1 |
| qual_budget | i1/manual.py:70 | `item["elapsed_us"]<=45000000` → `True` | i1.test_scope.Manual.test_qualification | pythonC0 |
| carry_diagnostics | i1/manual.py:66 | `pending.extend(item["diagnostics"])` → `pass` | i1.test_scope.Manual.test_qualification | pythonC1 |
| review_entry | i1/manual.py:121 | `actual["entry_label"]==review["entry"]` → `True` | i1.test_scope.Manual.test_inventory_chain | pythonC0 |
| prior_integrity | i1/manual.py:125 | `not any(r[2] in ("fault","gap") for r in …` → `True` | i1.test_scope.Manual.test_inventory_chain | pythonC1 |
| rule_hash | i1/manual.py:139 | `record["hash"]==digest(rule_bytes)` → `True` | i1.test_scope.Manual.test_firewall | pythonC0 |
| access | i1/manual.py:143 | `access and all` → `all` | i1.test_scope.Manual.test_firewall | pythonC1 |
| timing_firewall | i1/manual.py:142 | `record["timing_for_design"] is False` → `True` | i1.test_scope.Manual.test_firewall | pythonC0 |
| prelaunch_reserve | i1/launch.py:309 | `reserve(root,archive,number,series,slot,a…` → `pass` | i1.test_scope.Manual.test_release_boundary | pythonC1 |
| ready_limit | i1/launch.py:96 | `<= stamp <= self.ctx.t0_us-2000000` → `<= stamp` | i1.test_scope.Manual.test_release_boundary | pythonC0 |
| absolute_watchdog | i1/launch.py:208 | `remaining/1000000` → `remaining/100000` | i1.test_scope.Manual.test_release_boundary | pythonC1 |
| atomic_release | i1/launch.py:139 | `os.link(stage, self.release)` → `pass` | i1.test_build.Launcher.test_commit_first_then_loss_and_due_gate | pythonC0 |
| due_time | i1/launch.py:171 | `self.clock() >= integer(when, self.ctx.t0…` → `True` | i1.test_build.Launcher.test_commit_first_then_loss_and_due_gate | pythonC1 |
| observed_only | i1/launch.py:171 | `role in self.observed and` → delete | i1.test_build.Launcher.test_commit_first_then_loss_and_due_gate | pythonC0 |
| observe_limit | i1/launch.py:159 | `stamp <= self.ctx.t0_us-250000` → `stamp <= self.ctx.t0_us` | i1.test_build.Launcher.test_commit_first_then_loss_and_due_gate | pythonC1 |
| revocation | i1/launch.py:130 | `not (self.path/(role+".revoked")).exists(…` → `alive(role)` | i1.test_build.Launcher.test_revoke_first_and_stale_generation | pythonC0 |
| release_window | i1/launch.py:132 | `self.ctx.t0_us-1500000 <= t <= self.ctx.t…` → `True` | i1.test_build.Launcher.test_boundaries_and_no_second_release | pythonC1 |
| hard_reap | i1/launch.py:274 | `at <= self.ctx.t0_us+self.limits["reap_us"]` → `True` | i1.test_scope.Manual.test_release_boundary | pythonC0 |
| inclusive_D | i1/settlement.py:85 | `x["end"]<=n.end` → `x["end"]<n.end` | i1.test_scope.Accounting.test_crossing | pythonC1 |
| D_crossing | i1/settlement.py:73 | `x.get("start",x["end"])<=n.end` → `x.get("start",x["end"])<n.end` | i1.test_scope.Accounting.test_crossing | pythonC0 |
| abandoned | i1/settlement.py:60 | `self.abandoned[key]=(at,suffix)` → `self.abandoned[key]=(at,0)` | i1.test_scope.Accounting.test_crossing | pythonC1 |
| W_suffix | i1/settlement.py:127 | `rows[idx][0]+=size-self.accepted[k]` → `rows[idx][0]+=size` | i1.test_scope.Accounting.test_crossing | pythonC0 |
| Q_unsent | i1/settlement.py:143 | `row[1]+=u` → `pass` | i1.test_scope.Accounting.test_crossing | pythonC1 |
| Q_retry | i1/settlement.py:144 | `row[2]+=r` → `pass` | i1.test_scope.Accounting.test_crossing | pythonC0 |
| member_count | i1/settlement.py:146 | `rows[self.offers[k][2]][4]+=1` → `pass` | i1.test_scope.Accounting.test_crossing | pythonC1 |
| D_actual | i1/settlement.py:156 | `if actual==self.native.end` → `if x["scheduled"]==self.native.end` | i1.test_scope.Accounting.test_late_inventory | pythonC0 |
| settle_final | i1/settlement.py:202 | `n.faults.append((tag,None,"unsettled appl…` → `pass` | i1.test_scope.Accounting.test_late_inventory | pythonC1 |
| Q_retired | i1/settlement.py:186 | `self.retired.get(stream,n.end+1)<=n.end` → `True` | i1.test_scope.Accounting.test_retirement_boundary | pythonC0 |
| delay_commit | i1/timing.py:136 | `availability_delay_us=difference(commit,s…` → `availability_delay_us=difference(read,sent)` | i1.test_scope.Timing.test_delayed_fifo_partial | pythonC1 |
| delay_read | i1/timing.py:137 | `read_delay_us=difference(read,sent)` → `read_delay_us=difference(commit,sent)` | i1.test_scope.Timing.test_delayed_fifo_partial | pythonC0 |
| queue_age | i1/timing.py:139 | `queue_us=difference(sent,gen)` → `queue_us=difference(sent,scheduled)` | i1.test_scope.Timing.test_delayed_fifo_partial | pythonC1 |
| commit_offset | i1/timing.py:138 | `commit_offset_us=difference(commit,schedu…` → `commit_offset_us=difference(read,scheduled)` | i1.test_scope.Timing.test_delayed_fifo_partial | pythonC0 |
| report_overlap | i1/timing.py:121 | `elif read<last[1]:` → `elif False:` | i1.test_scope.Timing.test_delayed_fifo_partial | pythonC1 |
| causal_window | i1/timing.py:117 | `read<last[0] or` → delete | i1.test_scope.Timing.test_delayed_fifo_partial | pythonC0 |
| lag_lock | i1/timing.py:45 | `(t,s)<(a,b)` → `t<a` | i1.test_scope.Timing.test_lag | pythonC1 |
| lag_slack | i1/timing.py:44 | `out["slack_us"]=a-t` → `out["slack_us"]=t-a` | i1.test_scope.Timing.test_lag | pythonC0 |
| lag_identity | i1/timing.py:19 | `report["viewer"]==anchor["viewer"]` → `True` | i1.test_scope.Timing.test_lag | pythonC1 |
| lag_unordered | i1/timing.py:32 | `if t==raw:` → `if False:` | i1.test_scope.Timing.test_lag | pythonC0 |
| lag_missing | i1/timing.py:28 | `reason="missing first commit",read_reason` → `reason=None,read_reason` | i1.test_scope.Timing.test_lag | pythonC1 |
| lag_contradiction | i1/timing.py:41 | `s==b or` → delete | i1.test_scope.Timing.test_lag | pythonC0 |
| lag_binding | i1/timing.py:23 | `not source.get("paired",True) or` → delete | i1.test_scope.Timing.test_lag | pythonC1 |
| lag_coverage | i1/timing.py:23 | `not source.get("coverage",True) or` → delete | i1.test_scope.Timing.test_lag | pythonC0 |
| lag_startup | i1/timing.py:18 | `available="N/A"` → `available="unknown"` | i1.test_scope.Timing.test_lag | pythonC1 |
| lag_counts | i1/timing.py:207 | `totals[k][item["available"]]+=1` → `totals[k][item["available"]]+=2` | i1.test_scope.Timing.test_inventory | pythonC0 |
| anchor_event | i1/timing.py:148 | `and obj["event"]==i+1` → delete | i1.test_scope.Timing.test_join_deadline_and_freeze | pythonC1 |
| anchor_offset | i1/timing.py:173 | `anchor_offset_us=difference(at,scheduled)` → `anchor_offset_us=difference(tick,scheduled)` | i1.test_scope.Timing.test_join_deadline_and_freeze | pythonC0 |
| arrival_offset | i1/timing.py:173 | `tick_offset_us=difference(tick,scheduled)` → `tick_offset_us=difference(valid,scheduled)` | i1.test_scope.Timing.test_join_deadline_and_freeze | pythonC1 |
| J_late | i1/timing.py:178 | `late=at>due` → `late=at>=due` | i1.test_scope.Timing.test_join_deadline_and_freeze | pythonC0 |
| activation | i1/timing.py:178 | `activation_us=join.get("activation")` → `activation_us=snap.get("freeze")` | i1.test_scope.Timing.test_join_deadline_and_freeze | pythonC1 |
| first_positive | i1/native.py:298 | `self.stamp(key, "first_app", end, seq)` → `self.stamp(key, "first_app", start, seq)` | i1.test_scope.Timing.test_delayed_fifo_partial | pythonC0 |
| no_synthetic_seal | i1/native.py:544 | `if fixture and (role, key[0])` → `if (role, key[0])` | i1.test_scope.Timing.test_no_synthetic_absence | pythonC1 |
| earliest | i1/score.py:39 | `and not (data.observed_first and observed…` → delete | i1.test_scope.Timing.test_no_synthetic_absence | pythonC0 |
| startup_cwnd | i1/timing.py:227 | `cwnd_B=[s["cwnd"]` → `cwnd_B=[s["flight"]` | i1.test_scope.Accounting.test_startup | pythonC1 |
| startup_time | i1/timing.py:231 | `difference(report.get("read"),n.ctx.t0_us…` → `difference(report.get("commit"),n.ctx.t0_…` | i1.test_scope.Accounting.test_startup | pythonC0 |
| live_wait | i1/reductions.py:302 | `if live and waiting and` → `if waiting and` | i1.test_scope.Witness.test_exposure | pythonC1 |
| live_pressure | i1/reductions.py:318 | `if covered=="live"` → `if False` | i1.test_scope.Witness.test_exposure | pythonC0 |
| owner_balance | i1/evidence.py:173 | `x["active"]==x["leases"]==0` → `True` | i1.test_scope.Witness.test_status | pythonC1 |
| cancelled_owner | i1/evidence.py:175 | `and not x.get("cancelled")` → delete | i1.test_scope.Witness.test_status | pythonC0 |
| observer_active | i1/evidence.py:325 | `x["active"]==0 and x["failed"]` → `x["failed"]` | i1.test_scope.Witness.test_status | pythonC1 |
| observer_failure | i1/evidence.py:325 | `and x["failed"] is False` → delete | i1.test_scope.Witness.test_status | pythonC0 |
| control_installed | i1/evidence.py:281 | `and x["installed"]==2147483647` → delete | i1.test_scope.Witness.test_status | pythonC1 |
| short_status | i1/evidence.py:257 | `require(x.get("done") and x["done"][1]!=2` → `require(True` | i1.test_scope.Witness.test_status | pythonC0 |
| cancel_proof | i1/evidence.py:259 | `n.gaps.append((tag,"unproved cancellation…` → `pass` | i1.test_scope.Witness.test_status | pythonC1 |
| no_commit_gap | i1/native_gate.py:49 | `n.gaps.append((ident,"commit membership"))` → `pass` | i1.test_scope.Timing.test_uncertain_commit | pythonC0 |
| commit_options | i1/native_gate.py:107 | `if len(possible)!=1:` → `if False:` | i1.test_scope.Timing.test_uncertain_commit | pythonC1 |
| report_identity | i1/timing.py:110 | `row["key"]==(v+1,66,0,j)` → `True` | i1.test_scope.Timing.test_delayed_fifo_partial | pythonC0 |
| sample_once | i1/native.py:258 | `and "sample_ref" not in m` → delete | i1.test_scope.Timing.test_sender_record | pythonC1 |
| sample_time | i1/native.py:259 | `self.objects[key]["schedule_us"]==integer…` → `integer(x["sample"])` | i1.test_scope.Timing.test_sender_record | pythonC0 |
| sample_match | i1/native.py:261 | `m.get("generation",x["generation"])==x["g…` → `True` | i1.test_scope.Timing.test_sender_record | pythonC1 |
| lag_index | i1/timing.py:31 | `read_slack_us"]=raw-t` → `read_slack_us"]=raw+t` | i1.test_scope.Timing.test_complete_table | pythonC0 |
| join_count | i1/timing.py:211 | `sum(r["reason"] is None for r in history)` → `0` | i1.test_scope.Timing.test_complete_table | pythonC1 |
| anchor_count | i1/timing.py:212 | `a["reason"] is None and any` → `False and any` | i1.test_scope.Timing.test_complete_table | pythonC0 |
| amendment_chain | i1/manual.py:147 | `amendment["previous"]==last` → `True` | i1.test_scope.Manual.test_firewall | pythonC1 |
| exhausted | i1/manual.py:40 | `exhausted=len(attempts)>=limit and not re…` → `exhausted=False` | i1.test_scope.Manual.test_retries | pythonC0 |
| launcher_loss | i1/launch.py:249 | `not self.log.first_loss and` → delete | i1.test_scope.Manual.test_release_boundary | pythonC1 |

## I1-LITE

The control, roles2 and python2 batches under `i1_wiring_20261215/lite/` used read-only private overlays, independent writable build directories and the host's loopback. The two Rust suite names are `lite_control` and `lite_role`. Python uses `lite_py`. Each has a clean and restored log named `clean-<suite>.log` and `restore-<suite>.log`. Each edit compiled where applicable and failed its named test. The first roles and python batches are development logs excluded from this count. The JSON retains full edits and failure locations.

The 30-picture input format is used for a one-second functional slot. The recorded regression expects a failed post-D close, positive receipts and unknown negatives. It never launches a media attempt. The three setup tests use individual loopback handshakes and stop before the media barrier. Tests of the proxy and qualification wrapper stub process creation. No shaped service is exercised. The previous six deferrals still apply, together with the stronger release, safety and lifecycle checks deferred by v3.2 §2.

To reproduce this subset, set PYTHON to the pinned interpreter and NEW_PRIVATE_DIRECTORY to a fresh absolute path. Select the three LITE groups only for offline checks. The unfiltered historical commands above include live tests outside this task. The following selection only runs the LITE groups.

```bash
export I1_LITE_RECORDED=/home/yjlee/Skew_offsync/runs/i1_lite_20261214/18f11588ee6f6e08
"$PYTHON" -I -B i1_check.py lite
mapfile -t ids < <("$PYTHON" -I -B -c 'import json;print(*(x["id"] for x in json.load(open("i1/hooks.json"))["kept"] if x["control_keys"].startswith("lite_")),sep="\n")')
"$PYTHON" -I -B i1/hooks.py "$NEW_PRIVATE_DIRECTORY" "${ids[@]}"
```

S denotes `skew-moq-spike/src/bin/i1_role`. The same purpose statement for each site appears in the machine register.

| ID | Source | Single edit | Failing assertion | Batch |
|---|---|---|---|---|
| lite_control_boundary | T/session/reader.rs:148 | `if self.buffer.is_empty() { let (result,read_at)` → `if true { let (result,read_at)` | lite_control_boundary | rs5 |
| lite_control_deadline | T/session/reader.rs:151 | `read_at <= link.drain` → `read_at < link.drain` | lite_control_boundary | rs5 |
| lite_control_fin | T/session/mod.rs:967 | `let Some(msg)=recver.control_i1(&link).await? else {re…` → `let Some(msg)=recver.control_i1(&link).await? else {re…` | lite_control_boundary | rs5 |
| lite_digest | S/main.rs:51 | `format!("{:x}",Sha256::digest(bytes))==pin` → `true` | private_projection | rs7 |
| lite_role | S/main.rs:57 | `p.role==role &&` → delete | private_projection | rs7 |
| lite_projection | S/main.rs:60 | `role.starts_with('v')==masks.is_some() &&` → delete | private_projection | rs7 |
| lite_mask_width | S/main.rs:61 | `v.count_ones()==3` → `true` | private_projection | rs7 |
| lite_proxy_leg | S/main.rs:38 | `self.profile=="step" && self.role=="v0"` → `self.profile=="step"` | proxy_route | rs7 |
| lite_pressure_table | S/main.rs:41 | `(30..120).flat_map` → `(31..120).flat_map` | proxy_route | rs7 |
| lite_alias_join | S/main.rs:100 | `(true,None)=>(1..66)` → `(true,None)=>(3..66)` | upload_setup_only | rs7 |
| lite_reverse_retire | S/main.rs:101 | `(true,Some(_))=>vec![66]` → `(true,Some(_))=>vec![]` | reverse_setup_only | rs7 |
| lite_source_serve | S/main.rs:170 | `h.serve_accepted(reader)` → `async move{let _hold=(h,reader);std::future::pending::…` | upload_setup_only | rs7 |
| lite_viewer_attest | S/main.rs:149 | `fanout::attest(link.clone(),reader,self.table.clone(),…` → `async move{let _hold=reader;std::future::pending::<Res…` | pressure_setup_only | rs7 |
| lite_persistent_subscribe | S/main.rs:148 | `leases.push(lease);` → `drop(lease);` | reverse_setup_only | rs7 |
| lite_reverse_publish | S/main.rs:153 | `checked(self.owner.spawn("publish",reports.serve()))?;` → `drop(reports);` | reverse_setup_only | rs7 |
| lite_relay_ingress | S/main.rs:133 | `self.owner.upstream(link.clone(),&mut sub,core).await?;` → `drop(core);` | upload_setup_only | rs7 |
| lite_relay_downstream | S/main.rs:136 | `self.owner.downstream(link.clone(),&mut publisher,&mut…` → `drop(core);` | reverse_setup_only | rs7 |
| lite_keep_error | S/main.rs:109 | `if first.is_ok()` → `if first.is_err()` | preserve_failure | rs7 |
| lite_media_tick | S/media.rs:54 | `0..3*count` → `0..2*count` | local_catalogue | rs7 |
| lite_media_rotation | S/media.rs:10 | `else{i%16}` → `else{0}` | local_catalogue | rs7 |
| lite_full_catalogue | S/media.rs:11 | `(0..32).filter_map` → `(0..31).filter_map` | local_catalogue | rs7 |
| lite_picture_stamp | S/media.rs:71 | `sink(json!({"kind":"picture_generation","at":stamp,"in…` → delete | local_catalogue | rs7 |
| lite_moving_report | S/media.rs:89 | `t,j,mask,now()` → `t,j,7,now()` | local_reports | rs7 |
| lite_sample_clock | S/media.rs:17 | `sample_us:g(t,j)` → `sample_us:g(t,j)+1` | local_reports | rs7 |
| lite_report_writer | S/media.rs:91 | `group.write(bytes::Bytes::copy_from_slice(&bytes))?;` → `let _=bytes;` | local_reports | rs7 |
| lite_wake | S/media.rs:108 | `checked(relay.lock().unwrap().wake())?;` → delete | due_snapshots | rs7 |
| lite_complete_catalogue | T/i1/fanout.rs:247 | `&#124;&#124; self.store.len()!=self.table.len()` → delete | late_ingress | rs7 |
| lite_buffer | T/session/reader.rs:117 | `"buffered":self.buffer.len()` → `"buffered":1` | lite_control_read_return | rs5 |
| lite_wrapper | S/network.rs:33 | `.with_socket_wrapper(move&#124;_&#124;wrapper.clone())` → delete | upload_setup_only | rs7 |
| lite_socket_read | S/network.rs:46 | `"read":totals(&x.read)` → `"read":totals(&x.sent)` | socket_export | rs7 |
| lite_socket_unread | S/network.rs:46 | `"unread":totals(&x.unread)` → `"unread":totals(&x.read)` | socket_export | rs7 |
| lite_socket_sent | S/network.rs:46 | `"sent":totals(&x.sent)` → `"sent":totals(&x.unread)` | socket_export | rs7 |
| lite_stopped | S/network.rs:45 | `"stopped":f.stopped` → `"stopped":false` | socket_export | rs7 |
| lite_complete_ticks | T/i1/fanout.rs:247 | `self.ticks.len()!=3*self.count &#124;&#124; self.store.len()!=se…` → `self.store.len()!=self.table.len()` | late_ingress | rs7 |
| lite_bootstrap | S/main.rs:66 | `"read":read,"parsed":parsed` → `"read":parsed,"parsed":read` | boot_clock | rs7 |
| lite_setup_allowance | S/main.rs:72 | `at<=p.t0_us-2_000_000` → `at<=p.t0_us` | boot_clock | rs7 |
| lite_arm_id | S/main.rs:77 | `run==p.run &&` → delete | boot_clock | rs7 |
| lite_arm_time | S/main.rs:77 | `at<p.t0_us` → `at<=p.t0_us` | boot_clock | rs7 |
| lite_arm_stamp | S/main.rs:78 | `"t0":p.t0_us` → `"t0":at` | boot_clock | rs7 |
| lite_drain | S/main.rs:34 | `self.end()+3_000_000` → `self.end()+2_000_000` | boot_clock | rs7 |
| lite_gate_audit | S/media.rs:122 | `checked(core.lock().unwrap().audit())` → `Ok(())` | due_snapshots | rs7 |
| lite_d_fence | S/network.rs:53 | `record(&d,"D",sink);` → delete | socket_barrier | rs7 |
| lite_quiet | S/network.rs:55 | `sink(json!({"kind":"quiescent","at":at}));` → delete | socket_barrier | rs7 |
| lite_final_fence | S/network.rs:62 | `record(&f,"final",sink);` → delete | socket_barrier | rs7 |
| lite_v0_route | i1/lite.py:167 | `p["relay"], p["proxy"], p["v0"]` → `p["relay"], p["proxy"], p["relay"]` | i1.test_lite.Contracts.test_proxy | py3 |
| lite_step_profile | i1/lite.py:167 | `cfg["initial_bps"], cfg["steps"]` → `cfg["initial_bps"], []` | i1.test_lite.Contracts.test_proxy | py3 |
| lite_suite_limit | i1/lite.py:73 | `for i in (1, 2):` → `for i in (1, 2, 3):` | i1.test_lite.Contracts.test_qualification | lite_qband/py |
| lite_suite_pin | i1/lite.py:78 | `result["pin"] == expected` → `True` | i1.test_lite_fix.Entry.test_qualification_artifacts | lite_qband/py |
| lite_suite_complete | i1/lite.py:80 | `and "artifacts" in result` → delete | i1.test_lite_fix.Entry.test_suite_identity | py3 |
| lite_shaping_guard | i1/lite.py:307 | `qualification(root, suite_pin())==0` → `True` | i1.test_lite.Contracts.test_qualification_gate | lite_qband/py |
| lite_release_retry | i1/lite_entry.py:104 | `(d/"go").exists() or` → delete | i1.test_lite_fix.Entry.test_retry | py3 |
| lite_setup_only | i1/lite_entry.py:104 | `not logs.get("setup_only")` → `False` | i1.test_lite_fix.Entry.test_retry | py3 |
| lite_listener | i1/lite_entry.py:107 | `(d/"withheld").read_text()==d.name` → `True` | i1.test_lite_fix.Entry.test_retry | py3 |
| lite_attempt_limit | i1/lite.py:178 | `len(prior) < 3` → `len(prior) < 4` | i1.test_lite.Contracts.test_attempts | py3 |
| lite_same_pin | i1/lite.py:183 | `old["attempt"] == n and same` → `old["attempt"] == n` | i1.test_lite.Contracts.test_attempts | py3 |
| lite_classification | i1/lite.py:197 | `logs["error"] is None and logs["exits"] and all(x==0 f…` → `True` | i1.test_lite.Contracts.test_closed | py3 |
| lite_allowance | i1/lite.py:207 | `self.deadline = self.t-2_000_000` → `self.deadline = self.t` | i1.test_lite.Contracts.test_barrier | py3 |
| lite_host | i1/lite.py:236 | `list(sample(child.pid))` → `sample(child.pid)` | i1.test_lite.Contracts.test_barrier | py3 |
| lite_barrier | i1/lite.py:248 | `now()<=limit` → `True` | i1.test_lite.Contracts.test_barrier | py3 |
| lite_drain_peers | i1/lite.py:253 | `now()>self.ends["watchdog_us"]-4000000` → `now()>=self.ends["watchdog_us"]-4000000` | i1.test_lite.Contracts.test_barrier | py3 |
| lite_upload_barrier | i1/lite.py:366 | `c.wait(["upload.ready"])` → `pass` | i1.test_lite.Contracts.test_mock_launcher | py3 |
| lite_role_barrier | i1/lite.py:370 | `c.wait([r+".ready" for r in roles])` → `pass` | i1.test_lite.Contracts.test_mock_launcher | py3 |
| lite_role_fd | i1/lite.py:345 | `role,str(fd),digest(prepared.documents[role+".json"])` → `role,str(fd),digest(prepared.documents["relay.json"])` | i1.test_lite.Contracts.test_mock_launcher | py3 |
| lite_go | i1/lite.py:376 | `os.link(d/"go.staged",d/"go")` → `pass` | i1.test_lite.Contracts.test_mock_launcher | py3 |
| lite_quiet_barrier | i1/lite.py:378 | `c.wait([r+".quiet" for r in roles], c.ends["watchdog_u…` → `pass` | i1.test_lite.Contracts.test_mock_launcher | py3 |
| lite_drain_marker | i1/lite.py:390 | `(d/"drain").touch(exist_ok=False)` → `pass` | i1.test_lite.Contracts.test_mock_launcher | py3 |
| lite_plan_retry | i1/plan.py:151 | `(series,slot) == ("I1-LITE","functional")` → `slot == "functional"` | i1.test_lite.Contracts.test_functional_budget | py3 |
| lite_scope_pin | i1/pins.py:20 | `PLAN/"I1/I1_SCOPE_v3_2.md": "a00ec654cf7331abe95d580d0…` → delete | i1.test_lite.Contracts.test_short_schedule | py3 |
| lite_journal_cut | i1/journal.py:147 | `obj.drain = g(count)+3000000` → `obj.drain = D` | i1.test_lite.Contracts.test_short_schedule | py3 |
| lite_score_cut | i1/score.py:202 | `(("O", getattr(journal,"drain",D)-(D-O)), ("D", getatt…` → `(("O", O), ("D", D))` | i1.test_lite.Contracts.test_short_schedule | py3 |
| lite_pending_ack | i1/settlement.py:135 | `actual<self.retired[stream]` → `actual<=self.retired[stream]` | i1.test_lite.Contracts.test_range_time | py3 |
| lite_proxy_queue | i1/lite_reduce.py:60 | `e["queue_before"]+(0 if e["dropped"] else e["bytes"])` → `e["queue_before"]` | i1.test_lite.Contracts.test_proxy | py3 |
| lite_proxy_service | i1/lite_reduce.py:62 | `e["service_us"]-ctx.t0_us` → `e["received_us"]-ctx.t0_us` | i1.test_lite.Contracts.test_proxy | py3 |
| lite_proxy_drop | i1/lite_reduce.py:61 | `for e in down if e["dropped"]` → `for e in down if not e["dropped"]` | i1.test_lite.Contracts.test_proxy | py3 |
| lite_direct_counts | i1/lite_reduce.py:71 | `require(tx==rx,"carrier residual")` → `require(True,"carrier residual")` | i1.test_lite.Contracts.test_carrier | py3 |
| lite_proxy_counts | i1/lite_reduce.py:74 | `tx==rx+counts["queue_dropped_"+unit]` → `True` | i1.test_lite.Contracts.test_carrier | py3 |
| lite_boot_pin | i1/lite_reduce.py:93 | `x["hash"]==self.master["hashes"][role+".json"]` → `True` | i1.test_lite.Contracts.test_fences | py3 |
| lite_bound_buffers | i1/lite_reduce.py:104 | `x["buffers"]==[8388608]*2` → `True` | i1.test_lite.Contracts.test_fences | py3 |
| lite_readiness | i1/lite_reduce.py:97 | `<=at<=self.n.ctx.t0_us-2000000` → `<=at` | i1.test_lite.Contracts.test_fences | py3 |
| lite_arm_barrier | i1/lite_reduce.py:101 | `self.ready[role]<=at<x["t0"]` → `self.ready[role]<=at<=x["t0"]` | i1.test_lite.Contracts.test_fences | py3 |
| lite_socket_identity | i1/lite_reduce.py:116 | `x["inode"]==arm["inode"]` → `True` | i1.test_lite.Contracts.test_fences | py3 |
| lite_socket_drops | i1/lite_reduce.py:116 | `x["drops"]==arm["drops"]` → `True` | i1.test_lite.Contracts.test_fences | py3 |
| lite_infra_credits | i1/lite_reduce.py:154 | `credit.live.remove(index)` → `pass` | i1.test_lite.Contracts.test_fences | py3 |
| lite_quinn_delta | i1/lite_reduce.py:173 | `if any(delta+undelivered):` → `if False:` | i1.test_lite.Contracts.test_fences | py3 |
| lite_private_truth | i1/lite_reduce.py:42 | `private["masks"]==[m[:len(ledger["pictures"])//3] for …` → `True` | i1.test_lite.Recorded.test_archived_plan | py3 |
| lite_ledger | i1/lite_reduce.py:40 | `encode(ledger)==docs["opportunities.json"]` → `True` | i1.test_lite.Recorded.test_archived_plan | py3 |
| lite_failure | i1/lite_reduce.py:201 | `n.gaps.append(("launcher","abnormal exit"))` → `pass` | i1.test_lite.Recorded.test_failure | py3 |
| lite_load | i1/lite_reduce.py:218 | `n.load(d/role,role)` → `if role!="v2":n.load(d/role,role)` | i1.test_lite.Recorded.test_replay | py3 |
| lite_decision_replay | i1/lite_reduce.py:221 | `n.reconcile()` → `pass` | i1.test_lite.Recorded.test_replay | py3 |
| lite_settlement | i1/lite_reduce.py:231 | `settlement=list(e.settlement.watermarks.items())` → `settlement=[]` | i1.test_lite.Recorded.test_failure | py3 |
| lite_scorer | i1/lite_reduce.py:250 | `[reduce_viewer(journal,v) for v in range(3)]` → `[reduce_viewer(journal,0)]*3` | i1.test_lite.Recorded.test_replay | py3 |
| lite_lag_contract | i1/timing.py:196 | `for i in range(count):` → `for i in range(count-1):` | i1.test_lite_fix.Replay.test_smoke | py3 |
| lite_freeze | i1/timing.py:175 | `decision_offset_us=difference(snap.get("freeze"),sched…` → `decision_offset_us=difference(scheduled,snap.get("free…` | i1.test_lite.Recorded.test_timing | py3 |
| lite_cohorts | i1/lite_reduce.py:257 | `result["delay"]=delays(n,master,rows,result)` → `result["delay"]=[]` | i1.test_lite_fix.Replay.test_sealed | py3 |
| lite_startup | i1/lite_reduce.py:254 | `startup(n,v,e.proxy)) for v in range(3)]` → `startup(n,v,e.proxy)) for v in range(2)]` | i1.test_lite.Recorded.test_replay | py3 |
| lite_qualification_stages | i1/lite.py:113 | `suite.stage(name)` → `pass` | i1.test_lite.Contracts.test_suite_wrapper | lite_qband/py |
| lite_qualification_outcome | i1/lite.py:120 | `passed=len(stages)==4` → `passed=False` | i1.test_lite.Contracts.test_suite_wrapper | py3 |
| lite_listener_barrier | i1/lite.py:357 | `c.wait(["listen.ready"])` → `pass` | i1.test_lite.Contracts.test_mock_launcher | py3 |
| lite_release_guard | i1/lite.py:375 | `now()<=c.deadline and not log.first_loss` → `now()>c.deadline and not log.first_loss` | i1.test_lite.Contracts.test_mock_launcher | py3 |
| lite_tls_fd | i1/lite.py:347 | `(fd,) if tls<0 else (fd,tls)` → `(fd,)` | i1.test_lite.Contracts.test_mock_launcher | py3 |
| lite_proxy_spawn | i1/lite.py:362 | `c.spawn("proxy",command)` → `pass` | i1.test_lite.Contracts.test_proxy_bootstrap | py3 |
| lite_proxy_ready | i1/lite.py:363 | `c.wait(["link.ready"])` → `pass` | i1.test_lite.Contracts.test_proxy_bootstrap | py3 |
| lite_proxy_schedule | i1/lite.py:361 | `immutable(d/"schedule.json",spec["steps"])` → `pass` | i1.test_lite.Contracts.test_proxy_bootstrap | py3 |
| lite_proxy_drain | i1/lite.py:383 | `os.kill(child.pid,15)` → `pass` | i1.test_lite.Contracts.test_proxy_bootstrap | py3 |
| lite_socket_quiescence | i1/lite_reduce.py:138 | `<=max(self.quiet.values())<=final["at"]` → `<=max(self.quiet.values())` | i1.test_lite_fix.Replay.test_socket | py3 |
| lite_socket_sequence | i1/lite_reduce.py:146 | `self.socket[tag] = final` → `self.socket[tag] = d` | i1.test_lite.Contracts.test_fences | py3 |
| lite_object_cut | i1/score.py:188 | `("O", getattr(journal,"drain",D)-(D-O)-k.pts)` → `("O", O-k.pts)` | i1.test_lite.Contracts.test_short_schedule | py3 |
| lite_infra_witness | i1/lite_reduce.py:153 | `n.branches.get((tag,stream))==("infra",direction,index)` → `True` | i1.test_lite.Contracts.test_fences | py3 |

## R1 additional sites

| ID | Source | Single edit | Failing assertion | Batch |
|---|---|---|---|---|
| lite_fin_return | T/session/reader.rs:151 | `read_at <= link.drain` → `link.now() <= link.drain` | lite_control_read_return | rs5 |
| lite_fin_event | T/session/reader.rs:152 | `"kind":"control_eof","cursor":self.cursor, "read_at":r…` → `"kind":"control_eof","cursor":self.cursor, "read_at":0` | lite_control_read_return | rs5 |
| lite_eof_span | T/session/reader.rs:117 | `"read_at":read_at,"buffered"` → `"read_at":0,"buffered"` | lite_control_read_return | rs5 |
| lite_raw_cursor | T/session/reader.rs:120 | `link.raw_progress(id,self.cursor);` → delete | lite_partial_reader | rs5 |
| lite_raw_drain | T/session/wiring.rs:403 | `self.draining.send_replace(true);` → delete | lite_partial_reader | rs5 |
| lite_rx_terminal | T/session/wiring.rs:441 | `"drain_stop":drained` → `"drain_stop":false` | lite_partial_reader | rs5 |
| lite_write_wake | T/session/wiring/output.rs:200 | `_=Self::wait(&self.draining)` → `_=std::future::pending::<()>()` | lite_blocked_writer | rs5 |
| lite_suffix_release | T/session/wiring/output.rs:49 | `meter.abandon(key,None,false);` → delete | lite_blocked_writer | rs5 |
| lite_sink_seal | T/i1/record.rs:168 | `let outstanding=Arc::strong_count(&self.sink)!=1;` → `if Arc::strong_count(&self.sink)!=1{return Err("outsta…` | lite_outstanding_sink | rs5 |
| lite_pressure_handler | T/session/wiring.rs:321 | `self.drain_reports(reader,t0,n,None).await` → `Ok(0)` | pressure_commit_without_selector | rs5 |
| lite_tick_attest | T/i1/fanout.rs:323 | `"kind":"attestation"` → `"kind":"removed"` | lite_in_memory_attestation | rs5 |
| lite_pressure_drain | S/main.rs:177 | `l.pressure_reports(r,t,n).await` → `{let _hold=(l,r);std::future::pending::<Result<usize>>…` | pressure_setup_only | rs7 |
| lite_lease_acquire | S/main.rs:147 | `"kind":"lease","id":lease.id` → `"kind":"other","id":lease.id` | pressure_setup_only | rs7 |
| lite_lease_release | S/main.rs:95 | `"kind":"lease","id":id` → `"kind":"other","id":id` | pressure_setup_only | rs7 |
| lite_lease_clear | S/main.rs:248 | `s.release();` → delete | pressure_setup_only | rs7 |
| lite_retire_alias | S/main.rs:246 | `retain(&mut status,s.sub.i1_retire(alias).map_err(Into…` → delete | pressure_setup_only | rs7 |
| lite_final_sample | S/main.rs:262 | `retain(&mut status,s.final_sample());` → delete | pressure_setup_only | rs7 |
| lite_connection_end | S/main.rs:263 | `"kind":"connection_end"` → `"kind":"omitted"` | pressure_setup_only | rs7 |
| lite_inventory | S/main.rs:250 | `retain(&mut status,s.link.receiver_inventory().map_err…` → delete | pressure_setup_only | rs7 |
| lite_production | S/main.rs:222 | `status=work.produce(p,&self.table,self.core.as_ref(),&…` → `drop(work);status=Err(anyhow!("schedule"));` | lite_failed_cleanup | rs7 |
| lite_production_error | S/main.rs:222 | `status=work.produce` → `let _=work.produce` | lite_failed_cleanup | rs7 |
| lite_owner_shutdown | S/main.rs:233 | `retain(&mut status,checked(self.owner.shutdown(p.drain…` → `drop(self.owner);` | lite_failed_cleanup | rs7 |
| lite_settle | S/main.rs:276 | `let result=network::settle(socket,cut,role,sink,deadli…` → `let result=Ok::<(),anyhow::Error>(());` | lite_failed_cleanup | rs7 |
| lite_production_end | S/main.rs:224 | `"kind":"production_end"` → `"kind":"absent"` | lite_failed_cleanup | rs7 |
| lite_settlement_end | S/main.rs:277 | `"kind":"settlement_end"` → `"kind":"absent"` | lite_failed_cleanup | rs7 |
| lite_ticks_join | S/media.rs:75 | `join_generators(pictures,tick_task).await` → `pictures.await` | lite_failure_eight | rs7 |
| lite_skip_objects | S/media.rs:77 | `tracks.lock().unwrap().account_skipped(count,table);` → delete | lite_failure_eight | rs7 |
| lite_skip_event | T/session/wiring/meter.rs:157 | `"skipped":true` → `"skipped":false` | lite_failure_eight | rs7 |
| lite_withheld_run | S/main.rs:284 | `as_deref().ok()==Some(run)` → `is_ok()` | setup_withholding | rs7 |
| lite_withheld_event | S/main.rs:285 | `"kind":"setup_withheld"` → `"kind":"other"` | setup_withholding | rs7 |
| lite_reassembly | T/i1/record.rs:153 | `line.extend_from_slice(raw);` → `line.clear();` | stalled_snapshot_and_sticky_queue_loss | rs5 |
| lite_split_tail | T/i1/record.rs:67 | `tail.bytes[tail.len..tail.len+head].copy_from_slice(&r…` → delete | stalled_snapshot_and_sticky_queue_loss | rs5 |
| lite_retirement | i1/settlement.py:44 | `min(facts.values())` → `max(facts.values())` | i1.test_lite_fix.Replay.test_retire | py3 |
| lite_release_batch | i1/settlement.py:134 | `stream not in self.batch[tag]` → `True` | i1.test_lite_fix.Replay.test_retire | py3 |
| lite_late_release | i1/settlement.py:49 | `self.sampled.pop(stream,())` → `()` | i1.test_lite_fix.Replay.test_retire | py3 |
| lite_quarantine | i1/settlement.py:38 | `del index[tag]` → `pass` | i1.test_lite_fix.Replay.test_retire | py3 |
| lite_peer_cursor | i1/evidence.py:642 | `cursor!=n.cursors[peer,"control"]` → `False` | i1.test_lite_fix.Replay.test_eof | py3 |
| lite_peer_teardown | i1/evidence.py:647 | `n.gaps.append((tag,"EOF peer teardown"))` → `pass` | i1.test_lite_fix.Replay.test_eof | py3 |
| lite_done_required | i1/evidence.py:694 | `n.gaps.append((tag,"missing Done"))` → `pass` | i1.test_lite_fix.Replay.test_eof | py3 |
| lite_socket_fault | i1/lite_reduce.py:144 | `n.faults.append((role,tag,"socket stop order"))` → `pass` | i1.test_lite_fix.Replay.test_socket | py3 |
| lite_socket_base | i1/lite_reduce.py:158 | `super().audit()` → `pass` | i1.test_lite_fix.Replay.test_socket | py3 |
| lite_socket_quarantine | i1/lite_reduce.py:144 | `n.faults.append((role,tag,"socket stop order")) contin…` → `n.faults.append((role,tag,"socket stop order"))` | i1.test_lite_fix.Replay.test_socket | py3 |
| lite_series_root | i1/lite_entry.py:89 | `str(root.resolve())==approval["root"]` → `True` | i1.test_lite_fix.Entry.test_authority | py3 |
| lite_series_identity | i1/lite_entry.py:90 | `approval["identity"]==identity` → `True` | i1.test_lite_fix.Entry.test_authority | py3 |
| lite_series_action | i1/lite_entry.py:90 | `approval["action"]==action` → `True` | i1.test_lite_fix.Entry.test_authority | py3 |
| lite_series_register | i1/lite_entry.py:91 | `approval["register"]==register(root,identity)` → `bool(register(root,identity))` | i1.test_lite_fix.Entry.test_authority | py3 |
| lite_orphan | i1/lite_entry.py:67 | `{p.name for p in root.iterdir() if RUN.fullmatch(p.nam…` → `True` | i1.test_lite_fix.Entry.test_authority | py3 |
| lite_functional_closed | i1/lite_entry.py:86 | `action in ("direct","pressure","step","qualify")` → `True` | i1.test_lite_fix.Entry.test_authority | py3 |
| lite_attempt_digest | i1/lite_entry.py:60 | `row["pin"]==attempt_pin` → `True` | i1.test_lite_fix.Entry.test_register | lite_qband/py |
| lite_release_history | i1/lite_entry.py:65 | `,d/"go")` → `)` | i1.test_lite_fix.Entry.test_register | py3 |
| lite_archive_history | i1/lite_entry.py:71 | `archives==ids` → `True` | i1.test_lite_fix.Entry.test_register | py3 |
| lite_staged | i1/lite_entry.py:104 | `(d/"go.staged").exists() or` → delete | i1.test_lite_fix.Entry.test_retry | py3 |
| lite_setup_error | i1/lite_entry.py:109 | `logs["error"].splitlines()[-1].startswith("ValueError:…` → `True` | i1.test_lite_fix.Entry.test_retry | py3 |
| lite_setup_role | i1/lite_entry.py:111 | `for role in ["launcher",*exits]:` → `for role in ["launcher"]:` | i1.test_lite_fix.Entry.test_retry | py3 |
| lite_setup_task | i1/lite_entry.py:120 | `(kind!="task_end" or x.get("result") in ("completed","…` → `True` | i1.test_lite_fix.Entry.test_retry | py3 |
| lite_classification_gate | i1/lite.py:195 | `require(premedia(d,logs), "cannot retry")` → `pass` | i1.test_lite_fix.Entry.test_retry | py3 |
| lite_archive_space | i1/lite_entry.py:28 | `d,d.parent/"archive"/d.name,d.parent/` → `d,d.parent/` | i1.test_lite_fix.Entry.test_storage | py3 |
| lite_failure_margin | i1/lite_entry.py:37 | `total+future+RESERVE` → `total+future` | i1.test_lite_fix.Entry.test_storage | py3 |
| lite_export_reserve | i1/lite_reduce.py:273 | `entry.export_room(root/run,output,entry.EXPORT)` → `entry.export_room(root/run,output,0)` | i1.test_lite_fix.Entry.test_storage | py3 |
| lite_supervisor_rss | i1/lite.py:232 | `{"launcher":list(sample(os.getpid()))}` → `{}` | i1.test_lite_fix.Entry.test_storage | py3 |
| lite_export_path | i1/lite_entry.py:45 | `output.resolve().parent==parent` → `True` | i1.test_lite_fix.Entry.test_export_budget | py3 |
| lite_export_inventory | i1/lite_entry.py:28 | `,d.parent/"exports"/d.name)` → `)` | i1.test_lite_fix.Entry.test_export_budget | py3 |
| lite_materialized | i1/lite_reduce.py:277 | `size<=entry.EXPORT` → `True` | i1.test_lite_fix.Entry.test_export_budget | py3 |
| lite_interval_proof | i1/evidence.py:814 | `ok and t+n.ctx.t0_us in self.traffic_samples[tag]` → `ok` | i1.test_lite_fix.Replay.test_bins | lite_fix2/py2 |
| lite_rejected_stats | i1/evidence.py:775 | `self.bad_bins&#124;self.settlement.invalid` → `self.settlement.invalid` | i1.test_lite_fix.Replay.test_bins | lite_fix2/py2 |
| lite_invalid_range | i1/evidence.py:775 | `self.bad_bins&#124;self.settlement.invalid` → `self.bad_bins` | i1.test_lite_fix.Replay.test_bins | py3 |
| lite_block_commit | i1/evidence.py:512 | `x["delta"][:7]==[counters[i] for i in range(7)]` → `True` | i1.test_lite_fix.Replay.test_bins | lite_fix2/py2 |
| lite_aux_gap | i1/lite_reduce.py:191 | `(scope,"missing or malformed "` → `("unscoped","missing or malformed "` | i1.test_lite_fix.Replay.test_auxiliary | py3 |
| lite_aux_fault | i1/lite_reduce.py:193 | `(scope,None,str(exc))` → `("unscoped",None,str(exc))` | i1.test_lite_fix.Replay.test_auxiliary | py3 |
| lite_aux_launcher | i1/lite_reduce.py:214 | `auxiliary("launcher",release,None)` → `None` | i1.test_lite_fix.Replay.test_auxiliary | py3 |
| lite_aux_inventory | i1/lite_reduce.py:216 | `auxiliary("proxy",lambda:proxy_inventory(ctx),{})` → `{}` | i1.test_lite_fix.Replay.test_auxiliary | py3 |
| lite_schedule_check | i1/lite_reduce.py:57 | `load(ctx.directory/"schedule.json")==steps` → `True` | i1.test_lite_fix.Entry.test_proxy_schedule | py3 |
| lite_wrapper_identity | i1/lite.py:58 | `REPO/"i1_lite.py", REPO/"i1/lite.py",` → `REPO/"i1_lite.py",` | i1.test_lite_fix.Entry.test_suite_identity | py3 |
| lite_verifier_identity | i1/lite.py:58 | `REPO/"i1/lite_entry.py",` → delete | i1.test_lite_fix.Entry.test_suite_identity | py3 |
| lite_interpreter_identity | i1/lite.py:58 | `, Path(sys.executable).resolve())` → `)` | i1.test_lite_fix.Entry.test_suite_identity | py3 |
| lite_verify_suite | i1/lite.py:82 | `entry.verify_stages(path,result,expected,suite,link)` → `pass` | i1.test_lite_fix.Entry.test_qualification_artifacts | lite_qband/py |
| lite_protocol_digest | i1/lite_entry.py:221 | `result["protocol"]==sha(path/"protocol.json")` → `True` | i1.test_lite_fix.Entry.test_qualification_artifacts | py3 |
| lite_stage_hashes | i1/lite_entry.py:222 | `result["artifacts"]==artifacts(path,STAGES)` → `True` | i1.test_lite_fix.Entry.test_qualification_artifacts | py3 |
| lite_stage_command | i1/lite_entry.py:199 | `manifest["argv"]==link.command(d,config)` → `True` | i1.test_lite_fix.Entry.test_qualification_artifacts | py3 |
| lite_stage_counts | i1/lite_entry.py:206 | `all(checks[direction].get(k)==v for k,v in verified[direction].it…` → `True` | i1.test_lite_fix.Entry.test_qualification_artifacts | lite_fix2/py2 |
| lite_pressure_reduce | i1/lite_reduce.py:240 | `e.pressure(e.proxy)` → `({},False)` | i1.test_lite_fix.Replay.test_sealed | py3 |
| lite_joined_commit | i1/timing.py:136 | `difference(commit,sent)` → `difference(commit,scheduled)` | i1.test_lite_fix.Replay.test_sealed | py3 |
| lite_joined_read | i1/timing.py:137 | `difference(read,sent)` → `difference(read,scheduled)` | i1.test_lite_fix.Replay.test_sealed | py3 |
| lite_delay_send | i1/lite_delay.py:27 | `send=row.get("first_app")` → `send=row.get("offered")` | i1.test_lite_fix.Replay.test_delay | py3 |
| lite_delay_gen | i1/lite_delay.py:26 | `generation=row.get("generation",row.get("gen"))` → `generation=row["schedule"]` | i1.test_lite_fix.Replay.test_delay | py3 |
| lite_delay_offer | i1/lite_delay.py:27 | `offer=row.get("offered")` → `offer=row["schedule"]` | i1.test_lite_fix.Replay.test_delay | py3 |
| lite_delay_commit | i1/lite_delay.py:28 | `commit=row.get("commit")` → `commit=row.get("validated")` | i1.test_lite_fix.Replay.test_delay | py3 |
| lite_adjacent | i1/lite_delay.py:70 | `previous=data[j-1]` → `previous=x` | i1.test_lite_fix.Replay.test_delay | py3 |
| lite_cutoff | i1/lite_delay.py:87 | `max(a,b)>cut` → `False` | i1.test_lite_fix.Replay.test_delay | py3 |
| lite_phase | i1/lite_delay.py:160 | `((0,3),(3,9),(9,14))` → `((0,14),)` | i1.test_lite_fix.Replay.test_smoke | py3 |
| lite_load_groups | i1/lite_delay.py:155 | `,("carried","carry")` → delete | i1.test_lite_fix.Replay.test_sealed | py3 |
| lite_diagnostic_order | i1/lite_reduce.py:259 | `sorted(result[field],key=encode)` → `result[field]` | i1.test_lite_fix.Replay.test_diagnostics | py3 |
| lite_carry_identity | i1/lite_delay.py:155 | `("carried","carry")` → `("carried","scheduled")` | i1.test_lite_fix.Replay.test_carry | py3 |
| lite_active_identity | i1/lite_delay.py:155 | `("active","work")` → `("active","scheduled")` | i1.test_lite_fix.Replay.test_carry | py3 |
| lite_scheduled_identity | i1/lite_delay.py:155 | `("scheduled","scheduled")` → `("scheduled","work")` | i1.test_lite_fix.Replay.test_carry | py3 |
| lite_eof_export | i1/lite_reduce.py:228 | `sorted(e.eof.items())` → `[]` | i1.test_lite_fix.Replay.test_sealed | py3 |
| lite_survivors | i1/lite.py:254 | `late or (self.d/"go").is_file()` → `late` | i1.test_lite_fix.Entry.test_survivors | py3 |
| lite_premature_exit | i1/lite.py:257 | `self.early.update(exited)` → `pass` | i1.test_lite_fix.Entry.test_survivors | py3 |
| lite_withhold_marker | i1/lite.py:268 | `marker.write(run)` → `pass` | i1.test_lite_fix.Entry.test_withhold | py3 |
| lite_withhold_log | i1/lite.py:269 | `self.log.put(now(),"setup_withheld","launcher",run=run)` → `pass` | i1.test_lite_fix.Entry.test_withhold | py3 |
| lite_withhold_cause | i1/lite.py:275 | `return "barrier timeout"` → `return None` | i1.test_lite_fix.Entry.test_withhold | py3 |
| lite_suite_authority | i1/lite.py:96 | `entry.authorize(root,"qualify",identity)` → `pass` | i1.test_lite.Contracts.test_suite_wrapper | lite_qband/py |
| lite_protocol_pin | i1/lite.py:121 | `protocol=protocol,artifacts=files` → `protocol=None,artifacts=files` | i1.test_lite.Contracts.test_suite_wrapper | py3 |
| lite_first_error | S/media.rs:36 | `retain(&mut first.lock().unwrap(),result);` → `*first.lock().unwrap()=result;` | generator_first_failure | lite_fix2/rust1 |
| lite_drain_signal | T/session/wiring.rs:538 | `l.signal_drain();` → delete | pressure_setup_only | rs7 |
| lite_reader_proof | T/session/wiring.rs:473 | `self.drained_io.send_replace(true);` → delete | pressure_setup_only | rs7 |
| lite_branch_reject | i1/evidence.py:160 | `self.bad_batch.add(tag)` → `pass` | i1.test_lite_fix.Entry.test_bad_telemetry | py3 |
| lite_branch_clear | i1/evidence.py:506 | `self.bad_batch.discard(tag)` → `pass` | i1.test_lite_fix.Entry.test_bad_telemetry | py3 |
| lite_bin_alignment | i1/evidence.py:516 | `(x["scheduled"]-n.ctx.t0_us)%10000==0` → `True` | i1.test_lite_fix.Entry.test_bad_telemetry | py3 |
| lite_control_budget | i1/lite_entry.py:32 | `sum(p.stat().st_size for p in controls if p.is_file())` → `0` | i1.test_lite_fix.Entry.test_measured_room | py3 |
| lite_export_lock | i1/lite_reduce.py:267 | `with exclusive(root/"series.lock"):` → `if True:` | i1.test_lite_fix.Entry.test_measured_room | py3 |

## R2 additional sites

| ID | Source | Single edit | Failing assertion | Batch |
|---|---|---|---|---|
| r2_reset_time | T/session/wiring/output.rs:182 | `issued>self.drain` → `issued>=self.drain` | staggered_report_drain | lite_fix2/rust1 |
| r2_reset_signal | T/session/wiring/output.rs:182 | `&& *self.draining.borrow()` → delete | staggered_report_drain | lite_fix2/rust1 |
| r2_reset_record | T/session/wiring/output.rs:47 | `"code":code` → `"code":0` | staggered_report_drain | lite_fix2/rust1 |
| r2_reset_decode | T/session/reader.rs:17 | `code.into_inner()==super::wiring::DRAIN_RESET as u64` → `false` | staggered_report_drain | lite_fix2/rust1 |
| r2_reset_unknown | T/session/reader.rs:17 | `code.into_inner()==super::wiring::DRAIN_RESET as u64` → `true` | refuse_unproved_reset | lite_fix2/rust1 |
| r2_reset_boundary | T/session/reader.rs:112 | `read_at<=link.drain` → `read_at<link.drain` | refuse_unproved_reset | lite_fix2/rust1 |
| r2_remote_mark | T/session/reader.rs:113 | `link.mark_drain(self.stream_id().unwrap());` → delete | staggered_report_drain | lite_fix2/rust1 |
| r2_local_mark | T/session/wiring.rs:434 | `self.mark_drain(id);` → delete | lite_partial_reader | lite_fix2/rust1 |
| r2_reset_outcome | T/session/wiring.rs:436 | `(Ok(()),true,true)` → `(Err(SessionError::Internal),true,true)` | staggered_report_drain | lite_fix2/rust1 |
| r2_reset_terminal | T/session/wiring.rs:441 | `"peer_reset":peer_reset` → `"peer_reset":false` | staggered_report_drain | lite_fix2/rust1 |
| r2_suffix_join | T/session/wiring.rs:360 | `drain_stream.is_none()` → `true` | staggered_report_drain | lite_fix2/rust1 |
| r2_suffix_record | T/session/wiring.rs:350 | `"drain_stream":drain_stream` → `"drain_stream":null` | staggered_report_drain | lite_fix2/rust1 |
| r2_suffix_identity | T/session/wiring.rs:411 | `.intersection(&ids).next().copied()` → `.difference(&ids).next().copied()` | staggered_report_drain | lite_fix2/rust1 |
| r2_independent_ticks | S/media.rs:31 | `tokio::spawn(async move{ let result=ticks.await; retain(&mut tick…` → `async move{ let result=ticks.await; retain(&mut tick_status.lock(…` | aligned_ticks_progress_during_picture_hold | lite_fix2/rust1 |
| r2_tick_status | S/media.rs:33 | `retain(&mut tick_status.lock().unwrap(),result);` → `drop(result);` | generator_first_failure | lite_fix2/rust1 |
| r2_tick_join | S/media.rs:37 | `handle.await.context("tick task")` → `{drop(handle);Ok(())}` | generator_first_failure | lite_fix2/rust1 |
| r2_panic_join | S/media.rs:39 | `retain(&mut status,joined);` → `drop(joined);` | generator_first_failure | lite_fix2/rust1 |
| r2_tick_stamp | S/media.rs:58 | `"kind":"tick_generation"` → `"kind":"missing"` | aligned_ticks_progress_during_picture_hold | lite_fix2/rust1 |
| r2_tick_slip | S/media.rs:59 | `"slip":generated-obj.scheduled()` → `"slip":0` | aligned_ticks_progress_during_picture_hold | lite_fix2/rust1 |
| r2_tick_schedule | S/media.rs:59 | `"scheduled":obj.scheduled()` → `"scheduled":t+1` | aligned_ticks_progress_during_picture_hold | lite_fix2/rust1 |
| r2_tick_publish | S/media.rs:60 | `emit(&ticks,obj,generated)?;` → delete | aligned_ticks_progress_during_picture_hold | lite_fix2/rust1 |
| r2_suffix_size | T/session/wiring.rs:332 | `if self.report_drain().is_some()=>break` → `if false=>break` | staggered_report_drain | lite_fix2/rust1 |
| r2_reject_inventory | i1/settlement.py:113 | `self.quarantine(tag,actual)` → `pass` | i1.test_lite_fix2.Evidence.test_quarantine | lite_fix2/py2 |
| r2_retroactive | i1/settlement.py:51 | `self.quarantine(tag,sample["actual"])` → `pass` | i1.test_lite_fix2.Evidence.test_quarantine | lite_fix2/py2 |
| r2_invalid_cut | i1/settlement.py:33 | `self.invalid.add((tag,actual))` → `pass` | i1.test_lite_fix2.Evidence.test_quarantine | lite_fix2/py2 |
| r2_attempt | i1/settlement.py:109 | `self.attempts[tag]=(seq,actual)` → `self.attempts[tag]=(seq,n.end)` | i1.test_lite_fix2.Evidence.test_quarantine | lite_fix2/py2 |
| r2_final_attempt | i1/settlement.py:196 | `attempted!=(last["seq"],last["actual"])` → `False` | i1.test_lite_fix2.Evidence.test_quarantine | lite_fix2/py2 |
| r2_invalid_fence | i1/settlement.py:199 | `actual=attempted[1],invalid=True` → `actual=attempted[1],invalid=False` | i1.test_lite_fix2.Evidence.test_quarantine | lite_fix2/py2 |
| r2_no_rebuild | i1/settlement.py:180 | `(tag,n.end) in self.invalid` → `False` | i1.test_lite_fix2.Evidence.test_quarantine | lite_fix2/py2 |
| r2_stamp_slip | i1/native.py:130 | `integer(x["slip"])==at-x["scheduled"]` → `True` | i1.test_lite_fix2.Evidence.test_tick_slip | lite_fix2/py2 |
| r2_replay_slip | i1/native.py:132 | `self.marks[key]["generation_slip_us"]=x["slip"]` → `pass` | i1.test_lite_fix2.Evidence.test_tick_slip | lite_fix2/py2 |
| r2_replay_tick | i1/native.py:131 | `self.stamp(key,"generation",at,seq)` → `pass` | i1.test_lite_fix2.Evidence.test_tick_slip | lite_fix2/py2 |
| r2_reset_issue | i1/evidence.py:476 | `n.end<x["issued"]<=at` → `n.end<=x["issued"]<=at` | i1.test_lite_fix2.Evidence.test_reset_join | lite_fix2/py2 |
| r2_peer_proof | i1/evidence.py:477 | `self.drain_resets[raw]=(x["issued"],x["cursor"])` → `pass` | i1.test_lite_fix2.Evidence.test_reset_join | lite_fix2/py2 |
| r2_peer_match | i1/evidence.py:372 | `self.peer_drains[raw]=(at,x["cursor"])` → `pass` | i1.test_lite_fix2.Evidence.test_reset_join | lite_fix2/py2 |
| r2_peer_cursor | i1/evidence.py:547 | `proof[1]<cursor` → `False` | i1.test_lite_fix2.Evidence.test_reset_join | lite_fix2/py2 |
| r2_terminal_join | i1/evidence.py:367 | `self.drain_stops.add(raw)` → `pass` | i1.test_lite_fix2.Evidence.test_reset_join | lite_fix2/py2 |
| r2_suffix_bind | i1/evidence.py:254 | `n.readers[tag,sid]==(c,66,0)` → `True` | i1.test_lite_fix2.Evidence.test_reset_join | lite_fix2/py2 |
| r2_suffix_add | i1/evidence.py:255 | `self.short_drains.add((tag,sid))` → `pass` | i1.test_lite_fix2.Evidence.test_reset_join | lite_fix2/py2 |
| r2_suffix_gap | i1/evidence.py:542 | `n.gaps.append(((tag,sid),"missing drain terminal"))` → `pass` | i1.test_lite_fix2.Evidence.test_reset_join | lite_fix2/py2 |
| r2_peer_gap | i1/evidence.py:548 | `n.gaps.append(((tag,sid),"unpaired drain reset"))` → `pass` | i1.test_lite_fix2.Evidence.test_reset_join | lite_fix2/py2 |
| r2_reject_stats | i1/evidence.py:153 | `self.settlement.quarantine(tag,x["actual"])` → `pass` | i1.test_lite_fix.Replay.test_bins | lite_fix2/py2 |
| r2_valid_stats | i1/evidence.py:791 | `good[owner][s]+=1` → `pass` | i1.test_lite_fix.Replay.test_bins | lite_fix2/py2 |
| r2_tx_bound | i1/timing.py:73 | `or (tag,alias) not in n.bindings` → delete | i1.test_lite_fix2.Evidence.test_operands | lite_fix2/py2 |
| r2_tx_ordinal | i1/timing.py:74 | `or row.get("ordinal",j)!=j` → delete | i1.test_lite_fix2.Evidence.test_operands | lite_fix2/py2 |
| r2_tx_bad | i1/timing.py:76 | `key in n.evidence.bad_jobs or` → delete | i1.test_lite_fix2.Evidence.test_operands | lite_fix2/py2 |
| r2_tx_seal | i1/timing.py:81 | `return "unsealed sender"` → `pass` | i1.test_lite_fix2.Evidence.test_operands | lite_fix2/py2 |
| r2_tx_positive | i1/timing.py:82 | `not 0<row.get("accepted",0)<=row["size"]` → `False` | i1.test_lite_fix2.Evidence.test_operands | lite_fix2/py2 |
| r2_tx_fifo | i1/timing.py:86 | `offer is not None and not scheduled<=offer<=sent` → `False` | i1.test_lite_fix2.Evidence.test_operands | lite_fix2/py2 |
| r2_tx_generation | i1/timing.py:91 | `alias==66 and "sample_ref" not in row` → `False` | i1.test_lite_fix2.Evidence.test_operands | lite_fix2/py2 |
| r2_tx_order | i1/timing.py:95 | `not scheduled<=gen<=(offer if offer is not None else sent)` → `False` | i1.test_lite_fix2.Evidence.test_operands | lite_fix2/py2 |
| r2_read_delay | i1/timing.py:137 | `if ordered else None` → `if ordered and valid_commit else None` | i1.test_lite_fix2.Evidence.test_operands | lite_fix2/py2 |
| r2_commit_offset | i1/timing.py:138 | `if valid_commit else None` → `if commit is not None else None` | i1.test_lite_fix2.Evidence.test_operands | lite_fix2/py2 |
| r2_commit_delay | i1/timing.py:136 | `if ordered and valid_commit else None` → `if ordered else None` | i1.test_lite_fix2.Evidence.test_operands | lite_fix2/py2 |
| r2_delay_sources | i1/lite_delay.py:73 | `if end=="send":` → `if False:` | i1.test_lite_fix2.Evidence.test_operands | lite_fix2/py2 |
| r2_delay_read | i1/lite_delay.py:80 | `x["read_reason"] if end=="read" else x["reason"]` → `x["reason"]` | i1.test_lite_fix2.Evidence.test_operands | lite_fix2/py2 |
| r2_delay_sender | i1/lite_delay.py:82 | `reason=reason or x["send_reason"]` → `pass` | i1.test_lite_fix2.Evidence.test_operands | lite_fix2/py2 |
| r2_delay_commit | i1/lite_delay.py:44 | `commit="impossible commit order"` → `pass` | i1.test_lite_fix2.Evidence.test_operands | lite_fix2/py2 |
| r2_delay_order | i1/lite_delay.py:40 | `stamp["read"]>row["validated"]` → `False` | i1.test_lite_fix2.Evidence.test_operands | lite_fix2/py2 |
| r2_delay_identity | i1/lite_delay.py:39 | `reason="conflicting read"` → `pass` | i1.test_lite_fix2.Evidence.test_operands | lite_fix2/py2 |
| r2_delay_overlap | i1/lite_delay.py:52 | `send="overlapping poll/read"` → `pass` | i1.test_lite_fix2.Evidence.test_operands | lite_fix2/py2 |
| r2_delay_cutoff | i1/lite_delay.py:87 | `max(a,b)>cut` → `False` | i1.test_lite_fix2.Evidence.test_operands | lite_fix2/py2 |
| r2_adjacent_reads | i1/lite_delay.py:76 | `x["read_reason"] or previous["read_reason"]` → `"always"` | i1.test_lite_fix.Replay.test_delay | lite_fix2/py2 |
| r2_guard_launch | i1/lite.py:296 | `guard.run(root,slot,lambda setup:_launch(root,slot,setup), wall_u…` → `_launch(root,slot,None)` | i1.test_guard.Lifetime.test_entry_points | lite_fix3/py |
| r2_guard_suite | i1/lite.py:89 | `guard.run(root,"qualify",lambda:_qualify(root),wall_us=guard.WALL…` → `_qualify(root)` | i1.test_guard.Lifetime.test_entry_points | lite_fix3/py |
| r2_stage_start | i1/lite.py:112 | `guard.clear(guard.PORTS)` → `pass` | i1.test_lite.Contracts.test_suite_wrapper | lite_qband/py |
| r2_stage_finish | i1/lite.py:114 | `guard.clear(guard.PORTS)` → `pass` | i1.test_lite.Contracts.test_suite_wrapper | lite_qband/py |
| r2_wall_condition | i1/lite.py:120 | `elapsed<guard.WALL_US` → `False` | i1.test_lite.Contracts.test_suite_wrapper | lite_fix2/py2 |
| r2_suite_cap | i1/guard.py:16 | `45_000_000` → `46_000_000` | i1.test_guard.Lifetime.test_entry_points | lite_fix3/py |
| r2_proxy_ports | i1/guard.py:18 | `47810,47811,47812` → `47810,47811` | i1.test_guard.Lifetime.test_entry_points | lite_fix2/py2 |
| r2_detach | i1/guard.py:97 | `os.setsid()` → `pass` | i1.test_guard.Lifetime.test_subreaper | lite_fix2/py2 |
| r2_subreaper | i1/guard.py:99 | `ctypes.CDLL(None).prctl(36,1,0,0,0)==0` → `True` | i1.test_guard.Lifetime.test_subreaper | lite_fix2/py2 |
| r2_no_children | i1/guard.py:33 | `not children()` → `True` | i1.test_guard.Lifetime.test_port | lite_fix2/py2 |
| r2_stage_ports | i1/guard.py:34 | `ports_free(ports)` → `pass` | i1.test_guard.Lifetime.test_port | lite_fix2/py2 |
| r2_entry_ports | i1/guard.py:134 | `ports_free(ports)` → `pass` | i1.test_guard.Lifetime.test_port | lite_fix2/py2 |
| r2_death | i1/guard.py:77 | `if poll.poll(0):` → `if False:` | i1.test_guard.Lifetime.test_launcher_death | lite_fix2/py2 |
| r2_suite_deadline | i1/guard.py:86 | `now()>=deadline-REAP_US` → `False` | i1.test_guard.Lifetime.test_deadline | lite_fix3/py |
| r2_hard_stop | i1/guard.py:44 | `os.kill(pid,signal.SIGKILL)` → `pass` | i1.test_guard.Lifetime.test_deadline | lite_fix2/py2 |
| r2_wait_status | i1/guard.py:50 | `return statuses` → `return []` | i1.test_guard.Lifetime.test_deadline | lite_fix2/py2 |
| r2_no_restart | i1/guard.py:133 | `end.is_file() and load(end)["clean"] is True` → `True` | i1.test_guard.Lifetime.test_deadline | lite_fix2/py2 |
| r2_orphan | i1/guard.py:122 | `and not leftovers` → delete | i1.test_guard.Lifetime.test_leftover | lite_fix2/py2 |
| r2_status | i1/guard.py:122 | `status in (0,1)` → `True` | i1.test_guard.Lifetime.test_unknown | lite_fix2/py2 |
| r2_tx_plan | i1/lite_entry.py:144 | `row[:3]==[index,side,size]` → `True` | i1.test_stage.Saved.test_endpoints | lite_fix2/py2 |
| r2_tx_time | i1/lite_entry.py:144 | `max(t0+offset,previous)<=row[3]` → `0<=row[3]` | i1.test_stage.Saved.test_endpoints | lite_fix2/py2 |
| r2_rx_id | i1/lite_entry.py:150 | `row[:3]==tx[row[0]][:3]` → `True` | i1.test_stage.Saved.test_endpoints | lite_fix2/py2 |
| r2_ingress | i1/lite_entry.py:158 | `event["bytes"]==sent[2]` → `True` | i1.test_stage.Saved.test_endpoints | lite_tsfix/py |
| r2_egress | i1/lite_entry.py:163 | `[r[0] for r in got]==[j for j,_ in retained]` → `True` | i1.test_stage.Saved.test_endpoints | lite_tsfix/py |
| r2_egress_time | i1/lite_entry.py:164 | `all(r[3]>=due for r,(_,due) in zip(got,retained))` → `True` | i1.test_stage.Saved.test_endpoints | lite_tsfix/py |
| r2_latency | i1/lite_entry.py:168 | `x<=link.DELAY+1000` → `x<=link.DELAY+2000` | i1.test_stage.Saved.test_endpoints | lite_qband/py |
| r2_rates | i1/lite_entry.py:176 | `abs(rel)<=3` → `True` | i1.test_stage.Saved.test_predicates | lite_fix2/py2 |
| r2_edges | i1/lite_entry.py:178 | `all(e["backlog"]>0 for e in verified["edges"])` → `True` | i1.test_stage.Saved.test_predicates | lite_fix2/py2 |
| r2_saturation | i1/lite_entry.py:179 | `down["queue_dropped_datagrams"]>0` → `True` | i1.test_stage.Saved.test_predicates | lite_fix2/py2 |
| r2_burst | i1/lite_entry.py:182 | `down["queue_dropped_datagrams"]>0` → `True` | i1.test_stage.Saved.test_predicates | lite_fix2/py2 |
| r2_byte_boundary | i1/lite_entry.py:182 | `down["max_queue_bytes"]==link.LIMIT` → `True` | i1.test_stage.Saved.test_predicates | lite_fix2/py2 |
| r2_preload | i1/lite_entry.py:184 | `edge["first_service_us"]<=20000` → `True` | i1.test_stage.Saved.test_predicates | lite_fix2/py2 |
| r2_high_peak | i1/lite_entry.py:186 | `down["queue_dropped_datagrams"]>0` → `True` | i1.test_stage.Saved.test_predicates | lite_fix2/py2 |
| r2_traffic | i1/lite_entry.py:207 | `verify_traffic(stage,suite,link,config["t0_us"],endpoints,events,…` → `pass` | i1.test_stage.Saved.test_files | lite_qband/py |
| r2_empty | i1/lite_entry.py:140 | `len(events)==len(tx)==len(plan)` → `True` | i1.test_stage.Saved.test_files | lite_fix2/py2 |
| r2_checks | i1/lite_entry.py:213 | `checks==verified` → `True` | i1.test_stage.Saved.test_files | lite_fix2/py2 |
| r2_saved_deadline | i1/lite_entry.py:231 | `<=45000000` → `<=46000000` | i1.test_stage.Saved.test_files | lite_fix2/py2 |
| r2_endpoint_delays | i1/lite_entry.py:169 | `verified[name]["endpoint_delay_us"]=delays` → `verified[name]["endpoint_delay_us"]=[]` | i1.test_stage.Saved.test_endpoints | lite_fix2/py2 |
| r2_buffer_denials | i1/evidence.py:498 | `self.denials[tag].append((integer(t)-n.ctx.t0_us,causes))` → `pass` | i1.test_lite_fix2.Evidence.test_pressure | lite_fix2/py2 |
| r2_unproved | i1/evidence.py:787 | `unproved.update(t//10000 for t,_ in events)` → `pass` | i1.test_lite_fix2.Evidence.test_pressure | lite_fix2/py2 |
| r2_commit_denials | i1/evidence.py:785 | `denied.extend(events)` → `pass` | i1.test_lite_fix2.Evidence.test_pressure | lite_fix2/py2 |
| r2_batch | i1/evidence.py:523 | `self.batches[batch]=(valid,events)` → `pass` | i1.test_lite_fix2.Evidence.test_pressure | lite_fix2/py2 |
| r2_counter_edge | i1/evidence.py:511 | `self.batches[batch]=(False,events)` → `pass` | i1.test_lite_fix2.Evidence.test_pressure | lite_fix2/py2 |
| r2_traffic_samples | i1/evidence.py:790 | `t+epoch in self.traffic_samples[owner]` → `True` | i1.test_lite_fix2.Evidence.test_pressure | lite_fix2/py2 |
| r2_reverse | i1/evidence.py:807 | `good[tag][s]!=1` → `good["relay",1][s]!=1` | i1.test_lite_fix2.Evidence.test_pressure | lite_fix2/py2 |
| r2_closing_edge | i1/evidence.py:807 | `(sec+1)*1000000+1,10000` → `(sec+1)*1000000,10000` | i1.test_lite_fix2.Evidence.test_pressure | lite_fix2/py2 |
| r2_writer_interval | i1/evidence.py:685 | `n.gaps.append((tag,"missing writer interval"))` → `pass` | i1.test_lite_fix2.Evidence.test_pressure | lite_fix2/py2 |
| r2_bad_writer | i1/evidence.py:167 | `self.bad_writes[tag].add(second)` → `pass` | i1.test_lite_fix2.Evidence.test_pressure | lite_fix2/py2 |
| r2_sequence | i1/reductions.py:362 | `data["diagnostics"].append((data["scope"],sec,str(exc)))` → `pass` | i1.test_lite_fix2.Evidence.test_pressure | lite_fix2/py2 |
| r2_prefix | i1/reductions.py:357 | `through>=(sec+1)*1000000` → `False` | i1.test_lite_fix2.Evidence.test_pressure | lite_fix2/py2 |
| r2_continuous | i1/reductions.py:364 | `sec not in data.get("unproved",())` → `True` | i1.test_lite_fix2.Evidence.test_pressure | lite_fix2/py2 |
| r2_claim | i1/reductions.py:369 | `row["claim"] &= row["continuous"]` → `pass` | i1.test_lite_fix2.Evidence.test_pressure | lite_fix2/py2 |
| r2_ingress_time | i1/lite_entry.py:158 | `sent[3]<=event["received_us"]` → `True` | i1.test_stage.Saved.test_endpoints | lite_tsfix/py |
| r2_profile | i1/lite_entry.py:187 | `verified["peak_profile"]=suite.PEAK` → `pass` | i1.test_stage.Saved.test_predicates | lite_fix2/py2 |
| r2_child_status | i1/guard.py:110 | `except ChildProcessError: os._exit(125)` → `except ChildProcessError: os._exit(1)` | i1.test_guard.Lifetime.test_lost_child | lite_fix2/py2 |
| r2_tx_through | i1/timing.py:80 | `n.seals[role]["through"]<sent` → `False` | i1.test_lite_fix2.Evidence.test_operands | lite_fix2/py2 |
| r2_tx_totals | i1/timing.py:76 | `or key in n.evidence.totals` → delete | i1.test_lite_fix2.Evidence.test_operands | lite_fix2/py2 |
| r2_peer_seal | i1/evidence.py:547 | `or peer[0] not in n.seals` → delete | i1.test_lite_fix2.Evidence.test_reset_join | lite_fix2/py2 |
| r2_peer_issued | i1/evidence.py:547 | `or proof[0]>at` → delete | i1.test_lite_fix2.Evidence.test_reset_join | lite_fix2/py2 |
| r2_future_denial | i1/evidence.py:514 | `all(t+n.ctx.t0_us<=x["actual"] for t,_ in events)` → `True` | i1.test_lite_fix2.Evidence.test_batch | lite_fix2/py2 |
| r2_poll_identity | i1/evidence.py:157 | `self.bad_jobs.add(key)` → `pass` | i1.test_lite_fix2.Evidence.test_batch | lite_fix2/py2 |
| r2_crossing | i1/evidence.py:166 | `first<a+1000000` → `at<a+1000000` | i1.test_lite_fix2.Evidence.test_batch | lite_fix2/py2 |

## R3 additional sites

| ID | Source | Single edit | Failing assertion | Batch |
|---|---|---|---|---|
| r3_qualification_wall | i1/lite.py:89 | `wall_us=guard.WALL_US` → `wall_us=guard.WALL_US+PRESTART_US` | i1.test_guard.Lifetime.test_qualification_wall | lite_qband/py |
| r3_slot_kind | i1/lite.py:294 | `limits(SLOTS[slot][0])` → `limits("smoke")` | i1.test_guard.Lifetime.test_launcher_reap | lite_fix3/py |
| r3_prestart_budget | i1/lite.py:26 | `PRESTART_US = 10_000_000` → `PRESTART_US = 11_000_000` | i1.test_guard.Lifetime.test_prestart_overrun | lite_fix3/py |
| r3_prestart_wall | i1/lite.py:295 | `PRESTART_US + schedule` → `schedule` | i1.test_guard.Lifetime.test_launcher_reap | lite_fix3/py |
| r3_lead_wall | i1/lite.py:295 | `schedule["lead_us"] +` → delete | i1.test_guard.Lifetime.test_launcher_reap | lite_fix3/py |
| r3_reap_wall | i1/lite.py:295 | `schedule["reap_us"]` → `schedule["watchdog_us"]` | i1.test_guard.Lifetime.test_launcher_reap | lite_fix3/py |
| r3_teardown_wall | i1/lite.py:295 | `+ TEARDOWN_US` → delete | i1.test_guard.Lifetime.test_launcher_reap | lite_fix3/py |
| r3_launch_wall | i1/lite.py:297 | `wall_us=wall,` → `wall_us=guard.WALL_US,` | i1.test_guard.Lifetime.test_launch_overrun | lite_fix3/py |
| r3_launch_prestart | i1/lite.py:297 | `prestart_us=PRESTART_US` → `prestart_us=wall` | i1.test_guard.Lifetime.test_prestart_overrun | lite_fix3/py |
| r3_preflight_stamp | i1/lite.py:314 | `preflight(root,{}) start = now()` → `start = now() preflight(root,{})` | i1.test_guard.Lifetime.test_prestart_overrun | lite_fix3/py |
| r3_prestart_gate | i1/lite.py:316 | `if not setup.record(start):` → `if False:` | i1.test_guard.Lifetime.test_prestart_overrun | lite_fix3/py |
| r3_prestart_status | i1/lite.py:316 | `if not setup.record(start): return 1` → `if not setup.record(start): return 0` | i1.test_guard.Lifetime.test_prestart_overrun | lite_fix3/py |
| r3_explicit_wall | i1/guard.py:128 | `*,wall_us,prestart_us=None` → `*,wall_us=WALL_US,prestart_us=None` | i1.test_guard.Lifetime.test_qualification_wall | lite_fix3/py |
| r3_absolute_wall | i1/guard.py:136 | `deadline=start+wall_us` → `deadline=start+WALL_US` | i1.test_guard.Lifetime.test_launch_overrun | lite_fix3/py |
| r3_absolute_prestart | i1/guard.py:137 | `start+prestart_us` → `deadline` | i1.test_guard.Lifetime.test_prestart_overrun | lite_fix3/py |
| r3_setup_path | i1/guard.py:137 | `path.with_suffix(".setup")` → `path.with_suffix(".missing")` | i1.test_guard.Lifetime.test_prestart_overrun | lite_fix3/py |
| r3_setup_boundary | i1/guard.py:67 | `at <= self.deadline` → `at < self.deadline` | i1.test_guard.Lifetime.test_launcher_reap | lite_fix3/py |
| r3_setup_decision | i1/guard.py:70 | `return ready` → `return True` | i1.test_guard.Lifetime.test_prestart_overrun | lite_fix3/py |
| r3_setup_record | i1/guard.py:68 | `immutable(self.path, dict(slot=self.slot, guard_start=self.start,…` → `pass` | i1.test_guard.Lifetime.test_prestart_overrun | lite_fix3/py |
| r3_setup_label | i1/guard.py:69 | `if ready else "setup failure"` → `if ready else "prepared"` | i1.test_guard.Lifetime.test_prestart_overrun | lite_fix3/py |
| r3_setup_time | i1/guard.py:69 | `at=at, label=` → `at=self.start, label=` | i1.test_guard.Lifetime.test_prestart_overrun | lite_fix3/py |
| r3_setup_slot | i1/guard.py:68 | `slot=self.slot` → `slot="direct"` | i1.test_guard.Lifetime.test_prestart_overrun | lite_fix3/py |
| r3_setup_exclusive | i1/guard.py:67 | `ready = at <= self.deadline` → `ready = at <= self.deadline if self.path.exists(): return ready` | i1.test_guard.Lifetime.test_stalled_prestart | lite_fix3/py |
| r3_supervisor_gate | i1/guard.py:147 | `path.with_suffix(".end"),prestart))` → `path.with_suffix(".end"),Prestart(path.with_suffix(".setup"),acti…` | i1.test_guard.Lifetime.test_stalled_prestart | lite_fix3/py |
| r3_worker_gate | i1/guard.py:106 | `code=work(prestart)` → `code=work(Prestart(prestart.path,prestart.slot,prestart.start,dea…` | i1.test_guard.Lifetime.test_prestart_overrun | lite_fix3/py |
| r3_watch_gate | i1/guard.py:118 | `watch(parent,worker,deadline,prestart) finally:` → `watch(parent,worker,deadline,None) finally:` | i1.test_guard.Lifetime.test_stalled_prestart | lite_fix3/py |
| r3_watch_expiry | i1/guard.py:79 | `(at := now()) > prestart.deadline` → `(at := now()) > deadline` | i1.test_guard.Lifetime.test_stalled_prestart | lite_fix3/py |
| r3_watch_record | i1/guard.py:81 | `prestart.record(at)` → `pass` | i1.test_guard.Lifetime.test_stalled_prestart | lite_fix3/py |
| r3_watch_timeout | i1/guard.py:85 | `return "pre-start timeout",None` → `return "deadline",None` | i1.test_guard.Lifetime.test_stalled_prestart | lite_fix3/py |
| r3_watch_decided | i1/guard.py:83 | `prestart = None # Worker already decided, including a normal late…` → `return "pre-start timeout",None` | i1.test_guard.Lifetime.test_launch_overrun | lite_fix3/py |

## v3.3 additional sites

| ID | Source | Single edit | Failing assertion | Batch |
|---|---|---|---|---|
| qb_scope_file | i1/lite.py:57 | `band.SCOPE,` → delete | i1.test_qband.Host.test_scope_pin | lite_qband/py |
| qb_driver_pin | i1/lite.py:57 | `REPO/"i1/lite_qband.py",` → delete | i1.test_qband.Host.test_scope_pin | lite_qband/py |
| qb_eligible | i1/lite.py:64 | `band.eligibility(root, expected)` → `pass` | i1.test_qband.Band.test_binding | lite_qband/py |
| qb_scope_hash | i1/lite_qband.py:40 | `expected[str(SCOPE)] == SCOPE_SHA` → `True` | i1.test_qband.Band.test_binding | lite_qband/py |
| qb_same_proxy | i1/lite_qband.py:46 | `fixed(result["pin"]) == fixed(expected)` → `True` | i1.test_qband.Band.test_binding | lite_qband/py |
| qb_prior | i1/lite_qband.py:46 | `result["passed"] is False` → `True` | i1.test_qband.Band.test_review | lite_qband/py |
| qb_history | i1/lite_qband.py:36 | `digest(encode(prior)) == HISTORY` → `True` | i1.test_qband.Band.test_binding | lite_qband/py |
| qb_history_gate | i1/lite_entry.py:81 | `band.check_history(records)` → `pass` | i1.test_qband.Band.test_binding | lite_qband/py |
| qb_direct | i1/lite_entry.py:54 | `band.BASE if root == band.ROOT and slot == "direct" else identity` → `identity` | i1.test_qband.Band.test_binding | lite_qband/py |
| qb_new_series | i1/lite_entry.py:96 | `expected["identity"] = band.BASE` → `pass` | i1.test_qband.Band.test_wall | lite_qband/py |
| qb_no_direct | i1/lite_entry.py:95 | `action != "direct" and` → delete | i1.test_qband.Band.test_review | lite_qband/py |
| qb_exact_build | i1/lite_qband.py:27 | `digest(encode(old)) == BASE` → `True` | i1.test_qband.Band.test_binding | lite_qband/py |
| qb_fixed | i1/lite_qband.py:30 | `fixed(build) == fixed(old)` → `True` | i1.test_qband.Band.test_binding | lite_qband/py |
| qb_suite_inputs | i1/lite.py:102 | `band.check_build(root, build)` → `pass` | i1.test_qband.Band.test_build_gate | lite_qband/py |
| qb_entry_inputs | i1/lite.py:309 | `band.check_build(root, build)` → `pass` | i1.test_qband.Band.test_build_gate | lite_qband/py |
| qb_active_build | i1/lite_entry.py:79 | `load(path/"protocol.json")["identity"] == identity` → `True` | i1.test_qband.Band.test_review | lite_qband/py |
| qb_register_limit | i1/lite_entry.py:72 | `3 if root == band.ROOT else 2` → `2` | i1.test_qband.Band.test_review | lite_qband/py |
| qb_no_four | i1/lite_entry.py:74 | `index<=limit` → `True` | i1.test_qband.Band.test_budget | lite_qband/py |
| qb_once | i1/lite.py:66 | `if not path.exists(): return 3` → `if not path.exists(): return 4` | i1.test_qband.Band.test_binding | lite_qband/py |
| qb_sealed_pin | i1/lite.py:69 | `result["pin"] == expected and result["passed"] is True` → `result["passed"] is True` | i1.test_qband.Band.test_tamper | lite_qband/py |
| qb_stage_set | i1/lite.py:125 | `tuple(suite.STAGES) == entry.STAGES` → `True` | i1.test_qband.Band.test_isolation | lite_qband/py |
| qb_root_limit | i1/lite_entry.py:72 | `3 if root == band.ROOT else 2` → `3` | i1.test_qband.Band.test_isolation | lite_qband/py |
| qb_lost_child | i1/lite.py:145 | `except ChildProcessError: raise` → `except ChildProcessError: results[name] = dict(verdict="fail")` | i1.test_qband.Band.test_unclean | lite_qband/py |
| qb_suite_build | i1/lite.py:128 | `pin=expected, identity=identity` → `pin=expected, identity=None` | i1.test_qband.Band.test_wall | lite_qband/py |
| qb_protocol_scope | i1/lite.py:130 | `scope=band.SCOPE_SHA` → `scope=None` | i1.test_qband.Band.test_wall | lite_qband/py |
| qb_suite_host | i1/lite.py:130 | `host=band.host()` → `host={}` | i1.test_qband.Band.test_wall | lite_qband/py |
| qb_all_stages | i1/lite.py:132 | `for name in entry.STAGES:` → `for name in entry.STAGES[:-1]:` | i1.test_qband.Band.test_failures | lite_qband/py |
| qb_before | i1/lite.py:133 | `guard.clear(guard.PORTS)` → `pass` | i1.test_qband.Band.test_wall | lite_qband/py |
| qb_after | i1/lite.py:150 | `guard.clear(guard.PORTS)` → `pass` | i1.test_qband.Band.test_wall | lite_qband/py |
| qb_stage | i1/lite.py:137 | `suite.stage(name)` → `pass` | i1.test_qband.Band.test_wall | lite_qband/py |
| qb_delay_only | i1/lite.py:140 | `str(exc) != "delay tolerance"` → `False` | i1.test_qband.Band.test_failures | lite_qband/py |
| qb_recover | i1/lite.py:142 | `recover = True` → `recover = False` | i1.test_qband.Band.test_edges | lite_qband/py |
| qb_stage_band | i1/lite.py:143 | `banded=True,recover=recover` → `banded=False,recover=recover` | i1.test_qband.Band.test_edges | lite_qband/py |
| qb_on_error | i1/lite.py:148 | `dict(verdict="fail", error=` → `dict(verdict="pass", error=` | i1.test_qband.Band.test_failures | lite_qband/py |
| qb_continue | i1/lite.py:147 | `except Exception as exc: results[name]` → `except Exception as exc: break results[name]` | i1.test_qband.Band.test_failures | lite_qband/py |
| qb_individual | i1/lite.py:151 | `immutable(path/(name+".result.json"), results[name])` → `pass` | i1.test_qband.Band.test_wall | lite_qband/py |
| qb_list | i1/lite.py:157 | `stages=list(results)` → `stages=[]` | i1.test_qband.Band.test_wall | lite_qband/py |
| qb_results | i1/lite.py:158 | `stage_results=results` → `stage_results={}` | i1.test_qband.Band.test_wall | lite_qband/py |
| qb_verdict | i1/lite.py:152 | `decision = band.decision(results)` → `decision = band.decision({})` | i1.test_qband.Band.test_edges | lite_qband/py |
| qb_wall | i1/lite.py:154 | `0 < elapsed < guard.WALL_US` → `0 < elapsed <= guard.WALL_US` | i1.test_qband.Band.test_wall | lite_qband/py |
| qb_exit | i1/lite.py:160 | `return 0 if decision["passed"] else 1` → `return 0` | i1.test_qband.Band.test_wall | lite_qband/py |
| qb_delay_replay | i1/lite_entry.py:207 | `verified,banded=banded)` → `verified,banded=False)` | i1.test_qband.Band.test_edges | lite_qband/py |
| qb_save | i1/lite_entry.py:211 | `link.save(d/"checks.json", verified)` → `pass` | i1.test_qband.Band.test_edges | lite_qband/py |
| qb_length | i1/lite_qband.py:54 | `len(down) == len(up) == 30` → `len(down)+len(up) == 60` | i1.test_qband.Band.test_grades | lite_qband/py |
| qb_combined | i1/lite_qband.py:55 | `delays = down + up` → `delays = down + down` | i1.test_qband.Band.test_edges | lite_qband/py |
| qb_strict | i1/lite_qband.py:56 | `x > 11_000` → `x >= 11_000` | i1.test_qband.Band.test_edges | lite_qband/py |
| qb_strict_next | i1/lite_qband.py:56 | `x > 11_000` → `x > 11_001` | i1.test_qband.Band.test_edges | lite_qband/py |
| qb_ceiling | i1/lite_qband.py:57 | `max(delays) > 12_000` → `max(delays) >= 12_000` | i1.test_qband.Band.test_edges | lite_qband/py |
| qb_ceiling_next | i1/lite_qband.py:57 | `max(delays) > 12_000` → `max(delays) > 12_001` | i1.test_qband.Band.test_edges | lite_qband/py |
| qb_two | i1/lite_qband.py:57 | `len(late) > 2` → `len(late) >= 2` | i1.test_qband.Band.test_edges | lite_qband/py |
| qb_floor | i1/lite_qband.py:57 | `min(delays) < 9_000` → `False` | i1.test_qband.Band.test_grades | lite_qband/py |
| qb_floor_equal | i1/lite_qband.py:57 | `min(delays) < 9_000` → `min(delays) <= 9_000` | i1.test_qband.Band.test_grades | lite_qband/py |
| qb_three | i1/lite_qband.py:57 | `len(late) > 2` → `len(late) > 3` | i1.test_qband.Band.test_edges | lite_qband/py |
| qb_label | i1/lite_qband.py:60 | `LIMITED if late else "pass"` → `"pass"` | i1.test_qband.Band.test_edges | lite_qband/py |
| qb_all | i1/lite_qband.py:66 | `set(results) == set(STAGES) and all(results[k]["verdict"] == "pas…` → `all(v["verdict"] == "pass" for v in results.values())` | i1.test_qband.Band.test_grades | lite_qband/py |
| qb_others | i1/lite_qband.py:66 | `all(results[k]["verdict"] == "pass" for k in STAGES[1:])` → `True` | i1.test_qband.Band.test_grades | lite_qband/py |
| qb_accepted | i1/lite_qband.py:69 | `passed=verdict != "fail"` → `passed=verdict == "pass"` | i1.test_qband.Band.test_edges | lite_qband/py |
| qb_limitation | i1/lite_qband.py:70 | `LIMITATION if verdict == LIMITED else None` → `None` | i1.test_qband.Band.test_edges | lite_qband/py |
| qb_adoption | i1/lite_qband.py:69 | `note=NOTE,` → `note="",` | i1.test_qband.Band.test_wall | lite_qband/py |
| qb_replay | i1/lite.py:71 | `entry.verify_stages(path,result,expected,suite,link,banded=True)` → `pass` | i1.test_qband.Band.test_tamper | lite_qband/py |
| qb_stage_grades | i1/lite_entry.py:227 | `result["stage_results"] == grades` → `True` | i1.test_qband.Band.test_tamper | lite_qband/py |
| qb_stage_files | i1/lite_entry.py:228 | `all(load(path/(s+".result.json")) == grades[s] for s in STAGES)` → `True` | i1.test_qband.Band.test_tamper | lite_qband/py |
| qb_derived | i1/lite_entry.py:230 | `all(result[k] == v for k,v in decision.items())` → `True` | i1.test_qband.Band.test_tamper | lite_qband/py |
| qb_no_forgery | i1/lite_entry.py:230 | `decision["passed"] and all(result[k] == v for k,v in decision.ite…` → `True` | i1.test_qband.Band.test_forged_pass | lite_qband/py |
| qb_shape_record | i1/lite.py:310 | `extra = entry.shaped_record(root)` → `extra = {}` | i1.test_qband.Band.test_shaped | lite_qband/py |
| qb_shape_host | i1/lite.py:313 | `extra["host"] = band.host()` → `pass` | i1.test_qband.Band.test_shaped | lite_qband/py |
| qb_reservation | i1/lite.py:322 | `pin=identity, **extra` → `pin=identity` | i1.test_qband.Band.test_shaped | lite_qband/py |
| qb_shape_notice | i1/lite.py:328 | `print(extra["qualification"], flush=True)` → `pass` | i1.test_qband.Band.test_shaped | lite_qband/py |
| qb_manifest | i1/lite.py:337 | `argv=sys.argv, **extra` → `argv=sys.argv` | i1.test_qband.Band.test_shaped | lite_qband/py |
| qb_classification | i1/lite.py:200 | `**entry.retained(root,run)` → `**{}` | i1.test_qband.Band.test_shaped | lite_qband/py |
| qb_processes | i1/lite.py:412 | `cause=="barrier timeout", **extra` → `cause=="barrier timeout"` | i1.test_qband.Band.test_shaped | lite_qband/py |
| qb_outcome | i1/lite_entry.py:242 | `outcome=sha(path)` → `outcome=None` | i1.test_qband.Band.test_reduction | lite_qband/py |
| qb_shape_text | i1/lite_entry.py:243 | `limitation=result["limitation"]` → `limitation=None` | i1.test_qband.Band.test_reduction | lite_qband/py |
| qb_record | i1/lite_reduce.py:30 | `dict(fields, **entry.retained(root,run))` → `fields` | i1.test_qband.Band.test_reduction | lite_qband/py |
| qb_export | i1/lite_reduce.py:237 | `result.update(entry.retained(root,run))` → `pass` | i1.test_qband.Band.test_reduction | lite_qband/py |
| qb_print | i1/lite_reduce.py:287 | `print(result["qualification"])` → `pass` | i1.test_qband.Band.test_reduction | lite_qband/py |
| qb_cpu | i1/lite_qband.py:85 | `int(fields[11])+int(fields[12])` → `int(fields[11])` | i1.test_qband.Host.test_snapshot | lite_qband/py |
| qb_pid | i1/lite_qband.py:85 | `int(fields[19])` → `0` | i1.test_qband.Host.test_snapshot | lite_qband/py |
| qb_self | i1/lite_qband.py:79 | `pid == os.getpid()` → `False` | i1.test_qband.Host.test_snapshot | lite_qband/py |
| qb_busy | i1/lite_qband.py:99 | `cpu-before[key][1]` → `cpu` | i1.test_qband.Host.test_sample | lite_qband/py |
| qb_interval | i1/lite_qband.py:94 | `time.sleep(.45)` → `time.sleep(.05)` | i1.test_qband.Host.test_sample | lite_qband/py |
| qb_load | i1/lite_qband.py:102 | `round(x*1000)` → `round(x)` | i1.test_qband.Host.test_sample | lite_qband/py |

## v3.3 egress mutations

| ID | Source | Single edit | Failing assertion | Batch |
|---|---|---|---|---|
| ts_post_send | i1/lite_entry.py:161 | `event["service_us"]+link.DELAY` → `event["sent_us"]` | i1.test_qband.Egress.test_post_send | lite_tsfix/py |
| ts_service | i1/lite_entry.py:161 | `event["service_us"]+link.DELAY` → `event["received_us"]+link.DELAY` | i1.test_qband.Egress.test_early | lite_tsfix/py |
| ts_delay | i1/lite_entry.py:161 | `event["service_us"]+link.DELAY` → `event["service_us"]` | i1.test_qband.Egress.test_early | lite_tsfix/py |
| ts_boundary | i1/lite_entry.py:164 | `r[3]>=due` → `r[3]>due` | i1.test_qband.Egress.test_due | lite_tsfix/py |
| ts_fifo | i1/lite_entry.py:163 | `[r[0] for r in got]` → `sorted(r[0] for r in got)` | i1.test_qband.Egress.test_sequence | lite_tsfix/py |
| ts_duplicate | i1/lite_entry.py:163 | `[r[0] for r in got]` → `list(dict.fromkeys(r[0] for r in got))` | i1.test_qband.Egress.test_sequence | lite_tsfix/py |
| ts_missing | i1/lite_entry.py:163 | `[j for j,_ in retained]` → `[j for j,_ in retained[:len(got)]]` | i1.test_qband.Egress.test_sequence | lite_tsfix/py |
| ts_drop | i1/lite_entry.py:163 | `[r[0] for r in got]` → `[r[0] for r in got[:len(retained)]]` | i1.test_qband.Egress.test_drop | lite_tsfix/py |

<!-- I2 generated hook inventory -->

## I2 readiness hooks

Retained 756 historical I1 sites. The 1678 I2 edits below require fresh controls at integration. No historical kill establishes a current pass.

Run `python -B -m i2.hook_merge --check` after preparing the pinned dependency. Run named Python IDs with `python -I -B i1/hooks.py NEW_DIRECTORY ID ...`. The JSON register carries the complete dependency table.

| ID | Owner | Site | Class | Assertion |
|---|---|---|---|---|
| `int2a_availability` | INT2A | i2/capture/integrate.py:95 | engineering_acceptance | `i2.tests.integration.test_capture_bridge.CaptureBridge.test_availability` |
| `int2a_burst` | INT2A | i2/integration.py:145 | engineering_acceptance | `i2.tests.integration.test_capture_bridge.CaptureBridge.test_burst` |
| `int2a_caps` | INT2A | i2/capture/storage.py:32 | engineering_acceptance | `i2.tests.integration.test_link.Bridge.test_caps` |
| `int2a_carrier` | INT2A | i2/integration.py:127 | engineering_acceptance | `i2.tests.integration.test_link.Bridge.test_carrier` |
| `int2a_closed` | INT2A | i2/capture/integrate.py:1313 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_reader_links` |
| `int2a_cost` | INT2A | i2/integration.py:296 | engineering_acceptance | `i2.tests.integration.test_accounting.Accounting.test_cost` |
| `int2a_cut` | INT2A | i2/capture/integrate.py:1031 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_coverage` |
| `int2a_denial` | INT2A | i2/integration.py:173 | engineering_acceptance | `i2.tests.integration.test_capture_bridge.CaptureBridge.test_meter` |
| `int2a_fifo` | INT2A | i2/capture/integrate.py:900 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_raw_joins` |
| `int2a_first` | INT2A | i2/integration.py:390 | engineering_acceptance | `i2.tests.integration.test_accounting.Accounting.test_first` |
| `int2a_handoff` | INT2A | i2/capture/integrate.py:1248 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_raw_joins` |
| `int2a_ingress` | INT2A | moq-transport/src/session/wiring.rs:721 | engineering_acceptance | `integrated::tests::all_arms` |
| `int2a_io_join` | INT2A | i2/capture/integrate.py:1310 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_reader_links` |
| `int2a_leases` | INT2A | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:261 | engineering_acceptance | `integrated::tests::all_arms` |
| `int2a_lookup` | INT2A | i2/capture/integrate.py:1339 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_reader_links` |
| `int2a_meter` | INT2A | i2/integration.py:181 | engineering_acceptance | `i2.tests.integration.test_capture_bridge.CaptureBridge.test_meter` |
| `int2a_monitor` | INT2A | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:456 | engineering_acceptance | `integrated::tests::all_arms` |
| `int2a_owner` | INT2A | i2/capture/integrate.py:1130 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_raw_joins` |
| `int2a_panel` | INT2A | i2/integration.py:274 | engineering_acceptance | `i2.tests.integration.test_accounting.Accounting.test_panel` |
| `int2a_physical` | INT2A | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:314 | engineering_acceptance | `integrated::tests::all_arms` |
| `int2a_prebind` | INT2A | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:276 | engineering_acceptance | `integrated::tests::all_arms` |
| `int2a_projection` | INT2A | i2/integration.py:232 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_analysis` |
| `int2a_proxy` | INT2A | i2/integration.py:74 | engineering_acceptance | `i2.tests.integration.test_link.Bridge.test_virtual_proxy` |
| `int2a_publication` | INT2A | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:313 | engineering_acceptance | `integrated::tests::all_arms` |
| `int2a_reader` | INT2A | i2/capture/integrate.py:772 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_raw_joins` |
| `int2a_removal` | INT2A | i2/capture/integrate.py:1262 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_raw_joins` |
| `int2a_replay` | INT2A | i2/replay/work.py:394 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_owners` |
| `int2a_report_fifo` | INT2A | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:124 | engineering_acceptance | `integrated::tests::all_arms` |
| `int2a_report_id` | INT2A | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:110 | engineering_acceptance | `integrated::tests::all_arms` |
| `int2a_report_join` | INT2A | skew-moq-spike/src/bin/i1_role/integrated/data.rs:51 | engineering_acceptance | `integrated::tests::all_arms` |
| `int2a_setup` | INT2A | i2/capture/integrate.py:1304 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_reader_links` |
| `int2a_socket` | INT2A | i2/integration.py:110 | engineering_acceptance | `i2.tests.integration.test_capture_bridge.CaptureBridge.test_socket` |
| `int2a_span` | INT2A | i2/capture/integrate.py:1336 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_reader_links` |
| `int2a_sub_job` | INT2A | i2/capture/integrate.py:1257 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_raw_joins` |
| `int2a_terminal` | INT2A | i2/capture/integrate.py:1329 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_reader_links` |
| `int2a_tick` | INT2A | skew-moq-spike/src/bin/i1_role/integrated/data.rs:82 | engineering_acceptance | `integrated::tests::all_arms` |
| `int2a_validator` | INT2A | i2/capture/integrate.py:1317 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_reader_links` |
| `int2a_visible` | INT2A | i2/capture/integrate.py:1344 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_reader_links` |
| `intfix2_anchor` | INT_FIX2 | moq-transport/src/i1/dispatch/relay.rs:202 | engineering_acceptance | `integrated::tests::all_arms` |
| `intfix2_append` | INT_FIX2 | i2/replay/meter.py:198 | engineering_acceptance | `i2.tests.replay.test_meter.Meter.test_append_race` |
| `intfix2_aux` | INT_FIX2 | i2/capture/loss.py:68 | engineering_acceptance | `i2.tests.integration.test_recorder.Recorder.test_auxiliary` |
| `intfix2_cached` | INT_FIX2 | moq-transport/src/i1/dispatch/choice.rs:169 | engineering_acceptance | `integrated::tests::all_arms` |
| `intfix2_codec` | INT_FIX2 | moq-transport/src/i1/queue.rs:39 | engineering_acceptance | `lossless_frames` |
| `intfix2_control` | INT_FIX2 | i2/capture/integrate.py:346 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_unpaired_response` |
| `intfix2_fan_in` | INT_FIX2 | i2/capture/burst.py:67 | engineering_acceptance | `i2.tests.integration.test_recorder.Recorder.test_bounds` |
| `intfix2_fifo` | INT_FIX2 | i2/capture/integrate.py:166 | engineering_acceptance | `i2.tests.integration.test_capture_bridge.CaptureBridge.test_control_prefixes` |
| `intfix2_flight` | INT_FIX2 | i2/capture/burst.py:64 | engineering_acceptance | `i2.tests.integration.test_recorder.Recorder.test_role_envelopes` |
| `intfix2_hold` | INT_FIX2 | i2/replay/loss.py:18 | engineering_acceptance | `i2.tests.integration.test_recorder.Recorder.test_local` |
| `intfix2_loss_clock` | INT_FIX2 | moq-transport/src/i1/record.rs:186 | engineering_acceptance | `w4_stalled` |
| `intfix2_lower` | INT_FIX2 | moq-transport/src/session/wiring/sub/relay.rs:214 | engineering_acceptance | `metered_reentry` |
| `intfix2_monitor` | INT_FIX2 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:225 | engineering_acceptance | `integrated::tests::all_arms` |
| `intfix2_owner` | INT_FIX2 | i2/capture/integrate.py:1179 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_retiring_monitor` |
| `intfix2_poll_ref` | INT_FIX2 | i2/replay/meter.py:207 | engineering_acceptance | `i2.tests.replay.test_meter.Meter.test_append_race` |
| `intfix2_poll_totals` | INT_FIX2 | i2/capture/burst.py:85 | engineering_acceptance | `i2.tests.integration.test_recorder.Recorder.test_bounds` |
| `intfix2_proxy` | INT_FIX2 | skew-moq-spike/src/bin/i2_proxy/link.rs:110 | engineering_acceptance | `sticky_proxy_loss` |
| `intfix2_reader` | INT_FIX2 | i2/capture/integrate.py:180 | engineering_acceptance | `i2.tests.integration.test_capture_bridge.CaptureBridge.test_overlap` |
| `intfix2_retirement` | INT_FIX2 | moq-transport/src/session/wiring/sub/mod.rs:256 | engineering_acceptance | `maximum_churn` |
| `intfix2_scope` | INT_FIX2 | i2/capture/loss.py:34 | engineering_acceptance | `i2.tests.integration.test_recorder.Recorder.test_local` |
| `intfix2_suffix_count` | INT_FIX2 | i2/capture/storage.py:194 | engineering_acceptance | `i2.tests.integration.test_recorder.Recorder.test_local` |
| `intfix2_terminal` | INT_FIX2 | i2/replay/timing.py:148 | engineering_acceptance | `i2.tests.replay.test_join.Joined.test_terminal_without_index` |
| `intfix2_tick` | INT_FIX2 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:265 | engineering_acceptance | `integrated::tests::all_arms` |
| `intfix3_child` | INT_FIX3 | i2/capture/integrate.py:1223 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_sub_integrity` |
| `intfix3_closed` | INT_FIX3 | i2/capture/integrate.py:911 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_native_ingress` |
| `intfix3_cohort` | INT_FIX3 | i2/replay/work.py:349 | engineering_acceptance | `i2.tests.integration.test_final.Final.test_reverse` |
| `intfix3_cut` | INT_FIX3 | i2/validity/__init__.py:229 | engineering_acceptance | `i2.tests.integration.test_final.Final.test_tail` |
| `intfix3_dilution` | INT_FIX3 | i2/replay/link.py:104 | engineering_acceptance | `i2.tests.integration.test_final.Final.test_tail` |
| `intfix3_empty_unknown` | INT_FIX3 | i2/cursor.py:166 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_unknown_release` |
| `intfix3_eof_pack` | INT_FIX3 | i2/capture/burst.py:28 | engineering_acceptance | `i2.tests.integration.test_recorder.Recorder.test_terminal_pack` |
| `intfix3_generator` | INT_FIX3 | skew-moq-spike/src/bin/i1_role/media.rs:31 | engineering_acceptance | `cancelled_generator_is_collected` |
| `intfix3_history` | INT_FIX3 | i2/validity/__init__.py:340 | engineering_acceptance | `i2.tests.integration.test_final.Final.test_history` |
| `intfix3_join_reason` | INT_FIX3 | i2/replay/sub.py:431 | engineering_acceptance | `i2.tests.integration.test_final.Final.test_join_reason` |
| `intfix3_leases` | INT_FIX3 | i2/capture/integrate.py:1220 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_sub_integrity` |
| `intfix3_loss_replay` | INT_FIX3 | i2/integration.py:234 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_production_prefix` |
| `intfix3_offer` | INT_FIX3 | i2/capture/integrate.py:528 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_sub_integrity` |
| `intfix3_ordinal` | INT_FIX3 | moq-transport/src/session/wiring/sub/relay.rs:174 | engineering_acceptance | `queued_fence_ordinals` |
| `intfix3_permission` | INT_FIX3 | i2/capture/integrate.py:1205 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_sub_integrity` |
| `intfix3_progress` | INT_FIX3 | i2/analysis/cost.py:382 | engineering_acceptance | `i2.tests.integration.test_final.Final.test_control_bins` |
| `intfix3_publication` | INT_FIX3 | i2/capture/integrate.py:506 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_sub_integrity` |
| `intfix3_reset` | INT_FIX3 | i2/replay/work.py:113 | engineering_acceptance | `i2.tests.integration.test_final.Final.test_reset` |
| `intfix3_span` | INT_FIX3 | moq-transport/src/i1/queue.rs:177 | engineering_acceptance | `combined_shutdown` |
| `intfix3_span_price` | INT_FIX3 | i2/capture/burst.py:94 | engineering_acceptance | `i2.tests.integration.test_recorder.Recorder.test_bounds` |
| `intfix3_span_roster` | INT_FIX3 | i2/capture/storage.py:119 | engineering_acceptance | `i2.tests.integration.test_capture_bridge.CaptureBridge.test_burst` |
| `intfix3_stops` | INT_FIX3 | i2/capture/integrate.py:1233 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_sub_integrity` |
| `intfix3_terminal` | INT_FIX3 | i2/capture/integrate.py:399 | engineering_acceptance | `i2.tests.integration.test_final.Final.test_control_bins` |
| `intfix3_treatment` | INT_FIX3 | i2/integration.py:216 | engineering_acceptance | `i2.tests.integration.test_recorder.Recorder.test_local` |
| `intfix3_typed` | INT_FIX3 | moq-transport/src/session/wiring/sub/relay.rs:418 | engineering_acceptance | `queued_fence_ordinals` |
| `intfix3_wait` | INT_FIX3 | i2/replay/work.py:212 | engineering_acceptance | `i2.tests.integration.test_final.Final.test_wait` |
| `intfix3_writer_role` | INT_FIX3 | i2/replay/meter.py:41 | engineering_acceptance | `i2.tests.integration.test_final.Final.test_closing` |
| `intfix3_writers` | INT_FIX3 | i2/replay/meter.py:41 | engineering_acceptance | `i2.tests.integration.test_final.Final.test_closing` |
| `intfix4_credit` | INT_FIX4 | i2/capture/native.py:52 | engineering_acceptance | `i2.tests.integration.test_selective.Selective.test_prefixes` |
| `intfix4_owner` | INT_FIX4 | i2/capture/integrate.py:1120 | engineering_acceptance | `i2.tests.integration.test_selective.Selective.test_broken_inventory` |
| `intfix4_pair` | INT_FIX4 | i2/capture/survivors.py:27 | engineering_acceptance | `i2.tests.integration.test_selective.Selective.test_failed_pair` |
| `intfix4_pending` | INT_FIX4 | i2/capture/prefixes.py:63 | engineering_acceptance | `i2.tests.integration.test_selective.Selective.test_prefixes` |
| `intfix4_rewind` | INT_FIX4 | i2/capture/prefixes.py:24 | engineering_acceptance | `i2.tests.integration.test_selective.Selective.test_prefixes` |
| `intfix4_shadow` | INT_FIX4 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:249 | engineering_acceptance | `late_shadow_recheck` |
| `intfix_answers` | INT_FIX1 | i2/capture/integrate.py:1193 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_omissions` |
| `intfix_attestation` | INT_FIX1 | i2/replay/__init__.py:223 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_cut_inventory` |
| `intfix_batch` | INT_FIX1 | i2/capture/storage.py:71 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_simultaneous` |
| `intfix_bin` | INT_FIX1 | i2/analysis/cost.py:250 | engineering_acceptance | `i2.tests.integration.test_accounting.Accounting.test_cost` |
| `intfix_cap` | INT_FIX1 | i2/capture/storage.py:39 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_quota` |
| `intfix_checks` | INT_FIX1 | i2/integration.py:263 | engineering_acceptance | `i2.tests.integration.test_accounting.Accounting.test_first` |
| `intfix_count` | INT_FIX1 | i2/capture/integrate.py:1173 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_native_corruption` |
| `intfix_dequeued` | INT_FIX1 | i2/replay/work.py:247 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_queued_withdrawal` |
| `intfix_derive` | INT_FIX1 | i2/integration.py:357 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_analysis` |
| `intfix_direction` | INT_FIX1 | i2/integration.py:295 | engineering_acceptance | `i2.tests.integration.test_accounting.Accounting.test_cost` |
| `intfix_disposal` | INT_FIX1 | i2/capture/integrate.py:1075 | engineering_acceptance | `i2.tests.integration.test_capture_bridge.CaptureBridge.test_meter` |
| `intfix_dispose` | INT_FIX1 | i2/replay/work.py:385 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_queued_withdrawal` |
| `intfix_duration` | INT_FIX1 | i2/cursor.py:163 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_release_bounds` |
| `intfix_eligible` | INT_FIX1 | moq-transport/src/session/wiring/sub/relay.rs:147 | engineering_acceptance | `integrated::tests::all_arms` |
| `intfix_empty` | INT_FIX1 | i2/cursor.py:165 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_release_bounds` |
| `intfix_facts` | INT_FIX1 | i2/integration.py:392 | engineering_acceptance | `i2.tests.integration.test_accounting.Accounting.test_first` |
| `intfix_fifo_at` | INT_FIX1 | i2/capture/integrate.py:898 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_native_corruption` |
| `intfix_fifo_binding` | INT_FIX1 | i2/replay/work.py:298 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_terminal_stream` |
| `intfix_fifo_bytes` | INT_FIX1 | i2/capture/integrate.py:898 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_native_corruption` |
| `intfix_fifo_clock` | INT_FIX1 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:123 | engineering_acceptance | `integrated::tests::all_arms` |
| `intfix_fifo_order` | INT_FIX1 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:123 | engineering_acceptance | `integrated::tests::all_arms` |
| `intfix_generation` | INT_FIX1 | i2/replay/__init__.py:217 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_cut_inventory` |
| `intfix_grade` | INT_FIX1 | i2/integration.py:68 | engineering_acceptance | `i2.tests.integration.test_link.Bridge.test_virtual_proxy` |
| `intfix_handed` | INT_FIX1 | i2/capture/integrate.py:1242 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_omissions` |
| `intfix_history` | INT_FIX1 | i2/validity/__init__.py:338 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_setup` |
| `intfix_inventory` | INT_FIX1 | i2/capture/integrate.py:1207 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_omissions` |
| `intfix_isolate` | INT_FIX1 | i2/validity/__init__.py:273 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_proved_isolation` |
| `intfix_join_order` | INT_FIX1 | moq-transport/src/i1/dispatch/relay.rs:68 | engineering_acceptance | `integrated::tests::inclusive_catalogue_latch` |
| `intfix_latch` | INT_FIX1 | moq-transport/src/session/wiring/sub/relay.rs:305 | engineering_acceptance | `integrated::tests::inclusive_catalogue_latch` |
| `intfix_latch_count` | INT_FIX1 | i2/capture/integrate.py:1202 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_native_corruption` |
| `intfix_lease` | INT_FIX1 | i2/replay/work.py:245 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_queued_withdrawal` |
| `intfix_lock` | INT_FIX1 | moq-transport/src/session/wiring/output.rs:202 | engineering_acceptance | `tick_waits_for_meter_inside_admission` |
| `intfix_m6` | INT_FIX1 | i2/replay/meter.py:93 | engineering_acceptance | `i2.tests.replay.test_meter.Meter.test_m6` |
| `intfix_missing_charge` | INT_FIX1 | i2/replay/work.py:250 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_queued_withdrawal` |
| `intfix_observed` | INT_FIX1 | i2/link/suite.py:315 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_post_write_wall` |
| `intfix_overrun` | INT_FIX1 | i2/cursor.py:164 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_release_bounds` |
| `intfix_partial` | INT_FIX1 | i2/analysis/cost.py:386 | engineering_acceptance | `i2.tests.analysis.test_accounting.AccountingTest.test_control_targets` |
| `intfix_persistent` | INT_FIX1 | i2/capture/integrate.py:1190 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_omissions` |
| `intfix_physical_limit` | INT_FIX1 | moq-transport/src/session/wiring/output.rs:113 | engineering_acceptance | `persistent_visual_permission_after_meter_wait` |
| `intfix_physical_time` | INT_FIX1 | moq-transport/src/session/wiring/output.rs:175 | engineering_acceptance | `persistent_visual_permission_after_meter_wait` |
| `intfix_post_fence` | INT_FIX1 | i2/replay/work.py:385 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_queued_withdrawal` |
| `intfix_prerequisite` | INT_FIX1 | i2/capture/integrate.py:1200 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_omissions` |
| `intfix_queued` | INT_FIX1 | i2/replay/work.py:248 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_queued_withdrawal` |
| `intfix_raw_poll` | INT_FIX1 | moq-transport/src/session/wiring/output.rs:113 | engineering_acceptance | `revoked_writer_never_invokes_raw` |
| `intfix_registration` | INT_FIX1 | i2/validity/__init__.py:104 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_proved_isolation` |
| `intfix_requested` | INT_FIX1 | i2/capture/integrate.py:569 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_native_corruption` |
| `intfix_reservation` | INT_FIX1 | i2/capture/integrate.py:1210 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_omissions` |
| `intfix_reserve` | INT_FIX1 | i2/capture/storage.py:244 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_quota` |
| `intfix_response` | INT_FIX1 | i2/capture/integrate.py:461 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_reentry` |
| `intfix_retire` | INT_FIX1 | i2/capture/integrate.py:1192 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_omissions` |
| `intfix_revoke` | INT_FIX1 | i2/capture/integrate.py:119 | engineering_acceptance | `i2.tests.integration.test_capture_bridge.CaptureBridge.test_writer_end` |
| `intfix_sticky` | INT_FIX1 | i2/capture/storage.py:254 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_reservations` |
| `intfix_stream` | INT_FIX1 | i2/replay/work.py:287 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_terminal_stream` |
| `intfix_subbin` | INT_FIX1 | i2/analysis/cost.py:196 | engineering_acceptance | `i2.tests.integration.test_accounting.Accounting.test_cost` |
| `intfix_subscribe` | INT_FIX1 | i2/capture/integrate.py:86 | engineering_acceptance | `i2.tests.integration.test_capture_bridge.CaptureBridge.test_wire_options` |
| `intfix_suffix` | INT_FIX1 | i2/capture/integrate.py:708 | engineering_acceptance | `i2.tests.integration.test_capture_bridge.CaptureBridge.test_committed_suffix` |
| `intfix_target` | INT_FIX1 | i2/capture/integrate.py:84 | engineering_acceptance | `i2.tests.integration.test_capture_bridge.CaptureBridge.test_wire_options` |
| `intfix_terminal` | INT_FIX1 | i2/cursor.py:167 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_release_bounds` |
| `intfix_transfer` | INT_FIX1 | i2/replay/link.py:55 | engineering_acceptance | `i2.tests.integration.test_link.Bridge.test_virtual_proxy` |
| `intfix_wire` | INT_FIX1 | i2/capture/integrate.py:469 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_wire` |
| `intfix_wire_loss` | INT_FIX1 | i2/replay/sub.py:48 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_wire` |
| `intfix_withdrawal` | INT_FIX1 | moq-transport/src/session/wiring/output.rs:57 | engineering_acceptance | `sub_cancel_poll_orders` |
| `intfix_withdrawal_proof` | INT_FIX1 | i2/capture/receiver.py:179 | engineering_acceptance | `i2.tests.capture.test_capture.Withdrawal.test_partial` |
| `w1_absence` | W1 | i2/contracts/evidence.py:381 | endpoint_availability | `i2.tests.contract.test_contract.Contract.test_cut_and_settlement` |
| `w1_attribution` | W1 | i2/contracts/evidence.py:376 | endpoint_availability | `i2.tests.contract.test_contract.Contract.test_sub_and_shadow` |
| `w1_barrier` | W1 | i2/schema.py:92 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_evidence` |
| `w1_cadence` | W1 | i2/contracts/inputs.py:88 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_rules_and_profiles` |
| `w1_canonical` | W1 | i2/contracts/codec.py:45 | engineering_acceptance | `i2.tests.contract.test_contract.Contract.test_versions_and_fields` |
| `w1_conservation` | W1 | i2/contracts/evidence.py:99 | engineering_acceptance | `i2.tests.contract.test_contract.Contract.test_cut_and_settlement` |
| `w1_correction` | W1 | i2/contracts/evidence.py:395 | engineering_acceptance | `i2.tests.contract.test_contract.Contract.test_evidence` |
| `w1_coverage` | W1 | i2/contracts/evidence.py:62 | endpoint_availability | `i2.tests.contract.test_contract.Contract.test_evidence` |
| `w1_digest` | W1 | i2/schema.py:204 | engineering_acceptance | `i2.tests.contract.test_contract.Contract.test_seal` |
| `w1_domain_id` | W1 | i2/contracts/codec.py:50 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_ids` |
| `w1_drain` | W1 | i2/contracts/inputs.py:317 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_schedule` |
| `w1_high_water` | W1 | i2/contracts/wire.py:161 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_sub_and_shadow` |
| `w1_history` | W1 | i2/contracts/dispatch.py:130 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_evidence` |
| `w1_integer` | W1 | i2/contracts/codec.py:85 | engineering_acceptance | `i2.tests.contract.test_contract.Contract.test_versions_and_fields` |
| `w1_join` | W1 | i2/contracts/dispatch.py:214 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_evidence` |
| `w1_loss` | W1 | i2/schema.py:183 | engineering_acceptance | `i2.tests.contract.test_contract.Contract.test_seal` |
| `w1_producer` | W1 | i2/schema.py:91 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_versions_and_fields` |
| `w1_profiles` | W1 | i2/contracts/inputs.py:127 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_rules_and_profiles` |
| `w1_publish` | W1 | i2/contracts/inputs.py:228 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_bindings` |
| `w1_range` | W1 | i2/contracts/wire.py:194 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_sub_and_shadow` |
| `w1_raw` | W1 | i2/contracts/wire.py:256 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_cut_and_settlement` |
| `w1_run` | W1 | i2/schema.py:71 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_versions_and_fields` |
| `w1_schedule` | W1 | i2/contracts/inputs.py:300 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_schedule` |
| `w1_shadow` | W1 | i2/contracts/dispatch.py:157 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_sub_and_shadow` |
| `w1_slot` | W1 | i2/schema.py:73 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_versions_and_fields` |
| `w1_storage` | W1 | i2/contracts/evidence.py:162 | safety_stop | `i2.tests.contract.test_contract.Contract.test_evidence` |
| `w1_supplier` | W1 | i2/contracts/wire.py:321 | endpoint_availability | `i2.tests.contract.test_contract.Contract.test_sub_and_shadow` |
| `w1_tail` | W1 | i2/contracts/inputs.py:240 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_bindings` |
| `w1_versions` | W1 | i2/contracts/codec.py:89 | engineering_acceptance | `i2.tests.contract.test_contract.Contract.test_versions_and_fields` |
| `w1b_cursor_advance` | W1B | i2/cursor.py:172 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_consumed` |
| `w1b_cursor_advance_action` | W1B | i2/cursor.py:172 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_progression_scope` |
| `w1b_cursor_callback` | W1B | i2/cursor.py:260 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_preconditions` |
| `w1b_cursor_clean_zero` | W1B | i2/cursor.py:170 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_release_bounds` |
| `w1b_cursor_cleanup` | W1B | i2/cursor.py:134 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_stops` |
| `w1b_cursor_clock` | W1B | i2/cursor.py:140 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_release_bounds` |
| `w1b_cursor_deviation` | W1B | i2/cursor.py:106 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_consumed` |
| `w1b_cursor_directory` | W1B | i2/cursor.py:248 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_external_pins` |
| `w1b_cursor_durable` | W1B | i2/cursor.py:264 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_crash` |
| `w1b_cursor_entered_setup` | W1B | i2/cursor.py:174 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_progression_scope` |
| `w1b_cursor_entered_withheld` | W1B | i2/cursor.py:174 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_progression_scope` |
| `w1b_cursor_exhaustion` | W1B | i2/cursor.py:151 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_exhaustion` |
| `w1b_cursor_finish_head` | W1B | i2/cursor.py:131 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_retained` |
| `w1b_cursor_flush` | W1B | i2/cursor.py:198 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_journal_sync` |
| `w1b_cursor_global` | W1B | i2/cursor.py:138 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_progression_scope` |
| `w1b_cursor_head` | W1B | i2/cursor.py:255 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_external_pins` |
| `w1b_cursor_hold` | W1B | i2/cursor.py:160 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_stops` |
| `w1b_cursor_lock` | W1B | i2/cursor.py:236 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_serial` |
| `w1b_cursor_media_clock` | W1B | i2/cursor.py:169 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_release_bounds` |
| `w1b_cursor_media_inclusive` | W1B | i2/cursor.py:169 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_release_bounds` |
| `w1b_cursor_next` | W1B | i2/cursor.py:114 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_preconditions` |
| `w1b_cursor_no_deviation` | W1B | i2/cursor.py:146 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_setup_proof` |
| `w1b_cursor_no_duration` | W1B | i2/cursor.py:146 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_setup_proof` |
| `w1b_cursor_no_l1` | W1B | i2/cursor.py:145 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_progression_scope` |
| `w1b_cursor_number` | W1B | i2/cursor.py:114 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_preconditions` |
| `w1b_cursor_ordinary` | W1B | i2/cursor.py:145 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_setup_proof` |
| `w1b_cursor_outcome` | W1B | i2/cursor.py:128 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_wrong_result` |
| `w1b_cursor_overlap` | W1B | i2/cursor.py:116 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_preconditions` |
| `w1b_cursor_pending` | W1B | i2/cursor.py:93 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_crash` |
| `w1b_cursor_permission` | W1B | i2/cursor.py:113 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_preconditions` |
| `w1b_cursor_pin` | W1B | i2/cursor.py:38 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_external_pins` |
| `w1b_cursor_produced` | W1B | i2/cursor.py:170 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_release_bounds` |
| `w1b_cursor_publication` | W1B | i2/cursor.py:162 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_release_bounds` |
| `w1b_cursor_publication_inclusive` | W1B | i2/cursor.py:162 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_release_bounds` |
| `w1b_cursor_result_log` | W1B | i2/cursor.py:132 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_consumed` |
| `w1b_cursor_retry` | W1B | i2/cursor.py:145 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_setup_proof` |
| `w1b_cursor_retry_action` | W1B | i2/cursor.py:155 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_progression_scope` |
| `w1b_cursor_retry_class` | W1B | i2/cursor.py:156 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_progression_scope` |
| `w1b_cursor_retry_permission` | W1B | i2/cursor.py:155 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_setup_proof` |
| `w1b_cursor_review` | W1B | i2/cursor.py:115 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_preconditions` |
| `w1b_cursor_run_match` | W1B | i2/cursor.py:129 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_foreign_attempt` |
| `w1b_cursor_safety` | W1B | i2/cursor.py:134 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_stops` |
| `w1b_cursor_series` | W1B | i2/cursor.py:239 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_external_pins` |
| `w1b_cursor_settled` | W1B | i2/cursor.py:274 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_retained` |
| `w1b_cursor_setup_verdict` | W1B | i2/cursor.py:156 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_progression_scope` |
| `w1b_cursor_setup_worst` | W1B | i2/cursor.py:156 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_progression_scope` |
| `w1b_cursor_slot_match` | W1B | i2/cursor.py:128 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_foreign_attempt` |
| `w1b_cursor_sync` | W1B | i2/cursor.py:199 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_journal_sync` |
| `w1b_cursor_third_class` | W1B | i2/cursor.py:152 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_third_priority` |
| `w1b_cursor_third_fault` | W1B | i2/cursor.py:136 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_third_priority` |
| `w1b_cursor_third_permission` | W1B | i2/cursor.py:153 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_third_priority` |
| `w1b_cursor_third_proof` | W1B | i2/cursor.py:149 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_third_priority` |
| `w1b_cursor_third_stop` | W1B | i2/cursor.py:153 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_third_priority` |
| `w1b_cursor_third_unknown` | W1B | i2/cursor.py:147 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_third_priority` |
| `w1b_cursor_third_verdict` | W1B | i2/cursor.py:152 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_third_priority` |
| `w1b_cursor_third_worst` | W1B | i2/cursor.py:152 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_third_priority` |
| `w1b_cursor_treatment` | W1B | i2/cursor.py:142 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_stops` |
| `w1b_cursor_treatment_fault` | W1B | i2/cursor.py:136 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_third_priority` |
| `w1b_cursor_try_match` | W1B | i2/cursor.py:129 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_foreign_attempt` |
| `w1b_cursor_unknown` | W1B | i2/cursor.py:142 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_stops` |
| `w1b_cursor_unstarted` | W1B | i2/cursor.py:107 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_exhaustion` |
| `w1b_cursor_veto` | W1B | i2/cursor.py:119 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_veto` |
| `w1b_cursor_withheld` | W1B | i2/cursor.py:145 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_setup_proof` |
| `w1b_cursor_worst_entry` | W1B | i2/cursor.py:173 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_progression_scope` |
| `w1b_dispatch_dependency` | W1B | i2/contracts/dispatch.py:168 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_sub_and_shadow` |
| `w1b_dispatch_padding` | W1B | i2/contracts/dispatch.py:112 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_evidence` |
| `w1b_evidence_cause_absent` | W1B | i2/contracts/evidence.py:242 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_timer_evidence` |
| `w1b_evidence_check_status` | W1B | i2/contracts/evidence.py:309 | engineering_acceptance | `i2.tests.contract.test_contract.Contract.test_hook_checks` |
| `w1b_evidence_class` | W1B | i2/contracts/evidence.py:308 | engineering_acceptance | `i2.tests.contract.test_contract.Contract.test_hook_checks` |
| `w1b_evidence_datagram` | W1B | i2/contracts/evidence.py:212 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_timer_evidence` |
| `w1b_evidence_decision` | W1B | i2/contracts/evidence.py:248 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_timer_evidence` |
| `w1b_evidence_dependents` | W1B | i2/contracts/evidence.py:307 | engineering_acceptance | `i2.tests.contract.test_contract.Contract.test_hook_checks` |
| `w1b_evidence_direction` | W1B | i2/contracts/evidence.py:306 | engineering_acceptance | `i2.tests.contract.test_contract.Contract.test_hook_checks` |
| `w1b_evidence_due_cause` | W1B | i2/contracts/evidence.py:252 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_timer_evidence` |
| `w1b_evidence_due_timeout` | W1B | i2/contracts/evidence.py:252 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_timer_evidence` |
| `w1b_evidence_duration` | W1B | i2/contracts/evidence.py:260 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_timer_evidence` |
| `w1b_evidence_expired` | W1B | i2/contracts/evidence.py:255 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_timer_evidence` |
| `w1b_evidence_horizon` | W1B | i2/contracts/evidence.py:307 | engineering_acceptance | `i2.tests.contract.test_contract.Contract.test_hook_checks` |
| `w1b_evidence_interrupt` | W1B | i2/contracts/evidence.py:249 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_timer_evidence` |
| `w1b_evidence_interval` | W1B | i2/contracts/evidence.py:304 | engineering_acceptance | `i2.tests.contract.test_contract.Contract.test_hook_checks` |
| `w1b_evidence_map` | W1B | i2/contracts/evidence.py:305 | engineering_acceptance | `i2.tests.contract.test_contract.Contract.test_hook_checks` |
| `w1b_evidence_next_action` | W1B | i2/contracts/evidence.py:309 | engineering_acceptance | `i2.tests.contract.test_contract.Contract.test_hook_checks` |
| `w1b_evidence_observed` | W1B | i2/contracts/evidence.py:242 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_timer_evidence` |
| `w1b_evidence_obstruction` | W1B | i2/contracts/evidence.py:367 | endpoint_availability | `i2.tests.contract.test_contract.Contract.test_visual_bounds` |
| `w1b_evidence_poll_evidence` | W1B | i2/contracts/evidence.py:245 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_timer_evidence` |
| `w1b_evidence_receipt` | W1B | i2/contracts/evidence.py:378 | endpoint_availability | `i2.tests.contract.test_contract.Contract.test_evidence` |
| `w1b_evidence_return` | W1B | i2/contracts/evidence.py:248 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_timer_evidence` |
| `w1b_evidence_sequence` | W1B | i2/contracts/evidence.py:247 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_timer_evidence` |
| `w1b_evidence_sleep_cause` | W1B | i2/contracts/evidence.py:254 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_timer_evidence` |
| `w1b_evidence_slip` | W1B | i2/contracts/evidence.py:259 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_timer_evidence` |
| `w1b_evidence_status` | W1B | i2/contracts/evidence.py:309 | engineering_acceptance | `i2.tests.contract.test_contract.Contract.test_hook_checks` |
| `w1b_evidence_tag` | W1B | i2/contracts/evidence.py:303 | engineering_acceptance | `i2.tests.contract.test_contract.Contract.test_hook_checks` |
| `w1b_evidence_timeout` | W1B | i2/contracts/evidence.py:254 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_timer_evidence` |
| `w1b_evidence_timer_order` | W1B | i2/contracts/evidence.py:244 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_timer_evidence` |
| `w1b_evidence_witness` | W1B | i2/contracts/evidence.py:308 | engineering_acceptance | `i2.tests.contract.test_contract.Contract.test_hook_checks` |
| `w1b_offers_admitted` | W1B | i2/offers.py:149 | engineering_acceptance | `i2.tests.plan.test_offers.Arithmetic.test_sizing` |
| `w1b_offers_age` | W1B | i2/offers.py:268 | engineering_acceptance | `i2.tests.plan.test_offers.Arithmetic.test_ceilings` |
| `w1b_offers_base_tick_bound` | W1B | i2/offers.py:233 | engineering_acceptance | `i2.tests.plan.test_offers.Arithmetic.test_component_capacity` |
| `w1b_offers_blind` | W1B | i2/offers.py:50 | engineering_acceptance | `i2.tests.plan.test_offers.Arithmetic.test_membership` |
| `w1b_offers_bound` | W1B | i2/offers.py:150 | engineering_acceptance | `i2.tests.plan.test_offers.Arithmetic.test_sizing` |
| `w1b_offers_byte_picture` | W1B | i2/offers.py:231 | engineering_acceptance | `i2.tests.plan.test_offers.Arithmetic.test_component_capacity` |
| `w1b_offers_byte_window` | W1B | i2/offers.py:245 | engineering_acceptance | `i2.tests.plan.test_offers.Arithmetic.test_component_capacity` |
| `w1b_offers_continuous` | W1B | i2/offers.py:148 | engineering_acceptance | `i2.tests.plan.test_offers.Arithmetic.test_sizing` |
| `w1b_offers_cyclic` | W1B | i2/offers.py:203 | engineering_acceptance | `i2.tests.plan.test_offers.Arithmetic.test_names` |
| `w1b_offers_egress` | W1B | i2/offers.py:142 | engineering_acceptance | `i2.tests.plan.test_offers.Arithmetic.test_sizing` |
| `w1b_offers_equality` | W1B | i2/offers.py:46 | engineering_acceptance | `i2.tests.plan.test_offers.Arithmetic.test_membership` |
| `w1b_offers_exception` | W1B | i2/offers.py:200 | engineering_acceptance | `i2.tests.plan.test_offers.Arithmetic.test_names` |
| `w1b_offers_fallback` | W1B | i2/offers.py:40 | engineering_acceptance | `i2.tests.plan.test_offers.Arithmetic.test_membership` |
| `w1b_offers_fast` | W1B | i2/offers.py:342 | engineering_acceptance | `i2.tests.plan.test_offers.Preflight.test_archive` |
| `w1b_offers_fresh` | W1B | i2/offers.py:224 | engineering_acceptance | `i2.tests.plan.test_offers.Arithmetic.test_fresh_fast_and_suffix` |
| `w1b_offers_halo` | W1B | i2/offers.py:22 | engineering_acceptance | `i2.tests.plan.test_offers.Arithmetic.test_membership` |
| `w1b_offers_held` | W1B | i2/offers.py:223 | engineering_acceptance | `i2.tests.plan.test_offers.Arithmetic.test_episodes` |
| `w1b_offers_marginal` | W1B | i2/offers.py:78 | engineering_acceptance | `i2.tests.plan.test_offers.Arithmetic.test_masks` |
| `w1b_offers_material_bounds` | W1B | i2/offers.py:349 | engineering_acceptance | `i2.tests.plan.test_offers.Preflight.test_archive` |
| `w1b_offers_maximum` | W1B | i2/offers.py:230 | engineering_acceptance | `i2.tests.plan.test_offers.Arithmetic.test_episodes` |
| `w1b_offers_missing` | W1B | i2/offers.py:229 | engineering_acceptance | `i2.tests.plan.test_offers.Arithmetic.test_episodes` |
| `w1b_offers_post_seal` | W1B | i2/offers.py:372 | engineering_acceptance | `i2.tests.plan.test_offers.Preflight.test_archive` |
| `w1b_offers_quorum` | W1B | i2/offers.py:56 | engineering_acceptance | `i2.tests.plan.test_offers.Arithmetic.test_membership` |
| `w1b_offers_rank` | W1B | i2/offers.py:71 | engineering_acceptance | `i2.tests.plan.test_offers.Arithmetic.test_masks` |
| `w1b_offers_rates` | W1B | i2/offers.py:129 | engineering_acceptance | `i2.tests.plan.test_offers.Arithmetic.test_sizing` |
| `w1b_offers_rep_bound` | W1B | i2/offers.py:289 | engineering_acceptance | `i2.tests.plan.test_offers.Arithmetic.test_replicated` |
| `w1b_offers_rep_dist` | W1B | i2/offers.py:292 | engineering_acceptance | `i2.tests.plan.test_offers.Arithmetic.test_replicated` |
| `w1b_offers_rep_opens` | W1B | i2/offers.py:285 | engineering_acceptance | `i2.tests.plan.test_offers.Arithmetic.test_replicated` |
| `w1b_offers_rep_winner` | W1B | i2/offers.py:291 | engineering_acceptance | `i2.tests.plan.test_offers.Arithmetic.test_replicated` |
| `w1b_offers_retention` | W1B | i2/offers.py:201 | engineering_acceptance | `i2.tests.plan.test_offers.Arithmetic.test_names` |
| `w1b_offers_shared_inputs` | W1B | i2/offers.py:352 | engineering_acceptance | `i2.tests.plan.test_offers.Preflight.test_archive` |
| `w1b_offers_skip` | W1B | i2/offers.py:48 | engineering_acceptance | `i2.tests.plan.test_offers.Arithmetic.test_membership` |
| `w1b_offers_split` | W1B | i2/offers.py:31 | engineering_acceptance | `i2.tests.plan.test_offers.Arithmetic.test_membership` |
| `w1b_offers_startup` | W1B | i2/offers.py:136 | engineering_acceptance | `i2.tests.plan.test_offers.Arithmetic.test_sizing` |
| `w1b_offers_turnover` | W1B | i2/offers.py:181 | engineering_acceptance | `i2.tests.plan.test_offers.Arithmetic.test_episodes` |
| `w1b_offers_window` | W1B | i2/offers.py:176 | engineering_acceptance | `i2.tests.plan.test_offers.Arithmetic.test_episodes` |
| `w1b_offers_window_bound` | W1B | i2/offers.py:246 | engineering_acceptance | `i2.tests.plan.test_offers.Arithmetic.test_component_capacity` |
| `w1b_offers_window_dist` | W1B | i2/offers.py:248 | engineering_acceptance | `i2.tests.plan.test_offers.Arithmetic.test_component_capacity` |
| `w1b_offers_window_streams` | W1B | i2/offers.py:247 | engineering_acceptance | `i2.tests.plan.test_offers.Arithmetic.test_component_capacity` |
| `w1b_order_balance` | W1B | i2/order.py:137 | engineering_acceptance | `i2.tests.plan.test_inputs.Order.test_balance` |
| `w1b_order_budget` | W1B | i2/order.py:164 | engineering_acceptance | `i2.tests.plan.test_inputs.Order.test_balance` |
| `w1b_order_derive` | W1B | i2/order.py:36 | engineering_acceptance | `i2.tests.plan.test_inputs.Order.test_namespace` |
| `w1b_order_disjoint` | W1B | i2/order.py:48 | engineering_acceptance | `i2.tests.plan.test_inputs.Order.test_namespace` |
| `w1b_order_entries` | W1B | i2/order.py:103 | engineering_acceptance | `i2.tests.plan.test_inputs.Order.test_order` |
| `w1b_order_namespace` | W1B | i2/order.py:11 | engineering_acceptance | `i2.tests.plan.test_inputs.Order.test_namespace` |
| `w1b_order_offset` | W1B | i2/order.py:74 | engineering_acceptance | `i2.tests.plan.test_inputs.Order.test_order` |
| `w1b_order_permutation` | W1B | i2/order.py:73 | engineering_acceptance | `i2.tests.plan.test_inputs.Order.test_order` |
| `w1b_order_phase` | W1B | i2/order.py:58 | engineering_acceptance | `i2.tests.plan.test_inputs.Order.test_phases` |
| `w1b_order_reference` | W1B | i2/order.py:100 | engineering_acceptance | `i2.tests.plan.test_inputs.Order.test_order` |
| `w1b_order_reservation` | W1B | i2/order.py:12 | engineering_acceptance | `i2.tests.plan.test_inputs.Order.test_namespace` |
| `w1b_order_reverse` | W1B | i2/order.py:67 | engineering_acceptance | `i2.tests.plan.test_inputs.Order.test_order` |
| `w1b_order_rotate` | W1B | i2/order.py:65 | engineering_acceptance | `i2.tests.plan.test_inputs.Order.test_order` |
| `w1b_order_tail` | W1B | i2/order.py:147 | engineering_acceptance | `i2.tests.plan.test_inputs.Order.test_phases` |
| `w1b_order_triples` | W1B | i2/order.py:74 | engineering_acceptance | `i2.tests.plan.test_inputs.Order.test_order` |
| `w1b_pins_contract_digest` | W1B | i2/pins.py:19 | engineering_acceptance | `i2.tests.plan.test_inputs.Pins.test_fixed` |
| `w1b_pins_exposure` | W1B | i2/pins.py:61 | engineering_acceptance | `i2.tests.plan.test_inputs.Pins.test_fixed` |
| `w1b_pins_fixed` | W1B | i2/pins.py:27 | engineering_acceptance | `i2.tests.plan.test_inputs.Pins.test_fixed` |
| `w1b_pins_inventory` | W1B | i2/pins.py:44 | engineering_acceptance | `i2.tests.plan.test_inputs.Pins.test_reviewed` |
| `w1b_pins_schema_digest` | W1B | i2/pins.py:17 | engineering_acceptance | `i2.tests.plan.test_inputs.Pins.test_fixed` |
| `w1b_pins_verification` | W1B | i2/pins.py:55 | engineering_acceptance | `i2.tests.plan.test_inputs.Pins.test_reviewed` |
| `w1b_plan_archive` | W1B | i2/plan.py:237 | engineering_acceptance | `i2.tests.plan.test_inputs.Inputs.test_private` |
| `w1b_plan_bindings` | W1B | i2/plan.py:168 | treatment_validity | `i2.tests.plan.test_inputs.Inputs.test_roles` |
| `w1b_plan_bits` | W1B | i2/plan.py:180 | treatment_validity | `i2.tests.plan.test_inputs.Inputs.test_reject` |
| `w1b_plan_clock` | W1B | i2/plan.py:153 | treatment_validity | `i2.tests.plan.test_inputs.Inputs.test_roles` |
| `w1b_plan_clone` | W1B | i2/plan.py:119 | treatment_validity | `i2.tests.plan.test_inputs.Inputs.test_catalogue` |
| `w1b_plan_detach` | W1B | i2/plan.py:195 | treatment_validity | `i2.tests.plan.test_inputs.Inputs.test_roles` |
| `w1b_plan_digest` | W1B | i2/plan.py:190 | treatment_validity | `i2.tests.plan.test_inputs.Inputs.test_reject` |
| `w1b_plan_inherited` | W1B | i2/plan.py:73 | treatment_validity | `i2.tests.plan.test_inputs.Inputs.test_inherited` |
| `w1b_plan_limit` | W1B | i2/plan.py:163 | treatment_validity | `i2.tests.plan.test_inputs.Inputs.test_roles` |
| `w1b_plan_mask_digest` | W1B | i2/plan.py:61 | treatment_validity | `i2.tests.plan.test_inputs.Inputs.test_walks` |
| `w1b_plan_master` | W1B | i2/plan.py:262 | engineering_acceptance | `i2.tests.plan.test_inputs.Inputs.test_private` |
| `w1b_plan_namespace` | W1B | i2/plan.py:161 | treatment_validity | `i2.tests.plan.test_inputs.Inputs.test_roles` |
| `w1b_plan_occupancy` | W1B | i2/plan.py:113 | treatment_validity | `i2.tests.plan.test_inputs.Inputs.test_catalogue` |
| `w1b_plan_offsets` | W1B | i2/plan.py:41 | treatment_validity | `i2.tests.plan.test_inputs.Inputs.test_walks` |
| `w1b_plan_one_read` | W1B | i2/plan.py:208 | engineering_acceptance | `i2.tests.plan.test_inputs.Inputs.test_private` |
| `w1b_plan_overlap` | W1B | i2/plan.py:55 | treatment_validity | `i2.tests.plan.test_inputs.Inputs.test_walks` |
| `w1b_plan_peers` | W1B | i2/plan.py:171 | treatment_validity | `i2.tests.plan.test_inputs.Inputs.test_roles` |
| `w1b_plan_pressure` | W1B | i2/plan.py:115 | treatment_validity | `i2.tests.plan.test_inputs.Inputs.test_inherited` |
| `w1b_plan_ready` | W1B | i2/plan.py:71 | treatment_validity | `i2.tests.plan.test_inputs.Inputs.test_inherited` |
| `w1b_plan_reports` | W1B | i2/plan.py:162 | treatment_validity | `i2.tests.plan.test_inputs.Inputs.test_roles` |
| `w1b_plan_reread` | W1B | i2/plan.py:205 | engineering_acceptance | `i2.tests.plan.test_inputs.Inputs.test_private` |
| `w1b_plan_restore` | W1B | i2/plan.py:271 | engineering_acceptance | `i2.tests.plan.test_inputs.Inputs.test_private` |
| `w1b_plan_rewind` | W1B | i2/plan.py:205 | engineering_acceptance | `i2.tests.plan.test_inputs.Inputs.test_private` |
| `w1b_plan_route` | W1B | i2/plan.py:177 | treatment_validity | `i2.tests.plan.test_inputs.Inputs.test_roles` |
| `w1b_plan_scheduled` | W1B | i2/plan.py:113 | treatment_validity | `i2.tests.plan.test_inputs.Inputs.test_catalogue` |
| `w1b_plan_seal` | W1B | i2/plan.py:226 | engineering_acceptance | `i2.tests.plan.test_inputs.Inputs.test_private` |
| `w1b_plan_service` | W1B | i2/plan.py:158 | treatment_validity | `i2.tests.plan.test_inputs.Inputs.test_roles` |
| `w1b_plan_shared` | W1B | i2/plan.py:47 | treatment_validity | `i2.tests.plan.test_inputs.Inputs.test_walks` |
| `w1b_plan_source_schedule` | W1B | i2/plan.py:117 | treatment_validity | `i2.tests.plan.test_inputs.Inputs.test_catalogue` |
| `w1b_plan_state` | W1B | i2/plan.py:25 | treatment_validity | `i2.tests.plan.test_inputs.Inputs.test_walks` |
| `w1b_plan_suffix` | W1B | i2/plan.py:101 | treatment_validity | `i2.tests.plan.test_inputs.Inputs.test_catalogue` |
| `w1b_plan_turn` | W1B | i2/plan.py:33 | treatment_validity | `i2.tests.plan.test_inputs.Inputs.test_walks` |
| `w1b_plan_upload` | W1B | i2/plan.py:99 | treatment_validity | `i2.tests.plan.test_inputs.Inputs.test_catalogue` |
| `w1b_plan_version` | W1B | i2/plan.py:192 | treatment_validity | `i2.tests.plan.test_inputs.Inputs.test_reject` |
| `w1b_plan_walk` | W1B | i2/plan.py:32 | treatment_validity | `i2.tests.plan.test_inputs.Inputs.test_walks` |
| `w1b_schema_canonical` | W1B | i2/schema.py:133 | endpoint_availability | `i2.tests.contract.test_contract.Contract.test_dual_supplier` |
| `w1b_schema_clock` | W1B | i2/schema.py:107 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_timer_evidence` |
| `w1b_schema_distinct` | W1B | i2/schema.py:113 | endpoint_availability | `i2.tests.contract.test_contract.Contract.test_dual_supplier` |
| `w1b_schema_limit` | W1B | i2/schema.py:120 | endpoint_availability | `i2.tests.contract.test_contract.Contract.test_dual_supplier` |
| `w1b_schema_null` | W1B | i2/schema.py:112 | endpoint_availability | `i2.tests.contract.test_contract.Contract.test_dual_supplier` |
| `w1b_schema_restore` | W1B | i2/schema.py:130 | endpoint_availability | `i2.tests.contract.test_contract.Contract.test_dual_supplier` |
| `w1b_schema_share` | W1B | i2/schema.py:114 | endpoint_availability | `i2.tests.contract.test_contract.Contract.test_dual_supplier` |
| `w1b_schema_version` | W1B | i2/schema.py:60 | engineering_acceptance | `i2.tests.contract.test_contract.Contract.test_versions_and_fields` |
| `w1b_wire_binding` | W1B | i2/contracts/wire.py:136 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_control_stages` |
| `w1b_wire_blocked` | W1B | i2/contracts/wire.py:133 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_control_stages` |
| `w1b_wire_catalogue` | W1B | i2/contracts/wire.py:141 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_visual_bounds` |
| `w1b_wire_dequeue` | W1B | i2/contracts/wire.py:116 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_control_stages` |
| `w1b_wire_initiator` | W1B | i2/contracts/wire.py:106 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_control_stages` |
| `w1b_wire_installed` | W1B | i2/contracts/wire.py:189 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_visual_bounds` |
| `w1b_wire_namespace` | W1B | i2/contracts/wire.py:132 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_control_stages` |
| `w1b_wire_namespace_stage` | W1B | i2/contracts/wire.py:114 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_control_stages` |
| `w1b_wire_object` | W1B | i2/contracts/wire.py:141 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_visual_bounds` |
| `w1b_wire_published` | W1B | i2/contracts/wire.py:158 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_visual_bounds` |
| `w1b_wire_request` | W1B | i2/contracts/wire.py:130 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_control_stages` |
| `w1b_wire_sender` | W1B | i2/contracts/wire.py:106 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_control_stages` |
| `w1b_wire_sent` | W1B | i2/contracts/wire.py:117 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_control_stages` |
| `w1b_wire_unbound` | W1B | i2/contracts/wire.py:133 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_control_stages` |
| `w1b_wire_write_failure` | W1B | i2/contracts/wire.py:117 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_control_stages` |
| `w1b_wire_zero` | W1B | i2/contracts/wire.py:132 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_control_stages` |
| `w2_activation` | W2 | moq-transport/src/i1/dispatch/relay.rs:122 | engineering_acceptance | `all_triggers_and_physical_paths` |
| `w2_add` | W2 | moq-transport/src/i1/dispatch/choice.rs:110 | engineering_acceptance | `fifo_commit_and_retained_names` |
| `w2_admission` | W2 | moq-transport/src/i1/dispatch/output.rs:144 | engineering_acceptance | `all_triggers_and_physical_paths` |
| `w2_admission_release` | W2 | moq-transport/src/i1/dispatch/output.rs:142 | engineering_acceptance | `admission_after_wait_charge_must_resample` |
| `w2_admission_time` | W2 | moq-transport/src/i1/dispatch/output.rs:118 | engineering_acceptance | `admission_after_wait_charge_must_resample` |
| `w2_admit_wake` | W2 | moq-transport/src/i1/dispatch/output.rs:150 | engineering_acceptance | `sub_public_latch_and_reentry` |
| `w2_after_expiry` | W2 | moq-transport/src/i1/dispatch/relay.rs:106 | engineering_acceptance | `expiry_rechecks_commit_and_registration` |
| `w2_age` | W2 | moq-transport/src/i1/dispatch/choice.rs:146 | engineering_acceptance | `dated_recovery_and_startup` |
| `w2_anchor_event` | W2 | moq-transport/src/i1/dispatch/relay.rs:171 | engineering_acceptance | `malformed_and_ordered_cancel` |
| `w2_arm_at_trigger` | W2 | moq-transport/src/i1/dispatch/choice.rs:130 | engineering_acceptance | `relay_waits_to_seal_after_g` |
| `w2_attest` | W2 | moq-transport/src/i1/dispatch/ingress.rs:57 | engineering_acceptance | `inclusive_d_and_once_only_ingress` |
| `w2_b_ticks` | W2 | moq-transport/src/i1/dispatch/ingress.rs:123 | engineering_acceptance | `lifecycle_cancel_and_siblings` |
| `w2_base` | W2 | moq-transport/src/i1/dispatch/choice.rs:83 | engineering_acceptance | `selection_edges_and_current_row` |
| `w2_bitmap` | W2 | moq-transport/src/i1/dispatch/reports.rs:100 | engineering_acceptance | `all_triggers_and_physical_paths` |
| `w2_bits` | W2 | skew-moq-spike/src/bin/i1_role/controller/barrier.rs:46 | engineering_acceptance | `tests::w2_source_split_and_independent_ticks` |
| `w2_blind` | W2 | moq-transport/src/i1/dispatch/choice.rs:85 | engineering_acceptance | `selection_edges_and_current_row` |
| `w2_budget` | W2 | moq-transport/src/i1/dispatch/choice.rs:39 | engineering_acceptance | `selection_edges_and_current_row` |
| `w2_cache` | W2 | moq-transport/src/i1/dispatch/choice.rs:158 | engineering_acceptance | `r_trigger_has_uncached_history_even_when_choice_agrees` |
| `w2_cached_l1_action` | W2 | moq-transport/src/i1/dispatch/reports.rs:78 | engineering_acceptance | `r_trigger_has_uncached_history_even_when_choice_agrees` |
| `w2_cancel` | W2 | moq-transport/src/i1/dispatch/relay.rs:312 | engineering_acceptance | `malformed_and_ordered_cancel` |
| `w2_cancel_state` | W2 | moq-transport/src/i1/dispatch/relay.rs:71 | engineering_acceptance | `terminal_cancels_execution_and_late_tick_submission` |
| `w2_cancel_wake` | W2 | moq-transport/src/i1/dispatch/output.rs:105 | engineering_acceptance | `sub_public_latch_and_reentry` |
| `w2_catalogue` | W2 | moq-transport/src/i1/dispatch/relay.rs:139 | engineering_acceptance | `all_triggers_and_physical_paths` |
| `w2_changes` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:67 | engineering_acceptance | `tests::w2_fifo_terminal_progress` |
| `w2_charge` | W2 | moq-transport/src/i1/dispatch/output.rs:27 | engineering_acceptance | `malformed_and_ordered_cancel` |
| `w2_closed_install` | W2 | moq-transport/src/i1/dispatch/relay.rs:281 | engineering_acceptance | `no_install_or_admission_across_d` |
| `w2_conflict` | W2 | moq-transport/src/i1/dispatch/reports.rs:69 | engineering_acceptance | `ordered_wire_and_first_valid` |
| `w2_continuation` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:219 | engineering_acceptance | `tests::w2_relay_ports` |
| `w2_controller` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:274 | engineering_acceptance | `tests::w2_relay_ports` |
| `w2_coverage` | W2 | moq-transport/src/i1/dispatch/relay.rs:212 | engineering_acceptance | `late_join_shadow_and_unknown` |
| `w2_cursor` | W2 | moq-transport/src/i1/dispatch/output.rs:42 | engineering_acceptance | `all_triggers_and_physical_paths` |
| `w2_cyclic` | W2 | moq-transport/src/i1/dispatch/output.rs:147 | engineering_acceptance | `all_triggers_and_physical_paths` |
| `w2_dated` | W2 | moq-transport/src/i1/dispatch/reports.rs:98 | engineering_acceptance | `all_triggers_and_physical_paths` |
| `w2_dated_cut` | W2 | moq-transport/src/i1/dispatch/reports.rs:42 | engineering_acceptance | `pressure_has_only_ordered_history` |
| `w2_dated_inclusive` | W2 | moq-transport/src/i1/dispatch/reports.rs:24 | engineering_acceptance | `pressure_has_only_ordered_history` |
| `w2_dated_tail` | W2 | moq-transport/src/i1/dispatch/reports.rs:40 | engineering_acceptance | `pressure_has_only_ordered_history` |
| `w2_decision_loop` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:87 | engineering_acceptance | `tests::w2_fifo_terminal_progress` |
| `w2_decoded_index` | W2 | moq-transport/src/i1/wire.rs:112 | engineering_acceptance | `live_sequence_faults_preserve_first_identity` |
| `w2_density` | W2 | moq-transport/src/i1/dispatch/choice.rs:31 | engineering_acceptance | `selection_edges_and_current_row` |
| `w2_diff` | W2 | moq-transport/src/i1/dispatch/choice.rs:107 | engineering_acceptance | `fifo_commit_and_retained_names` |
| `w2_digest` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:18 | engineering_acceptance | `tests::w2_fifo_terminal_progress` |
| `w2_disconnect` | W2 | moq-transport/src/i1/dispatch/relay.rs:65 | engineering_acceptance | `terminal_cancels_execution_and_late_tick_submission` |
| `w2_drain` | W2 | moq-transport/src/i1/dispatch/relay.rs:323 | engineering_acceptance | `inclusive_d_and_once_only_ingress` |
| `w2_driver_fault` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:201 | engineering_acceptance | `tests::w2_tick_driver_continues_through_failure` |
| `w2_driver_owners` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:180 | engineering_acceptance | `tests::w2_tick_driver_continues_through_failure` |
| `w2_duplicate` | W2 | moq-transport/src/i1/dispatch/reports.rs:76 | engineering_acceptance | `ordered_wire_and_first_valid` |
| `w2_duplicate_bit` | W2 | skew-moq-spike/src/bin/i1_role/controller/barrier.rs:51 | engineering_acceptance | `tests::w2_barrier_receiver_requires_both_bits` |
| `w2_durable` | W2 | moq-transport/src/i1/dispatch/ingress.rs:39 | engineering_acceptance | `inclusive_d_and_once_only_ingress` |
| `w2_enqueue` | W2 | moq-transport/src/i1/dispatch/reports.rs:154 | engineering_acceptance | `fifo_commit_and_retained_names` |
| `w2_expiry` | W2 | moq-transport/src/i1/dispatch/relay.rs:79 | engineering_acceptance | `late_join_shadow_and_unknown` |
| `w2_fanout` | W2 | moq-transport/src/i1/dispatch/ingress.rs:29 | engineering_acceptance | `all_triggers_and_physical_paths` |
| `w2_fence` | W2 | moq-transport/src/i1/dispatch/relay.rs:173 | engineering_acceptance | `same_microsecond_fence_and_ties` |
| `w2_fifo` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:60 | engineering_acceptance | `tests::w2_fifo_terminal_progress` |
| `w2_fifo_stop` | W2 | moq-transport/src/i1/dispatch/reports.rs:157 | engineering_acceptance | `fifo_commit_and_retained_names` |
| `w2_first` | W2 | moq-transport/src/i1/policy.rs:51 | engineering_acceptance | `selection_edges_and_current_row` |
| `w2_first_ref` | W2 | moq-transport/src/i1/dispatch/reports.rs:75 | engineering_acceptance | `ordered_wire_and_first_valid` |
| `w2_foreign_bit` | W2 | skew-moq-spike/src/bin/i1_role/controller/barrier.rs:51 | engineering_acceptance | `tests::w2_barrier_receiver_requires_both_bits` |
| `w2_forward` | W2 | moq-transport/src/i1/dispatch/ingress.rs:124 | engineering_acceptance | `malformed_and_ordered_cancel` |
| `w2_full` | W2 | moq-transport/src/i1/dispatch/choice.rs:80 | engineering_acceptance | `all_triggers_and_physical_paths` |
| `w2_full_startup` | W2 | moq-transport/src/i1/dispatch/choice.rs:80 | engineering_acceptance | `full_startup_layers` |
| `w2_future` | W2 | moq-transport/src/i1/dispatch/reports.rs:97 | engineering_acceptance | `missed_refresh_and_future_index` |
| `w2_gate_event` | W2 | moq-transport/src/i1/dispatch/relay.rs:263 | engineering_acceptance | `malformed_and_ordered_cancel` |
| `w2_halo` | W2 | moq-transport/src/i1/policy.rs:43 | engineering_acceptance | `selection_edges_and_current_row` |
| `w2_hash` | W2 | moq-transport/src/i1/dispatch/reports.rs:105 | engineering_acceptance | `tail_and_immutable_history` |
| `w2_hold` | W2 | moq-transport/src/i1/dispatch/choice.rs:139 | engineering_acceptance | `holds_are_raw_and_survive_missed_refresh` |
| `w2_hold_call` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:130 | engineering_acceptance | `tests::w2_source_split_and_independent_ticks` |
| `w2_hold_cut` | W2 | moq-transport/src/i1/dispatch/choice.rs:161 | engineering_acceptance | `holds_are_raw_and_survive_missed_refresh` |
| `w2_identity` | W2 | moq-transport/src/i1/dispatch/output.rs:72 | engineering_acceptance | `sub_public_latch_and_reentry` |
| `w2_ids` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:35 | engineering_acceptance | `tests::w2_topology` |
| `w2_inclusive` | W2 | moq-transport/src/i1/dispatch/reports.rs:98 | engineering_acceptance | `same_microsecond_fence_and_ties` |
| `w2_install` | W2 | moq-transport/src/i1/dispatch/relay.rs:287 | engineering_acceptance | `sub_public_latch_and_reentry` |
| `w2_install_return` | W2 | moq-transport/src/i1/dispatch/relay.rs:282 | engineering_acceptance | `no_install_or_admission_across_d` |
| `w2_join_event` | W2 | moq-transport/src/i1/dispatch/relay.rs:69 | engineering_acceptance | `malformed_and_ordered_cancel` |
| `w2_l30` | W2 | moq-transport/src/i1/dispatch/mod.rs:79 | engineering_acceptance | `holds_are_raw_and_survive_missed_refresh` |
| `w2_l6` | W2 | moq-transport/src/i1/dispatch/mod.rs:79 | engineering_acceptance | `holds_are_raw_and_survive_missed_refresh` |
| `w2_lag` | W2 | moq-transport/src/i1/dispatch/choice.rs:150 | engineering_acceptance | `dated_recovery_and_startup` |
| `w2_last_fresh` | W2 | moq-transport/src/i1/dispatch/reports.rs:97 | engineering_acceptance | `tail_and_immutable_history` |
| `w2_late_commit` | W2 | moq-transport/src/i1/dispatch/reports.rs:77 | engineering_acceptance | `local_twelve_relay_eleven_on_the_same_reports` |
| `w2_late_decision` | W2 | moq-transport/src/i1/dispatch/relay.rs:150 | engineering_acceptance | `late_join_shadow_and_unknown` |
| `w2_leases` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:31 | engineering_acceptance | `tests::w2_topology` |
| `w2_length` | W2 | moq-transport/src/i1/dispatch/mod.rs:130 | engineering_acceptance | `selection_edges_and_current_row` |
| `w2_limit` | W2 | moq-transport/src/i1/dispatch/mod.rs:143 | engineering_acceptance | `tests::w2_topology` |
| `w2_live_conflict` | W2 | moq-transport/src/i1/dispatch/reports.rs:55 | engineering_acceptance | `live_sequence_faults_preserve_first_identity` |
| `w2_live_duplicate` | W2 | moq-transport/src/i1/dispatch/relay.rs:227 | engineering_acceptance | `live_sequence_faults_preserve_first_identity` |
| `w2_live_first` | W2 | moq-transport/src/i1/dispatch/reports.rs:52 | engineering_acceptance | `live_sequence_faults_preserve_first_identity` |
| `w2_local_commit` | W2 | moq-transport/src/i1/dispatch/reports.rs:161 | engineering_acceptance | `fifo_commit_and_retained_names` |
| `w2_local_insert_time` | W2 | moq-transport/src/i1/dispatch/reports.rs:161 | engineering_acceptance | `local_commit_at_fifo_before_sample_record` |
| `w2_meter` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:59 | engineering_acceptance | `tests::w2_fifo_terminal_progress` |
| `w2_namespace` | W2 | moq-transport/src/i1/wire.rs:127 | engineering_acceptance | `tests::w2_topology` |
| `w2_no_vacant` | W2 | moq-transport/src/i1/dispatch/choice.rs:100 | engineering_acceptance | `fifo_commit_and_retained_names` |
| `w2_partial_only` | W2 | skew-moq-spike/src/bin/i1_role/controller/barrier.rs:46 | engineering_acceptance | `tests::w2_barrier_receiver_requires_both_bits` |
| `w2_physical_tick` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:118 | engineering_acceptance | `tests::w2_source_split_and_independent_ticks` |
| `w2_picture` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:127 | engineering_acceptance | `tests::w2_source_split_and_independent_ticks` |
| `w2_points` | W2 | moq-transport/src/i1/dispatch/mod.rs:131 | engineering_acceptance | `selection_edges_and_current_row` |
| `w2_positive` | W2 | skew-moq-spike/src/bin/i1_role/controller/barrier.rs:34 | engineering_acceptance | `tests::w2_source_split_and_independent_ticks` |
| `w2_post_anchor` | W2 | moq-transport/src/i1/dispatch/reports.rs:89 | engineering_acceptance | `relay_waits_to_seal_after_g` |
| `w2_pressure` | W2 | moq-transport/src/i1/dispatch/mod.rs:121 | engineering_acceptance | `tests::w2_topology` |
| `w2_pressure_owner` | W2 | moq-transport/src/i1/dispatch/relay.rs:26 | engineering_acceptance | `pressure_has_only_ordered_history` |
| `w2_public_after_a` | W2 | moq-transport/src/i1/dispatch/relay.rs:141 | engineering_acceptance | `public_after_anchor_inclusive_and_next_binding` |
| `w2_public_arm` | W2 | moq-transport/src/i1/dispatch/choice.rs:133 | engineering_acceptance | `all_triggers_and_physical_paths` |
| `w2_queue` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:203 | engineering_acceptance | `tests::w2_relay_ports` |
| `w2_range` | W2 | moq-transport/src/i1/dispatch/output.rs:115 | engineering_acceptance | `sub_public_latch_and_reentry` |
| `w2_rank` | W2 | moq-transport/src/i1/dispatch/choice.rs:32 | engineering_acceptance | `selection_edges_and_current_row` |
| `w2_raw` | W2 | moq-transport/src/i1/dispatch/output.rs:36 | engineering_acceptance | `sub_public_latch_and_reentry` |
| `w2_recovery` | W2 | moq-transport/src/i1/dispatch/choice.rs:150 | engineering_acceptance | `dated_recovery_and_startup` |
| `w2_reject` | W2 | moq-transport/src/i1/dispatch/reports.rs:36 | engineering_acceptance | `ordered_wire_and_first_valid` |
| `w2_reject_points` | W2 | moq-transport/src/i1/dispatch/mod.rs:123 | engineering_acceptance | `selection_edges_and_current_row` |
| `w2_release` | W2 | moq-transport/src/i1/dispatch/output.rs:105 | engineering_acceptance | `malformed_and_ordered_cancel` |
| `w2_repeat_expiry` | W2 | moq-transport/src/i1/dispatch/relay.rs:104 | engineering_acceptance | `expiry_rechecks_commit_and_registration` |
| `w2_report_commit` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:152 | engineering_acceptance | `tests::w2_relay_ports` |
| `w2_report_loop` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:79 | engineering_acceptance | `tests::w2_fifo_terminal_progress` |
| `w2_reuse_prior_l1` | W2 | moq-transport/src/i1/dispatch/choice.rs:163 | engineering_acceptance | `equal_dated_layers_still_require_a_new_call` |
| `w2_role_seal` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:218 | engineering_acceptance | `tests::w2_driver_seals_outside_owner` |
| `w2_route` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:38 | engineering_acceptance | `tests::w2_topology` |
| `w2_sample` | W2 | moq-transport/src/i1/dispatch/reports.rs:152 | engineering_acceptance | `fifo_commit_and_retained_names` |
| `w2_scheduled_a1` | W2 | moq-transport/src/i1/dispatch/relay.rs:133 | engineering_acceptance | `all_triggers_and_physical_paths` |
| `w2_scope` | W2 | skew-moq-spike/src/bin/i1_role/controller/barrier.rs:12 | engineering_acceptance | `tests::w2_source_split_and_independent_ticks` |
| `w2_selection` | W2 | moq-transport/src/i1/dispatch/relay.rs:14 | engineering_acceptance | `all_triggers_and_physical_paths` |
| `w2_send_failed` | W2 | moq-transport/src/i1/dispatch/reports.rs:125 | engineering_acceptance | `local_twelve_relay_eleven_on_the_same_reports` |
| `w2_setup` | W2 | moq-transport/src/i1/dispatch/mod.rs:148 | engineering_acceptance | `tests::w2_topology` |
| `w2_shadow` | W2 | moq-transport/src/i1/dispatch/relay.rs:213 | engineering_acceptance | `late_join_shadow_and_unknown` |
| `w2_shadow_final` | W2 | moq-transport/src/i1/dispatch/relay.rs:176 | engineering_acceptance | `shadow_is_final_before_late_anchor` |
| `w2_signal` | W2 | skew-moq-spike/src/bin/i1_role/controller/barrier.rs:56 | engineering_acceptance | `tests::w2_source_split_and_independent_ticks` |
| `w2_site` | W2 | moq-transport/src/i1/dispatch/choice.rs:135 | engineering_acceptance | `all_triggers_and_physical_paths` |
| `w2_skip` | W2 | moq-transport/src/i1/dispatch/choice.rs:39 | engineering_acceptance | `selection_edges_and_current_row` |
| `w2_sort` | W2 | moq-transport/src/i1/dispatch/reports.rs:94 | engineering_acceptance | `tests::w2_relay_ports` |
| `w2_sorted` | W2 | moq-transport/src/i1/dispatch/reports.rs:88 | engineering_acceptance | `tail_and_immutable_history` |
| `w2_split` | W2 | moq-transport/src/i1/fanout.rs:468 | engineering_acceptance | `tests::w2_source_split_and_independent_ticks` |
| `w2_startup` | W2 | moq-transport/src/i1/dispatch/choice.rs:144 | engineering_acceptance | `dated_recovery_and_startup` |
| `w2_strict` | W2 | moq-transport/src/i1/dispatch/reports.rs:97 | engineering_acceptance | `same_microsecond_fence_and_ties` |
| `w2_strict_f` | W2 | moq-transport/src/i1/dispatch/relay.rs:194 | engineering_acceptance | `relay_waits_to_seal_after_g` |
| `w2_tail` | W2 | skew-moq-spike/src/bin/i1_role/controller/barrier.rs:55 | engineering_acceptance | `tests::w2_source_split_and_independent_ticks` |
| `w2_terminal` | W2 | moq-transport/src/i1/dispatch/reports.rs:142 | engineering_acceptance | `fifo_commit_and_retained_names` |
| `w2_tick_contention` | W2 | moq-transport/src/i1/dispatch/ingress.rs:130 | engineering_acceptance | `contended_owner_and_writer_fault_do_not_stop_fast_ticks` |
| `w2_tick_deadline` | W2 | moq-transport/src/i1/dispatch/ingress.rs:123 | engineering_acceptance | `terminal_cancels_execution_and_late_tick_submission` |
| `w2_tick_deferred` | W2 | moq-transport/src/i1/dispatch/ingress.rs:96 | engineering_acceptance | `contended_owner_and_writer_fault_do_not_stop_fast_ticks` |
| `w2_tick_event` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:117 | engineering_acceptance | `tests::w2_source_split_and_independent_ticks` |
| `w2_tick_fault` | W2 | moq-transport/src/i1/dispatch/ingress.rs:124 | engineering_acceptance | `contended_owner_and_writer_fault_do_not_stop_fast_ticks` |
| `w2_tick_hash` | W2 | moq-transport/src/i1/dispatch/ingress.rs:129 | engineering_acceptance | `tick_before_policy_and_visual_work` |
| `w2_tick_live` | W2 | moq-transport/src/i1/dispatch/relay.rs:299 | engineering_acceptance | `terminal_cancels_execution_and_late_tick_submission` |
| `w2_tick_registration` | W2 | moq-transport/src/i1/dispatch/ingress.rs:129 | engineering_acceptance | `tick_before_policy_and_visual_work` |
| `w2_ticks` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:109 | engineering_acceptance | `tests::w2_source_split_and_independent_ticks` |
| `w2_tie_order` | W2 | moq-transport/src/i1/dispatch/relay.rs:273 | engineering_acceptance | `sub_public_latch_and_reentry` |
| `w2_timers` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:237 | engineering_acceptance | `tests::w2_relay_ports` |
| `w2_tracks` | W2 | moq-transport/src/i1/fanout.rs:43 | engineering_acceptance | `tests::w2_topology` |
| `w2_trigger` | W2 | moq-transport/src/i1/dispatch/relay.rs:202 | engineering_acceptance | `all_triggers_and_physical_paths` |
| `w2_uncached_members` | W2 | moq-transport/src/i1/dispatch/choice.rs:169 | engineering_acceptance | `actual_selector_call_is_bound_to_anchor` |
| `w2_unreachable` | W2 | moq-transport/src/i1/dispatch/choice.rs:24 | engineering_acceptance | `fifo_commit_and_retained_names` |
| `w2_unsealed_r` | W2 | moq-transport/src/i1/dispatch/relay.rs:200 | engineering_acceptance | `relay_waits_to_seal_after_g` |
| `w2_v1` | W2 | moq-transport/src/i1/dispatch/relay.rs:329 | engineering_acceptance | `lifecycle_cancel_and_siblings` |
| `w2_v1_action` | W2 | moq-transport/src/i1/dispatch/relay.rs:333 | engineering_acceptance | `lifecycle_cancel_and_siblings` |
| `w2_v1_barrier` | W2 | moq-transport/src/i1/dispatch/relay.rs:331 | engineering_acceptance | `lifecycle_cancel_and_siblings` |
| `w2_vacant` | W2 | moq-transport/src/i1/dispatch/choice.rs:100 | engineering_acceptance | `fifo_commit_and_retained_names` |
| `w2_validation` | W2 | moq-transport/src/i1/dispatch/ingress.rs:44 | engineering_acceptance | `malformed_and_ordered_cancel` |
| `w2_wait_release` | W2 | moq-transport/src/i1/dispatch/output.rs:91 | engineering_acceptance | `pre_anchor_capacity_and_release` |
| `w2_waiting` | W2 | moq-transport/src/i1/dispatch/output.rs:134 | engineering_acceptance | `pre_anchor_capacity_and_release` |
| `w2_withdraw` | W2 | moq-transport/src/i1/dispatch/relay.rs:293 | engineering_acceptance | `sub_public_latch_and_reentry` |
| `w2_worker_finish` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:211 | engineering_acceptance | `tests::w2_relay_ports` |
| `w2_wrong_key` | W2 | skew-moq-spike/src/bin/i1_role/controller/barrier.rs:31 | engineering_acceptance | `tests::w2_source_split_and_independent_ticks` |
| `w3_abandon` | W3 | moq-transport/src/session/wiring/sub/relay.rs:174 | engineering_acceptance | `session::wiring::sub::tests::admission_edges` |
| `w3_accounting` | W3 | moq-transport/src/session/wiring/sub/relay.rs:381 | engineering_acceptance | `session::wiring::sub::tests::accounting_race` |
| `w3_activate` | W3 | moq-transport/src/session/wiring/sub/relay.rs:309 | engineering_acceptance | `session::wiring::sub::tests::ordering_and_duplicates` |
| `w3_alias` | W3 | moq-transport/src/session/wiring/sub/mod.rs:153 | engineering_acceptance | `session::wiring::sub::tests::negotiated_limits` |
| `w3_attestation_clock` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:210 | engineering_acceptance | `session::wiring::sub::tests::native_receipt_clock` |
| `w3_available` | W3 | moq-transport/src/session/wiring/sub/relay.rs:215 | engineering_acceptance | `session::wiring::sub::tests::negative_reentry` |
| `w3_barrier_scope` | W3 | moq-transport/src/session/wiring/sub/barrier.rs:57 | engineering_acceptance | `session::wiring::sub::tests::lifecycle_barriers` |
| `w3_body` | W3 | moq-transport/src/session/wiring/sub/relay.rs:264 | engineering_acceptance | `session::wiring::sub::tests::negative_reentry` |
| `w3_callback` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:240 | engineering_acceptance | `session::wiring::sub::tests::wire_session` |
| `w3_cancel` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:79 | engineering_acceptance | `session::wiring::sub::tests::late_binding` |
| `w3_cancel_v1` | W3 | moq-transport/src/session/wiring/sub/barrier.rs:65 | engineering_acceptance | `session::wiring::sub::tests::lifecycle_barriers` |
| `w3_claim` | W3 | moq-transport/src/session/wiring/sub/relay.rs:362 | engineering_acceptance | `session::wiring::sub::tests::withdrawal_before_claim` |
| `w3_control` | W3 | moq-transport/src/session/wiring.rs:261 | engineering_acceptance | `session::wiring::sub::tests::maximum_churn` |
| `w3_control_add` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:100 | engineering_acceptance | `session::wiring::sub::tests::wire_session` |
| `w3_control_admit_time` | W3 | moq-transport/src/session/wiring/sub/relay.rs:129 | engineering_acceptance | `session::wiring::sub::tests::last_prerequisite_clock` |
| `w3_control_allocate` | W3 | moq-transport/src/session/request_id.rs:153 | engineering_acceptance | `session::wiring::sub::tests::wire_session` |
| `w3_control_decode` | W3 | moq-transport/src/session/mod.rs:975 | engineering_acceptance | `session::wiring::sub::tests::wire_session` |
| `w3_control_dequeue` | W3 | moq-transport/src/session/wiring/sub/mod.rs:143 | engineering_acceptance | `session::wiring::sub::tests::wire_session` |
| `w3_control_enqueued` | W3 | moq-transport/src/session/request_id.rs:142 | engineering_acceptance | `session::wiring::sub::tests::wire_session` |
| `w3_control_fifo` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:238 | engineering_acceptance | `session::wiring::sub::tests::wire_session` |
| `w3_control_id` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:93 | engineering_acceptance | `session::wiring::sub::tests::maximum_churn` |
| `w3_control_notified` | W3 | moq-transport/src/session/publisher.rs:976 | engineering_acceptance | `session::wiring::sub::tests::wire_session` |
| `w3_control_remove` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:82 | engineering_acceptance | `session::wiring::sub::tests::wire_session` |
| `w3_control_sent` | W3 | moq-transport/src/session/mod.rs:938 | engineering_acceptance | `session::wiring::sub::tests::wire_session` |
| `w3_control_stamp` | W3 | moq-transport/src/session/wiring.rs:249 | engineering_acceptance | `session::wiring::sub::tests::wire_session` |
| `w3_cross` | W3 | moq-transport/src/session/wiring/sub/relay.rs:348 | engineering_acceptance | `session::wiring::output::sub_cancel_poll_orders` |
| `w3_done_conflict` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:164 | engineering_acceptance | `session::wiring::sub::tests::retired_count` |
| `w3_done_count` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:120 | engineering_acceptance | `session::wiring::sub::tests::retired_count` |
| `w3_done_first` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:152 | engineering_acceptance | `session::wiring::sub::tests::retired_count` |
| `w3_done_retired` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:143 | engineering_acceptance | `session::wiring::sub::tests::delayed_controls` |
| `w3_drain` | W3 | moq-transport/src/session/wiring/sub/relay.rs:130 | engineering_acceptance | `session::wiring::sub::tests::admission_edges` |
| `w3_dupe` | W3 | moq-transport/src/session/wiring.rs:154 | engineering_acceptance | `session::wiring::sub::tests::late_binding` |
| `w3_empty` | W3 | moq-transport/src/serve/subgroup.rs:274 | engineering_acceptance | `session::wiring::sub::tests::frozen_watermark` |
| `w3_fallback` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:40 | engineering_acceptance | `session::wiring::sub::tests::vacancy_and_retry` |
| `w3_fence` | W3 | moq-transport/src/session/wiring/sub/relay.rs:166 | engineering_acceptance | `session::wiring::sub::tests::ordering_and_duplicates` |
| `w3_fifo` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:237 | engineering_acceptance | `session::wiring::sub::tests::fifo_commit_only` |
| `w3_fifo_bind` | W3 | moq-transport/src/session/wiring/sub/setup.rs:37 | engineering_acceptance | `session::wiring::sub::tests::detached_report` |
| `w3_fifo_group` | W3 | moq-transport/src/serve/subgroup.rs:156 | engineering_acceptance | `session::wiring::sub::tests::detached_report` |
| `w3_fifo_owner` | W3 | moq-transport/src/session/wiring/sub/setup.rs:45 | engineering_acceptance | `session::wiring::sub::tests::detached_report` |
| `w3_fifo_pass` | W3 | moq-transport/src/serve/track.rs:134 | engineering_acceptance | `session::wiring::sub::tests::detached_report` |
| `w3_fifo_provenance` | W3 | moq-transport/src/serve/subgroup.rs:390 | engineering_acceptance | `session::wiring::sub::tests::detached_report` |
| `w3_fifo_publication` | W3 | moq-transport/src/session/publisher.rs:464 | engineering_acceptance | `session::wiring::sub::tests::wire_session` |
| `w3_fin_end` | W3 | moq-transport/src/session/wiring/output.rs:254 | engineering_acceptance | `session::wiring::output::terminal_source_clock` |
| `w3_fin_source` | W3 | moq-transport/src/session/wiring/output.rs:383 | engineering_acceptance | `session::wiring::sub::tests::wire_session` |
| `w3_first` | W3 | moq-transport/src/session/wiring/sub/relay.rs:198 | engineering_acceptance | `session::wiring::sub::tests::ordering_and_duplicates` |
| `w3_forward` | W3 | moq-transport/src/session/wiring/sub/mod.rs:33 | engineering_acceptance | `session::wiring::sub::tests::maximum_churn` |
| `w3_fresh` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:96 | engineering_acceptance | `session::wiring::sub::tests::maximum_churn` |
| `w3_full_store` | W3 | moq-transport/src/session/wiring/sub/relay.rs:132 | engineering_acceptance | `session::wiring::sub::tests::full_copy_bound` |
| `w3_growth` | W3 | moq-transport/src/session/request_id.rs:236 | engineering_acceptance | `session::wiring::sub::tests::negotiated_limits` |
| `w3_idcap` | W3 | moq-transport/src/session/wiring.rs:306 | engineering_acceptance | `session::wiring::sub::tests::identity_and_task_limits` |
| `w3_incarnation` | W3 | moq-transport/src/session/wiring.rs:309 | engineering_acceptance | `session::wiring::sub::tests::late_binding` |
| `w3_install` | W3 | moq-transport/src/session/wiring/sub/relay.rs:225 | engineering_acceptance | `session::wiring::sub::tests::negative_reentry` |
| `w3_install_clock` | W3 | moq-transport/src/session/wiring/sub/relay.rs:225 | engineering_acceptance | `session::wiring::sub::tests::last_prerequisite_clock` |
| `w3_join` | W3 | moq-transport/src/session/wiring/sub/relay.rs:304 | engineering_acceptance | `session::wiring::sub::tests::admission_edges` |
| `w3_join_once` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:127 | engineering_acceptance | `session::wiring::sub::tests::late_binding` |
| `w3_join_row` | W3 | moq-transport/src/session/wiring.rs:624 | engineering_acceptance | `session::wiring::sub::tests::supervisor_lifetime` |
| `w3_largest` | W3 | moq-transport/src/session/wiring/sub/relay.rs:200 | engineering_acceptance | `session::wiring::sub::tests::negative_reentry` |
| `w3_latch_clock` | W3 | moq-transport/src/session/wiring/sub/relay.rs:309 | engineering_acceptance | `session::wiring::sub::tests::last_prerequisite_clock` |
| `w3_limits` | W3 | moq-transport/src/session/request_id.rs:85 | engineering_acceptance | `session::wiring::sub::tests::negotiated_limits` |
| `w3_namespace` | W3 | moq-transport/src/session/wiring/sub/setup.rs:54 | engineering_acceptance | `session::wiring::sub::tests::four_session_setup` |
| `w3_ordered` | W3 | moq-transport/src/session/wiring/sub/mod.rs:94 | engineering_acceptance | `session::wiring::sub::tests::ordered_snapshot` |
| `w3_partial` | W3 | moq-transport/src/session/subscriber.rs:1494 | engineering_acceptance | `session::wiring::sub::tests::lifecycle_barriers` |
| `w3_pending` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:86 | engineering_acceptance | `session::wiring::sub::tests::vacancy_and_retry` |
| `w3_permission` | W3 | moq-transport/src/session/wiring/sub/relay.rs:97 | engineering_acceptance | `session::wiring::output::sub_cancel_poll_orders` |
| `w3_physical` | W3 | moq-transport/src/session/wiring/sub/setup.rs:53 | engineering_acceptance | `session::wiring::sub::tests::wire_session` |
| `w3_poll` | W3 | moq-transport/src/session/wiring/output.rs:152 | engineering_acceptance | `session::wiring::output::sub_cancel_poll_orders` |
| `w3_poll_span` | W3 | moq-transport/src/session/wiring/output.rs:154 | engineering_acceptance | `session::wiring::sub::tests::wire_session` |
| `w3_port` | W3 | moq-transport/src/session/wiring/sub/mod.rs:213 | engineering_acceptance | `session::wiring::sub::tests::ordered_snapshot` |
| `w3_prebind` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:67 | engineering_acceptance | `session::wiring::sub::tests::maximum_churn` |
| `w3_prefix` | W3 | moq-transport/src/session/wiring/output.rs:351 | engineering_acceptance | `session::wiring::sub::tests::lifecycle_barriers` |
| `w3_priority` | W3 | moq-transport/src/session/wiring/sub/mod.rs:34 | engineering_acceptance | `session::wiring::sub::tests::maximum_churn` |
| `w3_profile` | W3 | moq-transport/src/session/wiring/sub/mod.rs:115 | engineering_acceptance | `session::wiring::sub::tests::negotiated_limits` |
| `w3_publication` | W3 | moq-transport/src/session/wiring/sub/relay.rs:283 | engineering_acceptance | `session::wiring::sub::tests::admission_edges` |
| `w3_pump` | W3 | moq-transport/src/session/wiring/sub/relay.rs:439 | engineering_acceptance | `session::wiring::sub::tests::pump_retains_integrity` |
| `w3_range` | W3 | moq-transport/src/session/wiring/sub/relay.rs:120 | engineering_acceptance | `session::wiring::sub::tests::frozen_watermark` |
| `w3_raw_reset` | W3 | moq-transport/src/session/wiring/sub/input.rs:69 | engineering_acceptance | `session::wiring::sub::tests::native_reset_boundary` |
| `w3_readback` | W3 | moq-transport/src/session/wiring/sub/setup.rs:111 | engineering_acceptance | `session::wiring::sub::tests::wire_session` |
| `w3_reader` | W3 | moq-transport/src/session/subscriber.rs:1204 | engineering_acceptance | `session::wiring::sub::tests::late_binding` |
| `w3_reader_refusal` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:159 | engineering_acceptance | `session::wiring::sub::tests::refusal_race` |
| `w3_receipt` | W3 | moq-transport/src/session/wiring/sub/input.rs:35 | engineering_acceptance | `session::wiring::sub::tests::native_receipt_clock` |
| `w3_refresh` | W3 | moq-transport/src/session/wiring/sub/relay.rs:273 | engineering_acceptance | `session::wiring::sub::tests::frozen_watermark` |
| `w3_refuse_register` | W3 | moq-transport/src/session/wiring.rs:60 | engineering_acceptance | `session::wiring::sub::tests::refusal_race` |
| `w3_refuse_streams` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:167 | engineering_acceptance | `session::wiring::sub::tests::refusal_race` |
| `w3_refuse_validation` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:205 | engineering_acceptance | `session::wiring::sub::tests::refusal_race` |
| `w3_release` | W3 | moq-transport/src/session/wiring/sub/relay.rs:103 | engineering_acceptance | `session::wiring::sub::tests::negative_reentry` |
| `w3_removal` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:76 | engineering_acceptance | `session::wiring::sub::tests::maximum_churn` |
| `w3_removal_count` | W3 | moq-transport/src/session/wiring/sub/relay.rs:169 | engineering_acceptance | `session::wiring::sub::tests::delayed_controls` |
| `w3_removal_evidence` | W3 | moq-transport/src/session/wiring/sub/relay.rs:239 | engineering_acceptance | `session::wiring::sub::tests::delayed_controls` |
| `w3_removal_fence` | W3 | moq-transport/src/session/wiring/sub/relay.rs:238 | engineering_acceptance | `session::wiring::sub::tests::delayed_controls` |
| `w3_removal_once` | W3 | moq-transport/src/session/wiring/sub/relay.rs:236 | engineering_acceptance | `session::wiring::sub::tests::delayed_controls` |
| `w3_reset` | W3 | moq-transport/src/session/wiring/output.rs:57 | engineering_acceptance | `session::wiring::output::sub_cancel_poll_orders` |
| `w3_reset_end` | W3 | moq-transport/src/session/wiring/output.rs:61 | engineering_acceptance | `session::wiring::output::terminal_source_clock` |
| `w3_reset_scope` | W3 | moq-transport/src/session/wiring/sub/mod.rs:283 | engineering_acceptance | `session::wiring::sub::tests::native_reset_boundary` |
| `w3_response` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:198 | engineering_acceptance | `session::wiring::sub::tests::late_binding` |
| `w3_retention` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:37 | engineering_acceptance | `session::wiring::sub::tests::vacancy_and_retry` |
| `w3_retire` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:110 | engineering_acceptance | `session::wiring::sub::tests::late_binding` |
| `w3_retry` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:169 | engineering_acceptance | `session::wiring::sub::tests::vacancy_and_retry` |
| `w3_revoke_bit` | W3 | moq-transport/src/session/wiring/sub/relay.rs:409 | engineering_acceptance | `session::wiring::sub::tests::revoke_order` |
| `w3_revoke_gate` | W3 | moq-transport/src/session/wiring.rs:181 | engineering_acceptance | `session::wiring::sub::tests::revoke_order` |
| `w3_revoke_sequence` | W3 | moq-transport/src/session/wiring/sub/relay.rs:423 | engineering_acceptance | `session::wiring::sub::tests::revoke_order` |
| `w3_revoke_wake` | W3 | moq-transport/src/session/wiring/sub/relay.rs:176 | engineering_acceptance | `session::wiring::sub::tests::revoke_order` |
| `w3_rollback` | W3 | moq-transport/src/session/wiring/sub/relay.rs:142 | engineering_acceptance | `session::wiring::sub::relay::rejected_offer` |
| `w3_scope` | W3 | moq-transport/src/session/wiring/sub/relay.rs:388 | engineering_acceptance | `session::wiring::sub::tests::stopped_writer_sibling` |
| `w3_sequence` | W3 | moq-transport/src/session/wiring/sub/mod.rs:96 | engineering_acceptance | `session::wiring::sub::tests::ordering_and_duplicates` |
| `w3_setup_after` | W3 | moq-transport/src/session/wiring.rs:235 | engineering_acceptance | `session::wiring::sub::tests::binding_loss` |
| `w3_setup_loss` | W3 | moq-transport/src/session/wiring.rs:241 | engineering_acceptance | `session::wiring::sub::tests::binding_loss` |
| `w3_setup_stage` | W3 | moq-transport/src/session/wiring/sub/setup.rs:48 | engineering_acceptance | `session::wiring::sub::tests::wire_session` |
| `w3_setup_visual` | W3 | moq-transport/src/session/wiring.rs:236 | engineering_acceptance | `session::wiring::sub::tests::binding_loss` |
| `w3_snapshot` | W3 | moq-transport/src/session/wiring/sub/relay.rs:202 | engineering_acceptance | `session::wiring::sub::tests::frozen_watermark` |
| `w3_startup` | W3 | moq-transport/src/session/wiring.rs:607 | engineering_acceptance | `session::wiring::sub::tests::supervisor_lifetime` |
| `w3_stop_code` | W3 | moq-transport/src/session/wiring/output.rs:230 | engineering_acceptance | `session::wiring::sub::tests::stopped_writer_sibling` |
| `w3_strict_g` | W3 | moq-transport/src/session/wiring/sub/relay.rs:299 | engineering_acceptance | `session::wiring::sub::tests::admission_edges` |
| `w3_sub_route` | W3 | moq-transport/src/session/mod.rs:1027 | engineering_acceptance | `session::wiring::sub::tests::wire_session` |
| `w3_target` | W3 | moq-transport/src/session/wiring/sub/mod.rs:37 | engineering_acceptance | `session::wiring::sub::tests::negative_reentry` |
| `w3_task_inline` | W3 | moq-transport/src/session/wiring.rs:613 | engineering_acceptance | `session::wiring::sub::tests::supervisor_lifetime` |
| `w3_task_join` | W3 | moq-transport/src/session/wiring.rs:630 | engineering_acceptance | `session::wiring::sub::tests::supervisor_lifetime` |
| `w3_tasks` | W3 | moq-transport/src/session/wiring/sub/mod.rs:255 | engineering_acceptance | `session::wiring::sub::tests::identity_and_task_limits` |
| `w3_terminal` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:169 | engineering_acceptance | `session::wiring::sub::tests::late_binding` |
| `w3_terminal_cross` | W3 | moq-transport/src/session/wiring/output.rs:80 | engineering_acceptance | `session::wiring::output::terminal_source_clock` |
| `w3_terminal_span` | W3 | moq-transport/src/session/wiring/output.rs:81 | engineering_acceptance | `session::wiring::output::terminal_source_clock` |
| `w3_tick_reset` | W3 | moq-transport/src/session/wiring/sub/mod.rs:284 | engineering_acceptance | `session::wiring::sub::tests::native_reset_boundary` |
| `w3_turn` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:63 | engineering_acceptance | `session::wiring::sub::tests::vacancy_and_retry` |
| `w3_uni` | W3 | moq-transport/src/session/wiring/sub/mod.rs:255 | engineering_acceptance | `session::wiring::sub::tests::identity_and_task_limits` |
| `w3_vacant` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:37 | engineering_acceptance | `session::wiring::sub::tests::vacancy_and_retry` |
| `w3_validate_clock` | W3 | moq-transport/src/session/wiring/sub/relay.rs:283 | engineering_acceptance | `session::wiring::sub::tests::last_prerequisite_clock` |
| `w3_validation` | W3 | moq-transport/src/session/wiring/sub/relay.rs:118 | engineering_acceptance | `session::wiring::sub::tests::admission_edges` |
| `w3_visible` | W3 | moq-transport/src/session/subscriber.rs:1445 | engineering_acceptance | `session::wiring::sub::tests::lifecycle_barriers` |
| `w3_wait_bytes` | W3 | moq-transport/src/session/wiring/sub/relay.rs:72 | engineering_acceptance | `session::wiring::sub::tests::prejoin_capacity` |
| `w3_wait_expiry` | W3 | moq-transport/src/session/wiring/sub/relay.rs:92 | engineering_acceptance | `session::wiring::sub::tests::prejoin_capacity` |
| `w3_wait_fence` | W3 | moq-transport/src/session/wiring/sub/relay.rs:171 | engineering_acceptance | `session::wiring::sub::tests::prejoin_capacity` |
| `w3_wait_join` | W3 | moq-transport/src/session/wiring/sub/relay.rs:308 | engineering_acceptance | `session::wiring::sub::tests::prejoin_capacity` |
| `w3_wait_refs` | W3 | moq-transport/src/session/wiring/sub/relay.rs:72 | engineering_acceptance | `session::wiring::sub::tests::prejoin_capacity` |
| `w3_wake` | W3 | moq-transport/src/session/wiring/sub/relay.rs:176 | engineering_acceptance | `session::wiring::output::sub_cancel_poll_orders` |
| `w3_water` | W3 | moq-transport/src/serve/subgroup.rs:464 | engineering_acceptance | `session::wiring::sub::tests::frozen_watermark` |
| `w3_writer_cause` | W3 | moq-transport/src/session/wiring/sub/relay.rs:387 | engineering_acceptance | `session::wiring::sub::tests::accounting_race` |
| `w4_accept_quiescence` | W4 | moq-transport/src/session/wiring/meter.rs:466 | engineering_acceptance | `session::wiring::meter::w4::raw` |
| `w4_accept_required` | W4 | moq-transport/src/session/wiring/meter.rs:488 | engineering_acceptance | `session::wiring::meter::w4::raw` |
| `w4_accept_result` | W4 | moq-transport/src/session/wiring/meter.rs:463 | engineering_acceptance | `session::wiring::meter::w4::raw` |
| `w4_accept_stop` | W4 | moq-transport/src/session/wiring/meter.rs:450 | engineering_acceptance | `session::wiring::meter::w4::raw` |
| `w4_activate` | W4 | skew-moq-spike/src/bin/i1_role/network.rs:25 | engineering_acceptance | `network::w4_activation` |
| `w4_activate_meter` | W4 | moq-transport/src/session/wiring/meter.rs:424 | engineering_acceptance | `session::wiring::meter::w4::batches` |
| `w4_aggregate` | W4 | moq-transport/src/i1/record.rs:77 | safety_stop | `i1::record::w4_aggregate_and_burst` |
| `w4_all_inventories` | W4 | i2/capture/native.py:249 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_meter` |
| `w4_burst_all` | W4 | i2/capture/storage.py:122 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_burst` |
| `w4_burst_counts` | W4 | i2/capture/storage.py:135 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_burst` |
| `w4_burst_occupied` | W4 | i2/capture/storage.py:137 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_burst` |
| `w4_burst_width` | W4 | i2/capture/storage.py:128 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_burst` |
| `w4_carrier_D` | W4 | skew-moq-spike/src/bin/i1_role/network.rs:90 | engineering_acceptance | `network::w4_window_rows` |
| `w4_carrier_end` | W4 | skew-moq-spike/src/bin/i1_role/network.rs:102 | engineering_acceptance | `network::w4_window_rows` |
| `w4_carrier_peer` | W4 | skew-moq-spike/src/bin/i1_role/network.rs:97 | engineering_acceptance | `network::w4_window_rows` |
| `w4_cursor_overflow` | W4 | moq-transport/src/session/wiring/meter.rs:87 | engineering_acceptance | `session::wiring::meter::w4::suffix` |
| `w4_disposal` | W4 | skew-moq-spike/src/bin/i1_role/network.rs:126 | safety_stop | `network::w4_disposals` |
| `w4_extend` | W4 | moq-transport/src/i1/record.rs:220 | engineering_acceptance | `i1::record::w4_extension` |
| `w4_extend_limit` | W4 | moq-transport/src/i1/record.rs:219 | engineering_acceptance | `i1::record::w4_extension` |
| `w4_freeze_first` | W4 | i2/capture/storage.py:322 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_score_set` |
| `w4_freeze_link` | W4 | i2/capture/storage.py:356 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_score_set` |
| `w4_freeze_raw` | W4 | i2/capture/storage.py:326 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_correction` |
| `w4_freeze_set` | W4 | i2/capture/storage.py:324 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_correction` |
| `w4_guard_cpu` | W4 | i2/capture/safety.py:24 | safety_stop | `i2.tests.capture.test_capture.Capture.test_process` |
| `w4_guard_roster` | W4 | i2/capture/safety.py:32 | safety_stop | `i2.tests.capture.test_capture.Capture.test_process` |
| `w4_guard_rss` | W4 | i2/capture/safety.py:25 | safety_stop | `i2.tests.capture.test_capture.Capture.test_process` |
| `w4_loss_stop` | W4 | moq-transport/src/i1/record.rs:190 | engineering_acceptance | `i1::record::w4_reservation` |
| `w4_meter_branches` | W4 | moq-transport/src/session/wiring/meter.rs:266 | engineering_acceptance | `session::wiring::meter::w4::batches` |
| `w4_meter_counters` | W4 | moq-transport/src/session/wiring/meter.rs:293 | engineering_acceptance | `session::wiring::meter::w4::batches` |
| `w4_meter_pending` | W4 | moq-transport/src/session/wiring/meter.rs:282 | engineering_acceptance | `session::wiring::meter::w4::batches` |
| `w4_meter_sequence` | W4 | moq-transport/src/session/wiring/meter.rs:269 | engineering_acceptance | `session::wiring::meter::w4::batches` |
| `w4_meter_stats` | W4 | moq-transport/src/session/wiring/meter.rs:295 | engineering_acceptance | `session::wiring::meter::w4::batches` |
| `w4_meter_writer` | W4 | moq-transport/src/session/wiring/meter.rs:306 | engineering_acceptance | `session::wiring::meter::w4::batches` |
| `w4_monitor_epoch` | W4 | moq-transport/src/session/wiring/meter.rs:314 | engineering_acceptance | `session::wiring::meter::w4::shutdown` |
| `w4_monitor_final` | W4 | moq-transport/src/session/wiring/meter.rs:338 | engineering_acceptance | `session::wiring::meter::w4::shutdown` |
| `w4_monitor_lifetime` | W4 | moq-transport/src/session/wiring/meter.rs:331 | engineering_acceptance | `session::wiring::meter::w4::shutdown` |
| `w4_monitor_proof` | W4 | i2/capture/native.py:279 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_shutdown_grid` |
| `w4_monitor_skip` | W4 | moq-transport/src/session/wiring/meter.rs:333 | engineering_acceptance | `session::wiring::meter::w4::shutdown` |
| `w4_monitor_unique` | W4 | moq-transport/src/session/wiring/meter.rs:228 | engineering_acceptance | `session::wiring::meter::w4::shutdown` |
| `w4_native_batch` | W4 | i2/capture/native.py:175 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_meter` |
| `w4_native_budget` | W4 | i2/capture/storage.py:202 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_native` |
| `w4_native_final_fence` | W4 | i2/capture/native.py:207 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_meter` |
| `w4_native_pending_set` | W4 | i2/capture/native.py:66 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_meter` |
| `w4_native_session` | W4 | i2/capture/native.py:152 | treatment_validity | `i2.tests.capture.test_capture.Capture.test_meter` |
| `w4_native_tail_loss` | W4 | i2/capture/native.py:208 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_meter` |
| `w4_native_terminal` | W4 | i2/capture/native.py:265 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_meter` |
| `w4_order_journal` | W4 | moq-transport/src/i1/record.rs:16 | engineering_acceptance | `i1::record::w4_aggregate_and_burst` |
| `w4_pacing_only` | W4 | i2/capture/telemetry.py:58 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_press_exposure` |
| `w4_pack` | W4 | moq-transport/src/i1/record.rs:436 | engineering_acceptance | `i1::record::w4_aggregate_and_burst` |
| `w4_poll_cursor` | W4 | i2/capture/transport.py:277 | treatment_validity | `i2.tests.capture.test_capture.Capture.test_identity_and_cursor` |
| `w4_polls` | W4 | i2/capture/transport.py:278 | treatment_validity | `i2.tests.capture.test_capture.Capture.test_identity_and_cursor` |
| `w4_quinn_ack` | W4 | i2/capture/quinn.py:116 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_quinn_append` | W4 | i2/capture/quinn.py:123 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_quinn_disposal` | W4 | i2/capture/quinn.py:49 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_quinn_double` | W4 | i2/capture/quinn.py:131 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_quinn_enable` | W4 | i2/capture/quinn.py:29 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_quinn_fin` | W4 | i2/capture/quinn.py:111 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_quinn_initial_rx` | W4 | i2/capture/quinn.py:147 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_quinn_length` | W4 | i2/capture/quinn.py:131 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_quinn_observer` | W4 | i2/capture/quinn.py:61 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_quinn_order` | W4 | i2/capture/quinn.py:99 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_quinn_overflow` | W4 | i2/capture/quinn.py:52 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_quinn_reset` | W4 | i2/capture/quinn.py:126 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_quinn_retry` | W4 | i2/capture/quinn.py:114 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_quinn_rx_tail` | W4 | i2/capture/quinn.py:137 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_quinn_send` | W4 | i2/capture/quinn.py:111 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_quinn_tag` | W4 | i2/capture/quinn.py:131 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_quinn_tx_tail` | W4 | i2/capture/quinn.py:138 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_quinn_wire_length` | W4 | i2/capture/quinn.py:146 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_raw_cursor` | W4 | moq-transport/src/session/wiring/meter.rs:473 | endpoint_availability | `session::wiring::meter::w4::raw` |
| `w4_raw_end` | W4 | moq-transport/src/session/wiring/meter.rs:488 | endpoint_availability | `session::wiring::meter::w4::raw` |
| `w4_read_return` | W4 | moq-transport/src/session/reader.rs:118 | endpoint_availability | `session::reader::w4_read_return` |
| `w4_receiver_absence` | W4 | i2/capture/receiver.py:308 | endpoint_availability | `i2.tests.capture.test_capture.Capture.test_absence` |
| `w4_receiver_alias` | W4 | i2/capture/receiver.py:191 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_receiver_integrity` |
| `w4_receiver_arm` | W4 | i2/capture/receiver.py:307 | endpoint_availability | `i2.tests.capture.test_capture.Capture.test_absence` |
| `w4_receiver_clock` | W4 | i2/capture/receiver.py:287 | endpoint_availability | `i2.tests.capture.test_capture.Capture.test_absence` |
| `w4_receiver_cursor` | W4 | i2/capture/receiver.py:200 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_receiver_integrity` |
| `w4_receiver_horizon` | W4 | i2/capture/receiver.py:314 | endpoint_availability | `i2.tests.capture.test_capture.Capture.test_horizons` |
| `w4_receiver_inventory` | W4 | i2/capture/receiver.py:212 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_receiver_integrity` |
| `w4_receiver_io_order` | W4 | i2/capture/receiver.py:184 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_receiver_integrity` |
| `w4_receiver_pre_alias` | W4 | i2/capture/receiver.py:262 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_receiver_integrity` |
| `w4_receiver_raw` | W4 | i2/capture/receiver.py:91 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_horizons` |
| `w4_receiver_receipt` | W4 | i2/capture/receiver.py:269 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_receiver_integrity` |
| `w4_receiver_seal` | W4 | i2/capture/receiver.py:126 | endpoint_availability | `i2.tests.capture.test_capture.Capture.test_loss_terminal` |
| `w4_receiver_terminal` | W4 | i2/capture/receiver.py:289 | endpoint_availability | `i2.tests.capture.test_capture.Capture.test_absence` |
| `w4_receiver_validation` | W4 | i2/capture/receiver.py:285 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_receiver_integrity` |
| `w4_report_alias` | W4 | moq-transport/src/session/wiring/meter.rs:139 | treatment_validity | `session::wiring::meter::w4::reporter` |
| `w4_report_request` | W4 | moq-transport/src/session/wiring/meter.rs:434 | treatment_validity | `session::wiring::meter::w4::reporter` |
| `w4_reservation` | W4 | moq-transport/src/i1/record.rs:74 | engineering_acceptance | `i1::record::w4_reservation` |
| `w4_reservation_min` | W4 | moq-transport/src/i1/record.rs:161 | engineering_acceptance | `i1::record::w4_reservation` |
| `w4_reservation_required` | W4 | moq-transport/src/i1/record.rs:155 | engineering_acceptance | `i1::record::w4_reservation` |
| `w4_retain_prior` | W4 | i2/capture/storage.py:318 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_correction` |
| `w4_rx_admission_stop` | W4 | i2/capture/receiver.py:367 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_native_ingress` |
| `w4_rx_attempts` | W4 | i2/capture/receiver.py:374 | endpoint_availability | `i2.tests.capture.test_capture.Capture.test_native_ingress` |
| `w4_rx_audit_period` | W4 | i2/capture/receiver.py:112 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_partition` |
| `w4_rx_binding` | W4 | i2/capture/receiver.py:283 | endpoint_availability | `i2.tests.capture.test_capture.Capture.test_identity_and_cursor` |
| `w4_rx_child` | W4 | i2/capture/receiver.py:359 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_native_ingress` |
| `w4_rx_digest` | W4 | i2/capture/receiver.py:282 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_attestation` |
| `w4_rx_endpoint` | W4 | i2/capture/receiver.py:112 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_partition` |
| `w4_rx_exit` | W4 | i2/capture/receiver.py:369 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_native_ingress` |
| `w4_rx_frame` | W4 | i2/capture/receiver.py:242 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_partition` |
| `w4_rx_key` | W4 | i2/capture/receiver.py:307 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_partition` |
| `w4_rx_native_stamp` | W4 | i2/capture/receiver.py:169 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_attestation` |
| `w4_rx_native_through` | W4 | i2/capture/receiver.py:392 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_native_ingress` |
| `w4_rx_partial` | W4 | i2/capture/receiver.py:262 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_partition` |
| `w4_rx_partition` | W4 | i2/capture/receiver.py:226 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_partition` |
| `w4_rx_positive_clock` | W4 | i2/capture/receiver.py:283 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_identity_and_cursor` |
| `w4_rx_prefix` | W4 | i2/capture/receiver.py:232 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_partition` |
| `w4_rx_ref` | W4 | i2/capture/receiver.py:173 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_attestation` |
| `w4_rx_result` | W4 | i2/capture/receiver.py:72 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_attestation` |
| `w4_rx_result_native` | W4 | i2/capture/receiver.py:344 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_native_ingress` |
| `w4_rx_span_result` | W4 | i2/capture/receiver.py:377 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_raw_boundary` |
| `w4_rx_stop_cause` | W4 | i2/capture/receiver.py:107 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_receiver_integrity` |
| `w4_rx_stop_gap` | W4 | i2/capture/receiver.py:292 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_native_ingress` |
| `w4_rx_stream_end` | W4 | i2/capture/receiver.py:375 | endpoint_availability | `i2.tests.capture.test_capture.Capture.test_native_ingress` |
| `w4_rx_track` | W4 | i2/capture/receiver.py:118 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_partition` |
| `w4_safety_end` | W4 | i2/capture/safety.py:103 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_reap` |
| `w4_safety_exit` | W4 | i2/capture/safety.py:68 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_reap` |
| `w4_safety_generation` | W4 | i2/capture/safety.py:107 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_reap` |
| `w4_safety_grid` | W4 | i2/capture/safety.py:84 | safety_stop | `i2.tests.capture.test_capture.Capture.test_safety` |
| `w4_safety_high_water` | W4 | i2/capture/safety.py:53 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_guard_start` |
| `w4_safety_hwm` | W4 | i2/capture/safety.py:76 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_reap` |
| `w4_safety_independent` | W4 | i2/capture/safety.py:148 | safety_stop | `i2.tests.capture.test_capture.Capture.test_guard` |
| `w4_safety_late` | W4 | i2/capture/safety.py:124 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_guard_start` |
| `w4_safety_output` | W4 | i2/capture/safety.py:58 | safety_stop | `i2.tests.capture.test_capture.Capture.test_safety` |
| `w4_safety_peaks` | W4 | i2/capture/safety.py:54 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_safety` |
| `w4_safety_roster` | W4 | i2/capture/safety.py:49 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_safety` |
| `w4_safety_rss` | W4 | i2/capture/safety.py:57 | safety_stop | `i2.tests.capture.test_capture.Capture.test_safety` |
| `w4_safety_slip` | W4 | i2/capture/safety.py:102 | safety_stop | `i2.tests.capture.test_capture.Capture.test_safety` |
| `w4_safety_usage` | W4 | i2/capture/safety.py:75 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_reap` |
| `w4_same_raw` | W4 | i2/capture/storage.py:353 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_score_set` |
| `w4_score_review` | W4 | i2/capture/storage.py:352 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_score_set` |
| `w4_score_unreviewed` | W4 | i2/capture/storage.py:320 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_score_set` |
| `w4_seal_sticky` | W4 | moq-transport/src/i1/record.rs:276 | engineering_acceptance | `i1::record::w4_reservation` |
| `w4_series_attempt` | W4 | i2/capture/storage.py:270 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_reservations` |
| `w4_series_bound` | W4 | i2/capture/storage.py:241 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_quota` |
| `w4_series_common` | W4 | i2/capture/storage.py:265 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_reservations` |
| `w4_series_conserve` | W4 | i2/capture/storage.py:296 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_upgrade` |
| `w4_series_debit` | W4 | i2/capture/storage.py:339 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_partial_write` |
| `w4_series_delta` | W4 | i2/capture/storage.py:295 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_upgrade` |
| `w4_series_failure` | W4 | i2/capture/storage.py:344 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_partial_write` |
| `w4_series_ledger` | W4 | i2/capture/storage.py:263 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_quota` |
| `w4_series_lock` | W4 | i2/capture/storage.py:297 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_upgrade` |
| `w4_series_media` | W4 | i2/capture/storage.py:57 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_reservations` |
| `w4_series_native` | W4 | i2/capture/storage.py:302 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_reservations` |
| `w4_series_order` | W4 | i2/capture/storage.py:236 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_reservations` |
| `w4_series_pending` | W4 | i2/capture/storage.py:320 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_reservations` |
| `w4_series_promote` | W4 | i2/capture/storage.py:248 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_reservations` |
| `w4_series_release` | W4 | i2/capture/storage.py:247 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_reservations` |
| `w4_series_setup` | W4 | i2/capture/storage.py:57 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_reservations` |
| `w4_series_start` | W4 | i2/capture/storage.py:258 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_quota` |
| `w4_series_udp` | W4 | i2/capture/storage.py:58 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_reservations` |
| `w4_series_unique` | W4 | i2/capture/storage.py:280 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_upgrade` |
| `w4_settle_disposal` | W4 | i2/capture/native.py:297 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_terminal` |
| `w4_socket_D` | W4 | moq-native-ietf/src/i1_socket.rs:76 | engineering_acceptance | `i1_socket::w4_socket_cut` |
| `w4_socket_order` | W4 | moq-native-ietf/src/i1_socket.rs:68 | treatment_validity | `i1_socket::w4_socket_cut` |
| `w4_socket_read` | W4 | moq-native-ietf/src/i1_socket.rs:95 | engineering_acceptance | `i1_socket::w4_return_clock` |
| `w4_socket_rx_stamp` | W4 | moq-native-ietf/src/i1_socket.rs:225 | engineering_acceptance | `i1_socket::w4_return_clock` |
| `w4_socket_subtotal` | W4 | moq-native-ietf/src/i1_socket.rs:73 | engineering_acceptance | `i1_socket::w4_socket_cut` |
| `w4_socket_tx_stamp` | W4 | moq-native-ietf/src/i1_socket.rs:208 | engineering_acceptance | `i1_socket::w4_return_clock` |
| `w4_socket_write` | W4 | moq-native-ietf/src/i1_socket.rs:207 | engineering_acceptance | `i1_socket::w4_return_clock` |
| `w4_source_digest` | W4 | i2/capture/native.py:332 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_source` |
| `w4_source_seal` | W4 | i2/capture/native.py:323 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_source` |
| `w4_storage_charge` | W4 | i2/capture/storage.py:416 | safety_stop | `i2.tests.capture.test_capture.Capture.test_churn` |
| `w4_storage_growth` | W4 | i2/capture/storage.py:337 | safety_stop | `i2.tests.capture.test_capture.Capture.test_quota` |
| `w4_storage_journal` | W4 | i2/capture/storage.py:197 | safety_stop | `i2.tests.capture.test_capture.Capture.test_native` |
| `w4_storage_limit` | W4 | i2/capture/storage.py:334 | safety_stop | `i2.tests.capture.test_capture.Capture.test_quota` |
| `w4_storage_picture` | W4 | i2/capture/storage.py:374 | safety_stop | `i2.tests.capture.test_capture.Capture.test_media` |
| `w4_storage_reserve` | W4 | i2/capture/storage.py:244 | safety_stop | `i2.tests.capture.test_capture.Capture.test_quota` |
| `w4_storage_store` | W4 | i2/capture/storage.py:381 | safety_stop | `i2.tests.capture.test_capture.Capture.test_media` |
| `w4_storage_task` | W4 | i2/capture/storage.py:427 | safety_stop | `i2.tests.capture.test_capture.Capture.test_churn` |
| `w4_storage_trailer` | W4 | i2/capture/storage.py:160 | safety_stop | `i2.tests.capture.test_capture.Capture.test_native` |
| `w4_suffix` | W4 | moq-transport/src/session/wiring/meter.rs:112 | treatment_validity | `session::wiring::meter::w4::suffix` |
| `w4_suffix_claim` | W4 | moq-transport/src/session/wiring/meter.rs:155 | treatment_validity | `session::wiring::meter::w4::suffix` |
| `w4_tail` | W4 | skew-moq-spike/src/bin/i1_role/network.rs:127 | engineering_acceptance | `network::w4_disposals` |
| `w4_telemetry_block` | W4 | i2/capture/telemetry.py:59 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_grid` |
| `w4_telemetry_carrier` | W4 | i2/capture/telemetry.py:193 | treatment_validity | `i2.tests.capture.test_capture.Capture.test_handshake` |
| `w4_telemetry_closing` | W4 | i2/capture/telemetry.py:63 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_grid` |
| `w4_telemetry_continuous` | W4 | i2/capture/telemetry.py:104 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_pressure` |
| `w4_telemetry_grid` | W4 | i2/capture/telemetry.py:74 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_grid` |
| `w4_telemetry_handshake` | W4 | i2/capture/telemetry.py:202 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_handshake` |
| `w4_telemetry_live` | W4 | i2/capture/telemetry.py:101 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_pressure` |
| `w4_telemetry_overlap` | W4 | i2/capture/telemetry.py:104 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_pressure` |
| `w4_telemetry_pressure` | W4 | i2/capture/telemetry.py:131 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_pressure` |
| `w4_telemetry_service` | W4 | i2/capture/telemetry.py:130 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_pressure` |
| `w4_telemetry_socket_bin` | W4 | i2/capture/telemetry.py:166 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_bins` |
| `w4_telemetry_socket_drop` | W4 | i2/capture/telemetry.py:148 | treatment_validity | `i2.tests.capture.test_capture.Capture.test_bins` |
| `w4_tm_bins` | W4 | i2/capture/telemetry.py:151 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_bins` |
| `w4_tm_bounds` | W4 | i2/capture/native.py:288 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_shutdown_grid` |
| `w4_tm_counts` | W4 | i2/capture/telemetry.py:170 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_bins` |
| `w4_tm_cut` | W4 | i2/capture/telemetry.py:185 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_bins` |
| `w4_tm_gro` | W4 | i2/capture/telemetry.py:177 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_bins` |
| `w4_tm_initial` | W4 | i2/capture/telemetry.py:200 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_bins` |
| `w4_tm_interval` | W4 | i2/capture/telemetry.py:46 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_shutdown_grid` |
| `w4_tm_iter` | W4 | i2/capture/telemetry.py:114 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_iterators` |
| `w4_tm_peer` | W4 | i2/capture/telemetry.py:153 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_bins` |
| `w4_tm_segments` | W4 | i2/capture/telemetry.py:174 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_bins` |
| `w4_tm_sequence` | W4 | i2/capture/telemetry.py:157 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_bins` |
| `w4_tm_timeline` | W4 | i2/capture/telemetry.py:146 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_bins` |
| `w4_transport_abandon` | W4 | i2/capture/transport.py:375 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_blocked_open` |
| `w4_transport_accepted` | W4 | i2/capture/transport.py:367 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_cut` |
| `w4_transport_branch_lost` | W4 | i2/capture/transport.py:24 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_branch` |
| `w4_transport_branch_order` | W4 | i2/capture/transport.py:29 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_branch` |
| `w4_transport_branch_seq` | W4 | i2/capture/transport.py:27 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_branch` |
| `w4_transport_branch_tail` | W4 | i2/capture/transport.py:33 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_branch` |
| `w4_transport_credit_disposal` | W4 | i2/capture/transport.py:124 | treatment_validity | `i2.tests.capture.test_capture.Capture.test_credit` |
| `w4_transport_credit_max` | W4 | i2/capture/transport.py:77 | treatment_validity | `i2.tests.capture.test_capture.Capture.test_credit` |
| `w4_transport_credit_refused` | W4 | i2/capture/transport.py:88 | treatment_validity | `i2.tests.capture.test_capture.Capture.test_credit` |
| `w4_transport_cut` | W4 | i2/capture/transport.py:353 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_cut` |
| `w4_transport_deltas` | W4 | i2/capture/transport.py:331 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_cut` |
| `w4_transport_fault` | W4 | i2/capture/transport.py:433 | safety_stop | `i2.tests.capture.test_capture.Capture.test_settlement` |
| `w4_transport_initial` | W4 | i2/capture/transport.py:46 | treatment_validity | `i2.tests.capture.test_capture.Capture.test_readbacks` |
| `w4_transport_overload` | W4 | i2/capture/transport.py:440 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_overload` |
| `w4_transport_pending` | W4 | i2/capture/transport.py:391 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_malformed` |
| `w4_transport_proof` | W4 | i2/capture/transport.py:425 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_settlement` |
| `w4_transport_range_ack` | W4 | i2/capture/transport.py:206 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_cut` |
| `w4_transport_range_contiguous` | W4 | i2/capture/transport.py:183 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_malformed` |
| `w4_transport_range_limit` | W4 | i2/capture/transport.py:196 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_malformed` |
| `w4_transport_range_poll` | W4 | i2/capture/transport.py:363 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_cut` |
| `w4_transport_range_reset` | W4 | i2/capture/transport.py:210 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_cut` |
| `w4_transport_range_union` | W4 | i2/capture/transport.py:199 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_cut` |
| `w4_transport_range_unpack` | W4 | i2/capture/transport.py:19 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_branch` |
| `w4_transport_unsettled` | W4 | i2/capture/transport.py:431 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_settlement` |
| `w4_trigger_time` | W4 | i2/capture/telemetry.py:106 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_press_exposure` |
| `w4_tx_a6` | W4 | i2/capture/native.py:180 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_meter` |
| `w4_tx_a6_counters` | W4 | i2/capture/native.py:54 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_meter` |
| `w4_tx_early` | W4 | i2/capture/native.py:252 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_terminal` |
| `w4_tx_early_cut` | W4 | i2/capture/transport.py:379 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_early_queue` |
| `w4_tx_fence` | W4 | i2/capture/native.py:307 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_terminal` |
| `w4_tx_gate` | W4 | i2/capture/transport.py:442 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_overload` |
| `w4_tx_infra` | W4 | i2/capture/transport.py:99 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_credit` |
| `w4_tx_live` | W4 | i2/capture/native.py:299 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_terminal` |
| `w4_tx_lock_seq` | W4 | i2/capture/transport.py:249 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_ties` |
| `w4_tx_member` | W4 | i2/capture/transport.py:97 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_open_join` |
| `w4_tx_missing_d` | W4 | i2/capture/transport.py:436 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_overload` |
| `w4_tx_offer_tie` | W4 | i2/capture/transport.py:321 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_ties` |
| `w4_tx_open_id` | W4 | i2/capture/transport.py:91 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_open_join` |
| `w4_tx_ordinal` | W4 | i2/capture/transport.py:308 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_ties` |
| `w4_tx_poll_tie` | W4 | i2/capture/transport.py:327 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_ties` |
| `w4_tx_prefix` | W4 | i2/capture/native.py:34 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_meter` |
| `w4_tx_release` | W4 | i2/capture/transport.py:170 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_release` |
| `w4_tx_release_fin` | W4 | i2/capture/transport.py:170 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_release` |
| `w4_tx_release_full` | W4 | i2/capture/transport.py:171 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_release` |
| `w4_tx_resend` | W4 | i2/capture/transport.py:187 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_release` |
| `w4_tx_stream` | W4 | i2/capture/transport.py:94 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_open_join` |
| `w4_tx_stream_binding` | W4 | i2/capture/transport.py:302 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_ties` |
| `w4_tx_terminal` | W4 | i2/capture/transport.py:434 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_overload` |
| `w4_tx_wait` | W4 | i2/capture/transport.py:123 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_credit` |
| `w4_tx_writer` | W4 | i2/capture/transport.py:433 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_overload` |
| `w4_tx_writer_progress` | W4 | i2/capture/native.py:47 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_meter` |
| `w4_wait_pictures` | W4 | i2/capture/storage.py:423 | safety_stop | `i2.tests.capture.test_capture.Capture.test_churn` |
| `w4_window_binding` | W4 | i2/capture/telemetry.py:157 | treatment_validity | `i2.tests.capture.test_capture.Capture.test_bins` |
| `w4_write_class` | W4 | i2/capture/telemetry.py:85 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_press_exposure` |
| `w4_writer_accept` | W4 | i2/capture/native.py:245 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_writer_join` |
| `w4_writer_all` | W4 | i2/capture/native.py:232 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_writer_join` |
| `w4_writer_id` | W4 | i2/capture/native.py:237 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_writer_join` |
| `w4_writer_offer` | W4 | i2/capture/native.py:231 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_writer_join` |
| `w4_writer_open` | W4 | i2/capture/native.py:242 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_writer_join` |
| `w4_writer_poll_seq` | W4 | i2/capture/native.py:125 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_writer_join` |
| `w4_writer_state` | W4 | i2/capture/native.py:246 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_writer_join` |
| `w5_accepted` | W5 | i2/replay/work.py:264 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_jobs` |
| `w5_add` | W5 | i2/replay/sub.py:399 | endpoint_availability | `i2.tests.replay.test_join.Joined.test_add` |
| `w5_admission` | W5 | i2/replay/work.py:187 | treatment_validity | `i2.tests.replay.test_join.Joined.test_physical` |
| `w5_age_limit` | W5 | i2/replay/choice.py:156 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_ties` |
| `w5_attempt` | W5 | i2/validity/__init__.py:317 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_dependencies` |
| `w5_authority` | W5 | i2/validity/__init__.py:329 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_priority` |
| `w5_availability` | W5 | i2/replay/sub.py:226 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_switch` |
| `w5_barrier` | W5 | i2/replay/__init__.py:120 | treatment_validity | `i2.tests.replay.test_join.Joined.test_barriers` |
| `w5_base` | W5 | i2/replay/choice.py:68 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_fixed` |
| `w5_bitmap` | W5 | i2/replay/choice.py:113 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_endpoints` |
| `w5_blind` | W5 | i2/replay/choice.py:54 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_fixed` |
| `w5_bound` | W5 | i2/replay/evidence.py:369 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_crossed` |
| `w5_boundary` | W5 | i2/validity/__init__.py:146 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_final` |
| `w5_budget` | W5 | i2/replay/choice.py:60 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_fixed` |
| `w5_cancel` | W5 | i2/replay/work.py:76 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_gates` |
| `w5_cause` | W5 | i2/replay/sub.py:246 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_switch` |
| `w5_censor` | W5 | i2/replay/sub.py:406 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_useful` |
| `w5_chain` | W5 | i2/replay/__init__.py:102 | treatment_validity | `i2.tests.replay.test_join.Joined.test_exercises` |
| `w5_changes` | W5 | i2/replay/sub.py:302 | treatment_validity | `i2.tests.replay.test_join.Joined.test_changes` |
| `w5_charge` | W5 | i2/replay/work.py:41 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_charge` |
| `w5_churn` | W5 | i2/replay/choice.py:206 | engineering_acceptance | `i2.tests.replay.test_choices.Arithmetic.test_churn` |
| `w5_class` | W5 | i2/validity/__init__.py:212 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_scope` |
| `w5_cleanup` | W5 | i2/validity/__init__.py:148 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_final` |
| `w5_clone` | W5 | i2/replay/__init__.py:107 | treatment_validity | `i2.tests.replay.test_join.Joined.test_exercises` |
| `w5_closed` | W5 | i2/replay/work.py:367 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_jobs` |
| `w5_closing` | W5 | i2/replay/meter.py:98 | engineering_acceptance | `i2.tests.replay.test_meter.Meter.test_m6` |
| `w5_closure_path` | W5 | i2/replay/evidence.py:320 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_crossed` |
| `w5_closure_time` | W5 | i2/replay/evidence.py:323 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_crossed` |
| `w5_comparison` | W5 | i2/replay/__init__.py:184 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_comparison` |
| `w5_controls` | W5 | i2/replay/sub.py:184 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_setup` |
| `w5_cost` | W5 | i2/replay/work.py:272 | treatment_validity | `i2.tests.replay.test_join.Joined.test_physical` |
| `w5_coverage` | W5 | i2/replay/evidence.py:355 | endpoint_availability | `i2.tests.replay.test_evidence.Evidence.test_receiver` |
| `w5_crossed` | W5 | i2/replay/evidence.py:242 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_crossed` |
| `w5_cut_classes` | W5 | i2/replay/meter.py:353 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_cut_inventory` |
| `w5_cut_count` | W5 | i2/replay/meter.py:356 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_cut_inventory` |
| `w5_cyclic` | W5 | i2/replay/choice.py:27 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_arms` |
| `w5_deadline` | W5 | i2/replay/evidence.py:371 | endpoint_availability | `i2.tests.replay.test_evidence.Evidence.test_receiver` |
| `w5_decision` | W5 | i2/replay/timing.py:179 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_trigger` |
| `w5_deferred` | W5 | i2/hook_merge.py:90 | engineering_acceptance | `i2.tests.replay.test_merge.Merge.test_integrity` |
| `w5_delays` | W5 | i2/replay/timing.py:319 | endpoint_availability | `i2.tests.replay.test_join.Joined.test_dispatch` |
| `w5_delivery` | W5 | i2/replay/timing.py:113 | treatment_validity | `i2.tests.replay.test_join.Joined.test_history` |
| `w5_dependencies` | W5 | i2/validity/__init__.py:176 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_dependencies` |
| `w5_diagnostic` | W5 | i2/validity/__init__.py:280 | endpoint_availability | `i2.tests.replay.test_validity.Validity.test_priority` |
| `w5_diagnostic_role` | W5 | i2/replay/evidence.py:38 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_scope` |
| `w5_digest` | W5 | i2/replay/timing.py:181 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_trigger` |
| `w5_dispatch` | W5 | i2/replay/work.py:10 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_reentry` |
| `w5_disposal` | W5 | i2/replay/meter.py:357 | treatment_validity | `i2.tests.replay.test_meter.Meter.test_cut` |
| `w5_duplicate` | W5 | i2/replay/work.py:10 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_reentry` |
| `w5_duplicate_edit` | W5 | i2/hook_merge.py:60 | engineering_acceptance | `i2.tests.replay.test_merge.Merge.test_integrity` |
| `w5_early` | W5 | i2/replay/link.py:75 | treatment_validity | `i2.tests.replay.test_meter.Meter.test_link` |
| `w5_edge` | W5 | i2/replay/link.py:36 | treatment_validity | `i2.tests.replay.test_meter.Meter.test_link` |
| `w5_effective` | W5 | i2/replay/sub.py:274 | endpoint_availability | `i2.tests.replay.test_join.Joined.test_add` |
| `w5_eligible` | W5 | i2/replay/choice.py:112 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_endpoints` |
| `w5_eligible_offer` | W5 | i2/replay/__init__.py:138 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_switch` |
| `w5_equal_g` | W5 | i2/replay/timing.py:175 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_equal_g` |
| `w5_exercise` | W5 | i2/replay/__init__.py:191 | engineering_acceptance | `i2.tests.replay.test_evidence.Evidence.test_empty` |
| `w5_expected_jobs` | W5 | i2/replay/meter.py:281 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_cut_inventory` |
| `w5_exposure` | W5 | i2/replay/meter.py:131 | engineering_acceptance | `i2.tests.replay.test_meter.Meter.test_m6` |
| `w5_external_role` | W5 | i2/validity/__init__.py:87 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_external` |
| `w5_external_witness` | W5 | i2/validity/__init__.py:88 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_external` |
| `w5_failure_origin` | W5 | i1/hooks.py:41 | engineering_acceptance | `i2.tests.replay.test_merge.Merge.test_failure_origin` |
| `w5_failure_reason` | W5 | i1/hooks.py:59 | engineering_acceptance | `i2.tests.replay.test_merge.Merge.test_failure_origin` |
| `w5_fence` | W5 | i2/replay/sub.py:28 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_intervals` |
| `w5_fifo` | W5 | i2/replay/timing.py:107 | treatment_validity | `i2.tests.replay.test_join.Joined.test_history` |
| `w5_fifo_stream` | W5 | i2/replay/work.py:301 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_terminal_stream` |
| `w5_first` | W5 | i2/replay/timing.py:131 | treatment_validity | `i2.tests.replay.test_join.Joined.test_history` |
| `w5_first_ready` | W5 | i2/replay/work.py:182 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_gates` |
| `w5_freeze_age` | W5 | i2/replay/timing.py:343 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_lags` |
| `w5_freeze_order` | W5 | i2/replay/timing.py:274 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_commit` |
| `w5_fresh` | W5 | i2/replay/choice.py:146 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_ties` |
| `w5_full` | W5 | i2/replay/choice.py:52 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_arms` |
| `w5_gain` | W5 | i2/replay/choice.py:186 | endpoint_availability | `i2.tests.replay.test_choices.Choices.test_arms` |
| `w5_gate_input` | W5 | i2/replay/work.py:162 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_gates` |
| `w5_grid` | W5 | i2/replay/meter.py:116 | engineering_acceptance | `i2.tests.replay.test_meter.Meter.test_m6` |
| `w5_halo` | W5 | i2/replay/choice.py:65 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_arms` |
| `w5_historical` | W5 | i2/hook_merge.py:97 | engineering_acceptance | `i2.tests.replay.test_merge.Merge.test_integrity` |
| `w5_history` | W5 | i2/replay/choice.py:106 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_ties` |
| `w5_history_chain` | W5 | i2/replay/timing.py:125 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_commit` |
| `w5_hold` | W5 | i2/replay/choice.py:128 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_hold` |
| `w5_horizon` | W5 | i2/replay/sub.py:419 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_useful` |
| `w5_identity` | W5 | i2/replay/sub.py:126 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_setup` |
| `w5_index` | W5 | i2/validity/__init__.py:253 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_observation_scope` |
| `w5_ingress` | W5 | i2/replay/work.py:136 | treatment_validity | `i2.tests.replay.test_join.Joined.test_physical` |
| `w5_install_order` | W5 | i2/replay/sub.py:223 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_switch` |
| `w5_integration` | W5 | i2/replay/__init__.py:195 | engineering_acceptance | `i2.tests.replay.test_evidence.Evidence.test_empty` |
| `w5_intent` | W5 | i2/replay/timing.py:189 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_trigger` |
| `w5_intent_gap` | W5 | i2/replay/sub.py:397 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_useful` |
| `w5_invalid` | W5 | i2/validity/__init__.py:300 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_scope` |
| `w5_inventory` | W5 | i2/replay/evidence.py:360 | endpoint_availability | `i2.tests.replay.test_evidence.Evidence.test_receiver` |
| `w5_join` | W5 | i2/replay/work.py:80 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_gates` |
| `w5_join_sequence` | W5 | i2/replay/work.py:81 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_gates` |
| `w5_journal` | W5 | i2/replay/evidence.py:61 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_journal` |
| `w5_lag` | W5 | i2/replay/timing.py:31 | endpoint_availability | `i2.tests.replay.test_choices.Choices.test_ties` |
| `w5_lag_actual` | W5 | i2/replay/timing.py:27 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_lags` |
| `w5_lag_unknown` | W5 | i2/replay/timing.py:27 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_lags` |
| `w5_leak` | W5 | i2/replay/work.py:43 | safety_stop | `i2.tests.replay.test_evidence.Evidence.test_charge` |
| `w5_link` | W5 | i2/replay/__init__.py:228 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_pressure_absent` |
| `w5_local` | W5 | i2/replay/choice.py:126 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_endpoints` |
| `w5_locate` | W5 | i2/hook_merge.py:81 | engineering_acceptance | `i2.tests.replay.test_merge.Merge.test_registry` |
| `w5_lock` | W5 | i2/replay/work.py:340 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_gates` |
| `w5_lost_object` | W5 | i2/replay/evidence.py:239 | endpoint_availability | `i2.tests.replay.test_evidence.Evidence.test_lost_object` |
| `w5_m6_bitmap` | W5 | i2/replay/__init__.py:187 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_cut_inventory` |
| `w5_manifest` | W5 | i2/replay/evidence.py:46 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_journal` |
| `w5_missing` | W5 | i2/replay/__init__.py:176 | endpoint_availability | `i2.tests.replay.test_evidence.Evidence.test_empty` |
| `w5_named_test` | W5 | i2/hook_merge.py:76 | engineering_acceptance | `i2.tests.replay.test_merge.Merge.test_integrity` |
| `w5_observation` | W5 | i2/replay/evidence.py:145 | endpoint_availability | `i2.tests.replay.test_validity.Validity.test_observation_scope` |
| `w5_obstruction` | W5 | i2/replay/work.py:19 | endpoint_availability | `i2.tests.replay.test_choices.Choices.test_shadow` |
| `w5_open` | W5 | i2/replay/work.py:259 | treatment_validity | `i2.tests.replay.test_join.Joined.test_physical` |
| `w5_order` | W5 | i2/replay/timing.py:68 | treatment_validity | `i2.tests.replay.test_join.Joined.test_history` |
| `w5_ordered` | W5 | i2/replay/sub.py:308 | treatment_validity | `i2.tests.replay.test_join.Joined.test_changes` |
| `w5_ordered_prefix` | W5 | i2/replay/work.py:403 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_jobs` |
| `w5_outcome` | W5 | i2/validity/__init__.py:309 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_priority` |
| `w5_own_delay` | W5 | i2/replay/timing.py:334 | treatment_validity | `i2.tests.replay.test_paths.Paths.test_live_lag_zero` |
| `w5_packet` | W5 | i2/replay/link.py:67 | treatment_validity | `i2.tests.replay.test_meter.Meter.test_link` |
| `w5_pending` | W5 | i2/replay/meter.py:224 | treatment_validity | `i2.tests.replay.test_meter.Meter.test_cut` |
| `w5_pending_reset` | W5 | i2/replay/meter.py:137 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_writer` |
| `w5_permission` | W5 | i2/replay/work.py:366 | treatment_validity | `i2.tests.replay.test_join.Joined.test_physical` |
| `w5_prefix` | W5 | i2/replay/work.py:268 | treatment_validity | `i2.tests.replay.test_join.Joined.test_physical` |
| `w5_pressure` | W5 | i2/replay/meter.py:123 | engineering_acceptance | `i2.tests.replay.test_meter.Meter.test_m6` |
| `w5_prior` | W5 | i2/hook_merge.py:123 | engineering_acceptance | `i2.tests.replay.test_merge.Merge.test_integrity` |
| `w5_proof` | W5 | i2/replay/__init__.py:71 | endpoint_availability | `i2.tests.replay.test_evidence.Evidence.test_empty` |
| `w5_propagation` | W5 | i2/replay/timing.py:292 | treatment_validity | `i2.tests.replay.test_join.Joined.test_dispatch` |
| `w5_proxy` | W5 | i2/replay/meter.py:122 | engineering_acceptance | `i2.tests.replay.test_meter.Meter.test_m6` |
| `w5_range` | W5 | i2/replay/sub.py:211 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_reentry` |
| `w5_raw_sequence` | W5 | i2/replay/evidence.py:217 | endpoint_availability | `i2.tests.replay.test_evidence.Evidence.test_receiver` |
| `w5_reach` | W5 | i2/replay/sub.py:22 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_intervals` |
| `w5_receipt` | W5 | i2/replay/evidence.py:290 | endpoint_availability | `i2.tests.replay.test_evidence.Evidence.test_receiver` |
| `w5_recommend` | W5 | i2/replay/__init__.py:56 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_empty` |
| `w5_recovery` | W5 | i2/replay/choice.py:186 | endpoint_availability | `i2.tests.replay.test_choices.Choices.test_ties` |
| `w5_refresh_age` | W5 | i2/replay/choice.py:156 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_hold` |
| `w5_register` | W5 | i2/hook_merge.py:112 | engineering_acceptance | `i2.tests.replay.test_merge.Merge.test_registry` |
| `w5_registration` | W5 | i2/replay/timing.py:229 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_anchor_registration` |
| `w5_relay_suffix` | W5 | i2/replay/timing.py:159 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_commit` |
| `w5_repeat` | W5 | i2/validity/__init__.py:345 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_setup` |
| `w5_reports` | W5 | i2/replay/__init__.py:96 | treatment_validity | `i2.tests.replay.test_join.Joined.test_exercises` |
| `w5_retention` | W5 | i2/replay/choice.py:100 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_fixed` |
| `w5_retry` | W5 | i2/validity/__init__.py:304 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_setup` |
| `w5_reverse` | W5 | i2/replay/timing.py:11 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_equal_g` |
| `w5_safety` | W5 | i2/validity/__init__.py:289 | safety_stop | `i2.tests.replay.test_validity.Validity.test_priority` |
| `w5_sample_grid` | W5 | i2/replay/meter.py:97 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_writer` |
| `w5_schedule` | W5 | i2/replay/choice.py:11 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_hold` |
| `w5_scope` | W5 | i2/validity/__init__.py:239 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_dependencies` |
| `w5_service` | W5 | i2/validity/__init__.py:216 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_service` |
| `w5_settled_bitmap` | W5 | i2/replay/__init__.py:76 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_cut_inventory` |
| `w5_settlement` | W5 | i2/replay/meter.py:260 | treatment_validity | `i2.tests.replay.test_meter.Meter.test_cut` |
| `w5_setup` | W5 | i2/replay/sub.py:111 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_setup` |
| `w5_shadow` | W5 | i2/replay/choice.py:141 | endpoint_availability | `i2.tests.replay.test_choices.Choices.test_shadow` |
| `w5_shared` | W5 | i2/replay/evidence.py:100 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_empty` |
| `w5_sibling` | W5 | i2/replay/__init__.py:126 | treatment_validity | `i2.tests.replay.test_join.Joined.test_barriers` |
| `w5_skip` | W5 | i2/replay/choice.py:61 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_fixed` |
| `w5_skip_choice` | W5 | i2/replay/work.py:429 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_shadow` |
| `w5_skip_group` | W5 | i2/replay/sub.py:417 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_useful` |
| `w5_span` | W5 | i2/replay/evidence.py:255 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_span` |
| `w5_startup` | W5 | i2/replay/choice.py:50 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_arms` |
| `w5_supplier` | W5 | i2/replay/sub.py:412 | endpoint_availability | `i2.tests.replay.test_join.Joined.test_add` |
| `w5_suppliers` | W5 | i2/replay/evidence.py:304 | treatment_validity | `i2.tests.replay.test_join.Joined.test_add` |
| `w5_suppressed` | W5 | i2/replay/__init__.py:110 | treatment_validity | `i2.tests.replay.test_join.Joined.test_exercises` |
| `w5_switch_chain` | W5 | i2/replay/sub.py:173 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_switch` |
| `w5_switch_taint` | W5 | i2/replay/sub.py:323 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_versions` |
| `w5_syntax` | W5 | i2/hook_merge.py:65 | engineering_acceptance | `i2.tests.replay.test_merge.Merge.test_integrity` |
| `w5_tail` | W5 | i2/replay/work.py:274 | treatment_validity | `i2.tests.replay.test_join.Joined.test_physical` |
| `w5_tail_span` | W5 | i2/replay/meter.py:273 | treatment_validity | `i2.tests.replay.test_meter.Meter.test_cut` |
| `w5_terminal` | W5 | i2/replay/evidence.py:324 | endpoint_availability | `i2.tests.replay.test_evidence.Evidence.test_receiver` |
| `w5_terminal_ref` | W5 | i2/replay/evidence.py:322 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_crossed` |
| `w5_timer` | W5 | i2/replay/link.py:102 | treatment_validity | `i2.tests.replay.test_meter.Meter.test_link` |
| `w5_timer_exercise` | W5 | i2/replay/link.py:77 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_comparison` |
| `w5_timer_proof` | W5 | i2/replay/link.py:114 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_boundary` |
| `w5_transition` | W5 | i2/replay/sub.py:348 | endpoint_availability | `i2.tests.replay.test_join.Joined.test_add` |
| `w5_trigger_site` | W5 | i2/replay/timing.py:269 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_commit` |
| `w5_truth` | W5 | i2/replay/choice.py:170 | endpoint_availability | `i2.tests.replay.test_choices.Choices.test_endpoints` |
| `w5_unique_validation` | W5 | i2/replay/evidence.py:287 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_span` |
| `w5_unrepresented` | W5 | i2/validity/__init__.py:315 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_unrepresented` |
| `w5_versions` | W5 | i2/replay/sub.py:312 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_versions` |
| `w5_veto` | W5 | i2/validity/__init__.py:204 | safety_stop | `i2.tests.replay.test_findings.Findings.test_service` |
| `w5_wait` | W5 | i2/replay/meter.py:139 | engineering_acceptance | `i2.tests.replay.test_meter.Meter.test_m6` |
| `w5_water` | W5 | i2/replay/choice.py:115 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_endpoints` |
| `w5_withdrawal` | W5 | i2/replay/sub.py:255 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_switch` |
| `w5_writer_lifetime` | W5 | i2/replay/work.py:227 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_jobs` |
| `w6_active_exercise` | W6 | i2/link/replay.py:37 | treatment_validity | `i2.tests.link.test_link.Link.test_replay` |
| `w6_active_reads` | W6 | i2/link/media.py:89 | treatment_validity | `i2.tests.link.test_fixes.Boundaries.test_outbound_cuts` |
| `w6_actual_debit` | W6 | i2/link/replay.py:213 | treatment_validity | `i2.tests.link.test_link.Link.test_replay` |
| `w6_admission_predicate` | W6 | i2/link/replay.py:191 | treatment_validity | `i2.tests.link.test_fixes.Replay.test_isolated_defects` |
| `w6_admission_time` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:251 | treatment_validity | `receive_and_fresh_timer` |
| `w6_ample_bps` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:36 | treatment_validity | `settings_and_offers` |
| `w6_artifact_hashes` | W6 | i2/link/suite.py:340 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_handoff` |
| `w6_burst_boundary` | W6 | i2/link/verify.py:156 | engineering_acceptance | `i2.tests.link.test_fixes.Replay.test_stimulus_groups` |
| `w6_burst_count` | W6 | i2/link/verify.py:145 | engineering_acceptance | `i2.tests.link.test_fixes.Replay.test_stimulus_groups` |
| `w6_busy_fraction` | W6 | i2/link/verify.py:71 | engineering_acceptance | `i2.tests.link.test_link.Link.test_thresholds` |
| `w6_busy_integration` | W6 | i2/link/verify.py:91 | engineering_acceptance | `i2.tests.link.test_link.Link.test_windows` |
| `w6_byte_limit` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:124 | treatment_validity | `bounds_and_evidence` |
| `w6_capture_stages` | W6 | i2/link/suite.py:245 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_remaining_stages` |
| `w6_carrier_interval` | W6 | i2/link/media.py:105 | treatment_validity | `i2.tests.link.test_link.Evidence.test_leg_totals` |
| `w6_carry_credit` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:146 | treatment_validity | `split_credit` |
| `w6_ceiling_wait` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:150 | treatment_validity | `low_deadline` |
| `w6_check_profile` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:30 | treatment_validity | `settings_and_offers` |
| `w6_checked_controls` | W6 | i2/link/suite.py:283 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_history_order` |
| `w6_checked_order` | W6 | i2/link/suite.py:158 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_history_order` |
| `w6_classify_idle` | W6 | i2/link/replay.py:254 | treatment_validity | `i2.tests.link.test_link.Link.test_replay` |
| `w6_cleanup_reserve` | W6 | i2/link/suite.py:33 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_intent_expiry` |
| `w6_clock_order` | W6 | i2/link/replay.py:152 | treatment_validity | `i2.tests.link.test_fixes.Replay.test_isolated_defects` |
| `w6_completion_clock` | W6 | i2/link/suite.py:312 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_post_write_wall` |
| `w6_completion_fsync` | W6 | i2/link/suite.py:314 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_post_write_wall` |
| `w6_control_absence` | W6 | i2/link/suite.py:123 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_interruption` |
| `w6_control_identity` | W6 | i2/link/suite.py:140 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_history_order` |
| `w6_control_names` | W6 | i2/link/suite.py:117 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_control_inventory` |
| `w6_control_seal` | W6 | i2/link/suite.py:169 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_control_inventory` |
| `w6_credit_clamp` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:137 | treatment_validity | `split_credit` |
| `w6_crossing_edge` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:240 | treatment_validity | `receive_and_fresh_timer` |
| `w6_crossing_order` | W6 | i2/link/media.py:81 | treatment_validity | `i2.tests.link.test_fixes.Boundaries.test_outbound_cuts` |
| `w6_crossing_ref` | W6 | i2/link/media.py:61 | treatment_validity | `i2.tests.link.test_fixes.Boundaries.test_outbound_cuts` |
| `w6_cut_inventory` | W6 | i2/link/media.py:87 | treatment_validity | `i2.tests.link.test_fixes.Boundaries.test_outbound_cuts` |
| `w6_cut_serial` | W6 | i2/link/media.py:64 | treatment_validity | `i2.tests.link.test_fixes.Boundaries.test_outbound_cuts` |
| `w6_cut_tie` | W6 | i2/link/media.py:63 | treatment_validity | `i2.tests.link.test_fixes.Boundaries.test_outbound_cuts` |
| `w6_cut_unique` | W6 | i2/link/media.py:61 | treatment_validity | `i2.tests.link.test_fixes.Boundaries.test_outbound_cuts` |
| `w6_cutoff` | W6 | i2/link/verify.py:257 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_sealed_stage` |
| `w6_debit_evidence` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:204 | treatment_validity | `low_deadline` |
| `w6_decision_floor` | W6 | i2/link/verify.py:205 | engineering_acceptance | `i2.tests.link.test_fixes.Replay.test_endpoint_chronology` |
| `w6_destination` | W6 | skew-moq-spike/src/bin/i2_proxy/socket.rs:39 | treatment_validity | `peer_and_rx_checks` |
| `w6_destination_cut` | W6 | i2/link/media.py:37 | treatment_validity | `i2.tests.link.test_link.Link.test_sockets` |
| `w6_direct_exercise` | W6 | i2/link/media.py:99 | treatment_validity | `i2.tests.link.test_link.Evidence.test_leg_totals` |
| `w6_direct_ports` | W6 | i2/link/protocol.py:13 | engineering_acceptance | `i2.tests.link.test_link.Link.test_settings` |
| `w6_direction_marker` | W6 | skew-moq-spike/src/bin/i2_proxy/probes.rs:33 | engineering_acceptance | `endpoint_actions` |
| `w6_distinct_run` | W6 | i2/link/media.py:125 | treatment_validity | `i2.tests.link.test_link.Evidence.test_media_proof` |
| `w6_drain` | W6 | i2/link/replay.py:269 | treatment_validity | `i2.tests.link.test_fixes.Replay.test_edge_backlog` |
| `w6_drain_ack` | W6 | skew-moq-spike/src/bin/i2_proxy/probes.rs:77 | engineering_acceptance | `endpoint_actions` |
| `w6_drain_evidence` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:258 | treatment_validity | `synthetic_suites` |
| `w6_drain_signal` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:182 | treatment_validity | `limits_and_failures` |
| `w6_drop_tail` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:232 | treatment_validity | `credit_and_ties` |
| `w6_durability_pin` | W6 | i2/link/protocol.py:84 | engineering_acceptance | `i2.tests.link.test_link.Link.test_protocol_pin` |
| `w6_earliest_arm` | W6 | i2/link/verify.py:288 | engineering_acceptance | `i2.tests.link.test_saved.Saved.test_actual_udp_replay` |
| `w6_earliest_service` | W6 | i2/link/replay.py:22 | treatment_validity | `i2.tests.link.test_link.Link.test_deadlines` |
| `w6_early_ingress` | W6 | i2/link/verify.py:156 | engineering_acceptance | `i2.tests.link.test_fixes.Replay.test_stimulus_groups` |
| `w6_edge_apply` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:187 | treatment_validity | `credit_and_ties` |
| `w6_edge_backlog` | W6 | i2/link/replay.py:155 | treatment_validity | `i2.tests.link.test_fixes.Replay.test_edge_backlog` |
| `w6_edge_balance` | W6 | i2/link/replay.py:158 | treatment_validity | `i2.tests.link.test_link.Link.test_edge` |
| `w6_edge_evidence` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:189 | treatment_validity | `credit_and_ties` |
| `w6_edge_integration` | W6 | i2/link/replay.py:20 | treatment_validity | `i2.tests.link.test_link.Link.test_deadlines` |
| `w6_edge_overlap` | W6 | i2/link/replay.py:150 | treatment_validity | `i2.tests.link.test_fixes.Replay.test_receipt_clock` |
| `w6_edge_plan` | W6 | i2/link/replay.py:155 | treatment_validity | `i2.tests.link.test_fixes.Replay.test_edge_backlog` |
| `w6_edge_presence` | W6 | i2/link/replay.py:172 | treatment_validity | `i2.tests.link.test_fixes.Replay.test_edge_backlog` |
| `w6_edge_service` | W6 | i2/link/replay.py:216 | treatment_validity | `i2.tests.link.test_link.Link.test_edge` |
| `w6_edge_wake` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:154 | treatment_validity | `split_credit` |
| `w6_effective_timeout` | W6 | i2/link/replay.py:247 | treatment_validity | `i2.tests.link.test_link.Link.test_replay` |
| `w6_egress_carrier` | W6 | i2/link/media.py:104 | treatment_validity | `i2.tests.link.test_link.Evidence.test_leg_totals` |
| `w6_empty_interval` | W6 | i2/link/media.py:75 | treatment_validity | `i2.tests.link.test_fixes.Boundaries.test_outbound_cuts` |
| `w6_endpoint_clock` | W6 | skew-moq-spike/src/bin/i2_proxy/probes.rs:87 | engineering_acceptance | `endpoint_boundaries` |
| `w6_endpoint_drain` | W6 | skew-moq-spike/src/bin/i2_proxy/probes.rs:77 | engineering_acceptance | `endpoint_actions` |
| `w6_endpoint_rx_guard` | W6 | skew-moq-spike/src/bin/i2_proxy/probes.rs:80 | engineering_acceptance | `endpoint_boundaries` |
| `w6_endpoint_rx_return` | W6 | skew-moq-spike/src/bin/i2_proxy/probes.rs:82 | engineering_acceptance | `endpoint_actions` |
| `w6_endpoint_serial` | W6 | i2/link/verify.py:189 | engineering_acceptance | `i2.tests.link.test_fixes.Replay.test_endpoint_chronology` |
| `w6_endpoint_tx_guard` | W6 | skew-moq-spike/src/bin/i2_proxy/probes.rs:67 | engineering_acceptance | `endpoint_boundaries` |
| `w6_endpoint_tx_return` | W6 | skew-moq-spike/src/bin/i2_proxy/probes.rs:70 | engineering_acceptance | `endpoint_boundaries` |
| `w6_endpoint_write` | W6 | skew-moq-spike/src/bin/i2_proxy/probes.rs:68 | engineering_acceptance | `endpoint_actions` |
| `w6_exact_grant` | W6 | i2/link/media.py:124 | treatment_validity | `i2.tests.link.test_link.Evidence.test_media_proof` |
| `w6_fault_timer` | W6 | i2/link/replay.py:97 | treatment_validity | `i2.tests.link.test_link.Link.test_tails` |
| `w6_fence_time` | W6 | i2/link/verify.py:58 | engineering_acceptance | `i2.tests.link.test_link.Link.test_sockets` |
| `w6_fifo_order` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:249 | treatment_validity | `credit_and_ties` |
| `w6_fifo_service` | W6 | i2/link/replay.py:211 | treatment_validity | `i2.tests.link.test_fixes.Replay.test_isolated_defects` |
| `w6_final_burst` | W6 | i2/link/verify.py:151 | engineering_acceptance | `i2.tests.link.test_fixes.Replay.test_stimulus_groups` |
| `w6_final_profile` | W6 | i2/link/protocol.py:27 | engineering_acceptance | `i2.tests.link.test_link.Link.test_settings` |
| `w6_fit_stimulus` | W6 | skew-moq-spike/src/bin/i2_proxy/probes.rs:18 | engineering_acceptance | `settings_and_offers` |
| `w6_fresh_review` | W6 | i2/link/suite.py:66 | engineering_acceptance | `i2.tests.link.test_link.Reservations.test_crash_and_retry` |
| `w6_fresh_timer` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:262 | treatment_validity | `receive_and_fresh_timer` |
| `w6_guard_action` | W6 | i2/link/suite.py:278 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_guard_action` |
| `w6_handoff_event` | W6 | i2/link/suite.py:345 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_handoff` |
| `w6_handoff_shape` | W6 | i2/link/media.py:115 | treatment_validity | `i2.tests.link.test_link.Evidence.test_media_proof` |
| `w6_head_recompute` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:247 | treatment_validity | `low_deadline` |
| `w6_head_wake` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:155 | treatment_validity | `low_deadline` |
| `w6_header` | W6 | i2/link/verify.py:252 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_sealed_stage` |
| `w6_housekeeping` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:153 | treatment_validity | `credit_and_ties` |
| `w6_immediate_recheck` | W6 | skew-moq-spike/src/bin/i2_proxy/socket.rs:147 | treatment_validity | `empty_loopback_fd` |
| `w6_independent_replay` | W6 | i2/link/suite.py:339 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_handoff` |
| `w6_ingress_carrier` | W6 | i2/link/media.py:103 | treatment_validity | `i2.tests.link.test_link.Evidence.test_leg_totals` |
| `w6_ingress_time` | W6 | i2/link/verify.py:199 | engineering_acceptance | `i2.tests.link.test_link.Link.test_traffic` |
| `w6_inode` | W6 | i2/link/verify.py:57 | engineering_acceptance | `i2.tests.link.test_link.Link.test_sockets` |
| `w6_input_clocks` | W6 | i2/link/replay.py:182 | treatment_validity | `i2.tests.link.test_fixes.Replay.test_receipt_clock` |
| `w6_input_evidence` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:251 | treatment_validity | `credit_and_ties` |
| `w6_input_rate` | W6 | i2/link/verify.py:70 | engineering_acceptance | `i2.tests.link.test_link.Link.test_thresholds` |
| `w6_intent_arm` | W6 | i2/link/suite.py:194 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_intent_arm_return` |
| `w6_intent_event` | W6 | i2/link/suite.py:148 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_history_order` |
| `w6_intent_guard` | W6 | i2/link/suite.py:237 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_before_intent` |
| `w6_interrupt` | W6 | i2/link/suite.py:206 | engineering_acceptance | `i2.tests.link.test_link.Reservations.test_crash_and_retry` |
| `w6_interrupted_grades` | W6 | i2/link/suite.py:288 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_interruption` |
| `w6_interrupted_overrun` | W6 | i2/link/suite.py:276 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_interrupted_overrun` |
| `w6_inventory_error` | W6 | i2/link/suite.py:300 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_unreadable_inventory` |
| `w6_isolated_probe` | W6 | i2/link/verify.py:148 | engineering_acceptance | `i2.tests.link.test_fixes.Replay.test_stimulus_groups` |
| `w6_journal_class` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:107 | treatment_validity | `bounds_and_evidence` |
| `w6_kernel_drop` | W6 | i2/link/verify.py:57 | engineering_acceptance | `i2.tests.link.test_link.Link.test_sockets` |
| `w6_late_edge` | W6 | i2/link/replay.py:159 | treatment_validity | `i2.tests.link.test_link.Link.test_edge` |
| `w6_late_service_priority` | W6 | i2/link/replay.py:176 | treatment_validity | `i2.tests.link.test_fixes.Replay.test_late_dispatch` |
| `w6_leg_balance` | W6 | i2/link/media.py:39 | treatment_validity | `i2.tests.link.test_link.Link.test_sockets` |
| `w6_length_marker` | W6 | skew-moq-spike/src/bin/i2_proxy/probes.rs:32 | engineering_acceptance | `endpoint_actions` |
| `w6_light_ceiling` | W6 | i2/link/verify.py:63 | engineering_acceptance | `i2.tests.link.test_link.Link.test_thresholds` |
| `w6_light_count` | W6 | i2/link/verify.py:63 | engineering_acceptance | `i2.tests.link.test_link.Link.test_thresholds` |
| `w6_light_floor` | W6 | i2/link/verify.py:63 | engineering_acceptance | `i2.tests.link.test_link.Link.test_thresholds` |
| `w6_light_pattern` | W6 | i2/link/protocol.py:46 | engineering_acceptance | `i2.tests.link.test_link.Link.test_settings` |
| `w6_light_stimulus` | W6 | skew-moq-spike/src/bin/i2_proxy/probes.rs:16 | engineering_acceptance | `settings_and_offers` |
| `w6_light_tail` | W6 | i2/link/verify.py:64 | engineering_acceptance | `i2.tests.link.test_link.Link.test_thresholds` |
| `w6_loopback` | W6 | skew-moq-spike/src/bin/i2_proxy/socket.rs:53 | treatment_validity | `peer_and_rx_checks` |
| `w6_media_edges` | W6 | i2/link/protocol.py:32 | engineering_acceptance | `i2.tests.link.test_link.Link.test_settings` |
| `w6_media_epoch` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:47 | treatment_validity | `settings_and_offers` |
| `w6_media_port` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:40 | treatment_validity | `settings_and_offers` |
| `w6_min_drain` | W6 | i2/link/verify.py:181 | engineering_acceptance | `i2.tests.link.test_link.Link.test_traffic` |
| `w6_missing_timer` | W6 | i2/link/replay.py:99 | treatment_validity | `i2.tests.link.test_link.Link.test_replay` |
| `w6_native_shard_extra` | W6 | i2/link/verify.py:45 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_shards` |
| `w6_native_shard_hash` | W6 | i2/link/verify.py:46 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_shards` |
| `w6_native_shard_size` | W6 | i2/link/verify.py:42 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_shards` |
| `w6_no_resume` | W6 | i2/link/suite.py:223 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_orphaned_history` |
| `w6_normalized_debit` | W6 | i2/link/replay.py:226 | treatment_validity | `i2.tests.link.test_link.Evidence.test_event_emissions` |
| `w6_normalized_propagation` | W6 | i2/link/replay.py:133 | treatment_validity | `i2.tests.link.test_link.Evidence.test_event_emissions` |
| `w6_normalized_queue` | W6 | i2/link/replay.py:202 | treatment_validity | `i2.tests.link.test_link.Evidence.test_event_emissions` |
| `w6_normalized_send` | W6 | i2/link/replay.py:241 | treatment_validity | `i2.tests.link.test_link.Evidence.test_event_emissions` |
| `w6_normalized_timer` | W6 | i2/link/replay.py:261 | treatment_validity | `i2.tests.link.test_link.Evidence.test_event_emissions` |
| `w6_offer_time` | W6 | skew-moq-spike/src/bin/i2_proxy/probes.rs:63 | engineering_acceptance | `endpoint_actions` |
| `w6_ordered_intent` | W6 | i2/link/suite.py:147 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_history_order` |
| `w6_orphan_evidence` | W6 | i2/link/suite.py:274 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_orphaned_history` |
| `w6_outbound_bytes` | W6 | i2/link/media.py:87 | treatment_validity | `i2.tests.link.test_fixes.Boundaries.test_outbound_cuts` |
| `w6_outbound_clock` | W6 | i2/link/media.py:74 | treatment_validity | `i2.tests.link.test_fixes.Boundaries.test_outbound_cuts` |
| `w6_outbound_cut` | W6 | i2/link/media.py:76 | treatment_validity | `i2.tests.link.test_fixes.Boundaries.test_outbound_cuts` |
| `w6_outbound_reconciliation` | W6 | i2/link/media.py:106 | treatment_validity | `i2.tests.link.test_saved.Saved.test_media` |
| `w6_outcome_fsync` | W6 | i2/link/suite.py:311 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_post_write_wall` |
| `w6_overflow` | W6 | skew-moq-spike/src/bin/i2_proxy/socket.rs:54 | treatment_validity | `peer_and_rx_checks` |
| `w6_oversize` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:228 | treatment_validity | `limits_and_failures` |
| `w6_packet_bound` | W6 | i2/link/replay.py:183 | treatment_validity | `i2.tests.link.test_fixes.Replay.test_isolated_defects` |
| `w6_packet_limit` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:124 | treatment_validity | `bounds_and_evidence` |
| `w6_packet_uniqueness` | W6 | i2/link/replay.py:184 | treatment_validity | `i2.tests.link.test_fixes.Replay.test_isolated_defects` |
| `w6_peak_pattern` | W6 | i2/link/protocol.py:59 | engineering_acceptance | `i2.tests.link.test_link.Link.test_settings` |
| `w6_peak_rule` | W6 | i2/link/verify.py:115 | engineering_acceptance | `i2.tests.link.test_link.Link.test_peak_and_preload` |
| `w6_peak_sink` | W6 | i2/link/verify.py:113 | engineering_acceptance | `i2.tests.link.test_link.Link.test_peak_and_preload` |
| `w6_peak_stimulus` | W6 | skew-moq-spike/src/bin/i2_proxy/probes.rs:20 | engineering_acceptance | `settings_and_offers` |
| `w6_peer_validation` | W6 | skew-moq-spike/src/bin/i2_proxy/socket.rs:46 | treatment_validity | `peer_and_rx_checks` |
| `w6_pending` | W6 | i2/link/suite.py:214 | engineering_acceptance | `i2.tests.link.test_link.Reservations.test_guard` |
| `w6_percentile` | W6 | i2/link/replay.py:29 | treatment_validity | `i2.tests.link.test_link.Link.test_tails` |
| `w6_persist_evidence` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:113 | treatment_validity | `bounds_and_evidence` |
| `w6_pinned_binding` | W6 | i2/link/suite.py:134 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_history_order` |
| `w6_platform_block` | W6 | i2/link/suite.py:83 | engineering_acceptance | `i2.tests.link.test_link.Reservations.test_preflight` |
| `w6_platform_readback` | W6 | i2/link/protocol.py:66 | engineering_acceptance | `i2.tests.link.test_link.Link.test_protocol_pin` |
| `w6_platform_request` | W6 | i2/link/protocol.py:65 | engineering_acceptance | `i2.tests.link.test_link.Link.test_protocol_pin` |
| `w6_poll_evidence` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:269 | treatment_validity | `low_deadline` |
| `w6_poll_timeout` | W6 | skew-moq-spike/src/bin/i2_proxy/socket.rs:148 | treatment_validity | `empty_loopback_fd` |
| `w6_positive_edges` | W6 | i2/link/verify.py:76 | engineering_acceptance | `i2.tests.link.test_link.Link.test_windows` |
| `w6_post_parse_clock` | W6 | i2/link/replay.py:188 | treatment_validity | `i2.tests.link.test_fixes.Replay.test_receipt_clock` |
| `w6_pre_spawn_wall` | W6 | i2/link/suite.py:89 | engineering_acceptance | `i2.tests.link.test_link.Reservations.test_preflight` |
| `w6_preload_cut` | W6 | i2/link/verify.py:104 | engineering_acceptance | `i2.tests.link.test_link.Link.test_peak_and_preload` |
| `w6_preload_epoch` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:46 | treatment_validity | `settings_and_offers` |
| `w6_preload_pattern` | W6 | i2/link/protocol.py:53 | engineering_acceptance | `i2.tests.link.test_link.Link.test_settings` |
| `w6_preload_peak` | W6 | i2/link/verify.py:102 | engineering_acceptance | `i2.tests.link.test_link.Link.test_peak_and_preload` |
| `w6_preload_service` | W6 | i2/link/verify.py:107 | engineering_acceptance | `i2.tests.link.test_link.Link.test_peak_and_preload` |
| `w6_preload_stimulus` | W6 | skew-moq-spike/src/bin/i2_proxy/probes.rs:19 | engineering_acceptance | `settings_and_offers` |
| `w6_pressure_bps` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:35 | treatment_validity | `settings_and_offers` |
| `w6_pressure_profile` | W6 | i2/link/protocol.py:26 | engineering_acceptance | `i2.tests.link.test_link.Link.test_settings` |
| `w6_previous_stop` | W6 | i2/link/suite.py:194 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_intent_arm_return` |
| `w6_prior_completion` | W6 | i2/link/suite.py:61 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_post_write_wall` |
| `w6_priority_order` | W6 | i2/link/replay.py:178 | treatment_validity | `i2.tests.link.test_fixes.Replay.test_isolated_defects` |
| `w6_probe_edges` | W6 | i2/link/protocol.py:38 | engineering_acceptance | `i2.tests.link.test_link.Link.test_settings` |
| `w6_probe_ports` | W6 | i2/link/protocol.py:12 | engineering_acceptance | `i2.tests.link.test_link.Link.test_settings` |
| `w6_probe_rise` | W6 | i2/link/protocol.py:36 | engineering_acceptance | `i2.tests.link.test_link.Link.test_settings` |
| `w6_proof_clock` | W6 | i2/link/media.py:134 | treatment_validity | `i2.tests.link.test_link.Evidence.test_media_proof` |
| `w6_proof_event` | W6 | i2/link/media.py:127 | treatment_validity | `i2.tests.link.test_link.Evidence.test_media_proof` |
| `w6_proof_protocol` | W6 | i2/link/media.py:129 | treatment_validity | `i2.tests.link.test_link.Evidence.test_media_proof` |
| `w6_proof_settings` | W6 | i2/link/media.py:130 | treatment_validity | `i2.tests.link.test_link.Evidence.test_media_proof` |
| `w6_propagation_delay` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:126 | treatment_validity | `credit_and_ties` |
| `w6_propagation_order` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:212 | treatment_validity | `credit_and_ties` |
| `w6_propagation_wake` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:157 | treatment_validity | `low_deadline` |
| `w6_proved_loss` | W6 | i2/link/media.py:36 | treatment_validity | `i2.tests.link.test_link.Link.test_sockets` |
| `w6_queue_witness` | W6 | i2/link/replay.py:200 | treatment_validity | `i2.tests.link.test_link.Link.test_replay` |
| `w6_raw_receipt` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:225 | treatment_validity | `receive_and_fresh_timer` |
| `w6_raw_receipt_bounds` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:226 | treatment_validity | `proxy_guard_boundaries` |
| `w6_read_seal` | W6 | i2/link/media.py:37 | treatment_validity | `i2.tests.link.test_link.Link.test_sockets` |
| `w6_readback` | W6 | i2/link/verify.py:55 | engineering_acceptance | `i2.tests.link.test_link.Link.test_sockets` |
| `w6_reap_time` | W6 | i2/link/suite.py:195 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_intent_arm_return` |
| `w6_receipt_bound` | W6 | i2/link/verify.py:204 | engineering_acceptance | `i2.tests.link.test_link.Link.test_traffic` |
| `w6_recheck` | W6 | i2/link/replay.py:249 | treatment_validity | `i2.tests.link.test_link.Link.test_replay` |
| `w6_record_ceiling` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:111 | treatment_validity | `bounds_and_evidence` |
| `w6_request` | W6 | i2/link/replay.py:247 | treatment_validity | `i2.tests.link.test_fixes.Replay.test_isolated_defects` |
| `w6_requested_buffer` | W6 | skew-moq-spike/src/bin/i2_proxy/socket.rs:9 | treatment_validity | `empty_loopback_fd` |
| `w6_reserve_sequence` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:109 | treatment_validity | `bounds_and_evidence` |
| `w6_retain_failure` | W6 | i2/link/suite.py:293 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_interruption` |
| `w6_retain_previous` | W6 | i2/link/suite.py:167 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_outcome_substitution` |
| `w6_retry_only_on_failure` | W6 | i2/link/suite.py:61 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_handoff` |
| `w6_return_guard` | W6 | i2/link/suite.py:250 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_return_guard` |
| `w6_return_order` | W6 | i2/link/suite.py:153 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_history_order` |
| `w6_reverse_service` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:245 | treatment_validity | `credit_and_ties` |
| `w6_review_digest` | W6 | i2/link/media.py:116 | treatment_validity | `i2.tests.link.test_link.Evidence.test_media_proof` |
| `w6_review_required` | W6 | i2/link/suite.py:320 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_handoff` |
| `w6_run_all` | W6 | i2/link/suite.py:206 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_remaining_stages` |
| `w6_rx_ancillary` | W6 | skew-moq-spike/src/bin/i2_proxy/socket.rs:129 | treatment_validity | `receive_boundary` |
| `w6_rx_control_length` | W6 | skew-moq-spike/src/bin/i2_proxy/socket.rs:128 | treatment_validity | `receive_boundary` |
| `w6_rx_data` | W6 | skew-moq-spike/src/bin/i2_proxy/socket.rs:136 | treatment_validity | `receive_boundary` |
| `w6_rx_evidence` | W6 | skew-moq-spike/src/bin/i2_proxy/probes.rs:89 | engineering_acceptance | `endpoint_actions` |
| `w6_rx_marker` | W6 | i2/link/verify.py:162 | engineering_acceptance | `i2.tests.link.test_fixes.Replay.test_rx_marker` |
| `w6_rx_peer` | W6 | skew-moq-spike/src/bin/i2_proxy/socket.rs:135 | treatment_validity | `receive_boundary` |
| `w6_rx_return_clock` | W6 | skew-moq-spike/src/bin/i2_proxy/socket.rs:122 | treatment_validity | `receive_boundary` |
| `w6_rx_stamp` | W6 | i2/link/verify.py:193 | engineering_acceptance | `i2.tests.link.test_link.Link.test_traffic` |
| `w6_same_profile` | W6 | i2/link/suite.py:65 | engineering_acceptance | `i2.tests.link.test_link.Reservations.test_crash_and_retry` |
| `w6_saturated_pattern` | W6 | i2/link/protocol.py:48 | engineering_acceptance | `i2.tests.link.test_link.Link.test_settings` |
| `w6_saturated_stimulus` | W6 | skew-moq-spike/src/bin/i2_proxy/probes.rs:17 | engineering_acceptance | `settings_and_offers` |
| `w6_saturation_epoch` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:45 | treatment_validity | `settings_and_offers` |
| `w6_saved_integrity` | W6 | i2/link/verify.py:244 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_sealed_stage` |
| `w6_send_decision` | W6 | i2/link/replay.py:236 | treatment_validity | `i2.tests.link.test_fixes.Replay.test_late_dispatch` |
| `w6_send_due` | W6 | i2/link/replay.py:230 | treatment_validity | `i2.tests.link.test_fixes.Replay.test_isolated_defects` |
| `w6_send_evidence` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:218 | treatment_validity | `credit_and_ties` |
| `w6_send_gap` | W6 | i2/link/replay.py:233 | treatment_validity | `i2.tests.link.test_link.Evidence.test_gaps` |
| `w6_send_order` | W6 | i2/link/replay.py:232 | treatment_validity | `i2.tests.link.test_fixes.Replay.test_isolated_defects` |
| `w6_separate_offers` | W6 | i2/link/verify.py:154 | engineering_acceptance | `i2.tests.link.test_fixes.Replay.test_stimulus_groups` |
| `w6_sequence_marker` | W6 | skew-moq-spike/src/bin/i2_proxy/probes.rs:26 | engineering_acceptance | `endpoint_actions` |
| `w6_service_bins` | W6 | i2/link/replay.py:83 | treatment_validity | `i2.tests.link.test_link.Link.test_replay` |
| `w6_service_gap` | W6 | i2/link/replay.py:214 | treatment_validity | `i2.tests.link.test_link.Evidence.test_gaps` |
| `w6_service_rate` | W6 | i2/link/replay.py:209 | treatment_validity | `i2.tests.link.test_link.Link.test_replay` |
| `w6_shaped_fifo` | W6 | i2/link/protocol.py:40 | engineering_acceptance | `i2.tests.link.test_link.Link.test_settings` |
| `w6_short_send` | W6 | skew-moq-spike/src/bin/i2_proxy/socket.rs:62 | treatment_validity | `peer_and_rx_checks` |
| `w6_signed_handoff` | W6 | i2/link/suite.py:173 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_handoff` |
| `w6_signed_media` | W6 | i2/link/media.py:128 | treatment_validity | `i2.tests.link.test_link.Evidence.test_media_proof` |
| `w6_sink_rate` | W6 | i2/link/verify.py:69 | engineering_acceptance | `i2.tests.link.test_link.Link.test_thresholds` |
| `w6_size_marker` | W6 | skew-moq-spike/src/bin/i2_proxy/probes.rs:27 | engineering_acceptance | `endpoint_actions` |
| `w6_socket_lifetime` | W6 | i2/link/verify.py:284 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_sealed_stage` |
| `w6_socket_send` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:214 | treatment_validity | `synthetic_suites` |
| `w6_socket_terminal` | W6 | skew-moq-spike/src/bin/i2_proxy/socket.rs:88 | treatment_validity | `empty_loopback_fd` |
| `w6_source_inventory` | W6 | i2/link/protocol.py:89 | engineering_acceptance | `i2.tests.link.test_link.Link.test_protocol_pin` |
| `w6_spawn_veto` | W6 | i2/link/suite.py:241 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_intent_expiry` |
| `w6_spawn_wall` | W6 | i2/link/suite.py:241 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_intent_expiry` |
| `w6_stage_errors` | W6 | i2/link/suite.py:247 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_remaining_stages` |
| `w6_stage_files` | W6 | i2/link/verify.py:271 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_sealed_stage` |
| `w6_stage_guard` | W6 | i2/link/suite.py:232 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_before_intent` |
| `w6_stage_identity` | W6 | i2/link/verify.py:254 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_sealed_stage` |
| `w6_stage_loss` | W6 | i2/link/verify.py:256 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_sealed_stage` |
| `w6_stage_pin` | W6 | i2/link/verify.py:252 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_sealed_stage` |
| `w6_stage_return` | W6 | i2/link/suite.py:249 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_interruption` |
| `w6_stage_settings` | W6 | i2/link/verify.py:262 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_sealed_stage` |
| `w6_stage_traffic` | W6 | i2/link/verify.py:275 | engineering_acceptance | `i2.tests.link.test_saved.Saved.test_actual_udp_replay` |
| `w6_stage_wall` | W6 | i2/link/verify.py:264 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_sealed_stage` |
| `w6_step_bps` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:37 | treatment_validity | `settings_and_offers` |
| `w6_suite_number` | W6 | i2/link/media.py:124 | treatment_validity | `i2.tests.link.test_link.Evidence.test_media_proof` |
| `w6_suite_profile` | W6 | i2/link/media.py:125 | treatment_validity | `i2.tests.link.test_link.Evidence.test_media_proof` |
| `w6_suite_try` | W6 | i2/link/suite.py:41 | engineering_acceptance | `i2.tests.link.test_link.Reservations.test_preflight` |
| `w6_tail_max` | W6 | i2/link/replay.py:31 | treatment_validity | `i2.tests.link.test_link.Link.test_tails` |
| `w6_tail_p99` | W6 | i2/link/replay.py:31 | treatment_validity | `i2.tests.link.test_link.Link.test_tails` |
| `w6_terminal` | W6 | i2/link/replay.py:276 | treatment_validity | `i2.tests.link.test_link.Link.test_replay` |
| `w6_timer_expiration` | W6 | skew-moq-spike/src/bin/i2_proxy/socket.rs:153 | treatment_validity | `empty_loopback_fd` |
| `w6_timer_return` | W6 | i2/link/replay.py:253 | treatment_validity | `i2.tests.link.test_link.Link.test_replay` |
| `w6_timer_tie` | W6 | i2/link/replay.py:42 | treatment_validity | `i2.tests.link.test_link.Link.test_deadlines` |
| `w6_timing_warning` | W6 | i2/link/replay.py:30 | treatment_validity | `i2.tests.link.test_link.Link.test_tails` |
| `w6_topology` | W6 | i2/link/media.py:48 | treatment_validity | `i2.tests.link.test_link.Link.test_sockets` |
| `w6_truncate` | W6 | i2/link/media.py:36 | treatment_validity | `i2.tests.link.test_link.Link.test_sockets` |
| `w6_truncation` | W6 | skew-moq-spike/src/bin/i2_proxy/socket.rs:52 | treatment_validity | `peer_and_rx_checks` |
| `w6_tx_evidence` | W6 | skew-moq-spike/src/bin/i2_proxy/probes.rs:72 | engineering_acceptance | `endpoint_actions` |
| `w6_tx_schedule` | W6 | i2/link/verify.py:176 | engineering_acceptance | `i2.tests.link.test_link.Link.test_traffic` |
| `w6_tx_slip` | W6 | i2/link/verify.py:134 | engineering_acceptance | `i2.tests.link.test_fixes.Replay.test_endpoint_chronology` |
| `w6_tx_stamp` | W6 | i2/link/verify.py:180 | engineering_acceptance | `i2.tests.link.test_link.Link.test_traffic` |
| `w6_udp_submission` | W6 | skew-moq-spike/src/bin/i2_proxy/socket.rs:61 | treatment_validity | `peer_and_rx_checks` |
| `w6_unstarted_stages` | W6 | i2/link/suite.py:95 | engineering_acceptance | `i2.tests.link.test_link.Reservations.test_preflight` |
| `w6_veto` | W6 | i2/link/suite.py:62 | engineering_acceptance | `i2.tests.link.test_link.Reservations.test_guard` |
| `w6_wake_minimum` | W6 | i2/link/replay.py:48 | treatment_validity | `i2.tests.link.test_link.Link.test_deadlines` |
| `w6_wall_cap` | W6 | i2/link/suite.py:300 | engineering_acceptance | `i2.tests.link.test_link.Reservations.test_wall` |
| `w6_watchdog` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:164 | treatment_validity | `watchdog_crossings` |
| `w6_watchdog_done` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:259 | treatment_validity | `proxy_guard_boundaries` |
| `w6_watchdog_fence` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:182 | treatment_validity | `proxy_guard_boundaries` |
| `w6_watchdog_poll` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:268 | treatment_validity | `watchdog_crossings` |
| `w6_watchdog_receive` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:221 | treatment_validity | `proxy_guard_boundaries` |
| `w6_watchdog_send` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:213 | treatment_validity | `proxy_guard_boundaries` |
| `w6_watchdog_sent` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:215 | treatment_validity | `proxy_guard_boundaries` |
| `w6_watchdog_sleep` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:266 | treatment_validity | `limits_and_failures` |
| `w6_whole_debit` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:199 | treatment_validity | `low_deadline` |
| `w6_wrapper_hash` | W6 | i2/link/protocol.py:88 | engineering_acceptance | `i2.tests.link.test_link.Link.test_protocol_pin` |
| `w7_abandon` | W7 | i2/analysis/cost.py:131 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_costs` |
| `w7_absence` | W7 | i2/analysis/adapter.py:83 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_attestation` |
| `w7_absence_state` | W7 | i2/analysis/mechanism.py:174 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_subscription` |
| `w7_absence_zero` | W7 | i2/analysis/pairs.py:130 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_scoped` |
| `w7_actual_coverage` | W7 | i2/analysis/score.py:129 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_shadow` |
| `w7_actual_full` | W7 | i2/analysis/score.py:132 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_shadow` |
| `w7_add_cross` | W7 | i2/analysis/mechanism.py:231 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_subscription` |
| `w7_add_earlier` | W7 | i2/analysis/mechanism.py:182 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_subscription` |
| `w7_add_lag_gap` | W7 | i2/analysis/mechanism.py:218 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_subscription` |
| `w7_add_negative` | W7 | i2/analysis/mechanism.py:233 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_subscription` |
| `w7_add_supplier` | W7 | i2/analysis/mechanism.py:203 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_subscription` |
| `w7_add_unidentified` | W7 | i2/analysis/mechanism.py:235 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_subscription` |
| `w7_add_unknown` | W7 | i2/analysis/mechanism.py:234 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_subscription` |
| `w7_aggregate` | W7 | i2/analysis/pairs.py:169 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_levels` |
| `w7_ambiguous_validation` | W7 | i2/analysis/mechanism.py:219 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_subscription` |
| `w7_anchor_miss` | W7 | i2/analysis/score.py:164 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_detail_and_gap` |
| `w7_anchors` | W7 | i2/analysis/score.py:223 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_missing_journals` |
| `w7_any_first` | W7 | i2/analysis/mechanism.py:189 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_subscription` |
| `w7_attempt` | W7 | i2/analysis/adapter.py:123 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_missing_journals` |
| `w7_attempt_proof` | W7 | i2/analysis/pairs.py:110 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_scoped` |
| `w7_audit` | W7 | i2/analysis/pairs.py:118 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_identical_audit` |
| `w7_audit_worst` | W7 | i2/analysis/pairs.py:124 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_scoped` |
| `w7_balance_panel` | W7 | i2/analysis/cost.py:422 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_costs` |
| `w7_balance_report` | W7 | i2/analysis/pairs.py:222 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_inventory` |
| `w7_bin` | W7 | i2/analysis/cost.py:21 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_costs` |
| `w7_bind_version` | W7 | i2/analysis/adapter.py:164 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_positive_projection` |
| `w7_blind_denominator` | W7 | i2/analysis/cost.py:179 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_imbalance` |
| `w7_blind_sign` | W7 | i2/analysis/cost.py:176 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_imbalance` |
| `w7_blind_unknown` | W7 | i2/analysis/cost.py:181 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_imbalance` |
| `w7_block_mean` | W7 | i2/analysis/pairs.py:181 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_inventory` |
| `w7_block_ties` | W7 | i2/analysis/pairs.py:180 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_inventory` |
| `w7_cadence` | W7 | i2/analysis/pairs.py:282 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_inventory` |
| `w7_censor` | W7 | i2/analysis/mechanism.py:230 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_subscription` |
| `w7_churn` | W7 | i2/analysis/mechanism.py:250 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_subscription` |
| `w7_class` | W7 | i2/analysis/pairs.py:171 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_levels` |
| `w7_classes` | W7 | i2/analysis/pairs.py:251 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_metric_run` |
| `w7_common_masks` | W7 | i2/analysis/pairs.py:238 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_input_scope` |
| `w7_compatible` | W7 | i2/analysis/pairs.py:215 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_input_scope` |
| `w7_continuity` | W7 | i2/analysis/adapter.py:84 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_attestation` |
| `w7_control` | W7 | i2/analysis/cost.py:373 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_costs` |
| `w7_control_action` | W7 | i2/analysis/report.py:93 | endpoint_availability | `i2.tests.analysis.test_accounting.AccountingTest.test_control_targets` |
| `w7_control_bytes` | W7 | i2/analysis/cost.py:393 | endpoint_availability | `i2.tests.analysis.test_accounting.AccountingTest.test_control_targets` |
| `w7_control_count` | W7 | i2/analysis/cost.py:393 | endpoint_availability | `i2.tests.analysis.test_accounting.AccountingTest.test_control_targets` |
| `w7_control_cut` | W7 | i2/analysis/cost.py:400 | endpoint_availability | `i2.tests.analysis.test_accounting.AccountingTest.test_control_targets` |
| `w7_control_field` | W7 | i2/analysis/report.py:108 | endpoint_availability | `i2.tests.analysis.test_accounting.AccountingTest.test_control_targets` |
| `w7_control_phase` | W7 | i2/analysis/cost.py:390 | endpoint_availability | `i2.tests.analysis.test_accounting.AccountingTest.test_control_targets` |
| `w7_control_prebind` | W7 | i2/analysis/cost.py:389 | endpoint_availability | `i2.tests.analysis.test_accounting.AccountingTest.test_control_targets` |
| `w7_control_scope` | W7 | i2/analysis/report.py:102 | endpoint_availability | `i2.tests.analysis.test_accounting.AccountingTest.test_control_targets` |
| `w7_control_startup` | W7 | i2/analysis/cost.py:411 | endpoint_availability | `i2.tests.analysis.test_accounting.AccountingTest.test_control_targets` |
| `w7_control_startup_B` | W7 | i2/analysis/cost.py:412 | endpoint_availability | `i2.tests.analysis.test_accounting.AccountingTest.test_control_targets` |
| `w7_control_table` | W7 | i2/analysis/cost.py:425 | endpoint_availability | `i2.tests.analysis.test_accounting.AccountingTest.test_control_targets` |
| `w7_control_target` | W7 | i2/analysis/cost.py:387 | endpoint_availability | `i2.tests.analysis.test_accounting.AccountingTest.test_control_targets` |
| `w7_control_window` | W7 | i2/analysis/cost.py:408 | endpoint_availability | `i2.tests.analysis.test_accounting.AccountingTest.test_control_targets` |
| `w7_cost_amount` | W7 | i2/analysis/report.py:105 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_metric_run` |
| `w7_cost_gap` | W7 | i2/analysis/report.py:104 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_metric_run` |
| `w7_cost_stage` | W7 | i2/analysis/report.py:95 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_metric_run` |
| `w7_cross` | W7 | i2/analysis/score.py:193 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_sub` |
| `w7_current_supplier` | W7 | i2/analysis/mechanism.py:236 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_subscription` |
| `w7_delayed` | W7 | i2/analysis/cost.py:332 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_costs` |
| `w7_denominators` | W7 | i2/analysis/pairs.py:141 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_levels` |
| `w7_detail` | W7 | i2/analysis/score.py:125 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_detail_and_gap` |
| `w7_detail_deadline` | W7 | i2/analysis/score.py:130 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_detail_and_gap` |
| `w7_deviation` | W7 | i2/analysis/pairs.py:265 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_reference` |
| `w7_direction` | W7 | i2/analysis/pairs.py:228 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_inventory` |
| `w7_distinct` | W7 | i2/analysis/cost.py:88 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_costs` |
| `w7_double_read` | W7 | i2/analysis/cost.py:219 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_native` |
| `w7_drift` | W7 | i2/analysis/mechanism.py:125 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_timing` |
| `w7_earliest` | W7 | i2/analysis/adapter.py:81 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_attestation` |
| `w7_effective_unknown` | W7 | i2/analysis/score.py:92 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_sub` |
| `w7_endpoint_na` | W7 | i2/analysis/pairs.py:122 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_scoped` |
| `w7_execution` | W7 | i2/analysis/score.py:156 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_shadow` |
| `w7_export_clock` | W7 | i2/analysis/pairs.py:292 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_inventory` |
| `w7_fence` | W7 | i2/analysis/audit.py:102 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_audit` |
| `w7_first_identity` | W7 | i2/analysis/pairs.py:61 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_source_identity` |
| `w7_first_receipt_bin` | W7 | i2/analysis/score.py:230 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_positive_projection` |
| `w7_first_slot` | W7 | i2/analysis/pairs.py:60 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_source_identity` |
| `w7_first_typed` | W7 | i2/analysis/pairs.py:63 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_source_identity` |
| `w7_fixture` | W7 | i2/analysis/adapter.py:126 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_missing_journals` |
| `w7_flag` | W7 | i2/analysis/cost.py:179 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_imbalance` |
| `w7_frame_points` | W7 | i2/analysis/adapter.py:27 | endpoint_availability | `i2.tests.analysis.test_binding.BindingTest.test_projection` |
| `w7_framing` | W7 | i2/analysis/cost.py:126 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_costs` |
| `w7_freeze` | W7 | i2/analysis/mechanism.py:123 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_timing` |
| `w7_generation` | W7 | i2/analysis/cost.py:362 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_costs` |
| `w7_header` | W7 | i2/analysis/cost.py:72 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_costs` |
| `w7_header_partial` | W7 | i2/analysis/cost.py:146 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_costs` |
| `w7_hold` | W7 | i2/analysis/mechanism.py:125 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_timing` |
| `w7_horizon_scope` | W7 | i2/analysis/adapter.py:75 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_attestation` |
| `w7_intent` | W7 | i2/analysis/cost.py:284 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_costs` |
| `w7_intent_label` | W7 | i2/analysis/score.py:9 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_shadow` |
| `w7_interaction` | W7 | i2/analysis/pairs.py:244 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_inventory` |
| `w7_interaction_window` | W7 | i2/analysis/pairs.py:281 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_inventory` |
| `w7_interval_claim` | W7 | i2/analysis/cost.py:243 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_native` |
| `w7_inventory_bins` | W7 | i2/analysis/score.py:204 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_cuts` |
| `w7_isolate_inputs` | W7 | i2/analysis/adapter.py:130 | endpoint_availability | `i2.tests.analysis.test_binding.BindingTest.test_projection` |
| `w7_lag_after` | W7 | i2/analysis/mechanism.py:34 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_timing` |
| `w7_lag_applicable` | W7 | i2/analysis/mechanism.py:28 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_timing` |
| `w7_lag_gap` | W7 | i2/analysis/mechanism.py:108 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_missing_journals` |
| `w7_lag_tie` | W7 | i2/analysis/mechanism.py:33 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_timing` |
| `w7_late_eligible` | W7 | i2/analysis/mechanism.py:113 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_policy_lags` |
| `w7_late_open` | W7 | i2/analysis/audit.py:93 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_audit` |
| `w7_late_shadow_join` | W7 | i2/analysis/score.py:39 | endpoint_availability | `i2.tests.analysis.test_binding.BindingTest.test_late_anchor` |
| `w7_layer_count` | W7 | i2/analysis/mechanism.py:212 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_subscription` |
| `w7_limits` | W7 | i2/analysis/cost.py:24 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_imbalance` |
| `w7_lost_burst` | W7 | i2/analysis/cost.py:156 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_burst` |
| `w7_manifest_pin` | W7 | i2/analysis/adapter.py:45 | endpoint_availability | `i2.tests.analysis.test_binding.BindingTest.test_projection` |
| `w7_mask_signature` | W7 | i2/analysis/pairs.py:42 | endpoint_availability | `i2.tests.analysis.test_binding.BindingTest.test_projection` |
| `w7_maximum` | W7 | i2/analysis/pairs.py:166 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_levels` |
| `w7_measure` | W7 | i2/analysis/pairs.py:258 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_input_scope` |
| `w7_measure_proof` | W7 | i2/analysis/pairs.py:112 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_scoped` |
| `w7_megabytes` | W7 | i2/analysis/pairs.py:27 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_levels` |
| `w7_member_cause` | W7 | i2/analysis/score.py:59 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_causes` |
| `w7_member_cut` | W7 | i2/analysis/score.py:238 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_cuts` |
| `w7_member_witness` | W7 | i2/analysis/score.py:241 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_sub` |
| `w7_meter_scope` | W7 | i2/analysis/cost.py:254 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_native` |
| `w7_metric_dimension` | W7 | i2/analysis/report.py:86 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_metric_run` |
| `w7_metric_unit` | W7 | i2/analysis/pairs.py:147 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_metric_run` |
| `w7_millis` | W7 | i2/analysis/pairs.py:26 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_levels` |
| `w7_missing_meter` | W7 | i2/analysis/cost.py:354 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_costs` |
| `w7_native_connection` | W7 | i2/analysis/cost.py:231 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_native_source` |
| `w7_native_digest` | W7 | i2/analysis/cost.py:226 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_native_source` |
| `w7_native_gauge` | W7 | i2/analysis/cost.py:186 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_native_source` |
| `w7_native_observed` | W7 | i2/analysis/cost.py:200 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_native` |
| `w7_native_scope` | W7 | i2/analysis/cost.py:201 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_native` |
| `w7_native_series` | W7 | i2/analysis/cost.py:232 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_native_source` |
| `w7_native_time` | W7 | i2/analysis/cost.py:231 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_native_source` |
| `w7_native_units` | W7 | i2/analysis/cost.py:253 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_native` |
| `w7_native_valid` | W7 | i2/analysis/cost.py:225 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_native_source` |
| `w7_native_window` | W7 | i2/analysis/cost.py:194 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_native` |
| `w7_no_anchor_eligible` | W7 | i2/analysis/mechanism.py:115 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_policy_lags` |
| `w7_normalization` | W7 | i2/analysis/adapter.py:172 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_missing_journals` |
| `w7_ok` | W7 | i2/analysis/mechanism.py:222 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_subscription` |
| `w7_old_rescue` | W7 | i2/analysis/score.py:112 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_sub` |
| `w7_older` | W7 | i2/analysis/score.py:102 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_sub` |
| `w7_one_branch` | W7 | i2/analysis/pairs.py:273 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_input_scope` |
| `w7_open_abandon` | W7 | i2/analysis/audit.py:34 | endpoint_availability | `i2.tests.analysis.test_accounting.AccountingTest.test_open` |
| `w7_open_clock` | W7 | i2/analysis/audit.py:26 | endpoint_availability | `i2.tests.analysis.test_accounting.AccountingTest.test_open` |
| `w7_open_fence` | W7 | i2/analysis/audit.py:18 | endpoint_availability | `i2.tests.analysis.test_accounting.AccountingTest.test_open` |
| `w7_open_range` | W7 | i2/analysis/audit.py:38 | endpoint_availability | `i2.tests.analysis.test_accounting.AccountingTest.test_open` |
| `w7_open_release` | W7 | i2/analysis/audit.py:29 | endpoint_availability | `i2.tests.analysis.test_accounting.AccountingTest.test_open` |
| `w7_original_deviation` | W7 | i2/analysis/pairs.py:294 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_reference` |
| `w7_originals` | W7 | i2/analysis/pairs.py:225 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_reference` |
| `w7_pair_roster` | W7 | i2/analysis/pairs.py:275 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_roster` |
| `w7_partial_bin` | W7 | i2/analysis/cost.py:305 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_costs` |
| `w7_permission_gap` | W7 | i2/analysis/audit.py:81 | endpoint_availability | `i2.tests.analysis.test_accounting.AccountingTest.test_open` |
| `w7_phase` | W7 | i2/analysis/adapter.py:129 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_missing_journals` |
| `w7_picture_cut` | W7 | i2/analysis/score.py:117 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_cuts` |
| `w7_planned` | W7 | i2/analysis/pairs.py:211 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_reference` |
| `w7_post_d` | W7 | i2/analysis/score.py:244 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_cuts` |
| `w7_project_receipt` | W7 | i2/analysis/adapter.py:172 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_positive_projection` |
| `w7_projection_join` | W7 | i2/analysis/adapter.py:131 | endpoint_availability | `i2.tests.analysis.test_binding.BindingTest.test_projection` |
| `w7_proof_edges` | W7 | i2/analysis/pairs.py:104 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_scoped` |
| `w7_proof_flags` | W7 | i2/analysis/score.py:32 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_causes` |
| `w7_proof_key` | W7 | i2/analysis/adapter.py:161 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_missing_journals` |
| `w7_propagation` | W7 | i2/analysis/mechanism.py:92 | treatment_validity | `i2.tests.analysis.test_report.ReportTest.test_timing` |
| `w7_publish_alias` | W7 | i2/analysis/mechanism.py:65 | endpoint_availability | `i2.tests.analysis.test_binding.BindingTest.test_publish` |
| `w7_publish_id` | W7 | i2/analysis/mechanism.py:140 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_missing_journals` |
| `w7_publish_location` | W7 | i2/analysis/mechanism.py:66 | endpoint_availability | `i2.tests.analysis.test_binding.BindingTest.test_publish` |
| `w7_publish_member` | W7 | i2/analysis/mechanism.py:50 | endpoint_availability | `i2.tests.analysis.test_binding.BindingTest.test_publish` |
| `w7_publish_raw` | W7 | i2/analysis/mechanism.py:64 | endpoint_availability | `i2.tests.analysis.test_binding.BindingTest.test_publish` |
| `w7_publish_readback` | W7 | i2/analysis/mechanism.py:57 | endpoint_availability | `i2.tests.analysis.test_binding.BindingTest.test_publish` |
| `w7_publish_receipt` | W7 | i2/analysis/mechanism.py:139 | endpoint_availability | `i2.tests.analysis.test_binding.BindingTest.test_publish` |
| `w7_publish_session` | W7 | i2/analysis/mechanism.py:50 | endpoint_availability | `i2.tests.analysis.test_binding.BindingTest.test_publish` |
| `w7_publish_verified` | W7 | i2/analysis/mechanism.py:140 | endpoint_availability | `i2.tests.analysis.test_binding.BindingTest.test_publish` |
| `w7_race` | W7 | i2/analysis/audit.py:98 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_audit` |
| `w7_rate` | W7 | i2/analysis/score.py:186 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_denominator` |
| `w7_rational` | W7 | i2/analysis/report.py:39 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_artifact` |
| `w7_raw_order` | W7 | i2/analysis/mechanism.py:102 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_policy_lags` |
| `w7_reach_failure` | W7 | i2/analysis/score.py:112 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_sub` |
| `w7_reading` | W7 | i2/analysis/cost.py:214 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_native` |
| `w7_receipt_clock` | W7 | i2/analysis/adapter.py:68 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_attestation` |
| `w7_relative` | W7 | i2/analysis/cost.py:178 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_imbalance` |
| `w7_release_identity` | W7 | i2/analysis/audit.py:30 | endpoint_availability | `i2.tests.analysis.test_accounting.AccountingTest.test_open` |
| `w7_reordering` | W7 | i2/analysis/adapter.py:70 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_attestation` |
| `w7_replication` | W7 | i2/analysis/cost.py:85 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_costs` |
| `w7_report_freeze` | W7 | i2/analysis/mechanism.py:137 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_timing` |
| `w7_report_use` | W7 | i2/analysis/mechanism.py:134 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_timing` |
| `w7_rescore` | W7 | i2/analysis/report.py:54 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_artifact` |
| `w7_rescue` | W7 | i2/analysis/score.py:110 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_sub` |
| `w7_result` | W7 | i2/analysis/report.py:57 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_artifact` |
| `w7_review_arm_order` | W7 | i2/analysis/pairs.py:21 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_roster` |
| `w7_review_drop_accepted` | W7 | i2/analysis/cost.py:121 | endpoint_availability | `i2.tests.analysis.test_accounting.AccountingTest.test_paths` |
| `w7_review_endpoint` | W7 | i2/analysis/pairs.py:122 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_scoped` |
| `w7_review_endpoint_actual` | W7 | i2/analysis/mechanism.py:129 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_positive_projection` |
| `w7_review_first_entry` | W7 | i2/analysis/pairs.py:118 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_scoped` |
| `w7_review_foreign_run` | W7 | i2/analysis/adapter.py:169 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_positive_projection` |
| `w7_review_hide_shadow_cost` | W7 | i2/analysis/cost.py:317 | endpoint_availability | `i2.tests.analysis.test_accounting.AccountingTest.test_paths` |
| `w7_review_lost_duplicate` | W7 | i2/analysis/audit.py:112 | endpoint_availability | `i2.tests.analysis.test_accounting.AccountingTest.test_open` |
| `w7_review_omit_earlier_miss` | W7 | i2/analysis/score.py:81 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_causes` |
| `w7_review_outstanding` | W7 | i2/analysis/audit.py:94 | endpoint_availability | `i2.tests.analysis.test_accounting.AccountingTest.test_open` |
| `w7_review_replicate` | W7 | i2/analysis/cost.py:58 | endpoint_availability | `i2.tests.analysis.test_accounting.AccountingTest.test_paths` |
| `w7_review_shadow_basis` | W7 | i2/analysis/adapter.py:99 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_shadow` |
| `w7_review_silent_cost_zero` | W7 | i2/analysis/report.py:105 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_metric_run` |
| `w7_review_skip_shadow` | W7 | i2/analysis/score.py:68 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_causes` |
| `w7_review_tick_deadline` | W7 | i2/analysis/score.py:216 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_tick_limit` |
| `w7_review_unused` | W7 | i2/analysis/mechanism.py:134 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_timing` |
| `w7_review_witness` | W7 | i2/analysis/score.py:103 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_sub` |
| `w7_rounding` | W7 | i2/analysis/pairs.py:142 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_levels` |
| `w7_run_identity` | W7 | i2/analysis/pairs.py:260 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_input_scope` |
| `w7_rx_continuity` | W7 | i2/analysis/mechanism.py:172 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_subscription` |
| `w7_sample_producer` | W7 | i2/analysis/cost.py:225 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_native_source` |
| `w7_schedule` | W7 | i2/analysis/adapter.py:155 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_missing_journals` |
| `w7_scheduled_window` | W7 | i2/analysis/score.py:11 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_missing_journals` |
| `w7_scope` | W7 | i2/analysis/pairs.py:116 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_scoped` |
| `w7_scope_direction` | W7 | i2/analysis/pairs.py:88 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_scoped` |
| `w7_scope_id` | W7 | i2/analysis/pairs.py:90 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_scoped` |
| `w7_scoped_reduce` | W7 | i2/analysis/pairs.py:105 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_scoped` |
| `w7_score_level` | W7 | i2/analysis/report.py:87 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_metric_run` |
| `w7_selected_misses` | W7 | i2/analysis/score.py:153 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_sub` |
| `w7_selection_failure` | W7 | i2/analysis/score.py:139 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_denominator` |
| `w7_setup` | W7 | i2/analysis/cost.py:76 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_costs` |
| `w7_shadow_coverage` | W7 | i2/analysis/score.py:129 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_shadow` |
| `w7_shadow_fraction` | W7 | i2/analysis/score.py:187 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_shadow` |
| `w7_shadow_full` | W7 | i2/analysis/score.py:133 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_shadow` |
| `w7_shadow_gate` | W7 | i2/analysis/score.py:121 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_shadow` |
| `w7_signed_failure` | W7 | i2/analysis/score.py:166 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_detail_and_gap` |
| `w7_stage_clock` | W7 | i2/analysis/cost.py:140 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_costs` |
| `w7_stage_earliest` | W7 | i2/analysis/score.py:78 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_causes` |
| `w7_stage_ingress` | W7 | i2/analysis/score.py:41 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_causes` |
| `w7_stage_join` | W7 | i2/analysis/score.py:44 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_causes` |
| `w7_stage_order` | W7 | i2/analysis/score.py:80 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_shadow` |
| `w7_stage_selection` | W7 | i2/analysis/score.py:40 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_causes` |
| `w7_startup` | W7 | i2/analysis/mechanism.py:264 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_missing_journals` |
| `w7_startup_counts` | W7 | i2/analysis/cost.py:345 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_costs` |
| `w7_startup_eligible` | W7 | i2/analysis/mechanism.py:111 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_policy_lags` |
| `w7_startup_groups` | W7 | i2/analysis/mechanism.py:274 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_missing_journals` |
| `w7_startup_sample` | W7 | i2/analysis/mechanism.py:263 | endpoint_availability | `i2.tests.analysis.test_accounting.AccountingTest.test_startup_native` |
| `w7_startup_subtotal` | W7 | i2/analysis/mechanism.py:277 | endpoint_availability | `i2.tests.analysis.test_accounting.AccountingTest.test_startup_native` |
| `w7_startup_ticks` | W7 | i2/analysis/mechanism.py:269 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_missing_journals` |
| `w7_strengthened` | W7 | i2/analysis/score.py:31 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_causes` |
| `w7_sub_label` | W7 | i2/analysis/pairs.py:218 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_inventory` |
| `w7_tail_level` | W7 | i2/analysis/report.py:82 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_metric_run` |
| `w7_tails` | W7 | i2/analysis/mechanism.py:160 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_timing` |
| `w7_through` | W7 | i2/analysis/adapter.py:85 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_attestation` |
| `w7_tick_cohort` | W7 | i2/analysis/pairs.py:85 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_scoped` |
| `w7_ticks` | W7 | i2/analysis/score.py:220 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_missing_journals` |
| `w7_tier` | W7 | i2/analysis/adapter.py:51 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_sub` |
| `w7_ties` | W7 | i2/analysis/pairs.py:167 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_levels` |
| `w7_tiles` | W7 | i2/analysis/cost.py:159 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_burst` |
| `w7_treatment` | W7 | i2/analysis/pairs.py:120 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_identical_audit` |
| `w7_truth` | W7 | i2/analysis/adapter.py:141 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_missing_journals` |
| `w7_truth_digest` | W7 | i2/analysis/adapter.py:28 | endpoint_availability | `i2.tests.analysis.test_binding.BindingTest.test_projection` |
| `w7_turnover` | W7 | i2/analysis/cost.py:164 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_burst` |
| `w7_udp` | W7 | i2/analysis/cost.py:417 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_costs` |
| `w7_unchanged` | W7 | i2/analysis/mechanism.py:18 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_timing` |
| `w7_undefined` | W7 | i2/analysis/pairs.py:126 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_source_identity` |
| `w7_unknown_permission` | W7 | i2/analysis/audit.py:109 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_audit` |
| `w7_useful` | W7 | i2/analysis/mechanism.py:237 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_subscription` |
| `w7_useful_state` | W7 | i2/analysis/mechanism.py:186 | endpoint_availability | `i2.tests.analysis.test_report.ReportTest.test_subscription` |
| `w7_useless` | W7 | i2/analysis/cost.py:334 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_costs` |
| `w7_verdict` | W7 | i2/analysis/pairs.py:124 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_scoped` |
| `w7_wait_binding` | W7 | i2/analysis/audit.py:88 | endpoint_availability | `i2.tests.analysis.test_accounting.AccountingTest.test_open` |
| `w7_wait_crossing` | W7 | i2/analysis/audit.py:14 | endpoint_availability | `i2.tests.analysis.test_accounting.AccountingTest.test_open` |
| `w7_wait_terminal` | W7 | i2/analysis/audit.py:18 | endpoint_availability | `i2.tests.analysis.test_accounting.AccountingTest.test_open` |
| `w7_warm` | W7 | i2/analysis/score.py:173 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_denominator` |
| `w7_wire_permission` | W7 | i2/analysis/audit.py:84 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_audit` |
| `w7_withhold` | W7 | i2/analysis/pairs.py:181 | endpoint_availability | `i2.tests.analysis.test_pairs.Pairs.test_reference` |
| `w7_witness` | W7 | i2/analysis/score.py:91 | endpoint_availability | `i2.tests.analysis.test_score.Score.test_sub` |
| `w7_work` | W7 | i2/analysis/audit.py:96 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_audit` |
| `w7_zero_burst` | W7 | i2/analysis/cost.py:164 | endpoint_availability | `i2.tests.analysis.test_cost.Costs.test_burst` |
