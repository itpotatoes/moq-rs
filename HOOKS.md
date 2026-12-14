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

Retained 756 historical I1 sites. The 207 I2 edits below require fresh controls at integration. No historical kill establishes a current pass.

Run `python -B -m i2.hook_merge --check` after preparing the pinned dependency. Run named Python IDs with `python -I -B i1/hooks.py NEW_DIRECTORY ID ...`. The JSON register carries the complete dependency table.

| ID | Owner | Site | Class | Assertion |
|---|---|---|---|---|
| `w1_absence` | W1 | i2/contracts/evidence.py:327 | endpoint_availability | `i2.tests.contract.test_contract.Contract.test_cut_and_settlement` |
| `w1_attribution` | W1 | i2/contracts/evidence.py:322 | endpoint_availability | `i2.tests.contract.test_contract.Contract.test_sub_and_shadow` |
| `w1_barrier` | W1 | i2/schema.py:92 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_evidence` |
| `w1_cadence` | W1 | i2/contracts/inputs.py:88 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_rules_and_profiles` |
| `w1_canonical` | W1 | i2/contracts/codec.py:45 | engineering_acceptance | `i2.tests.contract.test_contract.Contract.test_versions_and_fields` |
| `w1_conservation` | W1 | i2/contracts/evidence.py:99 | engineering_acceptance | `i2.tests.contract.test_contract.Contract.test_cut_and_settlement` |
| `w1_correction` | W1 | i2/contracts/evidence.py:341 | engineering_acceptance | `i2.tests.contract.test_contract.Contract.test_evidence` |
| `w1_coverage` | W1 | i2/contracts/evidence.py:62 | endpoint_availability | `i2.tests.contract.test_contract.Contract.test_evidence` |
| `w1_digest` | W1 | i2/schema.py:186 | engineering_acceptance | `i2.tests.contract.test_contract.Contract.test_seal` |
| `w1_domain_id` | W1 | i2/contracts/codec.py:50 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_ids` |
| `w1_drain` | W1 | i2/contracts/inputs.py:317 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_schedule` |
| `w1_high_water` | W1 | i2/contracts/wire.py:127 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_sub_and_shadow` |
| `w1_history` | W1 | i2/contracts/dispatch.py:130 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_evidence` |
| `w1_integer` | W1 | i2/contracts/codec.py:85 | engineering_acceptance | `i2.tests.contract.test_contract.Contract.test_versions_and_fields` |
| `w1_join` | W1 | i2/contracts/dispatch.py:214 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_evidence` |
| `w1_loss` | W1 | i2/schema.py:165 | engineering_acceptance | `i2.tests.contract.test_contract.Contract.test_seal` |
| `w1_producer` | W1 | i2/schema.py:91 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_versions_and_fields` |
| `w1_profiles` | W1 | i2/contracts/inputs.py:127 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_rules_and_profiles` |
| `w1_publish` | W1 | i2/contracts/inputs.py:228 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_bindings` |
| `w1_range` | W1 | i2/contracts/wire.py:159 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_sub_and_shadow` |
| `w1_raw` | W1 | i2/contracts/wire.py:221 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_cut_and_settlement` |
| `w1_run` | W1 | i2/schema.py:71 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_versions_and_fields` |
| `w1_schedule` | W1 | i2/contracts/inputs.py:300 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_schedule` |
| `w1_shadow` | W1 | i2/contracts/dispatch.py:157 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_sub_and_shadow` |
| `w1_slot` | W1 | i2/schema.py:73 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_versions_and_fields` |
| `w1_storage` | W1 | i2/contracts/evidence.py:162 | safety_stop | `i2.tests.contract.test_contract.Contract.test_evidence` |
| `w1_supplier` | W1 | i2/contracts/wire.py:286 | endpoint_availability | `i2.tests.contract.test_contract.Contract.test_sub_and_shadow` |
| `w1_tail` | W1 | i2/contracts/inputs.py:240 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_bindings` |
| `w1_versions` | W1 | i2/contracts/codec.py:89 | engineering_acceptance | `i2.tests.contract.test_contract.Contract.test_versions_and_fields` |
| `w5_accepted` | W5 | i2/replay/work.py:180 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_jobs` |
| `w5_add` | W5 | i2/replay/sub.py:376 | endpoint_availability | `i2.tests.replay.test_join.Joined.test_add` |
| `w5_admission` | W5 | i2/replay/work.py:141 | treatment_validity | `i2.tests.replay.test_join.Joined.test_physical` |
| `w5_age_limit` | W5 | i2/replay/choice.py:156 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_ties` |
| `w5_attempt` | W5 | i2/validity/__init__.py:297 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_dependencies` |
| `w5_authority` | W5 | i2/validity/__init__.py:309 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_priority` |
| `w5_availability` | W5 | i2/replay/sub.py:203 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_switch` |
| `w5_barrier` | W5 | i2/replay/__init__.py:119 | treatment_validity | `i2.tests.replay.test_join.Joined.test_barriers` |
| `w5_base` | W5 | i2/replay/choice.py:68 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_fixed` |
| `w5_bitmap` | W5 | i2/replay/choice.py:113 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_endpoints` |
| `w5_blind` | W5 | i2/replay/choice.py:54 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_fixed` |
| `w5_bound` | W5 | i2/replay/evidence.py:339 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_crossed` |
| `w5_boundary` | W5 | i2/validity/__init__.py:140 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_final` |
| `w5_budget` | W5 | i2/replay/choice.py:60 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_fixed` |
| `w5_cancel` | W5 | i2/replay/work.py:76 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_gates` |
| `w5_cause` | W5 | i2/replay/sub.py:223 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_switch` |
| `w5_censor` | W5 | i2/replay/sub.py:383 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_useful` |
| `w5_chain` | W5 | i2/replay/__init__.py:101 | treatment_validity | `i2.tests.replay.test_join.Joined.test_exercises` |
| `w5_changes` | W5 | i2/replay/sub.py:279 | treatment_validity | `i2.tests.replay.test_join.Joined.test_changes` |
| `w5_charge` | W5 | i2/replay/work.py:41 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_charge` |
| `w5_churn` | W5 | i2/replay/choice.py:206 | engineering_acceptance | `i2.tests.replay.test_choices.Arithmetic.test_churn` |
| `w5_class` | W5 | i2/validity/__init__.py:206 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_scope` |
| `w5_cleanup` | W5 | i2/validity/__init__.py:142 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_final` |
| `w5_clone` | W5 | i2/replay/__init__.py:106 | treatment_validity | `i2.tests.replay.test_join.Joined.test_exercises` |
| `w5_closed` | W5 | i2/replay/work.py:253 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_jobs` |
| `w5_closing` | W5 | i2/replay/meter.py:50 | engineering_acceptance | `i2.tests.replay.test_meter.Meter.test_m6` |
| `w5_closure_path` | W5 | i2/replay/evidence.py:311 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_crossed` |
| `w5_closure_time` | W5 | i2/replay/evidence.py:314 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_crossed` |
| `w5_comparison` | W5 | i2/replay/__init__.py:181 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_comparison` |
| `w5_controls` | W5 | i2/replay/sub.py:161 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_setup` |
| `w5_cost` | W5 | i2/replay/work.py:188 | treatment_validity | `i2.tests.replay.test_join.Joined.test_physical` |
| `w5_coverage` | W5 | i2/replay/evidence.py:325 | endpoint_availability | `i2.tests.replay.test_evidence.Evidence.test_receiver` |
| `w5_crossed` | W5 | i2/replay/evidence.py:233 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_crossed` |
| `w5_cut_classes` | W5 | i2/replay/meter.py:272 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_cut_inventory` |
| `w5_cut_count` | W5 | i2/replay/meter.py:275 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_cut_inventory` |
| `w5_cyclic` | W5 | i2/replay/choice.py:27 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_arms` |
| `w5_deadline` | W5 | i2/replay/evidence.py:341 | endpoint_availability | `i2.tests.replay.test_evidence.Evidence.test_receiver` |
| `w5_decision` | W5 | i2/replay/timing.py:177 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_trigger` |
| `w5_deferred` | W5 | i2/hook_merge.py:82 | engineering_acceptance | `i2.tests.replay.test_merge.Merge.test_integrity` |
| `w5_delays` | W5 | i2/replay/timing.py:308 | endpoint_availability | `i2.tests.replay.test_join.Joined.test_dispatch` |
| `w5_delivery` | W5 | i2/replay/timing.py:111 | treatment_validity | `i2.tests.replay.test_join.Joined.test_history` |
| `w5_dependencies` | W5 | i2/validity/__init__.py:170 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_dependencies` |
| `w5_diagnostic` | W5 | i2/validity/__init__.py:260 | endpoint_availability | `i2.tests.replay.test_validity.Validity.test_priority` |
| `w5_diagnostic_role` | W5 | i2/replay/evidence.py:38 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_scope` |
| `w5_digest` | W5 | i2/replay/timing.py:179 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_trigger` |
| `w5_dispatch` | W5 | i2/replay/work.py:10 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_reentry` |
| `w5_disposal` | W5 | i2/replay/meter.py:276 | treatment_validity | `i2.tests.replay.test_meter.Meter.test_cut` |
| `w5_duplicate` | W5 | i2/replay/work.py:10 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_reentry` |
| `w5_duplicate_edit` | W5 | i2/hook_merge.py:60 | engineering_acceptance | `i2.tests.replay.test_merge.Merge.test_integrity` |
| `w5_early` | W5 | i2/replay/link.py:51 | treatment_validity | `i2.tests.replay.test_meter.Meter.test_link` |
| `w5_edge` | W5 | i2/replay/link.py:25 | treatment_validity | `i2.tests.replay.test_meter.Meter.test_link` |
| `w5_effective` | W5 | i2/replay/sub.py:251 | endpoint_availability | `i2.tests.replay.test_join.Joined.test_add` |
| `w5_eligible` | W5 | i2/replay/choice.py:112 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_endpoints` |
| `w5_eligible_offer` | W5 | i2/replay/__init__.py:137 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_switch` |
| `w5_equal_g` | W5 | i2/replay/timing.py:173 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_equal_g` |
| `w5_exercise` | W5 | i2/replay/__init__.py:188 | engineering_acceptance | `i2.tests.replay.test_evidence.Evidence.test_empty` |
| `w5_expected_jobs` | W5 | i2/replay/meter.py:212 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_cut_inventory` |
| `w5_exposure` | W5 | i2/replay/meter.py:83 | engineering_acceptance | `i2.tests.replay.test_meter.Meter.test_m6` |
| `w5_external_role` | W5 | i2/validity/__init__.py:87 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_external` |
| `w5_external_witness` | W5 | i2/validity/__init__.py:88 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_external` |
| `w5_failure_origin` | W5 | i1/hooks.py:24 | engineering_acceptance | `i2.tests.replay.test_merge.Merge.test_failure_origin` |
| `w5_failure_reason` | W5 | i1/hooks.py:42 | engineering_acceptance | `i2.tests.replay.test_merge.Merge.test_failure_origin` |
| `w5_fence` | W5 | i2/replay/sub.py:28 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_intervals` |
| `w5_fifo` | W5 | i2/replay/timing.py:105 | treatment_validity | `i2.tests.replay.test_join.Joined.test_history` |
| `w5_fifo_stream` | W5 | i2/replay/work.py:210 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_terminal_stream` |
| `w5_first` | W5 | i2/replay/timing.py:129 | treatment_validity | `i2.tests.replay.test_join.Joined.test_history` |
| `w5_first_ready` | W5 | i2/replay/work.py:136 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_gates` |
| `w5_freeze_age` | W5 | i2/replay/timing.py:332 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_lags` |
| `w5_freeze_order` | W5 | i2/replay/timing.py:263 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_commit` |
| `w5_fresh` | W5 | i2/replay/choice.py:146 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_ties` |
| `w5_full` | W5 | i2/replay/choice.py:52 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_arms` |
| `w5_gain` | W5 | i2/replay/choice.py:186 | endpoint_availability | `i2.tests.replay.test_choices.Choices.test_arms` |
| `w5_gate_input` | W5 | i2/replay/work.py:124 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_gates` |
| `w5_grid` | W5 | i2/replay/meter.py:68 | engineering_acceptance | `i2.tests.replay.test_meter.Meter.test_m6` |
| `w5_halo` | W5 | i2/replay/choice.py:65 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_arms` |
| `w5_historical` | W5 | i2/hook_merge.py:89 | engineering_acceptance | `i2.tests.replay.test_merge.Merge.test_integrity` |
| `w5_history` | W5 | i2/replay/choice.py:106 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_ties` |
| `w5_history_chain` | W5 | i2/replay/timing.py:123 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_commit` |
| `w5_hold` | W5 | i2/replay/choice.py:128 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_hold` |
| `w5_horizon` | W5 | i2/replay/sub.py:396 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_useful` |
| `w5_identity` | W5 | i2/replay/sub.py:108 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_setup` |
| `w5_index` | W5 | i2/validity/__init__.py:242 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_observation_scope` |
| `w5_ingress` | W5 | i2/replay/work.py:98 | treatment_validity | `i2.tests.replay.test_join.Joined.test_physical` |
| `w5_install_order` | W5 | i2/replay/sub.py:200 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_switch` |
| `w5_integration` | W5 | i2/replay/__init__.py:192 | engineering_acceptance | `i2.tests.replay.test_evidence.Evidence.test_empty` |
| `w5_intent` | W5 | i2/replay/timing.py:187 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_trigger` |
| `w5_intent_gap` | W5 | i2/replay/sub.py:374 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_useful` |
| `w5_invalid` | W5 | i2/validity/__init__.py:280 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_scope` |
| `w5_inventory` | W5 | i2/replay/evidence.py:330 | endpoint_availability | `i2.tests.replay.test_evidence.Evidence.test_receiver` |
| `w5_join` | W5 | i2/replay/work.py:80 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_gates` |
| `w5_join_sequence` | W5 | i2/replay/work.py:81 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_gates` |
| `w5_journal` | W5 | i2/replay/evidence.py:61 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_journal` |
| `w5_lag` | W5 | i2/replay/timing.py:31 | endpoint_availability | `i2.tests.replay.test_choices.Choices.test_ties` |
| `w5_lag_actual` | W5 | i2/replay/timing.py:27 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_lags` |
| `w5_lag_unknown` | W5 | i2/replay/timing.py:27 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_lags` |
| `w5_leak` | W5 | i2/replay/work.py:43 | safety_stop | `i2.tests.replay.test_evidence.Evidence.test_charge` |
| `w5_link` | W5 | i2/replay/__init__.py:206 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_pressure_absent` |
| `w5_local` | W5 | i2/replay/choice.py:126 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_endpoints` |
| `w5_locate` | W5 | i2/hook_merge.py:73 | engineering_acceptance | `i2.tests.replay.test_merge.Merge.test_registry` |
| `w5_lock` | W5 | i2/replay/work.py:240 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_gates` |
| `w5_lost_object` | W5 | i2/replay/evidence.py:230 | endpoint_availability | `i2.tests.replay.test_evidence.Evidence.test_lost_object` |
| `w5_m6_bitmap` | W5 | i2/replay/__init__.py:184 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_cut_inventory` |
| `w5_manifest` | W5 | i2/replay/evidence.py:46 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_journal` |
| `w5_missing` | W5 | i2/replay/__init__.py:175 | endpoint_availability | `i2.tests.replay.test_evidence.Evidence.test_empty` |
| `w5_named_test` | W5 | i2/hook_merge.py:68 | engineering_acceptance | `i2.tests.replay.test_merge.Merge.test_integrity` |
| `w5_observation` | W5 | i2/replay/evidence.py:138 | endpoint_availability | `i2.tests.replay.test_validity.Validity.test_observation_scope` |
| `w5_obstruction` | W5 | i2/replay/work.py:19 | endpoint_availability | `i2.tests.replay.test_choices.Choices.test_shadow` |
| `w5_open` | W5 | i2/replay/work.py:175 | treatment_validity | `i2.tests.replay.test_join.Joined.test_physical` |
| `w5_order` | W5 | i2/replay/timing.py:66 | treatment_validity | `i2.tests.replay.test_join.Joined.test_history` |
| `w5_ordered` | W5 | i2/replay/sub.py:285 | treatment_validity | `i2.tests.replay.test_join.Joined.test_changes` |
| `w5_ordered_prefix` | W5 | i2/replay/work.py:288 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_jobs` |
| `w5_outcome` | W5 | i2/validity/__init__.py:289 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_priority` |
| `w5_own_delay` | W5 | i2/replay/timing.py:323 | treatment_validity | `i2.tests.replay.test_paths.Paths.test_live_lag_zero` |
| `w5_packet` | W5 | i2/replay/link.py:43 | treatment_validity | `i2.tests.replay.test_meter.Meter.test_link` |
| `w5_pending` | W5 | i2/replay/meter.py:159 | treatment_validity | `i2.tests.replay.test_meter.Meter.test_cut` |
| `w5_pending_reset` | W5 | i2/replay/meter.py:89 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_writer` |
| `w5_permission` | W5 | i2/replay/work.py:252 | treatment_validity | `i2.tests.replay.test_join.Joined.test_physical` |
| `w5_prefix` | W5 | i2/replay/work.py:184 | treatment_validity | `i2.tests.replay.test_join.Joined.test_physical` |
| `w5_pressure` | W5 | i2/replay/meter.py:75 | engineering_acceptance | `i2.tests.replay.test_meter.Meter.test_m6` |
| `w5_prior` | W5 | i2/hook_merge.py:115 | engineering_acceptance | `i2.tests.replay.test_merge.Merge.test_integrity` |
| `w5_proof` | W5 | i2/replay/__init__.py:70 | endpoint_availability | `i2.tests.replay.test_evidence.Evidence.test_empty` |
| `w5_propagation` | W5 | i2/replay/timing.py:281 | treatment_validity | `i2.tests.replay.test_join.Joined.test_dispatch` |
| `w5_proxy` | W5 | i2/replay/meter.py:74 | engineering_acceptance | `i2.tests.replay.test_meter.Meter.test_m6` |
| `w5_range` | W5 | i2/replay/sub.py:188 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_reentry` |
| `w5_raw_sequence` | W5 | i2/replay/evidence.py:210 | endpoint_availability | `i2.tests.replay.test_evidence.Evidence.test_receiver` |
| `w5_reach` | W5 | i2/replay/sub.py:22 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_intervals` |
| `w5_receipt` | W5 | i2/replay/evidence.py:281 | endpoint_availability | `i2.tests.replay.test_evidence.Evidence.test_receiver` |
| `w5_recommend` | W5 | i2/replay/__init__.py:55 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_empty` |
| `w5_recovery` | W5 | i2/replay/choice.py:186 | endpoint_availability | `i2.tests.replay.test_choices.Choices.test_ties` |
| `w5_refresh_age` | W5 | i2/replay/choice.py:156 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_hold` |
| `w5_register` | W5 | i2/hook_merge.py:104 | engineering_acceptance | `i2.tests.replay.test_merge.Merge.test_registry` |
| `w5_registration` | W5 | i2/replay/timing.py:222 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_anchor_registration` |
| `w5_relay_suffix` | W5 | i2/replay/timing.py:157 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_commit` |
| `w5_repeat` | W5 | i2/validity/__init__.py:317 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_setup` |
| `w5_reports` | W5 | i2/replay/__init__.py:95 | treatment_validity | `i2.tests.replay.test_join.Joined.test_exercises` |
| `w5_retention` | W5 | i2/replay/choice.py:100 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_fixed` |
| `w5_retry` | W5 | i2/validity/__init__.py:284 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_setup` |
| `w5_reverse` | W5 | i2/replay/timing.py:11 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_equal_g` |
| `w5_safety` | W5 | i2/validity/__init__.py:269 | safety_stop | `i2.tests.replay.test_validity.Validity.test_priority` |
| `w5_sample_grid` | W5 | i2/replay/meter.py:49 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_writer` |
| `w5_schedule` | W5 | i2/replay/choice.py:11 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_hold` |
| `w5_scope` | W5 | i2/validity/__init__.py:228 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_dependencies` |
| `w5_service` | W5 | i2/validity/__init__.py:210 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_service` |
| `w5_settled_bitmap` | W5 | i2/replay/__init__.py:75 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_cut_inventory` |
| `w5_settlement` | W5 | i2/replay/meter.py:191 | treatment_validity | `i2.tests.replay.test_meter.Meter.test_cut` |
| `w5_setup` | W5 | i2/replay/sub.py:94 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_setup` |
| `w5_shadow` | W5 | i2/replay/choice.py:141 | endpoint_availability | `i2.tests.replay.test_choices.Choices.test_shadow` |
| `w5_shared` | W5 | i2/replay/evidence.py:93 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_empty` |
| `w5_sibling` | W5 | i2/replay/__init__.py:125 | treatment_validity | `i2.tests.replay.test_join.Joined.test_barriers` |
| `w5_skip` | W5 | i2/replay/choice.py:61 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_fixed` |
| `w5_skip_choice` | W5 | i2/replay/work.py:314 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_shadow` |
| `w5_skip_group` | W5 | i2/replay/sub.py:394 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_useful` |
| `w5_span` | W5 | i2/replay/evidence.py:246 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_span` |
| `w5_startup` | W5 | i2/replay/choice.py:50 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_arms` |
| `w5_supplier` | W5 | i2/replay/sub.py:389 | endpoint_availability | `i2.tests.replay.test_join.Joined.test_add` |
| `w5_suppliers` | W5 | i2/replay/evidence.py:295 | treatment_validity | `i2.tests.replay.test_join.Joined.test_add` |
| `w5_suppressed` | W5 | i2/replay/__init__.py:109 | treatment_validity | `i2.tests.replay.test_join.Joined.test_exercises` |
| `w5_switch_chain` | W5 | i2/replay/sub.py:150 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_switch` |
| `w5_switch_taint` | W5 | i2/replay/sub.py:300 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_versions` |
| `w5_syntax` | W5 | i2/hook_merge.py:65 | engineering_acceptance | `i2.tests.replay.test_merge.Merge.test_integrity` |
| `w5_tail` | W5 | i2/replay/work.py:190 | treatment_validity | `i2.tests.replay.test_join.Joined.test_physical` |
| `w5_tail_span` | W5 | i2/replay/meter.py:204 | treatment_validity | `i2.tests.replay.test_meter.Meter.test_cut` |
| `w5_terminal` | W5 | i2/replay/evidence.py:315 | endpoint_availability | `i2.tests.replay.test_evidence.Evidence.test_receiver` |
| `w5_terminal_ref` | W5 | i2/replay/evidence.py:313 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_crossed` |
| `w5_timer` | W5 | i2/replay/link.py:62 | treatment_validity | `i2.tests.replay.test_meter.Meter.test_link` |
| `w5_timer_exercise` | W5 | i2/replay/link.py:53 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_comparison` |
| `w5_timer_proof` | W5 | i2/replay/link.py:66 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_boundary` |
| `w5_transition` | W5 | i2/replay/sub.py:325 | endpoint_availability | `i2.tests.replay.test_join.Joined.test_add` |
| `w5_trigger_site` | W5 | i2/replay/timing.py:258 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_commit` |
| `w5_truth` | W5 | i2/replay/choice.py:170 | endpoint_availability | `i2.tests.replay.test_choices.Choices.test_endpoints` |
| `w5_unique_validation` | W5 | i2/replay/evidence.py:278 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_span` |
| `w5_unrepresented` | W5 | i2/validity/__init__.py:295 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_unrepresented` |
| `w5_versions` | W5 | i2/replay/sub.py:289 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_versions` |
| `w5_veto` | W5 | i2/validity/__init__.py:198 | safety_stop | `i2.tests.replay.test_findings.Findings.test_service` |
| `w5_wait` | W5 | i2/replay/meter.py:91 | engineering_acceptance | `i2.tests.replay.test_meter.Meter.test_m6` |
| `w5_water` | W5 | i2/replay/choice.py:115 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_endpoints` |
| `w5_withdrawal` | W5 | i2/replay/sub.py:232 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_switch` |
| `w5_writer_lifetime` | W5 | i2/replay/work.py:165 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_jobs` |
